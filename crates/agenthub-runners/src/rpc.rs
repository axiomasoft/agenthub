use crate::types::*;
use agenthub_sandbox::ManagedChild;
use serde_json::{Value, json};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, ChildStdout},
    sync::mpsc,
    task::JoinHandle,
};

const STDERR_CAP_BYTES: usize = 64 * 1024;
const AGY_ERROR_CHANNEL_CAPACITY: usize = 64;

pub(crate) struct Wire {
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    limit: u64,
    seq: u64,
    line: Vec<u8>,
    stderr: Option<JoinHandle<()>>,
    stderr_buf: Arc<StdMutex<Vec<u8>>>,
    agy_error_rx: mpsc::Receiver<()>,
}

impl Wire {
    pub(crate) fn attach(child: &mut ManagedChild, limit: u64) -> WireResult<Self> {
        let stdin = child
            .child
            .stdin
            .take()
            .ok_or_else(|| fault("missing stdin"))?;
        let stdout = BufReader::new(
            child
                .child
                .stdout
                .take()
                .ok_or_else(|| fault("missing stdout"))?,
        );
        let stderr = child
            .child
            .stderr
            .take()
            .ok_or_else(|| fault("missing stderr"))?;
        let stderr_buf = Arc::new(StdMutex::new(Vec::new()));
        let (agy_error_tx, agy_error_rx) = mpsc::channel(AGY_ERROR_CHANNEL_CAPACITY);
        let buf_ref = stderr_buf.clone();
        let stderr_task = tokio::spawn(async move {
            let mut reader = BufReader::new(stderr);
            let mut chunk = Vec::new();
            loop {
                chunk.clear();
                let Ok(n) = (&mut reader).take(4096).read_until(b'\n', &mut chunk).await else {
                    break;
                };
                if n == 0 {
                    break;
                }
                let has_agy_error = String::from_utf8_lossy(&chunk)
                    .lines()
                    .any(|line| line.starts_with("AGY_ERROR:"));
                {
                    let mut guard = buf_ref.lock().unwrap_or_else(|e| e.into_inner());
                    if guard.len().saturating_add(chunk.len()) > STDERR_CAP_BYTES {
                        let excess = guard
                            .len()
                            .saturating_add(chunk.len())
                            .saturating_sub(STDERR_CAP_BYTES)
                            .min(guard.len());
                        guard.drain(..excess);
                    }
                    let take = chunk.len().min(STDERR_CAP_BYTES);
                    guard.extend_from_slice(&chunk[chunk.len() - take..]);
                }
                if has_agy_error {
                    let _ = agy_error_tx.try_send(());
                }
            }
        });
        Ok(Self {
            stdin,
            stdout,
            seq: 0,
            line: Vec::new(),
            limit,
            stderr: Some(stderr_task),
            stderr_buf,
            agy_error_rx,
        })
    }
    pub(crate) fn stderr_text(&self) -> String {
        let guard = self.stderr_buf.lock().unwrap_or_else(|e| e.into_inner());
        String::from_utf8_lossy(&guard).into_owned()
    }
    pub(crate) async fn drain_stderr(&mut self) -> String {
        if let Some(mut handle) = self.stderr.take() {
            let finished = tokio::select! {
                _ = &mut handle => true,
                () = tokio::time::sleep(std::time::Duration::from_millis(50)) => false,
            };
            if !finished {
                self.stderr = Some(handle);
            }
        }
        self.stderr_text()
    }
    pub(crate) async fn send(&mut self, msg: Value) -> WireResult<()> {
        let mut data = msg.to_string().into_bytes();
        data.push(b'\n');
        self.stdin.write_all(&data).await.map_err(unknown)
    }
    async fn read_frame(
        stdout: &mut BufReader<ChildStdout>,
        limit: u64,
        line: &mut Vec<u8>,
    ) -> WireResult<Value> {
        // read_until retains partial input when cancellation interrupts a frame.
        stdout
            .take(limit.saturating_add(1).saturating_sub(line.len() as u64))
            .read_until(b'\n', line)
            .await
            .map_err(unknown)?;
        if line.len() as u64 > limit || line.last() != Some(&b'\n') {
            return Err(unknown("truncated or oversized NDJSON frame"));
        }
        let value = super::types::json(line);
        line.clear();
        value
    }
    pub(crate) async fn read(&mut self) -> WireResult<Value> {
        Self::read_frame(&mut self.stdout, self.limit, &mut self.line).await
    }
    pub(crate) async fn read_or_agy_error(&mut self) -> WireResult<Result<Value, String>> {
        tokio::select! {
            biased;
            Some(()) = self.agy_error_rx.recv() => Ok(Err(self.stderr_text())),
            frame = Self::read_frame(&mut self.stdout, self.limit, &mut self.line) => frame.map(Ok),
        }
    }
    pub(crate) async fn request(&mut self, method: &str, params: Value) -> WireResult<u64> {
        self.seq += 1;
        self.send(json!({"jsonrpc":"2.0","id":self.seq,"method":method,"params":params}))
            .await?;
        Ok(self.seq)
    }
    pub(crate) async fn rpc(&mut self, method: &str, params: Value) -> WireResult<Value> {
        let id = self.request(method, params).await?;
        loop {
            let response = self.read().await?;
            if response["id"] == id {
                return response
                    .get("result")
                    .cloned()
                    .ok_or_else(|| fault(format!("RPC {method}: {}", response["error"])));
            }
        }
    }
    pub(crate) async fn initialize(&mut self) -> WireResult<()> {
        let r = self
            .rpc(
                "initialize",
                json!({"clientInfo":{"name":"agenthub","version":env!("CARGO_PKG_VERSION")}}),
            )
            .await?;
        if r["codexHome"].as_str().is_none() || r["userAgent"].as_str().is_none() {
            return Err(fault("invalid initialize response"));
        }
        self.send(json!({"jsonrpc":"2.0","method":"initialized","params":{}}))
            .await
    }
}

impl Drop for Wire {
    fn drop(&mut self) {
        if let Some(handle) = self.stderr.take() {
            handle.abort();
        }
    }
}
