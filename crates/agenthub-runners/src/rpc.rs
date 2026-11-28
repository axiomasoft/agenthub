use crate::types::*;
use agenthub_sandbox::ManagedChild;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, ChildStdout},
    task::JoinHandle,
};

pub(crate) struct Wire {
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    limit: u64,
    seq: u64,
    line: Vec<u8>,
    stderr: JoinHandle<std::io::Result<u64>>,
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
        let mut stderr = child
            .child
            .stderr
            .take()
            .ok_or_else(|| fault("missing stderr"))?;
        Ok(Self {
            stdin,
            stdout,
            seq: 0,
            line: Vec::new(),
            limit,
            stderr: tokio::spawn(async move {
                tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await
            }),
        })
    }
    pub(crate) async fn send(&mut self, msg: Value) -> WireResult<()> {
        let mut data = msg.to_string().into_bytes();
        data.push(b'\n');
        self.stdin.write_all(&data).await.map_err(unknown)
    }
    pub(crate) async fn read(&mut self) -> WireResult<Value> {
        // read_until retains partial input when cancellation interrupts a frame.
        (&mut self.stdout)
            .take(
                self.limit
                    .saturating_add(1)
                    .saturating_sub(self.line.len() as u64),
            )
            .read_until(b'\n', &mut self.line)
            .await
            .map_err(unknown)?;
        if self.line.len() as u64 > self.limit || self.line.last() != Some(&b'\n') {
            return Err(unknown("truncated or oversized NDJSON frame"));
        }
        let value = super::types::json(&self.line);
        self.line.clear();
        value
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
        self.stderr.abort();
    }
}
