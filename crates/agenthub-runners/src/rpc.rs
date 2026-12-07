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
const AGY_ERROR_CHANNEL_CAPACITY: usize = 16;

pub(crate) struct Wire {
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    limit: u64,
    seq: u64,
    line: Vec<u8>,
    stderr: Option<JoinHandle<()>>,
    stderr_buf: Arc<StdMutex<Vec<u8>>>,
    agy_error_rx: mpsc::Receiver<String>,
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
        let (agy_error_tx, agy_error_rx) = mpsc::channel::<String>(AGY_ERROR_CHANNEL_CAPACITY);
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
                let agy_errors: Vec<String> = String::from_utf8_lossy(&chunk)
                    .lines()
                    .filter(|line| line.starts_with("AGY_ERROR:"))
                    .map(str::to_owned)
                    .collect();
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
                for line in agy_errors {
                    let _ = agy_error_tx.try_send(line);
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
        let mut preserved = Vec::new();
        while let Ok(line) = self.agy_error_rx.try_recv() {
            preserved.push(line);
        }
        let tail = self.stderr_text();
        if preserved.is_empty() {
            tail
        } else if tail.is_empty() {
            preserved.join("\n")
        } else {
            format!("{}\n{tail}", preserved.join("\n"))
        }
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
            Some(agy_error_line) = self.agy_error_rx.recv() => Ok(Err(agy_error_line)),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures;
    use agenthub_core::{
        TenantId,
        config::CgroupMode,
        models::{AgentPreset, ProviderKind},
        preset_compiler::{BOOTSTRAP_PROMPT, PresetCompiler, TenantContext},
    };
    use agenthub_sandbox::{
        BwrapProfile, CgroupManager, CliBundleMount, CredentialsMount, SpawnOptions, StdinMode,
    };
    use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
    use tokio_util::sync::CancellationToken;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    #[tokio::test]
    async fn agy_error_payload_survives_more_than_64kib_stderr_noise_while_stdout_open()
    -> TestResult {
        let root = tempfile::tempdir()?;
        let dir = root.path();
        for sub in ["bundle", "home", "profile", "cg"] {
            fs::create_dir(dir.join(sub))?;
        }
        let ready = dir.join("noise-flushed");
        let script = format!(
            r#"#!/bin/bash
set -eu
echo 'AGY_ERROR: {{"canonical_status":"RESOURCE_EXHAUSTED","error_code":429,"model_group":"gemini","retry_after_seconds":120}}' >&2
python3 -c 'import sys; sys.stderr.write(("ordinary-stderr-noise-line-0123456789abcdef\n") * 2048); sys.stderr.flush()'
touch "{}"
sleep 30
"#,
            ready.display()
        );
        fs::write(dir.join("bundle/cli"), script)?;
        fs::set_permissions(dir.join("bundle/cli"), fs::Permissions::from_mode(0o700))?;
        let bwrap = dir.join("bwrap");
        fs::write(
            &bwrap,
            "#!/bin/bash\nset -eu\ndir=\"$(dirname \"$0\")\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift 2\nexec bash \"$dir/bundle/cli\" \"$@\"\n",
        )?;
        fs::set_permissions(&bwrap, fs::Permissions::from_mode(0o700))?;

        let cgroups = CgroupManager::with_mode(dir.join("cg"), CgroupMode::FallbackPgroup)?;
        let mut child = ManagedChild::spawn(SpawnOptions {
            bwrap_bin: bwrap,
            profile: BwrapProfile::Login {
                ephemeral_home: dir.join("home"),
                credentials: CredentialsMount {
                    host_dir: dir.join("profile"),
                    container_target: "/home/runner/.gemini".into(),
                    extra_env: vec![],
                },
                cli_bundle: CliBundleMount {
                    host_bundle_dir: dir.join("bundle"),
                    entrypoint_rel: "cli".into(),
                },
                args: vec![],
                uid: 1000,
            },
            cgroup: None,
            stdin_mode: StdinMode::Piped,
            umask_077: true,
        })?;

        let mut wire = Wire::attach(&mut child, 1 << 20)?;
        tokio::time::timeout(Duration::from_secs(5), async {
            while !ready.exists()
                || wire.stderr_text().contains("AGY_ERROR:")
                || wire.stderr_text().is_empty()
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await?;

        assert!(
            !wire.stderr_text().contains("AGY_ERROR:"),
            "rolling 64 KiB buffer should have evicted the AGY_ERROR line before polling"
        );

        let delivered = tokio::time::timeout(Duration::from_secs(3), wire.read_or_agy_error())
            .await?
            .map_err(|e| format!("expected AGY_ERROR delivery, got error: {e}"))?;
        let agy_line = match delivered {
            Err(line) => line,
            Ok(val) => {
                return Err(format!("expected AGY_ERROR line, got stdout JSON: {val}").into());
            }
        };

        let mut account = test_fixtures::account(ProviderKind::Agy, dir.join("profile"));
        account.quota_scope_id = "scope-gemini".into();
        let routing_policy = test_fixtures::routing_policy(vec![ProviderKind::Agy]);
        let preset: AgentPreset = serde_json::from_value(serde_json::json!({
            "slug": "test",
            "version": 1,
            "title": "Test",
            "system_prompt": "sys",
            "preferred_models": {"agy": "gemini-4-hydrogen"},
            "reasoning_effort": "medium",
            "max_reasoning_effort": "high",
            "sandbox_policy": "doc_read",
            "allowed_tools": [],
        }))?;
        let compiled_preset = PresetCompiler::compile(
            &account,
            &preset,
            &TenantContext {
                routing_policy: routing_policy.clone(),
                project_instructions: String::new(),
            },
            &serde_json::json!({}),
            60,
        )?;
        let job_ctx = test_fixtures::job_context(
            account.owner_tenant_id.unwrap_or_else(TenantId::new_v4),
            dir.to_path_buf(),
            routing_policy,
        );
        let req = CliInvokeRequest {
            lease: test_fixtures::lease(account.account_id),
            account,
            job_ctx: Arc::new(job_ctx),
            compiled_preset,
            prompt_turn_text: BOOTSTRAP_PROMPT.into(),
            remaining_deadline: Duration::from_secs(10),
            cancel_token: CancellationToken::new(),
            quota_scope_id: "scope-gemini".into(),
        };

        let classified = classify_agy_stderr(&req, &agy_line, true);
        assert!(
            matches!(
                classified,
                Some(CliInvokeError::QuotaRefusal {
                    ref model_group,
                    retry_after_secs: Some(120),
                    ..
                }) if model_group.as_deref() == Some("gemini")
            ),
            "expected QuotaRefusal from preserved AGY_ERROR line, got: {classified:?}"
        );

        child.stop_tree(&cgroups, Duration::from_millis(50)).await?;
        Ok(())
    }
}
