use std::{path::PathBuf, sync::Arc, time::Duration};

use agenthub_core::{
    config::{CgroupMode, ExternalValidatorConfig},
    errors::{DomainError, ValidationDiagnostic},
    validation::{ResponseValidator, truncate_diagnostics},
};
use agenthub_sandbox::{
    BwrapProfile, CgroupLimits, CgroupManager, ManagedChild, PackMount, SpawnOptions, StdinMode,
    ValidatorLimits,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    sync::Semaphore,
};
use uuid::Uuid;

const STDERR_TAIL_BYTES: usize = 8192;
const VALIDATOR_PIDS_MAX: u32 = 64;
const CGROUP_CLEANUP_GRACE: Duration = Duration::from_secs(5);
const CGROUP_CLEANUP_RETRY_GRACE: Duration = Duration::from_secs(2);
const CGROUP_BG_CLEANUP_ATTEMPTS: usize = 5;
const CGROUP_BG_CLEANUP_BACKOFF: Duration = Duration::from_secs(2);

struct ValidatorCgroupGuard {
    mgr: Arc<CgroupManager>,
    path: PathBuf,
    armed: bool,
}

impl ValidatorCgroupGuard {
    fn new(mgr: Arc<CgroupManager>, path: PathBuf) -> Self {
        Self {
            mgr,
            path,
            armed: true,
        }
    }

    async fn try_kill_and_remove(
        mgr: &CgroupManager,
        path: &std::path::Path,
        grace: Duration,
    ) -> std::io::Result<()> {
        match mgr.kill_and_remove(path, grace).await {
            Ok(()) => Ok(()),
            Err(err)
                if err.kind() == std::io::ErrorKind::NotFound
                    && !tokio::fs::try_exists(path).await.unwrap_or(true) =>
            {
                Ok(())
            }
            Err(err) => Err(err),
        }
    }

    async fn cleanup(mut self) {
        if Self::try_kill_and_remove(&self.mgr, &self.path, CGROUP_CLEANUP_GRACE)
            .await
            .is_ok()
        {
            self.armed = false;
            return;
        }
        // Retry once after a short delay to absorb transient cgroup teardown races.
        tokio::time::sleep(Duration::from_millis(100)).await;
        match Self::try_kill_and_remove(&self.mgr, &self.path, CGROUP_CLEANUP_RETRY_GRACE).await {
            Ok(()) => {
                self.armed = false;
            }
            Err(err) => {
                tracing::warn!(
                    cgroup = %self.path.display(),
                    error = %err,
                    "failed to clean up validator cgroup; leaving guard armed and scheduling bounded background retry"
                );
                // Keep `self.armed = true` so `Drop` also attempts an immediate kill + rmdir,
                // and schedule bounded asynchronous retries on the active runtime.
                if let Ok(handle) = tokio::runtime::Handle::try_current() {
                    let mgr = self.mgr.clone();
                    let path = self.path.clone();
                    handle.spawn(async move {
                        for attempt in 1..=CGROUP_BG_CLEANUP_ATTEMPTS {
                            tokio::time::sleep(CGROUP_BG_CLEANUP_BACKOFF).await;
                            match Self::try_kill_and_remove(&mgr, &path, CGROUP_CLEANUP_RETRY_GRACE)
                                .await
                            {
                                Ok(()) => return,
                                Err(retry_err) if attempt == CGROUP_BG_CLEANUP_ATTEMPTS => {
                                    tracing::warn!(
                                        cgroup = %path.display(),
                                        error = %retry_err,
                                        "background validator cgroup cleanup exhausted retries"
                                    );
                                }
                                Err(_) => {}
                            }
                        }
                    });
                }
            }
        }
    }
}

impl Drop for ValidatorCgroupGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = std::fs::write(self.path.join("cgroup.kill"), "1");
            let _ = std::fs::remove_dir(&self.path);
        }
    }
}

pub struct ExternalCommandValidator {
    cfg: ExternalValidatorConfig,
    pack: PackMount,
    snapshot_dir: PathBuf,
    bwrap_bin: PathBuf,
    cgroups: Option<Arc<CgroupManager>>,
    has_config: bool,
    has_schema: bool,
    sem: Arc<Semaphore>,
}

impl ExternalCommandValidator {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cfg: ExternalValidatorConfig,
        pack: PackMount,
        snapshot_dir: PathBuf,
        bwrap_bin: PathBuf,
        cgroups: Option<Arc<CgroupManager>>,
        has_config: bool,
        has_schema: bool,
        sem: Arc<Semaphore>,
    ) -> Self {
        Self {
            cfg,
            pack,
            snapshot_dir,
            bwrap_bin,
            cgroups,
            has_config,
            has_schema,
            sem,
        }
    }

    fn build_args(&self) -> Vec<String> {
        let mut args = self.cfg.args.clone();
        args.push("--workspace".into());
        args.push("/workspace".into());
        if self.has_config {
            args.push("--config".into());
            args.push("/workspace/validator_config.json".into());
        }
        if self.has_schema {
            args.push("--schema".into());
            args.push("/workspace/schema.json".into());
        }
        args
    }

    async fn run_async(&self, raw_json: &str) -> Result<(), DomainError> {
        let _permit = self.sem.acquire().await.map_err(|_| {
            DomainError::ValidatorExecutionFailed("validator semaphore closed".into())
        })?;

        let (cgroup, cgroup_guard) = match &self.cgroups {
            Some(mgr) if mgr.mode() == CgroupMode::StrictV2 => {
                let leaf_name = format!("validator-{}", Uuid::new_v4());
                let handle = mgr
                    .create_leaf(
                        &leaf_name,
                        &CgroupLimits {
                            memory_max_bytes: self.cfg.max_memory_bytes,
                            pids_max: VALIDATOR_PIDS_MAX,
                            cpu_quota_us: 200_000,
                            cpu_period_us: 100_000,
                        },
                    )
                    .map_err(|e| {
                        DomainError::ValidatorExecutionFailed(format!(
                            "failed to create validator cgroup: {e}"
                        ))
                    })?;
                let guard = ValidatorCgroupGuard::new(mgr.clone(), handle.path.clone());
                (Some(handle), Some(guard))
            }
            _ => (None, None),
        };

        let result = async {
            let profile = BwrapProfile::Validator {
                pack: self.pack.clone(),
                snapshot_dir: self.snapshot_dir.clone(),
                exec_rel_path: self.cfg.binary_rel_path.clone(),
                args: self.build_args(),
                limits: ValidatorLimits {
                    max_memory_bytes: self.cfg.max_memory_bytes,
                    timeout_secs: self.cfg.timeout_secs,
                },
            };

            let mut managed = ManagedChild::spawn(SpawnOptions {
                bwrap_bin: self.bwrap_bin.clone(),
                profile,
                cgroup,
                stdin_mode: StdinMode::Piped,
                umask_077: true,
            })
            .map_err(|e| {
                DomainError::ValidatorExecutionFailed(format!("failed to spawn validator: {e}"))
            })?;

            let identity = managed.identity;
            let mut stdin = managed.child.stdin.take();
            let Some(stdout) = managed.child.stdout.take() else {
                let _ = identity.kill_group();
                let _ = managed.child.kill().await;
                let _ = managed.child.wait().await;
                return Err(DomainError::ValidatorExecutionFailed(
                    "missing validator stdout pipe".into(),
                ));
            };
            let Some(stderr) = managed.child.stderr.take() else {
                let _ = identity.kill_group();
                let _ = managed.child.kill().await;
                let _ = managed.child.wait().await;
                return Err(DomainError::ValidatorExecutionFailed(
                    "missing validator stderr pipe".into(),
                ));
            };

            let payload = raw_json.as_bytes().to_vec();
            let max_stdout = self.cfg.max_stdout_bytes as usize;
            let timeout = Duration::from_secs(u64::from(self.cfg.timeout_secs));

            let io_future = async {
                let write_fut = async {
                    if let Some(mut writer) = stdin.take() {
                        let _ = writer.write_all(&payload).await;
                        let _ = writer.shutdown().await;
                    }
                };
                let stdout_fut = read_capped(stdout, max_stdout);
                let stderr_fut = read_tail(stderr, STDERR_TAIL_BYTES);
                let (_, stdout_res, stderr_res, status_res) =
                    tokio::join!(write_fut, stdout_fut, stderr_fut, managed.child.wait());
                (stdout_res, stderr_res, status_res)
            };

            let (stdout_res, stderr_res, status_res) =
                match tokio::time::timeout(timeout, io_future).await {
                    Ok(res) => res,
                    Err(_) => {
                        let _ = identity.kill_group();
                        let _ = managed.child.kill().await;
                        let _ = managed.child.wait().await;
                        return Err(DomainError::ValidatorExecutionFailed(format!(
                            "validator '{}' timed out after {}s",
                            self.cfg.binary_rel_path.display(),
                            self.cfg.timeout_secs
                        )));
                    }
                };

            let stderr_tail = stderr_res.unwrap_or_default();
            if !stderr_tail.is_empty() {
                tracing::warn!(
                    pack_id = %self.pack.pack_id,
                    binary = %self.cfg.binary_rel_path.display(),
                    stderr = %String::from_utf8_lossy(&stderr_tail),
                    "external validator stderr"
                );
            }

            let (stdout_bytes, stdout_exceeded) = stdout_res.map_err(|e| {
                DomainError::ValidatorExecutionFailed(format!("validator stdout read error: {e}"))
            })?;
            if stdout_exceeded {
                return Err(DomainError::ValidatorExecutionFailed(format!(
                    "validator stdout exceeded {} bytes",
                    self.cfg.max_stdout_bytes
                )));
            }

            let status = status_res.map_err(|e| {
                DomainError::ValidatorExecutionFailed(format!("validator wait error: {e}"))
            })?;

            match status.code() {
                Some(0) => {
                    let diags: Vec<ValidationDiagnostic> = serde_json::from_slice(&stdout_bytes)
                        .map_err(|e| {
                            DomainError::ValidatorExecutionFailed(format!(
                                "validator exited 0 with invalid JSON stdout: {e}"
                            ))
                        })?;
                    if diags.is_empty() {
                        Ok(())
                    } else {
                        Err(DomainError::ValidatorExecutionFailed(
                            "validator exited 0 with non-empty diagnostics".into(),
                        ))
                    }
                }
                Some(2) => {
                    let mut diags: Vec<ValidationDiagnostic> =
                        serde_json::from_slice(&stdout_bytes).map_err(|e| {
                            DomainError::ValidatorExecutionFailed(format!(
                                "validator exited 2 with invalid JSON stdout: {e}"
                            ))
                        })?;
                    if diags.is_empty() {
                        return Err(DomainError::ValidatorExecutionFailed(
                            "validator exited 2 with empty diagnostics".into(),
                        ));
                    }
                    for d in &mut diags {
                        clamp_diagnostic(d);
                    }
                    Err(DomainError::ValidationFailed {
                        diagnostics: truncate_diagnostics(diags),
                    })
                }
                other => Err(DomainError::ValidatorExecutionFailed(format!(
                    "validator exited with status {other:?}"
                ))),
            }
        }
        .await;

        if let Some(guard) = cgroup_guard {
            guard.cleanup().await;
        }
        result
    }
}

impl ResponseValidator for ExternalCommandValidator {
    fn validate(&self, raw_json: &str) -> Result<(), Vec<ValidationDiagnostic>> {
        match self.try_validate(raw_json) {
            Ok(()) => Ok(()),
            Err(DomainError::ValidationFailed { diagnostics }) => Err(diagnostics),
            Err(other) => Err(vec![ValidationDiagnostic {
                rule: "validator_execution_failed".into(),
                json_pointer: String::new(),
                source_ref: None,
                expected: None,
                actual: None,
                message: truncate_str(&other.to_string(), 2048),
            }]),
        }
    }

    fn try_validate(&self, raw_json: &str) -> Result<(), DomainError> {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.block_on(self.run_async(raw_json))
        } else {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| {
                    DomainError::ValidatorExecutionFailed(format!(
                        "failed to build runtime for validator: {e}"
                    ))
                })?;
            rt.block_on(self.run_async(raw_json))
        }
    }
}

async fn read_capped<R: AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> std::io::Result<(Vec<u8>, bool)> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            return Ok((buf, false));
        }
        if buf.len() + n > max_bytes {
            return Ok((buf, true));
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

async fn read_tail<R: AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> std::io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            return Ok(buf);
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > max_bytes {
            let drain = buf.len() - max_bytes;
            buf.drain(..drain);
        }
    }
}

fn clamp_diagnostic(d: &mut ValidationDiagnostic) {
    d.rule = truncate_str(&d.rule, 128);
    d.json_pointer = truncate_str(&d.json_pointer, 512);
    d.source_ref = d.source_ref.as_deref().map(|s| truncate_str(s, 512));
    d.expected = d.expected.as_deref().map(|s| truncate_str(s, 2048));
    d.actual = d.actual.as_deref().map(|s| truncate_str(s, 2048));
    d.message = truncate_str(&d.message, 2048);
}

fn truncate_str(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}
