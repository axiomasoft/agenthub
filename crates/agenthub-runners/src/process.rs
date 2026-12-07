use crate::{agy, claude, codex, gemini, grok, types::*};
use agenthub_core::{
    TraceContext,
    errors::TimeoutStage,
    models::{ProviderKind, SandboxPolicy},
};
use agenthub_sandbox::{
    BwrapProfile, CgroupHandle, CgroupManager, CgroupMode, CliBundleMount, CredentialsMount,
    ManagedChild, SpawnOptions, StdinMode,
};
use std::{path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    time::{Instant, timeout},
};

/// Host resources already allocated for a single leased account and attempt.
#[derive(Clone)]
pub struct CliSandbox {
    pub bwrap_bin: PathBuf,
    pub bundle: CliBundleMount,
    pub ephemeral_home: PathBuf,
    pub out_dir: PathBuf,
    pub uid: u32,
    pub scratch_size_bytes: u64,
    pub cgroups: CgroupManager,
    pub leaf: Option<CgroupHandle>,
    pub termination_grace: Duration,
    pub max_result_artifact_bytes: u64,
}

impl CliSandbox {
    pub(crate) fn spawn(
        &self,
        req: &CliInvokeRequest,
        args: Vec<String>,
        stdin_mode: StdinMode,
    ) -> WireResult<ManagedChild> {
        let preset = &req.compiled_preset;
        if preset.provider != req.account.provider
            || req.account.account_id != req.lease.account_id
            || preset.sandbox_policy != req.job_ctx.sandbox_policy
        {
            return Err(fault("compiled policy, job and lease disagree"));
        }
        let target = match preset.provider {
            ProviderKind::Codex => "/home/runner/.codex",
            ProviderKind::Claude => "/home/runner/.claude",
            ProviderKind::Gemini | ProviderKind::Agy => "/home/runner/.gemini",
            ProviderKind::Grok => "/home/runner/.grok",
            ProviderKind::OpenAi | ProviderKind::OpenAiCompatible => {
                return Err(fault("expected a CLI account"));
            }
        };
        let mut extra_env: Vec<(String, String)> = preset.cli_env.clone().into_iter().collect();
        if let Some(tp) = &req.job_ctx.traceparent {
            let child_tp = TraceContext::parse(tp)
                .map(|ctx| ctx.child_span("cli", 0).to_header_value())
                .unwrap_or_else(|| tp.clone());
            extra_env.push(("TRACEPARENT".into(), child_tp));
        }
        let credentials = CredentialsMount {
            host_dir: req.account.profile_dir.clone(),
            container_target: target.into(),
            extra_env,
        };
        let profile = match preset.sandbox_policy {
            SandboxPolicy::DocRead => BwrapProfile::DocRead {
                ephemeral_home: self.ephemeral_home.clone(),
                credentials,
                snapshot_dir: req.job_ctx.snapshot_dir.clone(),
                out_dir: self.out_dir.clone(),
                cli_bundle: self.bundle.clone(),
                args,
                uid: self.uid,
            },
            SandboxPolicy::WorkspaceCompute => BwrapProfile::WorkspaceCompute {
                ephemeral_home: self.ephemeral_home.clone(),
                credentials,
                snapshot_dir: req.job_ctx.snapshot_dir.clone(),
                out_dir: self.out_dir.clone(),
                cli_bundle: self.bundle.clone(),
                args,
                uid: self.uid,
                scratch_size_bytes: self.scratch_size_bytes,
            },
        };
        self.launch(profile, stdin_mode)
    }
    pub(crate) fn launch(
        &self,
        profile: BwrapProfile,
        stdin_mode: StdinMode,
    ) -> WireResult<ManagedChild> {
        if self.cgroups.mode() == CgroupMode::StrictV2 && self.leaf.is_none() {
            return Err(fault("missing attempt cgroup"));
        }
        ManagedChild::spawn(SpawnOptions {
            bwrap_bin: self.bwrap_bin.clone(),
            profile,
            stdin_mode,
            cgroup: self.leaf.clone(),
            umask_077: true,
        })
        .map_err(fault)
    }
    pub(crate) async fn stop(&self, child: &mut ManagedChild) -> WireResult<()> {
        child
            .stop_tree(&self.cgroups, self.termination_grace)
            .await
            .map_err(|e| CliInvokeError::CleanupPending(e.to_string()))
    }
}

pub(crate) async fn bounded(mut pipe: impl AsyncRead + Unpin, limit: u64) -> WireResult<Vec<u8>> {
    let mut buf = Vec::new();
    (&mut pipe)
        .take(limit.saturating_add(1))
        .read_to_end(&mut buf)
        .await
        .map_err(unknown)?;
    if buf.len() as u64 > limit {
        Err(unknown("CLI output exceeds byte limit"))
    } else {
        Ok(buf)
    }
}
pub(crate) fn remaining(req: &CliInvokeRequest) -> Duration {
    req.remaining_deadline.min(
        (req.job_ctx.deadline_at - chrono::Utc::now())
            .to_std()
            .unwrap_or_default(),
    )
}

pub async fn invoke_cold(
    req: &CliInvokeRequest,
    sandbox: &CliSandbox,
) -> WireResult<CliInvokeOutput> {
    invoke_cold_with_fence(req, sandbox, None).await
}

pub(crate) async fn invoke_cold_with_fence(
    req: &CliInvokeRequest,
    sandbox: &CliSandbox,
    db: Option<&sqlx::PgPool>,
) -> WireResult<CliInvokeOutput> {
    let start = Instant::now();
    if req.cancel_token.is_cancelled() {
        return Err(CliInvokeError::Cancelled);
    }
    if remaining(req).is_zero() {
        return Err(CliInvokeError::Timeout {
            stage: TimeoutStage::JobDeadline,
        });
    }
    let args = req
        .compiled_preset
        .cold_turn_args(&req.prompt_turn_text, remaining(req).as_secs())
        .map_err(fault)?;
    if req.account.provider == ProviderKind::Codex {
        match std::fs::remove_file(sandbox.out_dir.join("result.json")) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(fault(e)),
            _ => (),
        }
    }
    let mut child = sandbox.spawn(req, args, StdinMode::Null)?;
    let mut identity_recorded = false;
    let call = async {
        if let Some(pool) = db {
            record_identity(pool, &req.lease.fence(), &child).await?;
            identity_recorded = true;
        }
        let stdout = child
            .child
            .stdout
            .take()
            .ok_or_else(|| fault("missing stdout"))?;
        let stderr = child
            .child
            .stderr
            .take()
            .ok_or_else(|| fault("missing stderr"))?;
        let wait = async { child.child.wait().await.map_err(unknown) };
        let (out, err, status) = tokio::try_join!(
            bounded(stdout, sandbox.max_result_artifact_bytes),
            bounded(stderr, 1024 * 1024),
            wait
        )?;
        let msg = String::from_utf8_lossy(&err);
        if req.account.provider == ProviderKind::Agy {
            let detail: serde_json::Value = msg
                .lines()
                .find_map(|line| {
                    line.strip_prefix("AGY_ERROR:")
                        .and_then(|s| serde_json::from_str(s).ok())
                })
                .unwrap_or_default();
            if status.code() == Some(3)
                || detail["canonical_status"] == "RESOURCE_EXHAUSTED"
                || detail["error_code"] == 429
            {
                return Err(wire_error(req, "RESOURCE_EXHAUSTED", &detail));
            }
        }
        if !msg.is_empty()
            && (!status.success()
                || out.is_empty()
                || msg.lines().any(|s| s.starts_with("AGY_ERROR:")))
        {
            let e = wire_error(req, &msg, &serde_json::Value::Null);
            if !matches!(e, CliInvokeError::ProcessFault(_)) {
                return Err(e);
            }
        }
        let mut output = match req.account.provider {
            ProviderKind::Agy => agy::parse(req, &json(&out)?),
            ProviderKind::Claude => claude::parse(req, &json(&out)?),
            ProviderKind::Gemini => gemini::parse(req, &json(&out)?),
            ProviderKind::Grok => grok::parse(req, &json(&out)?),
            ProviderKind::Codex => codex::parse(
                req,
                &out,
                &sandbox.out_dir,
                sandbox.max_result_artifact_bytes,
            ),
            ProviderKind::OpenAi | ProviderKind::OpenAiCompatible => {
                Err(fault("expected CLI provider"))
            }
        }?;
        if !status.success() {
            return Err(fault(format!("CLI exited {status}")));
        }
        output.duration_ms = start.elapsed().as_millis() as u64;
        Ok(output)
    };
    let result = tokio::select! {
        biased;
        _ = req.cancel_token.cancelled() => Err(CliInvokeError::Cancelled),
        r = timeout(remaining(req),call) => r.unwrap_or(Err(CliInvokeError::Timeout { stage: TimeoutStage::JobDeadline })),
    };
    sandbox.stop(&mut child).await?;
    if let Some(pool) = db
        && identity_recorded
    {
        agenthub_db::lease::clear_stopped_process_group(
            pool,
            &req.lease.fence(),
            child.identity.pgid,
            child.identity.start_ticks,
        )
        .await
        .map_err(storage)?;
    }
    result
}

pub(crate) async fn record_identity(
    pool: &sqlx::PgPool,
    fence: &agenthub_db::lease::LeaseFence,
    child: &ManagedChild,
) -> WireResult<()> {
    let id = child.identity;
    if agenthub_db::lease::record_process_group(pool, fence, id.pgid, id.start_ticks)
        .await
        .map_err(storage)?
    {
        Ok(())
    } else {
        Err(CliInvokeError::LeaseLost)
    }
}
