use crate::{agy, claude, codex, gemini, grok, types::*};
use agenthub_core::{
    TraceContext,
    errors::TimeoutStage,
    models::{ProviderKind, SandboxPolicy},
};
use agenthub_sandbox::{
    BwrapProfile, CgroupHandle, CgroupManager, CgroupMode, CliBundleMount, CredentialsMount,
    HostSpawnOptions, ManagedChild, PackMount, SpawnOptions, StdinMode,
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
    pub host_binary: Option<PathBuf>,
    pub packs: Vec<PackMount>,
    pub ephemeral_home: PathBuf,
    pub out_dir: PathBuf,
    pub uid: u32,
    pub scratch_size_bytes: u64,
    pub cgroups: CgroupManager,
    pub leaf: Option<CgroupHandle>,
    pub termination_grace: Duration,
    pub max_result_artifact_bytes: u64,
}

pub(crate) struct IsolatedCredentialsGuard {
    path: PathBuf,
    armed: bool,
}

impl IsolatedCredentialsGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }

    pub(crate) async fn cleanup(mut self) {
        self.armed = false;
        let path = self.path.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = agenthub_sandbox::workspace::remove_dir_thawed(&path);
        })
        .await;
    }
}

impl Drop for IsolatedCredentialsGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = agenthub_sandbox::workspace::remove_dir_thawed(&self.path);
        }
    }
}

impl CliSandbox {
    pub(crate) async fn spawn(
        &self,
        req: &CliInvokeRequest,
        mut args: Vec<String>,
        stdin_mode: StdinMode,
    ) -> WireResult<(ManagedChild, Option<IsolatedCredentialsGuard>)> {
        let preset = &req.compiled_preset;
        if preset.provider != req.account.provider
            || req.account.account_id != req.lease.account_id
            || preset.sandbox_policy != req.job_ctx.sandbox_policy
        {
            return Err(fault("compiled policy, job and lease disagree"));
        }
        if let Some(host_binary) = &self.host_binary {
            if self.cgroups.mode() == CgroupMode::StrictV2 && self.leaf.is_none() {
                return Err(fault("missing attempt cgroup"));
            }
            let snapshot_dir = req.job_ctx.snapshot_dir.clone();
            let out_dir = self.out_dir.clone();
            let ephemeral_home = self.ephemeral_home.clone();
            let guard = tokio::task::spawn_blocking(move || {
                prepare_host_workspace(&snapshot_dir, &out_dir, &ephemeral_home)
            })
            .await
            .map_err(|e| fault(format!("host workspace task failed: {e}")))?
            .map_err(|e| fault(format!("failed to prepare host workspace: {e}")))?;
            let ws_str = guard.path().to_string_lossy().into_owned();
            let out_str = self.out_dir.to_string_lossy().into_owned();
            let mut rewritten_args: Vec<String> = args
                .into_iter()
                .map(|arg| rewrite_host_paths(&arg, &ws_str, &out_str))
                .collect();
            codex::configure_document_reader(req, &mut rewritten_args, Some(&ws_str))?;
            let mut host_env: Vec<(String, String)> = preset
                .cli_env
                .iter()
                .map(|(k, v)| (k.clone(), rewrite_host_paths(v, &ws_str, &out_str)))
                .collect();
            if let Some(tp) = &req.job_ctx.traceparent {
                let child_tp = TraceContext::parse(tp)
                    .map(|ctx| ctx.child_span("cli", 0).to_header_value())
                    .unwrap_or_else(|| tp.clone());
                host_env.push(("TRACEPARENT".into(), child_tp));
            }
            let child = ManagedChild::spawn_host(HostSpawnOptions {
                binary: host_binary.clone(),
                args: rewritten_args,
                current_dir: guard.path().to_path_buf(),
                extra_env: host_env,
                cgroup: self.leaf.clone(),
                stdin_mode,
                umask_077: true,
            })
            .map_err(fault)?;
            return Ok((child, Some(guard)));
        }
        codex::configure_document_reader(req, &mut args, None)?;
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
        if preset.provider == ProviderKind::Agy
            && !extra_env.iter().any(|(k, _)| k == "XDG_CONFIG_HOME")
        {
            extra_env.push(("XDG_CONFIG_HOME".into(), AGY_XDG_CONFIG_HOME.into()));
        }
        if let Some(tp) = &req.job_ctx.traceparent {
            let child_tp = TraceContext::parse(tp)
                .map(|ctx| ctx.child_span("cli", 0).to_header_value())
                .unwrap_or_else(|| tp.clone());
            extra_env.push(("TRACEPARENT".into(), child_tp));
        }
        let is_agy = preset.provider == ProviderKind::Agy;
        let (host_dir, isolated_creds) = if req.account.max_concurrency > 1 {
            let source = req.account.profile_dir.clone();
            let ephemeral_home = self.ephemeral_home.clone();
            let guard = tokio::task::spawn_blocking(move || {
                let guard = prepare_isolated_credentials_dir(&source, &ephemeral_home)?;
                if is_agy {
                    let _ = std::fs::create_dir(guard.path().join("xdg-config"));
                }
                Ok::<_, std::io::Error>(guard)
            })
            .await
            .map_err(|e| fault(format!("isolated profile task failed: {e}")))?
            .map_err(|e| fault(format!("failed to prepare isolated profile dir: {e}")))?;
            let dest = guard.path().to_path_buf();
            (dest, Some(guard))
        } else {
            if is_agy {
                let _ = std::fs::create_dir_all(req.account.profile_dir.join("xdg-config"));
            }
            (req.account.profile_dir.clone(), None)
        };
        let credentials = CredentialsMount {
            host_dir,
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
                packs: self.packs.clone(),
                args,
                uid: self.uid,
            },
            SandboxPolicy::WorkspaceCompute => BwrapProfile::WorkspaceCompute {
                ephemeral_home: self.ephemeral_home.clone(),
                credentials,
                snapshot_dir: req.job_ctx.snapshot_dir.clone(),
                out_dir: self.out_dir.clone(),
                cli_bundle: self.bundle.clone(),
                packs: self.packs.clone(),
                probe_binary: None,
                args,
                uid: self.uid,
                scratch_size_bytes: self.scratch_size_bytes,
            },
        };
        let child = self.launch(profile, stdin_mode)?;
        Ok((child, isolated_creds))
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

pub(crate) const AGY_XDG_CONFIG_HOME: &str = "/home/runner/.gemini/xdg-config";

pub(crate) fn rewrite_host_paths(input: &str, host_workspace: &str, host_out: &str) -> String {
    input
        .replace("/workspace", host_workspace)
        .replace("/out", host_out)
}

fn prepare_host_workspace(
    snapshot_dir: &std::path::Path,
    out_dir: &std::path::Path,
    ephemeral_home: &std::path::Path,
) -> std::io::Result<IsolatedCredentialsGuard> {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let parent = ephemeral_home.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "ephemeral_home has no parent directory",
        )
    })?;
    let dest = parent.join("host_workspace");
    let guard = IsolatedCredentialsGuard::new(dest.clone());
    agenthub_sandbox::workspace::remove_dir_thawed(&dest)?;
    std::fs::create_dir(&dest)?;
    std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o700))?;
    let ws_str = dest.to_string_lossy().into_owned();
    let out_str = out_dir.to_string_lossy().into_owned();
    if snapshot_dir.exists() {
        for entry in std::fs::read_dir(snapshot_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            let src_path = entry.path();
            let dst_path = dest.join(&name);
            let meta = std::fs::symlink_metadata(&src_path)?;
            let is_rewritten_file = matches!(
                name_str.as_ref(),
                "manifest.json"
                    | "AGENTS.md"
                    | "AGENTS.override.md"
                    | "system_prompt.md"
                    | "task_instructions.md"
            );
            let is_rewritten_dir = matches!(name_str.as_ref(), ".agents" | ".gemini");
            if is_rewritten_file && meta.file_type().is_file() {
                let text = std::fs::read_to_string(&src_path)?;
                std::fs::write(&dst_path, rewrite_host_paths(&text, &ws_str, &out_str))?;
            } else if is_rewritten_dir && meta.file_type().is_dir() {
                copy_dir_rewriting_paths(&src_path, &dst_path, &ws_str, &out_str)?;
            } else {
                symlink(&src_path, &dst_path)?;
            }
        }
    }
    Ok(guard)
}

fn copy_dir_rewriting_paths(
    src: &std::path::Path,
    dst: &std::path::Path,
    host_workspace: &str,
    host_out: &str,
) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(dst)?;
    std::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o700))?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        let meta = std::fs::symlink_metadata(&src_path)?;
        if meta.file_type().is_dir() {
            copy_dir_rewriting_paths(&src_path, &dst_path, host_workspace, host_out)?;
        } else if meta.file_type().is_file() {
            if let Ok(text) = std::fs::read_to_string(&src_path) {
                std::fs::write(
                    &dst_path,
                    rewrite_host_paths(&text, host_workspace, host_out),
                )?;
            } else {
                std::fs::copy(&src_path, &dst_path)?;
            }
        }
    }
    Ok(())
}

fn prepare_isolated_credentials_dir(
    source_profile_dir: &std::path::Path,
    ephemeral_home: &std::path::Path,
) -> std::io::Result<IsolatedCredentialsGuard> {
    let parent = ephemeral_home.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "ephemeral_home has no parent directory",
        )
    })?;
    let dest = parent.join("credentials");
    // Arm the guard before creating or copying so cancellation or partial copy
    // errors always remove the credentials copy.
    let guard = IsolatedCredentialsGuard::new(dest.clone());
    agenthub_sandbox::workspace::remove_dir_thawed(&dest)?;
    copy_dir_recursive_no_locks(source_profile_dir, &dest)?;
    Ok(guard)
}

fn copy_dir_recursive_no_locks(
    src: &std::path::Path,
    dst: &std::path::Path,
) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    // Use `create_dir` (not `create_dir_all`) so a cancelled copy can never
    // recreate an outer attempt/session directory that has already been dropped.
    std::fs::create_dir(dst)?;
    std::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o700))?;
    if !src.exists() {
        return Ok(());
    }
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if name_str.ends_with(".lock")
            || name_str.ends_with("-journal")
            || name_str.ends_with("-wal")
            || name_str.ends_with("-shm")
        {
            continue;
        }
        let src_path = entry.path();
        let dst_path = dst.join(&name);
        let meta = std::fs::symlink_metadata(&src_path)?;
        if meta.file_type().is_dir() {
            copy_dir_recursive_no_locks(&src_path, &dst_path)?;
        } else if meta.file_type().is_file() {
            std::fs::copy(&src_path, &dst_path)?;
            let mode = meta.permissions().mode() & 0o700;
            std::fs::set_permissions(&dst_path, std::fs::Permissions::from_mode(mode.max(0o600)))?;
        }
    }
    Ok(())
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
    let reads = agenthub_sandbox::workspace::AttachmentReads::start(&req.job_ctx.snapshot_dir);
    let (mut child, isolated_creds) = sandbox.spawn(req, args, StdinMode::Null).await?;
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
        if req.account.provider == ProviderKind::Agy && status.code() == Some(3) {
            let detail = parse_agy_error_detail(&msg).unwrap_or_default();
            return Err(wire_error(req, "RESOURCE_EXHAUSTED", &detail));
        }
        let process_failed =
            !status.success() || out.is_empty() || msg.lines().any(|s| s.starts_with("AGY_ERROR:"));
        if let Some(e) = classify_agy_stderr(req, &msg, process_failed) {
            return Err(e);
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
        output.read_attachment_ids =
            reads.and_then(agenthub_sandbox::workspace::AttachmentReads::finish);
        output.duration_ms = start.elapsed().as_millis() as u64;
        Ok(output)
    };
    let result = tokio::select! {
        biased;
        _ = req.cancel_token.cancelled() => Err(CliInvokeError::Cancelled),
        r = timeout(remaining(req),call) => r.unwrap_or(Err(CliInvokeError::Timeout { stage: TimeoutStage::JobDeadline })),
    };
    let stop_res = sandbox.stop(&mut child).await;
    if let Some(creds) = isolated_creds {
        creds.cleanup().await;
    }
    stop_res?;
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
    let cgroup_path = child
        .cgroup_path
        .as_deref()
        .map(|path| path.to_str().ok_or_else(|| fault("invalid cgroup path")))
        .transpose()?;
    if agenthub_db::lease::record_process_identity(
        pool,
        fence,
        id.pgid,
        id.start_ticks,
        cgroup_path,
    )
    .await
    .map_err(storage)?
    {
        Ok(())
    } else {
        Err(CliInvokeError::LeaseLost)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures;
    use agenthub_core::{
        TenantId,
        config::CgroupMode,
        models::AgentPreset,
        preset_compiler::{BOOTSTRAP_PROMPT, PresetCompiler, TenantContext},
    };
    use agenthub_sandbox::{CgroupManager, CliBundleMount};
    use std::{fs, os::unix::fs::PermissionsExt};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    #[tokio::test]
    async fn cold_agy_exit_3_with_non_429_agy_error_returns_quota_refusal() -> TestResult {
        for (stderr_line, expected_group, expected_retry) in [
            (
                r#"AGY_ERROR: {"canonical_status":"INTERNAL","error_code":500,"model_group":"claude_gpt","retry_after_seconds":75}"#,
                Some("claude_gpt"),
                Some(75u64),
            ),
            ("AGY_ERROR: generic stderr message", None, None),
        ] {
            let root = tempfile::tempdir()?;
            let dir = root.path();
            for sub in ["bundle", "home", "profile", "snapshot", "out"] {
                fs::create_dir(dir.join(sub))?;
            }
            fs::write(
                dir.join("bundle/cli"),
                format!("echo '{stderr_line}' >&2\nexit 3\n"),
            )?;
            fs::set_permissions(dir.join("bundle/cli"), fs::Permissions::from_mode(0o700))?;
            let bwrap = dir.join("bwrap");
            fs::write(
                &bwrap,
                "#!/bin/bash\nset -eu\ndir=\"$(dirname \"$0\")\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift 2\nexec bash \"$dir/bundle/cli\" \"$@\"\n",
            )?;
            fs::set_permissions(&bwrap, fs::Permissions::from_mode(0o700))?;

            let mut account = test_fixtures::account(ProviderKind::Agy, dir.join("profile"));
            account.quota_scope_id = "scope-agy".into();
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
            let sandbox = CliSandbox {
                bwrap_bin: bwrap,
                bundle: CliBundleMount {
                    host_bundle_dir: dir.join("bundle"),
                    entrypoint_rel: "cli".into(),
                },
                host_binary: None,
                packs: Vec::new(),
                ephemeral_home: dir.join("home"),
                out_dir: dir.join("out"),
                uid: 1000,
                scratch_size_bytes: 1 << 20,
                cgroups: CgroupManager::with_mode(dir.join("cg"), CgroupMode::FallbackPgroup)?,
                leaf: None,
                termination_grace: Duration::from_millis(50),
                max_result_artifact_bytes: 1 << 20,
            };
            let job_ctx = test_fixtures::job_context(
                account.owner_tenant_id.unwrap_or_else(TenantId::new_v4),
                dir.join("snapshot"),
                routing_policy,
            );
            let req = CliInvokeRequest {
                lease: test_fixtures::lease(account.account_id),
                account,
                job_ctx: std::sync::Arc::new(job_ctx),
                compiled_preset,
                prompt_turn_text: BOOTSTRAP_PROMPT.into(),
                remaining_deadline: Duration::from_secs(10),
                cancel_token: tokio_util::sync::CancellationToken::new(),
                quota_scope_id: "scope-agy".into(),
            };
            let err = invoke_cold(&req, &sandbox).await;
            assert!(
                matches!(
                    err,
                    Err(CliInvokeError::QuotaRefusal {
                        ref model_group,
                        retry_after_secs,
                        ..
                    }) if model_group.as_deref() == expected_group && retry_after_secs == expected_retry
                ),
                "expected QuotaRefusal for exit code 3 with stderr '{stderr_line}', got: {err:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn isolated_credentials_dir_is_disjoint_from_ephemeral_home_and_copies_without_locks()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let source = root.path().join("profile");
        let attempt = root.path().join("attempt-1");
        let ephemeral_home = attempt.join("home");
        std::fs::create_dir_all(&source)?;
        std::fs::create_dir_all(&ephemeral_home)?;
        std::fs::write(source.join("auth.json"), r#"{"ok":true}"#)?;
        std::fs::write(source.join("auth.json.lock"), "locked")?;

        let isolated_guard = prepare_isolated_credentials_dir(&source, &ephemeral_home)?;
        let isolated = isolated_guard.path().to_path_buf();
        assert!(!isolated.starts_with(&ephemeral_home));
        assert!(!ephemeral_home.starts_with(&isolated));
        assert!(isolated.join("auth.json").is_file());
        assert!(!isolated.join("auth.json.lock").exists());
        drop(isolated_guard);
        assert!(!isolated.exists());
        Ok(())
    }

    #[test]
    fn agy_xdg_config_home_points_inside_mounted_profile_dir() {
        assert_eq!(AGY_XDG_CONFIG_HOME, "/home/runner/.gemini/xdg-config");
        assert!(AGY_XDG_CONFIG_HOME.starts_with("/home/runner/.gemini/"));
    }
}
