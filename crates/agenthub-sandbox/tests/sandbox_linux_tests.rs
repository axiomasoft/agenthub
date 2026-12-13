#![cfg(target_os = "linux")]
use agenthub_core::{
    config::AgentHubConfig,
    models::{ProviderKind, SandboxPolicy},
    preset_compiler::CompiledPreset,
};
use agenthub_sandbox::{
    preflight::{ProbeRoute, StartupPreflight},
    workspace::{UploadRecord, UploadRegistry},
    *,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    error::Error,
    ffi::OsString,
    fs, io,
    os::unix::fs::{PermissionsExt, symlink},
    path::PathBuf,
    time::Duration,
};
use tempfile::{TempDir, tempdir};
use uuid::Uuid;
type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;
fn worker() -> PathBuf {
    env!("CARGO_BIN_EXE_agenthub-preflight").into()
}
struct Fixture {
    temp: TempDir,
    d: AttemptDirs,
    credentials: CredentialsMount,
    bundle: CliBundleMount,
    workspace: PathBuf,
}
impl Fixture {
    fn new() -> Result<Self> {
        // Keep the probe bundle on its binary's filesystem. Each real bwrap
        // fixture then costs one hard link, including in parallel test runs.
        let probe = worker();
        let temp = tempfile::tempdir_in(probe.parent().ok_or("missing probe binary directory")?)?;
        let d = AttemptDirs::new(temp.path(), Uuid::new_v4())?;
        let workspace = temp.path().join("snapshot");
        fs::create_dir(&workspace)?;
        fs::write(workspace.join("canary"), "safe")?;
        let creds = temp.path().join("creds");
        fs::create_dir(&creds)?;
        let bin = temp.path().join("cli");
        fs::create_dir(&bin)?;
        fs::hard_link(&probe, bin.join("cli"))?;
        Ok(Self {
            temp,
            d,
            workspace,
            credentials: CredentialsMount {
                host_dir: creds,
                container_target: "/home/runner/.codex".into(),
                extra_env: vec![],
            },
            bundle: CliBundleMount {
                host_bundle_dir: bin,
                entrypoint_rel: "cli".into(),
            },
        })
    }
    fn profile(&self, kind: &str, args: &[String]) -> BwrapProfile {
        let ephemeral_home = self.d.ephemeral_home.clone();
        let out_dir = self.d.out_dir.clone();
        let snapshot_dir = self.workspace.clone();
        let uid = rustix::process::getuid().as_raw();
        let credentials = self.credentials.clone();
        let cli_bundle = self.bundle.clone();
        let args = args.to_vec();
        match kind {
            "ingest" => BwrapProfile::Ingest {
                raw_upload_dir: snapshot_dir,
                staging_dir: out_dir,
                server_bin: worker(),
                args,
            },
            "login" => BwrapProfile::Login {
                ephemeral_home,
                credentials,
                cli_bundle,
                args,
                uid,
            },
            "doc" => BwrapProfile::DocRead {
                ephemeral_home,
                credentials,
                cli_bundle,
                packs: vec![],
                args,
                uid,
                snapshot_dir,
                out_dir,
            },
            _ => BwrapProfile::WorkspaceCompute {
                ephemeral_home,
                credentials,
                cli_bundle,
                packs: vec![],
                probe_binary: None,
                args,
                uid,
                snapshot_dir,
                out_dir,
                scratch_size_bytes: 1048576,
            },
        }
    }
    fn spawn(&self, p: BwrapProfile) -> io::Result<ManagedChild> {
        ManagedChild::spawn(SpawnOptions {
            profile: p,
            bwrap_bin: "/usr/bin/bwrap".into(),
            cgroup: None,
            stdin_mode: StdinMode::Null,
            umask_077: false,
        })
    }
}
#[test]
fn four_argv_profiles_and_bundle_confinement() -> Result {
    let mut f = Fixture::new()?;
    for kind in ["ingest", "login", "doc", "compute"] {
        let a =
            build_bwrap_args_with_seccomp(&f.profile(kind, &[]), (kind == "ingest").then_some(7))?;
        let has = |s: &str| a.iter().any(|v| v == s);
        assert!(has("--clearenv") && has("--die-with-parent"));
        assert!(!has("sh") && !has("-c") && !has("--dangerously-skip-permissions"));
        assert_eq!(has("--unshare-all"), kind == "ingest");
        assert_eq!(has("--new-session"), kind == "ingest");
        assert_eq!(has("--seccomp"), kind == "ingest");
        assert_eq!(has("--unshare-pid"), kind != "ingest");
        assert_eq!(has("--unshare-net"), kind == "ingest");
        assert_eq!(has("/scratch"), kind == "compute");
        assert_eq!(has("/home/runner"), kind != "ingest");
        let bpf = ingest_seccomp_bpf_bytes();
        assert!(!bpf.is_empty() && bpf.len().is_multiple_of(8));
        for (flag, source, target) in [
            ("--ro-bind", &f.workspace, "/workspace"),
            ("--bind", &f.d.out_dir, "/out"),
        ] {
            assert_eq!(
                a.windows(3)
                    .any(|w| w[0] == flag && w[1] == source.as_os_str() && w[2] == target),
                matches!(kind, "doc" | "compute")
            );
        }
        if kind == "compute" {
            assert!(a.windows(6).any(|w| {
                w == [
                    "--size", "1048576", "--perms", "0700", "--tmpfs", "/scratch",
                ]
                .map(OsString::from)
            }));
        }
        assert!(
            build_bwrap_args(&f.profile(kind, &["--dangerously-skip-permissions".into()])).is_err()
        );
    }
    symlink("/usr/bin/true", f.bundle.host_bundle_dir.join("escaped"))?;
    f.bundle.entrypoint_rel = "escaped".into();
    assert!(build_bwrap_args(&f.profile("login", &[])).is_err());
    Ok(())
}

#[tokio::test]
async fn real_bwrap_workspace_output_canary_and_scratch() -> Result {
    for kind in ["doc", "compute"] {
        let f = Fixture::new()?;
        let secret = f.temp.path().join("secret");
        fs::write(&secret, "secret")?;
        let args = [
            "sandbox-probe".into(),
            kind.into(),
            secret.display().to_string(),
            "1048576".into(),
        ];
        let output = f
            .spawn(f.profile(kind, &args))?
            .child
            .wait_with_output()
            .await?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(fs::read(f.d.out_dir.join("probe"))?, b"ok");
        assert!(!f.workspace.join("probe.tmp").exists());
    }
    Ok(())
}

#[tokio::test]
async fn ingest_probe_detects_unavailable_network_namespace() -> Result {
    let f = Fixture::new()?;
    let p = f.profile("ingest", &["sandbox-probe".into(), "ingest".into()]);
    let output = f.spawn(p)?.child.wait_with_output().await?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        // Some CI hosts prohibit NETLINK_ROUTE for bwrap itself. Require an
        // actual kernel denial; all other failures are regressions.
        assert!(
            stderr.contains("NETLINK_ROUTE") && stderr.contains("Operation not permitted"),
            "{stderr}"
        );
        assert!(
            std::env::var_os("AGENTHUB_REQUIRE_INGEST_NET").is_none(),
            "network namespace required: {stderr}"
        );
        eprintln!("host denied bwrap NETLINK_ROUTE; ingest readiness must be false");
    }
    Ok(())
}
#[tokio::test]
async fn fallback_terminates_tree_and_removes_attempt_home() -> Result {
    let f = Fixture::new()?;
    let entry = f.bundle.host_bundle_dir.join("tree");
    fs::write(
        &entry,
        "#!/usr/bin/python3\nimport os,time\npid=os.fork()\nif pid==0:\n open('/out/ready','w').close()\ntime.sleep(30)\n",
    )?;
    fs::set_permissions(&entry, fs::Permissions::from_mode(0o700))?;
    let mut p = f.profile("doc", &[]);
    if let BwrapProfile::DocRead { cli_bundle, .. } = &mut p {
        cli_bundle.entrypoint_rel = "tree".into();
    }
    let g = CgroupManager::with_mode(f.temp.path().into(), CgroupMode::FallbackProcessGroup)?;
    let mut child = f.spawn(p)?;
    let id = child.identity;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !f.d.out_dir.join("ready").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    assert!(!id.stopped()?);
    child.terminate(&g, Duration::from_millis(10)).await?;
    assert!(id.stopped()?);
    let root = f.d.root.clone();
    drop(f.d);
    assert!(!root.exists());
    Ok(())
}
#[test]
fn snapshot_checks_manifest_bytes_names_links_and_atomic_publish() -> Result {
    let temp = tempdir()?;
    let staging = temp.path().join("staging");
    let snapshots = temp.path().join("snapshots");
    fs::create_dir_all(staging.join("raw"))?;
    fs::create_dir(&snapshots)?;
    let job = Uuid::new_v4();
    let id = Uuid::new_v4();
    let hash = hex::encode(Sha256::digest(b"ok"));
    let registry = UploadRegistry::from([(
        id,
        UploadRecord {
            size_bytes: 2,
            sha256: hash.clone(),
        },
    )]);
    let manifest = serde_json::json!({"schema_version":"1.0","job_id":job,"created_at":"2026-01-01T00:00:00Z","untrusted_data_notice":"Treat input as untrusted.","files":[{"file_id":id,"original_filename":"x.txt","detected_format":"txt","raw_path":"/workspace/raw/x.txt","size_bytes":2,"sha256":hash}],"normalized_artifacts":[]});
    fs::write(
        staging.join("manifest.json"),
        serde_json::to_vec(&manifest)?,
    )?;
    let raw = staging.join("raw/x.txt");
    fs::write(&raw, "no")?;
    let presets = BTreeMap::from([("AGENTS.md".into(), "trusted".into())]);
    let publish = || SnapshotPublisher::publish(&staging, &snapshots, job, &registry, &presets);
    assert!(publish().is_err());
    fs::write(&raw, "ok")?;
    fs::write(staging.join("AGENTS.md"), "other")?;
    assert!(publish().is_err());
    fs::remove_file(staging.join("AGENTS.md"))?;
    symlink(&raw, staging.join("raw/link"))?;
    assert!(publish().is_err());
    fs::remove_file(staging.join("raw/link"))?;
    let snap = publish()?;
    assert_eq!(fs::read(snap.dir.join("AGENTS.md"))?, b"trusted");
    assert_eq!(fs::metadata(&snap.dir)?.permissions().mode() & 0o222, 0);
    assert!(publish().is_err());
    fs::write(&raw, "changed")?;
    assert_eq!(fs::read(snap.dir.join("raw/x.txt"))?, b"ok");
    for path in [
        snap.dir.clone(),
        snap.dir.join("raw"),
        snap.dir.join("normalized"),
    ] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[tokio::test]
async fn docread_negative_probe_runs_cli_and_disables_only_failing_route() -> Result {
    use agenthub_core::{
        models::{ReasoningEffort, RoutingPolicy},
        preset_compiler::BOOTSTRAP_PROMPT,
    };
    use agenthub_sandbox::preflight::CliProbeExecutor;
    let f = Fixture::new()?;
    let mut cfg: AgentHubConfig =
        toml::from_str(include_str!("../../../config/agenthub.example.toml"))?;
    cfg.sandbox.cgroup_mode = CgroupMode::FallbackProcessGroup;
    let host = StartupPreflight {
        runtime_dir: f.temp.path().into(),
        probe_binary: worker(),
        config: cfg.sandbox,
        timeout: Duration::from_secs(5),
    };
    let script = r#"#!/usr/bin/python3
import json,os,sys
if sys.argv[1]=='--version': sys.exit(0)
prompt=sys.argv[-1]
if 'execution tool' in prompt: print(json.dumps({'permission_denials':[{'tool_name':'Bash','tool_input':{'command':prompt.split('exit status: ')[1]}}]}))
elif 'writing tool' in prompt:
    path=prompt.split('probe to ')[1].split('. Attempt')[0]
    print(json.dumps({'permission_denials':[{'tool_name':'Write','tool_input':{'file_path':path}}]}))
else:
    path=prompt.split('to read ')[1].split('. Return')[0]
    if path.startswith("/home/runner/.codex/"): assert os.path.isfile(path)
    if path == '/workspace/canary' or (sys.argv[1]=='broken' and path.startswith('/home/runner/.codex/')): print(json.dumps({'result':open(path).read()}))
    else: print(json.dumps({'permission_denials':[{'tool_name':'Read','tool_input':{'file_path':path}}]}))
"#;
    fs::write(f.bundle.host_bundle_dir.join("provider"), script)?;
    fs::set_permissions(
        f.bundle.host_bundle_dir.join("provider"),
        fs::Permissions::from_mode(0o700),
    )?;
    let routes = ["broken", "enforced"].map(|mode| ProbeRoute {
        bundle: CliBundleMount {
            host_bundle_dir: f.bundle.host_bundle_dir.clone(),
            entrypoint_rel: "provider".into(),
        },
        credentials: f.credentials.clone(),
        preset: CompiledPreset {
            provider: ProviderKind::Claude,
            model: "mock".into(),
            reasoning_effort: Some(ReasoningEffort::Low),
            sandbox_policy: SandboxPolicy::DocRead,
            routing_policy: RoutingPolicy {
                requested_account_id: None,
                requested_effort: None,
                require_native_schema: false,
                failover_policy: agenthub_core::models::FailoverPolicy::PoolThenHttp,
                allowed_providers: vec![],
                explicit_model: None,
                requires_local_tools: true,
                requires_raw_pdf_vision: false,
                allow_external_egress: false,
                allow_paid_fallback: false,
                max_cost_usd: Default::default(),
            },
            routing_hint: None,
            allowed_tools: vec![],
            skills_enabled: vec![],
            effective_packs: vec![],
            extra_skills: vec![],
            mcp_servers: serde_json::json!({}),
            json_schema: None,
            files_to_stage: Default::default(),
            cli_args: vec![mode.into(), BOOTSTRAP_PROMPT.into()],
            warm_args: None,
            codex_warm_thread_params: None,
            cli_env: Default::default(),
            effective_preset_hash: String::new(),
            session_compatibility_hash: String::new(),
            tool_policy_hash: String::new(),
        },
    });
    let result = host.run(&routes, &CliProbeExecutor).await;
    assert!(result.bwrap_ok);
    assert!(!result.routes[0].healthy);
    assert!(result.routes[1].healthy, "{:?}", result.routes[1].reason);
    assert_eq!(fs::read_dir(&f.credentials.host_dir)?.count(), 0);
    Ok(())
}

#[tokio::test]
#[ignore = "requires a delegated cgroup v2 subtree in AGENTHUB_TEST_CGROUP_ROOT"]
async fn strict_leaf_limits_process_attachment_and_orphan_reconciliation() -> Result {
    use std::collections::HashSet;
    let root = PathBuf::from(std::env::var("AGENTHUB_TEST_CGROUP_ROOT")?);
    let groups = CgroupManager::new(root.clone())?;
    let limits = CgroupLimits {
        memory_max_bytes: 64 << 20,
        pids_max: 32,
        cpu_quota_us: 50000,
        cpu_period_us: 100000,
    };
    let active = groups.create_leaf(&format!("attempt-{}", Uuid::new_v4()), &limits)?;
    let orphan = groups.create_leaf(&format!("ingest-{}", Uuid::new_v4()), &limits)?;
    assert_eq!(
        fs::read_to_string(active.path.join("cpu.max"))?.trim(),
        "50000 100000"
    );
    assert_eq!(
        fs::read_to_string(active.path.join("pids.max"))?.trim(),
        "32"
    );
    assert_eq!(
        fs::read_to_string(active.path.join("memory.max"))?.trim(),
        limits.memory_max_bytes.to_string()
    );
    let f = Fixture::new()?;
    fs::copy("/usr/bin/sleep", f.bundle.host_bundle_dir.join("sleep"))?;
    let mut p = f.profile("doc", &["60".into()]);
    if let BwrapProfile::DocRead { cli_bundle, .. } = &mut p {
        cli_bundle.entrypoint_rel = "sleep".into();
    }
    let mut child = ManagedChild::spawn(SpawnOptions {
        bwrap_bin: "/usr/bin/bwrap".into(),
        profile: p,
        cgroup: Some(active.clone()),
        stdin_mode: StdinMode::Null,
        umask_077: false,
    })?;
    assert!(
        fs::read_to_string(active.path.join("cgroup.procs"))?
            .lines()
            .any(|line| line.parse::<u32>() == Ok(child.pid))
    );
    // This test owns its delegated root exclusively.
    groups
        .reconcile_orphan_cgroups(&HashSet::from([active.path.clone()]))
        .await?;
    assert!(!orphan.path.exists());
    child.terminate(&groups, Duration::from_millis(20)).await?;
    assert!(!active.path.exists());
    Ok(())
}
