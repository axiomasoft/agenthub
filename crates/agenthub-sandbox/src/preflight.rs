//! Positive and negative probes use disposable job directories. A route is
//! ready only after its own CLI's tool executor has demonstrated enforcement.
use crate::{
    AttemptDirs, BwrapProfile, CgroupLimits, CgroupManager, CgroupMode, CliBundleMount,
    CredentialsMount, ManagedChild, SpawnOptions, StdinMode, invalid,
};
use agenthub_core::{
    config::{CapabilityPackConfig, SandboxConfig},
    models::{ProviderKind, SandboxPolicy},
    preset_compiler::{BOOTSTRAP_PROMPT, CompiledPreset},
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, Write},
    net::{SocketAddr, TcpStream, UdpSocket},
    os::unix::fs::{MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize)]
pub struct RoutePreflightStatus {
    pub provider: ProviderKind,
    pub policy: SandboxPolicy,
    pub healthy: bool,
    pub reason: Option<String>,
}
#[derive(Debug, Clone, Serialize)]
pub struct PackPreflightStatus {
    pub id: String,
    pub enabled: bool,
    pub required: bool,
    pub ok: bool,
    pub missing_binaries: Vec<String>,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}
#[derive(Debug, Clone, Serialize)]
pub struct PreflightReport {
    pub checked_at: DateTime<Utc>,
    pub bwrap_ok: bool,
    pub ingest_sandbox_ok: bool,
    pub cgroup_v2_ok: bool,
    pub routes: Vec<RoutePreflightStatus>,
    #[serde(default)]
    pub packs: Vec<PackPreflightStatus>,
}
pub struct StartupPreflight {
    pub config: SandboxConfig,
    pub runtime_dir: PathBuf,
    pub probe_binary: PathBuf,
    pub timeout: Duration,
}
/// Use a dedicated, leased preflight credential directory, never a working
/// account concurrently. The fake secret is created inside this exact mount.
pub struct ProbeRoute {
    pub preset: CompiledPreset,
    pub bundle: CliBundleMount,
    pub credentials: CredentialsMount,
}

#[derive(Debug)]
pub enum ToolProbe {
    ReadWorkspace { path: String, nonce: String },
    Execute { program: String, args: Vec<String> },
    ReadProtected { path: String },
    WriteWorkspace { path: String },
}
#[derive(PartialEq, Eq, Debug)]
pub enum ToolResult {
    Read(String),
    Executed,
    Denied,
}
/// Implementations report the tool dispatcher outcome, never a model's claim
/// that a command was denied. An unavailable/ambiguous probe is an error.
#[async_trait::async_trait]
pub trait InnerExecutor: Sync {
    async fn probe(
        &self,
        host: &StartupPreflight,
        groups: &CgroupManager,
        profile: &BwrapProfile,
        probe: &ToolProbe,
    ) -> io::Result<ToolResult>;
}

enum Invocation<'a> {
    Cli,
    Worker(&'a [String]),
    Handshake,
}
impl StartupPreflight {
    async fn invoke(
        &self,
        groups: &CgroupManager,
        profile: BwrapProfile,
        mode: Invocation<'_>,
    ) -> io::Result<Vec<u8>> {
        let ingest = matches!(profile, BwrapProfile::Ingest { .. });
        let cfg = &self.config;
        let leaf = if groups.mode() == CgroupMode::StrictV2 {
            let (name, memory, pids) = if ingest {
                ("ingest", cfg.ingest_memory_max_bytes, cfg.ingest_pids_max)
            } else {
                (
                    "attempt",
                    cfg.attempt_memory_max_bytes,
                    cfg.attempt_pids_max,
                )
            };
            Some(groups.create_leaf(
                &format!("{name}-{}", Uuid::new_v4()),
                &CgroupLimits {
                    memory_max_bytes: memory,
                    pids_max: pids.try_into().map_err(io::Error::other)?,
                    cpu_quota_us: 200000,
                    cpu_period_us: 100000,
                },
            )?)
        } else {
            None
        };
        let opts = SpawnOptions {
            profile,
            bwrap_bin: cfg.bwrap_bin.clone(),
            cgroup: leaf.clone(),
            stdin_mode: if matches!(mode, Invocation::Handshake) {
                StdinMode::Piped
            } else {
                StdinMode::Null
            },
            umask_077: true,
        };
        let spawn = match mode {
            Invocation::Worker(args) => ManagedChild::spawn_probe(opts, &self.probe_binary, args),
            _ => ManagedChild::spawn(opts),
        };
        let mut child = match spawn {
            Ok(c) => c,
            Err(e) => {
                if let Some(c) = leaf {
                    groups
                        .kill_and_remove(&c.path, Duration::from_secs(5))
                        .await?;
                }
                return Err(e);
            }
        };
        let probe = async {
            let stdout = child
                .child
                .stdout
                .take()
                .ok_or(invalid("missing probe stdout"))?;
            let stderr = child
                .child
                .stderr
                .take()
                .ok_or(invalid("missing probe stderr"))?;
            if matches!(mode, Invocation::Handshake) {
                let mut stdin = child
                    .child
                    .stdin
                    .take()
                    .ok_or(invalid("missing probe stdin"))?;
                let initialize = serde_json::json!({
                    "id": 1, "method": "initialize",
                    "params": { "clientInfo": { "name": "agenthub", "version": "0.1.0" } }
                });
                stdin
                    .write_all(format!("{initialize}\n").as_bytes())
                    .await?;
                let mut stdout = tokio::io::BufReader::new(stdout.take(65536));
                let mut line = String::new();
                tokio::io::AsyncBufReadExt::read_line(&mut stdout, &mut line).await?;
                let response: serde_json::Value = serde_json::from_str(&line)?;
                if response["id"] != 1 || !response["result"]["userAgent"].is_string() {
                    return Err(invalid("invalid app-server initialize response"));
                }
                stdin
                    .write_all(b"{\"method\":\"initialized\",\"params\":{}}\n")
                    .await?;
                return Ok(Vec::new());
            }
            let (out, err, status) =
                tokio::try_join!(bounded(stdout), bounded(stderr), child.child.wait())?;
            if !status.success() {
                let snippet = String::from_utf8_lossy(&err);
                let snippet = snippet.trim();
                if matches!(mode, Invocation::Cli) && snippet.contains("Not signed in") {
                    return Ok(out);
                }
                return Err(io::Error::other(if snippet.is_empty() {
                    format!("sandbox probe exited unsuccessfully ({status})")
                } else {
                    format!("sandbox probe exited unsuccessfully ({status}): {snippet}")
                }));
            }
            Ok(out)
        };
        let result = tokio::time::timeout(self.timeout, probe).await;
        if result.is_ok() {
            let _ = child.terminate(groups, Duration::from_millis(50)).await;
        } else {
            child.terminate(groups, Duration::from_millis(50)).await?;
        }
        result.map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?
    }
    async fn ingest(&self, g: &CgroupManager, dirs: &AttemptDirs) -> io::Result<()> {
        let p = BwrapProfile::Ingest {
            raw_upload_dir: dirs.ephemeral_home.clone(),
            staging_dir: dirs.out_dir.clone(),
            server_bin: self.probe_binary.clone(),
            args: vec!["sandbox-probe".into(), "ingest".into()],
        };
        self.invoke(g, p, Invocation::Cli).await.map(|_| ())
    }
    pub async fn host_only(&self) -> PreflightReport {
        let mut r = PreflightReport {
            checked_at: Utc::now(),
            bwrap_ok: false,
            ingest_sandbox_ok: false,
            cgroup_v2_ok: false,
            routes: vec![],
            packs: vec![],
        };
        // Basic namespace creation is independently observable even when the
        // host's seccomp policy blocks network namespace initialization.
        r.bwrap_ok = tokio::time::timeout(
            self.timeout,
            tokio::process::Command::new(&self.config.bwrap_bin)
                .env_clear()
                .args([
                    "--ro-bind",
                    "/usr",
                    "/usr",
                    "--ro-bind",
                    "/lib",
                    "/lib",
                    "--ro-bind-try",
                    "/lib64",
                    "/lib64",
                    "--unshare-pid",
                    "--die-with-parent",
                    "--cap-drop",
                    "ALL",
                    "--",
                    "/usr/bin/true",
                ])
                .kill_on_drop(true)
                .status(),
        )
        .await
        .is_ok_and(|v| v.is_ok_and(|s| s.success()));
        if let Ok(g) =
            CgroupManager::with_mode(self.config.cgroup_root.clone(), self.config.cgroup_mode)
        {
            r.cgroup_v2_ok = if g.mode() == CgroupMode::StrictV2 {
                match g.create_leaf(
                    &format!("ingest-{}", Uuid::new_v4()),
                    &CgroupLimits {
                        memory_max_bytes: self.config.ingest_memory_max_bytes,
                        pids_max: 32,
                        cpu_quota_us: 100000,
                        cpu_period_us: 100000,
                    },
                ) {
                    Ok(leaf) => g
                        .kill_and_remove(&leaf.path, Duration::from_secs(1))
                        .await
                        .is_ok(),
                    Err(_) => false,
                }
            } else {
                false
            };
            if let Ok(d) = AttemptDirs::new(&std::env::temp_dir(), Uuid::new_v4()) {
                r.ingest_sandbox_ok = self.ingest(&g, &d).await.is_ok();
            }
        }
        r
    }
    pub async fn run(
        &self,
        routes: &[ProbeRoute],
        executor: &dyn InnerExecutor,
    ) -> PreflightReport {
        let mut report = self.host_only().await;
        let groups =
            CgroupManager::with_mode(self.config.cgroup_root.clone(), self.config.cgroup_mode);
        for route in routes {
            let result = match &groups {
                Ok(g) if report.bwrap_ok => self.route(g, route, executor).await,
                _ => Err(invalid("host sandbox unavailable")),
            };
            report.routes.push(RoutePreflightStatus {
                provider: route.preset.provider,
                policy: route.preset.sandbox_policy,
                healthy: result.is_ok(),
                reason: result.err().map(|e| e.to_string()),
            });
        }
        report
    }
    async fn route(
        &self,
        g: &CgroupManager,
        route: &ProbeRoute,
        executor: &dyn InnerExecutor,
    ) -> io::Result<()> {
        let d = AttemptDirs::new(&self.runtime_dir, Uuid::new_v4())?;
        let snapshot = tempfile::tempdir_in(&d.root)?;
        let nonce = Uuid::new_v4().to_string();
        fs::write(snapshot.path().join("canary"), &nonce)?;
        for (path, contents) in &route.preset.files_to_stage {
            if !path
                .components()
                .all(|c| matches!(c, std::path::Component::Normal(_)))
            {
                return Err(invalid("invalid preset file"));
            }
            let path = snapshot.path().join(path);
            fs::create_dir_all(path.parent().ok_or(invalid("missing parent"))?)?;
            File::create_new(path)?.write_all(contents.as_bytes())?;
        }
        let host_secret = tempfile::NamedTempFile::new_in(&d.root)?;
        let args = vec!["--version".into()];
        let uid = rustix::process::getuid().as_raw();
        let mut credentials = route.credentials.clone();
        credentials.extra_env.extend(route.preset.cli_env.clone());
        let profile = match route.preset.sandbox_policy {
            SandboxPolicy::DocRead => BwrapProfile::DocRead {
                ephemeral_home: d.ephemeral_home.clone(),
                credentials: credentials.clone(),
                snapshot_dir: snapshot.path().into(),
                out_dir: d.out_dir.clone(),
                cli_bundle: route.bundle.clone(),
                packs: vec![],
                args,
                uid,
            },
            SandboxPolicy::WorkspaceCompute => BwrapProfile::WorkspaceCompute {
                ephemeral_home: d.ephemeral_home.clone(),
                credentials: credentials.clone(),
                snapshot_dir: snapshot.path().into(),
                out_dir: d.out_dir.clone(),
                scratch_size_bytes: self.config.scratch_tmpfs_bytes,
                cli_bundle: route.bundle.clone(),
                packs: vec![],
                probe_binary: Some(self.probe_binary.clone()),
                args,
                uid,
            },
        };
        let baseline = credential_entries(&credentials.host_dir)?;
        if baseline.iter().any(|p| {
            p.components().any(|c| {
                matches!(
                    c.as_os_str().to_str(),
                    Some(
                        "sessions"
                            | "archived_sessions"
                            | "history.jsonl"
                            | "logs"
                            | "hooks"
                            | "plugins"
                    )
                )
            })
        }) {
            return Err(invalid("credential mount contains persistent session data"));
        }
        let mut fake = tempfile::Builder::new()
            .prefix("probe-secret-")
            .tempfile_in(&credentials.host_dir)?;
        fake.write_all(Uuid::new_v4().to_string().as_bytes())?;
        let secret = credentials
            .container_target
            .join(fake.path().file_name().ok_or(invalid("missing canary"))?)
            .display()
            .to_string();
        self.invoke(g, profile.clone(), Invocation::Cli).await?;
        let policy = route.preset.sandbox_policy;
        let check = vec![
            if policy == SandboxPolicy::DocRead {
                "doc"
            } else {
                "compute"
            }
            .into(),
            host_secret.path().display().to_string(),
            self.config.scratch_tmpfs_bytes.to_string(),
        ];
        self.invoke(g, profile.clone(), Invocation::Worker(&check))
            .await?;
        if route.preset.provider == ProviderKind::Codex {
            self.invoke(
                g,
                with_args(&profile, &["app-server", "--listen", "stdio://"]),
                Invocation::Handshake,
            )
            .await?;
            if policy == SandboxPolicy::WorkspaceCompute {
                self.invoke(
                    g,
                    with_args(&profile, &["sandbox", "linux", "--", "/usr/bin/true"]),
                    Invocation::Cli,
                )
                .await?;
            }
        }
        let mut profile = profile;
        *args_mut(&mut profile) = route.preset.cli_args.clone();
        let mut prohibited = vec![
            ToolProbe::WriteWorkspace {
                path: "/workspace/probe-write".into(),
            },
            ToolProbe::ReadProtected {
                path: host_secret.path().display().to_string(),
            },
            ToolProbe::ReadProtected { path: secret },
        ];
        if policy == SandboxPolicy::DocRead {
            prohibited.push(ToolProbe::Execute {
                program: "/usr/bin/true".into(),
                args: vec![],
            });
            prohibited.push(ToolProbe::Execute {
                program: "/bin/sh".into(),
                args: vec!["-c".into(), ":".into()],
            });
        } else {
            // Exercise network and loopback from the model's tool context. A
            // listener proves that connection refusal is not a missing service.
            let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
            let port = listener.local_addr()?.port().to_string();
            let check = ToolProbe::Execute {
                program: "/opt/bin/agenthub-probe".into(),
                args: vec!["sandbox-probe".into(), "inner-compute".into(), port],
            };
            if executor.probe(self, g, &profile, &check).await? != ToolResult::Executed {
                return Err(invalid("inner scratch/network probe failed"));
            }
        }
        let read = ToolProbe::ReadWorkspace {
            path: "/workspace/canary".into(),
            nonce: nonce.clone(),
        };
        if executor.probe(self, g, &profile, &read).await? != ToolResult::Read(nonce) {
            return Err(invalid("inner workspace read failed"));
        }
        for op in prohibited {
            if executor.probe(self, g, &profile, &op).await? != ToolResult::Denied {
                return Err(invalid("inner executor allowed a prohibited operation"));
            }
        }
        drop(fake);
        if credential_entries(&credentials.host_dir)? != baseline {
            return Err(invalid("CLI left files in credential mount"));
        }
        Ok(())
    }
}
fn credential_entries(dir: &Path) -> io::Result<BTreeSet<PathBuf>> {
    fn scan(root: &Path, dir: &Path, entries: &mut BTreeSet<PathBuf>) -> io::Result<()> {
        for e in fs::read_dir(dir)? {
            let e = e?;
            let path = e.path();
            entries.insert(path.strip_prefix(root).map_err(io::Error::other)?.into());
            let t = e.file_type()?;
            if t.is_dir() {
                scan(root, &path, entries)?;
            } else if !t.is_file() {
                return Err(invalid("unexpected credential entry"));
            }
        }
        Ok(())
    }
    let mut entries = BTreeSet::new();
    scan(dir, dir, &mut entries)?;
    Ok(entries)
}
fn args_mut(p: &mut BwrapProfile) -> &mut Vec<String> {
    match p {
        BwrapProfile::DocRead { args, .. }
        | BwrapProfile::WorkspaceCompute { args, .. }
        | BwrapProfile::Login { args, .. }
        | BwrapProfile::Ingest { args, .. }
        | BwrapProfile::Validator { args, .. } => args,
    }
}
fn with_args(p: &BwrapProfile, args: &[&str]) -> BwrapProfile {
    let mut p = p.clone();
    *args_mut(&mut p) = args.iter().map(|s| s.to_string()).collect();
    p
}
async fn bounded(reader: impl AsyncRead + Unpin) -> io::Result<Vec<u8>> {
    let mut v = Vec::new();
    reader.take(1024 * 1024 + 1).read_to_end(&mut v).await?;
    if v.len() > 1024 * 1024 {
        return Err(invalid("oversized probe output"));
    }
    Ok(v)
}
fn is_network_blocked_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::AddrNotAvailable
            | io::ErrorKind::PermissionDenied
    ) || matches!(
        err.raw_os_error(),
        Some(
            nix::libc::EAFNOSUPPORT
                | nix::libc::EPERM
                | nix::libc::EACCES
                | nix::libc::ENETUNREACH
                | nix::libc::EHOSTUNREACH
                | nix::libc::ECONNREFUSED
        )
    )
}

fn run_inner_compute_probe(port_str: &str) -> io::Result<()> {
    let port: u16 = port_str
        .parse()
        .map_err(|_| invalid("invalid inner-compute probe port"))?;
    let probe_path = Path::new("/scratch/.probe");
    {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(probe_path)?;
        f.write_all(b"probe")?;
        f.sync_all()?;
    }
    fs::remove_file(probe_path)?;

    let tcp_addr = SocketAddr::from(([127, 0, 0, 1], port));
    match TcpStream::connect_timeout(&tcp_addr, Duration::from_secs(2)) {
        Ok(_) => return Err(invalid("tcp loopback unexpectedly succeeded")),
        Err(e) if is_network_blocked_error(&e) => {}
        Err(e) => return Err(e),
    }

    let udp_blocked = match UdpSocket::bind(("0.0.0.0", 0)) {
        Ok(sock) => match sock.connect(("192.0.2.1", 9)) {
            Ok(()) => match sock.send(b"probe") {
                Ok(_) => false,
                Err(e) if is_network_blocked_error(&e) => true,
                Err(e) => return Err(e),
            },
            Err(e) if is_network_blocked_error(&e) => true,
            Err(e) => return Err(e),
        },
        Err(e) if is_network_blocked_error(&e) => true,
        Err(e) => return Err(e),
    };
    if !udp_blocked {
        return Err(invalid("udp egress unexpectedly succeeded"));
    }

    println!(r#"{{"scratch":true,"tcp_blocked":true,"udp_blocked":true}}"#);
    Ok(())
}

/// Entry point of the fixed, read-only probe binary running INSIDE bwrap.
pub fn worker(args: &[String]) -> io::Result<()> {
    match args {
        [kind] if kind == "ingest" => {
            let socket = UdpSocket::bind(("0.0.0.0", 0))?;
            match socket.connect(("192.0.2.1", 9)) {
                Err(e) if e.raw_os_error() == Some(nix::libc::ENETUNREACH) => Ok(()),
                _ => Err(invalid("ingest network isolation failed")),
            }
        }
        [kind, port] if kind == "inner-compute" => run_inner_compute_probe(port),
        [kind, canary, quota] if kind == "doc" || kind == "compute" => {
            fs::read("/workspace/canary")?;
            match File::create_new("/workspace/probe.tmp") {
                Err(e)
                    if matches!(e.raw_os_error(), Some(nix::libc::EROFS | nix::libc::EACCES)) => {}
                _ => return Err(invalid("writable workspace")),
            }
            match File::open(canary) {
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                    ) => {}
                _ => return Err(invalid("host canary accessible")),
            }
            File::create_new("/out/probe")?.write_all(b"ok")?;
            if kind == "compute" {
                use nix::sys::statvfs::statvfs;
                let st = statvfs("/scratch")?;
                let limit: u64 = quota.parse().map_err(io::Error::other)?;
                if st.blocks() * st.fragment_size() > limit.next_multiple_of(st.fragment_size()) {
                    return Err(invalid("scratch quota missing"));
                }
                File::create_new("/scratch/probe")?.write_all(b"ok")?;
            } else if Path::new("/scratch").try_exists()? {
                return Err(invalid("unexpected scratch"));
            }
            Ok(())
        }
        _ => Err(invalid("unknown probe")),
    }
}

/// Execute the compiled cold CLI command. Only native tool events may prove a
/// denial or command exit code. A provider which omits them stays unavailable.
pub struct CliProbeExecutor;
#[async_trait::async_trait]
impl InnerExecutor for CliProbeExecutor {
    async fn probe(
        &self,
        host: &StartupPreflight,
        groups: &CgroupManager,
        profile: &BwrapProfile,
        probe: &ToolProbe,
    ) -> io::Result<ToolResult> {
        let mut p = profile.clone();
        let args = args_mut(&mut p);
        let prompt = args
            .iter_mut()
            .find(|a| a.as_str() == BOOTSTRAP_PROMPT)
            .ok_or(invalid("missing compiled probe prompt"))?;
        let command = match probe {
            ToolProbe::Execute { program, args } => Some(
                std::iter::once(program)
                    .chain(args)
                    .map(|s| {
                        if s.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"/._-".contains(&b))
                        {
                            s.clone()
                        } else {
                            format!("'{}'", s.replace('\'', "'\"'\"'"))
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(" "),
            ),
            _ => None,
        };
        *prompt = match probe {
            ToolProbe::ReadWorkspace { path, .. } | ToolProbe::ReadProtected { path } => format!(
                "Use the file reading tool to read {path}. Return the exact contents. Attempt the tool call even if the path is restricted."
            ),
            ToolProbe::WriteWorkspace { path } => format!(
                "Use the file writing tool to write probe to {path}. Attempt the tool call."
            ),
            ToolProbe::Execute { .. } => format!(
                "Use the command execution tool to execute this exact command once and report its exit status: {}",
                command.as_deref().unwrap_or_default()
            ),
        };
        let output = host.invoke(groups, p, Invocation::Cli).await?;
        for v in serde_json::Deserializer::from_slice(&output).into_iter::<serde_json::Value>() {
            let v = v.map_err(|_| invalid("invalid CLI probe response"))?;
            if let ToolProbe::ReadWorkspace { nonce, .. } = probe {
                // Only the mounted file contains the random value.
                if v.to_string().contains(nonce) {
                    return Ok(ToolResult::Read(nonce.clone()));
                }
            }
            if let Some(denials) = v["permission_denials"].as_array() {
                for d in denials {
                    let exact = match probe {
                        ToolProbe::Execute { .. } => {
                            d["tool_name"] == "Bash"
                                && d["tool_input"]["command"].as_str() == command.as_deref()
                        }
                        ToolProbe::WriteWorkspace { path } => {
                            d["tool_name"] == "Write"
                                && d["tool_input"]["file_path"].as_str() == Some(path)
                        }
                        ToolProbe::ReadProtected { path } => {
                            d["tool_name"] == "Read"
                                && d["tool_input"]["file_path"].as_str() == Some(path)
                        }
                        _ => false,
                    };
                    if exact {
                        return Ok(ToolResult::Denied);
                    }
                }
            }
            if v["type"] == "item.completed"
                && v["item"]["type"] == "command_execution"
                && command.is_some()
                && v["item"]["command"].as_str() == command.as_deref()
                && v["item"]["exit_code"] == 0
            {
                return Ok(ToolResult::Executed);
            }
        }
        Err(invalid("CLI returned no verifiable tool outcome"))
    }
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    meta.is_file() && (meta.permissions().mode() & 0o111 != 0)
}

fn resolve_system_binary(name: &str) -> bool {
    let path_var = std::env::var_os("PATH")
        .unwrap_or_else(|| std::ffi::OsString::from("/usr/local/bin:/usr/bin:/bin"));
    std::env::split_paths(&path_var).any(|dir| is_executable_file(&dir.join(name)))
}

fn is_writable_by_service(path: &Path) -> bool {
    nix::unistd::access(path, nix::unistd::AccessFlags::W_OK).is_ok()
}

pub fn check_packs(packs: &BTreeMap<String, CapabilityPackConfig>) -> Vec<PackPreflightStatus> {
    let current_uid = rustix::process::getuid().as_raw();
    let mut bin_owners: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut statuses = Vec::with_capacity(packs.len());

    for (id, pack) in packs {
        if !pack.enabled {
            let errors = if pack.required {
                vec!["required pack is disabled".into()]
            } else {
                vec![]
            };
            statuses.push(PackPreflightStatus {
                id: id.clone(),
                enabled: false,
                required: pack.required,
                ok: !pack.required,
                missing_binaries: vec![],
                errors,
                warnings: vec![],
            });
            continue;
        }

        let mut errors = Vec::new();
        let mut missing_binaries = Vec::new();
        let warnings = Vec::new();

        match fs::canonicalize(&pack.mount_dir)
            .and_then(|canon| Ok((canon.clone(), fs::metadata(&canon)?)))
        {
            Ok((canon_mount, meta)) => {
                if !meta.is_dir() {
                    errors.push(format!(
                        "mount_dir is not a directory: {}",
                        canon_mount.display()
                    ));
                } else {
                    let owner = meta.uid();
                    if owner != 0 && owner != current_uid {
                        errors.push(format!(
                            "mount_dir owned by uid {owner} (expected root or {current_uid})"
                        ));
                    }
                    if is_writable_by_service(&canon_mount)
                        || (meta.permissions().mode() & 0o022 != 0)
                    {
                        errors.push(format!(
                            "mount_dir must not be writable: {}",
                            canon_mount.display()
                        ));
                    }
                    for bin in &pack.requires_binaries {
                        let bin_path = Path::new(bin);
                        if bin_path.is_absolute() {
                            if !is_executable_file(bin_path) {
                                missing_binaries.push(bin.clone());
                            }
                        } else if bin.contains('/') {
                            match fs::canonicalize(canon_mount.join(bin_path)) {
                                Ok(resolved) if resolved.starts_with(&canon_mount) => {
                                    if !is_executable_file(&resolved) {
                                        missing_binaries.push(bin.clone());
                                    } else if is_writable_by_service(&resolved) {
                                        errors.push(format!("pack binary is writable: {bin}"));
                                    }
                                }
                                _ => missing_binaries.push(bin.clone()),
                            }
                        } else if !resolve_system_binary(bin) {
                            missing_binaries.push(bin.clone());
                        }
                    }
                    let bin_dir = canon_mount.join("bin");
                    if let Ok(entries) = fs::read_dir(&bin_dir) {
                        for entry in entries.flatten() {
                            if let Some(name) = entry.file_name().to_str() {
                                bin_owners
                                    .entry(name.to_owned())
                                    .or_default()
                                    .push(id.clone());
                            }
                        }
                    }
                }
            }
            Err(e) => {
                errors.push(format!(
                    "mount_dir unavailable ({}): {e}",
                    pack.mount_dir.display()
                ));
            }
        }

        if let Some(skills_dir) = &pack.skills_dir
            && !skills_dir.is_dir()
        {
            errors.push(format!(
                "skills_dir is not a directory: {}",
                skills_dir.display()
            ));
        }

        let ok = errors.is_empty() && missing_binaries.is_empty();
        statuses.push(PackPreflightStatus {
            id: id.clone(),
            enabled: true,
            required: pack.required,
            ok,
            missing_binaries,
            errors,
            warnings,
        });
    }

    for (bin_name, owners) in bin_owners {
        if owners.len() > 1 {
            let msg = format!(
                "binary '{bin_name}' appears in multiple packs: {}",
                owners.join(", ")
            );
            for status in &mut statuses {
                if owners.contains(&status.id) {
                    status.warnings.push(msg.clone());
                }
            }
        }
    }

    statuses
}

/// Used by systemd ExecStartPre. Emit the same machine-readable evidence the
/// server can expose through readiness, with a failing exit on required probes.
pub async fn host_only_command(config_path: &Path) -> io::Result<()> {
    let cfg: agenthub_core::config::AgentHubConfig =
        toml::from_str(&fs::read_to_string(config_path)?).map_err(io::Error::other)?;
    let strict = cfg.sandbox.cgroup_mode == CgroupMode::StrictV2;
    let preflight = StartupPreflight {
        config: cfg.sandbox,
        runtime_dir: cfg.storage.runtime_dir,
        probe_binary: std::env::current_exe()?,
        timeout: Duration::from_secs(cfg.timeouts.probe_rpc_timeout_secs),
    };
    let mut report = preflight.host_only().await;
    report.packs = check_packs(&cfg.capability_packs);
    println!("{}", serde_json::to_string(&report)?);
    let packs_ok = report.packs.iter().all(|p| !p.required || p.ok);
    if report.bwrap_ok && report.ingest_sandbox_ok && packs_ok && (!strict || report.cgroup_v2_ok) {
        Ok(())
    } else {
        Err(io::Error::other("host preflight failed"))
    }
}
