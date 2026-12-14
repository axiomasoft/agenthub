use crate::{
    BwrapProfile, CgroupHandle, CgroupManager, build_bwrap_args_with_seccomp,
    ingest_seccomp_bpf_bytes, invalid,
};
use nix::{
    errno::Errno,
    libc,
    sys::{
        prctl,
        signal::{Signal, killpg},
        stat::{Mode, umask},
    },
    unistd::{Pid, getpid, getppid, pipe, setsid, write},
};
use std::{
    fs::{self, File, OpenOptions},
    io,
    os::fd::AsRawFd,
    path::PathBuf,
    process::Stdio,
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    time::{Instant, sleep},
};

pub enum StdinMode {
    Null,
    Piped,
    Terminal(File),
}
pub struct SpawnOptions {
    pub bwrap_bin: PathBuf,
    pub profile: BwrapProfile,
    pub cgroup: Option<CgroupHandle>,
    pub stdin_mode: StdinMode,
    pub umask_077: bool,
}

pub struct HostSpawnOptions {
    pub binary: PathBuf,
    pub args: Vec<String>,
    pub current_dir: PathBuf,
    pub extra_env: Vec<(String, String)>,
    pub cgroup: Option<CgroupHandle>,
    pub stdin_mode: StdinMode,
    pub umask_077: bool,
}

const HOST_ENV_ALLOWLIST: &[&str] = &[
    "HOME",
    "USER",
    "LOGNAME",
    "PATH",
    "LANG",
    "LC_ALL",
    "TERM",
    "DBUS_SESSION_BUS_ADDRESS",
    "XDG_RUNTIME_DIR",
    "XDG_CONFIG_HOME",
    "XDG_CACHE_HOME",
    "XDG_DATA_HOME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
];

#[derive(Clone, Copy, Debug)]
pub struct ProcessIdentity {
    pub pgid: i32,
    pub start_ticks: i64,
}

fn proc_stat(pid: i32) -> io::Result<(i32, i64, bool)> {
    let data = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let (_, fields) = data
        .rsplit_once(')')
        .ok_or(invalid("malformed proc stat"))?;
    let mut fields = fields.split_ascii_whitespace();
    let live = !matches!(fields.next(), Some("Z" | "X"));
    let group = fields
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or(invalid("missing pgid"))?;
    let start = fields
        .nth(16)
        .and_then(|s| s.parse().ok())
        .ok_or(invalid("missing process start time"))?;
    Ok((group, start, live))
}

fn process_gone(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::NotFound || e.raw_os_error() == Some(libc::ESRCH)
}

impl ProcessIdentity {
    fn matches_leader(
        self,
        stat: impl FnOnce(i32) -> io::Result<(i32, i64, bool)>,
    ) -> io::Result<Option<bool>> {
        if self.pgid <= 1 || self.start_ticks <= 0 {
            return Err(invalid("invalid process identity"));
        }
        match stat(self.pgid) {
            Ok((group, start, _)) => Ok(Some(group == self.pgid && start == self.start_ticks)),
            Err(e) if process_gone(&e) => Ok(None),
            Err(e) => Err(e),
        }
    }
    pub fn stopped(self) -> io::Result<bool> {
        self.stopped_with(proc_stat)
    }
    fn stopped_with(self, stat: impl Fn(i32) -> io::Result<(i32, i64, bool)>) -> io::Result<bool> {
        if self.matches_leader(&stat)? == Some(false) {
            return Ok(true);
        }
        for e in fs::read_dir("/proc")? {
            let Some(pid) = e?.file_name().to_str().and_then(|s| s.parse().ok()) else {
                continue;
            };
            match stat(pid) {
                Ok((pgid, _, true)) if pgid == self.pgid => return Ok(false),
                Ok(_) => (),
                Err(e) if process_gone(&e) => (),
                Err(e) if pid != self.pgid && e.kind() == io::ErrorKind::PermissionDenied => (),
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }
    pub fn signal(self, signal: Signal) -> io::Result<()> {
        match self.matches_leader(proc_stat)? {
            Some(true) => (),
            Some(false) => return Ok(()),
            None if self.stopped()? => return Ok(()),
            // After restart a leaderless group cannot be positively identified
            // by the persisted start time. Keep the lease in reclaiming.
            None => return Err(invalid("process group ownership unconfirmed")),
        }
        match killpg(Pid::from_raw(self.pgid), signal) {
            Ok(()) | Err(Errno::ESRCH) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
    pub fn kill_group(self) -> io::Result<()> {
        self.signal(Signal::SIGKILL)
    }
}

pub struct ManagedChild {
    pub child: Child,
    pub pid: u32,
    pub identity: ProcessIdentity,
    pub cgroup_path: Option<PathBuf>,
}
impl ManagedChild {
    pub fn spawn(opts: SpawnOptions) -> io::Result<Self> {
        Self::spawn_inner(opts, None)
    }
    #[allow(unsafe_code)]
    pub fn spawn_host(opts: HostSpawnOptions) -> io::Result<Self> {
        if !opts.binary.is_absolute() {
            return Err(invalid("host CLI binary path must be absolute"));
        }
        let mut cmd = Command::new(&opts.binary);
        cmd.args(&opts.args)
            .current_dir(&opts.current_dir)
            .env_clear()
            .kill_on_drop(true);
        for key in HOST_ENV_ALLOWLIST {
            if let Ok(val) = std::env::var(key) {
                cmd.env(key, val);
            }
        }
        for (k, v) in &opts.extra_env {
            cmd.env(k, v);
        }
        let tty = matches!(opts.stdin_mode, StdinMode::Terminal(_));
        match opts.stdin_mode {
            StdinMode::Terminal(f) => {
                cmd.stdout(f.try_clone()?).stderr(f.try_clone()?).stdin(f);
            }
            other => {
                cmd.stdin(if matches!(other, StdinMode::Piped) {
                    Stdio::piped()
                } else {
                    Stdio::null()
                })
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            }
        }
        let cgroup_path = opts.cgroup.map(|c| c.path);
        let procs = cgroup_path
            .as_ref()
            .map(|p| OpenOptions::new().write(true).open(p.join("cgroup.procs")))
            .transpose()?;
        let parent = getpid();
        let mask = opts.umask_077;
        // SAFETY: only async-signal-safe syscalls between fork and exec.
        unsafe {
            cmd.pre_exec(move || {
                setsid()?;
                prctl::set_pdeathsig(Signal::SIGKILL)?;
                if getppid() != parent {
                    return Err(io::Error::from_raw_os_error(libc::ESRCH));
                }
                if mask {
                    umask(Mode::from_bits_truncate(0o077));
                }
                if tty && libc::ioctl(0, libc::TIOCSCTTY, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                if let Some(f) = &procs
                    && nix::unistd::write(f, b"0")? != 1
                {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                if libc::syscall(
                    libc::SYS_close_range,
                    3u32,
                    u32::MAX,
                    libc::CLOSE_RANGE_CLOEXEC,
                ) < 0
                {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = cmd.spawn()?;
        let pid = child.id().ok_or(invalid("missing child pid"))?;
        let (pgid, start_ticks, _) = proc_stat(pid as i32)?;
        Ok(Self {
            child,
            pid,
            identity: ProcessIdentity { pgid, start_ticks },
            cgroup_path,
        })
    }
    pub(crate) fn spawn_probe(
        opts: SpawnOptions,
        worker: &std::path::Path,
        args: &[String],
    ) -> io::Result<Self> {
        Self::spawn_inner(opts, Some((worker, args)))
    }
    #[allow(unsafe_code)]
    fn spawn_inner(
        opts: SpawnOptions,
        probe: Option<(&std::path::Path, &[String])>,
    ) -> io::Result<Self> {
        let mask = opts.umask_077 || matches!(opts.profile, BwrapProfile::Login { .. });
        let mut cmd = Command::new(opts.bwrap_bin);
        let seccomp_pipe = if matches!(
            opts.profile,
            BwrapProfile::Ingest { .. } | BwrapProfile::Validator { .. }
        ) {
            let (read_fd, write_fd) = pipe()?;
            let filter = ingest_seccomp_bpf_bytes();
            let mut offset = 0;
            while offset < filter.len() {
                let n = write(&write_fd, &filter[offset..])?;
                if n == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                offset += n;
            }
            drop(write_fd);
            Some(read_fd)
        } else {
            None
        };
        let seccomp_raw_fd = seccomp_pipe.as_ref().map(AsRawFd::as_raw_fd);
        let mut argv = build_bwrap_args_with_seccomp(&opts.profile, seccomp_raw_fd)?;
        if let Some((worker, args)) = probe {
            let separator = argv
                .iter()
                .position(|a| a == "--")
                .ok_or(invalid("missing bwrap command"))?;
            argv.truncate(separator);
            if !argv
                .windows(3)
                .any(|w| w[0] == "--ro-bind" && w[2] == "/opt/bin/agenthub-probe")
            {
                argv.push("--ro-bind".into());
                argv.push(worker.canonicalize()?.into_os_string());
                argv.push("/opt/bin/agenthub-probe".into());
            }
            argv.extend(
                ["--", "/opt/bin/agenthub-probe", "sandbox-probe"].map(std::ffi::OsString::from),
            );
            argv.extend(args.iter().map(std::ffi::OsString::from));
        }
        cmd.args(argv).env_clear().kill_on_drop(true);
        let tty = matches!(opts.stdin_mode, StdinMode::Terminal(_));
        match opts.stdin_mode {
            StdinMode::Terminal(f) => {
                cmd.stdout(f.try_clone()?).stderr(f.try_clone()?).stdin(f);
            }
            other => {
                cmd.stdin(if matches!(other, StdinMode::Piped) {
                    Stdio::piped()
                } else {
                    Stdio::null()
                })
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            }
        }
        let cgroup_path = opts.cgroup.map(|c| c.path);
        let procs = cgroup_path
            .as_ref()
            .map(|p| OpenOptions::new().write(true).open(p.join("cgroup.procs")))
            .transpose()?;
        let parent = getpid();
        // SAFETY: only async-signal-safe syscalls between fork and exec. CLOEXEC
        // preserves Rust's exec-error pipe until exec has actually succeeded.
        unsafe {
            cmd.pre_exec(move || {
                setsid()?;
                prctl::set_pdeathsig(Signal::SIGKILL)?;
                if getppid() != parent {
                    return Err(io::Error::from_raw_os_error(libc::ESRCH));
                }
                if mask {
                    umask(Mode::from_bits_truncate(0o077));
                }
                if tty && libc::ioctl(0, libc::TIOCSCTTY, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                if let Some(f) = &procs
                    && nix::unistd::write(f, b"0")? != 1
                {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                if libc::syscall(
                    libc::SYS_close_range,
                    3u32,
                    u32::MAX,
                    libc::CLOSE_RANGE_CLOEXEC,
                ) < 0
                {
                    return Err(io::Error::last_os_error());
                }
                if let Some(fd) = seccomp_raw_fd
                    && libc::fcntl(fd, libc::F_SETFD, 0) < 0
                {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = cmd.spawn()?;
        drop(seccomp_pipe);
        let pid = child.id().ok_or(invalid("missing child pid"))?;
        let (pgid, start_ticks, _) = proc_stat(pid as i32)?;
        Ok(Self {
            child,
            pid,
            identity: ProcessIdentity { pgid, start_ticks },
            cgroup_path,
        })
    }
    pub async fn terminate(&mut self, manager: &CgroupManager, grace: Duration) -> io::Result<()> {
        self.stop_tree(manager, grace).await?;
        if let Some(path) = &self.cgroup_path {
            match fs::remove_dir(path) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }
    /// Retain the empty leaf as cleanup evidence until the DB lease is released.
    pub async fn stop_tree(&mut self, manager: &CgroupManager, grace: Duration) -> io::Result<()> {
        let end = Instant::now() + grace;
        if let Some(path) = &self.cgroup_path {
            // The delegated leaf is authoritative even if the leader already
            // exited or /proc visibility prevents addressing its process group.
            let _ = self.identity.signal(Signal::SIGTERM);
            while Instant::now() < end && matches!(manager.is_empty(path), Ok(false)) {
                sleep(Duration::from_millis(10)).await;
            }
            match manager.kill_and_wait(path, Duration::from_secs(5)).await {
                Ok(()) => {}
                Err(err)
                    if err.kind() == io::ErrorKind::NotFound
                        && !tokio::fs::try_exists(path).await? => {}
                Err(err) => return Err(err),
            }
            tokio::time::timeout(Duration::from_secs(5), self.child.wait())
                .await
                .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
            return Ok(());
        }
        self.identity.signal(Signal::SIGTERM)?;
        while Instant::now() < end && !self.identity.stopped()? {
            sleep(Duration::from_millis(10)).await;
        }
        self.identity.signal(Signal::SIGKILL)?;
        tokio::time::timeout(Duration::from_secs(5), self.child.wait())
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.identity.stopped()? {
            if Instant::now() >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proc_scan_handles_disappearing_and_inaccessible_processes() -> io::Result<()> {
        let id = ProcessIdentity {
            pgid: i32::MAX,
            start_ticks: 1,
        };
        let gone = |_| Err(io::Error::from_raw_os_error(libc::ESRCH));
        assert_eq!(id.matches_leader(gone)?, None);
        assert!(id.stopped_with(gone)?);
        for has_member in [false, true] {
            let stopped = id.stopped_with(|pid| {
                if pid == id.pgid {
                    gone(pid)
                } else if has_member && pid == getpid().as_raw() {
                    Ok((id.pgid, 2, true))
                } else {
                    Err(io::Error::from_raw_os_error(libc::EACCES))
                }
            })?;
            assert_eq!(stopped, !has_member);
        }
        assert!(matches!(
            id.stopped_with(|_| Err(io::Error::from_raw_os_error(libc::EACCES))),
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied
        ));
        Ok(())
    }
}
