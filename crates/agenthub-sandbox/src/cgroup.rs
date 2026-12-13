use crate::invalid;
pub use agenthub_core::config::CgroupMode;
use nix::sys::statfs::{CGROUP2_SUPER_MAGIC, statfs};
use std::{
    collections::HashSet,
    fs, io,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::{Instant, sleep};

#[derive(Clone, Debug)]
pub struct CgroupLimits {
    pub memory_max_bytes: u64,
    pub pids_max: u32,
    pub cpu_quota_us: u64,
    pub cpu_period_us: u64,
}

#[derive(Clone, Debug)]
pub struct CgroupHandle {
    pub path: PathBuf,
}

#[derive(Clone, Debug)]
pub struct CgroupManager {
    root: PathBuf,
    mode: CgroupMode,
}

fn leaf_name(s: &str) -> bool {
    s.strip_prefix("attempt-")
        .or_else(|| s.strip_prefix("ingest-"))
        .or_else(|| s.strip_prefix("validator-"))
        .is_some_and(|id| {
            !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
}

impl CgroupManager {
    pub fn new(root: PathBuf) -> io::Result<Self> {
        Self::with_mode(root, CgroupMode::StrictV2)
    }

    pub fn with_mode(root: PathBuf, mode: CgroupMode) -> io::Result<Self> {
        if mode == CgroupMode::StrictV2 {
            if statfs(&root)?.filesystem_type() != CGROUP2_SUPER_MAGIC {
                return Err(invalid("expected delegated cgroup v2"));
            }
            let supervisor = root.join("supervisor");
            fs::create_dir_all(&supervisor)?;
            fs::write(supervisor.join("cgroup.procs"), "0")?;
            fs::write(root.join("cgroup.subtree_control"), "+memory +pids +cpu")?;
        }
        Ok(Self { root, mode })
    }
    pub fn mode(&self) -> CgroupMode {
        self.mode
    }
    pub fn leaf_path(&self, name: &str) -> io::Result<PathBuf> {
        if !leaf_name(name) {
            return Err(invalid("invalid cgroup leaf"));
        }
        Ok(self.root.join(name))
    }
    pub fn create_leaf(&self, name: &str, limits: &CgroupLimits) -> io::Result<CgroupHandle> {
        if self.mode != CgroupMode::StrictV2 {
            return Err(invalid("no cgroup in process group mode"));
        }
        let path = self.leaf_path(name)?;
        fs::create_dir(&path)?;
        let configure = || -> io::Result<()> {
            fs::write(path.join("memory.max"), limits.memory_max_bytes.to_string())?;
            fs::write(path.join("pids.max"), limits.pids_max.to_string())?;
            fs::write(
                path.join("cpu.max"),
                format!("{} {}", limits.cpu_quota_us, limits.cpu_period_us),
            )
        };
        if let Err(error) = configure() {
            let _ = fs::remove_dir(&path);
            return Err(error);
        }
        Ok(CgroupHandle { path })
    }
    fn check_leaf(&self, path: &Path) -> io::Result<()> {
        if self.mode != CgroupMode::StrictV2
            || path.parent() != Some(&self.root)
            || !path
                .file_name()
                .and_then(|v| v.to_str())
                .is_some_and(leaf_name)
        {
            return Err(invalid("not a managed cgroup leaf"));
        }
        Ok(())
    }
    pub fn attach_pid(&self, leaf: &CgroupHandle, pid: u32) -> io::Result<()> {
        self.check_leaf(&leaf.path)?;
        fs::write(leaf.path.join("cgroup.procs"), pid.to_string())
    }
    pub fn is_empty(&self, path: &Path) -> io::Result<bool> {
        self.check_leaf(path)?;
        Ok(fs::read_to_string(path.join("cgroup.procs"))?
            .trim()
            .is_empty())
    }
    pub async fn kill_and_remove(&self, path: &Path, grace: Duration) -> io::Result<()> {
        self.kill_and_wait(path, grace).await?;
        fs::remove_dir(path)
    }
    pub async fn kill_and_wait(&self, path: &Path, grace: Duration) -> io::Result<()> {
        self.check_leaf(path)?;
        fs::write(path.join("cgroup.kill"), "1")?;
        let end = Instant::now() + grace;
        while !self.is_empty(path)? {
            if Instant::now() >= end {
                return Err(io::ErrorKind::TimedOut.into());
            }
            sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
    pub fn list_existing_leaves(&self) -> io::Result<Vec<PathBuf>> {
        let mut leaves = Vec::new();
        if self.mode == CgroupMode::StrictV2 {
            for e in fs::read_dir(&self.root)? {
                let e = e?;
                if e.file_type()?.is_dir() && e.file_name().to_str().is_some_and(leaf_name) {
                    leaves.push(e.path());
                }
            }
        }
        Ok(leaves)
    }
    /// Call under the supervisor's allocation/reconciliation lock.
    pub async fn reconcile_orphan_cgroups(
        &self,
        active_cgroup_paths: &HashSet<PathBuf>,
    ) -> io::Result<()> {
        for path in self.list_existing_leaves()? {
            if !active_cgroup_paths.contains(&path) {
                self.kill_and_remove(&path, Duration::from_secs(5)).await?;
            }
        }
        Ok(())
    }
}
