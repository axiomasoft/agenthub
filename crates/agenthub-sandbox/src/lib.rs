//! Node-local process isolation and immutable job workspaces (Linux).
pub mod bwrap_cmd;
pub mod cgroup;
pub mod preflight;
pub mod process_group;
pub mod skills;
pub mod workspace;

pub use bwrap_cmd::{
    BwrapProfile, CliBundleMount, CredentialsMount, PackMount, ValidatorLimits, build_bwrap_args,
    build_bwrap_args_with_seccomp, ingest_seccomp_bpf_bytes,
};
pub use cgroup::{CgroupHandle, CgroupLimits, CgroupManager, CgroupMode};
pub use preflight::{PackPreflightStatus, PreflightReport, RoutePreflightStatus, StartupPreflight};
pub use process_group::{HostSpawnOptions, ManagedChild, ProcessIdentity, SpawnOptions, StdinMode};
pub use skills::{DEPRECATED_SKILL_ALIASES, SkillOrigin, SkillResolver};
pub use workspace::{
    AttemptDirs, PublishedSnapshot, SnapshotPublisher, UploadRecord, UploadRegistry,
};
pub type SandboxError = std::io::Error;

pub(crate) fn invalid(message: &'static str) -> SandboxError {
    SandboxError::new(std::io::ErrorKind::InvalidInput, message)
}
