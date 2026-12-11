//! Эталонный сборщик argv для 4 профилей Linux `bubblewrap` (`bwrap 0.9.0`).
//!
//! Закрытые инварианты безопасности:
//! - НИКАКОГО `sh -c` — argv собирается строго массивом `OsString`.
//! - Монтируется полный RO-комплект установки CLI (`bundle_dir` -> `/opt/cli-bundle`),
//!   чтобы сохранять соседние бинарники и ресурсы (например `codex-exec-server`, `codex-resources`).
//! - Приватный `/run/user/<uid>` монтируется с явными правами `--perms 0700 --tmpfs`.
//! - В `WorkspaceCompute` каталог `/scratch` квотирован по объёму через `--size <bytes> --tmpfs /scratch`.
//! - В `Ingest` обязателен `--unshare-net` и полное отсутствие секретов/профилей.

use agenthub_core::ids::is_id;
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackMount {
    pub pack_id: String,
    pub host_dir: PathBuf,
    pub version: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatorLimits {
    pub max_memory_bytes: u64,
    pub timeout_secs: u32,
}

#[derive(Debug, Clone)]
pub struct CliBundleMount {
    /// Корневой каталог комплекта CLI (например `/opt/cli-bundles/codex`).
    pub host_bundle_dir: PathBuf,
    /// Относительный путь исполняемого файла внутри `host_bundle_dir` (например `bin/codex`).
    pub entrypoint_rel: PathBuf,
}

#[derive(Debug, Clone)]
pub struct CredentialsMount {
    pub host_dir: PathBuf,
    pub container_target: PathBuf,
    pub extra_env: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub enum BwrapProfile {
    /// Изолированный парсер загруженных файлов: БЕЗ сети, БЕЗ секретов, БЕЗ профилей CLI.
    Ingest {
        raw_upload_dir: PathBuf,
        staging_dir: PathBuf,
        server_bin: PathBuf,
        args: Vec<String>,
    },
    /// Headless OAuth-активация (без `/workspace`, с `umask 077`).
    Login {
        ephemeral_home: PathBuf,
        credentials: CredentialsMount,
        cli_bundle: CliBundleMount,
        args: Vec<String>,
        uid: u32,
    },
    /// Чтение документов без shell и без `/scratch` (`/workspace` строго RO, результат в `/out`).
    DocRead {
        ephemeral_home: PathBuf,
        credentials: CredentialsMount,
        snapshot_dir: PathBuf,
        out_dir: PathBuf,
        cli_bundle: CliBundleMount,
        packs: Vec<PackMount>,
        args: Vec<String>,
        uid: u32,
    },
    /// Вычисления внутри квотированного `/scratch` (`--size <bytes> --tmpfs /scratch`), `/workspace` RO.
    WorkspaceCompute {
        ephemeral_home: PathBuf,
        credentials: CredentialsMount,
        snapshot_dir: PathBuf,
        out_dir: PathBuf,
        scratch_size_bytes: u64,
        cli_bundle: CliBundleMount,
        packs: Vec<PackMount>,
        probe_binary: Option<PathBuf>,
        args: Vec<String>,
        uid: u32,
    },
    /// Изолированный запуск внешнего валидатора (`--unshare-net --seccomp`).
    Validator {
        pack: PackMount,
        snapshot_dir: PathBuf,
        exec_rel_path: PathBuf,
        args: Vec<String>,
        limits: ValidatorLimits,
    },
}

fn push_ro_bind(argv: &mut Vec<OsString>, src: &Path, dst: &str) {
    argv.push("--ro-bind".into());
    argv.push(src.as_os_str().to_os_string());
    argv.push(dst.into());
}

fn push_bind(argv: &mut Vec<OsString>, src: &Path, dst: &str) {
    argv.push("--bind".into());
    argv.push(src.as_os_str().to_os_string());
    argv.push(dst.into());
}

fn push_setenv(argv: &mut Vec<OsString>, k: &str, v: &str) {
    argv.push("--setenv".into());
    argv.push(k.into());
    argv.push(v.into());
}

// An RO bind is ineffective if the same inode tree is reachable through a
// second writable mount. Compare resolved host paths before spawning.
fn disjoint_directories(paths: &[&Path]) -> std::io::Result<()> {
    let mut resolved = Vec::with_capacity(paths.len());
    for path in paths {
        let dir = path.canonicalize()?;
        if !dir.is_dir()
            || resolved
                .iter()
                .any(|other: &PathBuf| other.starts_with(&dir) || dir.starts_with(other))
        {
            return Err(crate::invalid(
                "sandbox source directories must be disjoint",
            ));
        }
        validate_mount_root(&dir)?;
        resolved.push(dir);
    }
    Ok(())
}
fn validate_mount_root(path: &Path) -> std::io::Result<()> {
    if path.parent().is_none()
        || std::env::var_os("HOME")
            .map(PathBuf::from)
            .is_some_and(|home| home.starts_with(path) || path == home.join(".codex"))
    {
        return Err(crate::invalid(
            "refusing to mount a host home or filesystem root",
        ));
    }
    Ok(())
}

/// Строит полный список аргументов для `/usr/bin/bwrap` (без самого пути `bwrap`).
pub fn build_bwrap_args(profile: &BwrapProfile) -> std::io::Result<Vec<OsString>> {
    build_bwrap_args_with_seccomp(profile, None)
}

/// Строит полный список аргументов для `/usr/bin/bwrap` с опциональным fd seccomp-фильтра (`Ingest`).
pub fn build_bwrap_args_with_seccomp(
    profile: &BwrapProfile,
    seccomp_fd: Option<i32>,
) -> std::io::Result<Vec<OsString>> {
    let mut argv: Vec<OsString> = Vec::with_capacity(80);

    for (src, dst, optional) in [
        ("/usr", "/usr", false),
        ("/bin", "/bin", false),
        ("/lib", "/lib", false),
        ("/lib64", "/lib64", true),
    ] {
        argv.push(
            if optional {
                "--ro-bind-try"
            } else {
                "--ro-bind"
            }
            .into(),
        );
        argv.push(src.into());
        argv.push(dst.into());
    }

    argv.extend(["--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp"].map(OsString::from));
    if matches!(
        profile,
        BwrapProfile::Ingest { .. } | BwrapProfile::Validator { .. }
    ) {
        argv.extend(
            [
                "--unshare-all",
                "--new-session",
                "--die-with-parent",
                "--cap-drop",
                "ALL",
                "--clearenv",
            ]
            .map(OsString::from),
        );
    } else {
        argv.extend(
            [
                "--unshare-pid",
                "--unshare-ipc",
                "--die-with-parent",
                "--cap-drop",
                "ALL",
                "--clearenv",
            ]
            .map(OsString::from),
        );
    }

    match profile {
        BwrapProfile::Ingest {
            raw_upload_dir,
            staging_dir,
            ..
        } => disjoint_directories(&[raw_upload_dir, staging_dir])?,
        BwrapProfile::Login {
            ephemeral_home,
            credentials,
            cli_bundle,
            ..
        } => disjoint_directories(&[
            ephemeral_home,
            &credentials.host_dir,
            &cli_bundle.host_bundle_dir,
        ])?,
        BwrapProfile::DocRead {
            ephemeral_home,
            credentials,
            cli_bundle,
            snapshot_dir,
            out_dir,
            packs,
            ..
        }
        | BwrapProfile::WorkspaceCompute {
            ephemeral_home,
            credentials,
            cli_bundle,
            snapshot_dir,
            out_dir,
            packs,
            ..
        } => {
            validate_packs_metadata(packs)?;
            let mut dirs: Vec<&Path> = vec![
                ephemeral_home,
                &credentials.host_dir,
                &cli_bundle.host_bundle_dir,
                snapshot_dir,
                out_dir,
            ];
            dirs.extend(packs.iter().map(|p| p.host_dir.as_path()));
            disjoint_directories(&dirs)?;
        }
        BwrapProfile::Validator {
            pack, snapshot_dir, ..
        } => {
            if !is_id(&pack.pack_id) {
                return Err(crate::invalid("invalid validator pack_id"));
            }
            disjoint_directories(&[&pack.host_dir, snapshot_dir])?;
        }
    }
    push_setenv(&mut argv, "AGY_CLI_DISABLE_AUTO_UPDATE", "true");
    match profile {
        BwrapProfile::Ingest {
            raw_upload_dir,
            staging_dir,
            server_bin,
            args,
        } => {
            argv.push("--unshare-net".into());
            if let Some(fd) = seccomp_fd {
                if fd < 3 {
                    return Err(crate::invalid("seccomp fd must be >= 3"));
                }
                argv.push("--seccomp".into());
                argv.push(fd.to_string().into());
            }
            let canonical_bin = std::fs::canonicalize(server_bin)?;
            push_ro_bind(&mut argv, &canonical_bin, "/opt/bin/agenthub-server");
            push_ro_bind(&mut argv, raw_upload_dir, "/in");
            push_bind(&mut argv, staging_dir, "/staging");
            argv.extend(["--chdir", "/staging"].map(OsString::from));
            push_setenv(&mut argv, "PATH", "/usr/bin:/bin");
            argv.push("--".into());
            argv.push("/opt/bin/agenthub-server".into());
            argv.extend(args.iter().map(OsString::from));
        }

        BwrapProfile::Login {
            ephemeral_home,
            credentials,
            cli_bundle,
            args,
            uid,
        } => {
            let entry = add_network_and_cli_common(
                &mut argv,
                ephemeral_home,
                credentials,
                cli_bundle,
                &[],
                *uid,
            )?;
            argv.extend(["--chdir", "/home/runner"].map(OsString::from));
            argv.push("--".into());
            argv.push(entry);
            argv.extend(args.iter().map(OsString::from));
        }

        BwrapProfile::DocRead {
            ephemeral_home,
            credentials,
            snapshot_dir,
            out_dir,
            cli_bundle,
            packs,
            args,
            uid,
        } => {
            let entry = add_network_and_cli_common(
                &mut argv,
                ephemeral_home,
                credentials,
                cli_bundle,
                packs,
                *uid,
            )?;
            push_pack_mounts(&mut argv, packs)?;
            push_ro_bind(&mut argv, snapshot_dir, "/workspace");
            push_bind(&mut argv, out_dir, "/out");
            argv.extend(["--chdir", "/workspace"].map(OsString::from));
            argv.push("--".into());
            argv.push(entry);
            argv.extend(args.iter().map(OsString::from));
        }

        BwrapProfile::WorkspaceCompute {
            ephemeral_home,
            credentials,
            snapshot_dir,
            out_dir,
            scratch_size_bytes,
            cli_bundle,
            packs,
            probe_binary,
            args,
            uid,
        } => {
            let entry = add_network_and_cli_common(
                &mut argv,
                ephemeral_home,
                credentials,
                cli_bundle,
                packs,
                *uid,
            )?;
            push_pack_mounts(&mut argv, packs)?;
            if let Some(probe) = probe_binary {
                let canon_probe = std::fs::canonicalize(probe)?;
                if !canon_probe.is_file() {
                    return Err(crate::invalid("probe_binary must be a regular file"));
                }
                let mut check_dirs: Vec<&Path> = vec![
                    ephemeral_home,
                    &credentials.host_dir,
                    &cli_bundle.host_bundle_dir,
                    snapshot_dir,
                    out_dir,
                ];
                check_dirs.extend(packs.iter().map(|p| p.host_dir.as_path()));
                for dir in check_dirs {
                    let canon_dir = std::fs::canonicalize(dir)?;
                    if canon_probe.starts_with(&canon_dir) {
                        return Err(crate::invalid(
                            "probe_binary must not reside inside sandbox mount directories",
                        ));
                    }
                }
                push_ro_bind(&mut argv, &canon_probe, "/opt/bin/agenthub-probe");
            }
            push_ro_bind(&mut argv, snapshot_dir, "/workspace");
            push_bind(&mut argv, out_dir, "/out");
            if *scratch_size_bytes == 0 {
                return Err(crate::invalid("empty scratch quota"));
            }
            // Ограниченная по размеру временная ФС для /scratch (защита диска хоста)
            argv.push("--size".into());
            argv.push(scratch_size_bytes.to_string().into());
            argv.push("--perms".into());
            argv.push("0700".into());
            argv.push("--tmpfs".into());
            argv.push("/scratch".into());
            // Gemini loads project settings relative to cwd even with GEMINI_CLI_HOME set.
            if credentials
                .extra_env
                .iter()
                .any(|(key, _)| key == "GEMINI_SYSTEM_MD")
            {
                push_ro_bind(&mut argv, &snapshot_dir.join(".gemini"), "/scratch/.gemini");
            }
            argv.extend(["--chdir", "/scratch"].map(OsString::from));
            argv.push("--".into());
            argv.push(entry);
            argv.extend(args.iter().map(OsString::from));
        }

        BwrapProfile::Validator {
            pack,
            snapshot_dir,
            exec_rel_path,
            args,
            limits: _,
        } => {
            if exec_rel_path.as_os_str().is_empty()
                || exec_rel_path.is_absolute()
                || !exec_rel_path
                    .components()
                    .all(|c| matches!(c, Component::Normal(_)))
            {
                return Err(crate::invalid("invalid validator executable path"));
            }
            let canon_pack = std::fs::canonicalize(&pack.host_dir)?;
            let canon_exec = std::fs::canonicalize(canon_pack.join(exec_rel_path))?;
            if !canon_exec.is_file() || !canon_exec.starts_with(&canon_pack) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "validator executable resolves outside pack mount_dir",
                ));
            }
            let rel_inside = canon_exec
                .strip_prefix(&canon_pack)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;

            argv.push("--unshare-net".into());
            if let Some(fd) = seccomp_fd {
                if fd < 3 {
                    return Err(crate::invalid("seccomp fd must be >= 3"));
                }
                argv.push("--seccomp".into());
                argv.push(fd.to_string().into());
            }
            argv.extend(
                ["--ro-bind-try", "/etc/ld.so.cache", "/etc/ld.so.cache"].map(OsString::from),
            );
            push_ro_bind(
                &mut argv,
                &canon_pack,
                &format!("/opt/packs/{}", pack.pack_id),
            );
            push_ro_bind(&mut argv, snapshot_dir, "/workspace");
            argv.extend(["--chdir", "/workspace"].map(OsString::from));
            push_setenv(&mut argv, "PATH", "/usr/bin:/bin");
            push_setenv(&mut argv, "LANG", "C.UTF-8");
            argv.push("--".into());
            argv.push(
                PathBuf::from(format!("/opt/packs/{}", pack.pack_id))
                    .join(rel_inside)
                    .into_os_string(),
            );
            argv.extend(args.iter().map(OsString::from));
        }
    }

    if argv.iter().any(|a| {
        a == "--dangerously-skip-permissions"
            || a.to_str()
                .is_some_and(|s| s.starts_with("--dangerously-skip-permissions="))
    }) {
        return Err(crate::invalid("permission bypass is prohibited"));
    }
    Ok(argv)
}

fn validate_packs_metadata(packs: &[PackMount]) -> std::io::Result<()> {
    let mut seen = BTreeSet::new();
    for pack in packs {
        if !is_id(&pack.pack_id) {
            return Err(crate::invalid("invalid capability pack id"));
        }
        if !seen.insert(pack.pack_id.as_str()) {
            return Err(crate::invalid("duplicate capability pack mount"));
        }
    }
    Ok(())
}

fn sorted_packs(packs: &[PackMount]) -> Vec<&PackMount> {
    let mut sorted: Vec<&PackMount> = packs.iter().collect();
    sorted.sort_by(|a, b| a.pack_id.cmp(&b.pack_id));
    sorted
}

fn push_pack_mounts(argv: &mut Vec<OsString>, packs: &[PackMount]) -> std::io::Result<()> {
    for pack in sorted_packs(packs) {
        let canon = std::fs::canonicalize(&pack.host_dir)?;
        push_ro_bind(argv, &canon, &format!("/opt/packs/{}", pack.pack_id));
    }
    Ok(())
}

fn add_network_and_cli_common(
    argv: &mut Vec<OsString>,
    ephemeral_home: &Path,
    credentials: &CredentialsMount,
    cli_bundle: &CliBundleMount,
    packs: &[PackMount],
    uid: u32,
) -> std::io::Result<OsString> {
    for (src, dst, optional) in [
        ("/etc/resolv.conf", "/etc/resolv.conf", false),
        ("/etc/ssl", "/etc/ssl", false),
        ("/etc/ca-certificates", "/etc/ca-certificates", true),
    ] {
        argv.push(
            if optional {
                "--ro-bind-try"
            } else {
                "--ro-bind"
            }
            .into(),
        );
        argv.push(src.into());
        argv.push(dst.into());
    }

    // Монтируем ПОЛНЫЙ RO-комплект установки CLI (сохраняя соседние бинарники и ресурсы!)
    if !cli_bundle.entrypoint_rel.is_relative()
        || cli_bundle
            .entrypoint_rel
            .components()
            .any(|c| !matches!(c, std::path::Component::Normal(_)))
    {
        return Err(crate::invalid("invalid CLI entrypoint"));
    }
    let canonical_bundle = std::fs::canonicalize(&cli_bundle.host_bundle_dir)?;
    let canonical_entry = std::fs::canonicalize(canonical_bundle.join(&cli_bundle.entrypoint_rel))?;
    if !canonical_entry.is_file() || !canonical_entry.starts_with(&canonical_bundle) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "CLI entrypoint resolves outside cli_bundle_dir",
        ));
    }
    let rel_inside = canonical_entry
        .strip_prefix(&canonical_bundle)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
    push_ro_bind(argv, &canonical_bundle, "/opt/cli-bundle");
    let container_entry = PathBuf::from("/opt/cli-bundle").join(rel_inside);

    // Изоляция D-Bus / XDG_RUNTIME_DIR с явным режимом 0700
    let runtime_dir = format!("/run/user/{uid}");
    argv.extend(["--perms", "0700", "--tmpfs", &runtime_dir].map(OsString::from));

    // Одноразовый $HOME + проекция ТОЛЬКО минимального credentials-контура профиля
    if !credentials
        .container_target
        .strip_prefix("/home/runner")
        .is_ok_and(|p| {
            !p.as_os_str().is_empty()
                && p.components()
                    .all(|c| matches!(c, std::path::Component::Normal(_)))
        })
    {
        return Err(crate::invalid(
            "credentials target must be inside ephemeral HOME",
        ));
    }
    push_bind(argv, ephemeral_home, "/home/runner");
    argv.push("--bind".into());
    argv.push(credentials.host_dir.as_os_str().to_os_string());
    argv.push(credentials.container_target.as_os_str().to_os_string());

    push_setenv(argv, "HOME", "/home/runner");
    let mut path_env =
        String::from("/opt/cli-bundle/bin:/opt/cli-bundle:/usr/local/bin:/usr/bin:/bin");
    for pack in sorted_packs(packs) {
        path_env.push_str(":/opt/packs/");
        path_env.push_str(&pack.pack_id);
        path_env.push_str("/bin");
    }
    push_setenv(argv, "PATH", &path_env);
    push_setenv(argv, "XDG_RUNTIME_DIR", &runtime_dir);

    for (k, v) in &credentials.extra_env {
        if !matches!(
            k.as_str(),
            "CODEX_HOME"
                | "GEMINI_CLI_HOME"
                | "GEMINI_FORCE_FILE_STORAGE"
                | "NO_BROWSER"
                | "CLAUDE_CONFIG_DIR"
                | "GEMINI_SYSTEM_MD"
                | "XDG_CONFIG_HOME"
                | "TRACEPARENT"
        ) {
            return Err(crate::invalid(
                "unsupported credential environment variable",
            ));
        }
        if k == "XDG_CONFIG_HOME"
            && !Path::new(v).strip_prefix("/home/runner").is_ok_and(|p| {
                !p.as_os_str().is_empty()
                    && p.components()
                        .all(|c| matches!(c, std::path::Component::Normal(_)))
            })
        {
            return Err(crate::invalid(
                "XDG_CONFIG_HOME must be inside /home/runner/",
            ));
        }
        push_setenv(argv, k, v);
    }

    Ok(container_entry.into_os_string())
}

/// Returns classic BPF bytecode (`sock_filter[]`) blocking high-risk kernel/escape syscalls for `BwrapProfile::Ingest`.
pub fn ingest_seccomp_bpf_bytes() -> Vec<u8> {
    const BPF_LD: u16 = 0x00;
    const BPF_W: u16 = 0x00;
    const BPF_ABS: u16 = 0x20;
    const BPF_JMP: u16 = 0x05;
    const BPF_JEQ: u16 = 0x10;
    const BPF_K: u16 = 0x00;
    const BPF_RET: u16 = 0x06;
    const SECCOMP_RET_KILL_PROCESS: u32 = 0x8000_0000;
    const SECCOMP_RET_ERRNO: u32 = 0x0005_0000;
    const SECCOMP_RET_ALLOW: u32 = 0x7fff_0000;

    #[cfg(target_arch = "x86_64")]
    const EXPECTED_AUDIT_ARCH: u32 = 0xc000_003e;
    #[cfg(target_arch = "aarch64")]
    const EXPECTED_AUDIT_ARCH: u32 = 0xc000_00b7;

    let denied_syscalls: &[i64] = &[
        nix::libc::SYS_ptrace,
        nix::libc::SYS_mount,
        nix::libc::SYS_umount2,
        nix::libc::SYS_pivot_root,
        nix::libc::SYS_chroot,
        nix::libc::SYS_init_module,
        nix::libc::SYS_finit_module,
        nix::libc::SYS_delete_module,
        nix::libc::SYS_kexec_load,
        nix::libc::SYS_bpf,
        nix::libc::SYS_perf_event_open,
        nix::libc::SYS_userfaultfd,
        nix::libc::SYS_io_uring_setup,
        nix::libc::SYS_io_uring_enter,
        nix::libc::SYS_io_uring_register,
        nix::libc::SYS_keyctl,
        nix::libc::SYS_add_key,
        nix::libc::SYS_request_key,
        nix::libc::SYS_unshare,
        nix::libc::SYS_setns,
        nix::libc::SYS_open_by_handle_at,
        nix::libc::SYS_name_to_handle_at,
        nix::libc::SYS_swapon,
        nix::libc::SYS_swapoff,
        nix::libc::SYS_reboot,
        nix::libc::SYS_sethostname,
        nix::libc::SYS_setdomainname,
        nix::libc::SYS_process_vm_readv,
        nix::libc::SYS_process_vm_writev,
    ];

    let mut insns: Vec<(u16, u8, u8, u32)> = Vec::with_capacity(4 + denied_syscalls.len() + 2);
    // Validate arch == host 64-bit arch before inspecting syscall number.
    insns.push((BPF_LD | BPF_W | BPF_ABS, 0, 0, 4));
    insns.push((BPF_JMP | BPF_JEQ | BPF_K, 1, 0, EXPECTED_AUDIT_ARCH));
    insns.push((BPF_RET | BPF_K, 0, 0, SECCOMP_RET_KILL_PROCESS));
    // Load syscall number (`offsetof(seccomp_data, nr) == 0`).
    insns.push((BPF_LD | BPF_W | BPF_ABS, 0, 0, 0));

    let total = denied_syscalls.len();
    for (idx, &nr) in denied_syscalls.iter().enumerate() {
        let jt = (total - idx) as u8;
        insns.push((BPF_JMP | BPF_JEQ | BPF_K, jt, 0, nr as u32));
    }
    insns.push((BPF_RET | BPF_K, 0, 0, SECCOMP_RET_ALLOW));
    insns.push((
        BPF_RET | BPF_K,
        0,
        0,
        SECCOMP_RET_ERRNO | (nix::libc::EPERM as u32),
    ));

    let mut out = Vec::with_capacity(insns.len() * 8);
    for (code, jt, jf, k) in insns {
        out.extend_from_slice(&code.to_ne_bytes());
        out.push(jt);
        out.push(jf);
        out.extend_from_slice(&k.to_ne_bytes());
    }
    out
}

/// Resolve a standalone installation or a conventional bundle/bin/entry.
/// More complex layouts must use the explicit configured bundle root.
pub fn resolve_cli_mounts(cli_bin: &Path) -> std::io::Result<CliBundleMount> {
    let entry = cli_bin.canonicalize()?;
    let parent = entry
        .parent()
        .ok_or(crate::invalid("missing CLI installation"))?;
    let root = if parent.file_name().is_some_and(|n| n == "bin") && !entry.starts_with("/usr") {
        parent
            .parent()
            .ok_or(crate::invalid("missing bundle root"))?
    } else {
        parent
    };
    validate_mount_root(root)?;
    Ok(CliBundleMount {
        host_bundle_dir: root.into(),
        entrypoint_rel: entry
            .strip_prefix(root)
            .map_err(std::io::Error::other)?
            .into(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, io};
    use tempfile::tempdir;

    fn invalid(msg: &str) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidInput, msg)
    }

    fn test_login_profile(
        extra_env: Vec<(String, String)>,
    ) -> io::Result<(tempfile::TempDir, BwrapProfile)> {
        let tmp = tempdir()?;
        let eph = tmp.path().join("home");
        let creds = tmp.path().join("creds");
        let bundle = tmp.path().join("bundle");
        fs::create_dir_all(&eph)?;
        fs::create_dir_all(&creds)?;
        fs::create_dir_all(&bundle)?;
        fs::write(bundle.join("cli"), b"#!/bin/sh\n")?;
        let profile = BwrapProfile::Login {
            ephemeral_home: eph,
            credentials: CredentialsMount {
                host_dir: creds,
                container_target: "/home/runner/.gemini".into(),
                extra_env,
            },
            cli_bundle: CliBundleMount {
                host_bundle_dir: bundle,
                entrypoint_rel: "cli".into(),
            },
            args: vec![],
            uid: 1000,
        };
        Ok((tmp, profile))
    }

    #[test]
    fn pack_mounts_are_sorted_disjoint_and_single_path_at_end() -> io::Result<()> {
        let tmp = tempdir()?;
        let eph = tmp.path().join("home");
        let creds = tmp.path().join("creds");
        let bundle = tmp.path().join("bundle");
        let snap = tmp.path().join("snap");
        let out = tmp.path().join("out");
        let pack_b = tmp.path().join("pack_b");
        let pack_a = tmp.path().join("pack_a");
        for d in [&eph, &creds, &bundle, &snap, &out, &pack_b, &pack_a] {
            fs::create_dir_all(d)?;
        }
        fs::write(bundle.join("cli"), b"#!/bin/sh\n")?;

        let profile = BwrapProfile::WorkspaceCompute {
            ephemeral_home: eph,
            credentials: CredentialsMount {
                host_dir: creds,
                container_target: "/home/runner/.codex".into(),
                extra_env: vec![],
            },
            snapshot_dir: snap.clone(),
            out_dir: out,
            scratch_size_bytes: 1024 * 1024,
            cli_bundle: CliBundleMount {
                host_bundle_dir: bundle,
                entrypoint_rel: "cli".into(),
            },
            packs: vec![
                PackMount {
                    pack_id: "zeta-pack".into(),
                    host_dir: pack_b,
                    version: "1.0.0".into(),
                },
                PackMount {
                    pack_id: "alpha-pack".into(),
                    host_dir: pack_a,
                    version: "1.0.0".into(),
                },
            ],
            probe_binary: None,
            args: vec![],
            uid: 1000,
        };
        let argv = build_bwrap_args(&profile)?;
        let path_count = argv
            .windows(2)
            .filter(|w| w[0] == "--setenv" && w[1] == "PATH")
            .count();
        assert_eq!(path_count, 1);
        let path_val = argv
            .windows(3)
            .find(|w| w[0] == "--setenv" && w[1] == "PATH")
            .ok_or_else(|| invalid("missing PATH setenv"))?[2]
            .to_string_lossy()
            .into_owned();
        assert!(
            path_val
                .starts_with("/opt/cli-bundle/bin:/opt/cli-bundle:/usr/local/bin:/usr/bin:/bin:")
        );
        assert!(path_val.ends_with(":/opt/packs/alpha-pack/bin:/opt/packs/zeta-pack/bin"));

        let ro_alpha = argv
            .windows(3)
            .position(|w| w[0] == "--ro-bind" && w[2] == "/opt/packs/alpha-pack")
            .ok_or_else(|| invalid("alpha-pack not mounted"))?;
        let ro_zeta = argv
            .windows(3)
            .position(|w| w[0] == "--ro-bind" && w[2] == "/opt/packs/zeta-pack")
            .ok_or_else(|| invalid("zeta-pack not mounted"))?;
        assert!(ro_alpha < ro_zeta);

        // Overlapping pack mount with snapshot_dir must be rejected.
        let mut overlapping = profile;
        if let BwrapProfile::WorkspaceCompute { packs, .. } = &mut overlapping {
            packs[0].host_dir = snap.join("nested");
            fs::create_dir_all(&packs[0].host_dir)?;
        }
        assert!(build_bwrap_args(&overlapping).is_err());
        Ok(())
    }

    #[test]
    fn validator_profile_isolates_network_and_confines_exec() -> io::Result<()> {
        let tmp = tempdir()?;
        let pack_dir = tmp.path().join("pack");
        let snap = tmp.path().join("snap");
        fs::create_dir_all(pack_dir.join("bin"))?;
        fs::create_dir_all(&snap)?;
        fs::write(pack_dir.join("bin/val"), b"#!/bin/sh\n")?;

        let profile = BwrapProfile::Validator {
            pack: PackMount {
                pack_id: "acme-val".into(),
                host_dir: pack_dir.clone(),
                version: "1.0.0".into(),
            },
            snapshot_dir: snap,
            exec_rel_path: "bin/val".into(),
            args: vec!["--workspace".into(), "/workspace".into()],
            limits: ValidatorLimits {
                max_memory_bytes: 256 * 1024 * 1024,
                timeout_secs: 15,
            },
        };
        let argv = build_bwrap_args_with_seccomp(&profile, Some(7))?;
        for flag in [
            "--unshare-all",
            "--new-session",
            "--unshare-net",
            "--seccomp",
            "--clearenv",
        ] {
            assert!(argv.iter().any(|a| a == flag), "missing {flag}");
        }
        assert!(argv.iter().any(|a| a == "/opt/packs/acme-val/bin/val"));

        let bad_rel = BwrapProfile::Validator {
            pack: PackMount {
                pack_id: "acme-val".into(),
                host_dir: pack_dir,
                version: "1.0.0".into(),
            },
            snapshot_dir: tmp.path().join("snap"),
            exec_rel_path: "../outside".into(),
            args: vec![],
            limits: ValidatorLimits {
                max_memory_bytes: 256 * 1024 * 1024,
                timeout_secs: 15,
            },
        };
        assert!(build_bwrap_args(&bad_rel).is_err());
        Ok(())
    }

    #[test]
    fn xdg_config_home_must_start_with_home_runner() -> io::Result<()> {
        let (_tmp, ok_profile) = test_login_profile(vec![(
            "XDG_CONFIG_HOME".into(),
            "/home/runner/.gemini/xdg-config".into(),
        )])?;
        let argv = build_bwrap_args(&ok_profile)?;
        assert!(argv.windows(3).any(|w| w[0] == "--setenv"
            && w[1] == "XDG_CONFIG_HOME"
            && w[2] == "/home/runner/.gemini/xdg-config"));

        for bad in [
            "/etc/xdg",
            "/home/runner",
            "/home/runner/../etc",
            "relative/dir",
        ] {
            let (_tmp, bad_profile) =
                test_login_profile(vec![("XDG_CONFIG_HOME".into(), bad.into())])?;
            let err = build_bwrap_args(&bad_profile)
                .err()
                .ok_or_else(|| invalid("invalid XDG_CONFIG_HOME should be rejected"))?;
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        }
        Ok(())
    }
}
