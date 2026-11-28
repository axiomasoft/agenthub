//! Эталонный сборщик argv для 4 профилей Linux `bubblewrap` (`bwrap 0.9.0`).
//!
//! Закрытые инварианты безопасности:
//! - НИКАКОГО `sh -c` — argv собирается строго массивом `OsString`.
//! - Монтируется полный RO-комплект установки CLI (`bundle_dir` -> `/opt/cli-bundle`),
//!   чтобы сохранять соседние бинарники и ресурсы (например `codex-exec-server`, `codex-resources`).
//! - Приватный `/run/user/<uid>` монтируется с явными правами `--perms 0700 --tmpfs`.
//! - В `WorkspaceCompute` каталог `/scratch` квотирован по объёму через `--size <bytes> --tmpfs /scratch`.
//! - В `Ingest` обязателен `--unshare-net` и полное отсутствие секретов/профилей.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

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
        args: Vec<String>,
        uid: u32,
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
    let mut argv: Vec<OsString> = Vec::with_capacity(72);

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
            ..
        }
        | BwrapProfile::WorkspaceCompute {
            ephemeral_home,
            credentials,
            cli_bundle,
            snapshot_dir,
            out_dir,
            ..
        } => disjoint_directories(&[
            ephemeral_home,
            &credentials.host_dir,
            &cli_bundle.host_bundle_dir,
            snapshot_dir,
            out_dir,
        ])?,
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
            args,
            uid,
        } => {
            let entry = add_network_and_cli_common(
                &mut argv,
                ephemeral_home,
                credentials,
                cli_bundle,
                *uid,
            )?;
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
            args,
            uid,
        } => {
            let entry = add_network_and_cli_common(
                &mut argv,
                ephemeral_home,
                credentials,
                cli_bundle,
                *uid,
            )?;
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

fn add_network_and_cli_common(
    argv: &mut Vec<OsString>,
    ephemeral_home: &Path,
    credentials: &CredentialsMount,
    cli_bundle: &CliBundleMount,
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
    push_setenv(
        argv,
        "PATH",
        "/opt/cli-bundle/bin:/opt/cli-bundle:/usr/local/bin:/usr/bin:/bin",
    );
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
        ) {
            return Err(crate::invalid(
                "unsupported credential environment variable",
            ));
        }
        push_setenv(argv, k, v);
    }

    Ok(container_entry.into_os_string())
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
