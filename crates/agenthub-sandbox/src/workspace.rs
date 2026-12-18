use crate::invalid;
use rustix::fs::{self as at, AtFlags, Dir, FileType, Mode, OFlags, RenameFlags};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    ffi::OsStr,
    fs::{self, File, Permissions},
    io::{self, Read, Write},
    os::unix::{
        ffi::OsStrExt,
        fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    },
    path::{Component, Path, PathBuf},
    sync::Mutex,
};
use unicode_normalization::UnicodeNormalization;
use uuid::Uuid;

pub struct AttemptDirs {
    pub root: PathBuf,
    pub ephemeral_home: PathBuf,
    pub out_dir: PathBuf,
    pub scratch_dir: Option<PathBuf>,
}
fn mkdir(path: &Path) -> io::Result<()> {
    fs::DirBuilder::new().mode(0o700).create(path)
}
impl AttemptDirs {
    pub fn new(runtime: &Path, id: Uuid) -> io::Result<Self> {
        let root = runtime.join(id.to_string());
        mkdir(&root)?;
        let dirs = Self {
            ephemeral_home: root.join("home"),
            out_dir: root.join("out"),
            scratch_dir: None,
            root,
        };
        mkdir(&dirs.ephemeral_home)?;
        mkdir(&dirs.out_dir)?;
        Ok(dirs)
    }
}
impl Drop for AttemptDirs {
    fn drop(&mut self) {
        let _ = remove_dir_thawed(&self.root);
    }
}

/// Remove a sandbox-writable directory tree, restoring traversal permissions
/// on nested directories (without following symlinks) if `remove_dir_all` fails.
pub fn remove_dir_thawed(path: &Path) -> io::Result<()> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(_) => {
            // The sandbox can chmod its own output directories. Restore
            // traversal on directories only, without following symlinks.
            thaw(path);
            match fs::remove_dir_all(path) {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
                Err(err) => Err(err),
            }
        }
    }
}

#[derive(Clone)]
pub struct UploadRecord {
    pub size_bytes: u64,
    pub sha256: String,
}
pub type UploadRegistry = BTreeMap<Uuid, UploadRecord>;
pub struct PublishedSnapshot {
    pub dir: PathBuf,
    pub snapshot_sha256: String,
    pub manifest_path: PathBuf,
}
pub struct SnapshotPublisher;

const OPEN: OFlags = OFlags::RDONLY
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK)
    .union(OFlags::CLOEXEC);
fn relative(path: &Path) -> io::Result<&Path> {
    if path.as_os_str().is_empty() || !path.components().all(|c| matches!(c, Component::Normal(_)))
    {
        return Err(invalid("unsafe snapshot path"));
    }
    Ok(path)
}
fn open_file(root: &File, path: &Path) -> io::Result<File> {
    let mut parent = root.try_clone()?;
    let mut parts = relative(path)?.iter().peekable();
    while let Some(p) = parts.next() {
        let flags = if parts.peek().is_some() {
            OPEN | OFlags::DIRECTORY
        } else {
            OPEN
        };
        parent = File::from(at::openat(parent, p, flags, Mode::empty())?);
    }
    let m = parent.metadata()?;
    if !m.is_file() || m.nlink() != 1 {
        return Err(invalid("expected private regular file"));
    }
    Ok(parent)
}
pub fn read_artifact(root: &Path, relative_path: &Path, max_bytes: u64) -> io::Result<Vec<u8>> {
    let root = File::from(at::open(root, OPEN | OFlags::DIRECTORY, Mode::empty())?);
    read_bounded(open_file(&root, relative_path)?, max_bytes)
}
fn read_bounded(file: File, max: u64) -> io::Result<Vec<u8>> {
    let mut data = Vec::new();
    file.take(max.saturating_add(1)).read_to_end(&mut data)?;
    if data.len() as u64 > max {
        return Err(invalid("artifact too large"));
    }
    Ok(data)
}
fn inventory(dir: &File, prefix: &Path, files: &mut HashSet<PathBuf>) -> io::Result<()> {
    for entry in Dir::read_from(dir)? {
        let entry = entry?;
        let name = OsStr::from_bytes(entry.file_name().to_bytes());
        if name == "." || name == ".." {
            continue;
        }
        let path = prefix.join(name);
        let normalized_lower: String = name
            .to_string_lossy()
            .nfc()
            .collect::<String>()
            .to_ascii_lowercase();
        if normalized_lower == ".skills" || normalized_lower == "validator_config.json" {
            return Err(invalid("reserved preset name in staging"));
        }
        if matches!(
            name.to_str(),
            Some(
                "AGENTS.md"
                    | "AGENTS.override.md"
                    | ".agents"
                    | ".gemini"
                    | "system_prompt.md"
                    | "task_instructions.md"
                    | "schema.json"
            )
        ) || (name == "manifest.json" && !prefix.as_os_str().is_empty())
        {
            return Err(invalid("reserved preset name in staging"));
        }
        if prefix.as_os_str().is_empty()
            && name != "raw"
            && name != "normalized"
            && name != "manifest.json"
        {
            return Err(invalid("unexpected or reserved staging entry"));
        }
        let stat = at::statat(dir, name, AtFlags::SYMLINK_NOFOLLOW)?;
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::Directory => {
                let fd = File::from(at::openat(
                    dir,
                    name,
                    OPEN | OFlags::DIRECTORY,
                    Mode::empty(),
                )?);
                inventory(&fd, &path, files)?;
            }
            FileType::RegularFile if stat.st_nlink == 1 => {
                files.insert(path);
            }
            _ => return Err(invalid("link or special file in staging")),
        }
    }
    Ok(())
}

#[derive(Deserialize)]
struct Manifest {
    job_id: Uuid,
    files: Vec<Raw>,
    normalized_artifacts: Vec<Artifact>,
}
#[derive(Deserialize)]
struct Raw {
    file_id: Uuid,
    raw_path: PathBuf,
    size_bytes: u64,
    sha256: String,
}
#[derive(Deserialize)]
struct Artifact {
    source_file_id: Uuid,
    path: PathBuf,
    sha256: String,
}

impl SnapshotPublisher {
    /// The caller has stopped the ingest process tree. The snapshot outlives
    /// attempt directories and is removed by job retention.
    pub fn publish(
        staging: &Path,
        snapshots: &Path,
        job_id: Uuid,
        registry: &UploadRegistry,
        presets: &BTreeMap<PathBuf, String>,
    ) -> io::Result<PublishedSnapshot> {
        let source = File::from(at::open(staging, OPEN | OFlags::DIRECTORY, Mode::empty())?);
        let mut remaining = HashSet::new();
        inventory(&source, Path::new(""), &mut remaining)?;
        let manifest_path = Path::new("manifest.json");
        remaining.remove(manifest_path);
        let bytes = read_bounded(open_file(&source, manifest_path)?, 4 << 20)?;
        let document: serde_json::Value = serde_json::from_slice(&bytes)?;
        let schema = serde_json::from_str(include_str!(
            "../../../config/schemas/manifest.v1.schema.json"
        ))?;
        let validator = jsonschema::options()
            .should_validate_formats(true)
            .build(&schema)
            .map_err(|_| invalid("invalid manifest schema"))?;
        if !validator.is_valid(&document) {
            return Err(invalid("invalid workspace manifest"));
        }
        let manifest: Manifest = serde_json::from_value(document)?;
        if manifest.job_id != job_id || manifest.files.len() != registry.len() {
            return Err(invalid("upload registry mismatch"));
        }
        let mut seen = HashSet::new();
        let mut inputs = Vec::new();
        for f in manifest.files {
            let record = registry.get(&f.file_id).ok_or(invalid("unknown upload"))?;
            if !seen.insert(f.file_id)
                || record.size_bytes != f.size_bytes
                || record.sha256 != f.sha256
            {
                return Err(invalid("upload registry mismatch"));
            }
            inputs.push((f.raw_path, f.sha256, Some(f.size_bytes)));
        }
        for a in manifest.normalized_artifacts {
            if !seen.contains(&a.source_file_id) {
                return Err(invalid("unknown source upload"));
            }
            inputs.push((a.path, a.sha256, None));
        }
        let private = tempfile::Builder::new()
            .prefix(".publish-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir_in(snapshots)?;
        mkdir(&private.path().join("raw"))?;
        mkdir(&private.path().join("normalized"))?;
        let mut hashes = BTreeMap::new();
        for (virtual_path, digest, size) in inputs {
            let path = relative(
                virtual_path
                    .strip_prefix("/workspace")
                    .map_err(|_| invalid("outside workspace"))?,
            )?;
            if !remaining.remove(path) {
                return Err(invalid("duplicate or missing artifact"));
            }
            let mut input = open_file(&source, path)?;
            if let Some(expected) = size
                && input.metadata()?.len() != expected
            {
                return Err(invalid("raw artifact size differs from upload"));
            }
            let mut output = destination(private.path(), path)?;
            let mut hash = Sha256::new();
            let mut buf = [0; 65536];
            let mut count = 0;
            loop {
                let n = input.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                output.write_all(&buf[..n])?;
                hash.update(&buf[..n]);
                count += n as u64;
            }
            let actual = hex::encode(hash.finalize());
            if actual != digest || size.is_some_and(|s| s != count) {
                return Err(invalid("artifact digest or size mismatch"));
            }
            hashes.insert(path.to_owned(), actual);
        }
        if !remaining.is_empty() {
            return Err(invalid("unregistered staging file"));
        }
        for (path, content) in presets {
            relative(path)?;
            if path.starts_with("raw") || path.starts_with("normalized") || path == manifest_path {
                return Err(invalid("preset collides with manifest"));
            }
            destination(private.path(), path)?.write_all(content.as_bytes())?;
            hashes.insert(
                path.clone(),
                hex::encode(Sha256::digest(content.as_bytes())),
            );
        }
        destination(private.path(), manifest_path)?.write_all(&bytes)?;
        hashes.insert(manifest_path.into(), hex::encode(Sha256::digest(&bytes)));
        let snapshot_sha256 = hex::encode(Sha256::digest(serde_json::to_vec(&hashes)?));
        let dir = snapshots.join(job_id.to_string());
        // Fail atomically even if another publisher created an empty target.
        let result = freeze(private.path()).and_then(|()| {
            Ok(at::renameat_with(
                at::CWD,
                private.path(),
                at::CWD,
                &dir,
                RenameFlags::NOREPLACE,
            )?)
        });
        if let Err(e) = result {
            thaw(private.path());
            return Err(e);
        }
        Ok(PublishedSnapshot {
            manifest_path: dir.join(manifest_path),
            dir,
            snapshot_sha256,
        })
    }
}
fn destination(root: &Path, rel: &Path) -> io::Result<File> {
    let path = root.join(rel);
    fs::create_dir_all(path.parent().ok_or(invalid("missing parent"))?)?;
    File::create_new(path)
}
fn freeze(dir: &Path) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            freeze(&entry.path())?;
        } else {
            fs::set_permissions(entry.path(), Permissions::from_mode(0o400))?;
        }
    }
    fs::set_permissions(dir, Permissions::from_mode(0o500))
}
fn thaw(path: &Path) {
    use std::os::fd::AsRawFd;
    let Ok(fd) = at::open(
        path,
        OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    ) else {
        return;
    };
    // Pin the actual directory even if the sandbox replaced its name. O_PATH
    // also works for mode 000 and never opens a symlink target.
    let pinned = PathBuf::from(format!("/proc/self/fd/{}", fd.as_raw_fd()));
    let _ = fs::set_permissions(&pinned, Permissions::from_mode(0o700));
    if let Ok(entries) = fs::read_dir(&pinned) {
        for entry in entries.flatten() {
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                thaw(&entry.path());
            }
        }
    }
}

struct TurnState {
    reads: BTreeSet<Uuid>,
    tainted: bool,
    watches: BTreeMap<i32, Uuid>,
}

struct SharedInotify {
    fd: rustix::fd::OwnedFd,
    next_turn_id: u64,
    turns: HashMap<u64, TurnState>,
    wd_turns: HashMap<i32, Vec<(u64, Uuid)>>,
}

static SHARED_INOTIFY: Mutex<Option<SharedInotify>> = Mutex::new(None);

impl SharedInotify {
    fn new() -> io::Result<Self> {
        use rustix::fs::inotify::{self, CreateFlags};
        let fd =
            inotify::init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK).map_err(io::Error::from)?;
        Ok(Self {
            fd,
            next_turn_id: 1,
            turns: HashMap::new(),
            wd_turns: HashMap::new(),
        })
    }

    fn drain_events(&mut self) {
        use rustix::fs::inotify::{ReadFlags, Reader};
        use std::os::fd::AsFd;
        let mut buffer = [std::mem::MaybeUninit::uninit(); 8192];
        let mut reader = Reader::new(self.fd.as_fd(), &mut buffer);
        loop {
            match reader.next() {
                Ok(event) => {
                    let flags = event.events();
                    if flags.contains(ReadFlags::QUEUE_OVERFLOW) {
                        for turn in self.turns.values_mut() {
                            turn.tainted = true;
                        }
                        continue;
                    }
                    let wd = event.wd();
                    let Some(listeners) = self.wd_turns.get(&wd) else {
                        continue;
                    };
                    let is_pure_access = flags == ReadFlags::ACCESS;
                    for &(turn_id, file_id) in listeners {
                        if let Some(turn) = self.turns.get_mut(&turn_id) {
                            if is_pure_access {
                                turn.reads.insert(file_id);
                            } else {
                                turn.tainted = true;
                            }
                        }
                    }
                    if flags.contains(ReadFlags::IGNORED) {
                        self.wd_turns.remove(&wd);
                        for turn in self.turns.values_mut() {
                            turn.watches.remove(&wd);
                        }
                    }
                }
                Err(rustix::io::Errno::WOULDBLOCK) => break,
                Err(err) => {
                    tracing::warn!(error = %err, "shared inotify drain failed; tainting active turns");
                    for turn in self.turns.values_mut() {
                        turn.tainted = true;
                    }
                    break;
                }
            }
        }
    }

    fn remove_turn(&mut self, turn_id: u64) -> Option<TurnState> {
        let turn = self.turns.remove(&turn_id)?;
        for wd in turn.watches.keys().copied() {
            if let Some(listeners) = self.wd_turns.get_mut(&wd) {
                listeners.retain(|(tid, _)| *tid != turn_id);
                if listeners.is_empty() {
                    self.wd_turns.remove(&wd);
                    let _ = rustix::fs::inotify::remove_watch(&self.fd, wd);
                }
            }
        }
        Some(turn)
    }
}

/// Observe only immutable attachment files during a single CLI turn using a
/// process-wide shared inotify fd so concurrent turns never exhaust
/// `fs.inotify.max_user_instances`. A missing watcher or lost event stream
/// means "unknown", never "no files read".
pub struct AttachmentReads {
    turn_id: u64,
    finished: bool,
}

impl AttachmentReads {
    pub fn start(snapshot: &Path) -> Option<Self> {
        use rustix::fs::inotify::{self, WatchFlags};
        let manifest: Manifest = match read_artifact(snapshot, Path::new("manifest.json"), 4 << 20)
            .and_then(|bytes| serde_json::from_slice(&bytes).map_err(io::Error::from))
        {
            Ok(manifest) => manifest,
            Err(err) => {
                tracing::warn!(snapshot = %snapshot.display(), error = %err, "attachment read tracking disabled: failed to load manifest.json");
                return None;
            }
        };
        let mut watch_targets =
            Vec::with_capacity(manifest.files.len() + manifest.normalized_artifacts.len());
        let paths = manifest
            .files
            .into_iter()
            .map(|f| (f.file_id, f.raw_path))
            .chain(
                manifest
                    .normalized_artifacts
                    .into_iter()
                    .map(|a| (a.source_file_id, a.path)),
            );
        for (id, path) in paths {
            let Ok(stripped) = path.strip_prefix("/workspace") else {
                tracing::warn!(snapshot = %snapshot.display(), path = %path.display(), "attachment read tracking disabled: path outside /workspace");
                return None;
            };
            let Ok(rel) = relative(stripped) else {
                tracing::warn!(snapshot = %snapshot.display(), path = %path.display(), "attachment read tracking disabled: invalid relative path");
                return None;
            };
            watch_targets.push((id, snapshot.join(rel)));
        }

        let mut guard = SHARED_INOTIFY.lock().unwrap_or_else(|e| e.into_inner());
        let shared = match guard.as_mut() {
            Some(existing) => existing,
            None => match SharedInotify::new() {
                Ok(created) => guard.insert(created),
                Err(err) => {
                    tracing::warn!(error = %err, "attachment read tracking disabled: shared inotify init failed");
                    return None;
                }
            },
        };

        // Drain events queued before this turn starts so prior reads never bleed in.
        shared.drain_events();

        let turn_id = shared.next_turn_id;
        shared.next_turn_id = shared.next_turn_id.wrapping_add(1).max(1);
        shared.turns.insert(
            turn_id,
            TurnState {
                reads: BTreeSet::new(),
                tainted: false,
                watches: BTreeMap::new(),
            },
        );

        for (id, target) in watch_targets {
            let wd = match inotify::add_watch(
                &shared.fd,
                &target,
                WatchFlags::ACCESS
                    | WatchFlags::DONT_FOLLOW
                    | WatchFlags::DELETE_SELF
                    | WatchFlags::MOVE_SELF,
            ) {
                Ok(wd) => wd,
                Err(err) => {
                    tracing::warn!(target = %target.display(), error = %err, "attachment read tracking disabled: add_watch failed");
                    shared.remove_turn(turn_id);
                    return None;
                }
            };
            let existing = shared
                .turns
                .get(&turn_id)
                .and_then(|t| t.watches.get(&wd).copied());
            match existing {
                Some(prev_id) if prev_id == id => continue,
                Some(_) => {
                    tracing::warn!(target = %target.display(), "attachment read tracking disabled: ambiguous inode alias");
                    shared.remove_turn(turn_id);
                    return None;
                }
                None => {
                    if let Some(turn) = shared.turns.get_mut(&turn_id) {
                        turn.watches.insert(wd, id);
                    }
                    shared.wd_turns.entry(wd).or_default().push((turn_id, id));
                }
            }
        }

        Some(Self {
            turn_id,
            finished: false,
        })
    }

    pub fn finish(mut self) -> Option<Vec<Uuid>> {
        self.finished = true;
        let mut guard = SHARED_INOTIFY.lock().unwrap_or_else(|e| e.into_inner());
        let shared = guard.as_mut()?;
        shared.drain_events();
        let turn = shared.remove_turn(self.turn_id)?;
        if turn.tainted {
            None
        } else {
            Some(turn.reads.into_iter().collect())
        }
    }
}

impl Drop for AttachmentReads {
    fn drop(&mut self) {
        if !self.finished {
            let mut guard = SHARED_INOTIFY.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(shared) = guard.as_mut() {
                shared.drain_events();
                shared.remove_turn(self.turn_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn inventory_rejects_reserved_skills_and_validator_config_case_insensitive_at_any_depth()
    -> io::Result<()> {
        for rel in [
            ".skills/x/SKILL.md",
            "raw/.SKILLS/c",
            "normalized/sub/.Skills/d",
            "validator_config.json",
            "raw/sub/Validator_Config.json",
        ] {
            let tmp = tempdir()?;
            let path = tmp.path().join(rel);
            let parent = path
                .parent()
                .ok_or_else(|| invalid("missing parent directory"))?;
            fs::create_dir_all(parent)?;
            fs::write(&path, b"evil")?;
            let root = File::from(at::open(
                tmp.path(),
                OPEN | OFlags::DIRECTORY,
                Mode::empty(),
            )?);
            let mut files = HashSet::new();
            let err = inventory(&root, Path::new(""), &mut files)
                .err()
                .ok_or_else(|| invalid("must reject reserved name"))?;
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "rel={rel}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod attachment_tests {
    use super::*;

    #[test]
    fn only_observes_attachment_bytes_in_this_turn() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        assert!(AttachmentReads::start(root).is_none());
        let id = Uuid::new_v4();
        let reference = Uuid::new_v4();
        let manifest = serde_json::json!({
            "job_id": Uuid::new_v4(),
            "files": [
                {"file_id":id,"raw_path":"/workspace/original","size_bytes":1,"sha256":"x"},
                {"file_id":reference,"raw_path":"/workspace/reference","size_bytes":1,"sha256":"y"}
            ],
            "normalized_artifacts":[{"source_file_id":id,"path":"/workspace/text","sha256":"z"}]
        });
        fs::write(root.join("manifest.json"), manifest.to_string())?;
        for file in ["original", "reference", "text"] {
            fs::write(root.join(file), "x")?;
            fs::read(root.join(file))?;
        }
        let observe = || AttachmentReads::start(root).ok_or_else(|| invalid("watch failed"));
        let watch = observe()?;
        File::open(root.join("original"))?;
        fs::read(root.join("manifest.json"))?;
        assert_eq!(watch.finish(), Some(vec![]));
        let watch = observe()?;
        fs::read(root.join("reference"))?;
        assert_eq!(watch.finish(), Some(vec![reference]));
        let watch = observe()?;
        fs::read(root.join("text"))?;
        fs::read(root.join("original"))?;
        assert_eq!(watch.finish(), Some(vec![id]));
        let watch = observe()?;
        fs::remove_file(root.join("original"))?;
        assert_eq!(watch.finish(), None);
        Ok(())
    }

    #[test]
    fn shared_inotify_scales_past_user_instance_limit_and_isolates_concurrent_turns()
    -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        let mut watches = Vec::new();
        let mut ids = Vec::new();
        for idx in 0..160 {
            let snap = root.join(format!("job-{idx}"));
            fs::create_dir_all(snap.join("raw"))?;
            fs::create_dir_all(snap.join("normalized"))?;
            let id = Uuid::new_v4();
            let raw_file = snap.join("raw/doc.txt");
            let norm_file = snap.join("normalized/doc.json");
            fs::write(&raw_file, b"raw")?;
            fs::write(&norm_file, b"{}")?;
            let manifest = serde_json::json!({
                "job_id": Uuid::new_v4(),
                "files": [{"file_id": id, "raw_path": "/workspace/raw/doc.txt", "size_bytes": 3, "sha256": "x"}],
                "normalized_artifacts": [{"source_file_id": id, "path": "/workspace/normalized/doc.json", "sha256": "y"}]
            });
            fs::write(snap.join("manifest.json"), manifest.to_string())?;
            let watch = AttachmentReads::start(&snap).ok_or_else(|| {
                invalid("shared inotify watch should succeed beyond max_user_instances=128")
            })?;
            if idx % 2 == 0 {
                fs::read(&norm_file)?;
            }
            watches.push(watch);
            ids.push(id);
        }
        for (idx, watch) in watches.into_iter().enumerate() {
            let observed = watch
                .finish()
                .ok_or_else(|| invalid("watch finish returned None"))?;
            if idx % 2 == 0 {
                assert_eq!(observed, vec![ids[idx]]);
            } else {
                assert_eq!(observed, Vec::<Uuid>::new());
            }
        }
        Ok(())
    }
}
