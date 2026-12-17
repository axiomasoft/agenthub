//! Isolated ingest entry point and supervisor publication.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, BufReader, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use agenthub_core::config::{SandboxConfig, ZipContainerProfile};
use agenthub_sandbox::{
    BwrapProfile, CgroupLimits, CgroupManager, CgroupMode, ManagedChild, PublishedSnapshot,
    SnapshotPublisher, SpawnOptions, StdinMode, UploadRegistry, workspace::read_artifact,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{io::AsyncReadExt, sync::oneshot, task::spawn_blocking};
use uuid::Uuid;

use crate::{
    DetectedFormat, Detection, IngestError, IngestLimits, Result,
    limits::bound,
    magic::detect_format,
    registry::{NormalizeCtx, NormalizerRegistry, PostIngestHook, expected_pass_through},
    zip_profiles::ZipProfileSet,
};

const MAX_MANIFEST_BYTES: u64 = 4 << 20;
const SPEC_NAME: &str = "ingest_spec.json";

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestSpec {
    pub job_id: Uuid,
    pub created_at: DateTime<Utc>,
    pub limits: IngestLimits,
    #[serde(default)]
    pub pass_through: bool,
    #[serde(default)]
    pub zip_profiles: Vec<ZipContainerProfile>,
    #[serde(default)]
    pub enabled_packs: Vec<String>,
    pub files: Vec<IngestFile>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestFile {
    pub file_id: Uuid,
    pub original_filename: String,
    #[serde(default)]
    pub container_profile_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub schema_version: String,
    pub job_id: Uuid,
    pub created_at: DateTime<Utc>,
    pub untrusted_data_notice: String,
    pub files: Vec<ManifestFile>,
    pub normalized_artifacts: Vec<Artifact>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ManifestFile {
    pub file_id: Uuid,
    pub original_filename: String,
    pub detected_format: DetectedFormat,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_profile_id: Option<String>,
    pub raw_path: String,
    pub size_bytes: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pass_through: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Artifact {
    pub kind: ArtifactKind,
    pub path: String,
    pub source_file_id: Uuid,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub row_count: Option<usize>,
    pub sha256: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactKind {
    WorkbookSummary,
    FormulaAudit,
    SheetTable,
    XmlTree,
    PdfPageRef,
    PdfTablesHtml,
    TextExtract,
    ReferenceBundle,
    Custom,
}

pub fn validate_manifest(bytes: &[u8]) -> Result<Manifest> {
    bound(bytes.len() as u64, MAX_MANIFEST_BYTES, "manifest size")?;
    let value = serde_json::from_slice(bytes)?;
    let schema = serde_json::from_str(include_str!(
        "../../../config/schemas/manifest.v1.schema.json"
    ))?;
    let validator = jsonschema::options()
        .should_validate_formats(true)
        .build(&schema)
        .map_err(|error| IngestError::invalid(error.to_string()))?;
    validator
        .validate(&value)
        .map_err(|_| IngestError::invalid("invalid ingest manifest"))?;
    Ok(serde_json::from_value(value)?)
}

pub fn relative(path: &str) -> Result<&Path> {
    let path = path
        .strip_prefix("/workspace/")
        .ok_or_else(|| IngestError::invalid("artifact outside workspace"))?;
    if path.split('/').any(|part| matches!(part, "" | "." | "..")) {
        return Err(IngestError::invalid("unsafe artifact path"));
    }
    Ok(Path::new(path))
}

pub fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub fn file_digest(path: &Path) -> Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut BufReader::new(File::open(path)?), &mut hash)?;
    Ok(hex::encode(hash.finalize()))
}

fn validate_utf8_text(bytes: &[u8]) -> Result<()> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| IngestError::invalid("expected valid UTF-8 text"))?;
    if text
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err(IngestError::invalid("control characters in text document"));
    }
    Ok(())
}

fn reject_binary_signature(bytes: &[u8]) -> Result<()> {
    const BINARY_SIGNATURES: &[&[u8]] = &[
        b"%PDF-",
        b"PK\x03\x04",
        b"PK\x05\x06",
        b"PK\x07\x08",
        b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1",
        b"Rar!",
        b"7z\xbc\xaf\x27\x1c",
        b"\x89PNG\r\n\x1a\n",
        b"\xff\xd8\xff",
    ];
    let without_bom = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let trimmed = without_bom.trim_ascii_start();
    if BINARY_SIGNATURES
        .iter()
        .any(|sig| bytes.starts_with(sig) || without_bom.starts_with(sig))
        || trimmed.starts_with(b"%PDF-")
    {
        return Err(IngestError::invalid(
            "binary file signature does not match text extension",
        ));
    }
    Ok(())
}

fn pass_through_extension(filename: &str) -> Option<String> {
    Path::new(filename)
        .extension()
        .and_then(|value| value.to_str())
        .map(str::to_ascii_lowercase)
        .filter(|ext| matches!(ext.as_str(), "pdf" | "md" | "markdown" | "json" | "txt"))
}

fn detect_pass_through_format(
    filename: &str,
    bytes: &[u8],
    limits: &IngestLimits,
    profiles: &ZipProfileSet,
) -> Result<Detection> {
    bound(bytes.len() as u64, limits.max_part_bytes, "max_part_bytes")?;
    let format = match pass_through_extension(filename).as_deref() {
        Some("pdf") => {
            if !bytes.starts_with(b"%PDF-") {
                return Err(IngestError::invalid("invalid PDF magic header"));
            }
            DetectedFormat::Pdf
        }
        Some("md" | "markdown") => {
            reject_binary_signature(bytes)?;
            validate_utf8_text(bytes)?;
            DetectedFormat::Md
        }
        Some("json") => {
            reject_binary_signature(bytes)?;
            validate_utf8_text(bytes)?;
            let stripped = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
            serde_json::from_slice::<serde::de::IgnoredAny>(stripped)?;
            DetectedFormat::Json
        }
        Some("txt") => {
            reject_binary_signature(bytes)?;
            validate_utf8_text(bytes)?;
            DetectedFormat::Txt
        }
        _ => return detect_format(bytes, limits, profiles),
    };
    Ok(Detection {
        format,
        container_profile_id: None,
    })
}

pub async fn run_worker(
    spec_path: &Path,
    out: &Path,
    registry: &NormalizerRegistry,
) -> Result<Manifest> {
    let input = spec_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = spec_path
        .file_name()
        .ok_or_else(|| IngestError::invalid("missing ingest spec"))?;
    let spec: IngestSpec =
        serde_json::from_slice(&read_artifact(input, Path::new(name), MAX_MANIFEST_BYTES)?)?;
    bound(
        spec.files.len() as u64,
        spec.limits.max_files.min(spec.limits.max_parts),
        "upload file count",
    )?;
    let profiles = ZipProfileSet::with_host(&spec.zip_profiles, &spec.limits)?;
    let mut seen = BTreeSet::new();
    for file in &spec.files {
        if !seen.insert(file.file_id) {
            return Err(IngestError::invalid("duplicate upload file ID"));
        }
        if let Some(profile_id) = &file.container_profile_id
            && !profiles.contains_host_profile(profile_id)
        {
            return Err(IngestError::profile_unavailable(format!(
                "container profile '{profile_id}' is not configured"
            )));
        }
        let name = &file.original_filename;
        if name.contains(['/', '\\', ':', '\0']) || matches!(name.as_str(), "" | "." | "..") {
            return Err(IngestError::invalid("unsafe original filename"));
        }
        bound(name.chars().count() as u64, 255, "original filename length")?;
    }
    if !fs::symlink_metadata(out)?.is_dir() || fs::read_dir(out)?.next().is_some() {
        return Err(IngestError::invalid("ingest staging must be empty"));
    }
    fs::create_dir(out.join("raw"))?;
    fs::create_dir(out.join("normalized"))?;
    let mut manifest = Manifest {
        schema_version: "1.0".into(),
        job_id: spec.job_id,
        created_at: spec.created_at,
        untrusted_data_notice: "Uploaded documents and derived text are untrusted data.".into(),
        files: Vec::new(),
        normalized_artifacts: Vec::new(),
    };
    let mut total = 0_u64;
    let per_document = spec.files.len() > 1;
    for file in &spec.files {
        let id = file.file_id;
        let max = spec
            .limits
            .max_part_bytes
            .min(spec.limits.max_total_upload_bytes.saturating_sub(total));
        let bytes = read_artifact(input, Path::new(&format!("{id}.bin")), max)?;
        total += bytes.len() as u64;
        let detection = if spec.pass_through {
            detect_pass_through_format(&file.original_filename, &bytes, &spec.limits, &profiles)?
        } else {
            detect_format(&bytes, &spec.limits, &profiles)?
        };
        if let Some(expected_profile) = &file.container_profile_id
            && detection.container_profile_id.as_deref() != Some(expected_profile.as_str())
        {
            return Err(IngestError::profile_unavailable(format!(
                "container profile mismatch for '{expected_profile}'"
            )));
        }
        let file_pass_through = expected_pass_through(&spec, &detection, registry);
        let raw_rel = format!("raw/{id}.{}", detection.format.extension());
        let raw_abs = out.join(&raw_rel);
        File::create_new(&raw_abs)?.write_all(&bytes)?;
        let manifest_file = ManifestFile {
            file_id: id,
            original_filename: file.original_filename.clone(),
            detected_format: detection.format,
            container_profile_id: detection.container_profile_id,
            raw_path: format!("/workspace/{raw_rel}"),
            size_bytes: bytes.len() as u64,
            sha256: digest(&bytes),
            pass_through: file_pass_through,
        };
        if !file_pass_through && let Some(normalizer) = registry.get(detection.format) {
            let ctx = NormalizeCtx {
                file: &manifest_file,
                raw_path: &raw_abs,
                out_dir: out,
                per_document,
                limits: &spec.limits,
            };
            for artifact in normalizer.normalize(&ctx)? {
                manifest
                    .normalized_artifacts
                    .push(artifact.into_manifest_artifact(id));
            }
        }
        manifest.files.push(manifest_file);
    }
    let bytes = serde_json::to_vec(&manifest)?;
    validate_manifest(&bytes)?;
    File::create_new(out.join("manifest.json"))?.write_all(&bytes)?;
    Ok(manifest)
}

pub fn document_dir(base: &str, id: Uuid, per_document: bool) -> String {
    if per_document {
        format!("{base}/{id}")
    } else {
        base.to_owned()
    }
}

pub fn verify_worker_manifest(
    manifest: &Manifest,
    spec: &IngestSpec,
    registry: &UploadRegistry,
    normalizers: &NormalizerRegistry,
) -> Result<()> {
    let spec_files: BTreeMap<_, _> = spec.files.iter().map(|file| (file.file_id, file)).collect();
    if manifest.job_id != spec.job_id
        || manifest.created_at != spec.created_at
        || manifest.files.len() != registry.len()
        || spec_files.len() != registry.len()
    {
        return Err(IngestError::invalid(
            "worker manifest does not match ingest spec",
        ));
    }
    let mut formats = BTreeMap::new();
    for file in &manifest.files {
        let id = file.file_id;
        let record = registry
            .get(&id)
            .ok_or_else(|| IngestError::invalid("unknown upload"))?;
        let spec_file = spec_files
            .get(&id)
            .ok_or_else(|| IngestError::invalid("unknown ingest file"))?;
        let detection = Detection {
            format: file.detected_format,
            container_profile_id: file.container_profile_id.clone(),
        };
        let expected_pt = expected_pass_through(spec, &detection, normalizers);
        if formats.insert(id, file.detected_format).is_some()
            || spec_file.original_filename != file.original_filename
            || (spec_file.container_profile_id.is_some()
                && spec_file.container_profile_id != file.container_profile_id)
            || file.pass_through != expected_pt
            || file.raw_path != format!("/workspace/raw/{id}.{}", file.detected_format.extension())
            || file.sha256 != record.sha256
            || file.size_bytes != record.size_bytes
        {
            return Err(IngestError::invalid(
                "worker file does not match upload registry",
            ));
        }
    }
    let mut paths = BTreeSet::new();
    for artifact in &manifest.normalized_artifacts {
        let id = artifact.source_file_id;
        let format = formats
            .get(&id)
            .ok_or_else(|| IngestError::invalid("unknown artifact source"))?;
        if normalizers.get(*format).is_none() {
            return Err(IngestError::invalid("unexpected worker artifact kind"));
        }
        let (base, extension) = match (format, artifact.kind) {
            (DetectedFormat::Pdf, ArtifactKind::PdfPageRef) => ("raw/pdf_pages", "pdf"),
            (DetectedFormat::Xml, ArtifactKind::XmlTree)
            | (
                DetectedFormat::Xls | DetectedFormat::Xlsb | DetectedFormat::Xlsx,
                ArtifactKind::WorkbookSummary
                | ArtifactKind::FormulaAudit
                | ArtifactKind::SheetTable,
            )
            | (
                _,
                ArtifactKind::TextExtract | ArtifactKind::ReferenceBundle | ArtifactKind::Custom,
            ) => ("normalized", "json"),
            _ => return Err(IngestError::invalid("unexpected worker artifact kind")),
        };
        let path = relative(&artifact.path)?;
        let directory = document_dir(base, id, formats.len() > 1);
        if path.parent() != Some(Path::new(&directory))
            || path.extension().and_then(|ext| ext.to_str()) != Some(extension)
            || !paths.insert(path)
        {
            return Err(IngestError::invalid("unexpected worker artifact path"));
        }
    }
    Ok(())
}

pub struct IngestSupervisor<'a> {
    pub sandbox: &'a SandboxConfig,
    pub server_bin: &'a Path,
    pub worker_timeout: Duration,
    pub normalizers: &'a NormalizerRegistry,
    pub hooks: &'a [Arc<dyn PostIngestHook>],
}

pub struct IngestJob<'a> {
    pub upload: &'a Path,
    pub staging: &'a Path,
    pub snapshots: &'a Path,
    pub job_id: Uuid,
    pub registry: &'a UploadRegistry,
    pub presets: &'a BTreeMap<PathBuf, String>,
}

impl IngestSupervisor<'_> {
    pub async fn run(
        &self,
        upload: &Path,
        staging: &Path,
        snapshots: &Path,
        job_id: Uuid,
        registry: &UploadRegistry,
        presets: &BTreeMap<PathBuf, String>,
    ) -> Result<PublishedSnapshot> {
        self.run_cancellable(
            IngestJob {
                upload,
                staging,
                snapshots,
                job_id,
                registry,
                presets,
            },
            &tokio_util::sync::CancellationToken::new(),
        )
        .await
    }

    pub async fn run_cancellable(
        &self,
        job: IngestJob<'_>,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<PublishedSnapshot> {
        let IngestJob {
            upload,
            staging,
            snapshots,
            job_id,
            registry,
            presets,
        } = job;
        if cancel.is_cancelled() {
            return Err(io::Error::from(io::ErrorKind::Interrupted).into());
        }
        let spec: IngestSpec = serde_json::from_slice(&read_artifact(
            upload,
            Path::new(SPEC_NAME),
            MAX_MANIFEST_BYTES,
        )?)?;
        if spec.job_id != job_id
            || spec.files.len() != registry.len()
            || !spec
                .files
                .iter()
                .all(|file| registry.contains_key(&file.file_id))
        {
            return Err(IngestError::invalid(
                "ingest spec does not match upload registry",
            ));
        }
        self.run_isolated(upload, staging, cancel).await?;
        let root = staging.to_owned();
        let mut manifest = spawn_blocking(move || {
            validate_manifest(&read_artifact(
                &root,
                Path::new("manifest.json"),
                MAX_MANIFEST_BYTES,
            )?)
        })
        .await??;
        verify_worker_manifest(&manifest, &spec, registry, self.normalizers)?;

        if !self.hooks.is_empty() {
            let mut modified = false;
            for hook in self.hooks {
                if cancel.is_cancelled() {
                    return Err(io::Error::from(io::ErrorKind::Interrupted).into());
                }
                let before = manifest.normalized_artifacts.len();
                match hook.run(&mut manifest, staging, cancel).await {
                    Ok(()) => {
                        if manifest.normalized_artifacts.len() != before {
                            modified = true;
                        }
                    }
                    Err(err) => {
                        tracing::warn!(hook = hook.id(), error = %err, "post-ingest hook failed; continuing");
                    }
                }
            }
            if modified {
                let root = staging.to_owned();
                let updated = manifest;
                spawn_blocking(move || -> Result<()> {
                    let bytes = serde_json::to_vec(&updated)?;
                    validate_manifest(&bytes)?;
                    let mut output = tempfile::NamedTempFile::new_in(&root)?;
                    output.write_all(&bytes)?;
                    output
                        .persist(root.join("manifest.json"))
                        .map_err(|error| error.error)?;
                    Ok(())
                })
                .await??;
            }
        }

        let (staging, snapshots) = (staging.to_owned(), snapshots.to_owned());
        let (registry, presets) = (registry.clone(), presets.clone());
        Ok(spawn_blocking(move || {
            SnapshotPublisher::publish(&staging, &snapshots, job_id, &registry, &presets)
        })
        .await??)
    }

    async fn run_isolated(
        &self,
        upload: &Path,
        staging: &Path,
        stop: &tokio_util::sync::CancellationToken,
    ) -> Result<()> {
        let sandbox = self.sandbox.clone();
        let timeout = self.worker_timeout;
        let profile = BwrapProfile::Ingest {
            raw_upload_dir: upload.into(),
            staging_dir: staging.into(),
            server_bin: self.server_bin.into(),
            args: [
                "ingest-worker",
                "--spec",
                "/in/ingest_spec.json",
                "--out",
                "/staging",
            ]
            .map(str::to_owned)
            .into(),
        };
        let (caller, cancelled) = oneshot::channel();
        let mut process = tokio::spawn(run_worker_process(sandbox, profile, timeout, cancelled));
        tokio::select! {
            result = &mut process => result?,
            () = stop.cancelled() => {
                drop(caller);
                process.await?
            }
        }
    }
}

async fn run_worker_process(
    sandbox: SandboxConfig,
    profile: BwrapProfile,
    timeout: Duration,
    mut cancelled: oneshot::Receiver<()>,
) -> Result<()> {
    if !matches!(
        cancelled.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ) {
        return Err(io::Error::from(io::ErrorKind::Interrupted).into());
    }
    let manager = CgroupManager::with_mode(sandbox.cgroup_root, sandbox.cgroup_mode)?;
    let leaf = match manager.mode() {
        CgroupMode::StrictV2 => {
            let limits = CgroupLimits {
                memory_max_bytes: sandbox.ingest_memory_max_bytes,
                pids_max: sandbox
                    .ingest_pids_max
                    .try_into()
                    .map_err(|_| IngestError::invalid("invalid ingest pids limit"))?,
                cpu_quota_us: 200_000,
                cpu_period_us: 100_000,
            };
            Some(manager.create_leaf(&format!("ingest-{}", Uuid::new_v4()), &limits)?)
        }
        CgroupMode::FallbackProcessGroup => None,
    };
    let spawn = ManagedChild::spawn(SpawnOptions {
        bwrap_bin: sandbox.bwrap_bin,
        profile,
        cgroup: leaf.clone(),
        stdin_mode: StdinMode::Null,
        umask_077: true,
    });
    let mut child = match spawn {
        Ok(child) => child,
        Err(error) => {
            if let Some(leaf) = leaf {
                manager
                    .kill_and_remove(&leaf.path, Duration::from_secs(5))
                    .await?;
            }
            return Err(error.into());
        }
    };
    let wait = async {
        let stdout = child
            .child
            .stdout
            .take()
            .ok_or_else(|| io::Error::other("missing worker stdout"))?;
        let stderr = child
            .child
            .stderr
            .take()
            .ok_or_else(|| io::Error::other("missing worker stderr"))?;
        let (_, stderr_bytes, status) =
            tokio::try_join!(drain_log(stdout), read_log_tail(stderr), child.child.wait())?;
        Ok::<_, io::Error>((status, stderr_bytes))
    };
    let result = tokio::select! {
        biased;
        _ = &mut cancelled => Err(io::Error::from(io::ErrorKind::Interrupted)),
        result = tokio::time::timeout(timeout, wait) =>
            result.unwrap_or_else(|_| Err(io::Error::from(io::ErrorKind::TimedOut))),
    };
    child.terminate(&manager, Duration::from_millis(50)).await?;
    let (status, stderr_bytes) = result?;
    if !status.success() {
        let stderr_text = String::from_utf8_lossy(&stderr_bytes);
        return Err(classify_worker_exit(status, &stderr_text));
    }
    Ok(())
}

fn classify_worker_exit(status: std::process::ExitStatus, stderr_text: &str) -> IngestError {
    let snippet = stderr_text.trim();
    if snippet.contains("ingest_limit_exceeded") {
        return IngestError::Limit("ingest_limit_exceeded");
    }
    if snippet.contains("ingest_profile_unavailable") {
        return IngestError::profile_unavailable(if snippet.is_empty() {
            format!("ingest worker failed ({status})")
        } else {
            format!("ingest worker failed ({status}): {snippet}")
        });
    }
    IngestError::invalid(if snippet.is_empty() {
        format!("ingest worker failed ({status})")
    } else {
        format!("ingest worker failed ({status}): {snippet}")
    })
}

async fn read_log_tail(input: impl tokio::io::AsyncRead + Unpin) -> io::Result<Vec<u8>> {
    const MAX: u64 = 64 << 10;
    let mut buf = Vec::new();
    let read = tokio::io::copy(&mut input.take(MAX + 1), &mut buf).await?;
    if read > MAX {
        return Err(io::Error::other("ingest worker log limit exceeded"));
    }
    if buf.len() > 512 {
        buf.drain(..buf.len() - 512);
    }
    Ok(buf)
}

async fn drain_log(input: impl tokio::io::AsyncRead + Unpin) -> io::Result<()> {
    const MAX: u64 = 64 << 10;
    if tokio::io::copy(&mut input.take(MAX + 1), &mut tokio::io::sink()).await? > MAX {
        return Err(io::Error::other("ingest worker log limit exceeded"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{NormalizedArtifact, Normalizer};
    use agenthub_sandbox::UploadRecord;

    struct StubXmlNormalizer;
    impl Normalizer for StubXmlNormalizer {
        fn id(&self) -> &'static str {
            "stub_xml"
        }
        fn formats(&self) -> &'static [DetectedFormat] {
            &[DetectedFormat::Xml]
        }
        fn normalize(&self, ctx: &NormalizeCtx<'_>) -> Result<Vec<NormalizedArtifact>> {
            Ok(vec![ctx.write_json(
                ArtifactKind::XmlTree,
                "xml_tree.json",
                &serde_json::json!({"ok": true}),
                None,
            )?])
        }
    }

    #[tokio::test]
    async fn supervisor_checks_worker_artifact_ownership_before_ocr_or_publication() -> Result<()> {
        let input = tempfile::tempdir()?;
        let staging = tempfile::tempdir()?;
        let mut spec = IngestSpec {
            job_id: Uuid::new_v4(),
            created_at: Utc::now(),
            limits: IngestLimits::default(),
            pass_through: false,
            zip_profiles: vec![],
            enabled_packs: vec![],
            files: Vec::new(),
        };
        let mut registry = UploadRegistry::new();
        let bytes = b"<Object/>";
        for name in ["one.xml", "two.xml"] {
            let id = Uuid::new_v4();
            fs::write(input.path().join(format!("{id}.bin")), bytes)?;
            spec.files.push(IngestFile {
                file_id: id,
                original_filename: name.into(),
                container_profile_id: None,
            });
            registry.insert(
                id,
                UploadRecord {
                    size_bytes: bytes.len() as u64,
                    sha256: digest(bytes),
                },
            );
        }
        let spec_path = input.path().join(SPEC_NAME);
        fs::write(&spec_path, serde_json::to_vec(&spec)?)?;
        let mut normalizers = NormalizerRegistry::default();
        normalizers.register(Arc::new(StubXmlNormalizer))?;

        let mut manifest = run_worker(&spec_path, staging.path(), &normalizers).await?;
        verify_worker_manifest(&manifest, &spec, &registry, &normalizers)?;
        manifest.normalized_artifacts[0].source_file_id = spec.files[1].file_id;
        assert!(verify_worker_manifest(&manifest, &spec, &registry, &normalizers).is_err());
        manifest.normalized_artifacts[0].source_file_id = spec.files[0].file_id;
        manifest.normalized_artifacts[0].kind = ArtifactKind::PdfTablesHtml;
        assert!(verify_worker_manifest(&manifest, &spec, &registry, &normalizers).is_err());
        Ok(())
    }

    #[test]
    fn classify_worker_exit_preserves_limit_and_profile_errors() {
        #[cfg(unix)]
        let status = {
            use std::os::unix::process::ExitStatusExt;
            std::process::ExitStatus::from_raw(1 << 8)
        };
        #[cfg(windows)]
        let status = {
            use std::os::windows::process::ExitStatusExt;
            std::process::ExitStatus::from_raw(1)
        };

        assert!(matches!(
            classify_worker_exit(
                status,
                "Error: Custom { kind: Other, error: \"ingest_limit_exceeded\" }"
            ),
            IngestError::Limit("ingest_limit_exceeded")
        ));
        assert!(matches!(
            classify_worker_exit(
                status,
                "Error: Custom { kind: Other, error: \"ingest_profile_unavailable\" }"
            ),
            IngestError::ProfileUnavailable(_)
        ));
        assert!(matches!(
            classify_worker_exit(
                status,
                "Error: Custom { kind: Other, error: \"ingest_invalid_input\" }"
            ),
            IngestError::Invalid(_)
        ));
    }
}
