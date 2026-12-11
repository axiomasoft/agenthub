//! Isolated ingest entry point and supervisor publication.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use agenthub_core::config::{DoclingOcrConfig, SandboxConfig};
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
    DetectedFormat, EstimateSourceIndex, IngestError, IngestLimits, MethodologyConfig, Result,
    SmetaValidator,
    gge_xml::normalize_gge,
    limits::bound,
    magic::detect_format,
    pdf_sidecar::{PdfSidecar, split_pdf},
    xlsx_normalizer::normalize_verified_workbook,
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
    pub files: Vec<IngestFile>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestFile {
    pub file_id: Uuid,
    pub original_filename: String,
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
    SourceIndex,
    EstimateSection,
    GgeTree,
    PdfTablesHtml,
    PdfPageRef,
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

fn relative(path: &str) -> Result<&Path> {
    let path = path
        .strip_prefix("/workspace/")
        .ok_or_else(|| IngestError::invalid("artifact outside workspace"))?;
    if path.split('/').any(|part| matches!(part, "" | "." | "..")) {
        return Err(IngestError::invalid("unsafe artifact path"));
    }
    Ok(Path::new(path))
}

fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn file_digest(path: &Path) -> Result<String> {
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

fn file_uses_pass_through(spec: &IngestSpec, filename: &str) -> bool {
    spec.pass_through && pass_through_extension(filename).is_some()
}

fn detect_pass_through_format(
    filename: &str,
    bytes: &[u8],
    limits: &IngestLimits,
) -> Result<(DetectedFormat, bool)> {
    bound(bytes.len() as u64, limits.max_part_bytes, "max_part_bytes")?;
    match pass_through_extension(filename).as_deref() {
        Some("pdf") => {
            if !bytes.starts_with(b"%PDF-") {
                return Err(IngestError::invalid("invalid PDF magic header"));
            }
            Ok((DetectedFormat::Pdf, true))
        }
        Some("md" | "markdown") => {
            reject_binary_signature(bytes)?;
            validate_utf8_text(bytes)?;
            Ok((DetectedFormat::Md, true))
        }
        Some("json") => {
            reject_binary_signature(bytes)?;
            validate_utf8_text(bytes)?;
            let stripped = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
            serde_json::from_slice::<serde::de::IgnoredAny>(stripped)?;
            Ok((DetectedFormat::Json, true))
        }
        Some("txt") => {
            reject_binary_signature(bytes)?;
            validate_utf8_text(bytes)?;
            Ok((DetectedFormat::Txt, true))
        }
        _ => Ok((detect_format(bytes, limits)?, false)),
    }
}

pub async fn run_worker(spec_path: &Path, out: &Path) -> Result<Manifest> {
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
    let mut seen = BTreeSet::new();
    for file in &spec.files {
        if !seen.insert(file.file_id) {
            return Err(IngestError::invalid("duplicate upload file ID"));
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
    for file in spec.files {
        let id = file.file_id;
        let max = spec
            .limits
            .max_part_bytes
            .min(spec.limits.max_total_upload_bytes.saturating_sub(total));
        let bytes = read_artifact(input, Path::new(&format!("{id}.bin")), max)?;
        total += bytes.len() as u64;
        let (format, file_pass_through) = if spec.pass_through {
            detect_pass_through_format(&file.original_filename, &bytes, &spec.limits)?
        } else {
            (detect_format(&bytes, &spec.limits)?, false)
        };
        let raw_path = format!("raw/{id}.{}", format.extension());
        File::create_new(out.join(&raw_path))?.write_all(&bytes)?;
        manifest.files.push(ManifestFile {
            file_id: id,
            original_filename: file.original_filename,
            detected_format: format,
            raw_path: format!("/workspace/{raw_path}"),
            size_bytes: bytes.len() as u64,
            sha256: digest(&bytes),
            pass_through: file_pass_through,
        });
        let mut artifacts = Artifacts {
            root: out,
            id,
            paths: &mut manifest.normalized_artifacts,
            normalized: document_dir("normalized", id, per_document),
        };
        match format {
            DetectedFormat::Xlsx | DetectedFormat::Xlsb | DetectedFormat::Xls => {
                match normalize_verified_workbook(&bytes, format, &spec.limits) {
                    Ok(result) => {
                        artifacts.json(
                            ArtifactKind::WorkbookSummary,
                            "workbook_summary.json",
                            &result.workbook_summary,
                            None,
                        )?;
                        artifacts.json(
                            ArtifactKind::FormulaAudit,
                            "formula_audit.json",
                            &result.formula_audit,
                            None,
                        )?;
                        artifacts.json(
                            ArtifactKind::SourceIndex,
                            "source_index.json",
                            &result.source_index,
                            None,
                        )?;
                        for (i, section) in result.sections.iter().enumerate() {
                            artifacts.json(
                                ArtifactKind::EstimateSection,
                                &format!("section_{:02}.json", i + 1),
                                section,
                                Some(section.rows.len()),
                            )?;
                        }
                    }
                    Err(IngestError::Invalid(_)) => {}
                    Err(other) => return Err(other),
                }
            }
            DetectedFormat::XmlGge => match normalize_gge(&bytes, &spec.limits) {
                Ok(result) => {
                    artifacts.json(ArtifactKind::GgeTree, "gge_tree.json", &result.tree, None)?;
                    artifacts.json(
                        ArtifactKind::SourceIndex,
                        "source_index.json",
                        &result.source_index,
                        None,
                    )?;
                }
                Err(IngestError::Invalid(_)) => {}
                Err(other) => return Err(other),
            },
            DetectedFormat::Pdf if file_pass_through => {}
            DetectedFormat::Pdf => {
                let pages = split_pdf(
                    &out.join(&raw_path),
                    &out.join(document_dir("raw/pdf_pages", id, per_document)),
                    &spec.limits,
                )
                .await?;
                for path in pages {
                    artifacts.add(ArtifactKind::PdfPageRef, &path, None)?;
                }
            }
            DetectedFormat::Csv
            | DetectedFormat::Txt
            | DetectedFormat::Md
            | DetectedFormat::Json => {}
        }
    }
    let bytes = serde_json::to_vec(&manifest)?;
    validate_manifest(&bytes)?;
    File::create_new(out.join("manifest.json"))?.write_all(&bytes)?;
    Ok(manifest)
}

fn document_dir(base: &str, id: Uuid, per_document: bool) -> String {
    if per_document {
        format!("{base}/{id}")
    } else {
        base.to_owned()
    }
}

// Check document identity and artifact ownership before the supervisor uses
// worker output for OCR. SnapshotPublisher verifies the bytes during copying.
fn verify_worker_manifest(
    manifest: &Manifest,
    spec: &IngestSpec,
    registry: &UploadRegistry,
) -> Result<()> {
    let names: BTreeMap<_, _> = spec
        .files
        .iter()
        .map(|file| (file.file_id, &file.original_filename))
        .collect();
    if manifest.job_id != spec.job_id
        || manifest.created_at != spec.created_at
        || manifest.files.len() != registry.len()
        || names.len() != registry.len()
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
        let expected_pass_through = file_uses_pass_through(spec, &file.original_filename);
        if formats.insert(id, file.detected_format).is_some()
            || names.get(&id).copied() != Some(&file.original_filename)
            || file.pass_through != expected_pass_through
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
        let (base, extension) = match (format, artifact.kind) {
            (DetectedFormat::Pdf, ArtifactKind::PdfPageRef) => ("raw/pdf_pages", "pdf"),
            (DetectedFormat::XmlGge, ArtifactKind::GgeTree | ArtifactKind::SourceIndex)
            | (
                DetectedFormat::Xls | DetectedFormat::Xlsb | DetectedFormat::Xlsx,
                ArtifactKind::WorkbookSummary
                | ArtifactKind::EstimateSection
                | ArtifactKind::FormulaAudit
                | ArtifactKind::SourceIndex,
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

struct Artifacts<'a> {
    root: &'a Path,
    id: Uuid,
    paths: &'a mut Vec<Artifact>,
    normalized: String,
}

impl Artifacts<'_> {
    fn json(
        &mut self,
        kind: ArtifactKind,
        name: &str,
        data: &impl Serialize,
        row_count: Option<usize>,
    ) -> Result<()> {
        let directory = self.root.join(&self.normalized);
        fs::create_dir_all(&directory)?;
        let path = directory.join(name);
        let mut writer = BufWriter::new(File::create_new(&path)?);
        serde_json::to_writer(&mut writer, data)?;
        writer.flush()?;
        self.add(kind, &path, row_count)
    }

    fn add(&mut self, kind: ArtifactKind, path: &Path, row_count: Option<usize>) -> Result<()> {
        let relative = path
            .strip_prefix(self.root)
            .map_err(|_| IngestError::invalid("artifact outside staging"))?;
        self.paths.push(Artifact {
            kind,
            source_file_id: self.id,
            path: format!("/workspace/{}", relative.display()),
            sha256: file_digest(path)?,
            row_count,
        });
        Ok(())
    }
}

pub struct IngestSupervisor<'a> {
    pub sandbox: &'a SandboxConfig,
    pub server_bin: &'a Path,
    pub worker_timeout: Duration,
    pub ocr: &'a DoclingOcrConfig,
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
    /// The upload directory contains server-generated UUID .bin files and the
    /// server-generated ingest_spec.json. Staging is private to this job.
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
        let manifest = spawn_blocking(move || {
            validate_manifest(&read_artifact(
                &root,
                Path::new("manifest.json"),
                MAX_MANIFEST_BYTES,
            )?)
        })
        .await??;
        verify_worker_manifest(&manifest, &spec, registry)?;
        if self.ocr.enabled
            && manifest.files.iter().any(|file| {
                file.detected_format == DetectedFormat::Pdf
                    && !file_uses_pass_through(&spec, &file.original_filename)
            })
        {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(io::Error::from(io::ErrorKind::Interrupted).into()),
                result = self.add_ocr(staging, manifest, &spec, registry, &spec.limits) => result?,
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
        // Dropping the caller closes the channel. The task that owns the
        // process and its cgroup stays alive until cleanup completes.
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

    async fn add_ocr(
        &self,
        staging: &Path,
        mut manifest: Manifest,
        spec: &IngestSpec,
        registry: &UploadRegistry,
        limits: &IngestLimits,
    ) -> Result<()> {
        if !fs::symlink_metadata(staging.join("normalized"))?.is_dir() {
            return Err(IngestError::invalid("unsafe OCR output directory"));
        }
        let ocr = PdfSidecar::new(self.ocr, limits.clone())?;
        for file in manifest.files.iter().filter(|f| {
            f.detected_format == DetectedFormat::Pdf
                && !file_uses_pass_through(spec, &f.original_filename)
        }) {
            let id = file.file_id;
            let record = registry
                .get(&id)
                .ok_or_else(|| IngestError::invalid("unknown PDF upload"))?;
            let record = record.clone();
            let root = staging.to_owned();
            let path = relative(&file.raw_path)?.to_owned();
            let max_bytes = limits.max_part_bytes;
            let pdf = spawn_blocking(move || -> Result<Vec<u8>> {
                let pdf = read_artifact(&root, &path, max_bytes)?;
                if record.size_bytes != pdf.len() as u64 || record.sha256 != digest(&pdf) {
                    return Err(IngestError::invalid("PDF upload digest mismatch"));
                }
                Ok(pdf)
            })
            .await??;
            let pages = manifest
                .normalized_artifacts
                .iter()
                .filter(|artifact| {
                    artifact.kind == ArtifactKind::PdfPageRef && artifact.source_file_id == id
                })
                .count();
            let html = ocr.extract_tables(pdf, pages as u64).await?;
            let name = if manifest.files.len() == 1 {
                "pdf_tables.html".into()
            } else {
                format!("{id}-pdf_tables.html")
            };
            let root = staging.to_owned();
            let path = format!("normalized/{name}");
            let artifact = spawn_blocking(move || -> Result<Artifact> {
                let bytes = html.as_bytes();
                File::create_new(root.join(&path))?.write_all(bytes)?;
                Ok(Artifact {
                    kind: ArtifactKind::PdfTablesHtml,
                    source_file_id: id,
                    path: format!("/workspace/{path}"),
                    sha256: digest(bytes),
                    row_count: None,
                })
            })
            .await??;
            manifest.normalized_artifacts.push(artifact);
        }
        let root = staging.to_owned();
        spawn_blocking(move || -> Result<()> {
            let bytes = serde_json::to_vec(&manifest)?;
            validate_manifest(&bytes)?;
            let mut output = tempfile::NamedTempFile::new_in(&root)?;
            output.write_all(&bytes)?;
            output
                .persist(root.join("manifest.json"))
                .map_err(|error| error.error)?;
            Ok(())
        })
        .await?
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
        let snippet = stderr_text.trim();
        return Err(IngestError::invalid(if snippet.is_empty() {
            format!("ingest worker failed ({status})")
        } else {
            format!("ingest worker failed ({status}): {snippet}")
        }));
    }
    Ok(())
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

/// Build the validator from the selected document in the immutable snapshot.
pub fn validator_from_snapshot(
    snapshot: &PublishedSnapshot,
    file_id: Uuid,
    methodology: MethodologyConfig,
    max_index_bytes: u64,
) -> Result<SmetaValidator> {
    let manifest = validate_manifest(&read_artifact(
        &snapshot.dir,
        Path::new("manifest.json"),
        MAX_MANIFEST_BYTES,
    )?)?;
    let mut indexes = manifest.normalized_artifacts.iter().filter(|artifact| {
        artifact.kind == ArtifactKind::SourceIndex && artifact.source_file_id == file_id
    });
    let artifact = indexes
        .next()
        .filter(|_| indexes.next().is_none())
        .ok_or_else(|| IngestError::invalid("expected one source index for the document"))?;
    let bytes = read_artifact(&snapshot.dir, relative(&artifact.path)?, max_index_bytes)?;
    if digest(&bytes) != artifact.sha256 {
        return Err(IngestError::invalid("source index digest mismatch"));
    }
    let source: EstimateSourceIndex = serde_json::from_slice(&bytes)?;
    SmetaValidator::new(source, methodology)
}

#[cfg(test)]
mod tests {
    use super::*;
    use agenthub_sandbox::UploadRecord;

    #[tokio::test]
    async fn supervisor_checks_worker_artifact_ownership_before_ocr_or_publication() -> Result<()> {
        let input = tempfile::tempdir()?;
        let staging = tempfile::tempdir()?;
        let mut spec = IngestSpec {
            job_id: Uuid::new_v4(),
            created_at: Utc::now(),
            limits: IngestLimits::default(),
            pass_through: false,
            files: Vec::new(),
        };
        let mut registry = UploadRegistry::new();
        let bytes = b"<Object/>";
        for name in ["one.gge", "two.gge"] {
            let id = Uuid::new_v4();
            fs::write(input.path().join(format!("{id}.bin")), bytes)?;
            spec.files.push(IngestFile {
                file_id: id,
                original_filename: name.into(),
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
        let mut manifest = run_worker(&spec_path, staging.path()).await?;
        verify_worker_manifest(&manifest, &spec, &registry)?;
        manifest.normalized_artifacts[0].source_file_id = spec.files[1].file_id;
        assert!(verify_worker_manifest(&manifest, &spec, &registry).is_err());
        manifest.normalized_artifacts[0].source_file_id = spec.files[0].file_id;
        manifest.normalized_artifacts[0].kind = ArtifactKind::PdfTablesHtml;
        assert!(verify_worker_manifest(&manifest, &spec, &registry).is_err());
        Ok(())
    }
}
