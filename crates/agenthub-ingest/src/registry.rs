//! Pluggable normalizer registry and supervisor post-ingest hooks.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    future::Future,
    io::{BufReader, BufWriter, Write},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
};

use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::{
    DetectedFormat, Detection, IngestError, IngestLimits, Result,
    worker::{Artifact, ArtifactKind, IngestSpec, Manifest, ManifestFile},
};

#[derive(Debug, Clone)]
pub struct NormalizedArtifact {
    pub kind: ArtifactKind,
    pub path: String,
    pub row_count: Option<usize>,
    pub sha256: String,
}

pub struct NormalizeCtx<'a> {
    pub file: &'a ManifestFile,
    pub raw_path: &'a Path,
    pub out_dir: &'a Path,
    pub per_document: bool,
    pub limits: &'a IngestLimits,
}

impl NormalizeCtx<'_> {
    pub fn document_dir(&self, base: &str) -> String {
        if self.per_document {
            format!("{base}/{}", self.file.file_id)
        } else {
            base.to_owned()
        }
    }

    pub fn write_json(
        &self,
        kind: ArtifactKind,
        name: &str,
        data: &impl Serialize,
        row_count: Option<usize>,
    ) -> Result<NormalizedArtifact> {
        let rel_dir = self.document_dir("normalized");
        let directory = self.out_dir.join(&rel_dir);
        fs::create_dir_all(&directory)?;
        let path = directory.join(name);
        let mut writer = BufWriter::new(File::create_new(&path)?);
        serde_json::to_writer(&mut writer, data)?;
        writer.flush()?;
        self.register_file(kind, &path, row_count)
    }

    pub fn register_file(
        &self,
        kind: ArtifactKind,
        abs_path: &Path,
        row_count: Option<usize>,
    ) -> Result<NormalizedArtifact> {
        let relative = abs_path
            .strip_prefix(self.out_dir)
            .map_err(|_| IngestError::invalid("artifact outside staging"))?;
        let mut hash = Sha256::new();
        std::io::copy(&mut BufReader::new(File::open(abs_path)?), &mut hash)?;
        Ok(NormalizedArtifact {
            kind,
            path: format!("/workspace/{}", relative.display()),
            row_count,
            sha256: hex::encode(hash.finalize()),
        })
    }

    pub fn pdf_pages_dir(&self) -> PathBuf {
        self.out_dir.join(self.document_dir("raw/pdf_pages"))
    }
}

impl NormalizedArtifact {
    pub(crate) fn into_manifest_artifact(self, source_file_id: uuid::Uuid) -> Artifact {
        Artifact {
            kind: self.kind,
            path: self.path,
            source_file_id,
            row_count: self.row_count,
            sha256: self.sha256,
        }
    }
}

pub trait Normalizer: Send + Sync + 'static {
    fn id(&self) -> &'static str;
    fn formats(&self) -> &'static [DetectedFormat];
    fn normalize(&self, ctx: &NormalizeCtx<'_>) -> Result<Vec<NormalizedArtifact>>;
}

#[derive(Default)]
pub struct NormalizerRegistry {
    by_format: BTreeMap<DetectedFormat, Arc<dyn Normalizer>>,
}

impl NormalizerRegistry {
    pub fn register(&mut self, normalizer: Arc<dyn Normalizer>) -> Result<()> {
        for &format in normalizer.formats() {
            if self.by_format.contains_key(&format) {
                return Err(IngestError::invalid(format!(
                    "duplicate normalizer registered for format {:?}",
                    format
                )));
            }
            self.by_format.insert(format, normalizer.clone());
        }
        Ok(())
    }

    pub fn get(&self, format: DetectedFormat) -> Option<&Arc<dyn Normalizer>> {
        self.by_format.get(&format)
    }

    pub fn fingerprint(&self) -> String {
        self.by_format
            .iter()
            .map(|(fmt, norm)| format!("{}={}", fmt.extension(), norm.id()))
            .collect::<Vec<_>>()
            .join(";")
    }
}

pub trait PostIngestHook: Send + Sync + 'static {
    fn id(&self) -> &'static str;
    fn run<'a>(
        &'a self,
        manifest: &'a mut Manifest,
        staging: &'a Path,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
}

pub fn expected_pass_through(
    spec: &IngestSpec,
    detection: &Detection,
    registry: &NormalizerRegistry,
) -> bool {
    spec.pass_through
        || detection.format == DetectedFormat::OpaqueContainer
        || registry.get(detection.format).is_none()
}
