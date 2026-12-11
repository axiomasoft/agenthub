use std::{io, path::Path};

use axum::{extract::multipart::Field, http::StatusCode};
use sha2::{Digest, Sha256};
use tokio::{
    fs::{self, File, OpenOptions},
    io::AsyncWriteExt,
};
use uuid::Uuid;

use crate::error::{ApiError, Result};

pub fn path_str(path: &Path) -> io::Result<&str> {
    path.to_str()
        .ok_or_else(|| io::Error::other("storage path is not UTF-8"))
}

pub async fn private_dir(path: &Path) -> io::Result<()> {
    let mut dir = fs::DirBuilder::new();
    dir.mode(0o700).recursive(true).create(path).await
}

async fn file(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .await
}

pub async fn write_durable(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = file(path).await?;
    file.write_all(bytes).await?;
    file.sync_all().await
}

pub async fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path).await?.sync_all().await
}

pub fn too_large() -> ApiError {
    ApiError::new(
        StatusCode::PAYLOAD_TOO_LARGE,
        "upload_limit",
        "Upload exceeds the configured limit",
    )
}

pub async fn text(field: &mut Field<'_>, limit: u64) -> Result<String> {
    let mut bytes = Vec::new();
    while let Some(chunk) = field.chunk().await? {
        if (bytes.len() as u64).saturating_add(chunk.len() as u64) > limit {
            return Err(too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes).map_err(|_| ApiError::invalid("Multipart fields must be UTF-8"))
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct InputFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub file_id: Uuid,
    pub original_filename: String,
    pub server_rel_path: String,
    pub size_bytes: u64,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_profile_id: Option<String>,
}

pub fn file_digests(files: &[InputFile]) -> Vec<(String, u64, String)> {
    files
        .iter()
        .map(|f| (f.original_filename.clone(), f.size_bytes, f.sha256.clone()))
        .collect()
}

pub async fn receive(field: &mut Field<'_>, dir: &Path, limit: u64) -> Result<InputFile> {
    let original_filename = field
        .file_name()
        .filter(|name| !name.is_empty() && name.chars().count() <= 255)
        .ok_or_else(|| ApiError::invalid("A filename of up to 255 characters is required"))?
        .to_owned();
    let file_id = Uuid::new_v4();
    let server_rel_path = format!("{file_id}.bin");
    let mut file = file(&dir.join(&server_rel_path)).await?;
    let mut digest = Sha256::new();
    let mut size_bytes = 0u64;
    while let Some(chunk) = field.chunk().await? {
        size_bytes = size_bytes.saturating_add(chunk.len() as u64);
        if size_bytes > limit {
            return Err(too_large());
        }
        file.write_all(&chunk).await?;
        digest.update(&chunk);
    }
    file.sync_all().await?;
    Ok(InputFile {
        role: None,
        file_id,
        original_filename,
        server_rel_path,
        size_bytes,
        sha256: hex::encode(digest.finalize()),
        container_profile_id: None,
    })
}

pub fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub async fn remove_file(path: &Path) -> io::Result<()> {
    match fs::remove_file(path).await {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub async fn remove_dir(path: &Path) -> io::Result<()> {
    match fs::remove_dir_all(path).await {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

/// Ingest requires a private file with a single link for each job input.
pub async fn snapshot_file(source: &Path, destination: &Path) -> io::Result<()> {
    let mut input = File::open(source).await?;
    let mut output = file(destination).await?;
    tokio::io::copy(&mut input, &mut output).await?;
    output.sync_all().await
}

pub async fn is_pdf_file(path: &Path) -> bool {
    use tokio::io::AsyncReadExt;
    let Ok(mut file) = File::open(path).await else {
        return false;
    };
    let mut prefix = [0u8; 5];
    let Ok(n) = file.read(&mut prefix).await else {
        return false;
    };
    n == 5 && &prefix == b"%PDF-"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn ingest_can_read_attachment_snapshot_while_source_exists() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let source = dir.path().join("original.bin");
        let snapshot = Path::new("snapshot.bin");
        fs::write(&source, b"attachment").await?;
        snapshot_file(&source, &dir.path().join(snapshot)).await?;

        let bytes = agenthub_sandbox::workspace::read_artifact(dir.path(), snapshot, 10)?;
        assert_eq!(bytes, b"attachment");
        Ok(())
    }
}
