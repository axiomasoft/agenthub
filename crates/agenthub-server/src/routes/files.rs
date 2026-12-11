use std::{path::Path as FsPath, sync::Arc, time::Duration};

use agenthub_db::uploaded_files::{self, UploadedFile};
use axum::{
    Extension, Json,
    extract::{Multipart, Path, State, multipart::MultipartRejection},
    http::StatusCode,
};
use chrono::{TimeDelta, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

use super::documents::upload_permit;
use crate::{
    App,
    auth_mw::TenantPrincipal,
    error::{ApiError, Result},
    storage,
};

pub async fn upload(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    form: std::result::Result<Multipart, MultipartRejection>,
) -> Result<(StatusCode, Json<Value>)> {
    client.require(&["files:write"])?;
    let _permit = upload_permit(&app, &client)?;
    let mut form = form
        .map_err(|e| ApiError::new(e.status(), "invalid_multipart", "Invalid multipart request"))?;
    let root = &app.cfg.storage.files_dir;
    let dir = tempfile::Builder::new()
        .prefix(".upload-")
        .tempdir_in(root)?;
    let prepared = tokio::time::timeout(
        Duration::from_secs(app.cfg.timeouts.upload_timeout_secs),
        receive(&mut form, dir.path(), app.cfg.ingest_limits.max_part_bytes),
    )
    .await;
    let (input, purpose) = match prepared {
        Ok(Ok(value)) => value,
        Ok(Err(error)) => return Err(error),
        Err(_) => {
            return Err(ApiError::new(
                StatusCode::REQUEST_TIMEOUT,
                "upload_timeout",
                "Upload timed out",
            ));
        }
    };
    let path = root.join(&input.server_rel_path);
    let ttl = i64::try_from(app.cfg.retention.files_ttl_hours)
        .ok()
        .and_then(TimeDelta::try_hours)
        .ok_or_else(ApiError::internal)?;
    let expires = Utc::now()
        .checked_add_signed(ttl)
        .ok_or_else(ApiError::internal)?;
    let staged_path = dir.path().join(&input.server_rel_path);
    let (detected_format, container_profile_id) = if storage::is_pdf_file(&staged_path).await {
        ("pdf".to_owned(), None)
    } else {
        let mut head = [0u8; 4];
        let is_zip = tokio::fs::File::open(&staged_path)
            .await
            .ok()
            .map(|mut f| async move {
                use tokio::io::AsyncReadExt;
                f.read_exact(&mut head).await.is_ok() && &head == b"PK\x03\x04"
            });
        let is_zip = match is_zip {
            Some(fut) => fut.await,
            None => false,
        };
        if is_zip {
            let zip_profiles = app.cfg.ingest.zip_profiles.clone();
            let limits = app.cfg.ingest_limits.clone();
            let path = staged_path.clone();
            let detection =
                tokio::task::spawn_blocking(move || -> std::result::Result<_, String> {
                    let bytes = std::fs::read(&path).map_err(|e| e.to_string())?;
                    let profiles =
                        agenthub_ingest::ZipProfileSet::with_host(&zip_profiles, &limits)
                            .map_err(|e| e.to_string())?;
                    agenthub_ingest::magic::detect_format(&bytes, &limits, &profiles)
                        .map_err(|e| e.to_string())
                })
                .await
                .map_err(|_| ApiError::internal())?;
            match detection {
                Ok(d) => (
                    serde_json::to_value(d.format)
                        .ok()
                        .and_then(|v| v.as_str().map(str::to_owned))
                        .unwrap_or_else(|| "unclassified".into()),
                    d.container_profile_id,
                ),
                Err(_) => return Err(ApiError::invalid("Invalid or unsupported ZIP container")),
            }
        } else {
            ("unclassified".to_owned(), None)
        }
    };
    let file = UploadedFile {
        id: input.file_id,
        tenant_id: client.0.tenant_id,
        node_id: app.cfg.server.node_id.clone(),
        purpose,
        original_filename: input.original_filename,
        detected_format,
        storage_path: storage::path_str(&path)?.into(),
        size_bytes: i64::try_from(input.size_bytes).map_err(|_| storage::too_large())?,
        sha256: input.sha256,
        expires_at: expires,
        container_profile_id,
    };
    let mut tx = app.db.begin().await?;
    uploaded_files::lock_file(&mut tx, file.id, true).await?;
    uploaded_files::register(&mut *tx, &file).await?;
    tokio::fs::rename(dir.path().join(&input.server_rel_path), &path).await?;
    storage::sync_dir(root).await?;
    tx.commit().await?;
    let meta = load(&app, &client, file.id, false).await?;
    Ok((StatusCode::CREATED, Json(meta)))
}

async fn receive(
    form: &mut Multipart,
    dir: &FsPath,
    limit: u64,
) -> Result<(storage::InputFile, String)> {
    let mut purpose = None;
    let mut input = None;
    while let Some(mut field) = form.next_field().await? {
        match field.name() {
            Some("file") if input.is_none() => {
                input = Some(storage::receive(&mut field, dir, limit).await?)
            }
            Some("purpose") if purpose.is_none() => {
                let value = storage::text(&mut field, 32).await?;
                if !matches!(value.as_str(), "assistants" | "user_data") {
                    return Err(ApiError::invalid("Invalid file purpose"));
                }
                purpose = Some(value);
            }
            _ => return Err(ApiError::invalid("Expected one file and one purpose")),
        }
    }
    input
        .zip(purpose)
        .ok_or_else(|| ApiError::invalid("Expected one file and one purpose"))
}

const META: &str = "jsonb_build_object('id',id,'object','file','bytes',size_bytes,'created_at',EXTRACT(EPOCH FROM created_at)::bigint,
    'filename',original_filename,'purpose',purpose,'status','processed','expires_at',EXTRACT(EPOCH FROM expires_at)::bigint)";

async fn load(app: &App, client: &TenantPrincipal, id: Uuid, check_expiry: bool) -> Result<Value> {
    let query = format!(
        "SELECT {META},expires_at<=clock_timestamp(),deleted_at IS NOT NULL FROM uploaded_files WHERE id=$1 AND tenant_id=$2"
    );
    let row: Option<(Value, bool, bool)> = sqlx::query_as(&query)
        .bind(id)
        .bind(client.0.tenant_id)
        .fetch_optional(&app.db)
        .await?;
    match row {
        Some((meta, _, false)) if !check_expiry => Ok(meta),
        Some((_, true, _)) => Err(ApiError::gone()),
        Some((meta, false, false)) => Ok(meta),
        _ => Err(ApiError::missing()),
    }
}

pub async fn get(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>> {
    client.require(&["files:read", "files:write"])?;
    Ok(Json(load(&app, &client, id, true).await?))
}

pub async fn list(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
) -> Result<Json<Value>> {
    client.require(&["files:read", "files:write"])?;
    let query = format!(
        "SELECT {META} FROM uploaded_files WHERE tenant_id=$1 AND expires_at>clock_timestamp()
        AND deleted_at IS NULL ORDER BY created_at DESC,id LIMIT 101"
    );
    let mut data: Vec<Value> = sqlx::query_scalar(&query)
        .bind(client.0.tenant_id)
        .fetch_all(&app.db)
        .await?;
    let has_more = data.len() > 100;
    data.truncate(100);
    Ok(Json(
        json!({"object":"list","data":data,"has_more":has_more}),
    ))
}

pub async fn delete(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>> {
    client.require(&["files:write"])?;
    load(&app, &client, id, true).await?;
    let tenant = client.0.tenant_id.into();
    let node: String =
        sqlx::query_scalar("SELECT node_id FROM uploaded_files WHERE id=$1 AND tenant_id=$2")
            .bind(id)
            .bind(client.0.tenant_id)
            .fetch_one(&app.db)
            .await?;
    if node != app.cfg.server.node_id {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "node_unavailable",
            "File is stored on another node",
        ));
    }
    storage::remove_file(&app.cfg.storage.files_dir.join(format!("{id}.bin"))).await?;
    uploaded_files::mark_deleted(&app.db, tenant, id, &node).await?;
    Ok(Json(json!({"id":id,"object":"file","deleted":true})))
}
