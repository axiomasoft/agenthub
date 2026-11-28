use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::{Path, State, rejection::JsonRejection},
    http::{StatusCode, header},
};
use rand::{RngCore, rngs::OsRng};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    App,
    auth_mw::TenantPrincipal,
    error::{ApiError, Result},
    webhook_worker,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    url: String,
}

pub async fn create(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    body: std::result::Result<Json<Endpoint>, JsonRejection>,
) -> Result<(
    StatusCode,
    [(header::HeaderName, &'static str); 1],
    Json<Value>,
)> {
    client.require(&["webhooks:manage"])?;
    let Json(body) = body?;
    let url = webhook_worker::validate_registration(&body.url, &app.cfg.webhooks)
        .await
        .map_err(|_| ApiError::invalid("Webhook URL is outside the allowed HTTPS destinations"))?;
    let mut bytes = [0; 32];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| ApiError::internal())?;
    let secret = hex::encode(bytes);
    let id = agenthub_db::outbox::register_managed_endpoint(
        &app.db,
        client.0.tenant_id.into(),
        url.as_str(),
        &secret,
    )
    .await?;
    Ok((
        StatusCode::CREATED,
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({"id":id,"url":url.as_str(),"enabled":true,"signing_secret":secret})),
    ))
}

pub async fn list(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
) -> Result<Json<Value>> {
    client.require(&["webhooks:manage"])?;
    let items: Vec<Value> = sqlx::query_scalar(
        "SELECT jsonb_build_object('id',id,'url',url,'enabled',enabled,'created_at',created_at)
        FROM webhook_endpoints WHERE tenant_id=$1 AND enabled ORDER BY created_at,id",
    )
    .bind(client.0.tenant_id)
    .fetch_all(&app.db)
    .await?;
    Ok(Json(json!({"data":items})))
}

pub async fn delete(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode> {
    client.require(&["webhooks:manage"])?;
    let mut tx = app.db.begin().await?;
    let result =
        sqlx::query("UPDATE webhook_endpoints SET enabled=false WHERE id=$1 AND tenant_id=$2")
            .bind(id)
            .bind(client.0.tenant_id)
            .execute(&mut *tx)
            .await?;
    if result.rows_affected() == 0 {
        return Err(ApiError::missing());
    }
    sqlx::query("UPDATE webhook_outbox SET status='CANCELLED',next_attempt_at=clock_timestamp(),claimed_by=NULL,claim_expires_at=NULL
        WHERE endpoint_id=$1 AND status IN ('PENDING','DELIVERING')")
        .bind(id).execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(StatusCode::NO_CONTENT)
}
