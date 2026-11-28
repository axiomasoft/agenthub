use crate::{App, auth_mw::TenantPrincipal, error::Result};
use axum::{Extension, Json, extract::State};
use serde_json::{Value, json};
use std::sync::Arc;

pub async fn get(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
) -> Result<Json<Value>> {
    client.require(&["catalog:read"])?;
    let (revision, targets) = agenthub_db::catalog::list_tenant_catalog(
        &app.db,
        client.0.tenant_id.into(),
        &app.cfg.server.node_id,
    )
    .await?;
    Ok(Json(
        json!({"revision":revision,"observed_at":chrono::Utc::now(),"targets":targets}),
    ))
}
