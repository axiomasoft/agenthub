use crate::{App, auth_mw::TenantPrincipal, error::Result};
use axum::{Extension, Json, extract::State};
use serde_json::{Value, json};
use std::sync::Arc;

pub async fn get(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
) -> Result<Json<Value>> {
    client.require(&["catalog:read"])?;
    let (revision, mut targets) = agenthub_db::catalog::list_tenant_catalog(
        &app.db,
        client.0.tenant_id.into(),
        &app.cfg.server.node_id,
    )
    .await?;
    targets.retain(|target| {
        target.kind != "api"
            || (client.0.allow_external_egress
                && client.0.max_cost_usd_per_job > rust_decimal::Decimal::ZERO)
    });
    for target in &mut targets {
        if let Some(pricing) = target.pricing.as_mut().filter(|_| target.kind == "api")
            && let Some(cap) = pricing["max_cost_usd"]
                .as_str()
                .and_then(|amount| amount.parse::<rust_decimal::Decimal>().ok())
        {
            pricing["max_cost_usd"] = json!(cap.min(client.0.max_cost_usd_per_job).to_string());
        }
    }
    Ok(Json(
        json!({"revision":revision,"observed_at":chrono::Utc::now(),"targets":targets}),
    ))
}
