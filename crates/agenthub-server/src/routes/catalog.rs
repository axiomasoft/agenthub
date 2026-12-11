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
    let compiled = crate::packs::compiled_packs();
    let capability_packs: Vec<Value> = app
        .cfg
        .capability_packs
        .iter()
        .map(|(id, pack)| {
            let compiled_ok = compiled.iter().any(|c| c == id) || pack.skills_dir.is_some();
            let version = pack
                .manifest
                .as_ref()
                .and_then(|p| std::fs::read_to_string(p).ok())
                .and_then(|raw| toml::from_str::<toml::Value>(&raw).ok())
                .and_then(|v| {
                    v.get("version")
                        .and_then(|ver| ver.as_str())
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| "1.1.0".to_owned());
            json!({
                "id": id,
                "version": version,
                "enabled": pack.enabled && compiled_ok,
            })
        })
        .collect();
    let validators: Vec<&String> = app.cfg.validators.keys().collect();
    let mut server_features = vec![
        "capability_packs",
        "external_validators",
        "validator_config",
        "repair_prompt_template",
    ];
    if app.cfg.jobs.extra_skills_enabled {
        server_features.push("extra_skills");
    }
    Ok(Json(json!({
        "api_version": "1.1",
        "revision": revision,
        "observed_at": chrono::Utc::now(),
        "targets": targets,
        "capability_packs": capability_packs,
        "validators": validators,
        "server_features": server_features,
    })))
}
