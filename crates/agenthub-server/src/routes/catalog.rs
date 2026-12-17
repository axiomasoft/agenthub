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
    let capability_packs = catalog_capability_packs(&app.cfg);
    let validators: Vec<&String> = app.cfg.validators.keys().collect();
    let mut server_features = vec![
        "capability_packs",
        "external_validators",
        "validator_config",
        "repair_prompt_template",
        "job_priority",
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

pub(crate) fn catalog_capability_packs(cfg: &agenthub_core::config::AgentHubConfig) -> Vec<Value> {
    cfg.capability_packs
        .iter()
        .map(|(id, pack)| {
            let compiled_ok = crate::packs::is_pack_compiled(id);
            let version = crate::packs::pack_version(pack);
            json!({
                "id": id,
                "version": version,
                "enabled": pack.enabled && compiled_ok,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use agenthub_core::config::{AgentHubConfig, CapabilityPackConfig};

    fn test_config() -> std::result::Result<AgentHubConfig, Box<dyn std::error::Error + Send + Sync>>
    {
        let cfg: AgentHubConfig =
            toml::from_str(include_str!("../../../../config/agenthub.example.toml"))?;
        Ok(cfg)
    }

    #[test]
    fn external_pack_without_skills_dir_is_enabled_when_configured()
    -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut cfg = test_config()?;
        cfg.capability_packs.insert(
            "validator-pack".into(),
            CapabilityPackConfig {
                enabled: true,
                mount_dir: "/opt/packs/validator-pack".into(),
                skills_dir: None,
                manifest: None,
                requires_binaries: vec![],
                sandbox_policies: vec![],
                required: false,
            },
        );
        cfg.capability_packs.insert(
            "disabled-pack".into(),
            CapabilityPackConfig {
                enabled: false,
                mount_dir: "/opt/packs/disabled-pack".into(),
                skills_dir: None,
                manifest: None,
                requires_binaries: vec![],
                sandbox_policies: vec![],
                required: false,
            },
        );
        cfg.capability_packs.insert(
            "document-analysis".into(),
            CapabilityPackConfig {
                enabled: true,
                mount_dir: "/opt/packs/document-analysis".into(),
                skills_dir: Some("/etc/agenthub/packs/document-analysis/skills".into()),
                manifest: None,
                requires_binaries: vec![],
                sandbox_policies: vec![],
                required: false,
            },
        );

        let packs = catalog_capability_packs(&cfg);
        let find = |id: &str| packs.iter().find(|p| p["id"] == id);
        assert_eq!(
            find("validator-pack").map(|p| &p["enabled"]),
            Some(&json!(true))
        );
        assert_eq!(
            find("disabled-pack").map(|p| &p["enabled"]),
            Some(&json!(false))
        );
        let expected_doc_enabled = cfg!(feature = "pack-document-analysis");
        assert_eq!(
            find("document-analysis").map(|p| &p["enabled"]),
            Some(&json!(expected_doc_enabled))
        );
        Ok(())
    }
}
