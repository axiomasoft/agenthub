use std::{fs, net::SocketAddr, path::PathBuf};

use agenthub_core::{TraceContext, config::AgentHubConfig};
use agenthub_server::{
    load_validated_seed_presets, parse_idempotency_key, resolve_worker_trace, router_for_config,
};
use axum::http::{HeaderMap, HeaderValue};
use reqwest::{Method, StatusCode};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

fn example_config() -> Result<AgentHubConfig, Box<dyn std::error::Error + Send + Sync>> {
    let mut cfg: AgentHubConfig =
        toml::from_str(include_str!("../../../config/agenthub.example.toml"))?;
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    cfg.storage.seed_presets_dir = root.join("config/seed_presets");
    cfg.storage.schemas_dir = root.join("config/schemas");
    cfg.storage.skills_root_dir = root.join("config/skills");
    cfg.capability_packs.insert(
        "document-analysis".into(),
        agenthub_core::config::CapabilityPackConfig {
            enabled: true,
            mount_dir: root.join("packs/document-analysis"),
            skills_dir: Some(root.join("packs/document-analysis/skills")),
            manifest: Some(root.join("packs/document-analysis/pack.toml")),
            requires_binaries: vec![],
            sandbox_policies: vec![],
            required: false,
        },
    );
    Ok(cfg)
}

#[tokio::test]
async fn http_router_propagates_valid_w3c_traceparent_and_rejects_malformed_headers() -> TestResult
{
    let cfg = example_config()?;
    let db =
        PgPoolOptions::new().connect_lazy("postgres://agenthub:unused@127.0.0.1:5432/agenthub")?;
    let router = router_for_config(cfg, db)?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr: SocketAddr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    let client = reqwest::Client::new();
    let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    let ok = client
        .request(Method::GET, format!("http://{addr}/healthz"))
        .header("traceparent", traceparent)
        .send()
        .await?;
    assert_eq!(ok.status(), StatusCode::OK);
    assert_eq!(
        ok.headers()
            .get("traceparent")
            .and_then(|v| v.to_str().ok()),
        Some(traceparent)
    );

    for malformed in [
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "not-a-traceparent",
    ] {
        let bad = client
            .request(Method::GET, format!("http://{addr}/healthz"))
            .header("traceparent", malformed)
            .send()
            .await?;
        assert_eq!(bad.status(), StatusCode::OK);
        assert!(bad.headers().get("traceparent").is_none(), "{malformed}");
    }

    for (method, path) in [
        (
            Method::GET,
            "/v1/jobs/by-idempotency/idem-recovery-canary-01",
        ),
        (Method::POST, "/v1/documents/analyze"),
    ] {
        let resp = client
            .request(method, format!("http://{addr}{path}"))
            .header("traceparent", traceparent)
            .send()
            .await?;
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            resp.headers()
                .get("traceparent")
                .and_then(|v| v.to_str().ok()),
            Some(traceparent)
        );
        let body: Value = resp.json().await?;
        assert_eq!(body["error"]["code"], "unauthorized");
    }

    server.abort();
    Ok(())
}

#[test]
fn idempotency_header_validation_and_worker_trace_propagation_are_deterministic() -> TestResult {
    let empty_headers = HeaderMap::new();
    assert_eq!(parse_idempotency_key(&empty_headers)?, None);

    let mut valid_headers = HeaderMap::new();
    valid_headers.insert("idempotency-key", HeaderValue::from_static("idem-key_01"));
    assert_eq!(
        parse_idempotency_key(&valid_headers)?,
        Some("idem-key_01".to_owned())
    );

    let too_long = "k".repeat(257);
    for invalid in ["", too_long.as_str()] {
        let mut hdrs = HeaderMap::new();
        hdrs.insert("idempotency-key", HeaderValue::from_str(invalid)?);
        assert!(parse_idempotency_key(&hdrs).is_err(), "{invalid}");
    }

    let dir = tempfile::tempdir()?;
    let job_id = Uuid::new_v4();
    let fallback0 = resolve_worker_trace(dir.path(), job_id, 0);
    let expected = TraceContext::for_job(job_id).child_span("execute", 0);
    assert_eq!(fallback0, expected);

    let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    fs::write(dir.path().join("traceparent.txt"), traceparent.as_bytes())?;
    let gen0 = resolve_worker_trace(dir.path(), job_id, 0);
    let gen1 = resolve_worker_trace(dir.path(), job_id, 1);
    assert_eq!(gen0.trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(gen1.trace_id, "4bf92f3577b34da6a3ce929d0e0e4736");
    assert_eq!(gen0.trace_flags, 1);
    assert_ne!(gen0.parent_id, "00f067aa0ba902b7");
    assert_ne!(gen0.parent_id, gen1.parent_id);
    Ok(())
}

#[tokio::test]
async fn lifecycle_seed_preset_loader_validates_shipped_presets_and_rejects_bad_inputs()
-> TestResult {
    let cfg = example_config()?;
    let presets = load_validated_seed_presets(&cfg).await?;
    let slugs: Vec<_> = presets.iter().map(|p| p.slug.as_str()).collect();
    assert_eq!(slugs, ["code-architect", "structured-document-extractor"]);

    let temp = tempfile::tempdir()?;
    let seeds_dir = temp.path().join("seeds");
    let schemas_dir = temp.path().join("schemas");
    let skills_dir = temp.path().join("skills");
    fs::create_dir_all(&seeds_dir)?;
    fs::create_dir_all(&schemas_dir)?;
    fs::create_dir_all(&skills_dir)?;

    let valid_toml = fs::read_to_string(
        cfg.storage
            .seed_presets_dir
            .join("structured-document-extractor.toml"),
    )?;
    fs::write(seeds_dir.join("a.toml"), &valid_toml)?;

    let mut bad_cfg = cfg.clone();
    bad_cfg.storage.seed_presets_dir = seeds_dir.clone();
    bad_cfg.storage.schemas_dir = schemas_dir;
    bad_cfg.storage.skills_root_dir = skills_dir.clone();
    if let Some(pack) = bad_cfg.capability_packs.get_mut("document-analysis") {
        pack.skills_dir = None;
    }

    // Missing declared skill SKILL.md must fail closed at startup seed validation.
    assert!(load_validated_seed_presets(&bad_cfg).await.is_err());

    fs::create_dir_all(skills_dir.join("workspace-document-tools"))?;
    fs::write(
        skills_dir.join("workspace-document-tools/SKILL.md"),
        "# Skill\n",
    )?;
    assert_eq!(load_validated_seed_presets(&bad_cfg).await?.len(), 1);

    // Duplicate (slug, version) fails closed.
    fs::write(seeds_dir.join("b.toml"), &valid_toml)?;
    assert!(load_validated_seed_presets(&bad_cfg).await.is_err());
    let _ = fs::remove_file(seeds_dir.join("b.toml"));

    // Invalid max_repair_turns fails closed.
    let bad_turns = valid_toml.replace("max_repair_turns = 1", "max_repair_turns = 9");
    fs::write(seeds_dir.join("a.toml"), bad_turns)?;
    assert!(load_validated_seed_presets(&bad_cfg).await.is_err());
    Ok(())
}
