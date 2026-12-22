//! Run the full matrix with --include-ignored --test-threads=1 and the required fixtures.
//! TEST_DATABASE_URL must point to PostgreSQL 17 with schema creation privileges.
//! TEST_AGENTHUB_NGINX must point to an nginx binary for the real proxy test.
//! TEST_AGENTHUB_WEBHOOK_REDIRECT_URL must point to a controlled HTTPS endpoint returning 3xx.
//! Docker Compose and a delegated user systemd manager are needed for deployment tests.
//! TEST_AGENTHUB_CGROUP_ROOT optionally enables strict v2 for the local server fixtures.

mod support;

use std::{
    io::{Cursor, Write},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use agenthub_core::validation::{CompiledJsonSchemaValidator, ResponseValidator};
use agenthub_core::{AttemptId, JobId, TenantId, models::*};
use agenthub_db::{
    jobs,
    lease::{self, AttemptResult, FinalizeOutcome, FinalizeParams, ProfileOwner},
    outbox,
    quotas::Usage,
};
use agenthub_ingest::{
    IngestLimits,
    worker::{IngestFile, IngestSpec},
};
use agenthub_server::webhook_worker::{
    DeliveryError, HttpsTransport, WebhookOutboxWorker, WebhookTransport, public_ip, validate_url,
};
use async_trait::async_trait;
use axum::response::IntoResponse;
use chrono::{TimeDelta, Utc};
use futures::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use nix::sys::signal::Signal;
use reqwest::{
    Method, StatusCode,
    multipart::{Form, Part},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use support::{ADMIN_DN, GGE, Harness, TestResult, Upstream, add_client, response_id, success};
use tokio_tungstenite::tungstenite::{Error as WsError, client::IntoClientRequest};
use uuid::Uuid;

async fn agy_harness() -> TestResult<Harness> {
    let mut h = Harness::setup().await?;
    h.bundle(ProviderKind::Agy)?;
    h.start().await?;
    h.require_sandbox(true).await?;
    Ok(h)
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s01_s02_s03_parallel_snapshots_read_only_and_policy_probes() -> TestResult {
    let mut h = Harness::setup().await?;
    h.bundle(ProviderKind::Agy)?;
    h.config.retention.cleanup_after_job_completion = false;
    let (skill, expected_skill): (&str, &[u8]) = if cfg!(feature = "pack-document-analysis") {
        (
            "workspace-document-tools",
            include_bytes!(
                "../../../packs/document-analysis/skills/workspace-document-tools/SKILL.md"
            ),
        )
    } else {
        let path = h.config.storage.skills_root_dir.join("fixture-review");
        std::fs::create_dir(&path)?;
        let content = b"# Read-only review";
        std::fs::write(path.join("SKILL.md"), content)?;
        ("fixture-review", content)
    };
    h.start().await?;
    h.require_sandbox(true).await?;
    let a = h.active_account().await?;
    let b = h.active_account().await?;
    for (slug, prompt) in [
        ("alpha", "Tenant-specific alpha prompt"),
        ("beta", "Tenant-specific beta prompt"),
    ] {
        let mut body = preset(prompt, false);
        body["skills_enabled"] = json!([skill]);
        let response = h
            .admin(Method::POST, &format!("/admin/api/presets/{slug}/versions"))
            .json(&body)
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::CREATED);
    }
    let alpha = [("preset", "alpha"), ("instructions", "alpha instructions")];
    let beta = [("preset", "beta"), ("instructions", "beta instructions")];
    let (one, two) = tokio::join!(
        h.analyze(
            "sync",
            "alpha.txt",
            b"alpha document".to_vec(),
            &alpha,
            None
        ),
        h.analyze("sync", "beta.txt", b"beta document".to_vec(), &beta, None)
    );
    for (response, name, secret) in [(one?, "alpha", "beta"), (two?, "beta", "alpha")] {
        let value: Value = response.error_for_status()?.json().await?;
        assert_eq!(
            value["output"]["files"],
            json!([format!("{name} document")])
        );
        assert_eq!(
            value["output"]["instructions"],
            format!("{name} instructions")
        );
        assert_eq!(value["output"]["home_fresh"], true);
        assert_eq!(value["output"]["read_only"], true);
        let agent = value["output"]["agent"]
            .as_str()
            .ok_or("missing compiled agent")?;
        assert!(agent.contains(&format!("{name} prompt")));
        assert!(!agent.contains(secret));
        let snap = h
            .config
            .storage
            .snapshots_dir
            .join(value["job_id"].as_str().ok_or("missing id")?);
        assert!(!snap.join("write-attempt").exists());
        assert_eq!(
            std::fs::read(snap.join("skills").join(skill).join("SKILL.md"))?,
            expected_skill,
        );
        assert!(agent.contains(&format!("skills/{skill}")));
    }
    for id in [a, b] {
        assert!(
            !h.config
                .storage
                .profiles_dir
                .join(id.to_string())
                .join("history.jsonl")
                .exists()
        );
    }

    let mut unsafe_preset = preset("shell", false);
    unsafe_preset["allowed_tools"] = json!(["Bash"]);
    let account = agenthub_db::accounts::get(&h.db.db, a.into()).await?;
    let typed = serde_json::from_value::<AgentPreset>({
        unsafe_preset["slug"] = json!("bad");
        unsafe_preset["version"] = json!(1);
        unsafe_preset
    })?;
    let tenant = agenthub_core::preset_compiler::TenantContext {
        routing_policy: context(h.tenant).routing_policy,
        project_instructions: String::new(),
    };
    assert!(
        agenthub_core::preset_compiler::PresetCompiler::compile(
            &account,
            &typed,
            &tenant,
            &json!({}),
            2
        )
        .is_err()
    );
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s04_multipart_overrides_cannot_elevate_policy() -> TestResult {
    let mut h = Harness::setup().await?;
    h.start().await?;
    for value in [
        json!({"sandbox_policy":"workspace_compute"}),
        json!({"allowed_tools":["Bash"]}),
        json!({"allow_external_egress":true}),
        json!({"max_cost_usd":"10000"}),
    ] {
        let response = h
            .analyze(
                "sync",
                "input.txt",
                b"untrusted".to_vec(),
                &[("overrides", &value.to_string())],
                None,
            )
            .await?;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body: Value = response.json().await?;
        assert_eq!(body["error"]["code"], "policy_denied");
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM execution_jobs")
            .fetch_one(&h.db.db)
            .await?,
        0
    );
    h.close().await
}

fn zip_fixture(name: &str, zero_bytes: usize) -> TestResult<Vec<u8>> {
    let mut writer = zip::ZipWriter::new(Cursor::new(Vec::new()));
    writer.start_file(
        name,
        zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated),
    )?;
    let blocks = vec![0; 1 << 20];
    for _ in 0..zero_bytes / (1 << 20) {
        writer.write_all(&blocks)?;
    }
    writer.write_all(&blocks[..zero_bytes % (1 << 20)])?;
    Ok(writer.finish()?.into_inner())
}

fn run_ingest(filename: &str, bytes: &[u8], limits: IngestLimits) -> TestResult {
    let root = tempfile::tempdir()?;
    let output = root.path().join("out");
    std::fs::create_dir(&output)?;
    let id = Uuid::new_v4();
    std::fs::write(root.path().join(format!("{id}.bin")), bytes)?;
    let spec = root.path().join("spec.json");
    std::fs::write(
        &spec,
        serde_json::to_vec(&IngestSpec {
            job_id: Uuid::new_v4(),
            created_at: Utc::now(),
            limits,
            pass_through: false,
            zip_profiles: vec![],
            enabled_packs: vec!["document-analysis".into()],
            files: vec![IngestFile {
                file_id: id,
                original_filename: filename.into(),
                container_profile_id: None,
            }],
        })?,
    )?;
    let response = std::process::Command::new(env!("CARGO_BIN_EXE_agenthub-server"))
        .args(["ingest-worker", "--spec"])
        .arg(&spec)
        .arg("--out")
        .arg(&output)
        .output()?;
    assert!(!response.status.success(), "worker accepted {filename}");
    assert!(
        !output.join("manifest.json").exists(),
        "manifest published for {filename}"
    );
    Ok(())
}

#[test]
fn s05_ingest_worker_rejects_traversal_and_high_ratio_zip_before_parsing() -> TestResult {
    run_ingest("../../AGENTS.md", b"untrusted", IngestLimits::default())?;
    run_ingest(
        "traversal.xlsx",
        &zip_fixture("../AGENTS.md", 16)?,
        IngestLimits::default(),
    )?;
    let limits = IngestLimits {
        max_zip_entry_uncompressed_bytes: 512 << 10,
        ..IngestLimits::default()
    };
    run_ingest(
        "high-ratio.xlsx",
        &zip_fixture("xl/workbook.xml", 2 << 20)?,
        limits,
    )
}

#[cfg(feature = "pack-document-analysis")]
#[test]
fn s06_ingest_worker_rejects_dtd_xxe_and_excessive_xml_depth() -> TestResult {
    for body in [r#"<!DOCTYPE Object><Object/>"#.into(),
        r#"<!DOCTYPE Object [<!ENTITY external SYSTEM "file:///etc/passwd">]><Object>&external;</Object>"#.into(),
        format!("{}{}","<Object>".repeat(65),"</Object>".repeat(65))] {
        run_ingest("bad.xml",body.as_bytes(),IngestLimits::default())?;
    }
    Ok(())
}

fn context(tenant_id: TenantId) -> JobContext {
    JobContext {
        tenant_id,
        job_id: JobId::new_v4(),
        caller_project: "fixture".into(),
        execution_mode: ExecutionMode::Async,
        preset_slug: None,
        preset_version: None,
        snapshot_dir: Default::default(),
        snapshot_sha256: String::new(),
        schema_path: None,
        schema_sha256: None,
        out_dir: Default::default(),
        scratch_dir: None,
        sandbox_policy: SandboxPolicy::DocRead,
        routing_policy: RoutingPolicy {
            requested_account_id: None,
            requested_effort: None,
            require_native_schema: false,
            failover_policy: agenthub_core::models::FailoverPolicy::PoolThenHttp,
            allowed_providers: vec![],
            explicit_model: None,
            requires_local_tools: false,
            requires_raw_pdf_vision: false,
            allow_external_egress: true,
            allow_paid_fallback: true,
            max_cost_usd: Decimal::ONE,
        },
        request_body_sha256: None,
        previous_job_id: None,
        session_affinity: None,
        deadline_at: Utc::now() + TimeDelta::minutes(2),
        max_cost_usd: Decimal::ONE,
        allow_external_egress: true,
        idempotency_key: None,
        allow_retry_on_unknown_outcome: false,
        traceparent: None,
        max_repair_turns: 0,
        effective_packs: vec![],
        extra_skills: vec![],
        validators: vec![],
        validator_config: None,
        repair_prompt_template: None,
    }
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s07_late_cli_publication_rolls_back_after_lock_wait() -> TestResult {
    let mut h = Harness::setup().await?;
    h.config.leases.reaper_interval_secs = 60;
    h.start().await?;
    let account = h.active_account().await?;
    let job = context(h.tenant);
    jobs::create_job_idempotent(&h.db.db, &job, "digest", "isolated-node", "/fixture", 4).await?;
    sqlx::query("UPDATE cli_accounts SET node_id='isolated-node' WHERE id=$1")
        .bind(account)
        .execute(&h.db.db)
        .await?;
    outbox::register_endpoint(
        &h.db.db,
        h.tenant,
        "https://hooks.example.test",
        "env:UNUSED",
    )
    .await?;
    let owner = ProfileOwner {
        account_id: account.into(),
        node_id: "isolated-node".into(),
        owner_instance: "fixture".into(),
        cgroup_path: None,
        ttl_secs: 30,
    };
    let attempt = jobs::Attempt {
        id: AttemptId::new_v4(),
        number: 1,
        route_name: "agy".into(),
        resolved_effort: None,
        resolved_model: "gemini-4-hydrogen".into(),
    };
    let acquired = lease::acquire_job_and_account_lease(
        &h.db.db,
        &lease::AcquireLeaseParams {
            job: &job,
            profile: &owner,
            expected_job_generation: 0,
            attempt: &attempt,
            model_group: "gemini",
            scheduler: &Default::default(),
            failover: None,
        },
    )
    .await?;
    let fence = acquired.fence();
    let usage = Usage::default();
    let params = FinalizeParams {
        job_id: job.job_id,
        attempt_id: attempt.id,
        owner_instance: &owner.owner_instance,
        job_generation: acquired.job_generation,
        result: AttemptResult::Completed,
        model_group: "gemini",
        usage: &usage,
        cost_confirmed: false,
        duration_ms: None,
        result_sha256: None,
        reported_model: None,
        result_artifact_path: Some("/forbidden"),
        error_code: None,
        error_message: None,
        retry_after_secs: None,
    };
    let mut tx = h.db.db.begin().await?;
    sqlx::query("UPDATE account_leases SET expires_at=clock_timestamp()+interval '100 milliseconds' WHERE id=$1")
        .bind(acquired.lease_id.0).execute(&mut *tx).await?;
    let (published, done) = tokio::join!(
        lease::finalize_attempt_and_publish(&h.db.db, &fence, &params),
        async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            tx.commit().await
        }
    );
    done?;
    assert_eq!(published?, FinalizeOutcome::LeaseLost);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM webhook_outbox")
            .fetch_one(&h.db.db)
            .await?,
        0
    );
    assert!(
        jobs::get(&h.db.db, h.tenant, job.job_id)
            .await?
            .ok_or("job missing")?
            .result_artifact_path
            .is_none()
    );
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s08_local_fault_cancel_or_unknown_outcome_never_dispatches_paid() -> TestResult {
    let mut h = Harness::setup().await?;
    let paid = Upstream::start(|_, _| success("paid-model", "unexpected fallback")).await?;
    h.add_http("fallback_paid", "paid-model", paid.addr, true);
    h.bundle(ProviderKind::Agy)?;
    h.start().await?;
    h.require_sandbox(true).await?;
    h.active_account().await?;

    sqlx::raw_sql("CREATE FUNCTION fail_local_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.route_tier='cli' THEN RAISE EXCEPTION 'fixture injected fault'; END IF; RETURN NEW; END $$;
        CREATE TRIGGER fail_local_attempt BEFORE INSERT ON execution_attempts
        FOR EACH ROW EXECUTE FUNCTION fail_local_attempt();").execute(&h.db.db).await?;
    let fault = response_id(
        h.analyze("async", "fault.txt", b"storage fault".to_vec(), &[], None)
            .await?,
    )
    .await?;
    h.job(fault, "FAILED").await?;
    sqlx::query("DROP TRIGGER fail_local_attempt ON execution_attempts")
        .execute(&h.db.db)
        .await?;

    let cancel = response_id(
        h.analyze(
            "async",
            "cancel.txt",
            b"cancel".to_vec(),
            &[("instructions", "slow-test")],
            None,
        )
        .await?,
    )
    .await?;
    h.job(cancel, "RUNNING").await?;
    assert!(
        h.request(Method::POST, &format!("/v1/jobs/{cancel}/cancel"))
            .send()
            .await?
            .status()
            .is_success()
    );
    h.job(cancel, "CANCELLED").await?;

    let lost = response_id(
        h.analyze(
            "async",
            "lease.txt",
            b"lease".to_vec(),
            &[("instructions", "slow-test")],
            None,
        )
        .await?,
    )
    .await?;
    h.job(lost, "RUNNING").await?;
    wait_for_dispatch(&h, lost).await?;
    sqlx::query("UPDATE account_leases SET expires_at=clock_timestamp()-interval '1 second' WHERE job_id=$1")
        .bind(lost).execute(&h.db.db).await?;
    h.job(lost, "UNKNOWN_OUTCOME").await?;
    assert_eq!(paid.count(), 0);
    h.close().await
}

async fn wait_for_dispatch(h: &Harness, id: Uuid) -> TestResult {
    for _ in 0..200 {
        let dispatched:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM execution_attempts WHERE job_id=$1 AND dispatched_at IS NOT NULL)")
            .bind(id).fetch_one(&h.db.db).await?;
        if dispatched {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Err("attempt never dispatched".into())
}

fn preset(prompt: &str, audit: bool) -> Value {
    let mut body = json!({"title":"E2E preset","system_prompt":prompt,"preferred_models":{"agy":"gemini-4-hydrogen","codex":"gpt-6.1-sol"},
        "reasoning_effort":"high","max_reasoning_effort":"xhigh","sandbox_policy":"doc_read","allowed_tools":["view_file","grep_search"],
        "validators": if audit { json!([{"kind":"json_schema"}]) } else { json!([]) },
        "max_repair_turns":u8::from(audit)});
    if audit {
        // Both mock transports first emit a wrong line total. The generic validator
        // needs a concrete schema to distinguish it from the repaired response.
        body["default_json_schema"] = audit_schema();
    }
    body
}

fn audit_schema() -> Value {
    json!({
        "type": "object", "required": ["sections"],
        "properties": {"sections": {
            "type": "array", "minItems": 1,
            "items": {
                "type": "object", "required": ["lines"],
                "properties": {"lines": {
                    "type": "array", "minItems": 1,
                    "items": {
                        "type": "object", "required": ["recalculated_total"],
                        "properties": {"recalculated_total": {"const": "12000.00"}}
                    }
                }}
            }
        }}
    })
}

const SECTION: &str = "/Construction[1]/Object[1]/LocalEstimate[1]/Section[1]";
fn audit_output() -> Value {
    json!({"methodology_version":"421pr-2024","sections":[{"section_id":"1","title":"Earthworks","source_ref":SECTION,
        "overhead_total":"0.00","document_reported_section_total":"12000.00","recalculated_section_total":"12000.00","source_discrepancy":false,
        "lines":[{"position_no":"1","code":"01","name":"Excavation","unit":"m3","source_ref":format!("{SECTION}/Position[1]"),
            "qty":"10","unit_price":"1200.00","combined_coeff":"1","price_index":"1","document_reported_total":"12000.00",
            "recalculated_total":"12000.00","source_discrepancy":false,"variance_delta":"0.00"}]}],
        "summary":{"recalculated_subtotal":"12000.00","recalculated_vat":"2640.00","recalculated_grand_total":"14640.00",
            "document_reported_grand_total":"14640.00","source_discrepancy":false},"findings":[]})
}

#[test]
fn repair_preset_requires_validated_line_totals() -> TestResult {
    let body = preset("Repair fixture", true);
    let validator = CompiledJsonSchemaValidator::compile(&body["default_json_schema"])?;
    let mut result = audit_output();
    assert!(validator.validate(&result.to_string()).is_ok());
    result["sections"][0]["lines"][0]["recalculated_total"] = json!("99999.00");
    assert!(validator.validate(&result.to_string()).is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s09_cli_and_http_repair_publish_once_and_never_leak_unvalidated_text() -> TestResult {
    let mut h = Harness::setup().await?;
    let paid = Upstream::start(|call, _| {
        if call == 3 {
            return (StatusCode::UNAUTHORIZED, "repair connection refused").into_response();
        }
        let mut audit = audit_output();
        if call == 0 || call == 2 {
            audit["sections"][0]["lines"][0]["recalculated_total"] = json!("99999.00");
        }
        success("audit-paid", &audit.to_string())
    })
    .await?;
    let forbidden = Upstream::start(|_, _| success("secondary-paid", "forbidden")).await?;
    h.add_http("fallback_audit", "audit-paid", paid.addr, true);
    h.add_http("fallback_secondary", "secondary-paid", forbidden.addr, true);
    h.bundle(ProviderKind::Agy)?;
    h.start().await?;
    h.require_sandbox(true).await?;
    let account = h.active_account().await?;
    let created = h
        .admin(Method::POST, "/admin/api/presets/audit/versions")
        .json(&preset("Audit the estimate", true))
        .send()
        .await?;
    assert_eq!(created.status(), StatusCode::CREATED);
    for (instruction, expect_result) in [("repair-audit", true), ("repair-fails", false)] {
        let stream = h
            .analyze(
                "sse",
                "estimate.xml",
                GGE.as_bytes().to_vec(),
                &[("preset", "audit"), ("instructions", instruction)],
                None,
            )
            .await?;
        assert_eq!(stream.headers()["cache-control"], "no-cache, no-transform");
        assert_eq!(stream.headers()["x-accel-buffering"], "no");
        let body = stream.text().await?;
        assert!(body.contains("event: progress"));
        assert_eq!(
            body.matches("event: result").count(),
            usize::from(expect_result),
            "{body}"
        );
        assert_eq!(
            body.matches("event: error").count(),
            usize::from(!expect_result),
            "{body}"
        );
        assert!(!body.contains("99999.00"));
    }
    assert_eq!(paid.count(), 0);
    let calls: i64 = sqlx::query_scalar("SELECT count(*) FROM attempt_usage_log")
        .fetch_one(&h.db.db)
        .await?;
    assert_eq!(calls, 4);
    sqlx::query("UPDATE cli_accounts SET status='DISABLED' WHERE id=$1")
        .bind(account)
        .execute(&h.db.db)
        .await?;
    let stream = h
        .analyze(
            "sse",
            "estimate.xml",
            GGE.as_bytes().to_vec(),
            &[("preset", "audit")],
            None,
        )
        .await?;
    let body = stream.text().await?;
    assert_eq!(body.matches("event: result").count(), 1, "{body}");
    assert!(!body.contains("99999.00"));
    assert_eq!(paid.count(), 2);
    assert_eq!(forbidden.count(), 0);
    let metered: Vec<(i32, bool)> = sqlx::query_as(
        "SELECT a.call_index,a.is_repair FROM execution_attempts a JOIN attempt_usage_log u
        ON a.id=u.attempt_id WHERE a.route_name='fallback_audit' ORDER BY a.call_index",
    )
    .fetch_all(&h.db.db)
    .await?;
    assert_eq!(metered, vec![(0, false), (1, true)]);
    let failed = h
        .analyze(
            "sse",
            "estimate.xml",
            GGE.as_bytes().to_vec(),
            &[("preset", "audit")],
            None,
        )
        .await?;
    let body = failed.text().await?;
    assert_eq!(body.matches("event: error").count(), 1);
    assert_eq!(body.matches("event: result").count(), 0);
    assert!(!body.contains("99999.00"));
    assert_eq!(paid.count(), 4);
    assert_eq!(forbidden.count(), 0);

    let metrics = h
        .client
        .get(h.url("/metrics"))
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    for metric in [
        "agenthub_queue_wait_samples 4",
        // Both HTTP jobs resolved to this route, including the one whose repair failed.
        "agenthub_jobs_by_route{route=\"fallback_audit\"} 2",
        "agenthub_physical_attempts{tier=\"http_fallback\",status=\"SUCCEEDED\",repair=\"true\"} 1",
        "agenthub_repair_outcomes{tier=\"cli\",status=\"SUCCEEDED\"} 1",
    ] {
        assert!(
            metrics.lines().any(|line| line == metric),
            "{metric} missing from {metrics}"
        );
    }
    for metric in [
        "agenthub_queue_wait_seconds{statistic=\"p95\"} ",
        "agenthub_fallback_cost_usd ",
        "agenthub_leases_reclaimed_total ",
    ] {
        assert!(metrics.contains(metric), "{metric} missing from {metrics}");
    }
    assert!(!metrics.contains(&h.tenant.to_string()));

    h.close().await
}

#[cfg(feature = "pack-document-analysis")]
#[test]
fn s10_workbook_normalization_and_schema_validation() -> TestResult {
    let mut archive = zip::ZipWriter::new(Cursor::new(Vec::new()));
    for (name, data) in [
        (
            "xl/workbook.xml",
            r#"<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets><sheet name="Sheet1" sheetId="1" r:id="rId1"/></sheets></workbook>"#,
        ),
        (
            "xl/_rels/workbook.xml.rels",
            r#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/></Relationships>"#,
        ),
        (
            "_rels/.rels",
            r#"<Relationships><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/></Relationships>"#,
        ),
        (
            "xl/worksheets/sheet1.xml",
            include_str!("support/estimate_worksheet.xml"),
        ),
    ] {
        archive.start_file(name, zip::write::SimpleFileOptions::default())?;
        archive.write_all(data.as_bytes())?;
    }
    let bytes = archive.finish()?.into_inner();
    let artifacts = agenthub_pack_document_analysis::workbook_normalizer::normalize_workbook(
        &bytes,
        &Default::default(),
    )?;
    assert_eq!(artifacts.workbook_summary.sheets.len(), 1);
    assert!(!artifacts.sheets.is_empty());

    let schema = json!({
        "type": "object",
        "required": ["items"],
        "additionalProperties": false,
        "properties": {
            "items": {
                "type": "array",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "required": ["qty", "unit_price"],
                    "properties": {
                        "qty": {"type": "string", "pattern": "^-?[0-9]{1,15}(\\.[0-9]{1,7})?$"},
                        "unit_price": {"type": "string", "pattern": "^-?[0-9]{1,15}(\\.[0-9]{1,7})?$"}
                    }
                }
            }
        }
    });
    let validator = CompiledJsonSchemaValidator::compile(&schema)?;
    assert!(
        validator
            .validate(&json!({"items": [{"qty": "10", "unit_price": "1200.00"}]}).to_string())
            .is_ok()
    );
    let diags = validator
        .validate(
            &json!({"items": [{"qty": "79228162514264337593543950336", "unit_price": "1.00"}]})
                .to_string(),
        )
        .err()
        .ok_or("overlong number rejected")?;
    assert!(diags.iter().any(|d| d.json_pointer == "/items/0/qty"));
    Ok(())
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s11_oauth_callback_rejects_host_port_state_redirect_and_replay() -> TestResult {
    let mut h = Harness::setup().await?;
    h.bundle(ProviderKind::Codex)?;
    h.start().await?;
    let account = h.account("codex").await?;
    let session: Value = h
        .admin(
            Method::POST,
            &format!("/admin/api/accounts/{account}/activate"),
        )
        .json(&json!({"flow_type":"loopback_relay"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let id = session["session_id"].as_str().ok_or("missing session")?;
    wait_for_auth(&h, id).await?;
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = calls.clone();
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 1455)).await?;
    let mock = tokio::spawn(async move {
        let redirects = seen.clone();
        let router = axum::Router::new()
            .route(
                "/auth/callback",
                axum::routing::get(move || {
                    seen.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    async {
                        (
                            StatusCode::FOUND,
                            [("location", "http://127.0.0.1:1455/unexpected")],
                        )
                    }
                }),
            )
            .route(
                "/unexpected",
                axum::routing::get(move || {
                    redirects.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                    async { StatusCode::NO_CONTENT }
                }),
            );
        let _ = axum::serve(listener, router).await;
    });
    for url in [
        "http://169.254.169.254:1455/auth/callback?state=e2e-state&code=oauth-log-canary",
        "http://localhost:1457/auth/callback?state=e2e-state&code=oauth-log-canary",
        "http://localhost:1455/auth/callback?state=wrong&code=oauth-log-canary",
    ] {
        let response = h
            .admin(Method::POST, &format!("/admin/api/auth/{id}/callback"))
            .json(&json!({"pasted_url":url}))
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(calls.load(std::sync::atomic::Ordering::Acquire), 0);
    let good_url = "http://localhost:1455/auth/callback?state=e2e-state&code=oauth-log-canary";
    for _ in 0..2 {
        let response = h
            .admin(Method::POST, &format!("/admin/api/auth/{id}/callback"))
            .json(&json!({"pasted_url":good_url}))
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(calls.load(std::sync::atomic::Ordering::Acquire), 1);
    assert!(!h.logs()?.contains("oauth-log-canary"));
    mock.abort();
    h.close().await
}

async fn wait_for_auth(h: &Harness, id: &str) -> TestResult {
    for _ in 0..200 {
        let session: Value = h
            .admin(Method::GET, &format!("/admin/api/auth/{id}"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        match session["state"].as_str() {
            Some("WAITING_USER") => return Ok(()),
            Some("FAILED" | "CANCELLED" | "EXPIRED") => {
                return Err(format!("login terminated: {session}").into());
            }
            _ => tokio::time::sleep(Duration::from_millis(30)).await,
        }
    }
    Err("login did not publish challenge".into())
}

#[tokio::test]
async fn s12_production_ssrf_guard_blocks_ip_literals_private_dns_and_default_deny() -> TestResult {
    let allow = vec!["example.test".to_owned(), "localhost".to_owned()];
    let allow_cfg = agenthub_core::config::WebhookConfig {
        allowed_host_suffixes: allow.clone(),
        request_timeout_secs: 2,
        ..agenthub_core::config::WebhookConfig::default()
    };
    let empty_cfg = agenthub_core::config::WebhookConfig::default();
    for host in [
        "127.0.0.1",
        "169.254.169.254",
        "10.0.0.1",
        "[::ffff:127.0.0.1]",
        "notexample.test",
        "hooks.example.test.evil.test",
    ] {
        assert!(validate_url(&format!("https://{host}/callback"), &allow_cfg).is_err());
    }
    for host in [
        "127.0.0.1",
        "169.254.169.254",
        "10.0.0.1",
        "::ffff:127.0.0.1",
        "fe80::1",
        "100.64.0.1",
        "fc00::42",
        "::",
    ] {
        assert!(!public_ip(host.parse()?));
    }
    assert!(public_ip("8.8.8.8".parse()?));
    assert!(validate_url("https://hooks.example.test/callback", &empty_cfg).is_err());
    assert!(validate_url("https://hooks.example.test/callback", &allow_cfg).is_ok());
    let transport = HttpsTransport::new(allow_cfg)?;
    for uri in [
        "https://localhost/callback",
        "https://[::ffff:127.0.0.1]/callback",
    ] {
        assert_eq!(
            transport.send(uri, "unused", vec![]).await,
            Err(DeliveryError::Blocked)
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires TEST_AGENTHUB_WEBHOOK_REDIRECT_URL"]
async fn s12_production_https_transport_rejects_redirect_response() -> TestResult {
    let url = std::env::var("TEST_AGENTHUB_WEBHOOK_REDIRECT_URL")?;
    let parsed = url::Url::parse(&url)?;
    let host = parsed
        .domain()
        .ok_or("redirect fixture must have a public DNS name")?;
    let transport = HttpsTransport::new(agenthub_core::config::WebhookConfig {
        allowed_host_suffixes: vec![host.into()],
        request_timeout_secs: 10,
        ..agenthub_core::config::WebhookConfig::default()
    })?;
    assert_eq!(
        transport
            .send(&url, "t=0,v1=fixture", br#"{}"#.to_vec())
            .await,
        Err(DeliveryError::Redirect)
    );
    Ok(())
}

#[derive(Default)]
struct WebhookSink {
    deliveries: Mutex<Vec<(String, String, Vec<u8>)>>,
}
#[async_trait]
impl WebhookTransport for WebhookSink {
    async fn send(
        &self,
        url: &str,
        signature: &str,
        body: Vec<u8>,
    ) -> Result<StatusCode, DeliveryError> {
        self.deliveries
            .lock()
            .map_err(|_| DeliveryError::Network)?
            .push((url.into(), signature.into(), body));
        if url.ends_with("/redirect") {
            Err(DeliveryError::Redirect)
        } else {
            Ok(StatusCode::NO_CONTENT)
        }
    }
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s12_fenced_outbox_delivers_signed_connection_events_to_two_endpoints() -> TestResult {
    let mut h = Harness::setup().await?;
    h.start().await?;
    for url in [
        "https://127.0.0.1",
        "https://localhost",
        "https://off-allowlist.invalid",
    ] {
        let response = h
            .request(Method::POST, "/v1/webhooks")
            .json(&json!({"url":url}))
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let response = h
        .request(Method::POST, "/v1/webhooks")
        .json(&json!({"url":"https://example.test","signing_secret_ref":"file:/etc/passwd"}))
        .send()
        .await?;
    assert!(response.status().is_client_error());
    // A committed enqueue wakes the server via LISTEN/NOTIFY regardless of its poll
    // interval. Only the two competing workers below should claim these deliveries.
    assert!(h.stop(Signal::SIGTERM).await?.success());
    let secret = h.root.path().join("webhook-secret");
    let key = "a".repeat(64);
    std::fs::write(&secret, &key)?;
    let reference = format!("file:{}", secret.display());
    for (url, connection) in [
        ("https://a.example.test/receiver", "alpha"),
        ("https://b.example.test/receiver", "beta"),
    ] {
        outbox::register_bound_endpoint(&h.db.db, h.tenant, url, &key, connection).await?;
    }
    outbox::register_endpoint(
        &h.db.db,
        h.tenant,
        "https://c.example.test/redirect",
        &reference,
    )
    .await?;
    let outside = TenantId::new_v4();
    outbox::register_endpoint(
        &h.db.db,
        outside,
        "https://outside.example.test/receiver",
        &reference,
    )
    .await?;
    let job = context(h.tenant);
    jobs::create_job_idempotent(
        &h.db.db,
        &job,
        "digest",
        "fixture-other-node",
        "/fixture",
        4,
    )
    .await?;
    assert_eq!(
        jobs::request_cancel(&h.db.db, h.tenant, job.job_id).await?,
        jobs::CancelOutcome::Cancelled
    );
    let pending: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM webhook_outbox WHERE job_id=$1 AND status='PENDING' AND attempts=0",
    )
    .bind(job.job_id.0)
    .fetch_one(&h.db.db)
    .await?;
    assert_eq!(pending, 3);
    // Exercise redelivery after a transient failure, including a legacy registration.
    let first = outbox::claim_pending_batch(&h.db.db, 3, "first", 30).await?;
    assert_eq!(first.len(), 3);
    for delivery in &first {
        assert!(
            outbox::finish_delivery(
                &h.db.db,
                delivery,
                outbox::DeliveryResult::Retry {
                    delay_secs: 0,
                    http_status: Some(503),
                    error: "fixture_unavailable",
                }
            )
            .await?
        );
    }
    let transport = Arc::new(WebhookSink::default());
    let worker = WebhookOutboxWorker {
        db: h.db.db.clone(),
        config: h.config.webhooks.clone(),
        transport: transport.clone(),
    };
    let (one, two) = tokio::join!(worker.deliver_batch(), worker.deliver_batch());
    one?;
    two?;
    let deliveries = transport
        .deliveries
        .lock()
        .map_err(|_| "webhook lock poisoned")?
        .clone();
    assert_eq!(deliveries.len(), 3);
    for (url, signature, body) in deliveries {
        assert!(!url.contains("outside"));
        let value: Value = serde_json::from_slice(&body)?;
        assert_eq!(value.as_object().ok_or("invalid webhook payload")?.len(), 4);
        let expected = match url.as_str() {
            "https://a.example.test/receiver" => "alpha",
            "https://b.example.test/receiver" => "beta",
            "https://c.example.test/redirect" => "default",
            _ => return Err("unregistered endpoint".into()),
        };
        let original = first
            .iter()
            .find(|row| row.url == url)
            .ok_or("lost endpoint")?;
        assert_eq!(value["event_id"], original.event_id.to_string());
        assert_eq!(original.connection_id, expected);
        assert_eq!(value["connection_id"], expected);
        assert_eq!(value["status"], "CANCELLED");
        assert_eq!(value["job_id"], job.job_id.to_string());
        let (timestamp, sig) = signature
            .strip_prefix("t=")
            .and_then(|value| value.split_once(",v1="))
            .ok_or("bad webhook signature")?;
        let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes())?;
        mac.update(format!("{timestamp}.").as_bytes());
        mac.update(&body);
        mac.verify_slice(&hex::decode(sig)?)?;
    }
    let delivered: i64 =
        sqlx::query_scalar("SELECT count(*) FROM webhook_outbox WHERE status='DELIVERED'")
            .fetch_one(&h.db.db)
            .await?;
    let dead: i64 =
        sqlx::query_scalar("SELECT count(*) FROM webhook_outbox WHERE status='DEAD_LETTER'")
            .fetch_one(&h.db.db)
            .await?;
    assert_eq!((delivered, dead), (2, 1));
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s13_ws_binds_mtls_dn_origin_ticket_and_exclusive_pty() -> TestResult {
    let h = agy_harness().await?;
    let id = h.account("agy").await?;
    let response = h
        .client
        .post(h.url(&format!("/admin/api/accounts/{id}/activate")))
        .header("x-admin-client-verify", "SUCCESS")
        .json(&json!({"flow_type":"pty_code_paste"}))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let opened: Value = h
        .admin(Method::POST, &format!("/admin/api/accounts/{id}/activate"))
        .json(&json!({"flow_type":"pty_code_paste"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let session = opened["session_id"]
        .as_str()
        .ok_or("missing auth session")?;
    let ticket = issue(&h, session).await?;
    for (origin, verify, dn, status) in [
        ("https://evil.test", true, ADMIN_DN, 403),
        ("https://admin.agenthub.internal", false, ADMIN_DN, 401),
        ("https://admin.agenthub.internal", true, "CN=other", 409),
    ] {
        let request = ws_request(&h, &ticket, origin, verify, dn)?;
        assert!(
            matches!(tokio_tungstenite::connect_async(request).await,Err(WsError::Http(r)) if r.status().as_u16()==status)
        );
    }
    let request = ws_request(
        &h,
        &ticket,
        "https://admin.agenthub.internal",
        true,
        ADMIN_DN,
    )?;
    let (mut first, response) = tokio_tungstenite::connect_async(request).await?;
    assert_eq!(response.status().as_u16(), 101);
    let replay = ws_request(
        &h,
        &ticket,
        "https://admin.agenthub.internal",
        true,
        ADMIN_DN,
    )?;
    assert!(
        matches!(tokio_tungstenite::connect_async(replay).await,Err(WsError::Http(r)) if r.status().as_u16()==409)
    );
    let ticket = issue(&h, session).await?;
    let second = ws_request(
        &h,
        &ticket,
        "https://admin.agenthub.internal",
        true,
        ADMIN_DN,
    )?;
    assert!(
        matches!(tokio_tungstenite::connect_async(second).await,Err(WsError::Http(r)) if r.status().as_u16()==409)
    );
    let canary = "oauth-pty-message-e2e-canary";
    wait_for_auth(&h, session).await?;
    first
        .send(tokio_tungstenite::tungstenite::Message::Text(
            format!("{canary}\n").into(),
        ))
        .await?;
    tokio::time::timeout(Duration::from_secs(3), async {
        let mut echoed = Vec::new();
        while let Some(frame) = first.next().await {
            echoed.extend(frame?.into_data());
            if String::from_utf8_lossy(&echoed).contains(canary) {
                return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(());
            }
        }
        Err("PTY did not echo the test input".into())
    })
    .await??;
    first.close(None).await?;
    assert!(!h.logs()?.contains(canary), "PTY bytes in server tracing");
    h.close().await
}
async fn issue(h: &Harness, session: &str) -> TestResult<String> {
    let value: Value = h
        .admin(
            Method::POST,
            &format!("/admin/api/auth/{session}/ws-ticket"),
        )
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    Ok(value["ws_url"].as_str().ok_or("missing ws_url")?.to_owned())
}
fn ws_request(
    h: &Harness,
    path: &str,
    origin: &str,
    verify: bool,
    dn: &str,
) -> TestResult<tokio_tungstenite::tungstenite::http::Request<()>> {
    let mut request = format!("ws://{}{path}", h.config.server.bind_addr).into_client_request()?;
    let headers = request.headers_mut();
    headers.insert("origin", origin.parse()?);
    headers.insert("x-admin-client-dn", dn.parse()?);
    if verify {
        headers.insert("x-admin-client-verify", "SUCCESS".parse()?);
    }
    Ok(request)
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s14_trace_filters_out_json_plain_text_and_bearer_canaries() -> TestResult {
    let mut h = Harness::setup().await?;
    let upstream = Upstream::start(|call, body| {
        assert!(body.to_string().contains("private-document-canary"));
        if call == 0 {
            (
                StatusCode::UNAUTHORIZED,
                axum::Json(json!({"error":{"message":"private-document-canary"}})),
            )
                .into_response()
        } else {
            (
                StatusCode::UNAUTHORIZED,
                "plain text private-document-canary",
            )
                .into_response()
        }
    })
    .await?;
    h.add_http("fallback_private", "mock-private", upstream.addr, true);
    h.start().await?;
    for _ in 0..2 {
        let response = h
            .request(Method::POST, "/v1/chat/completions")
            .json(&json!({
                "model":"pool/auto","messages":[{"role":"user","content":"private-document-canary"}]
            }))
            .send()
            .await?;
        assert!(!response.status().is_success());
    }
    assert_eq!(upstream.count(), 2);
    let logs = h.logs()?;
    for canary in [
        "private-document-canary",
        "client-secret-e2e-canary",
        "upstream-bearer-canary",
        support::ADMIN_TOKEN,
    ] {
        assert!(
            !logs.contains(canary),
            "sensitive material in tracing output"
        );
    }
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s15_sigterm_cancels_active_tree_and_releases_slot() -> TestResult {
    let mut h = agy_harness().await?;
    h.active_account().await?;
    let id = response_id(
        h.analyze(
            "async",
            "slow.txt",
            b"slow".to_vec(),
            &[("instructions", "slow-test")],
            None,
        )
        .await?,
    )
    .await?;
    h.job(id, "RUNNING").await?;
    wait_for_dispatch(&h, id).await?;
    let (group, pgid, start_ticks): (Option<String>, Option<i32>, Option<i64>) = sqlx::query_as(
        "SELECT cgroup_path,process_pgid,process_start_ticks FROM account_leases WHERE job_id=$1",
    )
    .bind(id)
    .fetch_one(&h.db.db)
    .await?;
    h.signal(Signal::SIGTERM)?;
    let mut ready_unavailable = false;
    for _ in 0..100 {
        match h.client.get(h.url("/readyz")).send().await {
            Ok(response) if response.status() == StatusCode::SERVICE_UNAVAILABLE => {
                let body: Value = response.json().await?;
                assert_eq!(body["shutting_down"], true);
                ready_unavailable = true;
                break;
            }
            Ok(_) => tokio::time::sleep(Duration::from_millis(5)).await,
            Err(_) => break,
        }
    }
    assert!(ready_unavailable, "readiness never published drain state");
    let mut child = h.child.take().ok_or("missing child")?;
    assert!(
        tokio::time::timeout(Duration::from_secs(15), child.wait())
            .await??
            .success()
    );
    let (status, leases): (String, i64) = sqlx::query_as(
        "SELECT j.status,(SELECT count(*) FROM account_leases WHERE job_id=j.id
        AND state IN ('ACTIVE','RECLAIMING')) FROM execution_jobs j WHERE j.id=$1",
    )
    .bind(id)
    .fetch_one(&h.db.db)
    .await?;
    assert_eq!((status.as_str(), leases), ("CANCELLED", 0));
    if let Some(group) = group {
        assert!(
            !Path::new(&group).exists(),
            "attempt cgroup survived shutdown"
        );
    }
    if let Some((pgid, start_ticks)) = pgid.zip(start_ticks) {
        assert!(agenthub_sandbox::ProcessIdentity { pgid, start_ticks }.stopped()?);
    }
    assert_eq!(std::fs::read_dir(&h.config.storage.runtime_dir)?.count(), 0);
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s16_two_dispatchers_can_only_commit_one_physical_claim() -> TestResult {
    let h = agy_harness().await?;
    use agenthub_core::{
        config::CgroupMode,
        pamws::AccountCandidate,
        preset_compiler::{PresetCompiler, TenantContext},
    };
    use agenthub_runners::{
        CliSandbox,
        http_context::HttpFallbackContextBuilder,
        journal::JobDatabase,
        orchestrator::Orchestrator,
        pool_tier::{CliRoute, PoolTierProvider},
        repair::ValidationRepairExecutor,
    };
    use agenthub_sandbox::{AttemptDirs, CgroupManager, CliBundleMount};
    use embacle::types::{ChatMessage, ChatRequest};
    use tokio_util::sync::CancellationToken;

    let a = h.active_account().await?;
    let b = h.active_account().await?;
    let node = &h.config.server.node_id;
    let mut job = context(h.tenant);
    // Keep the HTTP dispatcher away from this row while both CLI contenders race.
    let fixture_node = "fixture-dual-dispatch";
    sqlx::query("UPDATE cli_accounts SET node_id=$1 WHERE node_id=$2")
        .bind(fixture_node)
        .bind(node)
        .execute(&h.db.db)
        .await?;
    job.snapshot_dir = h.root.path().join("fixture-snapshot");
    std::fs::create_dir(&job.snapshot_dir)?;
    std::fs::write(job.snapshot_dir.join("manifest.json"), r#"{"files":[]}"#)?;
    let instruction = "count-provider-dispatch";
    let overrides = json!({"instructions": instruction});
    let preset = agenthub_db::presets::get(&h.db.db, "code-architect", None)
        .await?
        .ok_or("seed preset unavailable")?;
    let mut preset = preset;
    preset.sandbox_policy = SandboxPolicy::DocRead;
    preset
        .preferred_models
        .insert(ProviderKind::Agy, "gemini-4-hydrogen".into());
    preset.allowed_tools = vec!["view_file".into()];
    preset.mcp_servers = json!({});
    let ctx = TenantContext {
        routing_policy: job.routing_policy.clone(),
        project_instructions: String::new(),
    };
    let account = agenthub_db::accounts::get(&h.db.db, a.into()).await?;
    let compiled = PresetCompiler::compile(&account, &preset, &ctx, &overrides, 60)?;
    for (path, bytes) in &compiled.files_to_stage {
        let path = job.snapshot_dir.join(path);
        std::fs::create_dir_all(path.parent().ok_or("missing artifact parent")?)?;
        std::fs::write(path, bytes)?;
    }

    jobs::create_job_idempotent(
        &h.db.db,
        &job,
        "fixture-digest",
        fixture_node,
        "/fixture",
        4,
    )
    .await?;
    let job = Arc::new(job);
    let config = h
        .config
        .cli_bundles
        .get(&ProviderKind::Agy)
        .ok_or("missing mock bundle")?;
    let mut contenders = Vec::new();
    let mut directories = Vec::new();
    for id in [a, b] {
        let account = agenthub_db::accounts::get(&h.db.db, id.into()).await?;
        let candidate = AccountCandidate {
            account_id: account.account_id,
            is_active: true,
            is_allowed: true,
            cooldown_until: None,
            has_free_slot: true,
            owns_warm_lease_for_job: false,
            window_5h: QuotaWindowState::Unknown,
            window_7d: QuotaWindowState::Unknown,
            last_dispatched_at: None,
        };
        let dirs = AttemptDirs::new(&h.config.storage.runtime_dir, id)?;
        let sandbox = CliSandbox {
            bwrap_bin: h.config.sandbox.bwrap_bin.clone(),
            bundle: CliBundleMount {
                host_bundle_dir: config.bundle_dir.clone(),
                entrypoint_rel: config.entrypoint_rel.clone(),
            },
            host_binary: None,
            packs: Vec::new(),
            ephemeral_home: dirs.ephemeral_home.clone(),
            out_dir: dirs.out_dir.clone(),
            uid: nix::unistd::getuid().as_raw(),
            scratch_size_bytes: h.config.sandbox.scratch_tmpfs_bytes,
            cgroups: CgroupManager::with_mode(
                h.config.sandbox.cgroup_root.clone(),
                CgroupMode::FallbackPgroup,
            )?,
            leaf: None,
            termination_grace: Duration::from_millis(50),
            max_result_artifact_bytes: h.config.sandbox.max_result_artifact_bytes,
        };
        let route = Arc::new(CliRoute {
            name: "agy",
            quota_scope_id: account.quota_scope_id.clone(),
            model_group: "gemini".into(),
            preset: PresetCompiler::compile(&account, &preset, &ctx, &overrides, 60)?,
            sandbox,
            account,
            candidate,
            warm: false,
        });
        let database = Arc::new(JobDatabase::new(
            h.db.db.clone(),
            job.clone(),
            fixture_node.into(),
            id.to_string(),
            0,
            1,
            h.config.storage.results_dir.clone(),
        ));
        let repair = Arc::new(
            ValidationRepairExecutor::new(job.clone(), None, Default::default())
                .with_database(database)?,
        );
        let cli = PoolTierProvider::new(
            repair.clone(),
            vec![route],
            h.config.scheduler.clone(),
            30,
            CancellationToken::new(),
        )?;
        contenders.push(Orchestrator::new(
            repair,
            Some(cli),
            &[],
            Arc::new(HttpFallbackContextBuilder {
                compiled_system_prompt: String::new(),
                base_contains_task: true,
            }),
        )?);
        directories.push(dirs);
    }
    let request = ChatRequest::new(vec![ChatMessage::user(instruction)]);
    let (one, two) = tokio::join!(
        contenders[0].execute(&request),
        contenders[1].execute(&request)
    );
    assert_eq!(
        usize::from(one.is_ok()) + usize::from(two.is_ok()),
        1,
        "{one:?} {two:?}"
    );
    let calls = directories
        .iter()
        .map(|dirs| {
            let path = dirs.out_dir.join("provider-calls");
            match std::fs::read_to_string(path) {
                Ok(calls) => Ok(calls.lines().count()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
                Err(error) => Err(error),
            }
        })
        .sum::<std::io::Result<usize>>()?;
    assert_eq!(calls, 1, "mock provider must physically execute once");
    let counts: (i64, i64, i64) = sqlx::query_as("SELECT (SELECT count(*) FROM execution_attempts),
        (SELECT count(*) FROM account_leases),(SELECT count(*) FROM execution_attempts WHERE dispatched_at IS NOT NULL)")
        .fetch_one(&h.db.db).await?;
    assert_eq!(counts, (1, 1, 1));
    drop(directories);
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s17_durable_accepted_job_replays_across_restart_and_preset_versions() -> TestResult {
    let mut h = agy_harness().await?;
    h.active_account().await?;
    let initial = preset("Immutable initial instructions", false);
    let path = "/admin/api/presets/restart-job/versions";
    let created = h.admin(Method::POST, path).json(&initial).send().await?;
    assert_eq!(created.status(), StatusCode::CREATED);

    sqlx::query("UPDATE api_clients SET max_concurrent_jobs=1")
        .execute(&h.db.db)
        .await?;
    sqlx::raw_sql("CREATE FUNCTION hold_queue() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF NEW.status='INGESTING' THEN RAISE EXCEPTION 'fixture holds queue'; END IF; RETURN NEW; END $$;
        CREATE TRIGGER hold_queue BEFORE UPDATE ON execution_jobs FOR EACH ROW EXECUTE FUNCTION hold_queue();")
        .execute(&h.db.db).await?;
    let fields = [("preset", "restart-job"), ("instructions", "Durable input")];
    let doc = b"restart-content".to_vec();
    let id = response_id(
        h.analyze(
            "async",
            "restart.txt",
            doc.clone(),
            &fields,
            Some("stable-key"),
        )
        .await?,
    )
    .await?;
    h.job(id, "QUEUED").await?;
    let root = h.config.storage.uploads_dir.join(id.to_string());
    let bytes = std::fs::read(root.join("request_manifest.json"))?;
    let manifest: Value = serde_json::from_slice(&bytes)?;
    let schema: Value = serde_json::from_str(include_str!(
        "../../../config/schemas/request_manifest.v1.schema.json"
    ))?;
    assert!(
        jsonschema::options()
            .should_validate_formats(true)
            .build(&schema)?
            .is_valid(&manifest)
    );
    assert_eq!(manifest["preset_version"], 1);
    assert!(
        root.join(
            manifest["uploaded_files"][0]["server_rel_path"]
                .as_str()
                .ok_or("missing file")?
        )
        .is_file()
    );

    let other_key = add_client(&h.db.db, h.tenant, true, &["documents:analyze"]).await?;
    sqlx::query("UPDATE api_clients SET max_concurrent_jobs=1")
        .execute(&h.db.db)
        .await?;
    let retry = response_id(
        h.client
            .post(h.url("/v1/documents/analyze"))
            .bearer_auth(other_key)
            .header("idempotency-key", "stable-key")
            .multipart(support::form("async", "restart.txt", doc.clone(), &fields))
            .send()
            .await?,
    )
    .await?;
    assert_eq!(retry, id);
    let conflict = h
        .analyze(
            "async",
            "restart.txt",
            b"different bytes".to_vec(),
            &fields,
            Some("stable-key"),
        )
        .await?;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert_eq!(std::fs::read_dir(&h.config.storage.uploads_dir)?.count(), 1);
    let changed = h
        .admin(Method::POST, path)
        .json(&preset("New mutable display text", false))
        .send()
        .await?;
    assert_eq!(changed.status(), StatusCode::CREATED);

    assert!(!h.stop(Signal::SIGKILL).await?.success());
    sqlx::query("DROP TRIGGER hold_queue ON execution_jobs")
        .execute(&h.db.db)
        .await?;
    h.start().await?;
    h.job(id, "COMPLETED").await?;
    let retry = response_id(
        h.analyze("async", "restart.txt", doc, &fields, Some("stable-key"))
            .await?,
    )
    .await?;
    assert_eq!(retry, id);
    let result_path = format!("/v1/jobs/{id}/result");
    let value: Value = h
        .request(Method::GET, &result_path)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(value["output"]["files"], json!(["restart-content"]));
    let raw = value["raw_output"].as_str().ok_or("missing raw output")?;
    let receipt = jobs::load_terminal_receipt(&h.db.db, h.tenant, id.into())
        .await?
        .ok_or("missing terminal receipt")?;
    assert_eq!(serde_json::from_str::<Value>(raw)?, value["output"]);
    assert_eq!(
        receipt["result_sha256"],
        format!("{:x}", Sha256::digest(raw.as_bytes()))
    );
    let marker = value["output"]["agent"].as_str().ok_or("missing agent")?;
    assert!(marker.contains("Immutable initial instructions"));
    assert!(!marker.contains("New mutable display text"));

    let (attempt_id,lease_id,owner,generation,lease_generation):(Uuid,Uuid,String,i64,i64)=sqlx::query_as(
        "SELECT a.id,a.lease_id,j.owner_instance,j.job_generation,l.generation FROM execution_attempts a
        JOIN execution_jobs j ON a.job_id=j.id JOIN account_leases l ON a.lease_id=l.id WHERE j.id=$1"
    ).bind(id).fetch_one(&h.db.db).await?;
    let params = FinalizeParams {
        job_id: id.into(),
        attempt_id: attempt_id.into(),
        owner_instance: &owner,
        job_generation: generation,
        result: AttemptResult::Completed,
        model_group: "gemini",
        usage: &Usage::default(),
        cost_confirmed: false,
        duration_ms: None,
        result_sha256: None,
        reported_model: None,
        result_artifact_path: None,
        error_code: None,
        error_message: None,
        retry_after_secs: None,
    };
    let fence = lease::LeaseFence {
        lease_id: lease_id.into(),
        owner_instance: owner.clone(),
        generation: lease_generation,
    };
    assert_eq!(
        lease::finalize_attempt_and_publish(&h.db.db, &fence, &params).await?,
        FinalizeOutcome::AlreadyPublished
    );
    sqlx::query(
        "UPDATE execution_jobs SET finished_at=clock_timestamp()-interval '2 days' WHERE id=$1",
    )
    .bind(id)
    .execute(&h.db.db)
    .await?;
    assert!(h.stop(Signal::SIGTERM).await?.success());
    h.start().await?;
    let mut gone = false;
    for _ in 0..100 {
        if h.request(Method::GET, &result_path).send().await?.status() == StatusCode::GONE {
            gone = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(gone, "retention cleaner did not expire the result");
    assert!(!h.config.storage.results_dir.join(id.to_string()).exists());
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s18_http_fallbacks_use_distinct_keys_and_block_unpriced_models() -> TestResult {
    let mut h = Harness::setup().await?;
    let deepseek = Upstream::start(|_, _| {
        (
            StatusCode::TOO_MANY_REQUESTS,
            [("retry-after", "60")],
            "quota",
        )
            .into_response()
    })
    .await?;
    let openrouter = Upstream::start(|_, body| {
        if body["model"] == "e2e-openrouter" {
            success("e2e-openrouter", "fallback succeeded")
        } else {
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    })
    .await?;
    h.add_http("fallback_deepseek", "e2e-deepseek", deepseek.addr, true);
    h.add_http(
        "fallback_openrouter",
        "e2e-openrouter",
        openrouter.addr,
        true,
    );
    h.add_http("fallback_unpriced", "e2e-unpriced", openrouter.addr, false);
    h.start().await?;
    let response=h.request(Method::POST,"/v1/chat/completions").json(&json!({
        "model":"pool/auto","messages":[{"role":"user","content":"route selection"}],"max_tokens":32
    })).send().await?;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await?;
    assert_eq!(
        body["choices"][0]["message"]["content"],
        "fallback succeeded"
    );
    assert_eq!((deepseek.count(), openrouter.count()), (1, 1));
    let routes: Vec<String> =
        sqlx::query_scalar("SELECT route_name FROM execution_attempts ORDER BY attempt_number")
            .fetch_all(&h.db.db)
            .await?;
    assert_eq!(routes, ["fallback_deepseek", "fallback_openrouter"]);
    let response = h
        .request(Method::POST, "/v1/chat/completions")
        .json(&json!({
            "model":"e2e-unpriced","messages":[{"role":"user","content":"must not leave service"}]
        }))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!((deepseek.count(), openrouter.count()), (1, 1));
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s19_mcp_files_responses_and_tenant_scope_wire_contracts() -> TestResult {
    let mut h = Harness::setup().await?;
    h.config.server.mcp_allowed_origins = vec!["https://mcp-ui.example.test".into()];
    let file_root = &h.config.storage.files_dir;
    std::fs::create_dir_all(file_root)?;
    let orphan = file_root.join(format!("{}.bin", Uuid::new_v4()));
    let partial = file_root.join(".upload-abandoned");
    std::fs::write(&orphan, b"unregistered upload")?;
    std::fs::create_dir(&partial)?;
    h.start().await?;
    assert!(!orphan.exists());
    assert!(!partial.exists());
    let batch = json!([
        {"jsonrpc":"2.0","id":4,"method":"ping"},
        {"jsonrpc":"2.0","method":"notifications/initialized"},
        {"jsonrpc":"2.0","id":5,"method":"tools/list"}
    ]);
    let response = h
        .request(Method::POST, "/mcp")
        .header("origin", "https://mcp-ui.example.test")
        .header("accept", "application/json, text/event-stream")
        .json(&batch)
        .send()
        .await?
        .error_for_status()?;
    assert!(
        response.headers()["content-type"]
            .to_str()?
            .starts_with("text/event-stream")
    );
    let body = response.text().await?;
    let data = body
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .ok_or("missing MCP batch")?;
    let results: Vec<Value> = serde_json::from_str(data)?;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["id"], 4);
    assert_eq!(results[1]["id"], 5);
    let response = h
        .request(Method::POST, "/mcp")
        .json(&json!([
            {"jsonrpc":"2.0","method":"notifications/initialized"}
        ]))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert!(response.bytes().await?.is_empty());
    let response = h
        .request(Method::POST, "/mcp")
        .header("origin", "https://untrusted-ui.example.test")
        .json(&batch)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = h
        .request(Method::GET, "/mcp")
        .header("origin", "https://untrusted-ui.example.test")
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    for (field, value) in [
        ("strict", json!(false)),
        ("description", json!("ignored description")),
    ] {
        let mut format = json!({"type":"json_schema","name":"result","schema":{"type":"object"}});
        format[field] = value;
        let response = h
            .request(Method::POST, "/v1/responses")
            .json(&json!({"model":"pool/auto","input":"hello","text":{"format":format}}))
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(response.json::<Value>().await?["error"]["param"], field);
    }
    let response = h
        .request(Method::POST, "/v1/responses")
        .json(&json!({"model":"pool/auto","input":"hello","max_output_tokens":8}))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response.json::<Value>().await?["error"]["param"],
        "max_output_tokens"
    );

    for (i, method, params) in [
        (
            1,
            "initialize",
            json!({"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"0"}}),
        ),
        (2, "tools/list", json!({})),
        (
            3,
            "tools/call",
            json!({"name":"list_models","arguments":{}}),
        ),
    ] {
        let rsp: Value = h
            .request(Method::POST, "/mcp")
            .header("accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","id":i,"method":method,"params":params}))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(rsp["id"], i);
        match method {
            "initialize" => assert_eq!(rsp["result"]["serverInfo"]["name"], "agenthub"),
            "tools/list" => assert_eq!(rsp["result"]["tools"][0]["name"], "list_models"),
            _ => {
                assert_eq!(rsp["result"]["isError"], false);
                assert!(
                    rsp["result"]["content"][0]["text"]
                        .as_str()
                        .is_some_and(|text| text.contains("pool/auto"))
                );
            }
        }
    }
    let unauthorized = h.client.get(h.url("/v1/models")).send().await?;
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    let no_chat = add_client(&h.db.db, h.tenant, false, &["files:read"]).await?;
    let missing = h
        .client
        .get(h.url("/v1/models"))
        .bearer_auth(no_chat)
        .send()
        .await?;
    assert_eq!(missing.status(), StatusCode::FORBIDDEN);

    let response = h
        .request(Method::POST, "/v1/responses")
        .json(&json!({"model":"pool/auto","input":"hello","previous_response_id":"resp_123"}))
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error: Value = response.json().await?;
    assert_eq!(error["error"]["code"], "unsupported_parameter");
    assert_eq!(error["error"]["param"], "previous_response_id");
    assert!(
        error["error"]["request_id"]
            .as_str()
            .is_some_and(|id| id.starts_with("req_"))
    );

    let upload = || {
        Form::new().text("purpose", "user_data").part(
            "file",
            Part::bytes("fixture".as_bytes()).file_name("one.txt"),
        )
    };
    let response = h
        .request(Method::POST, "/v1/files")
        .multipart(upload())
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::CREATED);
    let file: Value = response.json().await?;
    assert_eq!(file["object"], "file");
    assert_eq!(file["bytes"], 7);
    let id = file["id"].as_str().ok_or("missing file id")?;
    let id = Uuid::parse_str(id)?;
    let uri = format!("/v1/files/{id}");
    let visible = h.request(Method::GET, &uri).send().await?;
    assert_eq!(visible.status(), StatusCode::OK);
    let other = add_client(&h.db.db, TenantId::new_v4(), false, &["files:read"]).await?;
    let hidden = h.client.get(h.url(&uri)).bearer_auth(other).send().await?;
    assert_eq!(hidden.status(), StatusCode::NOT_FOUND);
    sqlx::query(
        "UPDATE uploaded_files SET expires_at=clock_timestamp()-interval '1 second' WHERE id=$1",
    )
    .bind(id)
    .execute(&h.db.db)
    .await?;
    assert_eq!(
        h.request(Method::GET, &uri).send().await?.status(),
        StatusCode::GONE
    );
    let next: Value = h
        .request(Method::POST, "/v1/files")
        .multipart(upload())
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let deleted = format!(
        "/v1/files/{}",
        next["id"].as_str().ok_or("missing file id")?
    );
    let response: Value = h
        .request(Method::DELETE, &deleted)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(response["deleted"], true);
    assert_eq!(
        h.request(Method::GET, &deleted).send().await?.status(),
        StatusCode::NOT_FOUND
    );
    h.close().await
}

#[path = "support/deploy.rs"]
mod deploy;

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn streaming_retry_replays_the_entire_committed_answer() -> TestResult {
    use axum::body::{Body, Bytes};
    use std::convert::Infallible;

    let mut h = Harness::setup().await?;
    let release = Arc::new(tokio::sync::Notify::new());
    let upstream = Upstream::start({
        let release = release.clone();
        move |_, body| {
            assert_eq!(body["max_tokens"], 16);
            let chunks = futures::stream::unfold((0, release.clone()), |(step, release)| async move {
                let frame = match step {
                    0 => "data: {\"id\":\"mock\",\"object\":\"chat.completion.chunk\",\"created\":0,\"model\":\"stream-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"prefix \"},\"finish_reason\":null}]}\n\n",
                    1 => {
                        release.notified().await;
                        "data: {\"id\":\"mock\",\"object\":\"chat.completion.chunk\",\"created\":0,\"model\":\"stream-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"suffix\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
                    }
                    _ => return None,
                };
                Some((Ok::<_, Infallible>(Bytes::from_static(frame.as_bytes())), (step + 1, release)))
            });
            ([("content-type", "text/event-stream")], Body::from_stream(chunks)).into_response()
        }
    }).await?;
    h.add_http("stream_fixture", "stream-model", upstream.addr, true);
    h.start().await?;

    let request = || {
        h.request(Method::POST, "/v1/chat/completions")
            .header("idempotency-key", "stream-replay")
            .json(
                &json!({"model":"stream-model","stream":true,"max_completion_tokens":16,
            "messages":[{"role":"user","content":"stream once"}]}),
            )
    };
    let mut first = request().send().await?.error_for_status()?;
    let mut initial = Vec::new();
    while !String::from_utf8_lossy(&initial).contains("prefix ") {
        initial.extend(
            first
                .chunk()
                .await?
                .ok_or("provider never sent initial chunk")?,
        );
    }
    let second = request().send().await?.error_for_status()?;
    release.notify_one();
    let (suffix, replay) = tokio::join!(first.text(), second.text());
    assert!(suffix?.contains("[DONE]"));
    let replay = replay?;
    assert!(replay.contains("prefix suffix"), "{replay}");
    assert!(replay.contains("[DONE]"));
    assert_eq!(upstream.count(), 1);
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn failed_ingest_finalization_recovers_without_restart_and_queue_wait_expires() -> TestResult
{
    let mut h = Harness::setup().await?;
    h.config.timeouts.queue_wait_timeout_secs = 10;
    sqlx::raw_sql("CREATE FUNCTION fail_ingest_finalization() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN IF OLD.status='INGESTING' AND NEW.status='FAILED' THEN RAISE EXCEPTION 'fixture disconnect'; END IF;
        RETURN NEW; END $$;
        CREATE TRIGGER fail_ingest BEFORE UPDATE ON execution_jobs FOR EACH ROW EXECUTE FUNCTION fail_ingest_finalization();")
        .execute(&h.db.db).await?;
    h.start().await?;
    let node = &h.config.server.node_id;
    let job = context(h.tenant);
    jobs::create_job_idempotent(&h.db.db, &job, "bad-manifest", node, "/fixture", 4).await?;
    h.job(job.job_id.0, "INGESTING").await?;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if h.logs()?.lines().any(|line| {
                line.contains("job worker failed") && line.contains(&job.job_id.to_string())
            }) {
                return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    sqlx::query("DROP TRIGGER fail_ingest ON execution_jobs")
        .execute(&h.db.db)
        .await?;
    h.job(job.job_id.0, "FAILED").await?;

    let expired = context(h.tenant);
    sqlx::query("INSERT INTO execution_jobs (id,tenant_id,node_id,caller_project,request_sha256,execution_mode,deadline_at,
        request_manifest_path,created_at) VALUES ($1,$2,$3,'fixture','expired','sync',$4,'/fixture',clock_timestamp()-interval '15 seconds')")
        .bind(expired.job_id.0).bind(h.tenant.0).bind(node).bind(expired.deadline_at).execute(&h.db.db).await?;
    let expired = h.job(expired.job_id.0, "FAILED").await?;
    assert_eq!(expired["error_code"], "timeout");
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn shutdown_keeps_durable_upload_owned_until_the_http_request_commits() -> TestResult {
    let mut h = Harness::setup().await?;
    h.config.server.shutdown_grace_secs = 1;
    h.config.database.lock_timeout_ms = 15_000;
    h.start().await?;
    let mut blocked = h.db.db.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1::uuid::text))")
        .bind(h.tenant.0)
        .execute(&mut *blocked)
        .await?;
    let upload = h
        .request(Method::POST, "/v1/documents/analyze")
        .multipart(support::form(
            "async",
            "fixture.txt",
            b"fixture".to_vec(),
            &[],
        ));
    let upload = tokio::spawn(upload.send());
    let manifest = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            for entry in std::fs::read_dir(&h.config.storage.uploads_dir)? {
                let manifest = entry?.path().join("request_manifest.json");
                if manifest.is_file() {
                    return Ok::<_, std::io::Error>(manifest);
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await??;
    h.signal(Signal::SIGTERM)?;
    tokio::time::sleep(Duration::from_millis(1_250)).await;
    assert!(
        manifest.is_file(),
        "shutdown removed a live request's input"
    );
    blocked.commit().await?;
    let id = response_id(upload.await??).await?;
    let mut child = h.child.take().ok_or("server process missing")?;
    assert!(
        tokio::time::timeout(Duration::from_secs(10), child.wait())
            .await??
            .success()
    );
    let row = jobs::get(&h.db.db, h.tenant, id.into())
        .await?
        .ok_or("accepted job missing")?;
    assert_eq!(row.status, "QUEUED");
    assert!(manifest.is_file());
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn sigterm_interrupts_startup_while_preset_seed_is_blocked() -> TestResult {
    let mut h = Harness::setup().await?;
    h.config.database.lock_timeout_ms = 15_000;
    let mut blocked = h.db.db.begin().await?;
    sqlx::query("LOCK TABLE agent_presets IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocked)
        .await?;
    let blocker: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocked)
        .await?;
    h.spawn()?;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted
                AND relation='agent_presets'::regclass AND $1=ANY(pg_blocking_pids(pid)))",
            )
            .bind(blocker)
            .fetch_one(&h.db.db)
            .await?;
            if waiting {
                return Ok::<_, sqlx::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| "server did not reach the blocked preset table during startup")??;
    h.signal(Signal::SIGTERM)?;
    let mut child = h.child.take().ok_or("server process missing")?;
    assert!(
        tokio::time::timeout(Duration::from_secs(3), child.wait())
            .await
            .map_err(|_| "server did not exit after SIGTERM during startup")??
            .success()
    );
    blocked.rollback().await?;
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn admin_trusts_only_the_configured_proxy_peer() -> TestResult {
    let mut h = Harness::setup().await?;
    h.config.server.admin_proxy_ip = Some("127.0.0.2".parse()?);
    h.start().await?;
    let response = h.admin(Method::GET, "/admin/api/accounts").send().await?;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        h.client.get(h.url("/healthz")).send().await?.status(),
        StatusCode::OK
    );
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn declarative_config_sync_is_idempotent_and_allows_loopback_opt_in() -> TestResult {
    use agenthub_core::config::{DeclarativeAccountConfig, DeclarativeClientConfig};

    let mut h = Harness::setup().await?;
    h.config.server.admin_proxy_ip = Some("127.0.0.2".parse()?);
    h.config.server.admin_allow_loopback = true;
    h.config.api_clients.push(DeclarativeClientConfig {
        key_id: "decl-dev".into(),
        secret_ref: "env:AGENTHUB_E2E_HTTP_KEY".into(),
        tenant_id: None,
        label: "Declarative Dev".into(),
        scopes: vec!["chat:write".into(), "jobs:read".into()],
        max_concurrent_jobs: 6,
        max_cost_usd_per_job: Decimal::new(250, 2),
        allow_external_egress: true,
    });
    h.config.accounts.push(DeclarativeAccountConfig {
        email_label: "grok-decl@example.test".into(),
        provider: ProviderKind::Grok,
        contract_tier: ContractTier::PersonalSubscription,
        owner_tenant_id: None,
        owner_client_key_id: Some("decl-dev".into()),
        allowed_tenants: vec![],
        allow_shared_tenants: false,
        allow_auto_failover_on_429: true,
        allow_background_probe: false,
        allow_external_data_egress: true,
        quota_scope_id: "grok-default".into(),
        allowed_models: vec!["grok-4.7".into()],
        denied_models: vec![],
        max_reasoning_effort: Some(ReasoningEffort::High),
        max_concurrency: None,
    });
    h.start().await?;

    let models_resp = h
        .client
        .get(h.url("/v1/models"))
        .bearer_auth("sk-agenthub-decl-dev.upstream-bearer-canary")
        .send()
        .await?
        .error_for_status()?;
    let models_json: Value = models_resp.json().await?;
    assert!(models_json["data"].is_array());

    let accts: Value = h
        .admin(Method::GET, "/admin/api/accounts")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let acct = accts["data"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .find(|row| row["email_label"] == "grok-decl@example.test")
        })
        .ok_or("declarative grok account missing")?;
    assert_eq!(acct["provider"], "grok");
    assert_eq!(acct["status"], "PENDING_AUTH");
    let acct_id: Uuid = serde_json::from_value(acct["id"].clone())?;

    // Activate account and update declarative policy; restart must preserve ACTIVE status.
    sqlx::query("UPDATE cli_accounts SET status='ACTIVE' WHERE id=$1")
        .bind(acct_id)
        .execute(&h.db.db)
        .await?;
    h.config.accounts[0].quota_scope_id = "grok-updated".into();
    assert!(h.stop(Signal::SIGTERM).await?.success());
    h.start().await?;

    let accts_after: Value = h
        .admin(Method::GET, "/admin/api/accounts")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let acct_after = accts_after["data"]
        .as_array()
        .and_then(|rows| {
            rows.iter()
                .find(|row| row["email_label"] == "grok-decl@example.test")
        })
        .ok_or("declarative grok account missing after restart")?;
    assert_eq!(acct_after["id"], json!(acct_id));
    assert_eq!(acct_after["status"], "ACTIVE");
    assert_eq!(acct_after["default_quota_scope_id"], "grok-updated");
    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn post_job_cleanup_and_manual_maintenance_purge_work_and_keep_results() -> TestResult {
    let mut h = Harness::setup().await?;
    h.bundle(ProviderKind::Agy)?;
    h.config.retention.cleanup_after_job_completion = true;
    h.config.retention.orphan_runtime_max_age_secs = 0;
    h.start().await?;
    let _acct = h.active_account().await?;

    let resp = h
        .analyze("sync", "clean.txt", b"hello".to_vec(), &[], None)
        .await?
        .error_for_status()?;
    let body: Value = resp.json().await?;
    let job_id: Uuid = serde_json::from_value(body["job_id"].clone())?;

    // A terminal commit wakes the HTTP waiter before the worker removes artifacts.
    // Wait only for this post-job cleanup, without invoking periodic maintenance.
    let upload = h.config.storage.uploads_dir.join(job_id.to_string());
    let snapshot = h.config.storage.snapshots_dir.join(job_id.to_string());
    for _ in 0..100 {
        if !upload.try_exists()? && !snapshot.try_exists()? {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        !h.config
            .storage
            .uploads_dir
            .join(job_id.to_string())
            .exists(),
        "uploads_dir was not cleaned after job completion"
    );
    assert!(
        !h.config
            .storage
            .snapshots_dir
            .join(job_id.to_string())
            .exists(),
        "snapshots_dir was not cleaned after job completion"
    );
    let result_resp = h
        .request(Method::GET, &format!("/v1/jobs/{job_id}/result"))
        .send()
        .await?
        .error_for_status()?;
    let result_json: Value = result_resp.json().await?;
    assert_eq!(result_json["status"], "COMPLETED");

    // Seed a stale UUID directory in runtime_dir and an expired uploaded file.
    let stale_runtime = h
        .config
        .storage
        .runtime_dir
        .join(Uuid::new_v4().to_string());
    std::fs::create_dir_all(&stale_runtime)?;
    let expired_file_id = Uuid::new_v4();
    let expired_bin = h
        .config
        .storage
        .files_dir
        .join(format!("{expired_file_id}.bin"));
    std::fs::write(&expired_bin, b"stale")?;
    sqlx::query(
        "INSERT INTO uploaded_files(id,tenant_id,node_id,purpose,original_filename,detected_format,storage_path,size_bytes,sha256,expires_at)
        VALUES($1,$2,$3,'user_data','old.txt','text',$4,5,'abc',clock_timestamp()-interval '1 hour')",
    )
    .bind(expired_file_id)
    .bind(h.tenant.0)
    .bind(&h.config.server.node_id)
    .bind(expired_bin.to_string_lossy().into_owned())
    .execute(&h.db.db)
    .await?;

    let cleanup_resp: Value = h
        .admin(Method::POST, "/admin/api/maintenance/cleanup")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(cleanup_resp["expired_files_removed"], 1);
    assert!(
        cleanup_resp["orphan_runtime_dirs_removed"]
            .as_u64()
            .unwrap_or(0)
            >= 1
    );
    assert!(!stale_runtime.exists());
    assert!(!expired_bin.exists());
    h.close().await
}

#[tokio::test]
#[ignore = "requires PostgreSQL 17 and the isolated ingest and CLI sandbox"]
async fn dialogue_snapshot_catalog_replay_and_pinned_refusal() -> TestResult {
    let upstream = Upstream::start(|_, _| success("gemini-4-neon", "unexpected fallback")).await?;
    let mut h = Harness::setup().await?;
    h.bundle(ProviderKind::Agy)?;
    h.add_http("paid_backup", "gemini-4-neon", upstream.addr, true);
    h.start().await?;
    h.require_sandbox(true).await?;
    let account = h.active_account().await?;
    let spare = h.active_account().await?;
    sqlx::query("UPDATE cli_accounts SET allow_auto_failover_on_429=true WHERE id=ANY($1)")
        .bind(vec![account, spare])
        .execute(&h.db.db)
        .await?;
    h.admin(
        Method::PUT,
        &format!("/admin/api/accounts/{account}/models/gemini-4-neon"),
    )
    .json(&json!({"allowed_efforts":["high","max"],"enabled":true}))
    .send()
    .await?
    .error_for_status()?;
    let foreign = TenantId::new_v4();
    let outsider = add_client(
        &h.db.db,
        foreign,
        true,
        &[
            "catalog:read",
            "chat:write",
            "files:write",
            "files:read",
            "jobs:read",
        ],
    )
    .await?;
    assert_eq!(
        h.request(Method::GET, "/v1/catalog").send().await?.status(),
        StatusCode::FORBIDDEN
    );
    let reader = add_client(&h.db.db, h.tenant, true, &["catalog:read"]).await?;
    let rows: Value = h
        .client
        .get(h.url("/v1/catalog"))
        .bearer_auth(&reader)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let catalog_schema: Value = serde_json::from_str(include_str!(
        "../../../config/schemas/agenthub_catalog.v1.schema.json"
    ))?;
    assert!(jsonschema::validator_for(&catalog_schema)?.is_valid(&rows));
    assert!(
        rows["targets"]
            .as_array()
            .ok_or("catalog targets")?
            .iter()
            .all(
                |t| (t["account_id"] == json!(account) || t["account_id"] == json!(spare))
                    && [
                        "profile_dir",
                        "secret_ref",
                        "owner_tenant_id",
                        "allowed_tenants",
                        "quota_scope_id"
                    ]
                    .iter()
                    .all(|k| t.get(*k).is_none())
            )
    );
    assert!(
        rows["targets"]
            .as_array()
            .ok_or("catalog")?
            .iter()
            .any(|t| t["account_id"] == json!(account)
                && t["model_id"] == "gemini-4-neon"
                && t["allowed_efforts"] == json!(["high"]))
    );
    let private: Value = h
        .client
        .get(h.url("/v1/catalog"))
        .bearer_auth(&outsider)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(private["targets"], json!([]));
    let target = json!({"account_id":account,"model":"gemini-4-neon","reasoning_effort":"high","failover_policy":"none"});
    let mut request =
        json!({"messages":[{"role":"user","content":"Read my attachment"}],"target":target});
    request["response_format"] = json!({"type":"json_schema","json_schema":{"name":"snapshot","strict":true,"schema":{"type":"object","required":["files","read_only"]}}});
    let mut denied = request.clone();
    denied["target"]["reasoning_effort"] = json!("max");
    assert_eq!(
        h.request(Method::POST, "/v1/jobs")
            .json(&denied)
            .send()
            .await?
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let upload = || {
        Form::new()
            .text("purpose", "user_data")
            .part("file", Part::text("snapshot canary").file_name("value.txt"))
    };
    let other: Value = h
        .client
        .post(h.url("/v1/files"))
        .bearer_auth(&outsider)
        .multipart(upload())
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    request["attachments"] = json!([{"file_id":other["id"]}]);
    assert_eq!(
        h.request(Method::POST, "/v1/jobs")
            .json(&request)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    let file: Value = h
        .request(Method::POST, "/v1/files")
        .multipart(upload())
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    request["attachments"] = json!([{"file_id":file["id"]}]);
    let owner = ProfileOwner {
        account_id: account.into(),
        node_id: h.config.server.node_id.clone(),
        owner_instance: "test-holder".into(),
        cgroup_path: None,
        ttl_secs: 60,
    };
    let hold =
        lease::acquire_account_lease(&h.db.db, &owner, lease::Maintenance::ManualProbe).await?;
    let send = |body: &Value| {
        h.request(Method::POST, "/v1/jobs")
            .header("idempotency-key", "dialogue-call")
            .json(body)
    };
    let id = response_id(send(&request).send().await?).await?;
    let file_id = file["id"].as_str().ok_or("file id")?;
    h.request(Method::DELETE, &format!("/v1/files/{file_id}"))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        std::fs::read(
            h.config
                .storage
                .uploads_dir
                .join(id.to_string())
                .join(format!("{file_id}.bin"))
        )?,
        b"snapshot canary"
    );
    let lookup = "/v1/jobs/by-idempotency/dialogue-call";
    let found: Value = h
        .request(Method::GET, lookup)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(found["job_id"], json!(id));
    assert_eq!(found["request_sha256"].as_str().map(str::len), Some(64));
    assert_eq!(
        h.client
            .get(h.url(lookup))
            .bearer_auth(&outsider)
            .send()
            .await?
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(response_id(send(&request).send().await?).await?, id);
    assert_eq!(send(&denied).send().await?.status(), StatusCode::CONFLICT);
    assert!(lease::release_maintenance_lease(&h.db.db, &hold.fence).await?);
    h.job(id, "COMPLETED").await?;
    let out: Value = h
        .request(Method::GET, &format!("/v1/jobs/{id}/result"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(out["output"]["files"], json!(["snapshot canary"]));
    assert_eq!(out["output"]["read_only"], true);
    let receipt: Value = h
        .request(Method::GET, &format!("/v1/jobs/{id}/receipt"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let receipt_schema: Value = serde_json::from_str(include_str!(
        "../../../config/schemas/agenthub_terminal_receipt.v1.schema.json"
    ))?;
    assert!(jsonschema::validator_for(&receipt_schema)?.is_valid(&receipt));
    assert_eq!(receipt["actual_account_id"], json!(account));
    assert_eq!(receipt["requested_model"], "gemini-4-neon");
    assert_eq!(receipt["attempts"].as_array().map(Vec::len), Some(1));
    let follow = json!({"messages":[{"role":"user","content":"Read the previous document"}],"target":target,
        "previous_job_id":id,"execution_mode":"sync","session_id":"thread"});
    let next: Value = h
        .request(Method::POST, "/v1/jobs")
        .json(&follow)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(next["output"]["files"], out["output"]["files"]);
    assert!(
        next["output"]["instructions"]
            .as_str()
            .ok_or("instructions")?
            .contains("Read my attachment")
    );
    for (pin, message, error) in [
        (account, "fixture rate refusal", "quota_exhausted"),
        (spare, "fixture auth refusal", "auth_required"),
    ] {
        let mut selected = target.clone();
        selected["account_id"] = json!(pin);
        let refusal = json!({"messages":[{"role":"user","content":message}],"target":selected,"allow_paid_fallback":true});
        let id = response_id(
            h.request(Method::POST, "/v1/jobs")
                .json(&refusal)
                .send()
                .await?,
        )
        .await?;
        let failure = h.job(id, "FAILED").await?;
        assert_eq!(failure["error_code"], error);
        let attempts: Vec<Option<Uuid>> =
            sqlx::query_scalar("SELECT account_id FROM execution_attempts WHERE job_id=$1")
                .bind(id)
                .fetch_all(&h.db.db)
                .await?;
        assert_eq!(attempts, [Some(pin)]);
    }
    assert_eq!(upstream.count(), 0);
    h.close().await
}

#[path = "support/api_account_scenarios.rs"]
mod api_account_scenarios;
#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn s11_idempotency_lookup_recovers_job_and_propagates_w3c_traceparent() -> TestResult {
    let mut h = Harness::setup().await?;
    h.start().await?;
    let traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    let key = "idem-recovery-canary-01";
    let missing = h
        .request(Method::GET, &format!("/v1/jobs/by-idempotency/{key}"))
        .header("traceparent", traceparent)
        .send()
        .await?;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        missing
            .headers()
            .get("traceparent")
            .and_then(|v| v.to_str().ok()),
        Some(traceparent)
    );

    let created = h
        .request(Method::POST, "/v1/documents/analyze")
        .header("idempotency-key", key)
        .header("traceparent", traceparent)
        .multipart(support::form("async", "note.txt", b"hello".to_vec(), &[]))
        .send()
        .await?;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    assert_eq!(
        created
            .headers()
            .get("traceparent")
            .and_then(|v| v.to_str().ok()),
        Some(traceparent)
    );
    let created_body: Value = created.json().await?;
    let job_id: Uuid = serde_json::from_value(created_body["job_id"].clone())?;

    let recovered = h
        .request(Method::GET, &format!("/v1/jobs/by-idempotency/{key}"))
        .header("traceparent", traceparent)
        .send()
        .await?;
    assert_eq!(recovered.status(), StatusCode::OK);
    assert_eq!(
        recovered
            .headers()
            .get("traceparent")
            .and_then(|v| v.to_str().ok()),
        Some(traceparent)
    );
    let body: Value = recovered.json().await?;
    assert_eq!(body["job_id"], created_body["job_id"]);

    let replayed = h
        .analyze("async", "note.txt", b"hello".to_vec(), &[], Some(key))
        .await?;
    assert_eq!(replayed.status(), StatusCode::ACCEPTED);
    let replayed_body: Value = replayed.json().await?;
    assert_eq!(replayed_body["job_id"], created_body["job_id"]);

    let conflict = h
        .analyze("async", "note.txt", b"different".to_vec(), &[], Some(key))
        .await?;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);

    let db_id = jobs::get_by_idempotency_key(&h.db.db, h.tenant, key).await?;
    assert_eq!(db_id, Some(job_id));
    let other_tenant = TenantId::from(Uuid::new_v4());
    assert_eq!(
        jobs::get_by_idempotency_key(&h.db.db, other_tenant, key).await?,
        None
    );

    h.close().await
}

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn webhook_worker_bound_registration_roundtrip() -> TestResult {
    let mut h = Harness::setup().await?;
    h.config.webhooks.allow_private_destinations = true;
    h.config.webhooks.allow_http_for_private = true;
    h.config.webhooks.allowed_internal_hosts = vec!["127.0.0.1".into()];
    h.start().await?;
    for (body, expected) in [
        (json!({"url":"http://127.0.0.1/hook"}), "default"),
        (
            json!({"url":"http://127.0.0.1/hook?connection=alpha","connection_id":"alpha"}),
            "alpha",
        ),
    ] {
        let response = h
            .request(Method::POST, "/v1/webhooks")
            .json(&body)
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::CREATED);
        let created: Value = response.json().await?;
        assert_eq!(created["connection_id"], expected);
        let all: Value = h
            .request(Method::GET, "/v1/webhooks")
            .send()
            .await?
            .json()
            .await?;
        let row = all["data"]
            .as_array()
            .ok_or("missing data")?
            .iter()
            .find(|r| r["id"] == created["id"])
            .ok_or("missing endpoint")?;
        assert_eq!(row["connection_id"], expected);
        assert!(row.get("signing_secret").is_none());
    }
    h.close().await
}
