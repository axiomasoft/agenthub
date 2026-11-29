#[path = "support/mod.rs"]
mod support;

use agenthub_core::TenantId;
use agenthub_db::jobs;
use reqwest::{Method, StatusCode};
use serde_json::Value;
use support::{Harness, TestResult, form};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires a PostgreSQL 17 integration fixture"]
async fn idempotency_lookup_recovers_job_and_propagates_w3c_traceparent() -> TestResult {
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
        .multipart(form("async", "note.txt", b"hello".to_vec(), &[]))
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

    Ok(())
}
