use super::*;
use axum::{Json, Router, routing::post};
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{net::TcpListener, sync::Notify};

async fn submit(
    h: &Harness,
    bearer: &str,
    account: Uuid,
    prompt: &str,
    cap: &str,
) -> TestResult<Uuid> {
    submit_target(h, bearer, json!({"account_id":account,"model":"gemini-4-fixture","reasoning_effort":"low","failover_policy":"none"}), prompt, cap, None).await
}

async fn submit_target(
    h: &Harness,
    bearer: &str,
    target: Value,
    prompt: &str,
    cap: &str,
    preset: Option<&str>,
) -> TestResult<Uuid> {
    let response = h.client.post(h.url("/v1/jobs")).bearer_auth(bearer)
        .json(&json!({
            "messages":[{"role":"user","content":prompt}],
            "target":target,
            "preset":preset,
            "response_format":{"type":"json_schema","json_schema":{
                "name":"fixture","schema":{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}
            }},
            "allow_paid_fallback":true,
            "max_repair_turns":1,
            "max_cost_usd":cap
        }))
        .send().await?.error_for_status()?;
    response_id(response).await
}

async fn receipt(h: &Harness, bearer: &str, job: Uuid) -> TestResult<Value> {
    for _ in 0..300 {
        let response = h
            .client
            .get(h.url(&format!("/v1/jobs/{job}/receipt")))
            .bearer_auth(bearer)
            .send()
            .await?;
        if response.status() == StatusCode::OK {
            return Ok(response.json().await?);
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    Err(format!("no terminal receipt for {job}").into())
}

async fn wait_for_snapshot(h: &Harness, job: Uuid) -> TestResult {
    for _ in 0..100 {
        let published: bool =
            sqlx::query_scalar("SELECT snapshot_dir IS NOT NULL FROM execution_jobs WHERE id=$1")
                .bind(job)
                .fetch_one(&h.db.db)
                .await?;
        if published {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    Err(format!("no published snapshot for {job}").into())
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL 17 fixture"]
async fn metered_api_rejects_inconsistent_usage_and_clamps_the_gemini_25_default() -> TestResult {
    let mut h = Harness::setup().await?;
    let bearer = add_client(&h.db.db, h.tenant, true, &["chat:write", "jobs:read"]).await?;
    let openai = Upstream::start(|_, _| {
        Json(json!({
            "model":"openai-fixture",
            "choices":[{"message":{"content":"{\"answer\":\"ok\"}"},"finish_reason":"stop"}],
            "usage":{"prompt_tokens":100,"completion_tokens":0,"total_tokens":150}
        }))
        .into_response()
    })
    .await?;
    let gemini_listener = TcpListener::bind("127.0.0.1:0").await?;
    let gemini_origin = format!("http://{}", gemini_listener.local_addr()?);
    let gemini = tokio::spawn(async {
        axum::serve(
            gemini_listener,
            Router::new().route(
                "/v1/models/gemini-2.5-fixture:generateContent",
                post(|Json(body): Json<Value>| async move {
                    assert_eq!(
                        body["generationConfig"]["thinkingConfig"],
                        json!({"thinkingBudget":512})
                    );
                    Json(json!({
                        "modelVersion":"gemini-2.5-fixture",
                        "candidates":[{"content":{"parts":[{"text":"{\"answer\":\"ok\"}"}]},"finishReason":"STOP"}],
                        "usageMetadata":{"promptTokenCount":100,"candidatesTokenCount":50,"totalTokenCount":150}
                    }))
                }),
            ),
        )
        .await
    });
    h.start().await?;
    let mut low_preset = preset("Fixture instructions", false);
    low_preset["reasoning_effort"] = json!("low");
    low_preset["max_reasoning_effort"] = json!("low");
    h.admin(Method::POST, "/admin/api/presets/low-effort/versions")
        .json(&low_preset)
        .send()
        .await?
        .error_for_status()?;

    for (provider, model, origin, expected_status, confirmed) in [
        (
            "openai_compatible",
            "openai-fixture",
            format!("http://{}", openai.addr),
            "UNKNOWN_OUTCOME",
            false,
        ),
        (
            "gemini",
            "gemini-2.5-fixture",
            gemini_origin,
            "COMPLETED",
            true,
        ),
    ] {
        h.admin(Method::PUT, &format!("/admin/api/models/{provider}/{model}"))
            .json(&json!({
                "display_name":model, "allowed_efforts":[],
                "capabilities":{"schema_mode":"native_inline","enforces_output_token_cap":true,
                    "normalized_files":false,"supports_attachments":false,"max_output_tokens":4096},
                "pricing":{"input_per_million_usd":"1","cached_input_per_million_usd":"0.2","output_per_million_usd":"10"},
                "quota_group":"fixture"
            }))
            .send().await?.error_for_status()?;
        let account: Value = h.admin(Method::POST, "/admin/api/api-accounts")
            .json(&json!({
                "label":model,"adapter":provider,"origin":origin,"secret_ref":"env:AGENTHUB_E2E_HTTP_KEY",
                "owner_tenant_id":h.tenant
            }))
            .send().await?.error_for_status()?.json().await?;
        let job = submit_target(
            &h,
            &bearer,
            json!({"account_id":account["account_id"],"model":model,"failover_policy":"none"}),
            "test",
            "0.10",
            Some("low-effort"),
        )
        .await?;
        let result = receipt(&h, &bearer, job).await?;
        assert_eq!(result["status"], expected_status);
        assert_eq!(result["cost_confirmed"], confirmed);
        assert_eq!(result["attempts"].as_array().map(Vec::len), Some(1));
        assert_eq!(
            result["attempts"][0]["status"],
            if confirmed {
                "SUCCEEDED"
            } else {
                "UNKNOWN_OUTCOME"
            }
        );
    }
    assert_eq!(openai.count(), 1);
    gemini.abort();
    h.close().await
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL 17 fixture"]
async fn s16_metered_gemini_accounts_fence_two_tenants_and_every_physical_attempt() -> TestResult {
    let mut h = Harness::setup().await?;
    let tenant = TenantId::new_v4();
    let other = add_client(
        &h.db.db,
        tenant,
        true,
        &["catalog:read", "chat:write", "jobs:read"],
    )
    .await?;
    let first = add_client(
        &h.db.db,
        h.tenant,
        true,
        &["catalog:read", "chat:write", "jobs:read"],
    )
    .await?;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let callback = {
        let (entered, release, calls) = (entered.clone(), release.clone(), calls.clone());
        move |headers: axum::http::HeaderMap, Json(body): Json<Value>| {
            let (entered, release, calls) = (entered.clone(), release.clone(), calls.clone());
            async move {
                assert_eq!(
                    headers
                        .get("x-goog-api-key")
                        .and_then(|header| header.to_str().ok()),
                    Some("upstream-bearer-canary")
                );
                assert_eq!(
                    body["generationConfig"]["thinkingConfig"]["thinkingLevel"],
                    "LOW"
                );
                assert_eq!(
                    body["generationConfig"]["responseJsonSchema"]["required"],
                    json!(["answer"])
                );
                calls.fetch_add(1, Ordering::SeqCst);
                let prompt = body["contents"][0]["parts"][0]["text"]
                    .as_str()
                    .unwrap_or_default();
                let original = body["contents"]
                    .as_array()
                    .is_some_and(|contents| contents.len() == 1);
                if matches!(prompt, "hold-and-repair" | "revoke-before-repair") && original {
                    entered.notify_one();
                    release.notified().await;
                }
                if prompt == "timeout" {
                    entered.notify_one();
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
                let invalid = original
                    && matches!(
                        prompt,
                        "hold-and-repair" | "budget-before-repair" | "revoke-before-repair"
                    );
                let answer = if invalid { "{}" } else { r#"{"answer":"ok"}"# };
                let mut usage =
                    json!({"promptTokenCount":700,"thoughtsTokenCount":990,"totalTokenCount":1700});
                if prompt != "missing-output-tokens" {
                    usage["candidatesTokenCount"] = json!(10);
                }
                let model = if prompt == "different-model" {
                    "gemini-4-other"
                } else {
                    "gemini-4-fixture"
                };
                Json(json!({
                    "candidates":[{"content":{"parts":[{"text":answer}]},"finishReason":"STOP"}],
                    "modelVersion":model,
                    "usageMetadata":usage
                }))
            }
        }
    };
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin = format!("http://{}", listener.local_addr()?);
    let upstream = tokio::spawn(async {
        axum::serve(
            listener,
            Router::new().route(
                "/v1/models/gemini-4-fixture:generateContent",
                post(callback),
            ),
        )
        .await
    });

    h.start().await?;
    for provider in ["gemini", "agy"] {
        h.admin(Method::PUT, &format!("/admin/api/models/{provider}/gemini-4-fixture"))
            .json(&json!({
                "display_name": "Fixture", "allowed_efforts":["low","high"], "default_effort":"high",
                "capabilities": if provider == "gemini" {
                    json!({"schema_mode":"native_inline","enforces_output_token_cap":true,"normalized_files":false,"supports_attachments":false,"max_output_tokens":4096})
                } else { json!({"schema_mode":"native_file","normalized_files":true,"supports_attachments":true}) },
                "pricing": if provider == "gemini" {
                    json!({"currency":"USD","input_per_million_usd":"1","cached_input_per_million_usd":"0.2","output_per_million_usd":"10"})
                } else { Value::Null },
                "quota_group":"fixture"
            }))
            .send().await?.error_for_status()?;
    }
    let settings = json!({
        "label":"paid-fixture","adapter":"gemini","origin":origin,"secret_ref":"env:AGENTHUB_E2E_HTTP_KEY",
        "owner_tenant_id":h.tenant,"allowed_tenants":[tenant],"max_concurrency":1,
        "allowed_models":["gemini-4-fixture","missing-pricing","numeric-pricing"],
        "max_cost_usd_per_job":"0.10","daily_budget_usd":"0.40"
    });
    let created: Value = h
        .admin(Method::POST, "/admin/api/api-accounts")
        .json(&settings)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let api: Uuid = serde_json::from_value(created["account_id"].clone())?;
    assert!(created.get("secret_ref").is_none());
    let duplicate = h
        .admin(Method::POST, "/admin/api/api-accounts")
        .json(&settings)
        .send()
        .await?;
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    for (model, pricing) in [
        (
            "missing-pricing",
            json!({"input_per_million_usd":"1","output_per_million_usd":"10"}),
        ),
        (
            "numeric-pricing",
            json!({"input_per_million_usd":1,"output_per_million_usd":"10","cached_input_per_million_usd":"0.2"}),
        ),
    ] {
        sqlx::query("INSERT INTO provider_models (provider,model_id,display_name,allowed_efforts,default_effort,capabilities,pricing,quota_group)
            SELECT provider,$1,display_name,allowed_efforts,default_effort,capabilities,$2,quota_group
            FROM provider_models WHERE provider='gemini' AND model_id='gemini-4-fixture'")
            .bind(model).bind(pricing).execute(&h.db.db).await?;
    }
    let catalog: Value = h
        .client
        .get(h.url("/v1/catalog"))
        .bearer_auth(&other)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(catalog["targets"].as_array().map(Vec::len), Some(1));
    assert_eq!(catalog["targets"][0]["kind"], "api");
    assert_eq!(catalog["targets"][0]["billing_mode"], "metered_api");
    assert_eq!(
        catalog["targets"][0]["pricing"]["output_per_million_usd"],
        "10"
    );

    let a = submit(&h, &first, api, "hold-and-repair", "0.10").await?;
    tokio::time::timeout(Duration::from_secs(5), entered.notified()).await?;
    let b = submit(&h, &other, api, "second-client", "0.10").await?;
    wait_for_snapshot(&h, b).await?;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i32>(
            "SELECT active_inflight FROM api_accounts WHERE account_id=$1"
        )
        .bind(api)
        .fetch_one(&h.db.db)
        .await?,
        1
    );
    release.notify_one();

    let a = receipt(&h, &first, a).await?;
    let b = receipt(&h, &other, b).await?;
    assert_eq!(
        (a["status"].as_str(), b["status"].as_str()),
        (Some("COMPLETED"), Some("COMPLETED"))
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(a["actual_account_id"], json!(api));
    assert_eq!(a["cost_confirmed"], true);
    assert_eq!(a["total_cost_usd"], "0.021400");
    assert_eq!(a["attempts"].as_array().map(Vec::len), Some(2));
    assert_eq!(a["attempts"][0]["status"], "VALIDATION_FAILED");
    assert_eq!(a["attempts"][0]["usage"]["reasoning_tokens"], 990);
    assert_eq!(a["attempts"][1]["is_repair"], true);
    assert_eq!(a["attempts"][1]["status"], "SUCCEEDED");
    let schema: Value = serde_json::from_str(include_str!(
        "../../../../config/schemas/agenthub_terminal_receipt.v1.schema.json"
    ))?;
    assert!(jsonschema::validator_for(&schema)?.is_valid(&a), "{a}");

    let capped = submit(&h, &other, api, "budget-before-repair", "0.047").await?;
    let capped = receipt(&h, &other, capped).await?;
    assert_eq!(capped["status"], "FAILED");
    assert_eq!(capped["error_code"], "quota_budget_exceeded");
    assert_eq!(capped["total_cost_usd"], "0.010700");
    assert_eq!(capped["attempts"].as_array().map(Vec::len), Some(1));
    assert_eq!(calls.load(Ordering::SeqCst), 4);

    let cli = h.account("agy").await?;
    let pinned = submit(&h, &first, cli, "subscription-only", "0.10").await?;
    let pinned = receipt(&h, &first, pinned).await?;
    assert_eq!(pinned["billing_mode"], "subscription_quota");
    assert_eq!(pinned["status"], "FAILED");
    assert_eq!(pinned["attempts"], json!([]));
    assert_eq!(pinned["actual_account_id"], Value::Null);
    assert_eq!(pinned["provider"], Value::Null);
    assert_eq!(calls.load(Ordering::SeqCst), 4);

    let path = format!("/admin/api/api-accounts/{api}");
    let rotated: Value = h
        .admin(Method::PATCH, &path)
        .json(&json!({"timeout_secs":30,"daily_budget_usd":"0.05"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(rotated["timeout_secs"], 30);
    assert!(rotated.get("secret_ref").is_none());
    let daily = submit(&h, &first, api, "daily-budget", "0.10").await?;
    let daily = receipt(&h, &first, daily).await?;
    assert_eq!(daily["error_code"], "quota_budget_exceeded");
    assert_eq!(daily["attempts"], json!([]));
    assert_eq!(daily["actual_account_id"], Value::Null);
    assert_eq!(daily["provider"], Value::Null);
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    let mut fallback_settings = settings.clone();
    fallback_settings["label"] = json!("paid-fixture-2");
    fallback_settings["max_concurrency"] = json!(3);
    let created: Value = h
        .admin(Method::POST, "/admin/api/api-accounts")
        .json(&fallback_settings)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let fallback_api: Uuid = serde_json::from_value(created["account_id"].clone())?;
    let duplicate = h
        .admin(
            Method::PATCH,
            &format!("/admin/api/api-accounts/{fallback_api}"),
        )
        .json(&json!({"label":"paid-fixture"}))
        .send()
        .await?;
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);

    let mut low_preset = preset("Fixture instructions", false);
    low_preset["reasoning_effort"] = json!("low");
    low_preset["max_reasoning_effort"] = json!("low");
    h.admin(Method::POST, "/admin/api/presets/low-effort/versions")
        .json(&low_preset)
        .send()
        .await?
        .error_for_status()?;
    let pool =
        json!({"route_id":"gemini","model":"gemini-4-fixture","failover_policy":"pool_then_http"});
    let fallback = submit_target(
        &h,
        &first,
        pool.clone(),
        "daily-fallback",
        "0.10",
        Some("low-effort"),
    )
    .await?;
    let result = receipt(&h, &first, fallback).await?;
    assert_eq!(result["status"], "COMPLETED");
    assert_eq!(result["actual_account_id"], json!(fallback_api));
    assert_eq!(result["attempts"].as_array().map(Vec::len), Some(1));
    let effort: String =
        sqlx::query_scalar("SELECT resolved_effort FROM execution_attempts WHERE job_id=$1")
            .bind(fallback)
            .fetch_one(&h.db.db)
            .await?;
    assert_eq!(effort, "low");

    let too_small = submit_target(&h, &first, pool, "job-cap", "0.001", Some("low-effort")).await?;
    let result = receipt(&h, &first, too_small).await?;
    assert_eq!(result["error_code"], "quota_budget_exceeded");
    assert_eq!(result["attempts"], json!([]));
    assert_eq!(calls.load(Ordering::SeqCst), 5);

    for prompt in ["different-model", "missing-output-tokens"] {
        let job = submit(&h, &first, fallback_api, prompt, "0.10").await?;
        let result = receipt(&h, &first, job).await?;
        assert_eq!(result["status"], "UNKNOWN_OUTCOME");
        assert_eq!(result["cost_confirmed"], false);
        assert_eq!(result["total_cost_usd"], "0.000000");
        assert_eq!(result["attempts"][0]["status"], "UNKNOWN_OUTCOME");
        if prompt == "different-model" {
            assert_eq!(result["reported_model"], "gemini-4-other");
        }
    }
    h.admin(Method::PATCH, &path)
        .json(&json!({"daily_budget_usd":"0.40","timeout_secs":5}))
        .send()
        .await?
        .error_for_status()?;
    let timeout = submit(&h, &first, api, "timeout", "0.10").await?;
    tokio::time::timeout(Duration::from_secs(5), entered.notified()).await?;
    let result = receipt(&h, &first, timeout).await?;
    assert_eq!(result["status"], "UNKNOWN_OUTCOME");
    assert_eq!(result["cost_confirmed"], false);
    let held: (i32, bool) = sqlx::query_as("SELECT h.active_inflight,a.api_slot_release_at>clock_timestamp()
        FROM execution_attempts a JOIN api_accounts h ON h.account_id=a.account_id WHERE a.job_id=$1")
        .bind(timeout).fetch_one(&h.db.db).await?;
    assert_eq!(held, (1, true));
    let blocked = submit(&h, &other, api, "after-timeout", "0.10").await?;
    wait_for_snapshot(&h, blocked).await?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 8);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM execution_attempts WHERE job_id=$1")
            .bind(blocked)
            .fetch_one(&h.db.db)
            .await?,
        0
    );
    sqlx::query("UPDATE execution_attempts SET api_slot_release_at=clock_timestamp()-interval '1 second' WHERE job_id=$1")
        .bind(timeout).execute(&h.db.db).await?;
    assert_eq!(receipt(&h, &other, blocked).await?["status"], "COMPLETED");
    let reclaimed: (i32, bool) = sqlx::query_as("SELECT h.active_inflight,a.api_slot_release_at IS NULL
        FROM execution_attempts a JOIN api_accounts h ON h.account_id=a.account_id WHERE a.job_id=$1")
        .bind(timeout).fetch_one(&h.db.db).await?;
    assert_eq!(reclaimed, (0, true));
    assert_eq!(receipt(&h, &first, timeout).await?["cost_confirmed"], false);

    let revoking = submit(&h, &first, api, "revoke-before-repair", "0.10").await?;
    tokio::time::timeout(Duration::from_secs(5), entered.notified()).await?;
    h.admin(Method::DELETE, &path)
        .send()
        .await?
        .error_for_status()?;
    release.notify_one();
    let after_revoke = receipt(&h, &first, revoking).await?;
    assert_eq!(after_revoke["status"], "FAILED");
    assert_eq!(after_revoke["cost_confirmed"], true);
    assert_eq!(after_revoke["attempts"].as_array().map(Vec::len), Some(1));
    assert_eq!(after_revoke["attempts"][0]["status"], "VALIDATION_FAILED");
    let revoked = submit(&h, &first, api, "revoked", "0.10").await?;
    let revoked = receipt(&h, &first, revoked).await?;
    assert_eq!(revoked["status"], "FAILED");
    assert_eq!(revoked["attempts"], json!([]));
    assert_eq!(revoked["actual_account_id"], Value::Null);
    assert_eq!(revoked["provider"], Value::Null);
    assert_eq!(calls.load(Ordering::SeqCst), 10);
    upstream.abort();
    h.close().await
}
