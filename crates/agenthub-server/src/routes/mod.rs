mod admin;
mod api_accounts;
mod catalog;
pub(crate) mod documents;
mod files;
mod jobs;
mod mcp;
mod metrics;
mod openai;
mod webhooks;
pub(crate) use documents::hash as request_hash;

use std::{net::SocketAddr, sync::atomic::Ordering};

use agenthub_core::TraceContext;
use axum::{
    Json, Router,
    extract::{ConnectInfo, DefaultBodyLimit, Request, State},
    http::{HeaderName, HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Redirect, Response},
    routing::{get, post},
};
use serde_json::json;
use tracing::Instrument as _;

use crate::{
    App, auth_mw,
    error::{ApiError, Result},
    lifecycle,
};

pub fn router(app: App) -> Router {
    let clients = Router::new()
        .route("/v1/chat/completions", post(openai::chat))
        .route("/v1/responses", post(openai::responses))
        .route("/v1/models", get(openai::models))
        .route("/v1/documents/analyze", post(documents::analyze))
        .route("/v1/files", post(files::upload).get(files::list))
        .route("/v1/files/{id}", get(files::get).delete(files::delete))
        .route("/v1/catalog", get(catalog::get))
        .route("/v1/jobs", post(jobs::submit))
        .route("/v1/jobs/by-idempotency/{key}", get(jobs::by_idempotency))
        .route("/v1/jobs/{id}/receipt", get(jobs::receipt))
        .route("/v1/jobs/{id}", get(jobs::get))
        .route("/v1/jobs/{id}/cancel", post(jobs::cancel))
        .route("/v1/jobs/{id}/result", get(jobs::result))
        .route("/v1/webhooks", post(webhooks::create).get(webhooks::list))
        .route("/v1/webhooks/{id}", axum::routing::delete(webhooks::delete))
        .route("/mcp", post(mcp::post).get(mcp::get))
        .route_layer(middleware::from_fn_with_state(app.clone(), auth_mw::client));
    let admins = Router::new()
        .route(
            "/admin/api/accounts",
            post(admin::create_account).get(admin::list_accounts),
        )
        .route("/admin/api/accounts/{id}/activate", post(admin::activate))
        .route("/admin/api/accounts/{id}/refresh", post(admin::refresh))
        .route("/admin/api/accounts/{id}/probe", post(admin::probe))
        .route(
            "/admin/api/accounts/{id}/eligibility",
            axum::routing::patch(admin::update_eligibility),
        )
        .route(
            "/admin/api/api-accounts",
            get(api_accounts::list).post(api_accounts::create),
        )
        .route(
            "/admin/api/api-accounts/{id}",
            get(api_accounts::get)
                .patch(api_accounts::patch)
                .delete(api_accounts::delete),
        )
        .route("/admin/api/models", get(admin::models))
        .route(
            "/admin/api/models/{provider}/{model_id}",
            axum::routing::put(admin::put_model).delete(admin::delete_model),
        )
        .route(
            "/admin/api/accounts/{id}/models/{model_id}",
            axum::routing::put(admin::put_policy)
                .get(admin::get_policy)
                .delete(admin::delete_policy),
        )
        .route("/admin/api/presets", get(admin::list_presets))
        .route(
            "/admin/api/presets/{slug}/versions",
            post(admin::publish_preset),
        )
        .route("/admin/api/jobs", get(admin::list_jobs))
        .route("/admin/api/maintenance/cleanup", post(admin::cleanup))
        .route(
            "/admin/api/auth/{id}",
            get(admin::session).delete(admin::cancel_auth),
        )
        .route("/admin/api/auth/{id}/callback", post(admin::callback))
        .route("/admin/api/auth/{id}/code", post(admin::code))
        .route("/admin/api/auth/{id}/ws-ticket", post(admin::issue_ticket))
        .route_layer(middleware::from_fn_with_state(app.clone(), auth_mw::admin));
    let body_limit = app.cfg.server.max_request_body_bytes.min(110 * 1024 * 1024) as usize;
    Router::new()
        .merge(clients)
        .merge(admins)
        .route("/admin", get(|| async { Redirect::permanent("/admin/") }))
        .route("/admin/", get(admin::index))
        .route("/admin/app.js", get(admin::app_js))
        .route("/admin/ws/pty/{id}", get(admin::websocket))
        .route("/healthz", get(|| async { Json(json!({"status":"ok"})) }))
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics::get))
        .fallback(|| async { ApiError::missing() })
        .method_not_allowed_fallback(|| async {
            ApiError::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "method_not_allowed",
                "Method not allowed",
            )
        })
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(middleware::from_fn_with_state(app.clone(), draining))
        .layer(middleware::from_fn(traceparent_middleware))
        .with_state(app)
}

async fn traceparent_middleware(request: Request, next: Next) -> Response {
    let incoming = request
        .headers()
        .get("traceparent")
        .and_then(|value| value.to_str().ok())
        .and_then(TraceContext::parse);
    let span = tracing::info_span!(
        "http_request",
        method = %request.method(),
        path = %request.uri().path(),
        traceparent = incoming.as_ref().map(TraceContext::to_header_value).as_deref().unwrap_or("")
    );
    let mut response = next.run(request).instrument(span).await;
    if let Some(ctx) = incoming
        && let Ok(val) = HeaderValue::from_str(&ctx.to_header_value())
    {
        response
            .headers_mut()
            .insert(HeaderName::from_static("traceparent"), val);
    }
    response
}

async fn draining(State(app): State<App>, request: Request, next: Next) -> Result<Response> {
    if app.stopping.load(Ordering::Acquire)
        && !matches!(request.uri().path(), "/readyz" | "/healthz")
    {
        return Err(ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "shutting_down",
            "Server is shutting down",
        ));
    }
    if (request.uri().path() == "/admin" || request.uri().path().starts_with("/admin/"))
        && !request
            .extensions()
            .get::<ConnectInfo<SocketAddr>>()
            .is_some_and(|peer| {
                let ip = peer.0.ip().to_canonical();
                (app.cfg.server.admin_allow_loopback && ip.is_loopback())
                    || app
                        .cfg
                        .server
                        .admin_proxy_ip
                        .map_or_else(|| ip.is_loopback(), |proxy| ip == proxy.to_canonical())
            })
    {
        return Err(auth_mw::unauthorized());
    }
    let response = next.run(request).await;
    if response.status().is_client_error()
        && !response
            .headers()
            .get(header::CONTENT_TYPE)
            .is_some_and(|kind| kind.as_bytes().starts_with(b"application/json"))
    {
        return Err(ApiError::new(
            response.status(),
            "invalid_request",
            "Request could not be processed",
        ));
    }
    Ok(response)
}

async fn ready(State(app): State<App>) -> Response {
    let shutting_down = app.stopping.load(Ordering::Acquire);
    let db = !shutting_down
        && tokio::time::timeout(
            std::time::Duration::from_secs(1),
            sqlx::query("SELECT 1").execute(&app.db),
        )
        .await
        .is_ok_and(|result| result.is_ok());
    let ready = db && lifecycle::host_ready(&app.cfg, &app.preflight);
    let status = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let mut body = json!(app.preflight);
    body["ready"] = json!(ready);
    body["database_ok"] = json!(db);
    body["shutting_down"] = json!(shutting_down);
    (status, Json(body)).into_response()
}

#[cfg(test)]
mod trace_tests {
    use super::*;
    use axum::{body::Body, routing::get};
    use tower::ServiceExt as _;

    #[tokio::test]
    async fn http_middleware_echoes_valid_traceparent_and_rejects_malformed()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let app = Router::new()
            .route("/probe", get(|| async { "ok" }))
            .layer(middleware::from_fn(traceparent_middleware));

        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/probe")
                    .header("traceparent", tp)
                    .body(Body::empty())?,
            )
            .await?;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get("traceparent")
                .and_then(|v| v.to_str().ok()),
            Some(tp)
        );

        let bad_resp = app
            .oneshot(
                Request::builder()
                    .uri("/probe")
                    .header("traceparent", "invalid-traceparent")
                    .body(Body::empty())?,
            )
            .await?;
        assert!(bad_resp.headers().get("traceparent").is_none());
        Ok(())
    }
}
