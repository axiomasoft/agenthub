use agenthub_auth::{AuthFlowType, AuthManager, AuthSessionView, pty_flow::PtyWsBridgeHandle};
use agenthub_core::{
    AuthSessionId, TenantId,
    models::{AccountPolicy, AccountStatus, AgentPreset, ContractTier, ProviderKind},
};
use agenthub_db::{accounts, lease::ProfileOwner, presets, ws_tickets};
use agenthub_runners::prober::{self, ProbeTrigger};
use axum::{
    Extension, Json,
    extract::{
        Path, Query, State, WebSocketUpgrade,
        rejection::JsonRejection,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode, header},
    response::{Html, IntoResponse, Response},
};
use chrono::{TimeDelta, Utc};
use rand::{RngCore, rngs::OsRng};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    App,
    auth_mw::{self, Admin, header_str},
    error::{ApiError, Result},
    execution::SandboxResources,
    lifecycle, storage,
};

const HTML: &str = include_str!("../../../../assets/admin/index.html");
const JS: &str = include_str!("../../../../assets/admin/app.js");

pub async fn index(headers: HeaderMap) -> Result<Response> {
    auth_mw::verified(&headers)?;
    Ok(([
        (header::CONTENT_SECURITY_POLICY,"default-src 'self'; style-src 'self' 'unsafe-inline'; connect-src 'self' wss:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"),
        (header::CACHE_CONTROL,"no-store"),
        (header::REFERRER_POLICY,"no-referrer"),
        (header::X_CONTENT_TYPE_OPTIONS,"nosniff"),
    ],Html(HTML)).into_response())
}

pub async fn app_js(headers: HeaderMap) -> Result<Response> {
    auth_mw::verified(&headers)?;
    Ok((
        [
            (
                header::CONTENT_TYPE,
                "application/javascript; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "no-store"),
        ],
        JS,
    )
        .into_response())
}

pub async fn list_accounts(State(app): State<App>) -> Result<Json<Value>> {
    let data:Vec<Value> = sqlx::query_scalar("SELECT to_jsonb(a)-ARRAY['profile_dir','secret_ref','metadata','lease_generation','auth_generation']::text[]
        FROM cli_accounts a ORDER BY created_at DESC,id LIMIT 200").fetch_all(&app.db).await?;
    Ok(Json(json!({"data":data,"node_id":app.cfg.server.node_id})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountBody {
    provider: ProviderKind,
    contract_tier: ContractTier,
    email_label: String,
    node_id: String,
    owner_tenant_id: Option<TenantId>,
    #[serde(default)]
    allowed_tenants: Vec<TenantId>,
    #[serde(default)]
    allow_shared_tenants: bool,
    #[serde(default)]
    allow_auto_failover_on_429: bool,
    #[serde(default)]
    allow_background_probe: bool,
    #[serde(default)]
    allow_external_data_egress: bool,
    default_quota_scope_id: String,
    #[serde(default)]
    allowed_models: Vec<String>,
    #[serde(default)]
    denied_models: Vec<String>,
}

fn is_definitive_db_rejection(err: &agenthub_db::DbError) -> bool {
    match err {
        agenthub_db::DbError::Invalid(_)
        | agenthub_db::DbError::ApiAccountLabelConflict
        | agenthub_db::DbError::IdempotencyConflict => true,
        agenthub_db::DbError::Sql(sqlx::Error::Database(db_err)) => db_err
            .code()
            .is_some_and(|code| code.starts_with("22") || code.starts_with("23")),
        _ => false,
    }
}

async fn reconcile_create_account_error<F, Fut>(
    err: agenthub_db::DbError,
    created_dir: bool,
    profile_dir: &std::path::Path,
    lookup: F,
) -> std::result::Result<AccountPolicy, agenthub_db::DbError>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<
            Output = std::result::Result<Option<AccountPolicy>, agenthub_db::DbError>,
        >,
{
    if is_definitive_db_rejection(&err) {
        if created_dir {
            let _ = crate::storage::remove_dir(profile_dir).await;
        }
        return Err(err);
    }
    match lookup().await {
        Ok(Some(committed)) => Ok(committed),
        Ok(None) => {
            if created_dir {
                let _ = crate::storage::remove_dir(profile_dir).await;
            }
            Err(err)
        }
        Err(_) => Err(err),
    }
}

pub async fn create_account(
    State(app): State<App>,
    body: std::result::Result<Json<AccountBody>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>)> {
    let Json(body) = body?;
    if matches!(
        body.provider,
        ProviderKind::OpenAi | ProviderKind::OpenAiCompatible
    ) || body.node_id != app.cfg.server.node_id
        || body.email_label.trim().is_empty()
        || body.default_quota_scope_id.trim().is_empty()
    {
        return Err(ApiError::invalid(
            "Provide a CLI provider, local node, email label and quota scope",
        ));
    }
    if body.contract_tier == ContractTier::PersonalSubscription
        && (body.allow_shared_tenants || body.owner_tenant_id.is_none())
    {
        return Err(ApiError::denied(
            "Personal subscriptions require an owner tenant and explicit tenant access",
        ));
    }
    let account_id = Uuid::new_v4();
    let policy = AccountPolicy {
        account_id: account_id.into(),
        provider: body.provider,
        contract_tier: body.contract_tier,
        node_id: body.node_id,
        profile_dir: app.cfg.storage.profiles_dir.join(account_id.to_string()),
        secret_ref: None,
        status: AccountStatus::PendingAuth,
        owner_tenant_id: body.owner_tenant_id,
        allowed_tenants: body.allowed_tenants,
        allow_shared_tenants: body.allow_shared_tenants,
        allow_auto_failover_on_429: body.allow_auto_failover_on_429,
        allow_background_probe: body.allow_background_probe,
        allow_external_data_egress: body.allow_external_data_egress,
        quota_scope_id: body.default_quota_scope_id,
        allowed_models: body.allowed_models,
        denied_models: body.denied_models,
        max_reasoning_effort: None,
        max_concurrency: 1,
        lease_generation: 0,
        auth_generation: 0,
        cooldown_until: None,
    };
    let created_dir = if body.provider == ProviderKind::Agy {
        crate::storage::private_dir(&policy.profile_dir).await?;
        if let Err(err) = agenthub_auth::codex_device::configure_agy_settings(&policy.profile_dir) {
            let _ = crate::storage::remove_dir(&policy.profile_dir).await;
            return Err(err.into());
        }
        true
    } else {
        false
    };
    let policy = match accounts::create(&app.db, &policy, &body.email_label).await {
        Ok(()) => policy,
        Err(err) => {
            reconcile_create_account_error(err, created_dir, &policy.profile_dir, || {
                accounts::get_by_id(&app.db, policy.account_id)
            })
            .await?
        }
    };
    let created_at: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT created_at FROM cli_accounts WHERE id=$1")
            .bind(account_id)
            .fetch_one(&app.db)
            .await?;
    Ok((
        StatusCode::CREATED,
        Json(
            json!({"account_id":account_id,"provider":policy.provider,"contract_tier":policy.contract_tier,
        "email_label":body.email_label,"node_id":policy.node_id,"status":policy.status,
        "default_quota_scope_id":policy.quota_scope_id,"created_at":created_at}),
        ),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EligibilityBody {
    allow_shared_tenants: bool,
    allow_auto_failover_on_429: bool,
    allow_background_probe: bool,
    allow_external_data_egress: bool,
}

pub async fn update_eligibility(
    State(app): State<App>,
    Path(id): Path<Uuid>,
    body: std::result::Result<Json<EligibilityBody>, JsonRejection>,
) -> Result<StatusCode> {
    let Json(body) = body?;
    let account = accounts::get(&app.db, id.into()).await?;
    if body.allow_shared_tenants && account.contract_tier == ContractTier::PersonalSubscription {
        return Err(ApiError::denied(
            "Personal subscriptions cannot enable shared tenants",
        ));
    }
    sqlx::query("UPDATE cli_accounts SET allow_shared_tenants=$2,allow_auto_failover_on_429=$3,
        allow_background_probe=$4,allow_external_data_egress=$5,updated_at=clock_timestamp() WHERE id=$1")
        .bind(id).bind(body.allow_shared_tenants).bind(body.allow_auto_failover_on_429).bind(body.allow_background_probe)
        .bind(body.allow_external_data_egress).execute(&app.db).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn probe(State(app): State<App>, Path(id): Path<Uuid>) -> Result<Json<Value>> {
    let account = accounts::get(&app.db, id.into()).await?;
    let bundle = lifecycle::bundle(&app.cfg, account.provider)
        .ok_or_else(|| ApiError::invalid("CLI bundle is disabled"))?;
    let sandbox = SandboxResources::new(&app, bundle)?;
    let owner = ProfileOwner {
        account_id: id.into(),
        node_id: app.cfg.server.node_id.clone(),
        owner_instance: app.owner.clone(),
        cgroup_path: sandbox
            .sandbox
            .leaf
            .as_ref()
            .map(|leaf| leaf.path.to_string_lossy().into_owned()),
        ttl_secs: app
            .cfg
            .leases
            .ttl_secs
            .try_into()
            .map_err(|_| ApiError::internal())?,
    };
    let deadline = std::time::Duration::from_secs(app.cfg.timeouts.probe_rpc_timeout_secs);
    let result = prober::probe_cancellable_with_warm(
        &app.db,
        &owner,
        &sandbox.sandbox,
        ProbeTrigger::Admin,
        deadline,
        &app.stop,
        Some(&app.warm_workers),
    )
    .await?;
    let windows: Vec<_> = result.into_iter().flat_map(|result|result.windows)
        .map(|window|json!({"group":window.group,"seconds":window.seconds,"used_fraction":window.used_fraction,"resets_at":window.resets_at})).collect();
    Ok(Json(json!({"windows":windows})))
}

pub async fn list_presets(State(app): State<App>) -> Result<Json<Value>> {
    let data:Vec<Value> = sqlx::query_scalar("SELECT jsonb_build_object('slug',slug,'version',version,'title',title,'created_at',created_at)
        FROM agent_presets WHERE is_latest ORDER BY slug LIMIT 200").fetch_all(&app.db).await?;
    Ok(Json(json!({"data":data})))
}

pub async fn publish_preset(
    State(app): State<App>,
    Path(slug): Path<String>,
    body: std::result::Result<Json<Value>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>)> {
    let Json(mut body) = body?;
    if slug.is_empty()
        || slug.len() > 128
        || !slug
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err(ApiError::invalid("Invalid preset slug"));
    }
    let dto = body
        .as_object_mut()
        .ok_or_else(|| ApiError::invalid("Expected a preset object"))?;
    let supported = [
        "title",
        "system_prompt",
        "preferred_models",
        "reasoning_effort",
        "max_reasoning_effort",
        "sandbox_policy",
        "allowed_tools",
        "skills_enabled",
        "mcp_servers",
        "default_json_schema",
        "max_repair_turns",
        "capability_packs",
        "validators",
        "validator_config",
        "repair_prompt_template",
    ];
    if let Some(name) = dto.keys().find(|name| !supported.contains(&name.as_str())) {
        return Err(ApiError::unsupported(name));
    }
    dto.insert("slug".into(), json!(slug));
    dto.insert("version".into(), json!(1));
    let mut preset: AgentPreset =
        serde_json::from_value(body).map_err(|_| ApiError::invalid("Invalid preset parameters"))?;
    if let Some(schema) = &preset.default_json_schema
        && schema.to_string().len() as u64 > app.cfg.ingest_limits.max_schema_bytes
    {
        return Err(storage::too_large());
    }
    agenthub_core::PresetLoader::validate(&preset)?;
    crate::lifecycle::validate_preset_against_config(&app.cfg, &preset, &app.skill_resolver)
        .map_err(|e| {
            ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_preset",
                e.to_string(),
            )
        })?;
    let version = presets::publish(&app.db, &preset).await?;
    preset.version = version;
    let hash =
        super::documents::hash(serde_json::to_value(&preset).map_err(|_| ApiError::internal())?);
    let created_at: chrono::DateTime<Utc> =
        sqlx::query_scalar("SELECT created_at FROM agent_presets WHERE slug=$1 AND version=$2")
            .bind(&slug)
            .bind(version)
            .fetch_one(&app.db)
            .await?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"slug":slug,"version":version,"title":preset.title,
        "effective_preset_hash":format!("sha256:{hash}"),"created_at":created_at})),
    ))
}

pub async fn list_jobs(State(app): State<App>) -> Result<Json<Value>> {
    let data:Vec<Value> = sqlx::query_scalar("SELECT jsonb_build_object('job_id',id,'tenant_id',tenant_id,'node_id',node_id,
        'status',status,'resolved_route',resolved_route,'preset_slug',preset_slug,'preset_version',preset_version,'created_at',created_at)
        FROM execution_jobs ORDER BY created_at DESC,id LIMIT 200").fetch_all(&app.db).await?;
    Ok(Json(json!({"data":data})))
}

pub async fn cleanup(State(app): State<App>) -> Result<Json<lifecycle::CleanupReport>> {
    let report = lifecycle::clean_retention(&app)
        .await
        .map_err(|_| ApiError::internal())?;
    Ok(Json(report))
}

fn manager(app: &App) -> Result<&AuthManager> {
    app.auth.as_ref().ok_or_else(|| {
        ApiError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "auth_unavailable",
            "Auth sandbox unavailable",
        )
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Activation {
    flow_type: String,
}
fn flow(value: &str) -> Result<AuthFlowType> {
    match value {
        "device_code" => Ok(AuthFlowType::DeviceCode),
        "loopback_relay" => Ok(AuthFlowType::LoopbackRelay),
        "pty_code_paste" => Ok(AuthFlowType::PtyCodePaste),
        _ => Err(ApiError::invalid("Unknown OAuth flow")),
    }
}

pub async fn activate(
    State(app): State<App>,
    Extension(admin): Extension<Admin>,
    Path(id): Path<Uuid>,
    body: std::result::Result<Json<Activation>, JsonRejection>,
) -> Result<Json<AuthSessionView>> {
    let Json(body) = body?;
    if admin.0.is_empty() {
        return Err(auth_mw::unauthorized());
    }
    Ok(Json(
        manager(&app)?
            .start_activation(id.into(), flow(&body.flow_type)?, &admin.0)
            .await?,
    ))
}

pub async fn refresh(
    State(app): State<App>,
    Extension(admin): Extension<Admin>,
    Path(id): Path<Uuid>,
    body: std::result::Result<Json<Activation>, JsonRejection>,
) -> Result<Json<AuthSessionView>> {
    let Json(body) = body?;
    if admin.0.is_empty() {
        return Err(auth_mw::unauthorized());
    }
    Ok(Json(
        manager(&app)?
            .start_refresh(id.into(), flow(&body.flow_type)?, &admin.0)
            .await?,
    ))
}

async fn owner(
    app: &App,
    id: Uuid,
    admin: &Admin,
) -> Result<(String, String, chrono::DateTime<Utc>)> {
    if admin.0.is_empty() {
        return Err(auth_mw::unauthorized());
    }
    sqlx::query_as("SELECT flow_type,state,expires_at FROM auth_sessions WHERE id=$1 AND initiated_by=$2 AND node_id=$3")
        .bind(id).bind(&admin.0).bind(&app.cfg.server.node_id).fetch_optional(&app.db).await?.ok_or_else(ApiError::missing)
}

pub async fn session(
    State(app): State<App>,
    Extension(admin): Extension<Admin>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>> {
    let (flow_type, state, expires_at) = owner(&app, id, &admin).await?;
    if let Some(view) = app
        .auth
        .as_ref()
        .and_then(|auth| auth.session_view(id.into()).ok())
    {
        return Ok(Json(
            serde_json::to_value(view).map_err(|_| ApiError::internal())?,
        ));
    }
    Ok(Json(
        json!({"session_id":id,"flow_type":flow_type,"state":state,"expires_at":expires_at,
        "auth_url":null,"user_code":null,"callback_port":null}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Callback {
    pasted_url: String,
}
pub async fn callback(
    State(app): State<App>,
    Extension(admin): Extension<Admin>,
    Path(id): Path<Uuid>,
    body: std::result::Result<Json<Callback>, JsonRejection>,
) -> Result<Json<AuthSessionView>> {
    let (flow, state, _) = owner(&app, id, &admin).await?;
    if flow != "loopback_relay" || state != "WAITING_USER" {
        return Err(ApiError::invalid(
            "OAuth callback session is expired or consumed",
        ));
    }
    let Json(body) = body?;
    let result = manager(&app)?
        .submit_callback_url(id.into(), &body.pasted_url)
        .await;
    match result {
        Err(agenthub_auth::AuthError::NotFound(_)) => {
            Err(ApiError::invalid("OAuth callback session is unavailable"))
        }
        result => Ok(Json(result?)),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OAuthCode {
    code: String,
}
pub async fn code(
    State(app): State<App>,
    Extension(admin): Extension<Admin>,
    Path(id): Path<Uuid>,
    body: std::result::Result<Json<OAuthCode>, JsonRejection>,
) -> Result<Json<AuthSessionView>> {
    owner(&app, id, &admin).await?;
    let Json(body) = body?;
    Ok(Json(
        manager(&app)?.submit_code(id.into(), &body.code).await?,
    ))
}

pub async fn cancel_auth(
    State(app): State<App>,
    Extension(admin): Extension<Admin>,
    Path(id): Path<Uuid>,
) -> Result<StatusCode> {
    owner(&app, id, &admin).await?;
    manager(&app)?.cancel_session(id.into()).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn issue_ticket(
    State(app): State<App>,
    Extension(admin): Extension<Admin>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>> {
    let (flow, state, deadline) = owner(&app, id, &admin).await?;
    if flow != "pty_code_paste"
        || !matches!(state.as_str(), "STARTING" | "WAITING_USER")
        || deadline <= Utc::now()
    {
        return Err(ApiError::conflict("PTY session is unavailable"));
    }
    let mut bytes = [0; 32];
    OsRng
        .try_fill_bytes(&mut bytes)
        .map_err(|_| ApiError::internal())?;
    let ticket = format!("wst_{}", hex::encode(bytes));
    let expires_at = (Utc::now() + TimeDelta::seconds(30)).min(deadline);
    ws_tickets::issue(
        &app.db,
        &storage::digest(ticket.as_bytes()),
        &admin.0,
        id.into(),
        expires_at,
    )
    .await?;
    Ok(Json(
        json!({"ticket":ticket,"auth_session_id":id,"expires_at":expires_at,
        "ws_url":format!("/admin/ws/pty/{id}?ticket={ticket}")}),
    ))
}

#[derive(Deserialize)]
pub struct Ticket {
    ticket: String,
}

pub async fn websocket(
    State(app): State<App>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    ticket: std::result::Result<Query<Ticket>, axum::extract::rejection::QueryRejection>,
    ws: std::result::Result<
        WebSocketUpgrade,
        axum::extract::ws::rejection::WebSocketUpgradeRejection,
    >,
) -> Result<Response> {
    let admin = auth_mw::identity(&headers)?;
    if !header_str(&headers, "origin").is_some_and(|origin| {
        app.cfg
            .server
            .admin_allowed_origins
            .iter()
            .any(|allowed| allowed == origin)
    }) {
        return Err(ApiError::denied("Origin is not allowed"));
    }
    let ws = ws.map_err(|_| ApiError::invalid("WebSocket upgrade required"))?;
    let Query(ticket) = ticket.map_err(|_| ApiError::conflict("Invalid WebSocket ticket"))?;
    if ticket.ticket.len() != 68 {
        return Err(ApiError::conflict("Invalid WebSocket ticket"));
    }
    let session = AuthSessionId(id);
    if ws_tickets::redeem_ticket_once(
        &app.db,
        &storage::digest(ticket.ticket.as_bytes()),
        &admin.0,
        session,
    )
    .await?
    .is_none()
    {
        return Err(ApiError::conflict(
            "WebSocket ticket is invalid, expired or redeemed",
        ));
    }
    let bridge = manager(&app)?
        .attach_ws_pty(session)
        .await
        .map_err(|_| ApiError::conflict("PTY is unavailable or already attached"))?;
    let stop = app.stop.clone();
    Ok(ws
        .max_frame_size(4096)
        .max_message_size(4096)
        .on_upgrade(move |socket| bridge_pty(socket, bridge, stop)))
}

async fn bridge_pty(mut socket: WebSocket, mut pty: PtyWsBridgeHandle, stop: CancellationToken) {
    loop {
        tokio::select! {
            () = stop.cancelled() => break,
            output = pty.read() => match output {
                Ok(data) => {
                    let send = socket.send(Message::Binary(data.into()));
                    if !tokio::time::timeout(std::time::Duration::from_secs(5),send).await.is_ok_and(|value|value.is_ok()) { break; }
                }
                Err(_) => break,
            },
            message = socket.recv() => {
                let write = match message {
                    Some(Ok(Message::Text(data))) => pty.write(data.as_bytes()).await,
                    Some(Ok(Message::Binary(data))) => pty.write(&data).await,
                    Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                    _ => break,
                };
                if write.is_err() { break; }
            }
        }
    }
    let _ = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        socket.send(Message::Close(None)),
    )
    .await;
}

pub async fn models(State(app): State<App>) -> Result<Json<Value>> {
    Ok(Json(
        json!({"data":agenthub_db::catalog::list_models(&app.db).await?}),
    ))
}
pub async fn put_model(
    State(app): State<App>,
    Path((provider, model)): Path<(String, String)>,
    Json(mut body): Json<Value>,
) -> Result<StatusCode> {
    let obj = body
        .as_object_mut()
        .ok_or_else(|| ApiError::invalid("Expected a model object"))?;
    obj.insert("provider".into(), provider.into());
    obj.insert("model_id".into(), model.into());
    let model = serde_json::from_value(body).map_err(|_| ApiError::invalid("Invalid model"))?;
    agenthub_db::catalog::put_model(&app.db, &model).await?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn delete_model(
    State(app): State<App>,
    Path((provider, model)): Path<(String, String)>,
) -> Result<StatusCode> {
    agenthub_db::catalog::delete_model(&app.db, &provider, &model).await?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn put_policy(
    State(app): State<App>,
    Path((id, model)): Path<(Uuid, String)>,
    Json(policy): Json<agenthub_db::catalog::AccountModelPolicy>,
) -> Result<StatusCode> {
    agenthub_db::catalog::put_policy(&app.db, id.into(), &model, &policy).await?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn get_policy(
    State(app): State<App>,
    Path((id, model)): Path<(Uuid, String)>,
) -> Result<Json<Value>> {
    let row = sqlx::query_scalar(
        "SELECT to_jsonb(p) FROM account_model_policy p WHERE account_id=$1 AND model_id=$2",
    )
    .bind(id)
    .bind(model)
    .fetch_optional(&app.db)
    .await?
    .ok_or_else(ApiError::missing)?;
    Ok(Json(row))
}
pub async fn delete_policy(
    State(app): State<App>,
    Path((id, model)): Path<(Uuid, String)>,
) -> Result<StatusCode> {
    agenthub_db::catalog::delete_policy(&app.db, id.into(), &model).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn create_account_initializes_agy_profile_before_touching_database()
    -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let dir = tempfile::tempdir()?;
        let blocked_profiles_root = dir.path().join("profiles-is-a-file");
        std::fs::write(&blocked_profiles_root, b"not-a-directory")?;

        let mut cfg: agenthub_core::config::AgentHubConfig =
            toml::from_str(include_str!("../../../../config/agenthub.example.toml"))?;
        cfg.server.node_id = "node-test".into();
        cfg.storage.profiles_dir = blocked_profiles_root;

        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool.close().await;
        let app = crate::app_for_config(cfg.clone(), pool)?;

        let body = serde_json::json!({
            "provider": "agy",
            "contract_tier": "personal_subscription",
            "email_label": "agy-fail-test@example.com",
            "node_id": "node-test",
            "owner_tenant_id": Uuid::new_v4(),
            "default_quota_scope_id": "scope-gemini"
        });
        let err = create_account(State(app), Ok(Json(serde_json::from_value(body.clone())?)))
            .await
            .err()
            .ok_or("expected profile init failure")?;
        // Failed on filesystem profile initialization, NOT on the closed database pool.
        assert_ne!(err.code, "storage_unavailable");

        // When profile init succeeds and DB insert + reconciliation lookup both fail (outcome unknown),
        // the created profile directory must be preserved.
        let mut cfg2 = cfg;
        cfg2.storage.profiles_dir = dir.path().join("profiles-ok");
        std::fs::create_dir(&cfg2.storage.profiles_dir)?;
        let pool2 = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/nonexistent")?;
        pool2.close().await;
        let app2 = crate::app_for_config(cfg2.clone(), pool2)?;
        let resp2 = create_account(State(app2), Ok(Json(serde_json::from_value(body)?))).await;
        assert!(resp2.is_err());
        assert_eq!(
            std::fs::read_dir(&cfg2.storage.profiles_dir)?.count(),
            1,
            "profile directory must be preserved when DB outcome is unknown"
        );
        Ok(())
    }

    #[derive(Debug)]
    struct StubDbError {
        code: &'static str,
    }
    impl std::fmt::Display for StubDbError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "stub db error {}", self.code)
        }
    }
    impl std::error::Error for StubDbError {}
    impl sqlx::error::DatabaseError for StubDbError {
        fn message(&self) -> &str {
            "duplicate key"
        }
        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(std::borrow::Cow::Borrowed(self.code))
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync> {
            self
        }
        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::UniqueViolation
        }
    }

    fn sample_policy(profile_dir: std::path::PathBuf) -> AccountPolicy {
        AccountPolicy {
            account_id: Uuid::new_v4().into(),
            provider: ProviderKind::Agy,
            contract_tier: ContractTier::PersonalSubscription,
            node_id: "node-test".into(),
            profile_dir,
            secret_ref: None,
            status: AccountStatus::PendingAuth,
            owner_tenant_id: Some(Uuid::new_v4().into()),
            allowed_tenants: vec![],
            allow_shared_tenants: false,
            allow_auto_failover_on_429: false,
            allow_background_probe: false,
            allow_external_data_egress: false,
            quota_scope_id: "scope-gemini".into(),
            allowed_models: vec![],
            denied_models: vec![],
            max_reasoning_effort: None,
            max_concurrency: 1,
            lease_generation: 0,
            auth_generation: 0,
            cooldown_until: None,
        }
    }

    #[tokio::test]
    async fn reconcile_create_account_error_preserves_or_deletes_profile_dir_correctly()
    -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let root = tempfile::tempdir()?;

        // 1. Definitive rejection (e.g. unique violation 23505) deletes the profile dir without lookup.
        let p1 = root.path().join("definitive");
        std::fs::create_dir(&p1)?;
        let definitive = agenthub_db::DbError::Sql(sqlx::Error::Database(Box::new(StubDbError {
            code: "23505",
        })));
        let res1 = reconcile_create_account_error(definitive, true, &p1, || async {
            panic!("lookup must not run on definitive constraint rejection")
        })
        .await;
        assert!(res1.is_err());
        assert!(
            !p1.exists(),
            "definitive rejection must delete created profile dir"
        );

        // 2. Ambiguous DB error where row IS found in DB: return committed account and preserve dir.
        let p2 = root.path().join("committed");
        std::fs::create_dir(&p2)?;
        let committed = sample_policy(p2.clone());
        let expected_id = committed.account_id;
        let res2 = reconcile_create_account_error(
            agenthub_db::DbError::Sql(sqlx::Error::PoolTimedOut),
            true,
            &p2,
            || async { Ok(Some(committed)) },
        )
        .await?;
        assert_eq!(res2.account_id, expected_id);
        assert!(p2.exists(), "committed account must preserve profile dir");

        // 3. Ambiguous DB error where row is confirmed NOT to exist in DB: delete profile dir.
        let p3 = root.path().join("absent");
        std::fs::create_dir(&p3)?;
        let res3 = reconcile_create_account_error(
            agenthub_db::DbError::Sql(sqlx::Error::PoolTimedOut),
            true,
            &p3,
            || async { Ok(None) },
        )
        .await;
        assert!(res3.is_err());
        assert!(
            !p3.exists(),
            "confirmed absent row must delete created profile dir"
        );

        // 4. Ambiguous DB error where lookup itself fails: preserve profile dir and return error.
        let p4 = root.path().join("unknown-lookup-failed");
        std::fs::create_dir(&p4)?;
        let res4 = reconcile_create_account_error(
            agenthub_db::DbError::Sql(sqlx::Error::PoolTimedOut),
            true,
            &p4,
            || async { Err(agenthub_db::DbError::Sql(sqlx::Error::PoolClosed)) },
        )
        .await;
        assert!(res4.is_err());
        assert!(p4.exists(), "failed lookup must preserve profile dir");

        Ok(())
    }
}
