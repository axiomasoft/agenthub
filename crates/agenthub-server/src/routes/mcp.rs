use std::{convert::Infallible, sync::Arc};

use axum::{
    Extension, Json,
    extract::{State, rejection::JsonRejection},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response, Sse, sse::Event},
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{jobs, openai};
use crate::{
    App,
    auth_mw::TenantPrincipal,
    error::{ApiError, Result},
};

const VERSION: &str = "2025-03-26";

fn check_origin(app: &App, headers: &HeaderMap) -> Result<()> {
    if headers.contains_key(header::ORIGIN)
        && !crate::auth_mw::header_str(headers, header::ORIGIN.as_str()).is_some_and(|origin| {
            app.cfg
                .server
                .mcp_allowed_origins
                .iter()
                .any(|allowed| allowed == origin)
        })
    {
        return Err(ApiError::denied("MCP origin is not allowed"));
    }
    Ok(())
}

pub async fn get(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    headers: HeaderMap,
) -> Result<Response> {
    check_origin(&app, &headers)?;
    client.require(&["mcp:invoke"])?;
    Ok((StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "POST")]).into_response())
}

pub async fn post(
    State(app): State<App>,
    Extension(client): Extension<Arc<TenantPrincipal>>,
    headers: HeaderMap,
    body: std::result::Result<Json<Value>, JsonRejection>,
) -> Result<Response> {
    check_origin(&app, &headers)?;
    client.require(&["mcp:invoke"])?;
    let Json(rpc) = body?;
    if let Value::Array(batch) = rpc {
        if batch.is_empty() {
            return Ok(Json(reply(Value::Null, Err((-32600, "Invalid Request")))).into_response());
        }
        let mut responses = Vec::new();
        for message in batch {
            if let Some(response) = handle(&app, &client, &message).await {
                responses.push(response);
            }
        }
        if responses.is_empty() {
            return Ok(StatusCode::ACCEPTED.into_response());
        }
        let event = Event::default().data(Value::Array(responses).to_string());
        return Ok(Sse::new(futures::stream::iter([Ok::<_, Infallible>(event)])).into_response());
    }
    Ok(match handle(&app, &client, &rpc).await {
        Some(response) => Json(response).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    })
}

async fn handle(app: &App, client: &TenantPrincipal, rpc: &Value) -> Option<Value> {
    let id = rpc.get("id").cloned().unwrap_or(Value::Null);
    let method = rpc["method"].as_str();
    if rpc["jsonrpc"] == "2.0"
        && method.is_none()
        && rpc.get("id").is_some()
        && (id.is_string() || id.is_number() || id.is_null())
        && (rpc.get("result").is_some() ^ rpc.get("error").is_some())
    {
        return None;
    }
    if rpc["jsonrpc"] != "2.0"
        || method.is_none()
        || !(id.is_number() || id.is_string() || id.is_null())
    {
        return Some(reply(id, Err((-32600, "Invalid Request"))));
    }
    rpc.get("id")?;
    let params = &rpc["params"];
    let value = match method {
        Some("initialize") => Ok(
            json!({"protocolVersion":VERSION,"capabilities":{"tools":{"listChanged":false}},
            "serverInfo":{"name":"agenthub","version":env!("CARGO_PKG_VERSION")}}),
        ),
        Some("ping") => Ok(json!({})),
        Some("tools/list") => Ok(json!({"tools":[
            {"name":"list_models","description":"List available gateway models","inputSchema":{"type":"object","properties":{},"additionalProperties":false}},
            {"name":"get_job","description":"Read a job in your tenant","inputSchema":{"type":"object","properties":{"job_id":{"type":"string","format":"uuid"}},"required":["job_id"],"additionalProperties":false}},
            {"name":"get_job_result","description":"Read the committed output of a completed job","inputSchema":{"type":"object","properties":{"job_id":{"type":"string","format":"uuid"}},"required":["job_id"],"additionalProperties":false}},
            {"name":"chat_completions","description":"Run a chat completion","inputSchema":{"type":"object","properties":{"model":{"type":"string"},"messages":{"type":"array","items":{"type":"object"}}},"required":["model","messages"],"additionalProperties":false}}
        ]})),
        Some("tools/call") => call(app, client, params).await,
        _ => Err((-32601, "Method not found")),
    };
    Some(reply(id, value))
}

type RpcResult = std::result::Result<Value, (i32, &'static str)>;
async fn call(app: &App, client: &TenantPrincipal, params: &Value) -> RpcResult {
    let name = params["name"]
        .as_str()
        .ok_or((-32602, "Invalid tool name"))?;
    let args = &params["arguments"];
    let tenant = client.0.tenant_id.into();
    let result = match name {
        "list_models" => Ok(openai::model_list(app, client)),
        "get_job" | "get_job_result" => {
            let id = args["job_id"]
                .as_str()
                .and_then(|id| Uuid::parse_str(id).ok())
                .ok_or((-32602, "Invalid job_id"))?;
            match jobs::find(app, tenant, id.into()).await {
                Ok(job) if name == "get_job_result" => jobs::output(app, &job).await,
                Ok(job) => Ok(job.metadata()),
                Err(error) => Err(error),
            }
        }
        "chat_completions" => {
            if args.get("stream").is_some() {
                return Err((-32602, "Streaming is unavailable for this tool"));
            }
            match openai::submit_chat(app, client, &HeaderMap::new(), args.clone()).await {
                Ok((job, options)) => openai::completed(app, tenant, job.id, &options).await,
                Err(error) => Err(error),
            }
        }
        _ => return Err((-32602, "Unknown tool")),
    };
    let (content, is_error) = match result {
        Ok(content) => (content, false),
        Err(ApiError { code, message, .. }) => (json!({"code":code,"message":message}), true),
    };
    Ok(json!({"content":[{"type":"text","text":content.to_string()}],"isError":is_error}))
}
fn reply(id: Value, value: RpcResult) -> Value {
    match value {
        Ok(result) => json!({"jsonrpc":"2.0","id":id,"result":result}),
        Err((code, message)) => {
            json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
        }
    }
}
