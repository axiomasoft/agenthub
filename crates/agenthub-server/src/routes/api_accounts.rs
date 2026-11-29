use crate::{
    App,
    error::{ApiError, Result},
};
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use serde_json::Value;
use uuid::Uuid;

pub async fn list(State(app): State<App>) -> Result<Json<Vec<Value>>> {
    Ok(Json(agenthub_db::api_accounts::list(&app.db, None).await?))
}

pub async fn get(State(app): State<App>, Path(id): Path<Uuid>) -> Result<Json<Value>> {
    let value = agenthub_db::api_accounts::list(&app.db, Some(id))
        .await?
        .pop()
        .ok_or_else(ApiError::missing)?;
    Ok(Json(value))
}

pub async fn create(
    State(app): State<App>,
    Json(body): Json<Value>,
) -> Result<(StatusCode, Json<Value>)> {
    let value = agenthub_db::api_accounts::write(&app.db, None, body).await?;
    Ok((StatusCode::CREATED, Json(value)))
}

pub async fn patch(
    State(app): State<App>,
    Path(id): Path<Uuid>,
    Json(body): Json<Value>,
) -> Result<Json<Value>> {
    Ok(Json(
        agenthub_db::api_accounts::write(&app.db, Some(id), body).await?,
    ))
}

pub async fn delete(State(app): State<App>, Path(id): Path<Uuid>) -> Result<StatusCode> {
    agenthub_db::api_accounts::disable(&app.db, id).await?;
    Ok(StatusCode::NO_CONTENT)
}
