use agenthub_auth::secrets::{parse_bearer_token, verify_client_secret};
use agenthub_db::clients::{Client, active_by_key};
use axum::{
    extract::{Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::Next,
    response::Response,
};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{
    App,
    error::{ApiError, Result},
};

pub struct TenantPrincipal(pub Client);

impl TenantPrincipal {
    pub fn require(&self, scopes: &[&str]) -> Result<()> {
        if scopes
            .iter()
            .any(|scope| self.0.scopes.iter().any(|actual| actual == scope))
        {
            Ok(())
        } else {
            Err(ApiError::denied("Missing required scope"))
        }
    }
}

pub async fn client(State(app): State<App>, mut request: Request, next: Next) -> Result<Response> {
    let (key, secret) = header_str(request.headers(), header::AUTHORIZATION.as_str())
        .and_then(|value| parse_bearer_token(value).ok())
        .ok_or_else(unauthorized)?;
    let client = active_by_key(&app.db, key)
        .await?
        .ok_or_else(unauthorized)?;
    if !verify_client_secret(&app.pepper, secret, &client.secret_hmac) {
        return Err(unauthorized());
    }
    request
        .extensions_mut()
        .insert(std::sync::Arc::new(TenantPrincipal(client)));
    Ok(next.run(request).await)
}

#[derive(Clone)]
pub struct Admin(pub String);

pub fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

pub fn unauthorized() -> ApiError {
    ApiError::new(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "Authentication required",
    )
}

pub fn verified(headers: &HeaderMap) -> Result<()> {
    if header_str(headers, "x-admin-client-verify") != Some("SUCCESS") {
        return Err(unauthorized());
    }
    Ok(())
}

pub fn identity(headers: &HeaderMap) -> Result<Admin> {
    verified(headers)?;
    let dn = header_str(headers, "x-admin-client-dn")
        .filter(|value| !value.is_empty())
        .ok_or_else(unauthorized)?;
    Ok(Admin(dn.into()))
}

pub async fn admin(State(app): State<App>, mut request: Request, next: Next) -> Result<Response> {
    verified(request.headers())?;
    let token = header_str(request.headers(), "x-admin-token").ok_or_else(unauthorized)?;
    if !bool::from(Sha256::digest(token).ct_eq(&Sha256::digest(app.admin_token.expose()))) {
        return Err(unauthorized());
    }
    let user = header_str(request.headers(), "x-admin-client-dn")
        .unwrap_or_default()
        .to_owned();
    request.extensions_mut().insert(Admin(user));
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    Ok(response)
}
