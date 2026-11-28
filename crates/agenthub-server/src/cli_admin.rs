use std::{
    io::{self, BufRead, Write},
    path::Path,
    time::Duration,
};

use agenthub_auth::secrets::resolve_secret_ref;
use agenthub_core::config::AgentHubConfig;
use reqwest::{Client, Method, RequestBuilder};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::ServerResult;

pub fn resolve_healthcheck_url(explicit: Option<&str>) -> String {
    if let Some(url) = explicit {
        return url.to_owned();
    }
    if let Ok(raw) = std::env::var("AGENTHUB_SERVER_BIND_ADDR")
        && let Ok(addr) = raw.parse::<std::net::SocketAddr>()
    {
        let host = if addr.ip().is_unspecified() {
            "127.0.0.1".to_owned()
        } else if addr.ip().is_ipv6() {
            format!("[{}]", addr.ip())
        } else {
            addr.ip().to_string()
        };
        return format!("http://{host}:{}/healthz", addr.port());
    }
    "http://127.0.0.1:8080/healthz".to_owned()
}

pub async fn healthcheck(url: Option<&str>) -> ServerResult<()> {
    let url = resolve_healthcheck_url(url);
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3))
        .build()?;
    let response = client.get(&url).send().await?;
    if !response.status().is_success() {
        return Err(io::Error::other(format!("healthcheck returned {}", response.status())).into());
    }
    Ok(())
}

pub async fn models(config: &Path, api_url: Option<&str>) -> ServerResult<()> {
    let models = AdminClient::from_config(config, api_url)?
        .request(Method::GET, "/admin/api/models")
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    println!("{}", serde_json::to_string_pretty(&models)?);
    Ok(())
}

struct AdminClient {
    http: Client,
    base_url: String,
    token: String,
}

impl AdminClient {
    fn from_config(config_path: &Path, api_url: Option<&str>) -> ServerResult<Self> {
        let cfg = crate::load_config(config_path)?;
        let token = resolve_admin_token(&cfg)?;
        let base_url = resolve_base_url(&cfg, api_url);
        let http = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            http,
            base_url,
            token,
        })
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        let url = format!("{}{path}", self.base_url.trim_end_matches('/'));
        self.http
            .request(method, url)
            .header("x-admin-client-verify", "SUCCESS")
            .header("x-admin-client-dn", "cli-operator")
            .header("x-admin-token", &self.token)
    }
}

pub fn resolve_base_url(cfg: &AgentHubConfig, explicit: Option<&str>) -> String {
    if let Some(url) = explicit {
        return url.trim_end_matches('/').to_owned();
    }
    let addr = cfg.server.bind_addr;
    let host = if addr.ip().is_unspecified() {
        "127.0.0.1".to_owned()
    } else if addr.ip().is_ipv6() {
        format!("[{}]", addr.ip())
    } else {
        addr.ip().to_string()
    };
    format!("http://{host}:{}", addr.port())
}

fn resolve_admin_token(cfg: &AgentHubConfig) -> ServerResult<String> {
    if let Ok(secret) = resolve_secret_ref(&cfg.server.admin_token_secret_ref) {
        return Ok(secret.expose().to_owned());
    }
    if let Ok(token) = std::env::var("AGENTHUB_ADMIN_TOKEN")
        && !token.is_empty()
    {
        return Ok(token);
    }
    Err(io::Error::other("admin token unavailable (check AGENTHUB_ADMIN_TOKEN)").into())
}

#[derive(Deserialize)]
struct AccountRow {
    id: String,
    provider: String,
    email_label: String,
    status: String,
    contract_tier: String,
    default_quota_scope_id: String,
}

#[derive(Deserialize)]
struct AccountsList {
    data: Vec<AccountRow>,
    node_id: String,
}

#[derive(Deserialize)]
struct AuthView {
    session_id: String,
    flow_type: String,
    state: String,
    auth_url: Option<String>,
    user_code: Option<String>,
    callback_port: Option<u16>,
}

pub fn default_flow_for_provider(provider: &str) -> ServerResult<&'static str> {
    match provider {
        "grok" | "codex" => Ok("device_code"),
        "agy" | "gemini" => Ok("pty_code_paste"),
        other => Err(io::Error::other(format!(
            "provider '{other}' does not support interactive CLI OAuth login"
        ))
        .into()),
    }
}

async fn fetch_accounts(admin: &AdminClient) -> ServerResult<AccountsList> {
    let resp = admin
        .request(Method::GET, "/admin/api/accounts")
        .send()
        .await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(
            io::Error::other(format!("GET /admin/api/accounts failed ({status}): {body}")).into(),
        );
    }
    Ok(resp.json().await?)
}

fn find_account<'a>(list: &'a AccountsList, target: &str) -> ServerResult<&'a AccountRow> {
    list.data
        .iter()
        .find(|row| row.id == target || row.email_label.eq_ignore_ascii_case(target))
        .ok_or_else(|| {
            io::Error::other(format!(
                "account '{target}' not found on node '{}' (run `accounts list` to see available accounts)",
                list.node_id
            ))
            .into()
        })
}

pub async fn accounts_list(config: &Path, api_url: Option<&str>) -> ServerResult<()> {
    let admin = AdminClient::from_config(config, api_url)?;
    let list = fetch_accounts(&admin).await?;
    println!("Node: {} ({} accounts)", list.node_id, list.data.len());
    for row in list.data {
        let flow = default_flow_for_provider(&row.provider).unwrap_or("-");
        println!(
            "  {}  provider={:<6} status={:<12} tier={:<21} scope={:<16} default_flow={}  email={}",
            row.id,
            row.provider,
            row.status,
            row.contract_tier,
            row.default_quota_scope_id,
            flow,
            row.email_label
        );
    }
    Ok(())
}

pub async fn accounts_probe(
    config: &Path,
    api_url: Option<&str>,
    account: &str,
) -> ServerResult<()> {
    let admin = AdminClient::from_config(config, api_url)?;
    let list = fetch_accounts(&admin).await?;
    let row = find_account(&list, account)?;
    let resp = admin
        .request(
            Method::POST,
            &format!("/admin/api/accounts/{}/probe", row.id),
        )
        .send()
        .await?;
    let status = resp.status();
    let body: Value = resp.json().await?;
    if !status.is_success() {
        return Err(io::Error::other(format!("probe failed ({status}): {body}")).into());
    }
    println!("{}", serde_json::to_string_pretty(&body)?);
    Ok(())
}

pub async fn cleanup_run(config: &Path, api_url: Option<&str>) -> ServerResult<()> {
    let admin = AdminClient::from_config(config, api_url)?;
    let resp = admin
        .request(Method::POST, "/admin/api/maintenance/cleanup")
        .send()
        .await?;
    let status = resp.status();
    let body: Value = resp.json().await?;
    if !status.is_success() {
        return Err(io::Error::other(format!("cleanup failed ({status}): {body}")).into());
    }
    println!("{}", serde_json::to_string_pretty(&body)?);
    Ok(())
}

pub async fn auth_login(
    config: &Path,
    api_url: Option<&str>,
    account: &str,
    flow: Option<String>,
    refresh: bool,
) -> ServerResult<()> {
    let admin = AdminClient::from_config(config, api_url)?;
    let list = fetch_accounts(&admin).await?;
    let row = find_account(&list, account)?;
    let chosen_flow = match flow.as_deref() {
        Some(explicit) => explicit,
        None => default_flow_for_provider(&row.provider)?,
    };
    let use_refresh = refresh || matches!(row.status.as_str(), "ACTIVE" | "AUTH_EXPIRED");
    let action = if use_refresh { "refresh" } else { "activate" };

    println!(
        "Starting {chosen_flow} {action} for {} ({}, status={})...",
        row.email_label, row.provider, row.status
    );
    let resp = admin
        .request(
            Method::POST,
            &format!("/admin/api/accounts/{}/{action}", row.id),
        )
        .json(&json!({"flow_type": chosen_flow}))
        .send()
        .await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(io::Error::other(format!("failed to start auth ({status}): {body}")).into());
    }
    let mut view: AuthView = resp.json().await?;
    let session_path = format!("/admin/api/auth/{}", view.session_id);

    // PTY flows return STARTING immediately while the CLI boots and prints the OAuth URL.
    while view.state == "STARTING" {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let poll = admin.request(Method::GET, &session_path).send().await?;
        if !poll.status().is_success() {
            let status = poll.status();
            let body = poll.text().await.unwrap_or_default();
            return Err(
                io::Error::other(format!("auth session poll failed ({status}): {body}")).into(),
            );
        }
        view = poll.json().await?;
    }

    if view.state == "WAITING_USER" {
        if let Some(url) = &view.auth_url {
            println!("\nOpen this URL in your browser:\n  {url}\n");
        }
        match view.flow_type.as_str() {
            "device_code" => {
                if let Some(code) = &view.user_code {
                    println!("Confirm this user code:\n  {code}\n");
                }
                println!("Waiting for browser authorization to finish...");
            }
            "loopback_relay" => {
                if let Some(port) = view.callback_port {
                    println!(
                        "After approving in browser, paste the full redirect URL (http://localhost:{port}/auth/callback?...) below:"
                    );
                } else {
                    println!("After approving in browser, paste the full callback URL below:");
                }
                let pasted = read_line_prompt("Callback URL> ")?;
                let resp = admin
                    .request(Method::POST, &format!("{session_path}/callback"))
                    .json(&json!({"pasted_url": pasted}))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    return Err(io::Error::other(format!(
                        "callback submission failed ({status}): {body}"
                    ))
                    .into());
                }
            }
            "pty_code_paste" => {
                println!(
                    "After approving in browser, paste the authorization code returned by the provider below:"
                );
                let code = read_line_prompt("Authorization code> ")?;
                let resp = admin
                    .request(Method::POST, &format!("{session_path}/code"))
                    .json(&json!({"code": code}))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    return Err(io::Error::other(format!(
                        "code submission failed ({status}): {body}"
                    ))
                    .into());
                }
            }
            other => {
                return Err(io::Error::other(format!("unsupported flow_type '{other}'")).into());
            }
        }
    }

    loop {
        match view.state.as_str() {
            "SUCCEEDED" => {
                println!(
                    "Authentication succeeded for {} ({})! Account is now ACTIVE.",
                    row.email_label, row.provider
                );
                return Ok(());
            }
            "FAILED" | "EXPIRED" | "CANCELLED" => {
                return Err(io::Error::other(format!(
                    "authentication ended with state {}",
                    view.state
                ))
                .into());
            }
            _ => {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let poll = admin.request(Method::GET, &session_path).send().await?;
                if !poll.status().is_success() {
                    let status = poll.status();
                    let body = poll.text().await.unwrap_or_default();
                    return Err(io::Error::other(format!(
                        "auth session poll failed ({status}): {body}"
                    ))
                    .into());
                }
                view = poll.json().await?;
            }
        }
    }
}

fn read_line_prompt(prompt: &str) -> ServerResult<String> {
    print!("{prompt}");
    io::stdout().flush()?;
    let mut line = String::new();
    let stdin = io::stdin();
    stdin.lock().read_line(&mut line)?;
    let trimmed = line.trim().to_owned();
    if trimmed.is_empty() {
        return Err(io::Error::other("empty input").into());
    }
    Ok(trimmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_flows_match_provider_capabilities() -> ServerResult<()> {
        assert_eq!(default_flow_for_provider("grok")?, "device_code");
        assert_eq!(default_flow_for_provider("codex")?, "device_code");
        assert_eq!(default_flow_for_provider("agy")?, "pty_code_paste");
        assert_eq!(default_flow_for_provider("gemini")?, "pty_code_paste");
        assert!(default_flow_for_provider("openai_compatible").is_err());
        Ok(())
    }

    #[test]
    fn resolve_base_url_normalizes_unspecified_bind_addr() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut cfg: AgentHubConfig =
            toml::from_str(include_str!("../../../config/agenthub.example.toml"))?;
        cfg.server.bind_addr = "0.0.0.0:8080".parse()?;
        assert_eq!(resolve_base_url(&cfg, None), "http://127.0.0.1:8080");
        assert_eq!(
            resolve_base_url(&cfg, Some("http://172.29.246.2:8080/")),
            "http://172.29.246.2:8080"
        );
        Ok(())
    }
}
