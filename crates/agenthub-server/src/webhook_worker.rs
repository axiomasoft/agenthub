use std::{
    net::{IpAddr, SocketAddr},
    sync::Arc,
    time::Duration,
};

use agenthub_auth::secrets::{RedactedString, resolve_secret_ref};
use agenthub_core::config::WebhookConfig;
use agenthub_db::{
    DbError,
    outbox::{self, Delivery, DeliveryResult},
};
use async_trait::async_trait;
use futures::{StreamExt, stream};
use hmac::{Hmac, Mac};
use reqwest::StatusCode;
use serde::Serialize;
use sha2::Sha256;
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use url::{Host, Url};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryError {
    Blocked,
    Network,
    Redirect,
}

#[async_trait]
pub trait WebhookTransport: Send + Sync {
    async fn send(
        &self,
        url: &str,
        signature: &str,
        body: Vec<u8>,
    ) -> Result<StatusCode, DeliveryError>;
}

pub struct HttpsTransport {
    pub allowed_host_suffixes: Vec<String>,
    pub timeout: Duration,
}

pub fn validate_url(value: &str, suffixes: &[String]) -> Result<Url, DeliveryError> {
    let url = Url::parse(value).map_err(|_| DeliveryError::Blocked)?;
    let Some(Host::Domain(host)) = url.host() else {
        return Err(DeliveryError::Blocked);
    };
    if value.len() > 4096
        || url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || host.ends_with('.')
        || !suffixes.iter().any(|suffix| {
            let suffix = suffix.trim_start_matches('.').to_ascii_lowercase();
            !suffix.is_empty()
                && (host == suffix
                    || host
                        .strip_suffix(&suffix)
                        .is_some_and(|prefix| prefix.ends_with('.')))
        })
    {
        return Err(DeliveryError::Blocked);
    }
    Ok(url)
}

pub fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(ip.is_loopback()
                || ip.is_private()
                || ip.is_link_local()
                || ip.is_documentation()
                || a == 0
                || a >= 224
                || (a == 100 && (64..=127).contains(&b))
                || (a == 192 && b == 0 && c == 0)
                || (a == 192 && b == 88 && c == 99)
                || (a == 198 && (b == 18 || b == 19)))
        }
        IpAddr::V6(ip) => {
            let parts = ip.segments();
            // Accept global unicast only. Exclude special assignments, tunnels and documentation.
            parts[0] & 0xe000 == 0x2000
                && !(parts[0] == 0x2001 && (parts[1] < 0x0200 || parts[1] == 0x0db8))
                && parts[0] != 0x2002
                && parts[0] != 0x3fff
        }
    }
}

async fn resolve(url: &Url) -> Result<Vec<SocketAddr>, DeliveryError> {
    let host = url.host_str().ok_or(DeliveryError::Blocked)?;
    let port = url.port_or_known_default().ok_or(DeliveryError::Blocked)?;
    let addrs: Vec<_> = tokio::net::lookup_host((host, port))
        .await
        .map_err(|_| DeliveryError::Network)?
        .collect();
    if addrs.is_empty() || addrs.iter().any(|addr| !public_ip(addr.ip())) {
        return Err(DeliveryError::Blocked);
    }
    Ok(addrs)
}

#[async_trait]
impl WebhookTransport for HttpsTransport {
    async fn send(
        &self,
        value: &str,
        signature: &str,
        body: Vec<u8>,
    ) -> Result<StatusCode, DeliveryError> {
        tokio::time::timeout(self.timeout, async {
            let url = validate_url(value, &self.allowed_host_suffixes)?;
            let host = url.host_str().ok_or(DeliveryError::Blocked)?;
            let addrs = resolve(&url).await?;
            let client = reqwest::Client::builder()
                .no_proxy()
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none())
                .timeout(self.timeout)
                .resolve_to_addrs(host, &addrs)
                .build()
                .map_err(|_| DeliveryError::Network)?;
            let status = client
                .post(url)
                .header("Content-Type", "application/json")
                .header("X-AgentHub-Signature-256", signature)
                .body(body)
                .send()
                .await
                .map_err(|_| DeliveryError::Network)?
                .status();
            if status.is_redirection() {
                return Err(DeliveryError::Redirect);
            }
            Ok(status)
        })
        .await
        .map_err(|_| DeliveryError::Network)?
    }
}

#[derive(Serialize)]
struct Payload<'a> {
    event_id: Uuid,
    job_id: Uuid,
    status: &'a str,
}

pub struct WebhookOutboxWorker {
    pub db: PgPool,
    pub config: WebhookConfig,
    pub transport: Arc<dyn WebhookTransport>,
}

impl WebhookOutboxWorker {
    pub async fn run(self, stop: CancellationToken) {
        let mut interval = tokio::time::interval(Duration::from_secs(
            self.config.worker_poll_interval_secs.max(1),
        ));
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                _ = interval.tick() => {
                    if self.deliver_batch().await.is_err() {
                        tracing::warn!("webhook outbox batch failed");
                    }
                }
            }
        }
    }

    pub async fn deliver_batch(&self) -> Result<(), DbError> {
        let worker = Uuid::new_v4().to_string();
        let batch = outbox::claim_pending_batch(
            &self.db,
            self.config.batch_size.min(100) as i64,
            &worker,
            self.config
                .claim_ttl_secs
                .try_into()
                .map_err(|_| DbError::Invalid("webhook claim TTL"))?,
        )
        .await?;
        let results = stream::iter(batch)
            .map(|delivery| async move { self.deliver(&delivery).await })
            .buffer_unordered(100)
            .collect::<Vec<_>>()
            .await;
        results.into_iter().collect::<Result<(), _>>()
    }

    async fn deliver(&self, delivery: &Delivery) -> Result<(), DbError> {
        let check_started = tokio::time::Instant::now();
        let Some((enabled, timestamp, remaining_ms)) =
            outbox::delivery_window(&self.db, delivery).await?
        else {
            return Ok(());
        };
        if !enabled {
            outbox::finish_delivery(&self.db, delivery, DeliveryResult::Cancelled).await?;
            return Ok(());
        }
        let attempt = delivery.attempts.max(1) as u32;
        if u64::from(attempt) > self.config.max_attempts {
            outbox::finish_delivery(
                &self.db,
                delivery,
                DeliveryResult::DeadLetter {
                    http_status: None,
                    error: "attempt_limit_exhausted",
                },
            )
            .await?;
            return Ok(());
        }
        let available = Duration::from_millis(remaining_ms.max(0) as u64)
            .saturating_sub(check_started.elapsed());
        if available.is_zero() {
            return Ok(());
        }
        let result = tokio::time::timeout(
            available.min(Duration::from_secs(self.config.request_timeout_secs)),
            self.send(delivery, timestamp),
        )
        .await
        .unwrap_or(Err(DeliveryError::Network));
        let (http_status, error, permanent) = match result {
            Ok(status) if status.is_success() => {
                outbox::finish_delivery(
                    &self.db,
                    delivery,
                    DeliveryResult::Delivered(i32::from(status.as_u16())),
                )
                .await?;
                return Ok(());
            }
            Ok(status) => (Some(i32::from(status.as_u16())), "http_status", false),
            Err(DeliveryError::Network) => (None, "network_error", false),
            Err(DeliveryError::Blocked) => (None, "delivery_blocked", true),
            Err(DeliveryError::Redirect) => (None, "redirect_blocked", true),
        };
        let result = if permanent || u64::from(attempt) >= self.config.max_attempts {
            DeliveryResult::DeadLetter { http_status, error }
        } else {
            let delay = 2i32.pow(attempt.min(12));
            DeliveryResult::Retry {
                delay_secs: delay,
                http_status,
                error,
            }
        };
        outbox::finish_delivery(&self.db, delivery, result).await?;
        Ok(())
    }

    async fn send(&self, d: &Delivery, timestamp: i64) -> Result<StatusCode, DeliveryError> {
        let status = d
            .payload
            .get("status")
            .and_then(serde_json::Value::as_str)
            .filter(|status| {
                matches!(
                    *status,
                    "COMPLETED" | "FAILED" | "CANCELLED" | "VALIDATION_FAILED" | "UNKNOWN_OUTCOME"
                )
            })
            .ok_or(DeliveryError::Blocked)?;
        let body = serde_json::to_vec(&Payload {
            event_id: d.event_id,
            job_id: d.job_id,
            status,
        })
        .map_err(|_| DeliveryError::Blocked)?;
        let secret = if let Some(reference) = d.signing_secret_ref.strip_prefix("db:") {
            if Uuid::parse_str(reference).ok() != Some(d.endpoint_id) {
                return Err(DeliveryError::Blocked);
            }
            let value = outbox::managed_secret(&self.db, d.endpoint_id)
                .await
                .map_err(|_| DeliveryError::Network)?
                .ok_or(DeliveryError::Blocked)?;
            RedactedString::new(value)
        } else {
            resolve_secret_ref(&d.signing_secret_ref).map_err(|_| DeliveryError::Blocked)?
        };
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.expose().as_bytes())
            .map_err(|_| DeliveryError::Blocked)?;
        mac.update(format!("{timestamp}.").as_bytes());
        mac.update(&body);
        let signature = format!(
            "t={timestamp},v1={}",
            hex::encode(mac.finalize().into_bytes())
        );
        self.transport.send(&d.url, &signature, body).await
    }
}

pub async fn validate_registration(
    value: &str,
    config: &WebhookConfig,
) -> Result<Url, DeliveryError> {
    let url = validate_url(value, &config.allowed_host_suffixes)?;
    tokio::time::timeout(
        Duration::from_secs(config.request_timeout_secs),
        resolve(&url),
    )
    .await
    .map_err(|_| DeliveryError::Network)??;
    Ok(url)
}
