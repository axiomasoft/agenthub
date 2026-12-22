use std::{
    fmt, io,
    net::{IpAddr, SocketAddr},
    path::Path,
    sync::Arc,
    time::Duration,
};

use agenthub_auth::secrets::{RedactedString, resolve_secret_ref};
use agenthub_core::config::WebhookConfig;
pub use agenthub_core::ssrf::{ip_allowed, is_metadata_ip, is_private_ip, public_ip};
use agenthub_db::{
    DbError, DedicatedPgListener,
    outbox::{self, Delivery, DeliveryResult, WEBHOOK_OUTBOX_CHANNEL},
};
use async_trait::async_trait;
use futures::{StreamExt, stream};
use hmac::{Hmac, Mac};
use reqwest::{
    StatusCode,
    dns::{Addrs, Name, Resolve, Resolving},
};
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

#[derive(Debug)]
struct BlockedDestination;

impl fmt::Display for BlockedDestination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("webhook destination blocked by SSRF policy")
    }
}

impl std::error::Error for BlockedDestination {}

struct SsrfDnsResolver {
    allowed_host_suffixes: Vec<String>,
    allowed_internal_hosts: Vec<String>,
    allow_private: bool,
    require_private: bool,
}

impl Resolve for SsrfDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        let host_allowed = is_internal_host(&host, &self.allowed_internal_hosts)
            || matches_suffix(&host, &self.allowed_host_suffixes);
        let allow_private = self.allow_private;
        let require_private = self.require_private;
        Box::pin(async move {
            if !host_allowed {
                return Err(
                    Box::new(BlockedDestination) as Box<dyn std::error::Error + Send + Sync>
                );
            }
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|err| Box::new(err) as Box<dyn std::error::Error + Send + Sync>)?
                .collect();
            if addrs.is_empty()
                || !addrs
                    .iter()
                    .all(|addr| ip_allowed(addr.ip(), allow_private, require_private))
            {
                return Err(
                    Box::new(BlockedDestination) as Box<dyn std::error::Error + Send + Sync>
                );
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

pub struct HttpsTransport {
    config: WebhookConfig,
    timeout: Duration,
    https_client: reqwest::Client,
    http_private_client: Option<reqwest::Client>,
}

impl HttpsTransport {
    pub fn new(config: WebhookConfig) -> io::Result<Self> {
        let timeout = Duration::from_secs(config.request_timeout_secs.max(1));
        let mut https_builder = reqwest::Client::builder()
            .no_proxy()
            .retry(reqwest::retry::never())
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .dns_resolver(Arc::new(SsrfDnsResolver {
                allowed_host_suffixes: config.allowed_host_suffixes.clone(),
                allowed_internal_hosts: config.allowed_internal_hosts.clone(),
                allow_private: config.allow_private_destinations,
                require_private: false,
            }));
        if let Some(ca_path) = &config.custom_ca_bundle_path {
            for cert in load_ca_certs(ca_path)? {
                https_builder = https_builder.add_root_certificate(cert);
            }
        }
        let https_client = https_builder.build().map_err(|err| {
            io::Error::other(format!("failed to build webhook HTTPS client: {err}"))
        })?;
        let http_private_client =
            if config.allow_private_destinations && config.allow_http_for_private {
                Some(
                    reqwest::Client::builder()
                        .no_proxy()
                        .retry(reqwest::retry::never())
                        .redirect(reqwest::redirect::Policy::none())
                        .timeout(timeout)
                        .dns_resolver(Arc::new(SsrfDnsResolver {
                            allowed_host_suffixes: config.allowed_host_suffixes.clone(),
                            allowed_internal_hosts: config.allowed_internal_hosts.clone(),
                            allow_private: true,
                            require_private: true,
                        }))
                        .build()
                        .map_err(|err| {
                            io::Error::other(format!("failed to build webhook HTTP client: {err}"))
                        })?,
                )
            } else {
                None
            };
        Ok(Self {
            config,
            timeout,
            https_client,
            http_private_client,
        })
    }
}

fn load_ca_certs(path: &Path) -> io::Result<Vec<reqwest::Certificate>> {
    let pem = std::fs::read(path).map_err(|err| {
        io::Error::new(
            err.kind(),
            format!(
                "failed to read webhook custom CA bundle {}: {err}",
                path.display()
            ),
        )
    })?;
    let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid webhook custom CA bundle {}: {err}", path.display()),
        )
    })?;
    if certs.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "webhook custom CA bundle {} contains no certificates",
                path.display()
            ),
        ));
    }
    Ok(certs)
}

fn is_internal_host(host: &str, allowed_internal_hosts: &[String]) -> bool {
    allowed_internal_hosts.iter().any(|allowed| {
        let allowed = allowed.trim();
        !allowed.is_empty() && host.eq_ignore_ascii_case(allowed)
    })
}

fn matches_suffix(host: &str, allowed_host_suffixes: &[String]) -> bool {
    let host_lower = host.to_ascii_lowercase();
    allowed_host_suffixes.iter().any(|suffix| {
        let suffix = suffix.trim().trim_start_matches('.').to_ascii_lowercase();
        !suffix.is_empty()
            && (host_lower == suffix
                || host_lower
                    .strip_suffix(&suffix)
                    .is_some_and(|prefix| prefix.ends_with('.')))
    })
}

fn is_host_allowed(host: &str, config: &WebhookConfig) -> bool {
    is_internal_host(host, &config.allowed_internal_hosts)
        || matches_suffix(host, &config.allowed_host_suffixes)
}

fn is_internal_ip(ip: IpAddr, allowed_internal_hosts: &[String]) -> bool {
    let raw = ip.to_string();
    match ip {
        IpAddr::V4(_) => is_internal_host(&raw, allowed_internal_hosts),
        IpAddr::V6(_) => {
            is_internal_host(&raw, allowed_internal_hosts)
                || is_internal_host(&format!("[{raw}]"), allowed_internal_hosts)
        }
    }
}

pub fn validate_url(value: &str, config: &WebhookConfig) -> Result<Url, DeliveryError> {
    let url = Url::parse(value).map_err(|_| DeliveryError::Blocked)?;
    let scheme_allowed = match url.scheme() {
        "https" => true,
        "http" => config.allow_private_destinations && config.allow_http_for_private,
        _ => false,
    };
    if value.len() > 4096
        || !scheme_allowed
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(DeliveryError::Blocked);
    }
    let require_private = url.scheme() == "http";
    match url.host() {
        Some(Host::Domain(host)) => {
            if host.ends_with('.') || !is_host_allowed(host, config) {
                return Err(DeliveryError::Blocked);
            }
        }
        Some(Host::Ipv4(ip)) => {
            let ip = IpAddr::V4(ip);
            if !is_internal_ip(ip, &config.allowed_internal_hosts)
                || !ip_allowed(ip, config.allow_private_destinations, require_private)
            {
                return Err(DeliveryError::Blocked);
            }
        }
        Some(Host::Ipv6(ip)) => {
            let ip = IpAddr::V6(ip);
            if !is_internal_ip(ip, &config.allowed_internal_hosts)
                || !ip_allowed(ip, config.allow_private_destinations, require_private)
            {
                return Err(DeliveryError::Blocked);
            }
        }
        None => return Err(DeliveryError::Blocked),
    }
    Ok(url)
}

fn validate_resolved_addrs(
    url: &Url,
    addrs: &[SocketAddr],
    config: &WebhookConfig,
) -> Result<(), DeliveryError> {
    if addrs.is_empty() {
        return Err(DeliveryError::Blocked);
    }
    let require_private = url.scheme() == "http";
    if require_private && !(config.allow_private_destinations && config.allow_http_for_private) {
        return Err(DeliveryError::Blocked);
    }
    if !addrs.iter().all(|addr| {
        ip_allowed(
            addr.ip(),
            config.allow_private_destinations,
            require_private,
        )
    }) {
        return Err(DeliveryError::Blocked);
    }
    Ok(())
}

async fn resolve(url: &Url, config: &WebhookConfig) -> Result<Vec<SocketAddr>, DeliveryError> {
    let port = url.port_or_known_default().ok_or(DeliveryError::Blocked)?;
    let addrs: Vec<_> = match url.host() {
        Some(Host::Domain(host)) => tokio::net::lookup_host((host, port))
            .await
            .map_err(|_| DeliveryError::Network)?
            .collect(),
        Some(Host::Ipv4(ip)) => vec![SocketAddr::new(IpAddr::V4(ip), port)],
        Some(Host::Ipv6(ip)) => vec![SocketAddr::new(IpAddr::V6(ip), port)],
        None => return Err(DeliveryError::Blocked),
    };
    validate_resolved_addrs(url, &addrs, config)?;
    Ok(addrs)
}

fn is_blocked_error(err: &reqwest::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(source) = current {
        if source.is::<BlockedDestination>() {
            return true;
        }
        current = source.source();
    }
    false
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
            let url = validate_url(value, &self.config)?;
            let client = match url.scheme() {
                "https" => &self.https_client,
                "http" => self
                    .http_private_client
                    .as_ref()
                    .ok_or(DeliveryError::Blocked)?,
                _ => return Err(DeliveryError::Blocked),
            };
            let status = client
                .post(url)
                .header("Content-Type", "application/json")
                .header("X-AgentHub-Signature-256", signature)
                .body(body)
                .send()
                .await
                .map_err(|err| {
                    if is_blocked_error(&err) {
                        DeliveryError::Blocked
                    } else {
                        DeliveryError::Network
                    }
                })?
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
    connection_id: &'a str,
}

pub struct WebhookOutboxWorker {
    pub db: PgPool,
    pub config: WebhookConfig,
    pub transport: Arc<dyn WebhookTransport>,
}

async fn connect_outbox_listener(db: &PgPool) -> Option<DedicatedPgListener> {
    match DedicatedPgListener::connect(db, WEBHOOK_OUTBOX_CHANNEL).await {
        Ok(listener) => Some(listener),
        Err(err) => {
            tracing::warn!(
                channel = WEBHOOK_OUTBOX_CHANNEL,
                error = %err,
                "failed to connect webhook PG listener; falling back to periodic poll"
            );
            None
        }
    }
}

#[async_trait]
trait OutboxListener: Send {
    type Error: fmt::Display + Send;

    async fn try_recv(&mut self) -> Result<Option<()>, Self::Error>;
    async fn close(self);
}

#[async_trait]
impl OutboxListener for DedicatedPgListener {
    type Error = sqlx::Error;

    async fn try_recv(&mut self) -> Result<Option<()>, Self::Error> {
        DedicatedPgListener::try_recv(self)
            .await
            .map(|note| note.map(|_| ()))
    }

    async fn close(self) {
        DedicatedPgListener::close(self).await;
    }
}

#[async_trait]
trait OutboxTicker: Send {
    async fn tick(&mut self);
}

#[async_trait]
impl OutboxTicker for tokio::time::Interval {
    async fn tick(&mut self) {
        tokio::time::Interval::tick(self).await;
    }
}

async fn run_outbox_loop<L, C, CFut, D, DFut, T>(
    stop: &CancellationToken,
    mut ticker: T,
    mut connect: C,
    mut drain: D,
) where
    L: OutboxListener,
    C: FnMut() -> CFut,
    CFut: std::future::Future<Output = Option<L>>,
    D: FnMut() -> DFut,
    DFut: std::future::Future<Output = ()>,
    T: OutboxTicker,
{
    let mut listener = connect().await;
    drain().await;
    while !stop.is_cancelled() {
        if let Some(active_listener) = listener.as_mut() {
            // Pin `try_recv()` across fallback ticks so an in-flight SQLx reconnect
            // is never dropped before returning `Ok(None)` after `LISTEN` succeeds.
            let mut recv_fut = active_listener.try_recv();
            loop {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => {
                        drop(recv_fut);
                        if let Some(active_listener) = listener.take() {
                            active_listener.close().await;
                        }
                        return;
                    }
                    notification = &mut recv_fut => {
                        drop(recv_fut);
                        match notification {
                            Ok(Some(())) => {
                                drain().await;
                            }
                            Ok(None) => {
                                tracing::info!(
                                    channel = WEBHOOK_OUTBOX_CHANNEL,
                                    "webhook PG listener reconnected; draining pending outbox"
                                );
                                drain().await;
                            }
                            Err(err) => {
                                tracing::warn!(
                                    error = %err,
                                    "webhook PG listener disconnected; will reconnect on fallback tick"
                                );
                                if let Some(dead) = listener.take() {
                                    dead.close().await;
                                }
                                drain().await;
                            }
                        }
                        break;
                    }
                    () = ticker.tick() => {
                        drain().await;
                    }
                }
            }
        } else {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                () = ticker.tick() => {
                    listener = connect().await;
                    drain().await;
                }
            }
        }
    }
    if let Some(active_listener) = listener {
        active_listener.close().await;
    }
}

const CLAIM_FINISH_MARGIN: Duration = Duration::from_secs(2);

fn send_budget(available: Duration, request_timeout_secs: u64) -> Option<Duration> {
    if available.is_zero() {
        return None;
    }
    let reserve = CLAIM_FINISH_MARGIN.min(available / 2);
    let budgeted = available.saturating_sub(reserve);
    if budgeted.is_zero() {
        return None;
    }
    Some(budgeted.min(Duration::from_secs(request_timeout_secs.max(1))))
}

fn is_permanent_http_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_REQUEST
            | StatusCode::NOT_FOUND
            | StatusCode::GONE
            | StatusCode::UNPROCESSABLE_ENTITY
    )
}

impl WebhookOutboxWorker {
    async fn commit_delivery(
        &self,
        delivery: &Delivery,
        outcome: &'static str,
        result: DeliveryResult<'_>,
    ) -> Result<(), DbError> {
        let committed = outbox::finish_delivery(&self.db, delivery, result).await?;
        if !committed {
            tracing::warn!(
                event_id = %delivery.event_id,
                endpoint_id = %delivery.endpoint_id,
                job_id = %delivery.job_id,
                attempt = delivery.attempts,
                outcome,
                "webhook outbox claim lease lost before finish_delivery"
            );
        }
        Ok(())
    }

    pub async fn run(self, stop: CancellationToken) {
        let mut interval = tokio::time::interval(Duration::from_secs(
            self.config.worker_poll_interval_secs.max(15),
        ));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        run_outbox_loop(
            &stop,
            interval,
            || connect_outbox_listener(&self.db),
            || self.drain_pending(&stop),
        )
        .await;
    }

    async fn drain_pending(&self, stop: &CancellationToken) {
        let limit = self.config.batch_size.min(100) as usize;
        while !stop.is_cancelled() {
            match self.deliver_batch_count().await {
                Ok(count) if count < limit || limit == 0 => break,
                Ok(_) => continue,
                Err(_) => {
                    tracing::warn!("webhook outbox batch failed");
                    break;
                }
            }
        }
    }

    pub async fn deliver_batch(&self) -> Result<(), DbError> {
        let _ = self.deliver_batch_count().await?;
        Ok(())
    }

    async fn deliver_batch_count(&self) -> Result<usize, DbError> {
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
        let count = batch.len();
        let results = stream::iter(batch)
            .map(|delivery| async move { self.deliver(&delivery).await })
            .buffer_unordered(100)
            .collect::<Vec<_>>()
            .await;
        results.into_iter().collect::<Result<(), _>>()?;
        Ok(count)
    }

    async fn deliver(&self, delivery: &Delivery) -> Result<(), DbError> {
        let check_started = tokio::time::Instant::now();
        let Some((enabled, timestamp, remaining_ms)) =
            outbox::delivery_window(&self.db, delivery).await?
        else {
            return Ok(());
        };
        if !enabled {
            self.commit_delivery(delivery, "cancelled", DeliveryResult::Cancelled)
                .await?;
            return Ok(());
        }
        let attempt = delivery.attempts.max(1) as u32;
        if u64::from(attempt) > self.config.max_attempts {
            self.commit_delivery(
                delivery,
                "dead_letter",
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
        let Some(budget) = send_budget(available, self.config.request_timeout_secs) else {
            tracing::warn!(
                event_id = %delivery.event_id,
                endpoint_id = %delivery.endpoint_id,
                job_id = %delivery.job_id,
                attempt = delivery.attempts,
                "skipping webhook send: insufficient claim window remaining"
            );
            return Ok(());
        };
        let result = tokio::time::timeout(budget, self.send(delivery, timestamp))
            .await
            .unwrap_or(Err(DeliveryError::Network));
        let (http_status, error, permanent) = match result {
            Ok(status) if status.is_success() => {
                self.commit_delivery(
                    delivery,
                    "delivered",
                    DeliveryResult::Delivered(i32::from(status.as_u16())),
                )
                .await?;
                return Ok(());
            }
            Ok(status) => (
                Some(i32::from(status.as_u16())),
                "http_status",
                is_permanent_http_status(status),
            ),
            Err(DeliveryError::Network) => (None, "network_error", false),
            Err(DeliveryError::Blocked) => (None, "delivery_blocked", true),
            Err(DeliveryError::Redirect) => (None, "redirect_blocked", true),
        };
        let (outcome, result) = if permanent || u64::from(attempt) >= self.config.max_attempts {
            (
                "dead_letter",
                DeliveryResult::DeadLetter { http_status, error },
            )
        } else {
            let delay = 2i32.pow(attempt.min(12));
            (
                "retry",
                DeliveryResult::Retry {
                    delay_secs: delay,
                    http_status,
                    error,
                },
            )
        };
        self.commit_delivery(delivery, outcome, result).await?;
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
            connection_id: &d.connection_id,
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
        let signature = signature(timestamp, &body, secret.expose().as_bytes())?;
        self.transport.send(&d.url, &signature, body).await
    }
}

fn signature(timestamp: i64, body: &[u8], secret: &[u8]) -> Result<String, DeliveryError> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).map_err(|_| DeliveryError::Blocked)?;
    mac.update(format!("{timestamp}.").as_bytes());
    mac.update(body);
    Ok(format!(
        "t={timestamp},v1={}",
        hex::encode(mac.finalize().into_bytes())
    ))
}

pub async fn validate_registration(
    value: &str,
    config: &WebhookConfig,
) -> Result<Url, DeliveryError> {
    let url = validate_url(value, config)?;
    tokio::time::timeout(
        Duration::from_secs(config.request_timeout_secs.max(1)),
        resolve(&url, config),
    )
    .await
    .map_err(|_| DeliveryError::Network)??;
    Ok(url)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    #[test]
    fn shared_connection_vector() -> TestResult {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/agenthub-webhook.json"))?;
        let body = serde_json::to_vec(&Payload {
            event_id: Uuid::parse_str("11111111-1111-4111-8111-111111111111")?,
            job_id: Uuid::parse_str("22222222-2222-4222-8222-222222222222")?,
            status: "COMPLETED",
            connection_id: "alpha",
        })?;
        assert_eq!(std::str::from_utf8(&body)?, fixture["body"]);
        let sign = |bytes| {
            signature(1800000000, bytes, b"shared-synthetic-webhook-secret")
                .map_err(|_| "signature failed")
        };
        assert_eq!(sign(&body)?, fixture["signature"]);
        let changed = std::str::from_utf8(&body)?.replace("alpha", "beta");
        assert_ne!(sign(changed.as_bytes())?, fixture["signature"]);
        Ok(())
    }

    fn docker_webhook_config() -> WebhookConfig {
        WebhookConfig {
            allowed_host_suffixes: Vec::new(),
            allow_private_destinations: true,
            allow_http_for_private: true,
            allowed_internal_hosts: vec!["app".into(), "internal-app".into(), "nginx".into()],
            ..WebhookConfig::default()
        }
    }

    #[test]
    fn loopback_http_requires_both_flags_and_an_exact_host() {
        for private in [false, true] {
            for http in [false, true] {
                for host in ["127.0.0.1", "::1", "[::1]"] {
                    let cfg = WebhookConfig {
                        allowed_internal_hosts: vec![host.into()],
                        allow_private_destinations: private,
                        allow_http_for_private: http,
                        ..WebhookConfig::default()
                    };
                    let literal = if host == "::1" { "[::1]" } else { host };
                    for (scheme, allowed) in [("http", private && http), ("https", private)] {
                        let url = format!("{scheme}://{literal}:8080/events");
                        assert_eq!(validate_url(&url, &cfg).is_ok(), allowed, "{url}");
                    }
                    assert_eq!(
                        validate_url("http://127.0.0.2/events", &cfg),
                        Err(DeliveryError::Blocked)
                    );
                }
            }
        }
    }

    #[test]
    fn validate_url_allows_internal_docker_http_and_rejects_public_or_disallowed() {
        let docker_cfg = docker_webhook_config();
        assert!(validate_url("http://app/api/agenthub/v1/webhook", &docker_cfg).is_ok());
        assert!(validate_url("http://APP:8080/api/agenthub/v1/webhook", &docker_cfg).is_ok());
        assert!(validate_url("https://nginx/hooks", &docker_cfg).is_ok());
        assert_eq!(
            validate_url("http://public.example.com/webhook", &docker_cfg),
            Err(DeliveryError::Blocked)
        );
        assert_eq!(
            validate_url("https://public.example.com/webhook", &docker_cfg),
            Err(DeliveryError::Blocked)
        );
        assert_eq!(
            validate_url("http://127.0.0.1:8080/webhook", &docker_cfg),
            Err(DeliveryError::Blocked)
        );

        let mut no_http = docker_webhook_config();
        no_http.allow_http_for_private = false;
        assert_eq!(
            validate_url("http://app/api/agenthub/v1/webhook", &no_http),
            Err(DeliveryError::Blocked)
        );
        assert!(validate_url("https://app/api/agenthub/v1/webhook", &no_http).is_ok());

        let mut no_private = docker_webhook_config();
        no_private.allow_private_destinations = false;
        assert_eq!(
            validate_url("http://app/api/agenthub/v1/webhook", &no_private),
            Err(DeliveryError::Blocked)
        );
    }

    #[test]
    fn validate_resolved_addrs_requires_https_for_public_ips_and_respects_private_flag()
    -> TestResult {
        let mut cfg = docker_webhook_config();
        cfg.allowed_host_suffixes = vec!["example.com".into()];

        let internal_http = Url::parse("http://app/api/agenthub/v1/webhook")?;
        let public_http = Url::parse("http://public.example.com/webhook")?;
        let public_https = Url::parse("https://public.example.com/webhook")?;
        let internal_https = Url::parse("https://app/api/agenthub/v1/webhook")?;

        let docker_ip: SocketAddr = "172.18.0.5:80".parse()?;
        let loopback_ip: SocketAddr = "127.0.0.1:80".parse()?;
        let public_addr: SocketAddr = "93.184.216.34:80".parse()?;
        let metadata_addr: SocketAddr = "169.254.169.254:80".parse()?;

        assert!(validate_resolved_addrs(&internal_http, &[docker_ip], &cfg).is_ok());
        assert!(validate_resolved_addrs(&internal_http, &[loopback_ip], &cfg).is_ok());
        assert_eq!(
            validate_resolved_addrs(&public_http, &[public_addr], &cfg),
            Err(DeliveryError::Blocked)
        );
        assert_eq!(
            validate_resolved_addrs(&internal_http, &[docker_ip, public_addr], &cfg),
            Err(DeliveryError::Blocked)
        );
        assert_eq!(
            validate_resolved_addrs(&internal_http, &[metadata_addr], &cfg),
            Err(DeliveryError::Blocked)
        );
        assert!(validate_resolved_addrs(&public_https, &[public_addr], &cfg).is_ok());

        let mut strict_cfg = cfg;
        strict_cfg.allow_private_destinations = false;
        assert_eq!(
            validate_resolved_addrs(&internal_https, &[docker_ip], &strict_cfg),
            Err(DeliveryError::Blocked)
        );
        assert_eq!(
            validate_resolved_addrs(&internal_https, &[loopback_ip], &strict_cfg),
            Err(DeliveryError::Blocked)
        );
        assert!(validate_resolved_addrs(&public_https, &[public_addr], &strict_cfg).is_ok());
        Ok(())
    }

    #[test]
    fn private_mode_unconditionally_rejects_cloud_metadata_and_link_local_ips() -> TestResult {
        let cfg = docker_webhook_config();
        let internal_http = Url::parse("http://app/api/agenthub/v1/webhook")?;
        let internal_https = Url::parse("https://app/api/agenthub/v1/webhook")?;

        for blocked_ip in [
            "100.100.100.200",
            "::ffff:100.100.100.200",
            "169.254.169.254",
            "::ffff:169.254.169.254",
            "fd00:ec2::254",
            "fe80::1",
            "0.0.0.1",
            "::",
            "224.0.0.1",
            "255.255.255.255",
        ] {
            let ip: std::net::IpAddr = blocked_ip.parse()?;
            assert!(
                is_metadata_ip(ip),
                "expected metadata/blocked: {blocked_ip}"
            );
            assert!(
                !ip_allowed(ip, true, false),
                "https private allowed {blocked_ip}"
            );
            assert!(
                !ip_allowed(ip, true, true),
                "http private allowed {blocked_ip}"
            );
            let addr = SocketAddr::new(ip, 80);
            assert_eq!(
                validate_resolved_addrs(&internal_http, &[addr], &cfg),
                Err(DeliveryError::Blocked),
                "http private validate_resolved_addrs must block {blocked_ip}"
            );
            assert_eq!(
                validate_resolved_addrs(&internal_https, &[addr], &cfg),
                Err(DeliveryError::Blocked),
                "https private validate_resolved_addrs must block {blocked_ip}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn validate_registration_and_pooled_http_transport_deliver_to_private_host() -> TestResult
    {
        let strict_cfg = WebhookConfig {
            allowed_internal_hosts: vec!["localhost".into()],
            allow_private_destinations: false,
            allow_http_for_private: false,
            request_timeout_secs: 2,
            ..WebhookConfig::default()
        };
        assert_eq!(
            validate_registration("https://localhost/webhook", &strict_cfg).await,
            Err(DeliveryError::Blocked)
        );
        let strict_transport = HttpsTransport::new(strict_cfg)?;
        assert_eq!(
            strict_transport
                .send("https://localhost/webhook", "t=1,v1=00", b"{}".to_vec())
                .await,
            Err(DeliveryError::Blocked)
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = hits.clone();
        let router = axum::Router::new().route(
            "/api/agenthub/v1/webhook",
            axum::routing::post(move || {
                let hits = hits_clone.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    axum::http::StatusCode::NO_CONTENT
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await });

        let private_cfg = WebhookConfig {
            allowed_internal_hosts: vec!["localhost".into()],
            allow_private_destinations: true,
            allow_http_for_private: true,
            request_timeout_secs: 5,
            ..WebhookConfig::default()
        };
        let url = format!("http://localhost:{port}/api/agenthub/v1/webhook");
        assert!(validate_registration(&url, &private_cfg).await.is_ok());

        let transport = HttpsTransport::new(private_cfg)?;
        for _ in 0..2 {
            let status = transport
                .send(&url, "t=1,v1=00", br#"{"status":"COMPLETED"}"#.to_vec())
                .await
                .map_err(|err| format!("delivery failed: {err:?}"))?;
            assert_eq!(status, StatusCode::NO_CONTENT);
        }
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn allows_allowlisted_loopback_ipv4_literal_and_rejects_disallowed_ips() -> TestResult {
        let mut cfg = WebhookConfig {
            allowed_internal_hosts: vec!["127.0.0.1".into()],
            allow_private_destinations: true,
            allow_http_for_private: true,
            request_timeout_secs: 5,
            ..WebhookConfig::default()
        };
        assert!(validate_url("http://127.0.0.1:8080/api/agenthub/v1/webhook", &cfg).is_ok());
        assert_eq!(
            validate_url("http://169.254.169.254/latest/meta-data", &cfg),
            Err(DeliveryError::Blocked)
        );
        cfg.allowed_internal_hosts.push("169.254.169.254".into());
        cfg.allowed_internal_hosts.push("8.8.8.8".into());
        assert_eq!(
            validate_url("http://169.254.169.254/latest/meta-data", &cfg),
            Err(DeliveryError::Blocked)
        );
        assert_eq!(
            validate_url("http://8.8.8.8/webhook", &cfg),
            Err(DeliveryError::Blocked)
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_clone = hits.clone();
        let router = axum::Router::new().route(
            "/api/agenthub/v1/webhook",
            axum::routing::post(move || {
                let hits = hits_clone.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    axum::http::StatusCode::NO_CONTENT
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, router).await });

        let ip_url = format!("http://127.0.0.1:{port}/api/agenthub/v1/webhook");
        assert!(validate_registration(&ip_url, &cfg).await.is_ok());
        let transport = HttpsTransport::new(cfg)?;
        let status = transport
            .send(&ip_url, "t=1,v1=00", br#"{"status":"COMPLETED"}"#.to_vec())
            .await
            .map_err(|err| format!("ip delivery failed: {err:?}"))?;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        server.abort();
        Ok(())
    }

    #[test]
    fn custom_ca_bundle_path_rejects_missing_or_invalid_pem() -> TestResult {
        let missing_cfg = WebhookConfig {
            custom_ca_bundle_path: Some("/nonexistent/agenthub-ca-bundle.pem".into()),
            ..WebhookConfig::default()
        };
        assert!(HttpsTransport::new(missing_cfg).is_err());

        let dir = tempfile::tempdir()?;
        let bad_pem = dir.path().join("bad.pem");
        std::fs::write(&bad_pem, b"not a pem certificate")?;
        let bad_cfg = WebhookConfig {
            custom_ca_bundle_path: Some(bad_pem),
            ..WebhookConfig::default()
        };
        assert!(HttpsTransport::new(bad_cfg).is_err());
        Ok(())
    }

    struct SimulatedReconnectListener {
        reconnect_started: Arc<tokio::sync::Notify>,
        allow_resubscribe: Arc<tokio::sync::Notify>,
        dropped_mid_reconnect: Arc<std::sync::atomic::AtomicBool>,
        reconnected_once: bool,
    }

    struct DropGuard {
        armed: bool,
        dropped_mid_reconnect: Arc<std::sync::atomic::AtomicBool>,
    }

    impl Drop for DropGuard {
        fn drop(&mut self) {
            if self.armed {
                self.dropped_mid_reconnect.store(true, Ordering::SeqCst);
            }
        }
    }

    #[async_trait]
    impl OutboxListener for SimulatedReconnectListener {
        type Error = &'static str;

        async fn try_recv(&mut self) -> Result<Option<()>, Self::Error> {
            if !self.reconnected_once && !self.dropped_mid_reconnect.load(Ordering::SeqCst) {
                let mut guard = DropGuard {
                    armed: true,
                    dropped_mid_reconnect: self.dropped_mid_reconnect.clone(),
                };
                self.reconnect_started.notify_one();
                self.allow_resubscribe.notified().await;
                guard.armed = false;
                self.reconnected_once = true;
                return Ok(None);
            }
            // Simulate SQLx after a cancelled reconnect or post-resubscribe idle wait:
            // no Ok(None) is emitted, so only a future NOTIFY would wake this call.
            std::future::pending::<Result<Option<()>, Self::Error>>().await
        }

        async fn close(self) {}
    }

    struct NotifyTicker(Arc<tokio::sync::Notify>);

    #[async_trait]
    impl OutboxTicker for NotifyTicker {
        async fn tick(&mut self) {
            self.0.notified().await;
        }
    }

    #[tokio::test]
    async fn outbox_loop_drains_commit_between_fallback_drain_and_resubscribe_without_notify()
    -> TestResult {
        let stop = CancellationToken::new();
        let reconnect_started = Arc::new(tokio::sync::Notify::new());
        let allow_resubscribe = Arc::new(tokio::sync::Notify::new());
        let dropped_mid_reconnect = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fallback_tick = Arc::new(tokio::sync::Notify::new());

        let pending_rows = Arc::new(AtomicUsize::new(0));
        let drained_rows = Arc::new(AtomicUsize::new(0));
        let drain_calls = Arc::new(AtomicUsize::new(0));
        let drain_event = Arc::new(tokio::sync::Notify::new());

        let worker = tokio::spawn({
            let stop = stop.clone();
            let reconnect_started = reconnect_started.clone();
            let allow_resubscribe = allow_resubscribe.clone();
            let dropped_mid_reconnect = dropped_mid_reconnect.clone();
            let fallback_tick = fallback_tick.clone();
            let pending_rows = pending_rows.clone();
            let drained_rows = drained_rows.clone();
            let drain_calls = drain_calls.clone();
            let drain_event = drain_event.clone();
            async move {
                let mut listener_slot = Some(SimulatedReconnectListener {
                    reconnect_started,
                    allow_resubscribe,
                    dropped_mid_reconnect,
                    reconnected_once: false,
                });
                run_outbox_loop(
                    &stop,
                    NotifyTicker(fallback_tick),
                    || {
                        let next = listener_slot.take();
                        async move { next }
                    },
                    || {
                        let pending_rows = pending_rows.clone();
                        let drained_rows = drained_rows.clone();
                        let drain_calls = drain_calls.clone();
                        let drain_event = drain_event.clone();
                        async move {
                            let taken = pending_rows.swap(0, Ordering::SeqCst);
                            drained_rows.fetch_add(taken, Ordering::SeqCst);
                            drain_calls.fetch_add(1, Ordering::SeqCst);
                            drain_event.notify_one();
                        }
                    },
                )
                .await;
            }
        });

        // Initial drain completes and try_recv enters its simulated SQLx reconnect.
        tokio::time::timeout(Duration::from_millis(500), drain_event.notified()).await?;
        tokio::time::timeout(Duration::from_millis(500), reconnect_started.notified()).await?;
        assert_eq!(drain_calls.load(Ordering::SeqCst), 1);

        // Fallback tick fires while try_recv() is mid-reconnect; drain runs with 0 rows.
        fallback_tick.notify_one();
        tokio::time::timeout(Duration::from_millis(500), drain_event.notified()).await?;
        assert_eq!(drain_calls.load(Ordering::SeqCst), 2);
        assert_eq!(drained_rows.load(Ordering::SeqCst), 0);
        assert!(
            !dropped_mid_reconnect.load(Ordering::SeqCst),
            "fallback tick must not drop in-flight try_recv()"
        );

        // Commit a row AFTER the fallback drain and BEFORE LISTEN resubscription completes,
        // with no subsequent PG notification or fallback tick.
        pending_rows.store(1, Ordering::SeqCst);
        allow_resubscribe.notify_one();

        // Resubscription resolves the pinned try_recv() with Ok(None) and drains immediately.
        tokio::time::timeout(Duration::from_millis(500), drain_event.notified()).await?;
        assert_eq!(drain_calls.load(Ordering::SeqCst), 3);
        assert_eq!(drained_rows.load(Ordering::SeqCst), 1);
        assert_eq!(pending_rows.load(Ordering::SeqCst), 0);

        stop.cancel();
        tokio::time::timeout(Duration::from_millis(500), worker).await??;
        Ok(())
    }

    #[test]
    fn send_budget_reserves_finish_margin_and_caps_by_request_timeout() {
        assert_eq!(send_budget(Duration::ZERO, 10), None);
        assert_eq!(
            send_budget(Duration::from_secs(60), 10),
            Some(Duration::from_secs(10))
        );
        assert_eq!(
            send_budget(Duration::from_secs(5), 10),
            Some(Duration::from_secs(3))
        );
        assert_eq!(
            send_budget(Duration::from_secs(4), 10),
            Some(Duration::from_secs(2))
        );
        assert_eq!(
            send_budget(Duration::from_millis(2001), 10),
            Some(Duration::from_micros(1_000_500))
        );
        assert_eq!(
            send_budget(Duration::from_millis(2000), 10),
            Some(Duration::from_secs(1))
        );
        assert_eq!(
            send_budget(Duration::from_millis(1999), 10),
            Some(Duration::from_micros(999_500))
        );
        assert_eq!(
            send_budget(Duration::from_millis(500), 10),
            Some(Duration::from_millis(250))
        );
    }

    #[test]
    fn permanent_http_status_marks_only_non_retryable_client_errors() {
        for permanent in [
            StatusCode::BAD_REQUEST,
            StatusCode::NOT_FOUND,
            StatusCode::GONE,
            StatusCode::UNPROCESSABLE_ENTITY,
        ] {
            assert!(
                is_permanent_http_status(permanent),
                "expected permanent: {permanent}"
            );
        }
        for retryable in [
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::REQUEST_TIMEOUT,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::GATEWAY_TIMEOUT,
        ] {
            assert!(
                !is_permanent_http_status(retryable),
                "expected retryable: {retryable}"
            );
        }
    }
}
