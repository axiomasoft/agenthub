use crate::{AuthError, fault, invalid, secrets::RedactedString};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{
    sync::{Mutex, OwnedMutexGuard},
    time::Instant,
};
use url::Url;

pub struct LoopbackLock {
    _local: OwnedMutexGuard<()>,
    _node: File,
}
impl LoopbackLock {
    pub fn acquire(mutex: Arc<Mutex<()>>, dir: &Path) -> Result<Self, AuthError> {
        let busy = || AuthError::PoolBusy {
            retry_after_secs: 1,
        };
        let guard = mutex.try_lock_owned().map_err(|_| busy())?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(dir.join("codex-loopback.lock"))
            .map_err(fault)?;
        file.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => busy(),
            std::fs::TryLockError::Error(e) => fault(e),
        })?;
        Ok(Self {
            _local: guard,
            _node: file,
        })
    }
}

pub struct ValidatedLoopbackParams {
    pub port: u16,
    pub code: String,
    pub state: String,
}
fn endpoint(raw: &str) -> Result<(Url, u16), AuthError> {
    let rejected = || invalid("invalid loopback callback");
    let url = Url::parse(raw).map_err(|_| rejected())?;
    let port = url
        .port()
        .filter(|p| matches!(p, 1455 | 1457))
        .ok_or_else(rejected)?;
    if !matches!(url.host_str(), Some("127.0.0.1" | "localhost"))
        || url.scheme() != "http"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || url.path() != "/auth/callback"
        || raw.split('?').next() != Some(url[..url::Position::AfterPath].as_ref())
        || raw.bytes().any(|b| b.is_ascii_control())
    {
        return Err(rejected());
    }
    Ok((url, port))
}
fn param(url: &Url, key: &str) -> Result<String, AuthError> {
    let mut matches = url.query_pairs().filter(|(k, _)| k == key);
    let value = matches
        .next()
        .map(|(_, v)| v.into_owned())
        .filter(|v| !v.is_empty() && v.len() <= 2048);
    value
        .filter(|_| matches.next().is_none())
        .ok_or(invalid("missing or ambiguous OAuth parameter"))
}
pub fn validate_loopback_callback(
    pasted_url: &str,
    expected_port: u16,
    expected_state: &str,
) -> Result<ValidatedLoopbackParams, AuthError> {
    let (url, port) = endpoint(pasted_url)?;
    let state = param(&url, "state")?;
    if port != expected_port || !bool::from(state.as_bytes().ct_eq(expected_state.as_bytes())) {
        return Err(invalid("callback does not match session"));
    }
    Ok(ValidatedLoopbackParams {
        port,
        state,
        code: param(&url, "code")?,
    })
}

pub struct LoopbackChallenge {
    pub callback_port: u16,
    expected_state: RedactedString,
    expires: Instant,
    used: AtomicBool,
    delivered: AtomicBool,
}
impl LoopbackChallenge {
    pub(crate) fn from_output(text: &str, expires: Instant) -> Option<(Url, Self)> {
        crate::codex_device::authorization_urls(text).find_map(|url| {
            let challenge = Self::from_authorization_url(&url, expires).ok()?;
            Some((url, challenge))
        })
    }
    pub fn from_authorization_url(url: &Url, expires: Instant) -> Result<Self, AuthError> {
        if url.scheme() != "https" {
            return Err(invalid("expected HTTPS authorization URL"));
        }
        let (redirect, port) = endpoint(&param(url, "redirect_uri")?)?;
        if redirect.query().is_some() {
            return Err(invalid("invalid redirect URI"));
        }
        Ok(Self {
            callback_port: port,
            expected_state: RedactedString::new(param(url, "state")?),
            expires,
            used: AtomicBool::new(false),
            delivered: AtomicBool::new(false),
        })
    }
    pub fn state_hash(&self) -> String {
        hex::encode(Sha256::digest(self.expected_state.expose().as_bytes()))
    }
    pub fn validate(&self, pasted_url: &str) -> Result<ValidatedLoopbackParams, AuthError> {
        validate_loopback_callback(pasted_url, self.callback_port, self.expected_state.expose())
    }
    pub(crate) fn delivered(&self) -> bool {
        self.delivered.load(Ordering::Acquire)
    }
    pub async fn relay(&self, pasted_url: &str) -> Result<(), AuthError> {
        self.relay_with(pasted_url, |target| async move {
            let client = reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(10))
                .build()
                .map_err(fault)?;
            Ok(client.get(target).send().await.map_err(fault)?.status())
        })
        .await
    }
    async fn relay_with<F: Future<Output = Result<reqwest::StatusCode, AuthError>>>(
        &self,
        pasted_url: &str,
        get: impl FnOnce(Url) -> F,
    ) -> Result<(), AuthError> {
        let params = self.validate(pasted_url)?;
        if Instant::now() >= self.expires || self.used.swap(true, Ordering::AcqRel) {
            return Err(invalid("expired or consumed callback"));
        }
        let mut target = Url::parse(&format!("http://127.0.0.1:{}/auth/callback", params.port))
            .map_err(fault)?;
        target
            .query_pairs_mut()
            .append_pair("code", &params.code)
            .append_pair("state", &params.state);
        if !get(target).await?.is_success() {
            return Err(invalid("callback listener rejected request"));
        }
        self.delivered.store(true, Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn selects_first_complete_valid_authorization_url() -> Result<(), AuthError> {
        let prefix = "https://docs.example.test/ https://auth.example.test/?state=s ";
        let url = "https://auth.example.test/?redirect_uri=http://localhost:1457/auth/callback&state=first";
        let expires = Instant::now() + Duration::from_secs(30);
        assert!(LoopbackChallenge::from_output(&format!("{prefix}{url}"), expires).is_none());
        let output = format!("{prefix}{url}\n{}\n", url.replace("first", "second"));
        let (selected, challenge) = LoopbackChallenge::from_output(&output, expires)
            .ok_or(invalid("missing test challenge"))?;
        assert_eq!(selected.as_str(), url);
        challenge.validate("http://localhost:1457/auth/callback?state=first&code=c")?;
        Ok(())
    }
    #[tokio::test]
    async fn reconstructed_request_is_consumed_before_transport_and_redirect_is_terminal()
    -> Result<(), Box<dyn std::error::Error>> {
        let url = Url::parse(
            "https://auth.example.test/?redirect_uri=http%3A%2F%2Flocalhost%3A1455%2Fauth%2Fcallback&state=s",
        )?;
        let raw = "http://localhost:1455/auth/callback?state=s&code=a%26b&untrusted=other";
        for status in [reqwest::StatusCode::FOUND, reqwest::StatusCode::OK] {
            let session = LoopbackChallenge::from_authorization_url(
                &url,
                Instant::now() + Duration::from_secs(30),
            )?;
            let result = session
                .relay_with(raw, |target| async move {
                    assert_eq!(
                        target.as_str(),
                        "http://127.0.0.1:1455/auth/callback?code=a%26b&state=s"
                    );
                    Ok(status)
                })
                .await;
            assert_eq!(result.is_ok(), status.is_success());
            assert_eq!(session.delivered(), status.is_success());
            assert!(
                session
                    .relay_with(raw, |_| async { panic!("replayed request") })
                    .await
                    .is_err()
            );
        }
        Ok(())
    }
}
