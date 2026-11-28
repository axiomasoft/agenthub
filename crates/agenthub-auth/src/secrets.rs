use crate::{AuthError, invalid};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{fmt, fs, path::Path};
use zeroize::Zeroize;

#[derive(Clone)]
pub struct RedactedString(String);
impl RedactedString {
    pub fn new(v: String) -> Self {
        Self(v)
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
}
impl fmt::Display for RedactedString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("***REDACTED***")
    }
}
impl fmt::Debug for RedactedString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
impl Drop for RedactedString {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

pub fn resolve_secret_ref(secret_ref: &str) -> Result<RedactedString, AuthError> {
    let mut value = if let Some(var) = secret_ref.strip_prefix("env:") {
        if var.is_empty()
            || var.starts_with(|c: char| c.is_ascii_digit())
            || !var.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err(invalid("invalid environment variable name"));
        }
        std::env::var(var).map_err(|_| invalid("secret unavailable"))?
    } else if let Some(path) = secret_ref
        .strip_prefix("file:")
        .filter(|v| Path::new(v).is_absolute())
    {
        fs::read_to_string(path).map_err(|_| invalid("secret unavailable"))?
    } else {
        return Err(invalid("unsupported secret reference"));
    };
    value.truncate(value.trim_end_matches(['\r', '\n']).len());
    if value.is_empty() {
        return Err(invalid("empty secret"));
    }
    Ok(RedactedString::new(value))
}

pub fn parse_bearer_token(header: &str) -> Result<(&str, &str), AuthError> {
    let (scheme, token) = header
        .split_once(' ')
        .ok_or(invalid("invalid bearer token"))?;
    let parts = token
        .strip_prefix("sk-agenthub-")
        .and_then(|s| s.split_once('.'));
    let valid = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    };
    parts
        .filter(|(id, secret)| scheme.eq_ignore_ascii_case("Bearer") && valid(id) && valid(secret))
        .ok_or(invalid("invalid bearer token"))
}
pub fn verify_client_secret(
    pepper: &RedactedString,
    secret: &str,
    expected_hex_hmac: &str,
) -> bool {
    let mut digest = [0u8; 32];
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(pepper.expose().as_bytes()) else {
        return false;
    };
    mac.update(secret.as_bytes());
    hex::decode_to_slice(expected_hex_hmac, &mut digest).is_ok()
        && mac.verify_slice(&digest).is_ok()
}
