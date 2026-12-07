use crate::{AuthError, fault, invalid, secrets::RedactedString};
use std::{
    fs::{File, OpenOptions, Permissions},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    path::Path,
};
use url::Url;

fn open_existing(path: &Path) -> std::io::Result<File> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(nix::libc::O_NOFOLLOW | nix::libc::O_NONBLOCK)
        .open(path)?;
    let meta = f.metadata()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return Err(std::io::ErrorKind::InvalidData.into());
    }
    Ok(f)
}
pub fn configure_file_store(dir: &Path) -> Result<(), AuthError> {
    let path = dir.join("config.toml");
    let mut config = match open_existing(&path) {
        Ok(f) => {
            let mut s = String::new();
            f.take(1024 * 1024 + 1)
                .read_to_string(&mut s)
                .map_err(fault)?;
            if s.len() > 1024 * 1024 {
                return Err(invalid("oversized Codex configuration"));
            }
            s.parse::<toml::Table>().map_err(fault)?
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => toml::Table::new(),
        Err(e) => return Err(fault(e)),
    };
    config.insert("cli_auth_credentials_store".into(), "file".into());
    let mut tmp = tempfile::NamedTempFile::new_in(dir).map_err(fault)?;
    tmp.as_file()
        .set_permissions(Permissions::from_mode(0o600))
        .map_err(fault)?;
    tmp.write_all(toml::to_string(&config).map_err(fault)?.as_bytes())
        .map_err(fault)?;
    tmp.persist(path).map_err(fault)?;
    Ok(())
}

/// Ensures an `agy` CLI profile directory pins `modelProvider` to `"gemini"` and disables
/// Google One paid credits (`useG1Credits: false`) in `settings.json`, preserving other keys.
pub fn configure_agy_settings(dir: &Path) -> Result<(), AuthError> {
    let path = dir.join("settings.json");
    let mut settings = match open_existing(&path) {
        Ok(f) => {
            let mut s = String::new();
            f.take(1024 * 1024 + 1)
                .read_to_string(&mut s)
                .map_err(fault)?;
            if s.len() > 1024 * 1024 {
                return Err(invalid("oversized agy settings.json"));
            }
            if s.trim().is_empty() {
                serde_json::Map::new()
            } else {
                serde_json::from_str::<serde_json::Value>(&s)
                    .map_err(fault)?
                    .as_object()
                    .cloned()
                    .ok_or_else(|| invalid("agy settings.json must be a JSON object"))?
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => serde_json::Map::new(),
        Err(e) => return Err(fault(e)),
    };
    if settings.get("modelProvider").and_then(|v| v.as_str()) == Some("gemini")
        && settings.get("useG1Credits").and_then(|v| v.as_bool()) == Some(false)
    {
        return Ok(());
    }
    settings.insert("modelProvider".into(), serde_json::json!("gemini"));
    settings.insert("useG1Credits".into(), serde_json::json!(false));
    let mut tmp = tempfile::NamedTempFile::new_in(dir).map_err(fault)?;
    tmp.as_file()
        .set_permissions(Permissions::from_mode(0o600))
        .map_err(fault)?;
    let bytes = serde_json::to_vec_pretty(&serde_json::Value::Object(settings)).map_err(fault)?;
    tmp.write_all(&bytes).map_err(fault)?;
    tmp.persist(path).map_err(fault)?;
    Ok(())
}
#[derive(PartialEq, Eq)]
pub struct CredentialStamp(u64, u64, i64, i64);
fn stamp(file: &File) -> std::io::Result<CredentialStamp> {
    let m = file.metadata()?;
    Ok(CredentialStamp(m.dev(), m.ino(), m.mtime(), m.mtime_nsec()))
}
pub fn before_login(path: &Path) -> Result<Option<CredentialStamp>, AuthError> {
    match open_existing(path) {
        Ok(f) => Ok(Some(stamp(&f).map_err(fault)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(fault(e)),
    }
}
pub fn verify_fresh_credentials(
    path: &Path,
    before: Option<&CredentialStamp>,
) -> Result<(), AuthError> {
    let f = open_existing(path).map_err(fault)?;
    if Some(&stamp(&f).map_err(fault)?) == before || f.metadata().map_err(fault)?.len() == 0 {
        return Err(invalid("login did not update credentials"));
    }
    f.set_permissions(Permissions::from_mode(0o600))
        .map_err(fault)
}
pub(crate) async fn wait_for_fresh_credentials(
    path: &Path,
    before: Option<&CredentialStamp>,
) -> Result<(), AuthError> {
    // Bind completion to this login, including stores which publish by rename.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        match before_login(path)? {
            Some(stamp) if Some(&stamp) != before => return verify_fresh_credentials(path, before),
            _ if tokio::time::Instant::now() >= deadline => {
                return Err(invalid("login did not publish fresh credentials"));
            }
            _ => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
        }
    }
}
/// Parse only complete tokens. The terminal can split either an URL or a code
/// anywhere, including inside a colour escape.
pub(crate) fn plain_output(bytes: &[u8]) -> String {
    let mut it = bytes.iter().copied().peekable();
    let mut text = Vec::new();
    while let Some(b) = it.next() {
        if b == 27 && it.next_if_eq(&b'[').is_some() {
            for c in it.by_ref() {
                if (0x40..=0x7e).contains(&c) {
                    break;
                }
            }
        } else {
            text.push(b);
        }
    }
    String::from_utf8_lossy(&text).into_owned()
}
pub(crate) fn authorization_urls(text: &str) -> impl Iterator<Item = Url> + '_ {
    let end = text.rfind(char::is_whitespace).unwrap_or(0);
    text[..end]
        .split_whitespace()
        .filter_map(|s| Url::parse(s).ok())
        .filter(|u| {
            u.scheme() == "https"
                && u.host_str().is_some()
                && u.username().is_empty()
                && u.password().is_none()
        })
}
pub fn authorization_url(text: &str) -> Option<Url> {
    authorization_urls(text).next()
}
pub fn device_challenge(text: &str) -> Option<(Url, RedactedString)> {
    let url = authorization_url(text)?;
    let end = text.rfind(char::is_whitespace)?;
    let code = text[..end].split_whitespace().find(|s| {
        let Some((a, b)) = s.split_once('-') else {
            return false;
        };
        [a, b].iter().all(|p| {
            (3..=6).contains(&p.len())
                && p.bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
        })
    })?;
    Some((url, RedactedString::new(code.into())))
}

pub fn authenticated_identity(output: &str, expected: &str) -> Result<bool, AuthError> {
    // Accept the structured status of a provider adapter or the native Codex
    // "Logged in using ..." status. Never include CLI output in errors.
    let value = serde_json::from_str::<serde_json::Value>(output.trim()).ok();
    let identity = if let Some(v) = &value {
        if v.get("authenticated").and_then(|x| x.as_bool()) != Some(true) {
            return Err(AuthError::AuthRequired);
        }
        v.get("email")
            .or_else(|| v.get("account_id"))
            .and_then(|v| v.as_str())
    } else {
        let line = output
            .lines()
            .map(str::trim)
            .find(|l| {
                l.starts_with("Logged in using ")
                    || l.starts_with("Logged in as ")
                    || l.starts_with("You are logged in with ")
            })
            .ok_or(AuthError::AuthRequired)?;
        output
            .lines()
            .map(str::trim)
            .find_map(|s| {
                s.strip_prefix("Email:")
                    .or_else(|| s.strip_prefix("Account ID:"))
                    .map(str::trim)
            })
            .or_else(|| line.strip_prefix("Logged in as "))
            .or_else(|| line.split_whitespace().find(|s| s.contains('@')))
            .map(|s| s.trim_matches(['(', ')', '<', '>']))
    };
    check_identity(identity, expected)
}

pub(crate) fn check_identity(identity: Option<&str>, expected: &str) -> Result<bool, AuthError> {
    match identity {
        Some(id) if id.eq_ignore_ascii_case(expected) => Ok(true),
        Some(_) => Err(invalid("authenticated identity mismatch")),
        None => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    #[test]
    fn configure_agy_settings_creates_and_preserves_existing_keys() -> TestResult {
        let dir = tempfile::tempdir()?;
        configure_agy_settings(dir.path())?;
        let created: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.path().join("settings.json"))?)?;
        assert_eq!(
            created,
            serde_json::json!({
                "modelProvider": "gemini",
                "useG1Credits": false
            })
        );

        std::fs::write(
            dir.path().join("settings.json"),
            r#"{"selectedAuthType":"oauth","useG1Credits":true,"modelProvider":"other"}"#,
        )?;
        configure_agy_settings(dir.path())?;
        let updated: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.path().join("settings.json"))?)?;
        assert_eq!(updated["selectedAuthType"], "oauth");
        assert_eq!(updated["modelProvider"], "gemini");
        assert_eq!(updated["useG1Credits"], false);
        Ok(())
    }
}
