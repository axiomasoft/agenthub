//! W3C Trace Context (`traceparent`) parser, generator, and child-span propagation helpers.

use std::fmt;

use sha2::{Digest, Sha256};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceContext {
    pub version: u8,
    pub trace_id: String,
    pub parent_id: String,
    pub trace_flags: u8,
}

impl TraceContext {
    /// Parse a strict W3C `traceparent` header (`00-<32-hex>-<16-hex>-<2-hex>`).
    pub fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        let mut parts = trimmed.split('-');
        let version_str = parts.next()?;
        let trace_id = parts.next()?;
        let parent_id = parts.next()?;
        let flags_str = parts.next()?;
        if parts.next().is_some() {
            return None;
        }
        if version_str.len() != 2
            || flags_str.len() != 2
            || trace_id.len() != 32
            || parent_id.len() != 16
        {
            return None;
        }
        if !is_lower_hex(version_str)
            || !is_lower_hex(trace_id)
            || !is_lower_hex(parent_id)
            || !is_lower_hex(flags_str)
        {
            return None;
        }
        let version = u8::from_str_radix(version_str, 16).ok()?;
        if version == 0xff {
            return None;
        }
        let trace_flags = u8::from_str_radix(flags_str, 16).ok()?;
        if trace_id.bytes().all(|b| b == b'0') || parent_id.bytes().all(|b| b == b'0') {
            return None;
        }
        Some(Self {
            version,
            trace_id: trace_id.to_owned(),
            parent_id: parent_id.to_owned(),
            trace_flags,
        })
    }

    /// Derive a new root `TraceContext` deterministically from a `job_id`.
    pub fn for_job(job_id: Uuid) -> Self {
        let mut trace_id = format!("{:032x}", job_id.as_u128());
        if trace_id.bytes().all(|b| b == b'0') {
            trace_id = "01000000000000000000000000000001".into();
        }
        let digest = Sha256::digest(job_id.as_bytes());
        let parent_id = non_zero_span_hex(&digest[..8]);
        Self {
            version: 0,
            trace_id,
            parent_id,
            trace_flags: 1,
        }
    }

    /// Derive a child span keeping `trace_id` and `trace_flags` while rotating `parent_id`.
    pub fn child_span(&self, label: &str, attempt: i32) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(self.trace_id.as_bytes());
        hasher.update(self.parent_id.as_bytes());
        hasher.update(label.as_bytes());
        hasher.update(attempt.to_le_bytes());
        let digest = hasher.finalize();
        Self {
            version: self.version,
            trace_id: self.trace_id.clone(),
            parent_id: non_zero_span_hex(&digest[..8]),
            trace_flags: self.trace_flags,
        }
    }

    pub fn to_header_value(&self) -> String {
        format!(
            "{:02x}-{}-{}-{:02x}",
            self.version, self.trace_id, self.parent_id, self.trace_flags
        )
    }
}

impl fmt::Display for TraceContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_header_value())
    }
}

fn is_lower_hex(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn non_zero_span_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(16);
    for (idx, b) in bytes.iter().take(8).enumerate() {
        let v = if idx == 0 && bytes.iter().take(8).all(|&x| x == 0) {
            1
        } else {
            *b
        };
        use fmt::Write as _;
        let _ = write!(&mut out, "{v:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_traceparent_derives_child_and_rejects_malformed() {
        let raw = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let Some(ctx) = TraceContext::parse(raw) else {
            panic!("expected valid traceparent");
        };
        assert_eq!(ctx.to_header_value(), raw);

        let child = ctx.child_span("worker", 1);
        assert_eq!(child.trace_id, ctx.trace_id);
        assert_ne!(child.parent_id, ctx.parent_id);
        assert!(TraceContext::parse(&child.to_header_value()).is_some());

        for bad in [
            "",
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            "00-short-00f067aa0ba902b7-01",
        ] {
            assert!(TraceContext::parse(bad).is_none(), "must reject {bad}");
        }
    }
}
