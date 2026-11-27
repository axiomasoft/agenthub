use std::collections::HashMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize, de};

use crate::ids::{AccountId, JobId, TenantId};
pub use crate::models::QuotaWindowState;

pub const WINDOW_5H_SECS: f64 = 18_000.0;
pub const WINDOW_7D_SECS: f64 = 604_800.0;

const FRACTION: std::ops::RangeInclusive<f64> = 0.0..=1.0;
const WARM_MULTIPLIER: std::ops::RangeInclusive<f64> = 1.0..=1.20;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SchedulerConfig {
    #[serde(deserialize_with = "deserialize_fraction")]
    pub max_5h_utilization: f64,
    #[serde(deserialize_with = "deserialize_fraction")]
    pub max_7d_utilization: f64,
    #[serde(deserialize_with = "deserialize_fraction")]
    pub weight_7d: f64,
    #[serde(deserialize_with = "deserialize_fraction")]
    pub weight_5h: f64,
    #[serde(deserialize_with = "deserialize_urgency_cap")]
    pub urgency_cap: f64,
    #[serde(deserialize_with = "deserialize_tau")]
    pub min_tau_7d: f64,
    #[serde(deserialize_with = "deserialize_tau")]
    pub min_tau_5h: f64,
    #[serde(deserialize_with = "deserialize_warm_multiplier")]
    pub beta_warm: f64,
    #[serde(deserialize_with = "deserialize_fraction")]
    pub unknown_window_assumed_remaining: f64,
    pub warm_worker_idle_ttl_secs: u64,
}

impl SchedulerConfig {
    fn is_valid(&self) -> bool {
        [
            self.max_5h_utilization,
            self.max_7d_utilization,
            self.weight_7d,
            self.weight_5h,
            self.unknown_window_assumed_remaining,
        ]
        .iter()
        .all(|value| FRACTION.contains(value))
            && valid_urgency_cap(self.urgency_cap)
            && valid_tau(self.min_tau_7d)
            && valid_tau(self.min_tau_5h)
            && WARM_MULTIPLIER.contains(&self.beta_warm)
    }
}

fn valid_urgency_cap(value: f64) -> bool {
    value.is_finite() && value > 0.0
}

fn valid_tau(value: f64) -> bool {
    value > 0.0 && value <= 1.0
}

fn deserialize_fraction<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    deserialize_checked(deserializer, |value| FRACTION.contains(&value), "in [0, 1]")
}

fn deserialize_urgency_cap<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    deserialize_checked(deserializer, valid_urgency_cap, "finite and positive")
}

fn deserialize_tau<'de, D: Deserializer<'de>>(deserializer: D) -> Result<f64, D::Error> {
    deserialize_checked(deserializer, valid_tau, "in (0, 1]")
}

fn deserialize_warm_multiplier<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<f64, D::Error> {
    deserialize_checked(
        deserializer,
        |value| WARM_MULTIPLIER.contains(&value),
        "in [1, 1.20]",
    )
}

fn deserialize_checked<'de, D: Deserializer<'de>>(
    deserializer: D,
    is_valid: impl FnOnce(f64) -> bool,
    expected: &str,
) -> Result<f64, D::Error> {
    let value = f64::deserialize(deserializer)?;
    if is_valid(value) {
        Ok(value)
    } else {
        Err(de::Error::custom(format!(
            "expected a number {expected}, got {value}"
        )))
    }
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            max_5h_utilization: 0.94,
            max_7d_utilization: 0.96,
            weight_7d: 0.65,
            weight_5h: 0.35,
            urgency_cap: 3.5,
            min_tau_7d: 0.02,
            min_tau_5h: 0.05,
            beta_warm: 1.0,
            unknown_window_assumed_remaining: 0.5,
            warm_worker_idle_ttl_secs: 300,
        }
    }
}

#[derive(Debug, Clone)]
pub struct AccountCandidate {
    pub account_id: AccountId,
    pub is_active: bool,
    pub is_allowed: bool,
    pub cooldown_until: Option<DateTime<Utc>>,
    pub has_free_slot: bool,
    /// This job already owns the lease and worker for this account.
    pub owns_warm_lease_for_job: bool,
    pub window_5h: QuotaWindowState,
    pub window_7d: QuotaWindowState,
    pub last_dispatched_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuedJobMeta {
    pub job_id: JobId,
    pub tenant_id: TenantId,
    pub created_at: DateTime<Utc>,
}

pub fn score_account(
    candidate: &AccountCandidate,
    cfg: &SchedulerConfig,
    now: DateTime<Utc>,
) -> Option<f64> {
    if !cfg.is_valid()
        || !candidate.is_active
        || !candidate.is_allowed
        || !(candidate.has_free_slot || candidate.owns_warm_lease_for_job)
        || candidate.cooldown_until.is_some_and(|until| until > now)
    {
        return None;
    }

    let window_5h = window_terms(
        &candidate.window_5h,
        cfg.unknown_window_assumed_remaining,
        cfg.max_5h_utilization,
        cfg.min_tau_5h,
        WINDOW_5H_SECS,
        now,
    )?;
    let (r_7d, tau_7d) = window_terms(
        &candidate.window_7d,
        cfg.unknown_window_assumed_remaining,
        cfg.max_7d_utilization,
        cfg.min_tau_7d,
        WINDOW_7D_SECS,
        now,
    )?
    .unwrap_or((1.0, 1.0));

    let (remaining, urgency) = match window_5h {
        Some((r_5h, tau_5h)) => (
            r_5h.min(r_7d),
            (cfg.weight_7d * r_7d) / tau_7d + (cfg.weight_5h * r_5h) / tau_5h,
        ),
        None => (r_7d, r_7d / tau_7d),
    };
    let warm_factor = if candidate.owns_warm_lease_for_job {
        cfg.beta_warm
    } else {
        1.0
    };
    let score = remaining * urgency.min(cfg.urgency_cap) * warm_factor;
    score.is_finite().then_some(score)
}

/// The outer option rejects a saturated window. The inner option omits inapplicable windows.
fn window_terms(
    window: &QuotaWindowState,
    assumed_remaining: f64,
    max_utilization: f64,
    min_tau: f64,
    period_seconds: f64,
    now: DateTime<Utc>,
) -> Option<Option<(f64, f64)>> {
    match *window {
        QuotaWindowState::NotApplicable => Some(None),
        QuotaWindowState::Unknown => Some(Some((assumed_remaining, 1.0))),
        QuotaWindowState::Active {
            used_fraction,
            resets_at,
            ..
        } => {
            if !FRACTION.contains(&used_fraction) || used_fraction >= max_utilization {
                return None;
            }
            let remaining = 1.0 - used_fraction;
            let tau = resets_at.map_or(1.0, |reset| {
                ((reset - now).num_seconds().max(0) as f64 / period_seconds).max(min_tau)
            });
            Some(Some((remaining, tau)))
        }
    }
}

pub use score_account as score_candidate;

pub fn rank_candidates(
    candidates: &[AccountCandidate],
    cfg: &SchedulerConfig,
    now: DateTime<Utc>,
) -> Vec<(AccountId, f64)> {
    let mut scored: Vec<_> = candidates
        .iter()
        .filter_map(|candidate| {
            score_account(candidate, cfg, now)
                .map(|score| (candidate.account_id, score, candidate.last_dispatched_at))
        })
        .collect();

    scored.sort_unstable_by(|a, b| {
        b.1.total_cmp(&a.1)
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.0.cmp(&b.0))
    });
    scored
        .into_iter()
        .map(|(id, score, _)| (id, score))
        .collect()
}

pub fn fair_tenant_order(
    queued_jobs: &[QueuedJobMeta],
    active_per_tenant: &HashMap<TenantId, usize>,
) -> Vec<JobId> {
    let mut jobs: Vec<_> = queued_jobs.iter().collect();
    jobs.sort_unstable_by_key(|job| {
        (
            active_per_tenant.get(&job.tenant_id).copied().unwrap_or(0),
            job.created_at,
            job.job_id,
        )
    });
    jobs.into_iter().map(|job| job.job_id).collect()
}

#[cfg(test)]
mod tests;
