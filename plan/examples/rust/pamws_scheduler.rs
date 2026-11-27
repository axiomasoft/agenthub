//! Эталонная реализация математики планировщика PAMWS (`agenthub-core/src/pamws.rs`).
//!
//! Особенности:
//! - `#[serde(default)]` на `SchedulerConfig` гарантирует совместимость с частичным TOML.
//! - Различаются `Unknown`, `NotApplicable` и `Active` окна.
//! - Для продолжения тёплого worker (`has_warm_worker_for_job == true`, т.е. этот job УЖЕ владеет слотом)
//!   используется отдельный путь, чтобы `has_free_slot == false` не отсекал собственный закреплённый worker.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const WINDOW_5H_SECS: f64 = 18_000.0;
pub const WINDOW_7D_SECS: f64 = 604_800.0;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SchedulerConfig {
    pub max_5h_utilization: f64,
    pub max_7d_utilization: f64,
    pub weight_7d: f64,
    pub weight_5h: f64,
    pub urgency_cap: f64,
    pub min_tau_7d: f64,
    pub min_tau_5h: f64,
    /// По умолчанию 1.0 до эмпирической калибровки по метрикам `cached_read_tokens`.
    pub beta_warm: f64,
    pub unknown_window_assumed_remaining: f64,
    pub warm_worker_idle_ttl_secs: u64,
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
            unknown_window_assumed_remaining: 0.50,
            warm_worker_idle_ttl_secs: 300,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum QuotaWindowState {
    Unknown,
    NotApplicable,
    Active {
        used_fraction: f64,
        resets_at: Option<DateTime<Utc>>,
    },
}

#[derive(Debug, Clone)]
pub struct AccountCandidate {
    pub account_id: Uuid,
    pub is_active: bool,
    pub is_allowed: bool,
    pub cooldown_until: Option<DateTime<Utc>>,
    pub has_free_slot: bool,
    /// `true`, если данная `job_id` УЖЕ держит активный lease + warm worker на этом аккаунте.
    pub owns_warm_lease_for_job: bool,
    pub window_5h: QuotaWindowState,
    pub window_7d: QuotaWindowState,
    pub last_dispatched_at: Option<DateTime<Utc>>,
}

pub fn score_candidate(
    c: &AccountCandidate,
    cfg: &SchedulerConfig,
    now: DateTime<Utc>,
) -> Option<f64> {
    if !c.is_active || !c.is_allowed {
        return None;
    }
    if !c.has_free_slot && !c.owns_warm_lease_for_job {
        return None;
    }
    if c.cooldown_until.is_some_and(|until| until > now) {
        return None;
    }

    let r_5h_opt = match &c.window_5h {
        QuotaWindowState::NotApplicable => None,
        QuotaWindowState::Unknown => Some((cfg.unknown_window_assumed_remaining, 1.0)),
        QuotaWindowState::Active {
            used_fraction,
            resets_at,
        } => {
            if *used_fraction >= cfg.max_5h_utilization {
                return None;
            }
            let r = (1.0 - *used_fraction).clamp(0.0, 1.0);
            let tau = resets_at
                .map(|t| {
                    ((t - now).num_seconds().max(0) as f64 / WINDOW_5H_SECS).max(cfg.min_tau_5h)
                })
                .unwrap_or(1.0);
            Some((r, tau))
        }
    };

    let (r_7d, tau_7d) = match &c.window_7d {
        QuotaWindowState::NotApplicable => (1.0, 1.0),
        QuotaWindowState::Unknown => (cfg.unknown_window_assumed_remaining, 1.0),
        QuotaWindowState::Active {
            used_fraction,
            resets_at,
        } => {
            if *used_fraction >= cfg.max_7d_utilization {
                return None;
            }
            let r = (1.0 - *used_fraction).clamp(0.0, 1.0);
            let tau = resets_at
                .map(|t| {
                    ((t - now).num_seconds().max(0) as f64 / WINDOW_7D_SECS).max(cfg.min_tau_7d)
                })
                .unwrap_or(1.0);
            (r, tau)
        }
    };

    let (min_remaining, raw_urgency) = match r_5h_opt {
        Some((r_5h, tau_5h)) => (
            r_5h.min(r_7d),
            cfg.weight_7d * (r_7d / tau_7d) + cfg.weight_5h * (r_5h / tau_5h),
        ),
        None => (r_7d, r_7d / tau_7d),
    };

    let urgency = raw_urgency.min(cfg.urgency_cap);
    let warm_factor = if c.owns_warm_lease_for_job {
        cfg.beta_warm
    } else {
        1.0
    };

    Some(min_remaining * urgency * warm_factor)
}

pub fn rank_candidates(
    candidates: &[AccountCandidate],
    cfg: &SchedulerConfig,
    now: DateTime<Utc>,
) -> Vec<(Uuid, f64)> {
    let mut scored: Vec<(Uuid, f64, Option<DateTime<Utc>>)> = candidates
        .iter()
        .filter_map(|c| {
            score_candidate(c, cfg, now).map(|s| (c.account_id, s, c.last_dispatched_at))
        })
        .collect();

    scored.sort_by(|a, b| {
        b.1.total_cmp(&a.1)
            .then_with(|| a.2.cmp(&b.2))
            .then_with(|| a.0.cmp(&b.0))
    });

    scored.into_iter().map(|(id, s, _)| (id, s)).collect()
}
