//! Profile-exclusive quota probes. Missing allowance stays unknown.
use crate::{
    CliSandbox,
    process::{bounded, record_identity},
    rpc::Wire,
    types::*,
    warm_registry::{LeaseHeartbeatHandle, WarmWorkerRegistry},
};
use agenthub_core::models::{AccountPolicy, ProviderKind};
use agenthub_db::{
    DbError,
    lease::{self, Maintenance, ProfileOwner},
};
use agenthub_sandbox::{BwrapProfile, CredentialsMount, StdinMode};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use std::{collections::BTreeMap, time::Duration};

#[derive(Debug, PartialEq)]
pub struct Window {
    pub group: String,
    pub seconds: Option<u32>,
    pub used_fraction: f64,
    pub resets_at: Option<i64>,
}
#[derive(Debug)]
pub struct ProbeResult {
    pub ordinary_usage_allowed: Option<bool>,
    pub windows: Vec<Window>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CodexWindow {
    window_duration_mins: u32,
    used_percent: f64,
    resets_at: Option<i64>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Limits {
    limit_id: Option<String>,
    primary: Option<CodexWindow>,
    secondary: Option<CodexWindow>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CodexLimits {
    ordinary_usage_allowed: Option<bool>,
    rate_limits: Limits,
    #[serde(default)]
    rate_limits_by_limit_id: Option<BTreeMap<String, Limits>>,
}

pub fn parse_codex(value: Value) -> WireResult<ProbeResult> {
    let report: CodexLimits = serde_json::from_value(value).map_err(fault)?;
    let mut groups = report.rate_limits_by_limit_id.unwrap_or_default();
    groups
        .entry(
            report
                .rate_limits
                .limit_id
                .clone()
                .unwrap_or_else(|| "codex".into()),
        )
        .or_insert(report.rate_limits);
    let mut windows = Vec::new();
    for (group, limits) in groups {
        for w in [limits.primary, limits.secondary].into_iter().flatten() {
            if !(1..=44_640).contains(&w.window_duration_mins) {
                continue;
            }
            if !(0.0..=100.0).contains(&w.used_percent) {
                return Err(fault("invalid usedPercent"));
            }
            windows.push(Window {
                group: group.clone(),
                seconds: Some(w.window_duration_mins * 60),
                used_fraction: w.used_percent / 100.0,
                resets_at: w.resets_at,
            });
        }
    }
    Ok(ProbeResult {
        ordinary_usage_allowed: report.ordinary_usage_allowed,
        windows,
    })
}

pub fn parse_agy(value: &Value) -> WireResult<ProbeResult> {
    let mut buckets = BTreeMap::new();
    for group in value["command"]["data"]["groups"]
        .as_array()
        .ok_or_else(|| fault("missing usage groups"))?
    {
        for b in group["buckets"]
            .as_array()
            .ok_or_else(|| fault("missing usage buckets"))?
        {
            let remaining = b["remaining_fraction"]
                .as_f64()
                .filter(|v| (0.0..=1.0).contains(v))
                .ok_or_else(|| fault("invalid remaining_fraction"))?;
            let resets_at = match &b["reset_time"] {
                Value::Null => None,
                Value::String(s) => {
                    Some(DateTime::parse_from_rfc3339(s).map_err(fault)?.timestamp())
                }
                v => Some(v.as_i64().ok_or_else(|| fault("invalid reset_time"))?),
            };
            let name = group["model_group"]
                .as_str()
                .or(group["name"].as_str())
                .or(b["model_id"].as_str())
                .ok_or_else(|| fault("missing quota group"))?;
            let seconds = match b.get("window_seconds") {
                None | Some(Value::Null) => agenthub_db::quotas::FIVE_HOURS as u32,
                Some(v) => v
                    .as_u64()
                    .and_then(|s| u32::try_from(s).ok())
                    .ok_or_else(|| fault("invalid window_seconds"))?,
            };
            let used = 1.0 - remaining;
            // The most restrictive bucket governs the group. At equal usage,
            // keep the later reset so input order cannot relax the estimate.
            let entry = buckets.entry((name, seconds)).or_insert((used, resets_at));
            if (used, resets_at) > *entry {
                *entry = (used, resets_at);
            }
        }
    }
    Ok(ProbeResult {
        ordinary_usage_allowed: None,
        windows: buckets
            .into_iter()
            .map(|((name, seconds), (used_fraction, resets_at))| Window {
                group: name.into(),
                seconds: Some(seconds),
                used_fraction,
                resets_at,
            })
            .collect(),
    })
}

pub enum ProbeTrigger {
    Admin,
    Background {
        last_probe: Option<DateTime<Utc>>,
        estimated_delta: f64,
    },
}
impl ProbeTrigger {
    pub fn eligible(&self, account: &AccountPolicy, now: DateTime<Utc>) -> bool {
        match self {
            Self::Admin => true,
            Self::Background {
                last_probe,
                estimated_delta,
            } => {
                account.allow_background_probe
                    && estimated_delta.is_finite()
                    && *estimated_delta > 0.0
                    && last_probe.is_none_or(|t| now - t >= chrono::Duration::minutes(45))
            }
        }
    }
}

pub async fn probe(
    db: &PgPool,
    owner: &ProfileOwner,
    sandbox: &CliSandbox,
    trigger: ProbeTrigger,
    rpc_timeout: Duration,
) -> Result<Option<ProbeResult>, DbError> {
    probe_cancellable(
        db,
        owner,
        sandbox,
        trigger,
        rpc_timeout,
        &tokio_util::sync::CancellationToken::new(),
    )
    .await
}

pub async fn probe_cancellable(
    db: &PgPool,
    owner: &ProfileOwner,
    sandbox: &CliSandbox,
    trigger: ProbeTrigger,
    rpc_timeout: Duration,
    stop: &tokio_util::sync::CancellationToken,
) -> Result<Option<ProbeResult>, DbError> {
    probe_cancellable_with_warm(db, owner, sandbox, trigger, rpc_timeout, stop, None).await
}

pub async fn probe_cancellable_with_warm(
    db: &PgPool,
    owner: &ProfileOwner,
    sandbox: &CliSandbox,
    trigger: ProbeTrigger,
    rpc_timeout: Duration,
    stop: &tokio_util::sync::CancellationToken,
    warm_workers: Option<&WarmWorkerRegistry>,
) -> Result<Option<ProbeResult>, DbError> {
    if stop.is_cancelled() {
        return Err(DbError::Cancelled);
    }
    let account = agenthub_db::accounts::get(db, owner.account_id).await?;
    if !trigger.eligible(&account, Utc::now()) {
        return Ok(None);
    }
    let (args, target, stdin_mode) = match account.provider {
        ProviderKind::Codex => (
            vec!["app-server", "--listen", "stdio://"],
            "/home/runner/.codex",
            StdinMode::Piped,
        ),
        ProviderKind::Agy => (
            vec!["-p", "/usage", "--output-format", "json"],
            "/home/runner/.gemini",
            StdinMode::Null,
        ),
        _ => return Err(DbError::Invalid("unsupported probe provider")),
    };
    let purpose = if matches!(trigger, ProbeTrigger::Admin) {
        Maintenance::ManualProbe
    } else {
        Maintenance::ScheduledProbe
    };
    let lease = match lease::acquire_account_lease(db, owner, purpose).await {
        Err(DbError::ProbeNotDue) => return Ok(None),
        lease => lease?,
    };
    let heartbeat = LeaseHeartbeatHandle::start(db.clone(), lease.fence.clone(), owner.ttl_secs);
    if let Some(warm) = warm_workers
        && let Err(e) = warm.evict_account(owner.account_id).await
    {
        drop(heartbeat);
        let _ = lease::release_maintenance_lease(db, &lease.fence).await;
        return Err(DbError::Io(std::io::Error::other(e)));
    }
    let extra_env = if account.provider == ProviderKind::Agy {
        let _ = std::fs::create_dir_all(account.profile_dir.join("xdg-config"));
        vec![(
            "XDG_CONFIG_HOME".into(),
            crate::process::AGY_XDG_CONFIG_HOME.into(),
        )]
    } else {
        vec![]
    };
    let profile = BwrapProfile::Login {
        ephemeral_home: sandbox.ephemeral_home.clone(),
        credentials: CredentialsMount {
            host_dir: account.profile_dir,
            container_target: target.into(),
            extra_env,
        },
        cli_bundle: sandbox.bundle.clone(),
        args: args.into_iter().map(String::from).collect(),
        uid: sandbox.uid,
    };
    let io = |e: CliInvokeError| DbError::Io(std::io::Error::other(e));
    let probed_at = Utc::now();
    let result = match sandbox.launch(profile, stdin_mode) {
        Ok(mut child) => {
            let read = async {
                record_identity(db, &lease.fence, &child).await?;
                if account.provider == ProviderKind::Codex {
                    let mut wire = Wire::attach(&mut child, sandbox.max_result_artifact_bytes)?;
                    wire.initialize().await?;
                    parse_codex(wire.rpc("account/rateLimits/read", json!({})).await?)
                } else {
                    let out = child
                        .child
                        .stdout
                        .take()
                        .ok_or_else(|| fault("missing probe stdout"))?;
                    let err = child
                        .child
                        .stderr
                        .take()
                        .ok_or_else(|| fault("missing probe stderr"))?;
                    let (data, _, status) = tokio::try_join!(
                        bounded(out, sandbox.max_result_artifact_bytes),
                        bounded(err, 1 << 20),
                        async { child.child.wait().await.map_err(fault) }
                    )?;
                    if !status.success() {
                        return Err(fault("usage probe failed"));
                    }
                    parse_agy(&super::types::json(&data)?)
                }
            };
            let r = tokio::select! {
                () = stop.cancelled() => Err(DbError::Cancelled),
                _=heartbeat.lost.cancelled()=>Err(DbError::LeaseLost),
                r=tokio::time::timeout(rpc_timeout.max(Duration::from_secs(8)),read)=>r.map_err(|_|DbError::DeadlineExceeded).and_then(|r|r.map_err(io)),
            };
            sandbox.stop(&mut child).await.map_err(io)?;
            r
        }
        Err(e) => Err(io(e)),
    };
    let result = match result {
        Ok(report) => {
            let snapshots = probe_snapshots(
                owner.account_id,
                &account.quota_scope_id,
                &report,
                probed_at,
            );
            agenthub_db::quotas::apply_leased_probe(
                db,
                &lease,
                &snapshots,
                report.ordinary_usage_allowed,
            )
            .await
            .map(|()| report)
        }
        Err(e) => Err(e),
    };
    if !lease::release_maintenance_lease(db, &lease.fence).await? {
        return Err(DbError::LeaseLost);
    }
    result.map(Some)
}

const MIN_WINDOW_SECONDS: u32 = 60;
const MAX_WINDOW_SECONDS: u32 = 2_678_400;

pub(crate) fn probe_snapshots<'a>(
    account_id: agenthub_core::AccountId,
    quota_scope_id: &'a str,
    report: &'a ProbeResult,
    probed_at: DateTime<Utc>,
) -> Vec<agenthub_db::quotas::ProbeSnapshot<'a>> {
    let mut snapshots = Vec::new();
    for window in &report.windows {
        let Some(seconds) = window
            .seconds
            .filter(|secs| (MIN_WINDOW_SECONDS..=MAX_WINDOW_SECONDS).contains(secs))
        else {
            continue;
        };
        snapshots.push(agenthub_db::quotas::ProbeSnapshot {
            account_id,
            model_group: &window.group,
            window_seconds: seconds as i32,
            quota_scope_id,
            window_state: "ACTIVE",
            reported_used: window.used_fraction,
            probed_at,
            resets_at: window
                .resets_at
                .and_then(|s| DateTime::from_timestamp(s, 0)),
            is_allowed: report.ordinary_usage_allowed.unwrap_or(false),
        });
    }
    snapshots.sort_unstable_by_key(|s| (s.model_group, s.window_seconds));
    snapshots
}

#[cfg(test)]
mod tests {
    use super::*;
    use agenthub_core::AccountId;

    #[test]
    fn probe_snapshots_accepts_windows_60_to_31_days_and_skips_out_of_range() {
        let now = Utc::now();
        let report = ProbeResult {
            ordinary_usage_allowed: Some(true),
            windows: vec![
                Window {
                    group: "gemini".into(),
                    seconds: Some(0),
                    used_fraction: 0.1,
                    resets_at: None,
                },
                Window {
                    group: "gemini".into(),
                    seconds: Some(59),
                    used_fraction: 0.1,
                    resets_at: None,
                },
                Window {
                    group: "gemini".into(),
                    seconds: Some(3_600),
                    used_fraction: 0.2,
                    resets_at: None,
                },
                Window {
                    group: "gemini".into(),
                    seconds: Some(18_000),
                    used_fraction: 0.3,
                    resets_at: None,
                },
                Window {
                    group: "gemini".into(),
                    seconds: Some(86_400),
                    used_fraction: 0.4,
                    resets_at: None,
                },
                Window {
                    group: "gemini".into(),
                    seconds: Some(604_800),
                    used_fraction: 0.5,
                    resets_at: None,
                },
                Window {
                    group: "gemini".into(),
                    seconds: Some(2_592_000),
                    used_fraction: 0.6,
                    resets_at: None,
                },
                Window {
                    group: "gemini".into(),
                    seconds: Some(2_678_401),
                    used_fraction: 0.7,
                    resets_at: None,
                },
            ],
        };
        let snapshots = probe_snapshots(AccountId::new_v4(), "scope", &report, now);
        let accepted: Vec<i32> = snapshots.iter().map(|s| s.window_seconds).collect();
        assert_eq!(accepted, vec![3_600, 18_000, 86_400, 604_800, 2_592_000]);
    }
}
