use chrono::TimeDelta;
use uuid::Uuid;

use super::*;
use crate::test_support::timestamp;

fn candidate(id: u128) -> AccountCandidate {
    AccountCandidate {
        account_id: AccountId(Uuid::from_u128(id)),
        is_active: true,
        is_allowed: true,
        cooldown_until: None,
        has_free_slot: true,
        owns_warm_lease_for_job: false,
        window_5h: QuotaWindowState::Unknown,
        window_7d: QuotaWindowState::Unknown,
        last_dispatched_at: None,
    }
}

fn active(used_fraction: f64, duration: u32, resets_in: Option<i64>) -> QuotaWindowState {
    QuotaWindowState::Active {
        used_fraction,
        resets_at: resets_in.map(|seconds| timestamp() + TimeDelta::seconds(seconds)),
        window_seconds: duration,
        window_generation: 1,
        probed_at: Some(timestamp()),
    }
}

fn assert_score(actual: Option<f64>, expected: f64) {
    let Some(actual) = actual else {
        panic!("expected score {expected}, got an ineligible candidate");
    };
    assert!(
        (actual - expected).abs() < 1e-12,
        "expected {expected}, got {actual}"
    );
}

#[test]
fn activity_permissions_slots_and_cooldown_gate_dispatch() {
    let cfg = SchedulerConfig::default();
    let now = timestamp();
    for active in [false, true] {
        for allowed in [false, true] {
            for free in [false, true] {
                for warm in [false, true] {
                    for offset in [None, Some(-1), Some(0), Some(1)] {
                        let mut c = candidate(1);
                        c.is_active = active;
                        c.is_allowed = allowed;
                        c.has_free_slot = free;
                        c.owns_warm_lease_for_job = warm;
                        c.cooldown_until = offset.map(|secs| now + TimeDelta::seconds(secs));
                        assert_eq!(
                            score_account(&c, &cfg, now).is_some(),
                            active && allowed && (free || warm) && offset != Some(1),
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn utilization_thresholds_are_inclusive_and_only_apply_to_active_windows() {
    let cfg = SchedulerConfig::default();
    let now = timestamp();
    let mut c = candidate(1);
    for (used, allowed) in [
        (-0.01, false),
        (0.0, true),
        (0.939_999, true),
        (0.94, false),
        (0.940_001, false),
        (f64::NAN, false),
    ] {
        c.window_5h = active(used, 18_000, None);
        assert_eq!(score_account(&c, &cfg, now).is_some(), allowed);
    }
    c.window_5h = QuotaWindowState::NotApplicable;
    for (used, allowed) in [
        (-0.01, false),
        (0.0, true),
        (0.959_999, true),
        (0.96, false),
        (0.960_001, false),
        (f64::INFINITY, false),
    ] {
        c.window_7d = active(used, 604_800, Some(-1));
        assert_eq!(score_account(&c, &cfg, now).is_some(), allowed);
    }
    c.window_7d = active(0.90, 604_800, None);
    let stricter = SchedulerConfig {
        max_7d_utilization: 0.90,
        ..cfg
    };
    assert_eq!(score_account(&c, &stricter, now), None);
}

#[test]
fn scheduler_config_rejects_nonfinite_and_out_of_range_values() -> Result<(), toml::de::Error> {
    for (field, out_of_range) in [
        ("max_5h_utilization", &["-0.01", "1.01"][..]),
        ("max_7d_utilization", &["-0.01", "1.01"][..]),
        ("weight_7d", &["-0.01", "1.01"][..]),
        ("weight_5h", &["-0.01", "1.01"][..]),
        ("urgency_cap", &["-0.01", "0.0"][..]),
        ("min_tau_7d", &["-0.01", "0.0", "1.01"][..]),
        ("min_tau_5h", &["-0.01", "0.0", "1.01"][..]),
        ("beta_warm", &["0.99", "1.21"][..]),
        ("unknown_window_assumed_remaining", &["-0.01", "1.01"][..]),
    ] {
        for value in ["nan", "inf", "-inf"]
            .into_iter()
            .chain(out_of_range.iter().copied())
        {
            let input = format!("{field} = {value}");
            assert!(
                toml::from_str::<SchedulerConfig>(&input).is_err(),
                "{input}"
            );
        }
    }

    let cfg: SchedulerConfig = toml::from_str(
        "max_5h_utilization = 1.0\nmin_tau_7d = 1.0\nweight_7d = 0.0\nbeta_warm = 1.20",
    )?;
    assert!(cfg.is_valid());
    assert_eq!(
        cfg.max_7d_utilization,
        SchedulerConfig::default().max_7d_utilization
    );
    Ok(())
}

#[test]
fn invalid_runtime_scheduler_config_blocks_scoring_and_ranking() {
    let mut exhausted = candidate(1);
    exhausted.window_5h = active(1.0, 18_000, None);
    let candidates = [exhausted, candidate(2)];
    let now = timestamp();
    for cfg in [
        SchedulerConfig {
            max_5h_utilization: f64::NAN,
            ..SchedulerConfig::default()
        },
        SchedulerConfig {
            max_7d_utilization: 1.1,
            ..SchedulerConfig::default()
        },
        SchedulerConfig {
            min_tau_5h: 0.0,
            ..SchedulerConfig::default()
        },
    ] {
        for candidate in &candidates {
            assert_eq!(score_account(candidate, &cfg, now), None);
        }
        assert!(rank_candidates(&candidates, &cfg, now).is_empty());
    }
}

#[test]
fn unknown_not_applicable_and_active_windows_score_differently() {
    let cfg = SchedulerConfig::default();
    let now = timestamp();
    let mut c = candidate(1);
    assert_score(score_account(&c, &cfg, now), 0.25);

    c.window_5h = QuotaWindowState::NotApplicable;
    c.window_7d = active(0.2, 604_800, None);
    assert_score(score_account(&c, &cfg, now), 0.8 * 0.8);
    c.window_5h = QuotaWindowState::Unknown;
    assert_score(
        score_account(&c, &cfg, now),
        0.5 * (0.65 * 0.8 + 0.35 * 0.5),
    );

    c.window_5h = active(0.1, 18_000, None);
    c.window_7d = QuotaWindowState::Unknown;
    assert_score(
        score_account(&c, &cfg, now),
        0.5 * (0.65 * 0.5 + 0.35 * 0.9),
    );
    c.window_7d = QuotaWindowState::NotApplicable;
    assert_score(score_account(&c, &cfg, now), 0.9 * (0.65 + 0.35 * 0.9));
    c.window_5h = QuotaWindowState::NotApplicable;
    assert_score(score_account(&c, &cfg, now), 1.0);

    c.window_5h = QuotaWindowState::Unknown;
    c.window_7d = QuotaWindowState::Unknown;
    let conservative = SchedulerConfig {
        unknown_window_assumed_remaining: 0.3,
        ..cfg
    };
    assert_score(score_account(&c, &conservative, now), 0.09);
}

#[test]
fn tau_floors_hold_below_and_at_the_boundary_for_each_window() {
    let cfg = SchedulerConfig {
        urgency_cap: 100.0,
        ..SchedulerConfig::default()
    };
    let now = timestamp();
    let mut c = candidate(1);
    c.window_5h = QuotaWindowState::NotApplicable;
    for (secs, tau) in [
        (-1, 0.02),
        (0, 0.02),
        (1, 0.02),
        (12_096, 0.02),
        (24_192, 0.04),
    ] {
        c.window_7d = active(0.8, 604_800, Some(secs));
        assert_score(score_account(&c, &cfg, now), 0.2 * 0.2 / tau);
    }
    c.window_7d = active(0.5, 604_800, Some(604_800));
    for (secs, tau) in [(-1, 0.05), (0, 0.05), (1, 0.05), (900, 0.05), (1_800, 0.1)] {
        c.window_5h = active(0.9, 18_000, Some(secs));
        assert_score(
            score_account(&c, &cfg, now),
            0.1 * (0.65 * 0.5 + 0.35 * 0.1 / tau),
        );
    }
}

#[test]
fn weights_urgency_cap_and_warm_multiplier_are_configurable() {
    let now = timestamp();
    let mut cfg = SchedulerConfig::default();
    let mut c = candidate(1);
    c.window_5h = active(0.5, 18_000, Some(9_000));
    c.window_7d = active(0.25, 604_800, Some(302_400));
    let base = 0.5 * (0.65 * 1.5 + 0.35 * 1.0);
    assert_score(score_account(&c, &cfg, now), base);
    c.owns_warm_lease_for_job = true;
    c.has_free_slot = false;
    assert_score(score_account(&c, &cfg, now), base);

    cfg.weight_7d = 0.8;
    cfg.weight_5h = 0.2;
    cfg.beta_warm = 1.20;
    assert_score(
        score_account(&c, &cfg, now),
        0.5 * (0.8 * 1.5 + 0.2 * 1.0) * 1.2,
    );
    c.window_5h = active(0.5, 18_000, Some(0));
    c.window_7d = active(0.25, 604_800, Some(0));
    assert_score(score_account(&c, &cfg, now), 0.5 * 3.5 * 1.2);
    cfg.urgency_cap = 2.0;
    assert_score(score_account(&c, &cfg, now), 0.5 * 2.0 * 1.2);
}

#[test]
fn ranking_uses_score_then_oldest_dispatch_then_account_id() {
    let now = timestamp();
    let cfg = SchedulerConfig::default();
    let mut latest = candidate(1);
    latest.last_dispatched_at = Some(now);
    let mut earlier = candidate(2);
    earlier.last_dispatched_at = Some(now - TimeDelta::seconds(1));
    let mut fastest = candidate(5);
    fastest.last_dispatched_at = Some(now);
    fastest.window_5h = active(0.5, 18_000, Some(9_000));
    fastest.window_7d = active(0.5, 604_800, Some(302_400));
    let mut ineligible = candidate(6);
    ineligible.is_allowed = false;
    let mut candidates = vec![
        latest,
        candidate(4),
        fastest,
        earlier,
        candidate(3),
        ineligible,
    ];
    let expected = [(5, 0.5), (3, 0.25), (4, 0.25), (2, 0.25), (1, 0.25)]
        .map(|(id, score)| (AccountId(Uuid::from_u128(id)), score));
    assert_eq!(rank_candidates(&candidates, &cfg, now), expected);
    candidates.reverse();
    assert_eq!(rank_candidates(&candidates, &cfg, now), expected);
    assert!(rank_candidates(&[], &cfg, now).is_empty());
}

#[test]
fn sooner_reset_wins_between_active_accounts_with_equal_remaining_quota() {
    let cfg = SchedulerConfig::default();
    let now = timestamp();
    let mut later = candidate(1);
    later.window_5h = active(0.6, 18_000, Some(9_000));
    later.window_7d = active(0.6, 604_800, Some(302_400));
    let mut sooner = later.clone();
    sooner.account_id = AccountId(Uuid::from_u128(2));
    sooner.last_dispatched_at = Some(now);
    sooner.window_7d = active(0.6, 604_800, Some(151_200));

    let ranked = rank_candidates(&[later, sooner], &cfg, now);
    assert_eq!(ranked[0].0, AccountId(Uuid::from_u128(2)));
    assert_score(Some(ranked[0].1), 0.4 * (0.65 * 1.6 + 0.35 * 0.8));
    assert_score(Some(ranked[1].1), 0.4 * 0.8);
}

#[test]
fn fair_order_prefers_less_busy_tenants_then_fifo_then_job_id() {
    let now = timestamp();
    let queued = |id, tenant, created| QueuedJobMeta {
        job_id: JobId(Uuid::from_u128(id)),
        tenant_id: TenantId(Uuid::from_u128(tenant)),
        created_at: now + TimeDelta::seconds(created),
    };
    let mut jobs = [
        queued(4, 1, 0),
        queued(1, 2, 4),
        queued(3, 3, 5),
        queued(2, 4, 5),
        queued(5, 2, 2),
    ];
    let active = HashMap::from([
        (jobs[0].tenant_id, 2),
        (jobs[1].tenant_id, 1),
        (jobs[2].tenant_id, 0),
    ]);
    let expected = [2, 3, 5, 1, 4].map(|id| JobId(Uuid::from_u128(id)));
    assert_eq!(fair_tenant_order(&jobs, &active), expected);
    jobs.reverse();
    assert_eq!(fair_tenant_order(&jobs, &active), expected);
    assert!(fair_tenant_order(&[], &active).is_empty());
}
