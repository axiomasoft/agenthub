use uuid::Uuid;

use super::*;
use crate::{
    ids::TenantId,
    test_support::{account, job},
};

const PROVIDERS: [ProviderKind; 6] = [
    ProviderKind::Agy,
    ProviderKind::Codex,
    ProviderKind::Claude,
    ProviderKind::Gemini,
    ProviderKind::Grok,
    ProviderKind::OpenAiCompatible,
];
const TIERS: [ContractTier; 4] = [
    ContractTier::PersonalSubscription,
    ContractTier::WorkspaceEnterprise,
    ContractTier::ApiKeyPaid,
    ContractTier::LocalSelfHosted,
];

fn evaluate(account: &AccountPolicy, job: &JobContext) -> Result<(), PolicyDenyReason> {
    EligibilityMatrix::evaluate_candidate(account, "model-scope", job, "model", "node-a", None)
}

#[test]
fn requires_active_status_on_every_provider() {
    for provider in PROVIDERS {
        let mut account = account(provider);
        for status in [
            AccountStatus::PendingAuth,
            AccountStatus::Active,
            AccountStatus::Cooldown,
            AccountStatus::AuthExpired,
            AccountStatus::Disabled,
        ] {
            account.status = status;
            let expected = if status == AccountStatus::Active {
                Ok(())
            } else {
                Err(PolicyDenyReason::AccountNotActive)
            };
            assert_eq!(evaluate(&account, &job()), expected);
        }
    }
}

#[test]
fn only_http_is_node_independent_and_provider_allowlist_applies_to_all() {
    let mut job = job();
    for provider in PROVIDERS {
        let mut account = account(provider);
        account.node_id = "node-b".into();
        assert_eq!(
            evaluate(&account, &job),
            if provider == ProviderKind::OpenAiCompatible {
                Ok(())
            } else {
                Err(PolicyDenyReason::WrongNode)
            },
        );

        account.node_id = "node-a".into();
        job.routing_policy.allowed_providers = vec![provider];
        assert_eq!(evaluate(&account, &job), Ok(()));
        job.routing_policy.allowed_providers.clear();
        job.routing_policy
            .allowed_providers
            .extend(PROVIDERS.into_iter().filter(|p| *p != provider));
        assert_eq!(
            evaluate(&account, &job),
            Err(PolicyDenyReason::ProviderNotAllowed)
        );
        job.routing_policy.allowed_providers.clear();
    }
}

#[test]
fn tenant_access_requires_ownership_an_explicit_grant_or_eligible_sharing() {
    let job = job();
    for contract_tier in TIERS {
        for owns in [false, true] {
            for explicitly_allowed in [false, true] {
                for shared in [false, true] {
                    let mut account = account(ProviderKind::Codex);
                    account.contract_tier = contract_tier;
                    account.owner_tenant_id = Some(if owns {
                        job.tenant_id
                    } else {
                        TenantId(Uuid::from_u128(99))
                    });
                    if explicitly_allowed {
                        account.allowed_tenants.push(job.tenant_id);
                    }
                    account.allow_shared_tenants = shared;
                    let expected = owns
                        || explicitly_allowed
                        || (shared && contract_tier != ContractTier::PersonalSubscription);
                    assert_eq!(evaluate(&account, &job).is_ok(), expected);
                }
            }
        }
    }
    let mut account = account(ProviderKind::Agy);
    account.owner_tenant_id = None;
    assert_eq!(
        evaluate(&account, &job),
        Err(PolicyDenyReason::TenantNotAllowed)
    );
}

#[test]
fn failover_requires_both_flags_a_distinct_account_and_a_distinct_model_group_scope() {
    let job = job();
    let mut account = account(ProviderKind::Agy);
    assert_eq!(evaluate(&account, &job), Ok(()));
    assert!(!account.allow_background_probe);
    let origin = AccountId(Uuid::from_u128(10));

    for origin_allows in [false, true] {
        for candidate_allows in [false, true] {
            for same_account in [false, true] {
                for exhausted_group in [false, true] {
                    account.allow_auto_failover_on_429 = candidate_allows;
                    let mut context = FailoverContext {
                        origin_account_id: if same_account {
                            account.account_id
                        } else {
                            origin
                        },
                        origin_allow_auto_failover_on_429: origin_allows,
                        exhausted_quota_scopes: HashSet::from([account.quota_scope_id.clone()]),
                    };
                    if exhausted_group {
                        context.exhausted_quota_scopes.insert("agy:1:gemini".into());
                    }
                    let expected =
                        if origin_allows && candidate_allows && !same_account && !exhausted_group {
                            Ok(())
                        } else {
                            Err(PolicyDenyReason::FailoverOn429Disallowed)
                        };
                    assert_eq!(
                        evaluate_candidate(
                            &account,
                            "agy:1:gemini",
                            &job,
                            "model",
                            "node-a",
                            Some(&context)
                        ),
                        expected,
                    );
                }
            }
        }
    }
}

#[test]
fn failover_requires_known_candidate_and_exhausted_scopes() {
    let mut account = account(ProviderKind::Agy);
    account.allow_auto_failover_on_429 = true;
    let job = job();

    for (candidate_scope, exhausted_scopes) in [
        ("other-scope", &[][..]),
        ("other-scope", &[""][..]),
        ("other-scope", &["exhausted-scope", " "][..]),
        ("other-scope", &["exhausted-scope "][..]),
        ("", &["exhausted-scope"][..]),
        (" \t", &["exhausted-scope"][..]),
        ("exhausted-scope ", &["exhausted-scope"][..]),
    ] {
        let context = FailoverContext {
            origin_account_id: AccountId(Uuid::from_u128(10)),
            origin_allow_auto_failover_on_429: true,
            exhausted_quota_scopes: exhausted_scopes.iter().map(ToString::to_string).collect(),
        };
        assert_eq!(
            evaluate_candidate(
                &account,
                candidate_scope,
                &job,
                "model",
                "node-a",
                Some(&context)
            ),
            Err(PolicyDenyReason::FailoverOn429Disallowed),
            "{candidate_scope:?}, {exhausted_scopes:?}"
        );
    }

    assert_eq!(
        evaluate_candidate(&account, "", &job, "model", "node-a", None),
        Ok(())
    );
}

#[test]
fn egress_matrix_includes_cloud_cli_account_consent_and_paid_http_permission() {
    let mut job = job();
    for provider in PROVIDERS {
        for tier in TIERS {
            for job_allows in [false, true] {
                for account_allows in [false, true] {
                    for paid_fallback in [false, true] {
                        job.routing_policy.allow_external_egress = job_allows;
                        job.routing_policy.allow_paid_fallback = paid_fallback;
                        let mut account = account(provider);
                        account.contract_tier = tier;
                        account.allow_external_data_egress = account_allows;
                        let expected = tier == ContractTier::LocalSelfHosted
                            || (job_allows
                                && account_allows
                                && (paid_fallback
                                    || provider != ProviderKind::OpenAiCompatible
                                    || tier != ContractTier::ApiKeyPaid));
                        assert_eq!(
                            evaluate(&account, &job),
                            if expected {
                                Ok(())
                            } else {
                                Err(PolicyDenyReason::ExternalEgressDisallowed)
                            },
                            "{provider:?}, {tier:?}, {job_allows}, {account_allows}, {paid_fallback}",
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn either_job_egress_policy_can_veto_external_routes() {
    let mut job = job();
    for provider in PROVIDERS {
        let mut account = account(provider);
        for job_allows in [false, true] {
            for routing_allows in [false, true] {
                job.allow_external_egress = job_allows;
                job.routing_policy.allow_external_egress = routing_allows;
                account.contract_tier = ContractTier::ApiKeyPaid;
                assert_eq!(
                    evaluate(&account, &job),
                    if job_allows && routing_allows {
                        Ok(())
                    } else {
                        Err(PolicyDenyReason::ExternalEgressDisallowed)
                    }
                );
                account.contract_tier = ContractTier::LocalSelfHosted;
                assert_eq!(evaluate(&account, &job), Ok(()));
            }
        }
    }
}

#[test]
fn missing_job_egress_opt_in_denies_external_routes() -> Result<(), serde_json::Error> {
    let mut stored = serde_json::to_value(job())?;
    if let Some(fields) = stored.as_object_mut() {
        fields.remove("allow_external_egress");
    }
    let job: JobContext = serde_json::from_value(stored)?;
    assert!(job.routing_policy.allow_external_egress);
    assert_eq!(
        evaluate(&account(ProviderKind::Agy), &job),
        Err(PolicyDenyReason::ExternalEgressDisallowed)
    );
    Ok(())
}

#[test]
fn capability_requirements_are_evaluated_for_every_provider() {
    let mut job = job();
    for provider in PROVIDERS {
        let account = account(provider);
        for requires_local_tools in [false, true] {
            for requires_raw_pdf_vision in [false, true] {
                job.routing_policy.requires_local_tools = requires_local_tools;
                job.routing_policy.requires_raw_pdf_vision = requires_raw_pdf_vision;
                let expected = if requires_local_tools && provider == ProviderKind::OpenAiCompatible
                {
                    Err(PolicyDenyReason::LocalToolsRequireCli)
                } else if requires_raw_pdf_vision && !provider.supports_raw_pdf_vision() {
                    Err(PolicyDenyReason::RawPdfVisionRequiresAgy)
                } else {
                    Ok(())
                };
                assert_eq!(evaluate(&account, &job), expected);
            }
        }
    }
}

#[test]
fn empty_model_allowlist_is_open_and_denylist_always_wins() {
    let job = job();
    let mut account = account(ProviderKind::Agy);
    assert_eq!(evaluate(&account, &job), Ok(()));
    account.denied_models.push("model".into());
    assert_eq!(
        evaluate(&account, &job),
        Err(PolicyDenyReason::ModelDenied("model".into()))
    );
    account.allowed_models.push("model".into());
    assert_eq!(
        evaluate(&account, &job),
        Err(PolicyDenyReason::ModelDenied("model".into()))
    );
    account.denied_models[0] = "other".into();
    assert_eq!(evaluate(&account, &job), Ok(()));
    account.allowed_models[0] = "other".into();
    assert_eq!(
        evaluate(&account, &job),
        Err(PolicyDenyReason::ModelDenied("model".into()))
    );
}

#[test]
fn explicitly_requested_model_is_pinned_even_on_failover() {
    let mut job = job();
    job.routing_policy.explicit_model = Some("pinned".into());
    let mut account = account(ProviderKind::Codex);
    account.allow_auto_failover_on_429 = true;
    account.allowed_models = vec!["pinned".into(), "other".into()];
    let failover = FailoverContext {
        origin_account_id: AccountId(Uuid::from_u128(10)),
        origin_allow_auto_failover_on_429: true,
        exhausted_quota_scopes: HashSet::from(["origin".into()]),
    };
    for ctx in [None, Some(&failover)] {
        assert_eq!(
            evaluate_candidate(&account, "candidate", &job, "pinned", "node-a", ctx),
            Ok(())
        );
        assert_eq!(
            evaluate_candidate(&account, "candidate", &job, "other", "node-a", ctx),
            Err(PolicyDenyReason::ModelDenied("other".into()))
        );
    }
}

#[test]
fn earlier_policy_denials_take_precedence() {
    let mut account = account(ProviderKind::Codex);
    account.status = AccountStatus::Disabled;
    account.node_id = "node-b".into();
    account.owner_tenant_id = None;
    account.denied_models.push("model".into());
    let mut job = job();
    job.routing_policy.allowed_providers = vec![ProviderKind::Agy];
    job.routing_policy.allow_external_egress = false;
    job.routing_policy.requires_local_tools = true;
    job.routing_policy.requires_raw_pdf_vision = true;
    let mut context = FailoverContext {
        origin_account_id: AccountId(Uuid::from_u128(10)),
        origin_allow_auto_failover_on_429: false,
        exhausted_quota_scopes: HashSet::new(),
    };
    let check = |account: &AccountPolicy, job: &JobContext, context: &FailoverContext| {
        evaluate_candidate(
            account,
            "model-scope",
            job,
            "model",
            "node-a",
            Some(context),
        )
    };
    assert_eq!(
        check(&account, &job, &context),
        Err(PolicyDenyReason::AccountNotActive)
    );
    account.status = AccountStatus::Active;
    assert_eq!(
        check(&account, &job, &context),
        Err(PolicyDenyReason::WrongNode)
    );
    account.node_id = "node-a".into();
    assert_eq!(
        check(&account, &job, &context),
        Err(PolicyDenyReason::ProviderNotAllowed)
    );
    job.routing_policy.allowed_providers.clear();
    assert_eq!(
        check(&account, &job, &context),
        Err(PolicyDenyReason::TenantNotAllowed)
    );
    account.owner_tenant_id = Some(job.tenant_id);
    assert_eq!(
        check(&account, &job, &context),
        Err(PolicyDenyReason::FailoverOn429Disallowed)
    );
    account.allow_auto_failover_on_429 = true;
    context.origin_allow_auto_failover_on_429 = true;
    context
        .exhausted_quota_scopes
        .insert("exhausted-scope".into());
    assert_eq!(
        check(&account, &job, &context),
        Err(PolicyDenyReason::ExternalEgressDisallowed)
    );
    account.contract_tier = ContractTier::LocalSelfHosted;
    account.provider = ProviderKind::OpenAiCompatible;
    assert_eq!(
        check(&account, &job, &context),
        Err(PolicyDenyReason::LocalToolsRequireCli)
    );
    job.routing_policy.requires_local_tools = false;
    assert_eq!(
        check(&account, &job, &context),
        Err(PolicyDenyReason::RawPdfVisionRequiresAgy)
    );
    job.routing_policy.requires_raw_pdf_vision = false;
    assert_eq!(
        check(&account, &job, &context),
        Err(PolicyDenyReason::ModelDenied("model".into()))
    );
    account.denied_models.clear();
    assert_eq!(check(&account, &job, &context), Ok(()));
}
