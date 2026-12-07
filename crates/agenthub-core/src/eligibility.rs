use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::{
    ids::AccountId,
    models::{AccountPolicy, AccountStatus, ContractTier, JobContext, ProviderKind},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyDenyReason {
    AccountNotRequested,
    EffortNotAllowed,
    TenantNotAllowed,
    AccountNotActive,
    WrongNode,
    FailoverOn429Disallowed,
    ExternalEgressDisallowed,
    ModelDenied(String),
    ProviderNotAllowed,
    LocalToolsRequireCli,
    RawPdfVisionRequiresAgy,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailoverContext {
    pub origin_account_id: AccountId,
    pub origin_allow_auto_failover_on_429: bool,
    pub exhausted_quota_scopes: HashSet<String>,
}

pub struct EligibilityMatrix;

impl EligibilityMatrix {
    pub fn evaluate_candidate(
        account: &AccountPolicy,
        account_model_group_quota_scope: &str,
        job: &JobContext,
        target_model: &str,
        current_node_id: &str,
        failover_ctx: Option<&FailoverContext>,
    ) -> Result<(), PolicyDenyReason> {
        evaluate_candidate(
            account,
            account_model_group_quota_scope,
            job,
            target_model,
            current_node_id,
            failover_ctx,
        )
    }
}

pub fn evaluate_candidate(
    account: &AccountPolicy,
    account_model_group_quota_scope: &str,
    job: &JobContext,
    target_model: &str,
    current_node_id: &str,
    failover_ctx: Option<&FailoverContext>,
) -> Result<(), PolicyDenyReason> {
    let routing = &job.routing_policy;
    if routing
        .requested_account_id
        .is_some_and(|id| id != account.account_id)
    {
        return Err(PolicyDenyReason::AccountNotRequested);
    }
    if account.status != AccountStatus::Active {
        return Err(PolicyDenyReason::AccountNotActive);
    }
    if account.provider != ProviderKind::OpenAiCompatible && account.node_id != current_node_id {
        return Err(PolicyDenyReason::WrongNode);
    }
    if !routing.allows_provider(account.provider) {
        return Err(PolicyDenyReason::ProviderNotAllowed);
    }
    if !(account.owner_tenant_id == Some(job.tenant_id)
        || account.allowed_tenants.contains(&job.tenant_id)
        || (account.allow_shared_tenants
            && account.contract_tier != ContractTier::PersonalSubscription))
    {
        return Err(PolicyDenyReason::TenantNotAllowed);
    }
    if let Some(context) = failover_ctx
        && (!context.origin_allow_auto_failover_on_429
            || !account.allow_auto_failover_on_429
            || account.account_id == context.origin_account_id
            || !is_known_quota_scope(account_model_group_quota_scope)
            || context.exhausted_quota_scopes.is_empty()
            || context
                .exhausted_quota_scopes
                .iter()
                .any(|scope| !is_known_quota_scope(scope))
            || context
                .exhausted_quota_scopes
                .contains(account_model_group_quota_scope))
    {
        return Err(PolicyDenyReason::FailoverOn429Disallowed);
    }
    if !account.allows_egress(routing, job.allow_external_egress) {
        return Err(PolicyDenyReason::ExternalEgressDisallowed);
    }
    if routing.requires_local_tools && !account.provider.supports_local_tools() {
        return Err(PolicyDenyReason::LocalToolsRequireCli);
    }
    if routing.requires_raw_pdf_vision && !account.provider.supports_raw_pdf_vision() {
        return Err(PolicyDenyReason::RawPdfVisionRequiresAgy);
    }
    if routing
        .explicit_model
        .as_deref()
        .is_some_and(|model| model != target_model)
        || crate::models::is_banned_model_id(target_model)
        || !account.allows_model(target_model)
    {
        return Err(PolicyDenyReason::ModelDenied(target_model.to_owned()));
    }
    Ok(())
}

pub fn check_model_effort(
    target: &crate::models::CatalogTarget,
    model: &str,
    effort: Option<crate::models::ReasoningEffort>,
) -> Result<(), PolicyDenyReason> {
    if model != target.model_id || crate::models::is_banned_model_id(model) {
        return Err(PolicyDenyReason::ModelDenied(model.to_owned()));
    }
    if effort.is_some_and(|value| !target.allowed_efforts.contains(&value)) {
        return Err(PolicyDenyReason::EffortNotAllowed);
    }
    Ok(())
}

fn is_known_quota_scope(scope: &str) -> bool {
    !scope.is_empty() && scope.trim() == scope
}

#[cfg(test)]
mod tests;
