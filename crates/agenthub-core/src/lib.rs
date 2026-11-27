//! AgentHub domain models, routing policy, scheduling, and preset compilation.

pub mod config;
pub mod eligibility;
pub mod errors;
pub mod ids;
pub mod models;
pub mod pamws;
pub mod preset_compiler;
pub mod validation;

pub use errors::DomainError;
pub use ids::{AccountId, AttemptId, AuthSessionId, JobId, LeaseId, TenantId};

#[cfg(test)]
mod test_support;
