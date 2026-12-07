//! AgentHub domain models, routing policy, scheduling, and preset compilation.

pub mod config;
pub mod decimal;
pub mod eligibility;
pub mod errors;
pub mod ids;
pub mod models;
pub mod pamws;
pub mod preset_compiler;
pub mod preset_loader;
pub mod ssrf;
pub mod trace;
pub mod validation;

pub use decimal::BoundedDecimal;
pub use errors::DomainError;
pub use ids::{AccountId, AttemptId, AuthSessionId, JobId, LeaseId, TenantId};
pub use preset_loader::PresetLoader;
pub use trace::TraceContext;

#[cfg(test)]
mod test_support;
