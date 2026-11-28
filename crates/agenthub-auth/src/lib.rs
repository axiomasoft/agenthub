//! Node-local, leased CLI sign-in sessions.
pub mod codex_device;
pub mod codex_loopback;
pub mod manager;
pub mod osc_filter;
pub mod pty_flow;
pub mod secrets;

pub use agenthub_core::DomainError as AuthError;
pub use manager::{AuthFlowType, AuthManager, AuthSessionView};
fn invalid(message: &'static str) -> AuthError {
    AuthError::InvalidRequest(message.into())
}
fn fault(_: impl std::fmt::Display) -> AuthError {
    AuthError::Internal("auth operation failed".into())
}
