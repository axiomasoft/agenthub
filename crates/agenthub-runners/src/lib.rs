//! Sandboxed official CLI runners and job-scoped embacle routing.
pub mod agy;
mod api_http;
pub mod claude;
pub mod codex;
pub mod gemini;
mod gemini_http;
pub mod grok;
pub mod http_context;
pub mod orchestrator;
pub mod pool_tier;
pub mod prober;
mod process;
pub mod repair;
mod rpc;
pub mod types;
pub mod warm_registry;

pub use api_http::encode_native_attachment_payload;
pub use process::{CliSandbox, invoke_cold};
pub mod journal;
