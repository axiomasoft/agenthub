use std::collections::HashMap;

use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderKind {
    Agy,
    Codex,
    Claude,
    Gemini,
    OpenAiCompatible,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningEffort {
    Low,
    Medium,
    High,
    #[serde(rename = "xhigh")]
    XHigh,
    Max,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxPolicy {
    DocRead,
    WorkspaceCompute,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentPreset {
    pub slug: String,
    pub version: i32,
    pub title: String,
    pub system_prompt: String,
    pub preferred_models: HashMap<ProviderKind, String>,
    pub reasoning_effort: ReasoningEffort,
    pub max_reasoning_effort: ReasoningEffort,
    pub sandbox_policy: SandboxPolicy,
    pub allowed_tools: Vec<String>,
    #[serde(default)]
    pub skills_enabled: Vec<String>,
    #[serde(default = "default_empty_json_object")]
    pub mcp_servers: serde_json::Value,
    #[serde(default)]
    pub default_json_schema_path: Option<String>,
    #[serde(default)]
    pub default_json_schema: Option<serde_json::Value>,
    #[serde(default)]
    pub enable_smeta_validator: bool,
    #[serde(default)]
    pub max_repair_turns: u8,
    #[serde(default)]
    pub methodology_config: Option<MethodologyConfig>,
}

fn default_empty_json_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MethodologyConfig {
    pub version: String,
    pub rounding_scale: u32,
    #[serde(with = "rust_decimal::serde::str")]
    pub line_tolerance: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub section_tolerance: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub vat_rate: Decimal,
}
