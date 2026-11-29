use agenthub_core::models::{JobContext, ProviderKind};
use agenthub_sandbox::workspace::read_artifact;
use embacle::types::{ChatMessage, ChatRequest, ResponseFormat, RunnerError};
use serde::Deserialize;
use std::path::{Path, PathBuf};

pub(crate) fn allowed(job: &JobContext) -> bool {
    let p = &job.routing_policy;
    job.allow_external_egress
        && p.allow_external_egress
        && p.allow_paid_fallback
        && p.failover_policy == agenthub_core::models::FailoverPolicy::PoolThenHttp
        && p.requested_account_id.is_none()
        && !p.requires_local_tools
        && !p.requires_raw_pdf_vision
        && p.allows_provider(ProviderKind::OpenAiCompatible)
}
#[derive(Deserialize)]
struct Manifest {
    files: Option<Vec<serde_json::Value>>,
    normalized_artifacts: Vec<Artifact>,
}
#[derive(Deserialize)]
struct Artifact {
    path: PathBuf,
}

/// Reads only artifacts named in the immutable, verified manifest.
pub struct HttpFallbackContextBuilder {
    pub compiled_system_prompt: String,
}
impl HttpFallbackContextBuilder {
    pub fn build(
        &self,
        job: &JobContext,
        base: &ChatRequest,
        model: &str,
        max_context_tokens: u64,
    ) -> Result<ChatRequest, RunnerError> {
        if !allowed(job)
            || job
                .routing_policy
                .explicit_model
                .as_deref()
                .is_some_and(|m| m != model)
        {
            return Err(RunnerError::invalid_request(
                "HTTP route outside job policy",
            ));
        }
        self.build_for_api(job, base, model, max_context_tokens)
    }

    pub(crate) fn build_for_api(
        &self,
        job: &JobContext,
        base: &ChatRequest,
        model: &str,
        max_context_tokens: u64,
    ) -> Result<ChatRequest, RunnerError> {
        let max_chars = max_context_tokens.saturating_mul(85) / 100 * 3;
        let read = |p: &Path, remaining: u64| {
            let bytes =
                read_artifact(&job.snapshot_dir, p, remaining.saturating_mul(4)).map_err(|e| {
                    if e.to_string().contains("too large") {
                        RunnerError::context_length("snapshot exceeds route context limit")
                    } else {
                        RunnerError::invalid_request(format!("snapshot {}: {e}", p.display()))
                    }
                })?;
            String::from_utf8(bytes).map_err(|e| RunnerError::invalid_request(e.to_string()))
        };
        let mut req = base.clone();
        req.model = Some(model.into());
        req.messages
            .insert(0, ChatMessage::system(&self.compiled_system_prompt));
        let manifest = read(Path::new("manifest.json"), max_chars)?;
        let parsed: Manifest = serde_json::from_str(&manifest)
            .map_err(|e| RunnerError::invalid_request(e.to_string()))?;
        let chat_only = parsed.files.as_ref().is_some_and(|files| files.is_empty())
            && !base.messages.is_empty();
        let mut context = if chat_only {
            String::new()
        } else {
            let task = read(Path::new("task_instructions.md"), max_chars)?;
            format!("task_instructions.md\n{task}\nmanifest.json\n{manifest}\n")
        };
        let mut chars = context.chars().count() as u64;
        for file in parsed.normalized_artifacts {
            let path = file
                .path
                .strip_prefix("/workspace/normalized")
                .map_err(|_| {
                    RunnerError::invalid_request("artifact outside normalized directory")
                })?;
            let data = read(
                &Path::new("normalized").join(path),
                max_chars.saturating_sub(chars),
            )?;
            let segment = format!("\n{}\n{data}\n", file.path.display());
            chars = chars.saturating_add(segment.chars().count() as u64);
            if chars > max_chars {
                return Err(RunnerError::context_length(
                    "normalized documents exceed route context limit",
                ));
            }
            context.push_str(&segment);
        }
        if !context.is_empty() {
            req.messages.push(ChatMessage::user(context));
        }
        if job.schema_path.is_some() {
            let schema = serde_json::from_str(&read(Path::new("schema.json"), max_chars)?)
                .map_err(|e| RunnerError::invalid_request(e.to_string()))?;
            req.response_format = Some(ResponseFormat::JsonSchema {
                name: "response".into(),
                schema,
            });
        }
        let wire =
            serde_json::to_string(&req).map_err(|e| RunnerError::invalid_request(e.to_string()))?;
        if wire.chars().count() as u64 > max_chars {
            return Err(RunnerError::context_length(
                "request exceeds 85% of route context",
            ));
        }
        Ok(req)
    }
}
