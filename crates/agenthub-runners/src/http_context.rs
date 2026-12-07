use agenthub_core::models::{JobContext, ProviderKind};
use agenthub_sandbox::workspace::read_artifact;
use embacle::types::{ChatMessage, ChatRequest, ResponseFormat, RunnerError};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub(crate) const MAX_RAW_PDF_BYTES: u64 = 50 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawPdfAttachment {
    pub filename: String,
    pub bytes: Vec<u8>,
}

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
    files: Option<Vec<ManifestFile>>,
    #[serde(default)]
    normalized_artifacts: Vec<Artifact>,
}
#[derive(Deserialize)]
struct ManifestFile {
    original_filename: Option<String>,
    detected_format: Option<String>,
    raw_path: Option<PathBuf>,
    size_bytes: Option<u64>,
    sha256: Option<String>,
}
#[derive(Deserialize)]
struct Artifact {
    #[serde(default)]
    kind: Option<String>,
    path: PathBuf,
}

fn sha256_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Reads only artifacts named in the immutable, verified manifest.
pub struct HttpFallbackContextBuilder {
    pub compiled_system_prompt: String,
    pub base_contains_task: bool,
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
        self.build_for_api_with_pdfs(job, base, model, max_context_tokens)
            .map(|(req, _)| req)
    }

    pub fn build_for_api_with_pdfs(
        &self,
        job: &JobContext,
        base: &ChatRequest,
        model: &str,
        max_context_tokens: u64,
    ) -> Result<(ChatRequest, Vec<RawPdfAttachment>), RunnerError> {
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
        let base_has_task = self.base_contains_task && !base.messages.is_empty();
        let chat_only =
            parsed.files.as_ref().is_some_and(|files| files.is_empty()) && base_has_task;
        let mut context = if chat_only {
            String::new()
        } else if base_has_task {
            format!("manifest.json\n{manifest}\n")
        } else {
            let task = read(Path::new("task_instructions.md"), max_chars)?;
            format!("task_instructions.md\n{task}\nmanifest.json\n{manifest}\n")
        };
        let mut chars = context.chars().count() as u64;
        for file in parsed.normalized_artifacts {
            if file.kind.as_deref() == Some("pdf_page_ref") {
                continue;
            }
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
        let mut raw_pdfs = Vec::new();
        if job.routing_policy.requires_raw_pdf_vision {
            let mut total_pdf_bytes = 0u64;
            for file in parsed.files.unwrap_or_default() {
                if file.detected_format.as_deref() != Some("pdf") {
                    continue;
                }
                let raw_path = file.raw_path.as_deref().ok_or_else(|| {
                    RunnerError::invalid_request("PDF manifest entry missing raw_path")
                })?;
                let stripped = raw_path.strip_prefix("/workspace/raw").map_err(|_| {
                    RunnerError::invalid_request("PDF raw_path outside raw directory")
                })?;
                let rel = Path::new("raw").join(stripped);
                let remaining = MAX_RAW_PDF_BYTES.saturating_sub(total_pdf_bytes);
                let bytes = read_artifact(&job.snapshot_dir, &rel, remaining).map_err(|e| {
                    if e.to_string().contains("too large") {
                        RunnerError::context_length("raw PDF exceeds 50 MiB limit")
                    } else {
                        RunnerError::invalid_request(format!("snapshot {}: {e}", rel.display()))
                    }
                })?;
                if file
                    .size_bytes
                    .is_some_and(|expected| bytes.len() as u64 != expected)
                {
                    return Err(RunnerError::invalid_request(
                        "raw PDF snapshot size mismatch",
                    ));
                }
                if file
                    .sha256
                    .as_deref()
                    .is_some_and(|expected| sha256_hex(&bytes) != expected)
                {
                    return Err(RunnerError::invalid_request(
                        "raw PDF snapshot checksum mismatch",
                    ));
                }
                total_pdf_bytes = total_pdf_bytes.saturating_add(bytes.len() as u64);
                let filename = file
                    .original_filename
                    .filter(|name| !name.is_empty())
                    .or_else(|| rel.file_name().and_then(|s| s.to_str()).map(str::to_owned))
                    .unwrap_or_else(|| "document.pdf".to_owned());
                raw_pdfs.push(RawPdfAttachment { filename, bytes });
            }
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
        Ok((req, raw_pdfs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_fixtures;
    use agenthub_core::TenantId;
    use std::fs;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

    fn test_job(snapshot_dir: PathBuf) -> JobContext {
        test_fixtures::job_context(
            TenantId::new_v4(),
            snapshot_dir,
            test_fixtures::routing_policy(vec![ProviderKind::OpenAiCompatible]),
        )
    }

    #[test]
    fn non_empty_messages_with_files_skips_task_instructions_duplication() -> TestResult {
        let dir = tempfile::tempdir()?;
        fs::create_dir(dir.path().join("normalized"))?;
        fs::write(dir.path().join("normalized/doc.txt"), "normalized content")?;
        fs::write(
            dir.path().join("manifest.json"),
            r#"{"files":[{"file_id":"f1"}],"normalized_artifacts":[{"path":"/workspace/normalized/doc.txt"}]}"#,
        )?;
        fs::write(
            dir.path().join("task_instructions.md"),
            "UNIQUE_PROMPT_CANARY",
        )?;

        let builder = HttpFallbackContextBuilder {
            compiled_system_prompt: "system prompt".into(),
            base_contains_task: true,
        };
        let job = test_job(dir.path().to_path_buf());
        let base = ChatRequest::new(vec![ChatMessage::user("UNIQUE_PROMPT_CANARY")]);
        let req = builder.build(&job, &base, "gpt-6.1-sol", 128_000)?;

        assert_eq!(req.messages.len(), 3);
        let context_msg = &req.messages[2].content;
        assert!(context_msg.contains("manifest.json"));
        assert!(context_msg.contains("normalized content"));
        assert!(
            !context_msg.contains("task_instructions.md")
                && !context_msg.contains("UNIQUE_PROMPT_CANARY"),
            "task_instructions.md must not be duplicated when base.messages is non-empty: {context_msg}"
        );
        Ok(())
    }

    #[test]
    fn empty_messages_with_files_includes_task_instructions() -> TestResult {
        let dir = tempfile::tempdir()?;
        fs::create_dir(dir.path().join("normalized"))?;
        fs::write(dir.path().join("normalized/doc.txt"), "normalized content")?;
        fs::write(
            dir.path().join("manifest.json"),
            r#"{"files":[{"file_id":"f1"}],"normalized_artifacts":[{"path":"/workspace/normalized/doc.txt"}]}"#,
        )?;
        fs::write(
            dir.path().join("task_instructions.md"),
            "UNIQUE_PROMPT_CANARY",
        )?;

        let builder = HttpFallbackContextBuilder {
            compiled_system_prompt: "system prompt".into(),
            base_contains_task: false,
        };
        let job = test_job(dir.path().to_path_buf());
        let base = ChatRequest::new(vec![]);
        let req = builder.build(&job, &base, "gpt-6.1-sol", 128_000)?;

        assert_eq!(req.messages.len(), 2);
        let context_msg = &req.messages[1].content;
        assert!(context_msg.contains("task_instructions.md"));
        assert!(context_msg.contains("UNIQUE_PROMPT_CANARY"));
        assert!(context_msg.contains("manifest.json"));
        assert!(context_msg.contains("normalized content"));
        Ok(())
    }

    #[test]
    fn multipart_document_submission_with_bootstrap_prompt_includes_task_instructions_once()
    -> TestResult {
        let dir = tempfile::tempdir()?;
        fs::create_dir(dir.path().join("normalized"))?;
        fs::write(dir.path().join("normalized/doc.txt"), "normalized content")?;
        fs::write(
            dir.path().join("manifest.json"),
            r#"{"files":[{"file_id":"f1"}],"normalized_artifacts":[{"path":"/workspace/normalized/doc.txt"}]}"#,
        )?;
        fs::write(
            dir.path().join("task_instructions.md"),
            "UNIQUE_PROMPT_CANARY",
        )?;

        let builder = HttpFallbackContextBuilder {
            compiled_system_prompt: "system prompt".into(),
            base_contains_task: false,
        };
        let job = test_job(dir.path().to_path_buf());
        let base = ChatRequest::new(vec![ChatMessage::user(
            agenthub_core::preset_compiler::BOOTSTRAP_PROMPT,
        )]);
        let req = builder.build(&job, &base, "gpt-6.1-sol", 128_000)?;

        let task_hits: usize = req
            .messages
            .iter()
            .map(|m| m.content.matches("UNIQUE_PROMPT_CANARY").count())
            .sum();
        assert_eq!(
            task_hits, 1,
            "multipart submission must include task_instructions.md exactly once: {:?}",
            req.messages
        );
        let context_msg = req
            .messages
            .last()
            .ok_or("missing context message")?
            .content
            .as_str();
        assert!(context_msg.contains("task_instructions.md"));
        assert!(context_msg.contains("UNIQUE_PROMPT_CANARY"));
        assert!(context_msg.contains("manifest.json"));
        assert!(context_msg.contains("normalized content"));
        Ok(())
    }

    #[test]
    fn chat_only_request_omits_extra_context_message() -> TestResult {
        let dir = tempfile::tempdir()?;
        fs::write(
            dir.path().join("manifest.json"),
            r#"{"files":[],"normalized_artifacts":[]}"#,
        )?;
        fs::write(
            dir.path().join("task_instructions.md"),
            "UNIQUE_PROMPT_CANARY",
        )?;

        let builder = HttpFallbackContextBuilder {
            compiled_system_prompt: "system prompt".into(),
            base_contains_task: true,
        };
        let job = test_job(dir.path().to_path_buf());
        let base = ChatRequest::new(vec![ChatMessage::user("UNIQUE_PROMPT_CANARY")]);
        let req = builder.build(&job, &base, "gpt-6.1-sol", 128_000)?;

        assert_eq!(req.messages.len(), 2);
        Ok(())
    }
}
