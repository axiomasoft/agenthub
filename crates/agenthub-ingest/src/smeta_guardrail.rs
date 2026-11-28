use std::sync::Arc;

use agenthub_core::validation::ResponseValidator;
use embacle::{
    guardrail::{Guardrail, GuardrailViolation},
    types::{ChatRequest, ChatResponse},
};

use crate::SmetaValidator;

pub struct SmetaGuardrail {
    validator: Arc<SmetaValidator>,
}

impl SmetaGuardrail {
    pub fn new(validator: Arc<SmetaValidator>) -> Self {
        Self { validator }
    }
}

impl Guardrail for SmetaGuardrail {
    fn name(&self) -> &str {
        "smeta"
    }

    fn check_request(&self, _: &ChatRequest) -> Result<(), GuardrailViolation> {
        Ok(())
    }

    fn check_response(
        &self,
        _: &ChatRequest,
        response: &ChatResponse,
    ) -> Result<(), GuardrailViolation> {
        self.validator
            .validate(&response.content)
            .map_err(|diagnostics| GuardrailViolation {
                guardrail_name: self.name().into(),
                reason: diagnostics
                    .iter()
                    .map(|diagnostic| {
                        format!(
                            "{} {}: {}",
                            diagnostic.rule, diagnostic.json_pointer, diagnostic.message
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n"),
            })
    }
}
