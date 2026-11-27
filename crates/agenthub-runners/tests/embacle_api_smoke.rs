use embacle::{
    fallback::{FallThrough, FallbackProvider, QuotaCooldowns, ResponsePolicy},
    guardrail::{Guardrail, GuardrailViolation},
    http_api::{OpenAiCompatibleConfig, OpenAiCompatibleProvider},
    metrics::MetricsProvider,
    types::{
        ChatRequest, ChatResponse, ErrorKind, LlmProvider, ResponseFormat, RunnerError, TokenUsage,
    },
};

fn assert_provider<T: LlmProvider>() {}

#[test]
fn embacle_provider_and_guardrail_api_compiles() {
    assert_provider::<FallbackProvider>();
    assert_provider::<MetricsProvider>();
    assert_provider::<OpenAiCompatibleProvider>();

    let _: fn(OpenAiCompatibleConfig) -> Result<OpenAiCompatibleProvider, RunnerError> =
        OpenAiCompatibleProvider::new;
    let _ = FallbackProvider::new;
    let _ = FallbackProvider::with_fallthrough;
    let _ = FallbackProvider::with_cooldowns;
    let _ = QuotaCooldowns::default();
    let _ = MetricsProvider::new;
    let _ = MetricsProvider::report;

    let check_response =
        |guardrail: &dyn Guardrail, request: &ChatRequest, response: &ChatResponse| {
            guardrail.check_response(request, response)
        };
    let _: fn(&dyn Guardrail, &ChatRequest, &ChatResponse) -> Result<(), GuardrailViolation> =
        check_response;

    let request = ChatRequest::new(Vec::new()).with_response_format(ResponseFormat::JsonObject);
    assert!(matches!(
        request.response_format,
        Some(ResponseFormat::JsonObject)
    ));
    let usage = TokenUsage::new(1, 2, 3)
        .with_cache(Some(0), Some(0))
        .with_reasoning(Some(0));
    assert_eq!(usage.total_tokens, 3);
    let error = RunnerError {
        kind: ErrorKind::ExternalService,
        message: String::from("provider error"),
    };
    assert_eq!(
        ResponsePolicy::strict().fall_through,
        FallThrough::ProviderFault
    );
    assert!(ResponsePolicy::strict().fall_through.allows(error.kind));
}
