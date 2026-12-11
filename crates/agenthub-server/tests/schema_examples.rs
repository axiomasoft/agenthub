use agenthub_core::config::AgentHubConfig;
use serde_json::Value;

#[test]
fn schema_examples_and_example_config_are_valid() -> Result<(), Box<dyn std::error::Error>> {
    let job_req_schema: Value = serde_json::from_str(include_str!(
        "../../../config/schemas/agenthub_job_request.v1.schema.json"
    ))?;
    let job_req_example: Value = serde_json::from_str(include_str!(
        "../../../config/schemas/examples/agenthub_job_request.v1_1.json"
    ))?;
    let validator = jsonschema::options()
        .should_validate_formats(true)
        .build(&job_req_schema)?;
    assert!(
        validator.is_valid(&job_req_example),
        "agenthub_job_request.v1_1.json failed schema validation"
    );

    let manifest_schema: Value = serde_json::from_str(include_str!(
        "../../../config/schemas/manifest.v1.schema.json"
    ))?;
    let manifest_example: Value = serde_json::from_str(include_str!(
        "../../../config/schemas/examples/manifest.v1_1.json"
    ))?;
    let manifest_validator = jsonschema::options()
        .should_validate_formats(true)
        .build(&manifest_schema)?;
    assert!(
        manifest_validator.is_valid(&manifest_example),
        "manifest.v1_1.json failed schema validation"
    );

    let example_cfg: AgentHubConfig =
        toml::from_str(include_str!("../../../config/agenthub.example.toml"))?;
    assert!(example_cfg.server.max_concurrent_workers >= 1);
    Ok(())
}
