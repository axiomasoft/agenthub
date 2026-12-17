use super::*;
use crate::test_support::{account, routing_policy};

const PROVIDERS: [ProviderKind; 5] = [
    ProviderKind::Agy,
    ProviderKind::Codex,
    ProviderKind::Claude,
    ProviderKind::Gemini,
    ProviderKind::Grok,
];
const AUDITOR_PRESET: &str =
    include_str!("../../../../config/seed_presets/structured-document-extractor.toml");
const ARCHITECT_PRESET: &str = include_str!("../../../../config/seed_presets/code-architect.toml");
const AUDIT_RESULT_SCHEMA: &str = r#"{
    "type": "object",
    "required": ["sections", "summary", "findings"],
    "properties": {
        "sections": {"type": "array"},
        "summary": {"type": "object"},
        "findings": {"type": "array"}
    }
}"#;
const MANIFEST_SCHEMA: &str = include_str!("../../../../config/schemas/manifest.v1.schema.json");

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn auditor_preset() -> Result<AgentPreset, Box<dyn std::error::Error>> {
    let mut preset: AgentPreset = toml::from_str(AUDITOR_PRESET)?;
    preset
        .preferred_models
        .entry(ProviderKind::Gemini)
        .or_insert_with(|| "gemini-2.5-pro".into());
    preset.default_json_schema = Some(serde_json::from_str(AUDIT_RESULT_SCHEMA)?);
    Ok(preset)
}

fn tenant() -> TenantContext {
    TenantContext {
        routing_policy: routing_policy(),
        project_instructions: "Use the tenant's terminology.".into(),
    }
}

fn file(compiled: &CompiledPreset, path: &str) -> String {
    compiled.files_to_stage[std::path::Path::new(path)].clone()
}

fn argument<'a>(compiled: &'a CompiledPreset, flag: &str) -> Option<&'a str> {
    compiled
        .cli_args
        .windows(2)
        .find(|pair| pair[0] == flag)
        .map(|pair| pair[1].as_str())
}

mod native;

#[test]
fn only_allowlisted_fields_are_accepted_by_all_cli_compilers() -> TestResult {
    let preset = auditor_preset()?;
    let tenant = tenant();
    let attempts = [
        ("sandbox_policy", json!("workspace_compute")),
        ("allowed_tools", json!(["run_command"])),
        ("mcp_servers", json!({})),
        ("skills", json!([])),
        ("skills_enabled", json!([])),
        ("allow_external_egress", json!(true)),
        ("max_cost_usd", json!("2")),
        ("max_cost_usd", json!("0.5")),
        ("system_prompt", json!("replacement")),
        ("unknown_field", Value::Null),
    ];
    for provider in PROVIDERS {
        let account = account(provider);
        for (name, value) in &attempts {
            let request = Value::Object([(name.to_string(), value.clone())].into_iter().collect());
            assert!(
                matches!(
                    PresetCompiler::compile(&account, &preset, &tenant, &request, 31),
                    Err(DomainError::PolicyDenied(message)) if message.contains(name),
                ),
                "{provider:?}, {name}"
            );
        }
        for request in [
            json!("not an object"),
            json!({"instructions": 4}),
            json!({"instructions": null}),
            json!({"reasoning_effort": null}),
            json!({"routing_hint": null}),
            json!({"reasoning_effort": "x_high"}),
            json!({"routing_hint": "unknown-cli"}),
        ] {
            assert!(
                matches!(
                    PresetCompiler::compile(&account, &preset, &tenant, &request, 31),
                    Err(DomainError::InvalidRequest(_)),
                ),
                "{provider:?}, {request}"
            );
        }
    }
    Ok(())
}

#[test]
fn merge_enforces_account_and_preset_limits_and_tenant_route_policy() -> TestResult {
    let preset = auditor_preset()?;
    for provider in PROVIDERS {
        let mut account = account(provider);
        let mut tenant = tenant();
        let model = if provider == ProviderKind::Gemini {
            "gemini-2.5-pro"
        } else {
            "tenant-model"
        };
        tenant.routing_policy.allowed_providers = vec![provider];
        tenant.routing_policy.explicit_model = Some(model.into());
        account.allowed_models.push(model.into());
        account.max_reasoning_effort = Some(ReasoningEffort::Medium);
        let accepted = PresetCompiler::compile(
            &account,
            &preset,
            &tenant,
            &json!({"instructions": "request instructions", "reasoning_effort": "low", "routing_hint": provider}),
            31,
        )?;
        assert_eq!(accepted.model, model);
        assert_eq!(accepted.reasoning_effort, Some(ReasoningEffort::Low));
        assert_eq!(accepted.routing_hint, Some(provider));
        assert_eq!(
            file(&accepted, "task_instructions.md"),
            "request instructions"
        );
        assert_eq!(
            PresetCompiler::compile(&account, &preset, &tenant, &json!({}), 31)?.reasoning_effort,
            Some(ReasoningEffort::Medium),
        );
        for request in [
            json!({"reasoning_effort": "high"}),
            json!({"routing_hint": "openai_compatible"}),
        ] {
            assert!(matches!(
                PresetCompiler::compile(&account, &preset, &tenant, &request, 31),
                Err(DomainError::PolicyDenied(_)),
            ));
        }
        account.max_reasoning_effort = Some(ReasoningEffort::Max);
        assert!(matches!(
            PresetCompiler::compile(
                &account,
                &preset,
                &tenant,
                &json!({"reasoning_effort": "max"}),
                31
            ),
            Err(DomainError::PolicyDenied(_)),
        ));
        assert_eq!(
            PresetCompiler::compile(
                &account,
                &preset,
                &tenant,
                &json!({"reasoning_effort": "xhigh"}),
                31
            )?
            .reasoning_effort,
            Some(ReasoningEffort::XHigh),
        );
        account.denied_models.push(model.into());
        assert!(matches!(
            PresetCompiler::compile(&account, &preset, &tenant, &json!({}), 31),
            Err(DomainError::PolicyDenied(_)),
        ));
        account.denied_models.clear();
        account.allowed_models[0] = "different-model".into();
        assert!(matches!(
            PresetCompiler::compile(&account, &preset, &tenant, &json!({}), 31),
            Err(DomainError::PolicyDenied(_)),
        ));
        tenant.routing_policy.allowed_providers = vec![ProviderKind::OpenAiCompatible];
        assert!(matches!(
            PresetCompiler::compile(&account, &preset, &tenant, &json!({}), 31),
            Err(DomainError::PolicyDenied(_)),
        ));
    }
    Ok(())
}

#[test]
fn compilation_requires_an_eligible_route_and_a_model() -> TestResult {
    let preset: AgentPreset = toml::from_str(ARCHITECT_PRESET)?;
    let mut tenant = tenant();
    for provider in [ProviderKind::OpenAiCompatible, ProviderKind::Gemini] {
        assert!(matches!(
            PresetCompiler::compile(&account(provider), &preset, &tenant, &json!({}), 31),
            Err(DomainError::NoEligibleRoute(_)),
        ));
    }
    let agy = account(ProviderKind::Agy);
    tenant.routing_policy.explicit_model = Some("--bare".into());
    assert!(matches!(
        PresetCompiler::compile(&agy, &preset, &tenant, &json!({}), 31),
        Err(DomainError::InvalidRequest(_)),
    ));
    tenant.routing_policy.explicit_model = None;
    tenant.routing_policy.requires_raw_pdf_vision = true;
    assert!(PresetCompiler::compile(&agy, &preset, &tenant, &json!({}), 31).is_ok());
    assert!(matches!(
        PresetCompiler::compile(
            &account(ProviderKind::Codex),
            &preset,
            &tenant,
            &json!({}),
            31
        ),
        Err(DomainError::PolicyDenied(_)),
    ));
    tenant.routing_policy.allow_external_egress = false;
    assert!(matches!(
        PresetCompiler::compile(&agy, &preset, &tenant, &json!({}), 31),
        Err(DomainError::PolicyDenied(_)),
    ));
    Ok(())
}

#[test]
fn routing_hint_must_satisfy_required_capabilities() -> TestResult {
    let preset = auditor_preset()?;
    let account = account(ProviderKind::Agy);
    let mut tenant = tenant();
    tenant.routing_policy.allowed_providers = vec![
        ProviderKind::Agy,
        ProviderKind::Codex,
        ProviderKind::OpenAiCompatible,
    ];

    tenant.routing_policy.requires_raw_pdf_vision = true;
    for hint in [ProviderKind::Codex, ProviderKind::OpenAiCompatible] {
        assert!(matches!(
            PresetCompiler::compile(
                &account,
                &preset,
                &tenant,
                &json!({"routing_hint": hint}),
                31
            ),
            Err(DomainError::PolicyDenied(_)),
        ));
    }
    let compiled = PresetCompiler::compile(
        &account,
        &preset,
        &tenant,
        &json!({"routing_hint": "agy"}),
        31,
    )?;
    assert_eq!(compiled.routing_hint, Some(ProviderKind::Agy));

    tenant.routing_policy.requires_raw_pdf_vision = false;
    tenant.routing_policy.requires_local_tools = true;
    assert!(matches!(
        PresetCompiler::compile(
            &account,
            &preset,
            &tenant,
            &json!({"routing_hint": "openai_compatible"}),
            31,
        ),
        Err(DomainError::PolicyDenied(_)),
    ));
    let compiled = PresetCompiler::compile(
        &account,
        &preset,
        &tenant,
        &json!({"routing_hint": "codex"}),
        31,
    )?;
    assert_eq!(compiled.routing_hint, Some(ProviderKind::Codex));
    Ok(())
}

#[test]
fn declared_schema_must_be_loaded_or_supplied_before_compilation() -> TestResult {
    let mut preset: AgentPreset = toml::from_str(AUDITOR_PRESET)?;
    preset.default_json_schema_path = Some("generic_line_items.v1.schema.json".into());
    let account = account(ProviderKind::Agy);
    let tenant = tenant();
    assert!(matches!(
        PresetCompiler::compile(&account, &preset, &tenant, &json!({}), 31),
        Err(DomainError::Internal(_))
    ));
    let schema = json!({"type": "object"});
    let compiled = PresetCompiler::compile(
        &account,
        &preset,
        &tenant,
        &json!({"json_schema": schema}),
        31,
    )?;
    assert_eq!(
        serde_json::from_str::<Value>(&file(&compiled, "schema.json"))?,
        schema
    );
    Ok(())
}

#[test]
fn requested_schema_size_is_checked_before_schema_compilation() -> TestResult {
    let preset = auditor_preset()?;
    let account = account(ProviderKind::Agy);
    let tenant = tenant();
    let limit = IngestLimits::default().max_schema_bytes as usize;
    let empty = json!({"type": "object", "description": ""})
        .to_string()
        .len();
    let overrides = |bytes| {
        json!({
            "json_schema": {"type": "object", "description": "x".repeat(bytes - empty)}
        })
    };
    let compiled = PresetCompiler::compile(&account, &preset, &tenant, &overrides(limit), 31)?;
    assert_eq!(file(&compiled, "schema.json").len(), limit);
    let mut oversized = overrides(limit + 1);
    oversized["json_schema"]["type"] = json!("boolean");
    assert!(matches!(
        PresetCompiler::compile(&account, &preset, &tenant, &oversized, 31),
        Err(DomainError::InvalidRequest(message)) if message.contains("max_schema_bytes")
    ));
    Ok(())
}

#[test]
fn schema_override_must_be_an_object_schema_with_only_local_references() -> TestResult {
    let mut preset = auditor_preset()?;
    preset.default_json_schema = Some(json!({"type": "object", "title": "Default"}));
    let local_schema = json!({
        "type": "object",
        "$defs": {"answer": {"type": "boolean"}},
        "properties": {
            "answer": {"$ref": "#/$defs/answer"},
            "child": {"$ref": ""},
        },
    });
    let invalid = [
        Value::Null,
        json!(true),
        json!({}),
        json!({"type": "array"}),
        json!({"type": ["object", "null"]}),
        json!({"type": "object", "properties": []}),
        json!({"type": "object", "$ref": "file:///schema.json"}),
        json!({"type": "object", "allOf": [{"$ref": "https://example.invalid/schema"}]}),
        json!({"type": "object", "properties": {"name": {"$ref": "../other.json#name"}}}),
        json!({"type": "object", "properties": {"name": {"$dynamicRef": "https://example.invalid/#name"}}}),
        json!({"type": "object", "$recursiveRef": "other.json#"}),
        json!({"type": "object", "$schema": "https://example.invalid/custom-draft"}),
        json!({"type": "object", "$ref": "#/$defs/missing"}),
    ];
    for provider in PROVIDERS {
        let account = account(provider);
        let tenant = tenant();
        let compiled = PresetCompiler::compile(
            &account,
            &preset,
            &tenant,
            &json!({"json_schema": local_schema}),
            31,
        )?;
        assert_eq!(compiled.json_schema, Some(local_schema.clone()));
        assert_eq!(
            serde_json::from_str::<Value>(&file(&compiled, "schema.json"))?,
            local_schema
        );
        for schema in &invalid {
            assert!(
                matches!(
                    PresetCompiler::compile(
                        &account,
                        &preset,
                        &tenant,
                        &json!({"json_schema": schema}),
                        31
                    ),
                    Err(DomainError::InvalidRequest(_)),
                ),
                "{provider:?}, {schema}"
            );
        }
    }
    preset.default_json_schema = Some(json!({"type": "object", "$ref": "schema.json"}));
    assert!(matches!(
        PresetCompiler::compile(
            &account(ProviderKind::Agy),
            &preset,
            &tenant(),
            &json!({}),
            31
        ),
        Err(DomainError::InvalidRequest(_)),
    ));
    Ok(())
}

#[test]
fn schema_root_type_must_apply_alongside_references_in_its_dialect() -> TestResult {
    let preset = auditor_preset()?;
    let account = account(ProviderKind::Agy);
    let tenant = tenant();
    for (dialect, supports_siblings) in [
        (Some("http://json-schema.org/draft-04/schema#"), false),
        (Some("http://json-schema.org/draft-06/schema#"), false),
        (Some("http://json-schema.org/draft-07/schema#"), false),
        (Some("https://json-schema.org/draft/2019-09/schema"), true),
        (Some("https://json-schema.org/draft/2020-12/schema"), true),
        (None, true),
    ] {
        let mut schema = json!({
            "type": "object",
            "definitions": {"target": {"type": "string"}},
            "properties": {"answer": {"$ref": "#/definitions/target"}},
        });
        if let Some(dialect) = dialect {
            schema["$schema"] = json!(dialect);
        }
        PresetCompiler::compile(
            &account,
            &preset,
            &tenant,
            &json!({"json_schema": schema}),
            31,
        )?;

        schema["$ref"] = json!("#/definitions/target");
        if supports_siblings {
            schema["definitions"]["target"] = json!({"description": "Any value"});
            let compiled = PresetCompiler::compile(
                &account,
                &preset,
                &tenant,
                &json!({"json_schema": schema}),
                31,
            )?;
            let staged: Value = serde_json::from_str(&file(&compiled, "schema.json"))?;
            let validator =
                jsonschema::validator_for(&staged).map_err(|error| error.to_string())?;
            assert!(validator.is_valid(&json!({"answer": 1})), "{dialect:?}");
            assert!(!validator.is_valid(&json!("scalar")), "{dialect:?}");
        } else {
            assert!(
                matches!(
                    PresetCompiler::compile(
                        &account, &preset, &tenant, &json!({"json_schema": schema}), 31,
                    ),
                    Err(DomainError::InvalidRequest(message)) if message.contains("overrides 'type'")
                ),
                "{dialect:?}"
            );
            let mut preset = preset.clone();
            preset.default_json_schema = Some(schema);
            assert!(matches!(
                PresetCompiler::compile(&account, &preset, &tenant, &json!({}), 31),
                Err(DomainError::InvalidRequest(_)),
            ));
        }
    }
    Ok(())
}

#[test]
fn claude_inlines_up_to_32_kib_and_always_stages_schema() -> TestResult {
    let preset = auditor_preset()?;
    let account = account(ProviderKind::Claude);
    let tenant = tenant();
    let overhead = json!({"type": "object", "description": ""})
        .to_string()
        .len();
    for length in [
        INLINE_SCHEMA_LIMIT - 1,
        INLINE_SCHEMA_LIMIT,
        INLINE_SCHEMA_LIMIT + 1,
    ] {
        let schema = json!({"type": "object", "description": "a".repeat(length - overhead)});
        let compiled = PresetCompiler::compile(
            &account,
            &preset,
            &tenant,
            &json!({"json_schema": schema}),
            31,
        )?;
        let staged = file(&compiled, "schema.json");
        assert_eq!(staged.len(), length);
        assert_eq!(
            argument(&compiled, "--json-schema"),
            if length <= INLINE_SCHEMA_LIMIT {
                Some(staged.as_str())
            } else {
                None
            },
        );
    }
    Ok(())
}

#[test]
fn hashes_are_canonical_and_reflect_effective_changes_for_every_cli() -> TestResult {
    let mut preset = auditor_preset()?;
    let tenant = tenant();
    let schema_a: Value = serde_json::from_str(
        r#"{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"boolean"}}}"#,
    )?;
    let schema_b: Value = serde_json::from_str(
        r#"{"properties":{"b":{"type":"boolean"},"a":{"type":"integer"}},"type":"object"}"#,
    )?;
    let args_a = json!({"json_schema": schema_a, "instructions": "Task A"});
    let args_b = json!({"instructions": "Task A", "json_schema": schema_b});

    for provider in PROVIDERS {
        let account = account(provider);
        let baseline = PresetCompiler::compile(&account, &preset, &tenant, &args_a, 31)?;
        for hash in [
            &baseline.effective_preset_hash,
            &baseline.session_compatibility_hash,
            &baseline.tool_policy_hash,
        ] {
            assert_eq!(hex::decode(hash)?.len(), 32);
        }
        preset.allowed_tools.reverse();
        preset.allowed_tools.push("view_file".into());
        let same = PresetCompiler::compile(&account, &preset, &tenant, &args_b, 17)?;
        assert_eq!(baseline.files_to_stage, same.files_to_stage);
        assert_eq!(baseline.effective_preset_hash, same.effective_preset_hash);
        assert_eq!(
            baseline.session_compatibility_hash,
            same.session_compatibility_hash
        );
        assert_eq!(baseline.tool_policy_hash, same.tool_policy_hash);

        let mut request = args_a.clone();
        request["instructions"] = json!("Task B");
        let changed_task = PresetCompiler::compile(&account, &preset, &tenant, &request, 31)?;
        assert_ne!(
            baseline.effective_preset_hash,
            changed_task.effective_preset_hash
        );
        assert_eq!(
            baseline.session_compatibility_hash,
            changed_task.session_compatibility_hash
        );
        assert_eq!(baseline.tool_policy_hash, changed_task.tool_policy_hash);

        request = args_a.clone();
        request["json_schema"] = json!({"type": "object"});
        let changed_schema = PresetCompiler::compile(&account, &preset, &tenant, &request, 31)?;
        assert_ne!(
            baseline.effective_preset_hash,
            changed_schema.effective_preset_hash
        );
        assert_ne!(
            baseline.session_compatibility_hash,
            changed_schema.session_compatibility_hash
        );
        assert_eq!(baseline.tool_policy_hash, changed_schema.tool_policy_hash);

        let mut changed_preset = preset.clone();
        changed_preset
            .allowed_tools
            .retain(|tool| tool != "view_file");
        let changed_tools =
            PresetCompiler::compile(&account, &changed_preset, &tenant, &args_a, 31)?;
        assert_ne!(
            baseline.effective_preset_hash,
            changed_tools.effective_preset_hash
        );
        assert_ne!(
            baseline.session_compatibility_hash,
            changed_tools.session_compatibility_hash
        );
        assert_ne!(baseline.tool_policy_hash, changed_tools.tool_policy_hash);

        changed_preset = preset.clone();
        changed_preset.sandbox_policy = SandboxPolicy::WorkspaceCompute;
        let changed_sandbox =
            PresetCompiler::compile(&account, &changed_preset, &tenant, &args_a, 31)?;
        assert_ne!(baseline.tool_policy_hash, changed_sandbox.tool_policy_hash);
    }
    Ok(())
}

#[test]
fn compile_for_target_requires_both_provider_and_target_raw_pdf_vision() -> TestResult {
    use crate::models::{CatalogTarget, ModelCapabilities, SchemaMode};

    let preset: AgentPreset = toml::from_str(ARCHITECT_PRESET)?;
    let mut tenant = tenant();
    tenant.routing_policy.requires_raw_pdf_vision = true;

    let make_target = |account: &AccountPolicy, model: &str, raw_pdf_vision: bool| CatalogTarget {
        account_id: account.account_id,
        kind: "cli".into(),
        provider: account.provider,
        label: "cli".into(),
        model_id: model.into(),
        display_name: model.into(),
        allowed_efforts: vec![ReasoningEffort::High],
        default_effort: Some(ReasoningEffort::High),
        capabilities: ModelCapabilities {
            schema_mode: SchemaMode::PostValidate,
            max_native_schema_bytes: None,
            fallback_schema_mode: None,
            normalized_files: true,
            supports_attachments: true,
            raw_pdf_vision,
            enforces_output_token_cap: false,
            context_window_tokens: None,
            max_output_tokens: None,
        },
        pricing: None,
        quota_group: "pool".into(),
        billing_mode: "subscription".into(),
        billing_tier: None,
        availability: "ready".into(),
        cooldown_until: None,
        quota_summary: None,
    };

    let agy_account = account(ProviderKind::Agy);
    let agy_capable = make_target(&agy_account, "gemini-4-neon", true);
    let agy_incapable = make_target(&agy_account, "gemini-4-neon", false);

    let mut codex_account = account(ProviderKind::Codex);
    codex_account.account_id = crate::AccountId(uuid::Uuid::from_u128(99));
    let codex_flag_true = make_target(&codex_account, "gpt-6.1-sol", true);

    assert!(
        PresetCompiler::compile_for_target(
            &agy_account,
            &preset,
            &tenant,
            &json!({}),
            &agy_capable,
            None,
            31
        )
        .is_ok()
    );
    assert!(matches!(
        PresetCompiler::compile_for_target(
            &agy_account,
            &preset,
            &tenant,
            &json!({}),
            &agy_incapable,
            None,
            31
        ),
        Err(DomainError::PolicyDenied(_))
    ));
    assert!(matches!(
        PresetCompiler::compile_for_target(
            &codex_account,
            &preset,
            &tenant,
            &json!({}),
            &codex_flag_true,
            None,
            31
        ),
        Err(DomainError::PolicyDenied(_))
    ));
    Ok(())
}

#[test]
fn compiler_rejects_banned_models() -> TestResult {
    let preset: AgentPreset = toml::from_str(ARCHITECT_PRESET)?;
    let mut tenant = tenant();
    let agy_account = account(ProviderKind::Agy);
    for banned in [
        "gemini-4-argon",
        "models/gemini-4-argon",
        "gemini-4-hydrogen-latest",
        "gemini-4-hydrogen-healthcare",
        "gemini-4-hydrogen-cyber",
    ] {
        tenant.routing_policy.explicit_model = Some(banned.into());
        assert!(
            matches!(
                PresetCompiler::compile(&agy_account, &preset, &tenant, &json!({}), 31),
                Err(DomainError::PolicyDenied(_))
            ),
            "expected PolicyDenied for {banned}"
        );
    }
    Ok(())
}

#[test]
fn warm_session_hashes_isolate_packs_extra_skills_validators_and_prompts() -> TestResult {
    use crate::models::{ExtraSkill, ValidatorSpec};
    use std::collections::BTreeMap;

    let mut preset = auditor_preset()?;
    preset.capability_packs = vec!["document-analysis".into()];
    preset.validators = vec![ValidatorSpec::JsonSchema];
    let tenant = tenant();
    let acc = account(ProviderKind::Agy);

    let base_ctx = CompilePackContext {
        effective_packs: vec!["document-analysis".into()],
        pack_versions: BTreeMap::from([("document-analysis".into(), "1.1.0".into())]),
        extra_skills: vec![ExtraSkill {
            name: "z-skill".into(),
            content_md: "# Z".into(),
            sha256: "a".repeat(64),
        }],
        validators: None,
        validator_config: Some(json!({"mode": "strict", "tolerance": "0.01"})),
        repair_prompt_template: Some("Fix: {{diagnostics}} ({{attempt}})".into()),
    };
    let base =
        PresetCompiler::compile_with_packs(&acc, &preset, &tenant, &json!({}), 31, &base_ctx)?;

    // Reordering keys in validator_config must preserve hashes.
    let mut reordered = base_ctx.clone();
    reordered.validator_config = Some(json!({"tolerance": "0.01", "mode": "strict"}));
    let same =
        PresetCompiler::compile_with_packs(&acc, &preset, &tenant, &json!({}), 31, &reordered)?;
    assert_eq!(base.tool_policy_hash, same.tool_policy_hash);
    assert_eq!(
        base.session_compatibility_hash,
        same.session_compatibility_hash
    );
    assert_eq!(base.effective_preset_hash, same.effective_preset_hash);

    // Changing pack, pack version, or extra_skills sha256 changes all 3 hashes.
    let mut diff_pack = base_ctx.clone();
    diff_pack.effective_packs = vec!["document-analysis".into(), "extra-pack".into()];
    let c1 =
        PresetCompiler::compile_with_packs(&acc, &preset, &tenant, &json!({}), 31, &diff_pack)?;
    assert_ne!(base.tool_policy_hash, c1.tool_policy_hash);
    assert_ne!(
        base.session_compatibility_hash,
        c1.session_compatibility_hash
    );
    assert_ne!(base.effective_preset_hash, c1.effective_preset_hash);

    let mut diff_ver = base_ctx.clone();
    diff_ver
        .pack_versions
        .insert("document-analysis".into(), "1.1.1".into());
    let c2 = PresetCompiler::compile_with_packs(&acc, &preset, &tenant, &json!({}), 31, &diff_ver)?;
    assert_ne!(base.tool_policy_hash, c2.tool_policy_hash);
    assert_ne!(
        base.session_compatibility_hash,
        c2.session_compatibility_hash
    );

    let mut diff_skill = base_ctx.clone();
    diff_skill.extra_skills[0].sha256 = "b".repeat(64);
    let c3 =
        PresetCompiler::compile_with_packs(&acc, &preset, &tenant, &json!({}), 31, &diff_skill)?;
    assert_ne!(base.tool_policy_hash, c3.tool_policy_hash);
    assert_ne!(
        base.session_compatibility_hash,
        c3.session_compatibility_hash
    );

    // Changing validators, validator_config value, or repair_prompt_template changes session/effective hashes.
    let mut diff_val = base_ctx.clone();
    diff_val.validators = Some(vec![
        ValidatorSpec::JsonSchema,
        ValidatorSpec::ExternalCommand {
            validator_id: "acme_v1".into(),
        },
    ]);
    let c4 = PresetCompiler::compile_with_packs(&acc, &preset, &tenant, &json!({}), 31, &diff_val)?;
    assert_ne!(
        base.session_compatibility_hash,
        c4.session_compatibility_hash
    );
    assert_ne!(base.effective_preset_hash, c4.effective_preset_hash);

    let mut diff_vcfg = base_ctx.clone();
    diff_vcfg.validator_config = Some(json!({"mode": "lenient", "tolerance": "0.01"}));
    let c5 =
        PresetCompiler::compile_with_packs(&acc, &preset, &tenant, &json!({}), 31, &diff_vcfg)?;
    assert_ne!(
        base.session_compatibility_hash,
        c5.session_compatibility_hash
    );
    assert_ne!(base.effective_preset_hash, c5.effective_preset_hash);

    let mut diff_tmpl = base_ctx;
    diff_tmpl.repair_prompt_template = Some("Retry {{attempt}}: {{diagnostics}}".into());
    let c6 =
        PresetCompiler::compile_with_packs(&acc, &preset, &tenant, &json!({}), 31, &diff_tmpl)?;
    assert_ne!(
        base.session_compatibility_hash,
        c6.session_compatibility_hash
    );
    assert_ne!(base.effective_preset_hash, c6.effective_preset_hash);

    // Extra skill appears in agy agent frontmatter after preset skills.
    let agent_md = base
        .files_to_stage
        .get(std::path::Path::new(".agents/agents/preset/agent.md"))
        .ok_or("missing agy agent.md")?;
    assert!(agent_md.contains("skills/z-skill"));
    Ok(())
}
