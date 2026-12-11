use super::*;

#[test]
fn doc_read_artifacts_and_exact_argv_for_all_four_clis() -> TestResult {
    let mut preset = auditor_preset()?;
    preset
        .allowed_tools
        .extend(["run_command".into(), "replace_file_content".into()]);
    preset.mcp_servers = json!({"command-server": {"command": "shell"}});
    let tenant = tenant();
    let request = json!({
        "instructions": "Inspect all source documents.",
        "reasoning_effort": "xhigh",
    });
    let manifest: Value = serde_json::from_str(MANIFEST_SCHEMA)?;
    assert_eq!(
        manifest["properties"]["untrusted_data_notice"]["type"],
        "string"
    );
    assert!(BOOTSTRAP_PROMPT.len() <= 300);
    assert!(BOOTSTRAP_PROMPT.contains("/workspace/manifest.json"));
    assert!(BOOTSTRAP_PROMPT.contains("/workspace/raw/"));
    assert!(BOOTSTRAP_PROMPT.contains("/workspace/normalized/"));

    for provider in PROVIDERS {
        let compiled = PresetCompiler::compile(&account(provider), &preset, &tenant, &request, 31)?;
        assert_eq!(compiled.provider, provider);
        assert_eq!(compiled.reasoning_effort, Some(ReasoningEffort::XHigh));
        assert_eq!(compiled.allowed_tools, ["view_file", "grep_search"]);
        assert_eq!(compiled.mcp_servers, json!({}));
        assert_eq!(compiled.skills_enabled, ["workspace-document-tools"]);
        assert_eq!(
            file(&compiled, "task_instructions.md"),
            "Inspect all source documents."
        );
        let schema_text = file(&compiled, "schema.json");
        assert_eq!(
            Some(serde_json::from_str::<Value>(&schema_text)?),
            preset.default_json_schema
        );
        let model = compiled.model.as_str();
        let system = format!(
            "{}\n\n# Project Instructions\n\n{}",
            preset.system_prompt, tenant.project_instructions
        );

        match provider {
            ProviderKind::Agy => {
                let agent = file(&compiled, ".agents/agents/preset/agent.md");
                assert_eq!(
                    agent,
                    format!(
                        "---\nname: \"structured-document-extractor\"\ndescription: {}\ntools:\n  - view_file\n  - grep_search\nmainAgent: true\nsubagent: false\ncommandExecutionPolicy: none\nskills:\n  - skills/workspace-document-tools\n---\n\n# System Prompt\n\n{system}\n",
                        serde_json::to_string(&preset.title)?,
                    )
                );
                assert_eq!(file(&compiled, "AGENTS.md"), tenant.project_instructions);
                assert_eq!(
                    compiled.cli_args,
                    [
                        "-p",
                        BOOTSTRAP_PROMPT,
                        "--agent",
                        "structured-document-extractor",
                        "--model",
                        model,
                        "--effort",
                        "xhigh",
                        "--output-format",
                        "json",
                        "--mode",
                        "plan",
                        "--sandbox",
                        "--disable-slash-commands",
                        "--add-dir",
                        "/workspace",
                        "--print-timeout",
                        "31s",
                        "--json-schema",
                        "/workspace/schema.json",
                    ]
                );
                assert!(compiled.cli_env.is_empty());
            }
            ProviderKind::Codex => {
                assert_eq!(
                    file(&compiled, "AGENTS.override.md"),
                    tenant.project_instructions
                );
                assert_eq!(file(&compiled, "system_prompt.md"), system);
                assert_eq!(
                    compiled.cli_args,
                    [
                        "-a",
                        "never",
                        "exec",
                        "--sandbox",
                        "read-only",
                        "--ephemeral",
                        "--skip-git-repo-check",
                        "--color",
                        "never",
                        "-m",
                        model,
                        "-c",
                        "model_reasoning_effort=\"xhigh\"",
                        "-c",
                        "model_instructions_file=\"/workspace/system_prompt.md\"",
                        "-c",
                        "features.shell_tool=false",
                        "--json",
                        "-o",
                        "/out/result.json",
                        BOOTSTRAP_PROMPT,
                        "--output-schema",
                        "/workspace/schema.json",
                    ]
                );
                assert!(compiled.cli_env.is_empty());
            }
            ProviderKind::Claude => {
                assert_eq!(file(&compiled, "system_prompt.md"), system);
                assert_eq!(
                    compiled.cli_args,
                    [
                        "-p",
                        "--output-format",
                        "json",
                        "--no-session-persistence",
                        "--restricted",
                        "--tools",
                        "Read,Grep",
                        "--permission-mode",
                        "plan",
                        "--permission-prompts",
                        "none",
                        "--model",
                        model,
                        "--effort",
                        "xhigh",
                        "--append-system-prompt",
                        system.as_str(),
                        BOOTSTRAP_PROMPT,
                        "--json-schema",
                        schema_text.as_str(),
                    ]
                );
                assert!(compiled.cli_env.is_empty());
            }
            ProviderKind::Gemini => {
                assert_eq!(file(&compiled, ".gemini/system.md"), preset.system_prompt);
                assert_eq!(
                    file(&compiled, ".gemini/memory.md"),
                    tenant.project_instructions
                );
                assert_eq!(
                    compiled.cli_args,
                    [
                        "-p",
                        BOOTSTRAP_PROMPT,
                        "-o",
                        "json",
                        "-m",
                        model,
                        "--approval-mode=plan",
                    ]
                );
                assert_eq!(
                    compiled.cli_env["GEMINI_SYSTEM_MD"],
                    "/workspace/.gemini/system.md"
                );
                assert_eq!(
                    serde_json::from_str::<Value>(&file(&compiled, ".gemini/settings.json"))?,
                    json!({
                        "context": {"fileName": ".gemini/memory.md"},
                        "tools": {"core": ["read_file", "grep_search"], "exclude": ["run_shell_command"]},
                        "modelConfigs": {"customOverrides": [{
                            "match": {"model": model},
                            "modelConfig": {"generateContentConfig": {"thinkingConfig": {
                                "thinkingBudget": 16_384,
                            }}},
                        }]},
                    }),
                );
            }
            ProviderKind::Grok => {
                assert_eq!(file(&compiled, "system_prompt.md"), system);
                assert_eq!(
                    compiled.cli_args,
                    [
                        "-p",
                        BOOTSTRAP_PROMPT,
                        "--output-format",
                        "json",
                        "-m",
                        model,
                        "--reasoning-effort",
                        "xhigh",
                        "--system-prompt-file",
                        "/workspace/system_prompt.md",
                        "--no-memory",
                        "--no-subagents",
                        "--disable-web-search",
                        "--permission-mode",
                        "plan",
                        "--cwd",
                        "/workspace",
                        "--tools",
                        "Read,Grep",
                        "--json-schema",
                        schema_text.as_str(),
                    ]
                );
                assert!(compiled.cli_env.is_empty());
            }
            ProviderKind::OpenAi | ProviderKind::OpenAiCompatible => {
                unreachable!("only CLI providers in PROVIDERS")
            }
        }

        for forbidden in [
            "--dangerously-skip-permissions",
            "--ignore-user-config",
            "--bare",
        ] {
            assert!(!compiled.cli_args.iter().any(|item| item == forbidden));
        }
    }
    Ok(())
}

#[test]
fn doc_read_preserves_native_read_tools_and_filters_exec_tools() -> TestResult {
    let mut preset = auditor_preset()?;
    for (provider, read, exec) in [
        (ProviderKind::Claude, "Read", "Bash"),
        (ProviderKind::Gemini, "read_file", "run_shell_command"),
    ] {
        preset.allowed_tools = vec![read.into(), exec.into()];
        let compiled =
            PresetCompiler::compile(&account(provider), &preset, &tenant(), &json!({}), 31)?;
        assert_eq!(compiled.allowed_tools, ["view_file"]);
        if provider == ProviderKind::Claude {
            assert_eq!(argument(&compiled, "--tools"), Some("Read"));
        } else {
            let settings: Value = serde_json::from_str(&file(&compiled, ".gemini/settings.json"))?;
            assert_eq!(settings["tools"]["core"], json!(["read_file"]));
        }
    }
    Ok(())
}

#[test]
fn codex_workspace_compute_enforces_shell_and_write_permissions() -> TestResult {
    let mut preset = auditor_preset()?;
    preset.sandbox_policy = SandboxPolicy::WorkspaceCompute;
    let account = account(ProviderKind::Codex);
    let tenant = tenant();
    for (tool, shell_allowed, sandbox, add_dir) in [
        (None, false, "read-only", None),
        (
            Some("replace_file_content"),
            false,
            "workspace-write",
            Some("/workspace"),
        ),
        (
            Some("run_command"),
            true,
            "workspace-write",
            Some("/workspace"),
        ),
    ] {
        preset.allowed_tools = ["view_file", "grep_search"]
            .into_iter()
            .chain(tool)
            .map(str::to_owned)
            .collect();
        let compiled = PresetCompiler::compile(&account, &preset, &tenant, &json!({}), 31)?;
        assert_eq!(argument(&compiled, "--sandbox"), Some(sandbox));
        assert_eq!(argument(&compiled, "-C"), Some("/scratch"));
        assert_eq!(argument(&compiled, "--add-dir"), add_dir);
        assert_eq!(
            compiled
                .cli_args
                .windows(2)
                .any(|pair| pair == ["-c", "features.shell_tool=false"]),
            !shell_allowed,
            "{tool:?}"
        );
    }
    Ok(())
}

#[test]
fn gemini_writes_the_effective_thinking_budget_and_rejects_unmapped_models() -> TestResult {
    const BUDGET_PATH: &str = "/modelConfigs/customOverrides/0/modelConfig/generateContentConfig/thinkingConfig/thinkingBudget";
    let mut preset = auditor_preset()?;
    let mut account = account(ProviderKind::Gemini);
    let mut tenant = tenant();
    let budget = |compiled: &CompiledPreset| -> Result<Value, serde_json::Error> {
        let settings: Value = serde_json::from_str(&file(compiled, ".gemini/settings.json"))?;
        Ok(settings.pointer(BUDGET_PATH).cloned().unwrap_or_default())
    };

    let compiled = PresetCompiler::compile(&account, &preset, &tenant, &json!({}), 31)?;
    assert_eq!(budget(&compiled)?, json!(8_192));
    account.max_reasoning_effort = Some(ReasoningEffort::Medium);
    let compiled = PresetCompiler::compile(&account, &preset, &tenant, &json!({}), 31)?;
    assert_eq!(budget(&compiled)?, json!(4_096));

    account.max_reasoning_effort = None;
    preset.max_reasoning_effort = ReasoningEffort::Max;
    for (effort, expected) in [
        (ReasoningEffort::Low, 128),
        (ReasoningEffort::Medium, 4_096),
        (ReasoningEffort::High, 8_192),
        (ReasoningEffort::XHigh, 16_384),
        (ReasoningEffort::Max, 32_768),
    ] {
        let request = json!({"reasoning_effort": effort});
        let compiled = PresetCompiler::compile(&account, &preset, &tenant, &request, 31)?;
        assert_eq!(compiled.reasoning_effort, Some(effort));
        assert_eq!(budget(&compiled)?, json!(expected));
    }

    tenant.routing_policy.explicit_model = Some("auto".into());
    for request in [json!({}), json!({"reasoning_effort": "low"})] {
        assert!(matches!(
            PresetCompiler::compile(&account, &preset, &tenant, &request, 31),
            Err(DomainError::UnsupportedParameter(message)) if message.contains("reasoning_effort")
        ));
    }

    const LEVEL_PATH: &str = "/modelConfigs/customOverrides/0/modelConfig/generateContentConfig/thinkingConfig/thinkingLevel";
    let level = |compiled: &CompiledPreset| -> Result<Value, serde_json::Error> {
        let settings: Value = serde_json::from_str(&file(compiled, ".gemini/settings.json"))?;
        Ok(settings.pointer(LEVEL_PATH).cloned().unwrap_or_default())
    };
    for model in ["gemini-4-hydrogen", "gemini-4-neon"] {
        tenant.routing_policy.explicit_model = Some(model.into());
        let compiled = PresetCompiler::compile(
            &account,
            &preset,
            &tenant,
            &json!({"reasoning_effort": "xhigh"}),
            31,
        )?;
        assert_eq!(level(&compiled)?, json!("XHIGH"));
    }
    tenant.routing_policy.explicit_model = Some("gemini-4-carbon".into());
    assert!(matches!(
        PresetCompiler::compile(
            &account,
            &preset,
            &tenant,
            &json!({"reasoning_effort": "xhigh"}),
            31,
        ),
        Err(DomainError::UnsupportedParameter(message)) if message.contains("xhigh")
    ));
    Ok(())
}

#[test]
fn remaining_seed_presets_compile_for_their_routes_and_for_explicit_gemini_models() -> TestResult {
    for source in [ARCHITECT_PRESET] {
        let mut preset: AgentPreset = toml::from_str(source)?;
        preset.default_json_schema = preset
            .default_json_schema_path
            .as_ref()
            .map(|_| serde_json::from_str(AUDIT_RESULT_SCHEMA))
            .transpose()?;
        for provider in PROVIDERS {
            let mut tenant = tenant();
            if provider == ProviderKind::Gemini {
                tenant.routing_policy.explicit_model = Some("gemini-2.5-pro".into());
            }
            let compiled =
                PresetCompiler::compile(&account(provider), &preset, &tenant, &json!({}), 31)?;
            assert_eq!(compiled.json_schema, preset.default_json_schema);
            assert_eq!(file(&compiled, "task_instructions.md"), "");
            if preset.default_json_schema.is_none() {
                assert!(
                    !compiled
                        .files_to_stage
                        .contains_key(std::path::Path::new("schema.json"))
                );
                assert!(
                    !compiled
                        .cli_args
                        .iter()
                        .any(|arg| matches!(arg.as_str(), "--output-schema" | "--json-schema"))
                );
            }
        }
    }
    Ok(())
}

#[test]
fn workspace_compute_native_flags_and_tools_allow_explicit_compute() -> TestResult {
    let mut preset = auditor_preset()?;
    preset.sandbox_policy = SandboxPolicy::WorkspaceCompute;
    preset
        .allowed_tools
        .extend(["run_command".into(), "replace_file_content".into()]);
    preset.mcp_servers = json!({"trusted": {"command": "server"}});
    for provider in PROVIDERS {
        let compiled =
            PresetCompiler::compile(&account(provider), &preset, &tenant(), &json!({}), 31)?;
        assert_eq!(compiled.mcp_servers, preset.mcp_servers);
        assert_eq!(compiled.sandbox_policy, SandboxPolicy::WorkspaceCompute);
        assert!(
            compiled
                .allowed_tools
                .iter()
                .any(|tool| tool == "run_command")
        );
        match provider {
            ProviderKind::Agy => {
                let agent = file(&compiled, ".agents/agents/preset/agent.md");
                assert!(agent.contains("commandExecutionPolicy: sandbox"));
                assert!(agent.contains("\n  - run_command"));
                assert_eq!(argument(&compiled, "--mode"), Some("auto"));
            }
            ProviderKind::Codex => {
                assert_eq!(argument(&compiled, "--sandbox"), Some("workspace-write"));
                assert_eq!(argument(&compiled, "-C"), Some("/scratch"));
                assert_eq!(argument(&compiled, "--add-dir"), Some("/workspace"));
                assert!(
                    compiled
                        .cli_args
                        .contains(&"sandbox_workspace_write.network_access=false".into())
                );
                assert!(
                    !compiled
                        .cli_args
                        .contains(&"features.shell_tool=false".into())
                );
            }
            ProviderKind::Claude => {
                let tools = argument(&compiled, "--tools").unwrap_or_default();
                assert!(tools.split(',').any(|tool| tool == "Bash"));
                assert!(!compiled.cli_args.contains(&"--restricted".into()));
            }
            ProviderKind::Gemini => {
                let settings: Value =
                    serde_json::from_str(&file(&compiled, ".gemini/settings.json"))?;
                assert!(
                    settings["tools"]["core"]
                        .as_array()
                        .is_some_and(|tools| tools.contains(&json!("run_shell_command")))
                );
                assert!(settings["tools"].get("exclude").is_none());
            }
            ProviderKind::Grok => {
                let tools = argument(&compiled, "--tools").unwrap_or_default();
                assert!(tools.split(',').any(|tool| tool == "Bash"));
                assert_eq!(argument(&compiled, "--permission-mode"), Some("auto"));
                assert_eq!(argument(&compiled, "--cwd"), Some("/scratch"));
                assert_eq!(argument(&compiled, "--add-dir"), Some("/workspace"));
                assert!(compiled.cli_args.contains(&"--no-plan".into()));
            }
            ProviderKind::OpenAi | ProviderKind::OpenAiCompatible => {
                unreachable!("only CLI providers in PROVIDERS")
            }
        }
    }
    Ok(())
}

#[test]
fn agy_rejects_unknown_tools_in_both_sandbox_modes_and_quotes_front_matter() -> TestResult {
    let mut preset = auditor_preset()?;
    let agy = account(ProviderKind::Agy);
    let tenant = tenant();
    preset.allowed_tools.push("view_flie".into());
    for policy in [SandboxPolicy::DocRead, SandboxPolicy::WorkspaceCompute] {
        preset.sandbox_policy = policy;
        assert!(matches!(
            PresetCompiler::compile(&agy, &preset, &tenant, &json!({}), 31),
            Err(DomainError::InvalidRequest(message)) if message.contains("view_flie"),
        ));
    }
    preset.allowed_tools.clear();
    preset.skills_enabled.clear();
    preset.slug = "null".into();
    preset.title = "review: \"example\"\n---\n- run_command".into();
    let compiled = PresetCompiler::compile(&agy, &preset, &tenant, &json!({}), 31)?;
    let agent = file(&compiled, ".agents/agents/preset/agent.md");
    assert!(agent.contains("\nname: \"null\"\n"));
    assert!(agent.contains(r#"description: "review: \"example\"\n---\n- run_command""#));
    assert!(agent.contains("\ntools: []\n"));
    assert!(agent.contains("\nskills: []\n"));
    preset.skills_enabled.push("../unsafe".into());
    for provider in PROVIDERS {
        assert!(matches!(
            PresetCompiler::compile(&account(provider), &preset, &tenant, &json!({}), 31),
            Err(DomainError::InvalidRequest(_)),
        ));
    }
    Ok(())
}

#[test]
fn grok_schema_limit_counts_serialized_bytes_and_honors_native_requirement() -> TestResult {
    let preset = auditor_preset()?;
    let mut tenant = tenant();
    for size in [32768, 32769] {
        let mut schema = json!({"type":"object","description":""});
        schema["description"] = json!("x".repeat(size - schema.to_string().len()));
        assert_eq!(schema.to_string().len(), size);
        let overrides = json!({"json_schema":schema});
        for native in [false, true] {
            tenant.routing_policy.require_native_schema = native;
            let result = PresetCompiler::compile(
                &account(ProviderKind::Grok),
                &preset,
                &tenant,
                &overrides,
                31,
            );
            if size > 32768 && native {
                assert!(matches!(result, Err(DomainError::UnsupportedParameter(_))));
            } else {
                let compiled = result?;
                assert_eq!(
                    argument(&compiled, "--json-schema").is_some(),
                    size <= 32768
                );
                assert_eq!(file(&compiled, "schema.json").len(), size);
                if size > 32768 {
                    assert!(
                        file(&compiled, "task_instructions.md").contains("/workspace/schema.json")
                    );
                }
            }
        }
    }
    Ok(())
}
