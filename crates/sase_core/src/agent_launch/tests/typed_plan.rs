//! Typed launch-unit planning, identity directives, waits, holds, and
//! queue spellings (`typed_units.rs`, `identity.rs`, `plan_resolution.rs`).
use serde_json::json;

use crate::agent_launch::directive_scan::parse_directive_args_with_names;
use crate::agent_launch::{
    agent_unit_dispatch_prompt, plan_typed_launch_units,
    plan_typed_launch_units_with_flags, prompt_has_identity_directive,
    AgentLaunchFanoutPlanError, AgentUnitWire, LaunchPlanDiagnosticWire,
    LaunchPlanWire, LaunchUnitPayloadWire, WaitTargetWire,
    LAUNCH_PLAN_WIRE_SCHEMA_VERSION,
};

#[test]
fn typed_launch_plan_builds_mixed_proc_agent_wait_graph() {
    let prompt =
        "%proc(\"just check\")\n---\n%wait\n%id:reviewer\n%model:opus\nReview";

    let plan =
        plan_typed_launch_units(prompt, Some("multi_prompt"), Some("sase"))
            .unwrap();

    assert_eq!(plan.schema_version, LAUNCH_PLAN_WIRE_SCHEMA_VERSION);
    assert_eq!(plan.launch_kind, "multi_prompt");
    assert_eq!(plan.units.len(), 2);
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Proc(proc_unit) => {
            assert_eq!(proc_unit.code.source, "just check");
            assert_eq!(proc_unit.code.language, "bash");
            assert_eq!(proc_unit.selected_project.as_deref(), Some("sase"));
            assert!(proc_unit.workspace);
        }
        other => panic!("expected proc payload, got {other:?}"),
    }
    match &plan.units[1].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.identity.as_deref(), Some("reviewer"));
            assert_eq!(agent.model.as_deref(), Some("opus"));
            assert_eq!(agent.prompt, "Review");
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
    assert_eq!(
        plan.units[1].waits,
        vec![WaitTargetWire::Logical {
            logical_id: "unit-1".to_string(),
            source: Some("%wait".to_string())
        }]
    );
    assert!(plan.approval_preview[1].contains("proc"));
    assert_eq!(plan.content_digest.len(), 64);
}

#[test]
fn typed_launch_plan_captures_if_fence_without_duplicate_form_error() {
    let prompt = "%if::\n\n```bash\ntest -f pyproject.toml\n```\nReview";

    let plan =
        plan_typed_launch_units(prompt, Some("auto"), Some("sase")).unwrap();

    assert_eq!(plan.units.len(), 1);
    let condition = plan.units[0].condition.as_ref().expect("conditioned unit");
    assert_eq!(condition.code.language, "bash");
    assert!(condition.code.source.contains("test -f pyproject.toml"));
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.prompt, "Review");
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
    assert!(plan.diagnostics.is_empty(), "{:?}", plan.diagnostics);
}

#[test]
fn typed_launch_plan_preserves_prose_if_proc_mentions() {
    let prompt = "stop un-admitted %if/%proc units\n%proc mentions stay prose";

    let plan =
        plan_typed_launch_units(prompt, Some("auto"), Some("sase")).unwrap();

    assert_eq!(plan.units.len(), 1);
    assert!(plan.diagnostics.is_empty(), "{:?}", plan.diagnostics);
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.prompt, prompt);
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_plan_rejects_bare_proc_without_body() {
    let err =
        plan_typed_launch_units("%proc\nDo work", Some("auto"), Some("sase"))
            .unwrap_err();
    assert!(err.to_string().contains("%proc requires a body"), "{err}");
}

#[test]
fn typed_launch_plan_rejects_invalid_if_forms_without_owned_fence() {
    let err =
        plan_typed_launch_units("%if:true\nReview", Some("auto"), Some("sase"))
            .unwrap_err();

    assert!(err.to_string().contains("static omission"));

    let paren_err = plan_typed_launch_units(
        "%if(true)\nReview",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    match paren_err {
        AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
            assert!(diagnostics
                .iter()
                .any(|diagnostic| diagnostic.code == "invalid-if-form"));
        }
        other => panic!("expected typed launch diagnostic, got {other:?}"),
    }
}

#[test]
fn typed_launch_plan_keeps_fenced_proc_options() {
    let prompt = "%proc(timeout=\"20m\", cwd=\"docs\", workspace=\"true\")::\n\n```bash\njust docs-check\n```\n";

    let plan =
        plan_typed_launch_units(prompt, Some("auto"), Some("sase")).unwrap();

    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Proc(proc_unit) => {
            assert_eq!(proc_unit.timeout.as_deref(), Some("20m"));
            assert_eq!(proc_unit.cwd.as_deref(), Some("docs"));
            assert!(proc_unit.workspace);
            assert!(proc_unit.code.source.contains("just docs-check"));
        }
        other => panic!("expected proc payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_plan_captures_bare_fenced_proc() {
    let prompt = "%proc::\n```bash\njust check\n```\n";

    let plan =
        plan_typed_launch_units(prompt, Some("auto"), Some("sase")).unwrap();

    assert!(plan.diagnostics.is_empty(), "{:?}", plan.diagnostics);
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Proc(proc_unit) => {
            assert_eq!(proc_unit.code.source, "just check\n");
            assert_eq!(proc_unit.code.language, "bash");
        }
        other => panic!("expected proc payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_plan_resolves_forward_proc_wait() {
    let prompt =
        "%wait(proc=build)\nReview\n---\n%id:build\n%proc(\"echo ready\")";

    let plan =
        plan_typed_launch_units(prompt, Some("multi_prompt"), Some("sase"))
            .unwrap();

    assert_eq!(
        plan.units[0].waits,
        vec![WaitTargetWire::Logical {
            logical_id: "unit-2".to_string(),
            source: Some("%wait(proc=build)".to_string())
        }]
    );
    match &plan.units[1].payload {
        LaunchUnitPayloadWire::Proc(proc_unit) => {
            assert_eq!(proc_unit.proc_name.as_deref(), Some("build"));
        }
        other => panic!("expected proc payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_plan_rejects_agent_directives_on_proc() {
    let err = plan_typed_launch_units(
        "%model:opus\n%proc(\"just check\")",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();

    assert!(err.to_string().contains("not valid on %proc"));
    match err {
        AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
            assert!(
                diagnostics
                    .iter()
                    .any(|diagnostic| diagnostic.code
                        == "agent-directive-on-proc")
            );
        }
        other => panic!("expected typed launch diagnostic, got {other:?}"),
    }
}

#[test]
fn typed_launch_plan_rejects_wait_cycles() {
    let err = plan_typed_launch_units(
        "%wait(unit=unit-2)\nFirst\n---\n%wait(unit=unit-1)\nSecond",
        Some("multi_prompt"),
        Some("sase"),
    )
    .unwrap_err();

    assert!(err.to_string().contains("cycle"));
}

#[test]
fn typed_launch_future_hold_cycle_rejects_wait_on_sibling() {
    let err = plan_typed_launch_units_with_flags(
        "%hold(future)\n%wait(unit=unit-2)\nFirst\n---\nSecond",
        Some("multi_prompt"),
        Some("sase"),
        &[],
    )
    .unwrap_err();

    assert!(err.to_string().contains("future"), "{err}");
    match err {
        AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
            assert!(diagnostics
                .iter()
                .any(|diagnostic| diagnostic.code == "hold-cycle"));
        }
        other => panic!("expected typed launch diagnostic, got {other:?}"),
    }
}

#[test]
fn typed_launch_future_hold_cycle_rejects_two_future_siblings() {
    let err = plan_typed_launch_units_with_flags(
        "%hold(future)\nFirst\n---\n%hold(future)\nSecond",
        Some("multi_prompt"),
        Some("sase"),
        &[],
    )
    .unwrap_err();

    assert!(err.to_string().contains("future"), "{err}");
}

#[test]
fn typed_launch_future_hold_without_cycle_is_allowed() {
    let plan = plan_typed_launch_units_with_flags(
        "%hold(future)\nFirst",
        Some("multi_prompt"),
        Some("sase"),
        &[],
    )
    .unwrap();

    assert!(plan.diagnostics.is_empty(), "{:?}", plan.diagnostics);
}

#[test]
fn typed_launch_future_hold_cycle_ignores_kin_sibling() {
    let plan = plan_typed_launch_units_with_flags(
            "%id(parent, family=root)\n%hold(future)\n%wait(unit=unit-2)\nFirst\n---\n%id(child, family=root)\nSecond",
            Some("multi_prompt"),
            Some("sase"),
            &[],
        )
        .unwrap();

    assert!(plan.diagnostics.is_empty(), "{:?}", plan.diagnostics);
}

#[test]
fn typed_launch_plan_validates_proc_project_policy() {
    let err = plan_typed_launch_units(
        "%proc(workspace=false)::\n```bash\njust check\n```",
        Some("auto"),
        None,
    )
    .unwrap_err();

    assert!(err.to_string().contains("requires an explicit cwd"));
}

#[test]
fn agent_unit_legacy_json_defaults_to_plain_identity() {
    let value = json!({
        "prompt": "Review",
        "identity": "reviewer",
        "identity_explicit": true,
    });
    let agent: AgentUnitWire = serde_json::from_value(value).unwrap();
    assert_eq!(agent.identity.as_deref(), Some("reviewer"));
    assert!(agent.identity_explicit);
    assert!(!agent.identity_force_reuse);
    assert!(agent.clan.is_none());
    assert!(!agent.clan_declared);
    assert!(agent.clan_tribe.is_none());
    assert!(agent.clan_summary.is_none());
    assert!(agent.clan_summary_script.is_none());
    assert!(agent.agent_session_attach_parent.is_none());
    assert!(agent.agent_session_attach_suffix.is_none());
    assert!(agent.tribe.is_none());
    let serialized = serde_json::to_value(&agent).unwrap();
    assert!(serialized.get("clan").is_none());
    assert!(serialized.get("clan_declared").is_none());
    assert!(serialized.get("tribe").is_none());
}

#[test]
fn agent_unit_identity_forms_round_trip_json() {
    let cases = [
        AgentUnitWire {
            prompt: "plain".to_string(),
            identity: Some("reviewer".to_string()),
            identity_explicit: true,
            ..Default::default()
        },
        AgentUnitWire {
            prompt: "join".to_string(),
            identity: Some("worker".to_string()),
            identity_explicit: true,
            clan: Some("research".to_string()),
            ..Default::default()
        },
        AgentUnitWire {
            prompt: "declare".to_string(),
            identity: Some("research.worker".to_string()),
            identity_explicit: true,
            clan: Some("research".to_string()),
            clan_declared: true,
            clan_tribe: Some("study".to_string()),
            clan_summary: Some("[bold]Research[/bold]".to_string()),
            clan_summary_script: None,
            ..Default::default()
        },
        AgentUnitWire {
            prompt: "session".to_string(),
            agent_session_attach_parent: Some("parent".to_string()),
            agent_session_attach_suffix: Some("reviewer".to_string()),
            ..Default::default()
        },
        AgentUnitWire {
            prompt: "tribe".to_string(),
            identity: Some("worker".to_string()),
            identity_explicit: true,
            tribe: Some("review".to_string()),
            ..Default::default()
        },
        AgentUnitWire {
            prompt: "auto-tribe".to_string(),
            tribe: Some("review".to_string()),
            ..Default::default()
        },
    ];
    for agent in cases {
        let value = serde_json::to_value(&agent).unwrap();
        let back: AgentUnitWire = serde_json::from_value(value).unwrap();
        assert_eq!(back, agent);
    }
}

#[test]
fn typed_launch_preserves_per_unit_workspace_and_dispatch() {
    let prompt = "%dispatch:apollo\n%id:observer\n#gh:sase\nWatch Apollo\n---\n%id:local-reviewer\n#git:dotfiles\nReview locally";
    let plan = plan_typed_launch_units(
        prompt,
        Some("multi_prompt"),
        Some("gh_sase-org__sase"),
    )
    .unwrap();

    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.dispatch_target.as_deref(), Some("apollo"));
            assert_eq!(agent.workspace_provider.as_deref(), Some("gh"));
            assert_eq!(agent.workspace_reference.as_deref(), Some("#gh:sase"));
            assert_eq!(agent.identity.as_deref(), Some("observer"));
            assert_eq!(agent.prompt, "Watch Apollo");
            assert!(!agent.prompt.contains("#gh:sase"));
            assert!(!agent.prompt.contains("%dispatch"));
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
    match &plan.units[1].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert!(agent.dispatch_target.is_none());
            assert_eq!(agent.workspace_provider.as_deref(), Some("git"));
            assert_eq!(
                agent.workspace_reference.as_deref(),
                Some("#git:dotfiles")
            );
            assert_eq!(agent.prompt, "Review locally");
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
    assert_eq!(plan.selected_project.as_deref(), Some("gh_sase-org__sase"));
    let preview = plan.approval_preview.join("\n");
    assert!(preview.contains("workspace=#gh:sase"));
    assert!(preview.contains("machine=apollo"));
    assert!(preview.contains("workspace=#git:dotfiles"));
    assert!(preview.contains("machine=local"));

    let remote =
        crate::agent_unit_dispatch_prompt(match &plan.units[0].payload {
            LaunchUnitPayloadWire::Agent(agent) => agent,
            other => panic!("expected agent payload, got {other:?}"),
        });
    assert!(remote.contains("%dispatch:apollo"));
    assert!(remote.contains("%id:observer"));
    assert!(remote.contains("#gh:sase"));
    assert!(remote.contains("Watch Apollo"));

    let local =
        crate::agent_unit_dispatch_prompt(match &plan.units[1].payload {
            LaunchUnitPayloadWire::Agent(agent) => agent,
            other => panic!("expected agent payload, got {other:?}"),
        });
    assert!(!local.contains("%dispatch"));
    assert!(local.contains("#git:dotfiles"));
    assert!(local.contains("%id:local-reviewer"));
}

#[test]
fn typed_launch_keeps_fenced_workspace_and_dispatch_inert() {
    let prompt =
        "```text\n%dispatch:apollo\n#gh:sase\n```\n%id:reviewer\nDo work";
    let plan =
        plan_typed_launch_units(prompt, Some("auto"), Some("sase")).unwrap();
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert!(agent.dispatch_target.is_none());
            assert!(agent.workspace_reference.is_none());
            assert!(agent.prompt.contains("%dispatch:apollo"));
            assert!(agent.prompt.contains("#gh:sase"));
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_does_not_replace_unit_workspace_with_plan_project() {
    let plan = plan_typed_launch_units(
        "%id:child\n#git:dotfiles\nReview",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(
                agent.workspace_reference.as_deref(),
                Some("#git:dotfiles")
            );
            assert_ne!(agent.workspace_reference.as_deref(), Some("sase"));
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
    assert_eq!(plan.selected_project.as_deref(), Some("sase"));
}

fn proc_projects(plan: &LaunchPlanWire) -> Vec<Option<&str>> {
    plan.units
        .iter()
        .map(|unit| match &unit.payload {
            LaunchUnitPayloadWire::Proc(proc_unit) => {
                proc_unit.selected_project.as_deref()
            }
            other => panic!("expected proc payload, got {other:?}"),
        })
        .collect()
}

#[test]
fn typed_launch_runs_each_proc_in_its_own_project() {
    let plan = plan_typed_launch_units(
        "#gh:sase %proc(\"just check\")\n\
         ---\n\
         #gh:gh_bobs-org__bob-cli %proc(\"just check\")\n\
         ---\n\
         %proc(\"just check\")\n\
         ---\n\
         #gh:sase %proc(\"just lint\")",
        Some("multi_prompt"),
        Some("gh_sase-org__sase"),
    )
    .unwrap();

    assert_eq!(
        proc_projects(&plan),
        [
            // The caller already resolved the prompt's first ref.
            Some("gh_sase-org__sase"),
            Some("gh_bobs-org__bob-cli"),
            // No ref of its own: the plan's project.
            Some("gh_sase-org__sase"),
            Some("gh_sase-org__sase"),
        ]
    );
    assert_eq!(plan.selected_project.as_deref(), Some("gh_sase-org__sase"));
}

#[test]
fn typed_launch_proc_keeps_first_ref_the_caller_could_not_resolve() {
    let plan = plan_typed_launch_units(
        "#git:home %proc(\"just check\")\n---\n#gh:sase %proc(\"just check\")",
        Some("multi_prompt"),
        Some("sase"),
    )
    .unwrap();

    assert_eq!(proc_projects(&plan), [Some("home"), Some("sase")]);
}

#[test]
fn typed_launch_proc_project_ignores_refs_in_its_code() {
    let plan = plan_typed_launch_units(
        "#gh:sase\n%proc::\n```bash\necho #gh:other\n```",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();

    assert_eq!(proc_projects(&plan), [Some("sase")]);
}

#[test]
fn typed_launch_rejects_dispatch_combined_with_wait_or_agent_session() {
    let wait = plan_typed_launch_units(
        "%dispatch:apollo\n%wait:builder\nDo remote",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    assert!(wait.to_string().contains("%wait"), "{wait}");
    let agent_session = plan_typed_launch_units(
        "%dispatch:apollo\n%id(reviewer, family=parent)\nDo remote",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    assert!(
        agent_session.to_string().contains("session"),
        "{agent_session}"
    );
    let local = plan_typed_launch_units(
        "%dispatch:local\nDo remote",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    assert!(local.to_string().contains("reserved"), "{local}");
}

#[test]
fn prompt_has_identity_directive_ignores_fenced_id() {
    assert!(prompt_has_identity_directive("%id:observer\nDo work"));
    assert!(prompt_has_identity_directive(
        "%id(reviewer, bead=sase-1)\nDo work"
    ));
    assert!(!prompt_has_identity_directive("Do work"));
    assert!(!prompt_has_identity_directive(
        "```text\n%id:observer\n```\nDo work"
    ));
}

#[test]
fn typed_launch_plan_preserves_clan_declaration_and_join() {
    let prompt = "%id:toobig-3j.foo.0\n%clan(toobig-3j, tribe=chop, summary=[[ [bold]Large[/bold]\n  Split safely. ]])\nLead\n---\n%id(bar.0, clan=toobig-3j)\n%wait:toobig-3j.foo.0\nJoin";

    let plan =
        plan_typed_launch_units(prompt, Some("multi_prompt"), Some("sase"))
            .unwrap();

    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.identity.as_deref(), Some("toobig-3j.foo.0"));
            assert!(agent.identity_explicit);
            assert_eq!(agent.clan.as_deref(), Some("toobig-3j"));
            assert!(agent.clan_declared);
            assert_eq!(agent.clan_tribe.as_deref(), Some("chop"));
            assert_eq!(
                agent.clan_summary.as_deref(),
                Some("[bold]Large[/bold]\nSplit safely.")
            );
            assert_eq!(agent.prompt, "Lead");
            assert_eq!(
                agent.effective_identity().as_deref(),
                Some("toobig-3j.foo.0")
            );
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
    match &plan.units[1].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.identity.as_deref(), Some("bar.0"));
            assert_eq!(agent.clan.as_deref(), Some("toobig-3j"));
            assert!(!agent.clan_declared);
            assert_eq!(
                agent.effective_identity().as_deref(),
                Some("toobig-3j.bar.0")
            );
            assert_eq!(agent.prompt, "Join");
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
    assert_eq!(
        plan.units[1].waits,
        vec![WaitTargetWire::Logical {
            logical_id: "unit-1".to_string(),
            source: Some("%wait:toobig-3j.foo.0".to_string())
        }]
    );
    let reconstructed =
        agent_unit_dispatch_prompt(match &plan.units[0].payload {
            LaunchUnitPayloadWire::Agent(agent) => agent,
            other => panic!("expected agent payload, got {other:?}"),
        });
    assert!(reconstructed.contains("%id:toobig-3j.foo.0"));
    assert!(reconstructed.contains("%clan(toobig-3j, tribe=chop"));
    assert!(!reconstructed.contains("%wait:"));
}

#[test]
fn typed_launch_clan_summary_ignores_inner_text_block_marker() {
    let summary = "Use `[<web>:<keyword> [...]]` for example, then continue.\n\
Keep this comma, and the rest of the prose in the summary.";
    let prompt =
        format!("%clan(research, tribe=study, summary=[[{summary}]])\nDo work");
    let plan =
        plan_typed_launch_units(&prompt, Some("multi_prompt"), Some("sase"))
            .unwrap();
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.clan.as_deref(), Some("research"));
            assert_eq!(agent.clan_tribe.as_deref(), Some("study"));
            assert_eq!(agent.clan_summary.as_deref(), Some(summary));
            assert_eq!(agent.prompt, "Do work");
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_clan_summary_keeps_unbalanced_inner_closer() {
    let summary = "note: use ]] here, and more";
    let prompt =
        format!("%clan(research, tribe=study, summary=[[{summary}]])\nDo work");
    let plan =
        plan_typed_launch_units(&prompt, Some("multi_prompt"), Some("sase"))
            .unwrap();
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.clan.as_deref(), Some("research"));
            assert_eq!(agent.clan_tribe.as_deref(), Some("study"));
            assert_eq!(agent.clan_summary.as_deref(), Some(summary));
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_clan_double_colon_eol_binds_next_line_summary() {
    let prompt = "%clan:research::\nSummary\n%model:opus\nDo work";
    let plan =
        plan_typed_launch_units(prompt, Some("multi_prompt"), Some("sase"))
            .unwrap();
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.clan.as_deref(), Some("research"));
            assert_eq!(agent.clan_summary.as_deref(), Some("Summary"));
            assert_eq!(agent.prompt, "Do work");
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
}

#[test]
fn parse_directive_args_text_block_corpus_matches_python() {
    use std::collections::BTreeMap;

    for case in crate::macro_text_block::macro_args_corpus() {
        let parsed = parse_directive_args_with_names(&case.source, ',');
        let mut positional = Vec::new();
        let mut named = BTreeMap::new();
        for arg in parsed {
            if let Some(name) = arg.name {
                named.insert(name, arg.value);
            } else {
                positional.push(arg.value);
            }
        }
        assert_eq!(positional, case.positional, "{}", case.id);
        assert_eq!(named, case.named, "{}", case.id);
    }
}

#[test]
fn typed_launch_plan_preserves_agent_session_and_direct_tribe() {
    for prompt in [
        "%id(reviewer, family=parent)\nReview",
        "%id(reviewer, session=parent)\nReview",
    ] {
        let plan = plan_typed_launch_units(prompt, Some("auto"), Some("sase"))
            .unwrap();
        match &plan.units[0].payload {
            LaunchUnitPayloadWire::Agent(agent) => {
                assert_eq!(
                    agent.agent_session_attach_parent.as_deref(),
                    Some("parent"),
                    "{prompt}",
                );
                assert_eq!(
                    agent.agent_session_attach_suffix.as_deref(),
                    Some("reviewer"),
                    "{prompt}",
                );
                assert!(agent.identity.is_none());
                assert_eq!(
                    agent.effective_identity().as_deref(),
                    Some("parent--reviewer"),
                    "{prompt}",
                );
            }
            other => panic!("expected agent payload, got {other:?}"),
        }
    }

    let named_tribe = plan_typed_launch_units(
        "%id(worker, tribe=review)\nReview",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    match &named_tribe.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.identity.as_deref(), Some("worker"));
            assert_eq!(agent.tribe.as_deref(), Some("review"));
        }
        other => panic!("expected agent payload, got {other:?}"),
    }

    let auto_tribe = plan_typed_launch_units(
        "%id(tribe=review)\nReview",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    match &auto_tribe.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert!(agent.identity.is_none());
            assert!(!agent.identity_explicit);
            assert_eq!(agent.tribe.as_deref(), Some("review"));
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_rejects_conflicting_session_and_family_spellings() {
    let err = plan_typed_launch_units(
        "%id(reviewer, family=parent, session=parent)\nReview",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    assert!(err.to_string().contains("conflicting spellings"), "{err}");
}

#[test]
fn agent_unit_attach_keys_accept_both_spellings_and_serialize_canonical() {
    let legacy: AgentUnitWire = serde_json::from_value(json!({
        "prompt": "Review",
        "family_attach_parent": "parent",
        "family_attach_suffix": "reviewer",
    }))
    .unwrap();
    let new: AgentUnitWire = serde_json::from_value(json!({
        "prompt": "Review",
        "agent_session_attach_parent": "parent",
        "agent_session_attach_suffix": "reviewer",
    }))
    .unwrap();
    assert_eq!(legacy, new);
    let value = serde_json::to_value(&legacy).unwrap();
    assert_eq!(value["agent_session_attach_parent"], json!("parent"));
    assert_eq!(value["agent_session_attach_suffix"], json!("reviewer"));
    assert!(value.get("family_attach_parent").is_none());
    assert!(value.get("family_attach_suffix").is_none());
}

#[test]
fn typed_launch_plan_rejects_conflicting_identity_forms() {
    let err = plan_typed_launch_units(
        "%clan:research\n%id(worker, clan=research)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    assert!(err.to_string().contains("Cannot combine %clan with %id"));

    let err = plan_typed_launch_units(
        "%id(worker, clan=research, tribe=review)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    assert!(err.to_string().contains("mutually exclusive"));

    let err = plan_typed_launch_units(
        "%clan(foo, color=blue)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    assert!(err.to_string().contains("Unsupported keyword on %clan"));
}

fn plan_queue(prompt: &str) -> LaunchPlanWire {
    plan_typed_launch_units_with_flags(prompt, Some("auto"), Some("sase"), &[])
        .unwrap()
}

fn plan_queue_err(prompt: &str) -> AgentLaunchFanoutPlanError {
    plan_typed_launch_units_with_flags(prompt, Some("auto"), Some("sase"), &[])
        .unwrap_err()
}

fn agent_fields(
    plan: &LaunchPlanWire,
) -> (Option<u32>, Option<i32>, Option<f64>, bool, String) {
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => (
            agent.authored_queue_capacity(),
            agent.wait_priority,
            agent.queue_weight,
            agent.queue_weight_explicit,
            agent.prompt.clone(),
        ),
        other => panic!("expected agent payload, got {other:?}"),
    }
}

fn proc_fields(
    plan: &LaunchPlanWire,
) -> (Option<u32>, Option<i32>, Option<f64>, bool) {
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Proc(proc_unit) => (
            proc_unit.queue_capacity,
            proc_unit.wait_priority,
            proc_unit.queue_weight,
            proc_unit.queue_weight_explicit,
        ),
        other => panic!("expected proc payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_parses_queue_spellings_and_round_trips() {
    for prompt in [
        "%q:5\nDo work",
        "%queue:5\nDo work",
        "%q(5)\nDo work",
        "%queue(capacity=5)\nDo work",
    ] {
        let plan = plan_queue(prompt);
        let (runners, priority, weight, weight_explicit, cleaned) =
            agent_fields(&plan);
        assert_eq!(runners, Some(5), "{prompt}");
        assert_eq!(priority, None, "{prompt}");
        assert_eq!(weight, None, "{prompt}");
        assert!(!weight_explicit, "{prompt}");
        assert_eq!(cleaned, "Do work", "{prompt}");
        assert!(!cleaned.contains("%q"), "{prompt}");
    }
    let weight_only = plan_queue("%q(w=0.25)\nDo work");
    let (runners, priority, weight, weight_explicit, cleaned) =
        agent_fields(&weight_only);
    assert_eq!(runners, None);
    assert_eq!(priority, None);
    assert_eq!(weight, Some(0.25));
    assert!(weight_explicit);
    assert_eq!(cleaned, "Do work");

    let both =
        plan_queue("%w(builder, time=5m) %q(2, p=20, weight=2)\nDo work");
    match &both.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.authored_queue_capacity(), Some(2));
            assert_eq!(agent.wait_priority, Some(20));
            assert_eq!(agent.queue_weight, Some(2.0));
            assert!(agent.queue_weight_explicit);
            assert_eq!(agent.prompt, "Do work");
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
    assert_eq!(both.units[0].waits.len(), 2);
    let rebuilt = crate::agent_unit_dispatch_prompt_with_flags(
        match &both.units[0].payload {
            LaunchUnitPayloadWire::Agent(agent) => agent,
            other => panic!("expected agent payload, got {other:?}"),
        },
        &[],
    );
    assert!(rebuilt.contains("%queue(capacity=2, priority=20, weight=2)"));
    assert!(!rebuilt.contains("%wait(runners="));
    assert!(!rebuilt.contains("%queue(runners="));
    assert!(!rebuilt.contains("%wait(priority="));
}

#[test]
fn typed_launch_parses_capacity_multiplier_for_agent_and_proc() {
    for (raw, multiplier, label) in
        [("1.5x", 1.5, "1.5x"), ("20/32", 0.625, "5/8")]
    {
        let plan = plan_queue(&format!("%q({raw}, w=0.25)\nDo work"));
        match &plan.units[0].payload {
            LaunchUnitPayloadWire::Agent(agent) => {
                assert_eq!(agent.authored_queue_capacity(), None);
                assert_eq!(agent.queue_capacity_multiplier, Some(multiplier));
                assert_eq!(agent.queue_weight, Some(0.25));
                assert!(agent.queue_weight_explicit);
                let rebuilt = crate::agent_unit_dispatch_prompt_with_flags(
                    agent,
                    &["queue_capacity_budget".to_string()],
                );
                assert!(rebuilt.contains(&format!(
                    "%queue(capacity={label}, weight=0.25)"
                )));
            }
            other => panic!("expected agent payload, got {other:?}"),
        }

        let proc_plan =
            plan_queue(&format!("%q(capacity={raw})\n%proc(\"just check\")"));
        match &proc_plan.units[0].payload {
            LaunchUnitPayloadWire::Proc(proc_unit) => {
                assert_eq!(proc_unit.queue_capacity, None);
                assert_eq!(
                    proc_unit.queue_capacity_multiplier,
                    Some(multiplier)
                );
                assert_eq!(proc_unit.queue_weight, Some(0.0));
                assert!(!proc_unit.queue_weight_explicit);
            }
            other => panic!("expected proc payload, got {other:?}"),
        }
        assert!(
            proc_plan.approval_preview[1].contains(&format!(
                "queue=(capacity={label}, weight=0 implicit)"
            )),
            "{:?}",
            proc_plan.approval_preview
        );
    }
}

#[test]
fn typed_launch_parses_explicit_zero_queue_weight() {
    let plan = plan_queue("%q(w=0)\nDo work");
    let (runners, priority, weight, weight_explicit, cleaned) =
        agent_fields(&plan);
    assert_eq!(runners, None);
    assert_eq!(priority, None);
    assert_eq!(weight, Some(0.0));
    assert!(weight_explicit);
    assert_eq!(cleaned, "Do work");
    assert_eq!(
        crate::agent_unit_dispatch_prompt(match &plan.units[0].payload {
            LaunchUnitPayloadWire::Agent(agent) => agent,
            other => panic!("expected agent payload, got {other:?}"),
        }),
        "%queue(weight=0)\nDo work"
    );
}

#[test]
fn typed_launch_rejects_wait_queue_keywords() {
    let runners = plan_queue_err("%wait(runners=5)\nDo work");
    assert!(runners.to_string().contains("%queue(capacity="));
    let capacity = plan_queue_err("%wait(capacity=5)\nDo work");
    assert!(capacity.to_string().contains("%queue(capacity="));
    let obsolete = plan_queue_err("%queue(runners=5)\nDo work");
    assert!(obsolete.to_string().contains("capacity="));
    let priority = plan_queue_err("%wait(priority=10)\nDo work");
    assert!(priority.to_string().contains("%queue"));
    let plus = plan_queue_err("%wait(p=20)\nDo work");
    assert!(plus.to_string().contains("%queue"));
    let empty = plan_queue_err("%q\nDo work");
    assert!(empty.to_string().contains("bare %q"));
}

#[test]
fn typed_launch_proc_accepts_queue_spellings_and_authored_weight() {
    for prompt in [
        "%q:1\n%proc(\"just check\")",
        "%queue:1\n%proc(\"just check\")",
        "%q(1)\n%proc(\"just check\")",
        "%queue(capacity=1)\n%proc(\"just check\")",
    ] {
        let plan = plan_queue(prompt);
        let (capacity, priority, weight, weight_explicit) = proc_fields(&plan);
        assert_eq!(capacity, Some(1), "{prompt}");
        assert_eq!(priority, None, "{prompt}");
        assert_eq!(weight, Some(0.0), "{prompt}");
        assert!(!weight_explicit, "{prompt}");
        assert!(
            plan.approval_preview[1]
                .contains("queue=(capacity=1, weight=0 implicit)"),
            "{:?}",
            plan.approval_preview
        );
    }

    let plan =
        plan_queue("%q(priority=20, weight=0.25)\n%proc(\"just check\")");
    let (capacity, priority, weight, weight_explicit) = proc_fields(&plan);
    assert_eq!(capacity, None);
    assert_eq!(priority, Some(20));
    assert_eq!(weight, Some(0.25));
    assert!(weight_explicit);
    assert!(
        plan.approval_preview[1].contains("queue=(priority=20, weight=0.25)")
    );

    let value = serde_json::to_value(&plan.units[0].payload).unwrap();
    assert_eq!(value["queue_weight"], serde_json::json!(0.25));
    assert_eq!(value["queue_weight_explicit"], serde_json::json!(true));
}

#[test]
fn typed_launch_proc_queue_changes_content_digest() {
    let plain = plan_queue("%proc(\"just check\")");
    let queued = plan_queue("%q:1\n%proc(\"just check\")");
    let weighted = plan_queue("%q(1, weight=0.5)\n%proc(\"just check\")");

    assert_ne!(plain.content_digest, queued.content_digest);
    assert_ne!(queued.content_digest, weighted.content_digest);
}

#[test]
fn typed_launch_composes_disjoint_queue_and_fanout() {
    let plan = plan_typed_launch_units_with_flags(
        "%q:1 %queue(priority=10)\nFirst\n---\n%q(p=1, w=.25)\nSecond",
        Some("multi_prompt"),
        Some("sase"),
        &[],
    )
    .unwrap();
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.authored_queue_capacity(), Some(1));
            assert_eq!(agent.wait_priority, Some(10));
            assert_eq!(agent.prompt, "First");
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
    match &plan.units[1].payload {
        LaunchUnitPayloadWire::Agent(agent) => {
            assert_eq!(agent.authored_queue_capacity(), None);
            assert_eq!(agent.wait_priority, Some(1));
            assert_eq!(agent.queue_weight, Some(0.25));
            assert!(agent.queue_weight_explicit);
            assert_eq!(agent.prompt, "Second");
        }
        other => panic!("expected agent payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_parses_tab_and_reemits_after_hide() {
    let plan = plan_typed_launch_units(
        "%tab:Blog\n%hide\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    let agent = match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => agent,
        other => panic!("expected agent payload, got {other:?}"),
    };
    assert_eq!(agent.agent_tab.as_deref(), Some("blog"));
    assert_eq!(agent.prompt, "Do work");
    assert!(!agent.prompt.contains("%tab"));
    let rebuilt = agent_unit_dispatch_prompt(agent);
    let hide = rebuilt.find("%hide").expect("rebuilt hides");
    let tab = rebuilt.find("%tab:blog").expect("rebuilt tabs");
    assert!(hide < tab, "{rebuilt}");
}

#[test]
fn typed_launch_tab_paren_form_and_main_store_absent() {
    let plan = plan_typed_launch_units(
        "%tab(blog)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    let agent = match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => agent,
        other => panic!("expected agent payload, got {other:?}"),
    };
    assert_eq!(agent.agent_tab.as_deref(), Some("blog"));

    let main = plan_typed_launch_units(
        "%tab:main\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    let agent = match &main.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => agent,
        other => panic!("expected agent payload, got {other:?}"),
    };
    assert_eq!(agent.agent_tab, None);
    let rebuilt = agent_unit_dispatch_prompt(agent);
    assert!(!rebuilt.contains("%tab"), "{rebuilt}");
}

#[test]
fn typed_launch_rejects_duplicate_tab() {
    let err = plan_typed_launch_units(
        "%tab:a\n%tab:b\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    match err {
        AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
            assert!(diagnostics
                .iter()
                .any(|diagnostic| diagnostic.code == "duplicate-tab"));
        }
        other => panic!("expected typed launch diagnostic, got {other:?}"),
    }
}

#[test]
fn typed_launch_rejects_invalid_tab_values() {
    for prompt in [
        "%tab\nDo work",
        "%tab:\nDo work",
        "%tab:local\nDo work",
        "%tab:all\nDo work",
        "%tab(has space)\nDo work",
        "%tab:-blog\nDo work",
        "%tab:blog, extra\nDo work",
        "%tab(name=blog)\nDo work",
        "%tab+\nDo work",
    ] {
        let err = plan_typed_launch_units(prompt, Some("auto"), Some("sase"))
            .unwrap_err();
        match err {
            AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
                assert!(
                    diagnostics
                        .iter()
                        .any(|diagnostic| diagnostic.code == "invalid-tab"),
                    "expected invalid-tab for {prompt:?}"
                );
            }
            other => {
                panic!("expected typed launch diagnostic, got {other:?}")
            }
        }
    }
    let local = plan_typed_launch_units(
        "%tab:local\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    assert!(local.to_string().contains("derived"), "{local}");
    let all = plan_typed_launch_units(
        "%tab:all\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    assert!(all.to_string().contains('o'), "{all}");
}

#[test]
fn typed_launch_accepts_closed_auto_spellings() {
    for (prompt, enabled, mode) in [
        ("%auto\nDo work", true, Some("plan")),
        ("%a\nDo work", true, Some("plan")),
        ("%auto+\nDo work", true, Some("plan")),
        ("%auto:true\nDo work", true, Some("plan")),
        ("%auto:plan\nDo work", true, Some("plan")),
        ("%auto:tale\nDo work", true, Some("tale")),
        ("%auto:epic\nDo work", true, Some("epic")),
        ("%a:tale\nDo work", true, Some("tale")),
        ("%auto:manual\nDo work", false, None),
        ("%auto:off\nDo work", false, None),
    ] {
        let plan = plan_typed_launch_units(prompt, Some("auto"), Some("sase"))
            .unwrap();
        match &plan.units[0].payload {
            LaunchUnitPayloadWire::Agent(agent) => {
                assert_eq!(agent.auto_enabled, enabled, "{prompt:?}");
                assert_eq!(agent.auto_mode.as_deref(), mode, "{prompt:?}");
            }
            other => panic!("expected agent payload, got {other:?}"),
        }
    }
}

#[test]
fn typed_launch_rejects_open_auto_spellings_with_invalid_auto() {
    for prompt in [
        "%auto(plan=ask)\nDo work",
        "%a(epic=ask)\nDo work",
        "%auto(plan, epic)\nDo work",
        "%auto(sudo=approve)\nDo work",
        "%auto()\nDo work",
        "%auto(tale)\nDo work",
        "%auto(\nDo work",
        "%auto:foo\nDo work",
        "%auto:first\nDo work",
        "%auto:epic_plan\nDo work",
        "%auto:offload\nDo work",
        "%auto:`foo`\nDo work",
        "%auto:x(plan=ask)\nDo work",
    ] {
        let err = plan_typed_launch_units(prompt, Some("auto"), Some("sase"))
            .unwrap_err();
        match err {
            AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
                assert!(
                    diagnostics
                        .iter()
                        .any(|diagnostic| diagnostic.code == "invalid-auto"),
                    "expected invalid-auto for {prompt:?}"
                );
            }
            other => {
                panic!("expected typed launch diagnostic, got {other:?}")
            }
        }
    }
}

#[test]
fn typed_launch_rejects_duplicate_auto() {
    for prompt in ["%auto\n%auto:tale\nDo work", "%auto\n%auto:off\nDo work"] {
        let err = plan_typed_launch_units(prompt, Some("auto"), Some("sase"))
            .unwrap_err();
        match err {
            AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
                assert!(
                    diagnostics
                        .iter()
                        .any(|diagnostic| diagnostic.code == "duplicate-auto"),
                    "expected duplicate-auto for {prompt:?}"
                );
            }
            other => {
                panic!("expected typed launch diagnostic, got {other:?}")
            }
        }
    }
}

#[test]
fn typed_launch_manual_auto_renders_no_auto_token() {
    let plan = plan_typed_launch_units(
        "%auto:manual\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    let LaunchUnitPayloadWire::Agent(agent) = &plan.units[0].payload else {
        panic!("expected agent payload");
    };
    assert!(!agent.auto_enabled);
    assert_eq!(agent.auto_mode, None);
    assert_eq!(agent.prompt, "Do work");
    let rebuilt = agent_unit_dispatch_prompt(agent);
    assert!(!rebuilt.contains("%auto"), "{rebuilt}");
}

#[test]
fn typed_launch_rejects_tab_on_proc_with_specific_code() {
    let err = plan_typed_launch_units(
        "%tab:blog\n%proc(\"just check\")",
        Some("auto"),
        Some("sase"),
    )
    .unwrap_err();
    match err {
        AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
            assert!(
                diagnostics
                    .iter()
                    .any(|diagnostic| diagnostic.code == "tab-on-proc"),
                "{diagnostics:?}"
            );
            assert!(
                diagnostics.iter().all(|diagnostic| diagnostic.code
                    != "proc-residual-prompt"),
                "{diagnostics:?}"
            );
        }
        other => panic!("expected typed launch diagnostic, got {other:?}"),
    }
}

#[test]
fn typed_launch_keeps_fenced_tab_inert() {
    let plan = plan_typed_launch_units(
        "```text\n%tab:blog\n```\n%id:reviewer\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    let agent = match &plan.units[0].payload {
        LaunchUnitPayloadWire::Agent(agent) => agent,
        other => panic!("expected agent payload, got {other:?}"),
    };
    assert_eq!(agent.agent_tab, None);
    assert!(agent.prompt.contains("%tab:blog"));
}

#[test]
fn typed_launch_rejects_clan_tab_mismatch() {
    let err = plan_typed_launch_units(
        "%id:lead\n%clan(research)\n%tab:sase\nLead\n---\n%id(worker, clan=research)\n%tab:blog\nJoin",
        Some("multi_prompt"),
        Some("sase"),
    )
    .unwrap_err();
    match err {
        AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
            assert!(
                diagnostics
                    .iter()
                    .any(|diagnostic| diagnostic.code == "tab-mismatch"),
                "{diagnostics:?}"
            );
        }
        other => panic!("expected typed launch diagnostic, got {other:?}"),
    }

    let agreeing = plan_typed_launch_units(
        "%id:lead\n%clan(research)\n%tab:sase\nLead\n---\n%id(worker, clan=research)\n%tab:sase\nJoin",
        Some("multi_prompt"),
        Some("sase"),
    )
    .unwrap();
    for unit in &agreeing.units {
        let agent = match &unit.payload {
            LaunchUnitPayloadWire::Agent(agent) => agent,
            other => panic!("expected agent payload, got {other:?}"),
        };
        assert_eq!(agent.agent_tab.as_deref(), Some("sase"));
    }

    let inheriting = plan_typed_launch_units(
        "%id:lead\n%clan(research)\n%tab:sase\nLead\n---\n%id(worker, clan=research)\nJoin",
        Some("multi_prompt"),
        Some("sase"),
    )
    .unwrap();
    assert_eq!(inheriting.units.len(), 2);
}

#[test]
fn typed_launch_fanout_branches_may_use_different_tabs() {
    let plan = plan_typed_launch_units(
        "%{%tab:sase Write docs | %tab:blog Fix bug}",
        Some("alternatives"),
        Some("sase"),
    )
    .unwrap();
    assert_eq!(plan.units.len(), 2);
    let tabs: Vec<Option<&str>> = plan
        .units
        .iter()
        .map(|unit| match &unit.payload {
            LaunchUnitPayloadWire::Agent(agent) => agent.agent_tab.as_deref(),
            other => panic!("expected agent payload, got {other:?}"),
        })
        .collect();
    assert!(tabs.contains(&Some("sase")), "{tabs:?}");
    assert!(tabs.contains(&Some("blog")), "{tabs:?}");
}

#[test]
fn typed_launch_tab_changes_content_digest() {
    let plain =
        plan_typed_launch_units("Do work", Some("auto"), Some("sase")).unwrap();
    let tabbed = plan_typed_launch_units(
        "%tab:blog\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    let retabbed = plan_typed_launch_units(
        "%tab(blog)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    assert_ne!(plain.content_digest, tabbed.content_digest);
    assert_eq!(tabbed.content_digest, retabbed.content_digest);
}

fn typed_wait_target_err(prompt: &str) -> Vec<String> {
    match plan_typed_launch_units(prompt, Some("auto"), Some("sase")) {
        Err(AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics }) => {
            diagnostics
                .into_iter()
                .map(|diagnostic| diagnostic.code)
                .collect()
        }
        other => panic!("expected typed launch diagnostic, got {other:?}"),
    }
}

fn agent_unit(plan: &LaunchPlanWire, index: usize) -> &AgentUnitWire {
    match &plan.units[index].payload {
        LaunchUnitPayloadWire::Agent(agent) => agent,
        other => panic!("expected agent payload, got {other:?}"),
    }
}

#[test]
fn typed_launch_wait_target_turn_skips_epic_follow() {
    let plan = plan_typed_launch_units(
        "%wait(planner, target=turn)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    assert!(plan.units[0].waits.is_empty());
    assert!(plan.units[0].wait_for_epics_of.is_empty());
    let prompt = &agent_unit(&plan, 0).prompt;
    assert!(prompt.contains("%wait(planner, target=turn)"), "{prompt:?}");
    let rebuilt = agent_unit_dispatch_prompt(agent_unit(&plan, 0));
    assert!(rebuilt.contains("%wait(planner, target=turn)"), "{rebuilt}");
}

#[test]
fn typed_launch_forwards_explicit_session_target_on_external_member() {
    let plan = plan_typed_launch_units(
        "%wait(16h--plan, target=session)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    assert!(plan.units[0].waits.is_empty());
    assert!(plan.units[0].wait_for_epics_of.is_empty());
    let prompt = &agent_unit(&plan, 0).prompt;
    assert!(
        prompt.contains("%wait(16h--plan, target=session)"),
        "{prompt:?}"
    );
}

#[test]
fn typed_launch_forwards_wait_with_bead_and_turn_target() {
    let plan = plan_typed_launch_units(
        "%wait(a, bead=sase-1, target=turn)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    assert!(plan.units[0].waits.is_empty());
    assert!(plan.units[0].wait_for_epics_of.is_empty());
    let prompt = &agent_unit(&plan, 0).prompt;
    assert!(
        prompt.contains("%wait(a, bead=sase-1, target=turn)"),
        "{prompt:?}"
    );
}

#[test]
fn typed_launch_rejects_wait_target_mixed_with_unit_key() {
    let codes =
        typed_wait_target_err("%wait(unit=unit-1, a, target=turn)\nDo work");
    assert!(
        codes
            .iter()
            .any(|code| code == "wait-target-typed-mixed-keys"),
        "{codes:?}"
    );
}

#[test]
fn typed_launch_rejects_turn_target_on_planned_sibling_unit() {
    let err = plan_typed_launch_units(
        "%id:alpha\nDo work A\n---\n%wait(alpha, target=turn)\nDo work B",
        Some("multi_prompt"),
        Some("sase"),
    )
    .unwrap_err();
    match err {
        AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics } => {
            let codes: Vec<_> = diagnostics
                .iter()
                .map(|diagnostic| diagnostic.code.as_str())
                .collect();
            assert!(
                codes.contains(&"wait-target-turn-planned-unit"),
                "{codes:?}"
            );
        }
        other => panic!("expected typed launch diagnostic, got {other:?}"),
    }
}

#[test]
fn typed_launch_session_target_on_planned_sibling_keeps_logical_wait() {
    let plan = plan_typed_launch_units(
        "%id:alpha\nDo work A\n---\n%wait(alpha, target=session)\nDo work B",
        Some("multi_prompt"),
        Some("sase"),
    )
    .unwrap();
    assert_eq!(
        plan.units[1].waits,
        vec![WaitTargetWire::Logical {
            logical_id: "unit-1".to_string(),
            source: Some("%wait(alpha, target=session)".to_string())
        }]
    );
    assert_eq!(agent_unit(&plan, 1).prompt, "Do work B");
}

#[test]
fn typed_launch_omitted_wait_target_keeps_stable_content_digest() {
    let plan = plan_typed_launch_units(
        "%wait(planner)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    assert_eq!(agent_unit(&plan, 0).prompt, "Do work");
    assert_eq!(
        plan.units[0].waits,
        vec![WaitTargetWire::Agent {
            name: "planner".to_string()
        }]
    );
    assert_eq!(
        plan.content_digest,
        "c9206f0a040b1be6be528f952f323e56397adecca8bab709b398bf444e83f677"
    );
}

#[test]
fn typed_launch_wait_target_session_on_proc_is_noop() {
    let plan = plan_typed_launch_units(
        "%proc(\"echo hi\")\n%wait(planner, target=session)",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    match &plan.units[0].payload {
        LaunchUnitPayloadWire::Proc(_) => {}
        other => panic!("expected proc payload, got {other:?}"),
    }
    assert!(plan.diagnostics.iter().all(|diagnostic| {
        diagnostic.code != "wait-target-turn-typed-unsupported"
    }));
}

#[test]
fn typed_launch_rejects_turn_target_on_proc() {
    let codes = typed_wait_target_err(
        "%proc(\"echo hi\")\n%wait(planner, target=turn)",
    );
    assert!(
        codes
            .iter()
            .any(|code| code == "wait-target-turn-typed-unsupported"),
        "{codes:?}"
    );
}

#[test]
fn typed_launch_rejects_turn_target_on_if() {
    let codes = typed_wait_target_err(
        "%if::\n\n```bash\ntrue\n```\n%wait(planner, target=turn)\nDo work",
    );
    assert!(
        codes
            .iter()
            .any(|code| code == "wait-target-turn-typed-unsupported"),
        "{codes:?}"
    );
}

#[test]
fn typed_launch_rejects_wait_target_without_agent() {
    let codes = typed_wait_target_err("%wait(target=turn)\nDo work");
    assert!(
        codes.iter().any(|code| code == "wait-target-without-agent"),
        "{codes:?}"
    );
}

#[test]
fn typed_launch_rejects_wait_target_on_tribe() {
    let codes = typed_wait_target_err("%wait(@review, target=turn)\nDo work");
    assert!(
        codes.iter().any(|code| code == "wait-target-turn-tribe"),
        "{codes:?}"
    );
}

fn role_diagnostics(prompt: &str) -> Vec<LaunchPlanDiagnosticWire> {
    match plan_typed_launch_units(prompt, Some("auto"), Some("sase")) {
        Err(AgentLaunchFanoutPlanError::TypedLaunchPlan { diagnostics }) => {
            diagnostics
        }
        other => panic!("expected typed launch diagnostics, got {other:?}"),
    }
}

#[test]
fn typed_launch_keeps_one_role_through_dispatch() {
    for prompt in [
        "%role:planner\nDo work",
        "%role(planner)\nDo work",
        "%role:planner\n%role(planner)\nDo work",
    ] {
        let plan = plan_typed_launch_units(prompt, Some("auto"), Some("sase"))
            .unwrap();
        let LaunchUnitPayloadWire::Agent(agent) = &plan.units[0].payload else {
            panic!("expected agent payload");
        };
        assert_eq!(agent.agent_role.as_deref(), Some("planner"), "{prompt}");
        assert_eq!(agent.prompt, "Do work");
        let rebuilt = agent_unit_dispatch_prompt(agent);
        assert_eq!(rebuilt.matches("%role:planner").count(), 1, "{rebuilt}");
    }
}

#[test]
fn typed_launch_rejects_two_different_roles() {
    let diagnostics = role_diagnostics("%role:planner\n%role:worker\nDo work");
    assert_eq!(diagnostics.len(), 1);
    assert_eq!(diagnostics[0].code, "conflicting-role");
    assert!(diagnostics[0].message.contains("%role:planner"));
    assert!(diagnostics[0].message.contains("%role:worker"));
}

#[test]
fn typed_launch_rejects_malformed_roles() {
    for prompt in [
        "%role\nDo work",
        "%role+\nDo work",
        "%role:Planner\nDo work",
        "%role:2nd\nDo work",
        "%role(planner, worker)\nDo work",
        "%role(name=planner)\nDo work",
    ] {
        let diagnostics = role_diagnostics(prompt);
        assert!(
            diagnostics.iter().any(|item| item.code == "invalid-role"),
            "{prompt}: {diagnostics:?}"
        );
    }
}

#[test]
fn typed_launch_refuses_a_role_on_a_proc() {
    let diagnostics = role_diagnostics("%role:worker\n%proc(\"just check\")");
    assert!(diagnostics.iter().any(|item| {
        item.code == "agent-directive-on-proc" && item.message.contains("%role")
    }));
}

#[test]
fn typed_launch_keeps_role_lines_apart_and_rebuilds_them() {
    let plan = plan_typed_launch_units(
        "%q:10 %q(20, role=worker)\n%q(p=5, w=2, role=worker)\nDo work",
        Some("auto"),
        Some("sase"),
    )
    .unwrap();
    let LaunchUnitPayloadWire::Agent(agent) = &plan.units[0].payload else {
        panic!("expected agent payload");
    };
    assert_eq!(agent.queue_capacity, Some(10));
    assert_eq!((agent.wait_priority, agent.queue_weight), (None, None));
    assert_eq!(
        serde_json::to_value(&agent.queue_roles).unwrap(),
        serde_json::json!({
            "worker": {"queue_capacity": 20, "priority": 5, "weight": 2.0}
        })
    );
    assert_eq!(agent.prompt, "Do work");
    let rebuilt = agent_unit_dispatch_prompt(agent);
    for line in [
        "%queue(capacity=10)",
        "%queue(capacity=20, priority=5, weight=2, role=worker)",
    ] {
        assert!(rebuilt.lines().any(|item| item == line), "{rebuilt}");
    }
}

#[test]
fn typed_launch_refuses_a_role_line_on_a_proc() {
    let diagnostics =
        role_diagnostics("%q(5, role=worker)\n%proc(\"just check\")");
    assert!(
        diagnostics.iter().any(|item| {
            item.code == "agent-directive-on-proc"
                && item.message.contains("%queue(role=...)")
        }),
        "{diagnostics:?}"
    );
}

#[test]
fn typed_launch_keeps_one_urgency_level_through_dispatch() {
    for prompt in [
        "%u:2\nDo work",
        "%urgency(2)\nDo work",
        "%u:2 %urgency:2\nDo work",
    ] {
        let plan = plan_typed_launch_units(prompt, Some("auto"), Some("sase"))
            .unwrap();
        let agent = agent_unit(&plan, 0);
        assert_eq!(agent.urgency_level, Some(2), "{prompt}");
        assert_eq!(agent.prompt, "Do work");
        let rebuilt = agent_unit_dispatch_prompt(agent);
        assert_eq!(rebuilt.matches("%urgency:2").count(), 1, "{rebuilt}");
    }
    let plan = plan_typed_launch_units("%u:0 Go", Some("auto"), Some("sase"));
    assert_eq!(agent_unit(&plan.unwrap(), 0).urgency_level, Some(0));
    // A record without a level looks as it did before levels existed.
    let plan = plan_typed_launch_units("Go", Some("auto"), Some("sase"));
    let wire = serde_json::to_value(agent_unit(&plan.unwrap(), 0)).unwrap();
    assert!(wire.get("urgency_level").is_none());
}

#[test]
fn typed_launch_refuses_bad_urgency_levels() {
    let diagnostics = role_diagnostics("%u:2 %u:4\nDo work");
    assert_eq!(diagnostics[0].code, "conflicting-urgency");
    assert!(diagnostics[0].message.contains("%u:2 and %u:4"));
    for prompt in [
        "%u\nDo work",
        "%u+\nDo work",
        "%u:high\nDo work",
        "%u:-1\nDo work",
        "%u(1.5)\nDo work",
        "%u(+2)\nDo work",
        "%u(1, 2)\nDo work",
        "%u(level=2)\nDo work",
        "%u:99999999999\nDo work",
    ] {
        let diagnostics = role_diagnostics(prompt);
        assert!(
            diagnostics
                .iter()
                .any(|item| item.code == "invalid-urgency"),
            "{prompt}: {diagnostics:?}"
        );
    }
    let diagnostics = role_diagnostics("%u:2\n%proc(\"just check\")");
    assert!(
        diagnostics.iter().any(|item| {
            item.code == "agent-directive-on-proc"
                && item.message.contains("%urgency")
        }),
        "{diagnostics:?}"
    );
}
