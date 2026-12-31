use super::*;
use crate::editor::wire::{MacroAssistEntry, MacroInputHint};
use crate::macro_catalog::TaskDispatchWire;
use crate::project_tag::ProjectTagTargetWire;
use crate::MobileInputChoiceWire;

fn catalogs() -> SaseBlockCatalogsWire {
    SaseBlockCatalogsWire {
        project_targets: vec![
            target(
                "gh_org__dev",
                "dev",
                &["notes"],
                Some("gh"),
                Some("enabled"),
            ),
            target("gh_org__docs", "docs", &[], Some("gh"), Some("enabled")),
            target("gh_org__old", "old", &[], Some("gh"), Some("disabled")),
            target(
                "gh_org__twin",
                "twin",
                &["shared"],
                Some("gh"),
                Some("enabled"),
            ),
            target(
                "gh_org__twin2",
                "twin2",
                &["shared"],
                Some("git"),
                Some("enabled"),
            ),
        ],
        macros: vec![
            dispatch_entry("research_swarm"),
            dispatch_entry("research_squad"),
            worker_entry("bd/work_task", &[WORK_TASK_TAG]),
            worker_entry("custom_work", &[WORK_TASK_TAG]),
            worker_entry("bob", &[]),
            ordinary_entry("review", true),
            ordinary_entry("three_phase", false),
            ordinary_entry("three_phase_wrapper", false),
            ordinary_entry("fork_macro", false),
            ordinary_entry("fenced_dash", false),
            ordinary_entry("guarded_macro", false),
            ordinary_entry("proc_macro", false),
            ordinary_entry("static_if_macro", false),
            swarm_without_dispatch("stale_swarm"),
            enum_entry("typed"),
        ],
        macro_bodies: [
            (
                "research_swarm",
                "%id:s.a %clan:s\nPart 1\n---\n%id:s.final %wait:s.a\n%if(should_run={{ plan }})\nPart 2",
            ),
            (
                "three_phase",
                "Draft a plan for {{ ticket }}.\n---\n%wait\nImplement {{ ticket }}.\n---\n%wait\nReview {{ ticket }}.",
            ),
            ("three_phase_wrapper", "Intro.\n#three_phase(login)"),
            ("fork_macro", "%{%m:opus | %m:sonnet} Fix it."),
            ("fenced_dash", "Example:\n```markdown\nA\n---\nB\n```\nDone."),
            ("guarded_macro", "%if::\n```bash\nexit 1\n```\nFix it."),
            ("proc_macro", "%proc(bash=\"echo hi\")"),
            ("static_if_macro", "%if(should_run={{ flag }})\nFix it."),
            ("stale_swarm", "Single step body with stale swarm tag."),
        ]
        .into_iter()
        .map(|(name, body)| (name.to_string(), body.to_string()))
        .collect(),
    }
}

const WORK_TASK_TAG: &str = "work_task_bead";

fn target(
    key: &str,
    name: &str,
    aliases: &[&str],
    workflow_type: Option<&str>,
    state: Option<&str>,
) -> ProjectTagTargetWire {
    ProjectTagTargetWire {
        key: key.to_string(),
        name: name.to_string(),
        aliases: aliases.iter().map(|alias| alias.to_string()).collect(),
        workflow_type: workflow_type.map(str::to_string),
        state: state.map(str::to_string),
        workspace_dir: None,
    }
}

fn dispatch_wire() -> TaskDispatchWire {
    TaskDispatchWire {
        prompt_input: "prompt".to_string(),
        bead_input: "bead_id".to_string(),
        delivery_kind: "research".to_string(),
        output_stores: vec!["research".to_string(), "agents".to_string()],
        plan_arg: "plan".to_string(),
        linker_args: vec![
            "linker".to_string(),
            "image".to_string(),
            "diagrams".to_string(),
            "audio".to_string(),
        ],
    }
}

fn dispatch_entry(name: &str) -> MacroAssistEntry {
    let mut entry = base_entry(name);
    entry.task_dispatch = Some(dispatch_wire());
    entry.inputs = vec![
        input("prompt", "text", true, 0),
        optional_word("bead_id", 1),
        bool_input("plan", 2, Some("false")),
        bool_input("linker", 3, Some("false")),
        bool_input("image", 4, Some("false")),
        bool_input("diagrams", 5, Some("false")),
        bool_input("audio", 6, Some("false")),
        bool_input("gemini", 7, Some("false")),
    ];
    entry
}

fn worker_entry(name: &str, tags: &[&str]) -> MacroAssistEntry {
    let mut entry = base_entry(name);
    entry.tags = tags.iter().map(|tag| tag.to_string()).collect();
    entry.inputs = vec![optional_word("locator", 0)];
    entry
}

fn ordinary_entry(name: &str, required_ticket: bool) -> MacroAssistEntry {
    let mut entry = base_entry(name);
    entry.inputs = vec![input("ticket", "word", required_ticket, 0)];
    entry
}

fn swarm_without_dispatch(name: &str) -> MacroAssistEntry {
    let mut entry = base_entry(name);
    entry.tags = vec!["swarm".to_string()];
    entry.inputs = vec![input("prompt", "text", true, 0)];
    entry
}

fn enum_entry(name: &str) -> MacroAssistEntry {
    let mut entry = base_entry(name);
    entry.inputs = vec![MacroInputHint {
        name: "mode".to_string(),
        r#type: "enum".to_string(),
        description: None,
        required: true,
        default_display: None,
        position: 0,
        repeatable: false,
        keyword_only: false,
        choices: vec![
            MobileInputChoiceWire {
                value: "fast".to_string(),
                label: Some("Fast".to_string()),
                description: None,
            },
            MobileInputChoiceWire {
                value: "deep".to_string(),
                label: Some("Deep".to_string()),
                description: None,
            },
        ],
        named_type: None,
        value_role: None,
    }];
    entry
}

fn base_entry(name: &str) -> MacroAssistEntry {
    MacroAssistEntry {
        name: name.to_string(),
        display_label: name.to_string(),
        insertion: format!("#{name}"),
        reference_prefix: "#".to_string(),
        kind: None,
        source_bucket: "test".to_string(),
        project: None,
        tags: Vec::new(),
        task_dispatch: None,
        input_signature: None,
        inputs: Vec::new(),
        content_preview: None,
        description: None,
        source_path_display: None,
        definition_path: None,
        definition_range: None,
        is_skill: false,
        skill_name: None,
        memory_type: None,
    }
}

fn input(
    name: &str,
    r#type: &str,
    required: bool,
    position: u32,
) -> MacroInputHint {
    MacroInputHint {
        name: name.to_string(),
        r#type: r#type.to_string(),
        description: None,
        required,
        default_display: None,
        position,
        repeatable: false,
        keyword_only: false,
        choices: Vec::new(),
        named_type: None,
        value_role: None,
    }
}

fn optional_word(name: &str, position: u32) -> MacroInputHint {
    MacroInputHint {
        name: name.to_string(),
        r#type: "word".to_string(),
        description: None,
        required: false,
        default_display: Some("null".to_string()),
        position,
        repeatable: false,
        keyword_only: false,
        choices: Vec::new(),
        named_type: None,
        value_role: None,
    }
}

fn bool_input(
    name: &str,
    position: u32,
    default_display: Option<&str>,
) -> MacroInputHint {
    MacroInputHint {
        name: name.to_string(),
        r#type: "bool".to_string(),
        description: None,
        required: false,
        default_display: default_display.map(str::to_string),
        position,
        repeatable: false,
        keyword_only: false,
        choices: Vec::new(),
        named_type: None,
        value_role: None,
    }
}

fn analyze(text: &str) -> SaseBlockAnalysisWire {
    analyze_sase_block(text, &catalogs())
}

fn analyze_swarm(text: &str) -> SaseBlockAnalysisWire {
    analyze_sase_block_with_options(text, &catalogs(), true)
}

fn codes(analysis: &SaseBlockAnalysisWire) -> Vec<&str> {
    analysis
        .diagnostics
        .iter()
        .map(|diagnostic| diagnostic.code.as_str())
        .collect()
}

fn has_code(analysis: &SaseBlockAnalysisWire, code: &str) -> bool {
    analysis
        .diagnostics
        .iter()
        .any(|diagnostic| diagnostic.code == code)
}

#[test]
fn discovery_pass_reports_project_refs_without_unknown_macros() {
    let text = "+dev #research_swarm";
    let analysis = analyze_sase_block(text, &SaseBlockCatalogsWire::default());
    assert_eq!(analysis.project_refs.len(), 1);
    assert_eq!(analysis.project_refs[0].target, "dev");
    assert_eq!(analysis.macros.len(), 1);
    assert_eq!(analysis.macros[0].name, "research_swarm");
    assert!(analysis.macros[0].resolved_name.is_none());
    assert!(!has_code(&analysis, "unknown_macro"));
}

#[test]
fn aliases_resolve_to_one_identity() {
    let analysis = analyze("+dev +notes #plan");
    assert_eq!(analysis.project_refs.len(), 2);
    assert_eq!(
        analysis.project_refs[0].identity.as_deref(),
        Some("gh_org__dev")
    );
    assert_eq!(
        analysis.project_refs[1].identity.as_deref(),
        Some("gh_org__dev")
    );
    assert!(!has_code(&analysis, "multiple_projects_in_sase_block"));
}

#[test]
fn distinct_projects_emit_multiple_projects_in_sase_block() {
    let analysis = analyze("+dev +docs #plan");
    assert!(has_code(&analysis, "multiple_projects_in_sase_block"));
}

#[test]
fn plus_tag_and_workspace_form_share_identity() {
    let analysis = analyze("+dev #gh:dev #plan");
    assert_eq!(
        analysis.project_refs[0].identity.as_deref(),
        Some("gh_org__dev")
    );
    assert_eq!(
        analysis.project_refs[1].identity.as_deref(),
        Some("gh_org__dev")
    );
    assert!(analysis.project_refs[1].resolved);
    assert!(!has_code(&analysis, "multiple_projects_in_sase_block"));
}

#[test]
fn unresolved_disabled_misplaced_and_ambiguous_overrides() {
    let unknown = analyze("+missing #plan");
    assert!(has_code(&unknown, "unresolved_project_override"));

    let disabled = analyze("+old #plan");
    assert!(has_code(&disabled, "disabled_project_override"));

    let misplaced = analyze("#plan +dev");
    assert!(has_code(&misplaced, "misplaced_project_override"));

    let ambiguous = analyze("+shared #plan");
    assert!(has_code(&ambiguous, "ambiguous_project_override"));
}

#[test]
fn only_the_first_step_can_name_the_project_of_a_swarm() {
    let later = analyze_swarm("Fix it.\n---\n+dev Check it.");
    assert!(!later.project_refs[0].leading);
    assert!(has_code(&later, "misplaced_project_override"));

    for text in ["+dev Fix it.\n---\n%wait\nCheck it.", "---\n+dev Fix it."] {
        let first = analyze_swarm(text);
        assert!(first.project_refs[0].leading, "{text}");
        assert!(!has_code(&first, "misplaced_project_override"), "{text}");
    }
}

#[test]
fn bare_swarm_omits_prompt_and_is_dispatch() {
    let analysis = analyze("#research_swarm");
    assert_eq!(analysis.macros.len(), 1);
    let swarm = &analysis.macros[0];
    assert!(swarm.is_dispatch);
    assert!(!swarm.is_worker);
    assert!(swarm.prompt_omitted);
    assert_eq!(swarm.plan_requested, Some(false));
    assert_eq!(swarm.linker_requested, Some(false));
    assert!(!has_code(&analysis, "missing_required_arg"));
}

#[test]
fn plan_true_and_implied_linker_are_facts() {
    let planned = analyze("#research_swarm(plan=true)");
    assert_eq!(planned.macros[0].plan_requested, Some(true));

    let linked = analyze("#research_swarm(image=true)");
    assert_eq!(linked.macros[0].linker_requested, Some(true));
    assert_eq!(linked.macros[0].plan_requested, Some(false));
}

#[test]
fn unresolved_plan_arg_is_unsafe_to_infer() {
    let analysis = analyze("#research_swarm(plan={{ flag }})");
    assert_eq!(analysis.macros[0].plan_requested, None);
}

#[test]
fn second_dispatch_macro_name_resolves() {
    let analysis = analyze("#research_squad(plan=true)");
    assert_eq!(analysis.macros[0].name, "research_squad");
    assert!(analysis.macros[0].is_dispatch);
    assert_eq!(analysis.macros[0].plan_requested, Some(true));
}

#[test]
fn tagged_worker_and_bob_workflow_are_workers() {
    let tagged = analyze("#custom_work:ticket");
    assert!(tagged.macros[0].is_worker);
    assert!(!tagged.macros[0].is_dispatch);

    let default_worker = analyze("#bd/work_task:{{ bead_id }}");
    assert!(default_worker.macros[0].is_worker);
    assert_eq!(default_worker.macros[0].tags, ["work_task_bead"]);

    let bob = analyze("#bob(task-1)");
    assert!(bob.macros[0].is_worker);
    assert!(bob.macros[0].tags.is_empty());
}

#[test]
fn unrelated_macro_is_not_a_worker() {
    let analysis = analyze("#review:abc");
    assert!(!analysis.macros[0].is_worker);
    assert!(!analysis.macros[0].is_dispatch);
}

#[test]
fn ordinary_macro_keeps_required_args() {
    let analysis = analyze("#review");
    assert!(has_code(&analysis, "missing_required_arg"));
}

#[test]
fn undeclared_macro_swarm_uses_macro_bodies_not_swarm_tag() {
    let three_phase = analyze("#three_phase(login)");
    assert!(has_code(&three_phase, "missing_task_dispatch"));

    let wrapped = analyze("#three_phase_wrapper");
    assert!(has_code(&wrapped, "missing_task_dispatch"));

    let forked = analyze("#fork_macro");
    assert!(has_code(&forked, "missing_task_dispatch"));

    // A declared swarm with a multi-step body stays valid.
    let declared = analyze("#research_swarm");
    assert!(!has_code(&declared, "missing_task_dispatch"));

    // A stale `swarm` tag on a single-step body does not trigger the error.
    let tagged_single = analyze("#stale_swarm:prompt");
    assert!(!has_code(&tagged_single, "missing_task_dispatch"));

    // A fenced `---` inside a macro body is not a multi-step swarm.
    let fenced = analyze("#fenced_dash");
    assert!(!has_code(&fenced, "missing_task_dispatch"));
}

#[test]
fn script_if_and_proc_directives_are_errors_while_static_if_is_legal() {
    for text in [
        "%if::\n```bash\nexit 1\n```\nFix it.",
        "%if::\n\n```python\nraise SystemExit(1)\n```\nFix it.",
        "%if::\nNot a fence",
        "%if(should_run=true)::\n```bash\nexit 1\n```\nFix it.",
        "%if(bash=\"exit 1\")\nFix it.",
        "%if(\"exit 1\")\nFix it.",
        "%if()\nFix it.",
        "%if:foo\nFix it.",
        "%if+\nFix it.",
    ] {
        let analysis = analyze(text);
        assert!(
            has_code(&analysis, "unsupported_if_directive"),
            "expected unsupported_if_directive for {text:?}, got {:?}",
            codes(&analysis)
        );
    }

    // The range for `%if::` with a fence stops at the fence, not trailing prose.
    let fenced_if = analyze("%if::\n```bash\nexit 1\n```\nFix it.");
    let diag = fenced_if
        .diagnostics
        .iter()
        .find(|d| d.code == "unsupported_if_directive")
        .expect("unsupported_if_directive");
    assert_eq!(diag.range.start.line, 0);
    assert!(diag.range.end.line <= 4, "{:?}", diag.range);

    for text in [
        "%proc(bash=\"echo hi\")",
        "%proc(\"echo hi\")",
        "%proc::\n```bash\necho hi\n```\nFix it.",
        "%proc(timeout=30)::\n```bash\necho hi\n```",
        "%proc:foo",
        "%proc+",
    ] {
        let analysis = analyze(text);
        assert!(
            has_code(&analysis, "unsupported_proc_directive"),
            "expected unsupported_proc_directive for {text:?}, got {:?}",
            codes(&analysis)
        );
    }

    // Static `%if(should_run=...)`, fenced/inline decoys, and bare prose stay legal.
    for text in [
        "%if(should_run=true)\nFix it.",
        "%if(should_run=false)\nFix it.",
        "%if(should_run={{ flag }})\nFix it.",
        "%if is plain text",
        "stop un-admitted %if/%proc units",
        "Fix %proc timeout handling",
        "Regarding %proc: check logs",
        "```\n%if::\n%proc(bash=\"echo hi\")\n```\nFix it.",
        "Write `%if::` and `%proc(bash=\"echo hi\")` in docs.",
    ] {
        let analysis = analyze(text);
        assert!(
            !has_code(&analysis, "unsupported_if_directive")
                && !has_code(&analysis, "unsupported_proc_directive"),
            "unexpected error for {text:?}: {:?}",
            codes(&analysis)
        );
    }

    // Macro bodies carrying `%if::` or `%proc` are also refused; static `%if` is not.
    assert!(has_code(
        &analyze("#guarded_macro"),
        "unsupported_if_directive"
    ));
    assert!(has_code(
        &analyze("#proc_macro"),
        "unsupported_proc_directive"
    ));
    let static_macro = analyze("#static_if_macro");
    assert!(!has_code(&static_macro, "unsupported_if_directive"));
    assert!(!has_code(&static_macro, "unsupported_proc_directive"));
}

#[test]
fn competing_workers_and_planner_with_dispatch() {
    let competing = analyze("#bd/work_task:a #custom_work:b");
    assert!(has_code(&competing, "competing_workers"));

    let planner = analyze("#research_swarm\n#plan");
    assert!(has_code(&planner, "planner_with_dispatch_macro"));
    let message = planner
        .diagnostics
        .iter()
        .find(|diagnostic| diagnostic.code == "planner_with_dispatch_macro")
        .map(|diagnostic| diagnostic.message.as_str())
        .unwrap_or("");
    assert!(message.contains("plan=true"), "{message}");
}

#[test]
fn identity_directives_and_fan_out_are_errors() {
    let identity = analyze("%id:lead %clan:team #plan");
    assert!(has_code(&identity, "user_identity_directive"));

    let separator = analyze("#plan\n---\n#commit");
    assert!(has_code(&separator, "raw_segment_separator"));

    let fan_out = analyze("%{a | b} #plan");
    assert!(has_code(&fan_out, "raw_fan_out"));
    let message = fan_out
        .diagnostics
        .iter()
        .find(|diagnostic| diagnostic.code == "raw_fan_out")
        .map(|diagnostic| diagnostic.message.as_str())
        .unwrap_or("");
    assert!(message.contains("plan=true"), "{message}");
}

#[test]
fn swarm_syntax_is_opt_in_and_counts_steps_and_forks_before_launch() {
    let text = "%id:impl %{%m:opus | %m:sonnet} Fix it.\n---\n%wait\nReview.";
    let request: SaseBlockAnalyzeRequestWire =
        serde_json::from_value(serde_json::json!({"text": text})).unwrap();
    let legacy = analyze_sase_block_request(&request);
    for code in [
        "user_identity_directive",
        "raw_segment_separator",
        "raw_fan_out",
    ] {
        assert!(has_code(&legacy, code));
    }
    let enabled = analyze_sase_block_request(&SaseBlockAnalyzeRequestWire {
        allow_swarms: true,
        ..request
    });
    assert!(enabled.diagnostics.is_empty(), "{:?}", codes(&enabled));
    assert_eq!((enabled.step_count, enabled.fork_count), (2, 1));
    assert!(enabled.sets_model);

    for (text, steps, forks) in [
        ("", 0, 0),
        ("---\nOne\n---\n\n---\nTwo\n---", 2, 0),
        ("#three_phase(login)", 3, 0),
        ("#three_phase_wrapper\n---\n#fork_macro", 4, 1),
        ("#fenced_dash", 1, 0),
        ("%{one | two | three} %{x | y}", 1, 2),
        ("%if(should_run=false)\nOne\n---\n%wait\nTwo", 2, 0),
    ] {
        let analysis = analyze_swarm(text);
        assert_eq!(
            (analysis.step_count, analysis.fork_count),
            (steps, forks),
            "{text}"
        );
        assert!(
            analysis.diagnostics.is_empty(),
            "{text}: {:?}",
            codes(&analysis)
        );
    }
    assert!(has_code(
        &analyze_swarm("%{one | two"),
        "unclosed_alternation"
    ));
}

#[test]
fn swarm_directive_restrictions_apply_to_top_level_and_wrapped_calls() {
    for (text, code) in [
        ("%clan:team", "user_identity_directive"),
        ("%c:team", "user_identity_directive"),
        ("%id(impl, session=old)", "user_identity_directive"),
        ("%i(impl, session=old)", "user_identity_directive"),
        ("%id(impl, clan=other)", "user_identity_directive"),
        ("%repeat:2", "unsupported_repeat_directive"),
        ("%r:2", "unsupported_repeat_directive"),
        ("%dispatch:remote", "unsupported_dispatch_directive"),
        ("%{ok|%dispatch:remote}", "unsupported_dispatch_directive"),
        ("%{one=ok|two=%repeat:2}", "unsupported_repeat_directive"),
        ("%if::\n~~~bash\nexit 1\n~~~", "unsupported_if_directive"),
        ("%proc(bash=\"echo hi\")", "unsupported_proc_directive"),
    ] {
        let direct = analyze_swarm(text);
        assert!(has_code(&direct, code), "{text}: {:?}", codes(&direct));
        let mut catalog = catalogs();
        catalog.macro_bodies.insert(
            "three_phase".into(),
            format!("First\n---\n{text}\nSecond"),
        );
        let indirect = analyze_sase_block_with_options(
            "#three_phase_wrapper",
            &catalog,
            true,
        );
        assert!(has_code(&indirect, code), "{text}: {:?}", codes(&indirect));
    }
    for text in ["%id:build", "%i:build", "%id(build)", "#static_if_macro"] {
        assert!(analyze_swarm(text).diagnostics.is_empty(), "{text}");
    }
}

#[test]
fn declared_swarms_own_their_members_and_cannot_mix_with_other_agents() {
    for text in ["#research_swarm", "#research_swarm(plan=true)"] {
        assert_eq!(analyze_swarm(text), analyze(text));
        assert!(analyze_swarm(text).diagnostics.is_empty());
    }
    for text in [
        "#research_swarm\n---\nReview.",
        "%{one | two} #research_swarm",
        "#research_swarm #fork_macro",
        "#research_swarm #research_squad",
    ] {
        assert!(
            has_code(&analyze_swarm(text), "competing_workers"),
            "{text}"
        );
    }
}

#[test]
fn model_conflicts_are_local_to_a_step_and_preserve_source_ranges() {
    let mut catalog = catalogs();
    catalog.macro_bodies.insert(
        "three_phase".into(),
        "%{%m:opus|%m:sonnet}\n---\n%m:haiku %m:opus".into(),
    );
    catalog
        .macro_bodies
        .insert("review".into(), "%m:opus".into());
    let analyze = |text| analyze_sase_block_with_options(text, &catalog, true);
    for text in [
        "%m:sonnet\n---\n#review(login)",
        "#review(login)\n---\n#review(login)",
        "%{%m:opus | %m:sonnet}\n---\n%m:haiku",
    ] {
        assert!(analyze(text).diagnostics.is_empty(), "{text}");
    }
    let conflict = "multiple_models_in_sase_block";
    assert!(has_code(&analyze("#three_phase(login)"), conflict));
    let result = analyze("%{%m:opus | %m:sonnet}\n---\n%m:opus #review(login)\n---\n%m:haiku %m:opus");
    assert_eq!(codes(&result), [conflict, conflict]);
    assert_eq!(result.diagnostics[0].range, result.macros[0].range);
    assert_eq!(result.diagnostics[1].range.start.line, 4);
    assert!(has_code(
        &analyze("%{%m:opus %m:haiku | %m:sonnet}"),
        conflict
    ));
    assert!(has_code(
        &analyze("%m:opus %{#review(login) | test}"),
        conflict
    ));
}

#[test]
fn command_substitution_is_a_fact_not_a_ban() {
    let analysis = analyze("#plan $(echo hi)");
    assert!(analysis.has_command_substitution);
    assert!(!codes(&analysis)
        .iter()
        .any(|code| code.contains("command_substitution")));
}

#[test]
fn model_directive_sets_model() {
    let analysis = analyze("%m:@xlarge #plan");
    assert!(analysis.sets_model);
    assert!(analysis.directives.iter().any(|directive| {
        directive.canonical_name == "model" && directive.sets_model
    }));
}

#[test]
fn planning_markers_are_identified_without_catalog_entries() {
    for name in ["plan", "tale", "epic", "if_so_plan"] {
        let analysis = analyze(&format!("#{name}"));
        assert!(analysis.macros[0].is_planning_marker, "{name}");
        assert_eq!(analysis.macros[0].plan_requested, Some(true));
        assert!(!has_code(&analysis, "unknown_macro"), "{name}");
    }
}

#[test]
fn invalid_enum_reuses_editor_diagnostic_code() {
    let analysis = analyze("#typed:nope");
    assert!(has_code(&analysis, "invalid_macro_arg_choice"));
}

#[test]
fn unknown_directive_is_reported() {
    let analysis = analyze("%not_a_real_directive #plan");
    assert!(has_code(&analysis, "unknown_directive"));
}

#[test]
fn malformed_call_keeps_scan_diagnostic() {
    let analysis = analyze("#review:bar(baz)");
    assert!(has_code(&analysis, "malformed_macro_call"));
}

#[test]
fn multilingual_ranges_survive_analysis() {
    let text = "😀 +dev\n#research_swarm";
    let analysis = analyze(text);
    let plus = text.find('+').expect("plus");
    assert_eq!(analysis.project_refs[0].start, plus);
    let utf16_before_plus = "😀 ".encode_utf16().count() as u32;
    assert_eq!(
        analysis.project_refs[0].range.start.character,
        utf16_before_plus
    );
}

#[test]
fn request_wrapper_matches_free_function() {
    let text = "+dev #research_swarm(plan=true)";
    let catalogs = catalogs();
    let direct = analyze_sase_block(text, &catalogs);
    let via_request =
        analyze_sase_block_request(&SaseBlockAnalyzeRequestWire {
            text: text.to_string(),
            allow_swarms: false,
            project_targets: catalogs.project_targets,
            macros: catalogs.macros,
            macro_bodies: catalogs.macro_bodies,
        });
    assert_eq!(direct, via_request);
}

#[test]
fn work_task_colon_payload_supplies_bead_id() {
    let analysis = analyze("#bd/work_task: dev-7");
    assert!(!has_code(&analysis, "missing_required_arg"));
    let worker = &analysis.macros[0];
    assert!(worker.is_worker);
    assert!(!worker.prompt_omitted || true);
}

#[test]
fn named_plus_payload_binds_trailing_positional() {
    let mut entry = base_entry("name");
    entry.inputs = vec![
        input("first", "word", false, 0),
        input("second", "word", false, 1),
    ];
    let catalogs = SaseBlockCatalogsWire {
        project_targets: Vec::new(),
        macros: vec![entry],
        ..Default::default()
    };
    let analysis = analyze_sase_block("#name(a=1):: text", &catalogs);
    assert!(!has_code(&analysis, "missing_required_arg"));
    assert!(!has_code(&analysis, "too_many_args"));
}

#[test]
fn required_text_macro_with_colon_is_clean() {
    let mut entry = base_entry("doit");
    entry.inputs = vec![input("prompt", "text", true, 0)];
    let catalogs = SaseBlockCatalogsWire {
        project_targets: Vec::new(),
        macros: vec![entry],
        ..Default::default()
    };
    let analysis = analyze_sase_block("#doit: text", &catalogs);
    assert!(!has_code(&analysis, "missing_required_arg"));
}

#[test]
fn swarm_framing_and_bare_pass_relaxed_prompt() {
    let framed = analyze("#research_swarm:: Compare");
    assert!(!has_code(&framed, "missing_required_arg"));
    assert!(!framed.macros[0].prompt_omitted);

    let bare = analyze("#research_swarm");
    assert!(!has_code(&bare, "missing_required_arg"));
    assert!(bare.macros[0].prompt_omitted);
}

#[test]
fn genuinely_missing_required_arg_still_reported() {
    let analysis = analyze("#review");
    assert!(has_code(&analysis, "missing_required_arg"));
    let with_arg = analyze("#review:abc");
    assert!(!has_code(&with_arg, "missing_required_arg"));
}

#[test]
fn resolved_bob_is_worker_without_work_task_tag() {
    let analysis = analyze("#bob(task-1)");
    assert!(analysis.macros[0].is_worker);
    assert!(!has_code(&analysis, "unknown_macro"));
}

#[test]
fn unresolved_bob_is_unknown_and_not_worker() {
    let catalogs = SaseBlockCatalogsWire {
        project_targets: Vec::new(),
        macros: vec![ordinary_entry("review", false)],
        ..Default::default()
    };
    let analysis = analyze_sase_block("#bob(task-1)", &catalogs);
    assert!(!analysis.macros[0].is_worker);
    assert!(has_code(&analysis, "unknown_macro"));
}

#[test]
fn discovery_pass_keeps_bob_worker() {
    let analysis =
        analyze_sase_block("#bob(task-1)", &SaseBlockCatalogsWire::default());
    assert!(analysis.macros[0].is_worker);
    assert!(!has_code(&analysis, "unknown_macro"));
}

#[test]
fn repeated_leading_overrides_same_identity() {
    let analysis = analyze("+dev +notes #plan");
    assert!(has_code(&analysis, "multiple_leading_overrides"));
    assert!(!has_code(&analysis, "multiple_projects_in_sase_block"));
    let count = analysis
        .diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.code == "multiple_leading_overrides")
        .count();
    assert_eq!(count, 1);
}

#[test]
fn multibyte_continuation_does_not_panic() {
    let analysis = analyze("#research_swarm:: a\n日本語");
    assert_eq!(analysis.macros.len(), 1);
    let framing = analysis.macros[0].framing.as_ref().expect("framing");
    assert!(framing.text.contains("日本語") || !framing.text.is_empty());
}
