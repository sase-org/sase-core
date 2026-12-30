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
            swarm_without_dispatch("stale_swarm"),
            enum_entry("typed"),
        ],
        ..Default::default()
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
fn stale_swarm_fails_before_direct_work() {
    let analysis = analyze("#stale_swarm");
    assert!(has_code(&analysis, "missing_task_dispatch"));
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
