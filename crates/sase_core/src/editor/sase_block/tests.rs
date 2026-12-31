use super::*;
use crate::editor::wire::EditorPosition;

fn scan(text: &str) -> SaseBlockScanWire {
    scan_sase_block(text)
}

fn slice(text: &str, start: usize, end: usize) -> &str {
    &text[start..end]
}

fn span_of(text: &str, needle: &str) -> (usize, usize) {
    let start = text
        .find(needle)
        .unwrap_or_else(|| panic!("missing {needle:?} in {text:?}"));
    (start, start + needle.len())
}

#[test]
fn empty_block_is_one_empty_segment() {
    let scanned = scan("");
    assert_eq!(scanned.schema_version, SASE_BLOCK_SCAN_WIRE_SCHEMA_VERSION);
    assert_eq!(scanned.segments.len(), 1);
    assert_eq!(scanned.segments[0].start, 0);
    assert_eq!(scanned.segments[0].end, 0);
    assert!(scanned.calls.is_empty());
    assert!(scanned.project_refs.is_empty());
    assert!(!scanned.has_command_substitution);
}

#[test]
fn leading_plus_project_and_workspace_forms_stay_visible() {
    let text = "+dev #gh:unknown_target #git:also_missing";
    let scanned = scan(text);
    assert_eq!(scanned.project_refs.len(), 3);
    assert_eq!(
        scanned.project_refs[0].form,
        SaseBlockProjectFormWire::PlusTag
    );
    assert_eq!(scanned.project_refs[0].target, "dev");
    assert!(scanned.project_refs[0].leading);
    assert!(!scanned.project_refs[0].nested);
    assert_eq!(
        scanned.project_refs[1].form,
        SaseBlockProjectFormWire::Workspace
    );
    assert_eq!(scanned.project_refs[1].workflow.as_deref(), Some("gh"));
    assert_eq!(scanned.project_refs[1].target, "unknown_target");
    assert_eq!(scanned.project_refs[2].workflow.as_deref(), Some("git"));
    assert_eq!(scanned.project_refs[2].target, "also_missing");
    assert!(
        scanned.calls.is_empty(),
        "workspace forms are project refs, not calls: {:?}",
        scanned.calls
    );

    let github = scan("#github:sase");
    assert!(
        github.project_refs.is_empty(),
        "github is not the gh workspace form: {:?}",
        github.project_refs
    );
}

#[test]
fn work_task_jinja_argument_keeps_spaces() {
    let text = "#bd/work_task:{{ bead_id }}";
    let scanned = scan(text);
    assert_eq!(scanned.calls.len(), 1);
    let call = &scanned.calls[0];
    assert_eq!(call.name, "bd/work_task");
    assert_eq!(call.syntax, SaseBlockCallSyntaxWire::Colon);
    assert_eq!(call.args.len(), 1);
    assert_eq!(call.args[0].value, "{{ bead_id }}");
    assert!(call.args[0].unresolved);
    assert_eq!(
        slice(text, call.args[0].start, call.args[0].end),
        "{{ bead_id }}"
    );
    assert_eq!(slice(text, call.start, call.end), text);
}

#[test]
fn double_colon_framing_keeps_commas_brackets_and_parens() {
    let text = "#research_swarm:: Compare options, with ]] and (parens)";
    let scanned = scan(text);
    assert_eq!(scanned.calls.len(), 1);
    let framing = scanned.calls[0].framing.as_ref().expect("framing");
    assert_eq!(framing.text, "Compare options, with ]] and (parens)");
    assert!(scanned.calls[0].args.is_empty());
}

#[test]
fn nested_call_is_not_a_top_level_action() {
    let text = "#outer(#inner(a=1), other=#gh:sase)";
    let scanned = scan(text);
    let top = scanned
        .calls
        .iter()
        .filter(|call| !call.nested)
        .map(|call| call.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(top, ["outer"]);
    let nested = scanned
        .calls
        .iter()
        .filter(|call| call.nested)
        .map(|call| call.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(nested, ["inner"]);
    let workspace = scanned
        .project_refs
        .iter()
        .find(|project| project.form == SaseBlockProjectFormWire::Workspace)
        .expect("workspace ref");
    assert!(workspace.nested);
    assert_eq!(workspace.target, "sase");
}

#[test]
fn framing_line_payload_is_not_a_top_level_plan_call() {
    let text = "#research_swarm:: Compare options\n#plan";
    let scanned = scan(text);
    assert_eq!(scanned.calls.len(), 2);
    let swarm = scanned
        .calls
        .iter()
        .find(|call| call.name == "research_swarm")
        .expect("swarm");
    let plan = scanned
        .calls
        .iter()
        .find(|call| call.name == "plan")
        .expect("plan");
    assert!(!swarm.nested);
    assert!(!plan.nested);
    let framing = swarm.framing.as_ref().expect("framing");
    assert_eq!(framing.text, "Compare options");
    assert!(!slice(text, swarm.start, swarm.end).contains("#plan"));
}

#[test]
fn canonical_directive_aliases_are_reported() {
    let text =
        "%m:@xlarge %e:high %q:2 %id:lead %clan:team %dispatch:mac %wait:ready";
    let scanned = scan(text);
    let names = scanned
        .directives
        .iter()
        .map(|directive| {
            (
                directive.raw_name.as_str(),
                directive.canonical_name.as_str(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            ("m", "model"),
            ("e", "effort"),
            ("q", "queue"),
            ("id", "id"),
            ("clan", "clan"),
            ("dispatch", "dispatch"),
            ("wait", "wait"),
        ]
    );
}

#[test]
fn command_substitution_is_detected_inside_arguments_and_skips_escapes() {
    let text = r#"#foo($(echo hi)) \$(echo skip) $(echo ok)"#;
    let scanned = scan(text);
    assert!(scanned.has_command_substitution);
    let commands = scanned
        .command_substitutions
        .iter()
        .map(|span| span.command.as_str())
        .collect::<Vec<_>>();
    assert_eq!(commands, ["echo hi", "echo ok"]);
}

#[test]
fn nested_command_substitution_is_one_outer_span() {
    let text = "$(echo $(date))";
    let scanned = scan(text);
    assert_eq!(scanned.command_substitutions.len(), 1);
    assert_eq!(scanned.command_substitutions[0].command, "echo $(date)");
}

#[test]
fn fenced_decoys_are_inert() {
    let text = "```\n#plan\n$(echo hi)\n---\n```\n#commit";
    let scanned = scan(text);
    assert_eq!(scanned.calls.len(), 1);
    assert_eq!(scanned.calls[0].name, "commit");
    assert!(!scanned.has_command_substitution);
    assert!(scanned.separators.is_empty());
}

#[test]
fn leading_triple_dash_is_a_segment_separator() {
    let text = "---\n+dev\n#plan";
    let scanned = scan(text);
    assert_eq!(scanned.separators.len(), 1);
    assert_eq!(
        slice(text, scanned.separators[0].start, scanned.separators[0].end)
            .trim(),
        "---"
    );
    assert_eq!(scanned.segments.len(), 2);
    assert_eq!(scanned.segments[0].start, 0);
    assert_eq!(scanned.segments[0].end, 0);
    assert_eq!(scanned.project_refs.len(), 1);
    assert_eq!(scanned.project_refs[0].target, "dev");
    assert_eq!(scanned.calls.len(), 1);
    assert_eq!(scanned.calls[0].name, "plan");
}

#[test]
fn real_fan_out_splits_segments_and_records_alternation() {
    let text = "+dev #plan\n---\n+notes %{a | b} #commit";
    let scanned = scan(text);
    assert_eq!(scanned.separators.len(), 1);
    assert_eq!(scanned.segments.len(), 2);
    assert_eq!(scanned.project_refs.len(), 2);
    assert_eq!(scanned.calls.len(), 2);
    assert_eq!(scanned.alternations.len(), 1);
    assert_eq!(scanned.alternations[0].depth, 0);
    assert!(scanned.alternations[0].close.is_some());
}

#[test]
fn compact_fork_branches_have_independent_arguments_and_source_spans() {
    let text = "%{#review:first|#review:second} %{%m:opus|%m:sonnet}";
    let scanned = scan(text);
    assert_eq!(scanned.calls.len(), 2);
    assert_eq!(scanned.calls[0].args[0].value, "first");
    assert_eq!(scanned.calls[1].args[0].value, "second");
    assert_eq!(scanned.directives.len(), 2);
    for (directive, model) in scanned.directives.iter().zip(["opus", "sonnet"])
    {
        assert_eq!(directive.args[0].value, model);
        assert_eq!(
            slice(text, directive.start, directive.end),
            format!("%m:{model}")
        );
    }
}

#[test]
fn unicode_and_emoji_ranges_convert_to_utf16() {
    let text = "😀 +dev\n#bd/work_task:{{ bead_id }}";
    let scanned = scan(text);
    let plus = text.find('+').expect("plus");
    assert_eq!(scanned.project_refs[0].start, plus);
    let utf16_before_plus = "😀 ".encode_utf16().count() as u32;
    assert_eq!(
        scanned.project_refs[0].range.start,
        EditorPosition {
            line: 0,
            character: utf16_before_plus,
        }
    );
    let call = &scanned.calls[0];
    assert_eq!(call.args[0].value, "{{ bead_id }}");
    assert_eq!(call.range.start.line, 1);
}

#[test]
fn malformed_and_unclosed_calls_emit_utf16_diagnostics() {
    let malformed = scan("#foo:bar(baz)");
    assert!(malformed
        .calls
        .iter()
        .any(|call| { call.syntax == SaseBlockCallSyntaxWire::Malformed }));
    assert!(malformed
        .diagnostics
        .iter()
        .any(|diagnostic| { diagnostic.code == "malformed_macro_call" }));

    let unclosed = scan("#foo(a=1");
    assert!(unclosed.calls[0].is_open);
    assert!(unclosed
        .diagnostics
        .iter()
        .any(|diagnostic| { diagnostic.code == "unclosed_macro_call" }));
    assert_eq!(unclosed.diagnostics[0].range.start.line, 0);

    let alt = scan("%{a | b");
    assert!(alt
        .diagnostics
        .iter()
        .any(|diagnostic| { diagnostic.code == "unclosed_alternation" }));
}

#[test]
fn literal_comment_and_disabled_regions_skip_commands() {
    let fenced = scan("before `$(echo hidden)` after");
    assert!(
        !fenced.has_command_substitution,
        "{:?}",
        fenced.command_substitutions
    );

    let disabled = scan(
        "%xprompts_enabled:false\n$(echo hidden)\n%xprompts_enabled:true\n$(echo visible)",
    );
    let commands = disabled
        .command_substitutions
        .iter()
        .map(|span| span.command.as_str())
        .collect::<Vec<_>>();
    assert_eq!(commands, ["echo visible"]);
}

#[test]
fn parenthesized_named_args_and_unknown_plus_tag_remain() {
    let text =
        "+not_a_real_project #research_swarm(gemini=true, plan=true):: Focus";
    let scanned = scan(text);
    assert_eq!(scanned.project_refs[0].target, "not_a_real_project");
    assert_eq!(scanned.calls[0].name, "research_swarm");
    assert_eq!(scanned.calls[0].args.len(), 2);
    assert_eq!(scanned.calls[0].args[0].name.as_deref(), Some("gemini"));
    let framing = scanned.calls[0].framing.as_ref().expect("framing");
    assert_eq!(framing.text, "Focus");
}

#[test]
fn span_of_helper_covers_workspace_token() {
    let text = "see #gh:sase now";
    let (start, end) = span_of(text, "#gh:sase");
    let scanned = scan(text);
    assert_eq!(scanned.project_refs[0].start, start);
    assert_eq!(scanned.project_refs[0].end, end);
}

#[test]
fn prose_continuation_lines_stay_in_framing() {
    let text = "#research_swarm:: Compare, x ]] (y)\nmore lines";
    let scanned = scan(text);
    assert_eq!(scanned.calls.len(), 1);
    let framing = scanned.calls[0].framing.as_ref().expect("framing");
    assert!(framing.text.contains("Compare"), "{framing:?}");
    assert!(framing.text.contains("more lines"), "{framing:?}");
    let body = slice(text, scanned.calls[0].start, scanned.calls[0].end);
    assert!(body.contains("more lines"), "{body:?}");
}

#[test]
fn double_colon_bare_keeps_body_text() {
    let text = "#research_swarm::\nbody text";
    let scanned = scan(text);
    assert_eq!(scanned.calls.len(), 1);
    let framing = scanned.calls[0].framing.as_ref().expect("framing");
    assert_eq!(framing.text, "body text");
}

#[test]
fn blank_line_continuation_is_framing() {
    let text = "#research_swarm:: first\n\nsecond";
    let scanned = scan(text);
    let framing = scanned.calls[0].framing.as_ref().expect("framing");
    assert!(framing.text.contains("first"), "{framing:?}");
    assert!(framing.text.contains("second"), "{framing:?}");
}

#[test]
fn multibyte_continuation_has_correct_ranges() {
    for prefix in ["日", "é", "😀"] {
        let text = format!("#research_swarm:: a\n{prefix} tail");
        let scanned = scan(&text);
        assert_eq!(scanned.calls.len(), 1, "{prefix}");
        let framing = scanned.calls[0].framing.as_ref().expect("framing");
        assert!(
            framing.text.contains(&format!("{prefix} tail")),
            "{framing:?}"
        );
        assert!(
            text.get(framing.start..framing.end).is_some(),
            "{framing:?}"
        );
        let range = framing.range;
        assert!(range.end.line >= range.start.line, "{range:?}");
    }
}
