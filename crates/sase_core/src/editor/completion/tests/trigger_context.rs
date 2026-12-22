//! Trigger and context-detection tests, covering
//! `super::super::trigger_context`.

use super::super::*;
use super::support::*;
use crate::editor::token::DocumentSnapshot;
use crate::editor::wire::{
    AgentCompletionEntry, CompletionContextKind, MacroAssistEntry,
    MacroInputHint,
};

#[test]
fn classifies_primary_completion_modes() {
    let catalog = entries();
    for (text, col, kind) in [
        ("#re", 3, CompletionContextKind::Macro),
        ("/ru", 3, CompletionContextKind::SlashSkill),
        ("./sr", 4, CompletionContextKind::FilePath),
        ("", 0, CompletionContextKind::FileHistory),
        ("%mo", 3, CompletionContextKind::DirectiveName),
        ("%model:", 7, CompletionContextKind::DirectiveArgument),
        ("foo", 3, CompletionContextKind::SnippetTrigger),
        ("foo_1", 5, CompletionContextKind::SnippetTrigger),
    ] {
        let doc = DocumentSnapshot::new(text);
        let context =
            classify_completion_context(&doc, pos(col), &catalog).unwrap();
        assert_eq!(context.kind, kind, "{text}");
    }
}
#[test]
fn a_finished_directive_leaves_the_caret_to_the_next_token() {
    let catalog = entries();
    for directive in [
        "%m:opal ",
        "%model:opal ",
        "%effort:high ",
        "+demo %m:opal ",
        "%m:\"a b\" ",
    ] {
        for lead in ["", "\u{1F642} "] {
            let prefix = format!("{lead}{directive}");
            let start = prefix.encode_utf16().count() as u32;
            for (next, kind) in [
                ("", CompletionContextKind::FileHistory),
                ("#", CompletionContextKind::Macro),
                ("#p", CompletionContextKind::Macro),
                ("/", CompletionContextKind::SlashSkill),
                ("%", CompletionContextKind::DirectiveName),
            ] {
                let text = format!("{prefix}{next}");
                let end = start + next.len() as u32;
                let document = DocumentSnapshot::new(text.as_str());
                let context =
                    classify_completion_context(&document, pos(end), &catalog)
                        .unwrap_or_else(|| panic!("no context for {text}"));
                assert_eq!(context.kind, kind, "{text}");
                assert_eq!(context.replacement_range.start, pos(start));
                assert_eq!(context.replacement_range.end, pos(end), "{text}");
            }
        }
    }
}
#[test]
fn placeholder_context_precedes_other_explicit_completion_modes() {
    let catalog = entries();
    let workflow_names = vec!["gh".to_string()];
    for (text, col) in [
        ("<", 1),
        ("%model:<", 8),
        ("#review(path=<", 14),
        ("#gh:<", 5),
    ] {
        let document = DocumentSnapshot::new(text);
        let context = classify_completion_context_with_workflows(
            &document,
            pos(col),
            &catalog,
            &workflow_names,
        )
        .unwrap();
        assert_eq!(context.kind, CompletionContextKind::Placeholder, "{text}");
        assert_eq!(context.token.as_ref().unwrap().text, "", "{text}");
    }
}
#[test]
fn closed_placeholder_does_not_steal_following_context() {
    let document = DocumentSnapshot::new("<done> %mo");
    let context =
        classify_completion_context(&document, pos(10), &entries()).unwrap();
    assert_eq!(context.kind, CompletionContextKind::DirectiveName);
}
#[test]
fn detects_narrow_argument_contexts() {
    let catalog = entries();
    for (text, col, kind, active_input) in [
        (
            "#review:",
            8,
            CompletionContextKind::MacroArgumentPath,
            Some("path"),
        ),
        (
            "#review(path=",
            13,
            CompletionContextKind::MacroArgumentPath,
            Some("path"),
        ),
        (
            "#review(de",
            10,
            CompletionContextKind::MacroArgumentName,
            None,
        ),
        (
            "#review!!:",
            10,
            CompletionContextKind::MacroArgumentPath,
            Some("path"),
        ),
    ] {
        let doc = DocumentSnapshot::new(text);
        let context =
            classify_completion_context(&doc, pos(col), &catalog).unwrap();
        assert_eq!(context.kind, kind, "{text}");
        assert_eq!(context.active_input.as_deref(), active_input);
    }

    let doc = DocumentSnapshot::new("#ns__foo(arg=");
    let ns_entry = MacroAssistEntry {
        name: "ns/foo".to_string(),
        display_label: "ns/foo".to_string(),
        insertion: "#ns/foo".to_string(),
        reference_prefix: "#".to_string(),
        kind: None,
        source_bucket: "project".to_string(),
        project: None,
        tags: Vec::new(),
        task_dispatch: None,
        input_signature: None,
        inputs: vec![MacroInputHint {
            name: "arg".to_string(),
            r#type: "word".to_string(),
            description: None,
            required: true,
            default_display: None,
            position: 0,
            repeatable: false,
            keyword_only: false,
            choices: Vec::new(),
            named_type: None,
            value_role: None,
        }],
        content_preview: None,
        description: None,
        skill_name: None,
        memory_type: None,
        source_path_display: None,
        definition_path: None,
        definition_range: None,
        is_skill: false,
    };
    assert!(classify_completion_context(&doc, pos(13), &[ns_entry]).is_some());
}
#[test]
fn repeatable_positionals_keep_the_tail_input_and_active_element_range() {
    let mut fork = entries()[0].clone();
    fork.name = "fork".to_string();
    fork.display_label = "fork".to_string();
    fork.insertion = "#fork".to_string();
    fork.inputs = vec![MacroInputHint {
        name: "names".to_string(),
        r#type: "agent".to_string(),
        description: None,
        required: false,
        default_display: None,
        position: 0,
        repeatable: true,
        keyword_only: false,
        choices: Vec::new(),
        named_type: None,
        value_role: None,
    }];

    for text in ["😀 #fork:planner,co", "😀 #fork(planner, co"] {
        let doc = DocumentSnapshot::new(text);
        let cursor = doc.byte_offset_to_position(text.len()).unwrap();
        let context =
            classify_completion_context(&doc, cursor, &[fork.clone()]).unwrap();
        assert_eq!(context.kind, CompletionContextKind::MacroArgumentAgent);
        assert_eq!(context.active_input.as_deref(), Some("names"));
        let token_start = text.rfind("co").unwrap();
        assert_eq!(
            context.replacement_range,
            doc.byte_range_to_range(token_start, text.len()).unwrap()
        );
        assert_eq!(context.selected_values, vec!["planner"]);
    }
}
#[test]
fn repeatable_agent_context_replaces_earlier_element_and_filters_selected() {
    let mut fork = entries()[0].clone();
    fork.name = "fork".to_string();
    fork.inputs = vec![MacroInputHint {
        name: "names".to_string(),
        r#type: "agent".to_string(),
        description: None,
        required: false,
        default_display: None,
        position: 0,
        repeatable: true,
        keyword_only: false,
        choices: Vec::new(),
        named_type: None,
        value_role: None,
    }];
    let text = "😀 #fork(co, planner)";
    let doc = DocumentSnapshot::new(text);
    let cursor = doc
        .byte_offset_to_position(text.find("co").unwrap() + 2)
        .unwrap();
    let context = classify_completion_context(&doc, cursor, &[fork]).unwrap();
    assert_eq!(context.kind, CompletionContextKind::MacroArgumentAgent);
    assert_eq!(context.selected_values, vec!["planner"]);
    assert_eq!(
        context.replacement_range,
        doc.byte_range_to_range(
            text.find("co").unwrap(),
            text.find(", planner").unwrap(),
        )
        .unwrap()
    );

    let entries = vec![
        AgentCompletionEntry {
            name: "planner".to_string(),
            status: "RUNNING".to_string(),
            project: "sase".to_string(),
            kind: String::new(),
            member_count: 0,
            detail: String::new(),
            documentation: String::new(),
        },
        AgentCompletionEntry {
            name: "coder".to_string(),
            status: "DONE".to_string(),
            project: "sase-core".to_string(),
            kind: String::new(),
            member_count: 0,
            detail: String::new(),
            documentation: String::new(),
        },
        AgentCompletionEntry {
            name: "reviewer.@".to_string(),
            status: "DONE".to_string(),
            project: "sase".to_string(),
            kind: String::new(),
            member_count: 0,
            detail: String::new(),
            documentation: String::new(),
        },
    ];
    let list = build_agent_completion_candidates(
        "",
        Some(context.replacement_range),
        &entries,
        &context.selected_values,
    );
    assert_eq!(
        list.candidates
            .iter()
            .map(|candidate| candidate.name.as_str())
            .collect::<Vec<_>>(),
        vec!["coder", "reviewer.@"]
    );
    assert_eq!(
        list.candidates[0].detail.as_deref(),
        Some("DONE · sase-core")
    );
}

#[test]
fn keyword_only_inputs_are_named_and_skipped_by_positional_forms() {
    let mut fork = entries()[0].clone();
    fork.name = "fork".to_string();
    fork.inputs = vec![
        MacroInputHint {
            name: "name".to_string(),
            r#type: "word".to_string(),
            description: None,
            required: true,
            default_display: None,
            position: 0,
            repeatable: false,
            keyword_only: false,
            choices: Vec::new(),
            named_type: None,
            value_role: None,
        },
        MacroInputHint {
            name: "target".to_string(),
            r#type: "enum".to_string(),
            description: None,
            required: false,
            default_display: None,
            position: 1,
            repeatable: false,
            keyword_only: true,
            choices: Vec::new(),
            named_type: None,
            value_role: None,
        },
        MacroInputHint {
            name: "mode".to_string(),
            r#type: "word".to_string(),
            description: None,
            required: true,
            default_display: None,
            position: 2,
            repeatable: false,
            keyword_only: false,
            choices: Vec::new(),
            named_type: None,
            value_role: None,
        },
    ];

    for (text, needle, expected) in [
        ("#fork(alice, fast)", "fast", None),
        ("#fork(alice, target=se)", "se", Some("target")),
        ("#fork:alice,fast", "fast", Some("mode")),
    ] {
        let doc = DocumentSnapshot::new(text);
        let cursor = doc
            .byte_offset_to_position(text.find(needle).unwrap() + needle.len())
            .unwrap();
        let context =
            classify_completion_context(&doc, cursor, &[fork.clone()]).unwrap();
        assert_eq!(context.active_input.as_deref(), expected, "{text}");
    }

    let mut repeatable_fork = fork;
    repeatable_fork.inputs = vec![
        MacroInputHint {
            name: "names".to_string(),
            r#type: "agent".to_string(),
            description: None,
            required: false,
            default_display: None,
            position: 0,
            repeatable: true,
            keyword_only: false,
            choices: Vec::new(),
            named_type: None,
            value_role: None,
        },
        MacroInputHint {
            name: "target".to_string(),
            r#type: "enum".to_string(),
            description: None,
            required: false,
            default_display: None,
            position: 1,
            repeatable: false,
            keyword_only: true,
            choices: Vec::new(),
            named_type: None,
            value_role: None,
        },
    ];
    let text = "#fork(alice, co";
    let doc = DocumentSnapshot::new(text);
    let cursor = doc.byte_offset_to_position(text.len()).unwrap();
    let context =
        classify_completion_context(&doc, cursor, &[repeatable_fork]).unwrap();
    assert_eq!(context.active_input.as_deref(), Some("names"));
    assert_eq!(context.selected_values, vec!["alice"]);
}
