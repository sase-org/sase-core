use super::*;
use crate::editor::{
    assist_entries_from_catalog, frontmatter_field_schema, hover_at_position,
    validate_frontmatter, DiagnosticSeverity, DocumentSnapshot,
    MacroAssistEntry,
};

const SHORT: &str = "input:
  prompt: text
  plan: {type: bool, default: false}
  linker: {type: bool, default: false}
  image: {type: bool, default: false}
  diagrams: {type: bool, default: null}
  audio: {type: bool, default: false}
  bead_id: {type: word, default: null}";

const LONG: &str = "input:
  - {name: prompt, type: text}
  - {name: plan, type: boolean, default: false}
  - {name: linker, type: bool, default: false}
  - {name: image, type: bool, default: false}
  - {name: diagrams, type: bool, default: null}
  - {name: audio, type: bool, default: false}
  - {name: bead_id, type: word, default: null}";

const DECLARATION: &str = "task_dispatch:
  prompt_input: prompt
  bead_input: bead_id
  delivery_kind: research
  output_stores: [research, agents]
  plan_arg: plan
  linker_args: [linker, image, diagrams, audio]";

#[test]
fn accepts_both_input_forms_and_documents_only_macro_metadata() {
    for inputs in [SHORT, LONG] {
        for declaration in ["", DECLARATION] {
            let text = format!("---\n{inputs}\n{declaration}\n---\nBody");
            assert_eq!(validate_frontmatter(&text), vec![], "{text}");
        }
    }
    let doc =
        DocumentSnapshot::new(format!("---\n{LONG}\n{DECLARATION}\n---\nBody"));
    for (key, hint) in [
        ("task_dispatch", "prompt_input"),
        ("linker_args", "boolean"),
    ] {
        let start = doc.text().find(key).unwrap();
        let cursor = doc.byte_offset_to_position(start + 1).unwrap();
        let hover = hover_at_position(&doc, cursor, &[]).unwrap();
        assert_eq!(
            hover.range,
            doc.byte_range_to_range(start, start + key.len()).unwrap()
        );
        assert!(hover.markdown.contains(hint));
    }
    assert!(!frontmatter_field_schema()
        .iter()
        .any(|field| field.name == "task_dispatch"));
}

fn assert_dispatch_error(text: &str, expected_span: &str, reason: &str) {
    let doc = DocumentSnapshot::new(text);
    let issues = validate_frontmatter(text);
    let error = issues
        .iter()
        .find(|issue| issue.code == "invalid_macro_frontmatter_task_dispatch")
        .unwrap_or_else(|| {
            panic!("missing dispatch diagnostic for {text}: {issues:?}")
        });
    assert_eq!(error.severity, DiagnosticSeverity::Error);
    assert!(error.message.contains(reason), "{error:?}");
    let start = doc.position_to_byte_offset(error.range.start).unwrap();
    let end = doc.position_to_byte_offset(error.range.end).unwrap();
    assert_eq!(&text[start..end], expected_span, "{error:?}");
}

#[test]
fn diagnoses_shapes_and_role_errors_at_the_declaration() {
    let valid = format!("---\n{SHORT}\n{DECLARATION}\n---\nBody");
    for (from, to, span, reason) in [
        (
            DECLARATION,
            "task_dispatch: null",
            "task_dispatch",
            "mapping",
        ),
        (DECLARATION, "task_dispatch: [a]", "[a]", "mapping"),
        (
            "plan_arg: plan",
            "",
            "task_dispatch",
            "missing required field",
        ),
        ("plan_arg", "plan_args", "plan_args", "unknown field"),
        ("plan_arg: plan", "plan_arg: true", "true", "string"),
        ("prompt_input: prompt", "prompt_input: ''", "", "identifier"),
        ("bead_input: bead_id", "bead_input: 12", "12", "string"),
        (
            "delivery_kind: research",
            "delivery_kind: email",
            "email",
            "research",
        ),
        ("[research, agents]", "research", "research", "sequence"),
        ("[research, agents]", "[]", "[]", "at least one"),
        (
            "[research, agents]",
            "[research, archive]",
            "archive",
            "agents",
        ),
        (
            "[research, agents]",
            "[research, research]",
            "research",
            "duplicate",
        ),
        (
            "[research, agents]",
            "\n    - research\n    - bad",
            "bad",
            "agents",
        ),
        (
            "[linker, image, diagrams, audio]",
            "[]",
            "[]",
            "at least one",
        ),
        ("image, diagrams", "image, null", "null", "string"),
        ("image, diagrams", "image, image", "image", "already"),
        ("image, diagrams", "image, plan", "plan", "already"),
        (
            "image, diagrams",
            "image, missing",
            "missing",
            "unknown input",
        ),
        ("prompt: text", "prompt: line", "prompt", "text"),
        (
            "prompt: text",
            "prompt: {type: text, repeatable: true}",
            "prompt",
            "single",
        ),
        (
            "word, default: null",
            "model, default: null",
            "bead_id",
            "word",
        ),
        ("word, default: null", "word", "bead_id", "optional"),
        ("plan: {type: bool", "plan: {type: int", "plan", "bool"),
        (
            "diagrams: {type: bool",
            "diagrams: {type: word",
            "diagrams",
            "bool",
        ),
    ] {
        assert_dispatch_error(&valid.replace(from, to), span, reason);
    }
    let long = valid.replace(SHORT, LONG);
    assert_dispatch_error(
        &long.replace("name: plan", "name: other"),
        "plan",
        "unknown input",
    );
    assert_dispatch_error(
        &long.replace("name: image", "name: linker"),
        "linker",
        "duplicate",
    );
    let flow =
        DECLARATION.replace("\n  ", ", ").replacen(":, ", ": {", 1) + "}";
    let text = valid.replace(DECLARATION, &flow.replace("agents", "🛑store"));
    assert_dispatch_error(&text, "🛑store", "agents");
}

#[test]
fn projects_winning_definition_with_inputs_tags_and_dispatch() {
    let temp = tempfile::tempdir().unwrap();
    let plugin = temp.path().join("plugin");
    fs::create_dir_all(&plugin).unwrap();
    let config = temp.path().join("default_config.yml");
    let loader = CatalogLoader {
        root_dir: Some(temp.path().to_owned()),
        home_dir: Some(temp.path().join("home")),
        plugin_macro_dirs: BTreeMap::from([(
            "research".into(),
            plugin.clone(),
        )]),
        default_config_path: Some(config.clone()),
        ..CatalogLoader::default()
    };
    let body = "x".repeat(600);
    let markdown =
        format!("---\n{LONG}\n{DECLARATION}\ntags: [swarm]\n---\n{body}");
    fs::write(plugin.join("group.md"), &markdown).unwrap();
    fs::write(plugin.join("shadowed.md"), &markdown).unwrap();
    fs::write(plugin.join("flow.yml"), format!("{SHORT}\n{DECLARATION}\ntags: swarm\nsteps:\n  - name: main\n    prompt_part: {body}\n  - name: result\n    bash: echo\n    output: text\n")).unwrap();
    let configured = format!("{SHORT}\n{DECLARATION}").replace('\n', "\n    ");
    fs::write(&config, format!("macros:\n  configured:\n    content: {body}\n    tags: swarm\n    {configured}\n  shadowed:\n    content: Ordinary\n    tags: [work_task_bead]\n    input: {{ticket: word}}\n")).unwrap();
    let entries = loader
        .gather_structured_sources(None)
        .unwrap()
        .iter()
        .map(|entry| structured_entry(entry, &loader))
        .collect::<Vec<_>>();
    let assist = assist_entries_from_catalog(&entries);
    assert_eq!(assist.len(), 4);
    for name in ["group", "flow", "configured"] {
        let entry = assist.iter().find(|e| e.name == name).unwrap();
        assert!(entry.content_preview.as_ref().unwrap().ends_with("..."));
        assert_eq!(entry.tags, ["swarm"]);
        assert_eq!(entry.inputs.len(), 7);
        assert_eq!(entry.inputs[1].default_display.as_deref(), Some("false"));
        assert!(!entry.inputs[4].required);
        assert_eq!(entry.inputs[4].default_display, None);
        assert_eq!(entry.inputs[6].position, 6);
        let declaration = entry.task_dispatch.as_ref().unwrap();
        assert_eq!(
            declaration.linker_args,
            ["linker", "image", "diagrams", "audio"]
        );
        assert_eq!(declaration.output_stores, ["research", "agents"]);
        validate_task_dispatch(declaration, &entry.inputs).unwrap();
        assert!(
            validate_task_dispatch(declaration, &entry.inputs[..6]).is_err()
        );
        let wire = serde_json::to_value(entry).unwrap();
        assert_eq!(wire["task_dispatch"]["bead_input"], "bead_id");
        assert_eq!(
            serde_json::from_value::<MacroAssistEntry>(wire).unwrap(),
            *entry
        );
    }
    let winner = entries.iter().find(|e| e.name == "shadowed").unwrap();
    assert_eq!(winner.tags, ["work_task_bead"]);
    assert_eq!(winner.inputs[0].name, "ticket");
    assert_eq!(winner.task_dispatch, None);
    let old_wire = serde_json::to_value(winner).unwrap();
    assert!(old_wire.get("task_dispatch").is_none());
    assert_eq!(
        serde_json::from_value::<MobileMacroCatalogEntryWire>(old_wire)
            .unwrap(),
        *winner
    );
    let old_assist = assist.iter().find(|e| e.name == "shadowed").unwrap();
    assert_eq!(old_assist.task_dispatch, None);
    let old_wire = serde_json::to_value(old_assist).unwrap();
    assert!(old_wire.get("task_dispatch").is_none());
    assert_eq!(
        serde_json::from_value::<MacroAssistEntry>(old_wire).unwrap(),
        *old_assist
    );
}

#[test]
fn invalid_dispatch_is_a_load_error_even_when_a_step_has_the_requested_name() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let loader = CatalogLoader::default();
    let declaration = DECLARATION.replace("plan_arg: plan", "plan_arg: result");
    fs::write(
        dir.join("broken.md"),
        format!("---\n{SHORT}\n{declaration}\n---\nBody"),
    )
    .unwrap();
    fs::write(dir.join("flow.yml"), format!("{LONG}\n{declaration}\nsteps:\n  - name: result\n    bash: echo\n    output: bool\n")).unwrap();
    for error in [
        loader.load_macros_from_dir(dir, None, false).unwrap_err(),
        loader
            .load_workflows_from_dir(dir, None, false)
            .unwrap_err(),
    ] {
        assert!(matches!(
            error,
            MacroCatalogLoadError::InvalidTaskDispatch { .. }
        ));
        assert!(
            error.to_string().contains("task_dispatch.plan_arg"),
            "{error}"
        );
        assert!(error.to_string().contains("unknown input `result`"));
    }
}

#[test]
fn duplicate_declaration_keys_do_not_downgrade_to_an_ordinary_macro() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("ambiguous.md");
    fs::write(
        &path,
        format!("---\n{SHORT}\n{DECLARATION}\n  plan_arg: image\n---\nBody"),
    )
    .unwrap();
    let error = CatalogLoader::default()
        .load_macros_from_dir(temp.path(), None, false)
        .unwrap_err();
    assert!(error.to_string().contains("task_dispatch"), "{error}");
    assert!(error.to_string().contains("ambiguous.md"), "{error}");
}

#[test]
fn boolean_control_defaults_are_checked_before_catalog_redaction() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("controls.md");
    let loader = CatalogLoader::default();
    let load = |default: &str| {
        let inputs =
            SHORT.replacen("default: false", &format!("default: {default}"), 1);
        fs::write(&path, format!("---\n{inputs}\n{DECLARATION}\n---\nBody"))
            .unwrap();
        loader.load_macros_from_dir(temp.path(), None, false)
    };
    let macros = load("'true'").unwrap();
    assert_eq!(
        macros["controls"].inputs[1].default_display.as_deref(),
        Some("true")
    );
    for default in ["maybe", "''", "{}", "[]", "2"] {
        let error = load(default).unwrap_err();
        assert!(
            error.to_string().contains("task_dispatch.plan_arg"),
            "{error}"
        );
    }
}
