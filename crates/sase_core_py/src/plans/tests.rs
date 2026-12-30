use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::sase_core_rs;
use serde_json::json;
use std::fs;

#[test]
fn plan_validation_bindings_round_trip_json_shapes() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let content = "---\ntier: epic\ntitle: Binding parity\ngoal: The binding returns normalized data\nparent_bead: sase-7z.1\nbead: sase-88.1\nparent: sase/repos/plans/202607/parent.md\nphases:\n  - id: core\n    title: Core work\n    depends_on: []\n    description: Core work section exercises binding parity.\n    size: medium\n---\n# Plan\nImplement it.\n";
        let result =
            py_plan_validate(py, content, "epic", "authoring").unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["schema_version"], json!(3));
        assert_eq!(value["ok"], json!(true));
        assert_eq!(
            value["diagnostics"][0]["code"],
            json!("parent-frontmatter-deprecated")
        );
        assert_eq!(value["plan"]["title"], json!("Binding parity"));
        assert_eq!(value["plan"]["parent_bead"], json!("sase-7z.1"));
        assert_eq!(value["plan"]["size"], json!(null));
        assert_eq!(value["plan"]["bead"], json!("sase-88.1"));
        assert_eq!(
            value["plan"]["parent"],
            json!("sase/repos/plans/202607/parent.md")
        );
        assert_eq!(value["plan"]["phases"][0]["depends_on"], json!([]));
        assert_eq!(value["plan"]["phases"][0]["size"], json!("medium"));

        let tale = "---\ntier: tale\ntitle: Tale binding parity\ngoal: The binding returns normalized data\nsize: medium\nbead: sase-88.1\nparent: sase/repos/plans/202607/parent.md\n---\n# Plan\nImplement it.\n";
        let tale_result =
            py_plan_validate(py, tale, "tale", "authoring").unwrap();
        let tale_value = py_to_json_value(tale_result.bind(py)).unwrap();
        assert_eq!(tale_value["ok"], json!(true));
        assert_eq!(
            tale_value["diagnostics"][0]["code"],
            json!("parent-frontmatter-deprecated")
        );
        assert_eq!(tale_value["plan"]["title"], json!("Tale binding parity"));
        assert_eq!(tale_value["plan"]["size"], json!("medium"));
        assert_eq!(tale_value["plan"]["bead"], json!("sase-88.1"));
        assert_eq!(
            tale_value["plan"]["parent"],
            json!("sase/repos/plans/202607/parent.md")
        );

        for (tier, extra) in [
                ("tale", "size: small\n"),
                (
                    "epic",
                    "phases:\n  - id: core\n    title: Core\n    depends_on: []\n    description: Core section exercises title validation.\n    size: small\n",
                ),
            ] {
                for title_line in ["", "title: ''\n", "title: 42\n"] {
                    let invalid = format!(
                        "---\ntier: {tier}\n{title_line}goal: outcome\n{extra}---\nbody\n"
                    );
                    let invalid_result =
                        py_plan_validate(py, &invalid, tier, "authoring")
                            .unwrap();
                    let invalid_value =
                        py_to_json_value(invalid_result.bind(py)).unwrap();
                    assert_eq!(invalid_value["ok"], json!(false));
                    assert!(invalid_value["diagnostics"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|diagnostic| diagnostic["field_path"] == "title"));
                }
            }

        let schema = py_plan_frontmatter_schema(py, "epic").unwrap();
        let schema_value = py_to_json_value(schema.bind(py)).unwrap();
        assert_eq!(schema_value[0]["name"], json!("tier"));
        assert_eq!(schema_value[0]["type"], json!("tale | epic | legend"));
        assert!(schema_value
            .as_array()
            .unwrap()
            .iter()
            .any(|field| { field["name"] == json!("phases[].model") }));
        assert!(schema_value
            .as_array()
            .unwrap()
            .iter()
            .any(|field| { field["name"] == json!("phases[].size") }));
        assert!(schema_value
            .as_array()
            .unwrap()
            .iter()
            .any(|field| { field["name"] == json!("parent_bead") }));
        for field_name in ["bead", "parent", "project"] {
            assert!(schema_value
                .as_array()
                .unwrap()
                .iter()
                .any(|field| field["name"] == json!(field_name)));
        }
        let tale_schema = py_plan_frontmatter_schema(py, "tale").unwrap();
        let tale_schema_value = py_to_json_value(tale_schema.bind(py)).unwrap();
        assert_eq!(tale_schema_value[1]["name"], json!("title"));
        assert_eq!(tale_schema_value[1]["required"], json!(true));
        assert!(tale_schema_value.as_array().unwrap().iter().any(|field| {
            field["name"] == json!("size") && field["required"] == json!(true)
        }));
        for field_name in ["bead", "parent", "project"] {
            assert!(tale_schema_value
                .as_array()
                .unwrap()
                .iter()
                .any(|field| field["name"] == json!(field_name)));
        }

        let legacy = content.replace("    size: medium\n", "");
        let legacy_result =
            py_plan_validate(py, &legacy, "epic", "launch").unwrap();
        let legacy_value = py_to_json_value(legacy_result.bind(py)).unwrap();
        assert_eq!(legacy_value["ok"], json!(true));
        assert!(legacy_value["diagnostics"].as_array().unwrap().iter().any(
            |diagnostic| { diagnostic["code"] == json!("phase-size-missing") }
        ));
        assert_eq!(legacy_value["plan"]["phases"][0]["size"], json!("small"));

        // Decisions validate through the same binding in every mode, with
        // additive wire fields and ordered schema rows.
        let decided = "---\ntier: tale\ntitle: Decided tale\ngoal: Decisions round-trip\nsize: small\ndecided_by: reviewer\ndecided_via: tui\ndecisions:\n  tui_note:\n    ask: Edit the TUI note?\n    default: false\n    memory:\n      - tui.md\n    answer: false\n  grouping:\n    ask: How to group?\n    choices:\n      mode: Group by mode\n      pane: Group by pane\n    default: mode\n    answer: pane\n---\n# Plan\nShip tui_note and grouping.\n> [!decision] tui_note\n> Covers the note edits.\n> [!decision] grouping = pane\n";
        let forbidden =
            py_plan_validate(py, decided, "tale", "authoring").unwrap();
        let forbidden_value = py_to_json_value(forbidden.bind(py)).unwrap();
        assert_eq!(forbidden_value["ok"], json!(false));
        assert!(forbidden_value["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diagnostic| {
                diagnostic["code"] == json!("decision-answer-forbidden")
            }));

        let archived =
            py_plan_validate(py, decided, "tale", "archived").unwrap();
        let archived_value = py_to_json_value(archived.bind(py)).unwrap();
        assert_eq!(archived_value["ok"], json!(true));
        assert_eq!(archived_value["schema_version"], json!(3));
        assert_eq!(
            archived_value["plan"]["decisions"][0]["memory"]["selectors"],
            json!(["tui.md"])
        );
        assert_eq!(
            archived_value["plan"]["decisions"][1]["choices"][0]["key"],
            json!("mode")
        );
        assert_eq!(
            archived_value["plan"]["decisions"][1]["answer"],
            json!("pane")
        );
        assert_eq!(
            archived_value["plan"]["decision_callouts"][0]["branch"],
            json!("yes")
        );
        assert_eq!(
            archived_value["plan"]["decision_callouts"][1]["key"],
            json!("pane")
        );
        assert_eq!(archived_value["plan"]["decided_by"], json!("reviewer"));
        assert_eq!(archived_value["plan"]["decided_via"], json!("tui"));

        // Plans without decisions serialize exactly as before.
        assert!(tale_value["plan"].get("decisions").is_none());
        assert!(tale_value["plan"].get("decision_callouts").is_none());
        assert!(tale_value["plan"].get("decided_by").is_none());

        for field_name in [
            "decisions",
            "decisions.<id>.ask",
            "decisions.<id>.choices",
            "decisions.<id>.default",
            "decisions.<id>.why",
            "decisions.<id>.memory",
            "decisions.<id>.requested",
            "decisions.<id>.corrects",
            "decided_by",
            "decided_via",
        ] {
            assert!(schema_value
                .as_array()
                .unwrap()
                .iter()
                .any(|field| field["name"] == json!(field_name)));
        }

        let error =
            py_plan_validate(py, content, "story", "authoring").unwrap_err();
        assert!(error.to_string().contains("unsupported plan tier"));

        // Warning-only asks keep their wire through the Python module.
        let warn_only = "---\ntier: tale\ntitle: T\ngoal: G\nsize: small\ndecisions:\n  grouping:\n    ask: How to group\n    choices:\n      pane: By pane\n      mode: By mode\n    default: pane\n---\n# Plan\nShip grouping.\n";
        let warned =
            py_plan_validate(py, warn_only, "tale", "authoring").unwrap();
        let warned_value = py_to_json_value(warned.bind(py)).unwrap();
        assert_eq!(warned_value["ok"], json!(true));
        assert!(warned_value["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|diagnostic| diagnostic["code"]
                == json!("decision-ask-not-question")));
        assert_eq!(
            warned_value["plan"]["decisions"][0]["id"],
            json!("grouping")
        );
        assert_eq!(
            warned_value["plan"]["decisions"][0]["choices"][1]["key"],
            json!("mode")
        );
    });
}

#[test]
fn plan_validation_binding_round_trips_the_commit_opt_out() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let epic = "---\ntier: epic\ntitle: Opt-out parity\ngoal: The binding carries the opt-out\nphases:\n  - id: code\n    title: Code\n    depends_on: []\n    description: Code section lands the change.\n    size: small\n  - id: verify\n    title: Verify\n    depends_on: [code]\n    description: Verify section only runs the smoke commands.\n    size: xsmall\n    expect_commit: false\n---\n# Plan\nShip it.\n";
        let result = py_plan_validate(py, epic, "epic", "authoring").unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["ok"], json!(true));
        assert!(value["plan"].get("expect_commit").is_none());
        assert!(value["plan"]["phases"][0].get("expect_commit").is_none());
        assert_eq!(value["plan"]["phases"][1]["expect_commit"], json!(false));

        let tale = "---\ntier: tale\ntitle: Verify only\ngoal: The smoke run passes\nsize: xsmall\nexpect_commit: false\n---\n# Plan\nRun the smoke commands.\n";
        let result = py_plan_validate(py, tale, "tale", "authoring").unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["ok"], json!(true));
        assert_eq!(value["plan"]["expect_commit"], json!(false));

        let schema = py_plan_frontmatter_schema(py, "epic").unwrap();
        let schema = py_to_json_value(schema.bind(py)).unwrap();
        let field = schema
            .as_array()
            .unwrap()
            .iter()
            .find(|field| field["name"] == json!("phases[].expect_commit"))
            .unwrap();
        assert_eq!(field["type"], json!("boolean (default true)"));
        assert_eq!(field["required"], json!(false));
    });
}

#[test]
fn plan_reference_bindings_round_trip_json_shapes() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("plans");
    let target = root.join("202608/plan.md");
    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, "# Plan\n").unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "plan_reference_parse",
            "plan_reference_render",
            "plan_reference_canonicalize",
            "plan_reference_resolve",
            "plan_reference_resolution_wire_schema_version",
        ] {
            assert!(module.getattr(name).is_ok(), "missing {name}");
        }

        let parsed =
            py_plan_reference_parse(py, "plan:202607/plan.md").unwrap();
        let parsed = py_to_json_value(parsed.bind(py)).unwrap();
        assert_eq!(parsed["kind"], json!("plan"));
        assert_eq!(parsed["legacy"], json!(false));
        assert_eq!(parsed["rendered"], json!("plan:202607/plan.md"));

        let alias =
            py_plan_reference_parse(py, "plans:202607/plan.md").unwrap();
        let alias = py_to_json_value(alias.bind(py)).unwrap();
        assert_eq!(alias["kind"], json!("plan"));
        assert_eq!(alias["legacy"], json!(false));
        assert_eq!(alias["rendered"], json!("plan:202607/plan.md"));

        assert_eq!(
            py_plan_reference_render("plans", "202607/plan.md").unwrap(),
            "plan:202607/plan.md"
        );
        assert_eq!(
            py_plan_reference_canonicalize(
                target.to_str().unwrap(),
                vec![root.to_string_lossy().into_owned()],
            )
            .unwrap()
            .as_deref(),
            Some("plan:202608/plan.md")
        );

        let resolved = py_plan_reference_resolve(
            py,
            "plan:202607/plan.md",
            vec![root.to_string_lossy().into_owned()],
        )
        .unwrap();
        let resolved = py_to_json_value(resolved.bind(py)).unwrap();
        assert_eq!(resolved["schema_version"], json!(1));
        assert_eq!(resolved["status"], json!("drifted"));
        assert_eq!(resolved["resolved_path"], json!(target.to_string_lossy()));
        assert_eq!(py_plan_reference_resolution_wire_schema_version(), 1);
    });
}

#[test]
fn sdd_artifact_link_bindings_match_core_contract() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let rendered = py_sdd_artifact_link_render(
            "PROMPT",
            "202607/prompts/example.md",
            "prompts/example.md",
        )
        .unwrap();
        assert_eq!(
            rendered,
            "- **PROMPT:** [202607/prompts/example.md](prompts/example.md)"
        );

        let document = format!("{rendered}\n\n# Plan\n");
        let parsed = py_sdd_artifact_link_parse(py, &document).unwrap();
        let parsed_value = py_to_json_value(parsed.bind(py)).unwrap();
        assert_eq!(parsed_value["kind"], json!("canonical"));
        assert_eq!(parsed_value["label"], json!("202607/prompts/example.md"));
        assert_eq!(parsed_value["target"], json!("prompts/example.md"));

        assert_eq!(parsed_value["body"], json!("# Plan\n"));

        let legacy = py_sdd_artifact_link_parse(
            py,
            "---\nprompt: 202607/prompts/example.md\n---\n# Plan\n",
        )
        .unwrap();
        let legacy_value = py_to_json_value(legacy.bind(py)).unwrap();
        assert_eq!(legacy_value["kind"], json!("legacy"));
        assert_eq!(
            legacy_value["legacy"]["reference"],
            json!("202607/prompts/example.md")
        );

        let updated = py_sdd_artifact_link_upsert(
            "# Plan\n",
            "PROMPT",
            "202607/prompts/example.md",
            "prompts/example.md",
            true,
            false,
        )
        .unwrap();
        assert_eq!(updated, format!("{rendered}\n\n# Plan\n"));

        assert!(py_sdd_artifact_link_render(
            "PROMPT",
            "202607/prompts/example.md",
            "https://example.com/prompts/example.md",
        )
        .is_ok());
    });
}

#[test]
fn sdd_plan_header_block_bindings_match_core_contract() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        assert_eq!(
            py_sdd_plan_header_block_wire_schema_version(),
            PLAN_HEADER_BLOCK_WIRE_SCHEMA_VERSION
        );
        let sections_obj = json_value_to_py(
                py,
                &json!([
                    {
                        "kind": "PROMPT",
                        "label": "202607/prompts/example.md",
                        "target": "prompts/example.md"
                    },
                    {
                        "kind": "BEAD",
                        "label": "sase-ai.8",
                        "target": "https://github.com/sase-org/sase--beads/blob/main/pages/sase-ai/sase-ai.8.md"
                    },
                    {
                        "kind": "COMMITS",
                        "entries": [{
                            "label": "699456a",
                            "target": "https://github.com/sase-org/sase/commit/699456a",
                            "trailing_text": "fix(parser): wrap safely"
                        }]
                    }
                ]),
            )
            .unwrap();
        let sections = sections_obj.bind(py).downcast::<PyList>().unwrap();
        let rendered = py_sdd_plan_header_block_render(sections).unwrap();
        assert!(rendered.contains("- **PROMPT:**"));
        assert!(rendered.contains("- **COMMITS:**"));

        let document = format!("{rendered}\n\n# Plan\n");
        let parsed = py_sdd_plan_header_block_parse(py, &document).unwrap();
        let parsed = py_to_json_value(parsed.bind(py)).unwrap();
        assert_eq!(parsed["schema_version"], json!(3));
        assert_eq!(parsed["sections"][1]["kind"], json!("BEAD"));
        assert_eq!(parsed["sections"][2]["kind"], json!("COMMITS"));

        let section_obj = json_value_to_py(
                py,
                &json!({
                    "kind": "PARENT",
                    "label": "202607/epic.md",
                    "target": "https://github.com/sase-org/sase--plans/blob/main/202607/epic.md"
                }),
            )
            .unwrap();
        let section = section_obj.bind(py).downcast::<PyDict>().unwrap();
        let updated = py_sdd_plan_header_block_upsert_section(
            &document, section, false, false,
        )
        .unwrap();
        assert!(updated.contains("- **PARENT:**"));

        let removed = py_sdd_plan_header_block_remove_section(
            &updated, "PARENT", false, false,
        )
        .unwrap();
        assert_eq!(removed, document);
    });
}

#[test]
fn plan_search_binding_accepts_explicit_document_corpora() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let temp = tempfile::tempdir().unwrap();
        let designs = temp.path().join("designs");
        fs::create_dir_all(designs.join("202607")).unwrap();
        fs::write(
            designs.join("202607").join("entry.md"),
            "# Binding design\n",
        )
        .unwrap();
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let kwargs = PyDict::new_bound(py);
        kwargs
            .set_item(
                "document_corpora",
                vec![(
                    designs.to_string_lossy().into_owned(),
                    "designs".to_string(),
                )],
            )
            .unwrap();

        let result = module
            .getattr("plan_search")
            .unwrap()
            .call((), Some(&kwargs))
            .unwrap();
        let value = py_to_json_value(&result).unwrap();

        assert_eq!(value[0]["plan"]["kind"], json!("designs"));
        assert_eq!(value[0]["plan"]["relpath"], json!("202607/entry.md"));
    });
}

#[test]
fn legend_plan_validation_schema_and_search_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let scalar_legend = "---\ntier: legend\ntitle: Legend parity\ngoal: Coordinate two child epics\nresearch: research:202612/program_research.md\nphases:\n  - id: core\n    title: Core architecture\n    depends_on: []\n    description: Core section ships the first epic.\n    size: xlarge\n  - id: surface\n    title: Surface integration\n    depends_on: [core]\n    description: Surface section ships the second epic.\n    size: xlarge\n  - id: docs\n    title: Docs\n    depends_on: [surface]\n    description: Docs section updates references.\n    size: small\n---\n# Legend\nShip it.\n";
        let scalar_result =
            py_plan_validate(py, scalar_legend, "legend", "authoring").unwrap();
        let scalar_value = py_to_json_value(scalar_result.bind(py)).unwrap();
        assert_eq!(scalar_value["schema_version"], json!(3));
        assert_eq!(scalar_value["ok"], json!(true));
        assert_eq!(scalar_value["plan"]["tier"], json!("legend"));
        assert_eq!(
            scalar_value["plan"]["research"],
            json!(["research:202612/program_research.md"])
        );
        assert_eq!(scalar_value["plan"]["phases"][0]["size"], json!("xlarge"));
        assert_eq!(scalar_value["plan"]["phases"][2]["size"], json!("small"));

        let list_legend = scalar_legend.replace(
            "research: research:202612/program_research.md\n",
            "research:\n  - research:202612/program_research.md\n  - docs/research/overview.md\n",
        );
        let list_result =
            py_plan_validate(py, &list_legend, "legend", "authoring").unwrap();
        let list_value = py_to_json_value(list_result.bind(py)).unwrap();
        assert_eq!(list_value["ok"], json!(true));
        assert_eq!(
            list_value["plan"]["research"],
            json!([
                "research:202612/program_research.md",
                "docs/research/overview.md"
            ])
        );

        let too_few_xl = scalar_legend.replace(
            "    size: xlarge\n  - id: docs",
            "    size: large\n  - id: docs",
        );
        let err_xl =
            py_plan_validate(py, &too_few_xl, "legend", "authoring").unwrap();
        let err_xl_value = py_to_json_value(err_xl.bind(py)).unwrap();
        assert_eq!(err_xl_value["ok"], json!(false));
        assert_eq!(
            err_xl_value["diagnostics"][0]["code"],
            json!("legend-too-few-xlarge-phases")
        );

        let launch_xl =
            py_plan_validate(py, &too_few_xl, "legend", "launch").unwrap();
        let launch_xl_value = py_to_json_value(launch_xl.bind(py)).unwrap();
        assert_eq!(launch_xl_value["ok"], json!(true));
        assert_eq!(
            launch_xl_value["diagnostics"][0]["severity"],
            json!("warning")
        );

        let missing_desc = scalar_legend
            .replace("    description: Docs section updates references.\n", "");
        let err_desc =
            py_plan_validate(py, &missing_desc, "legend", "authoring").unwrap();
        let err_desc_value = py_to_json_value(err_desc.bind(py)).unwrap();
        assert_eq!(err_desc_value["ok"], json!(false));
        assert_eq!(
            err_desc_value["diagnostics"][0]["code"],
            json!("legend-phase-description-missing")
        );

        let bad_url = scalar_legend.replace(
            "research: research:202612/program_research.md\n",
            "research: https://example.com/report\n",
        );
        let err_url =
            py_plan_validate(py, &bad_url, "legend", "authoring").unwrap();
        let err_url_value = py_to_json_value(err_url.bind(py)).unwrap();
        assert_eq!(err_url_value["ok"], json!(false));
        assert_eq!(
            err_url_value["diagnostics"][0]["code"],
            json!("research-url-not-allowed")
        );

        let epic = "---\ntier: epic\ntitle: Reasons\ngoal: Say what the plan took\nresearch:\n  - ref: research:202612/program_research.md\n    why: Sets the takeover rules\nphases:\n  - id: core\n    title: Core\n    depends_on: []\n    description: Core section.\n    size: small\n---\n# Epic\n";
        let epic_res = py_plan_validate(py, epic, "epic", "authoring").unwrap();
        let epic_value = py_to_json_value(epic_res.bind(py)).unwrap();
        assert_eq!(epic_value["ok"], json!(true));
        assert_eq!(epic_value["diagnostics"], json!([]));
        assert_eq!(
            epic_value["plan"]["research"],
            json!(["research:202612/program_research.md"])
        );
        assert_eq!(
            epic_value["plan"]["research_entries"],
            json!([{
                "ref": "research:202612/program_research.md",
                "why": "Sets the takeover rules"
            }])
        );

        let no_why = epic.replace("    why: Sets the takeover rules\n", "");
        let refused =
            py_plan_validate(py, &no_why, "epic", "authoring").unwrap();
        let refused = py_to_json_value(refused.bind(py)).unwrap();
        assert_eq!(refused["ok"], json!(false));
        assert_eq!(
            refused["diagnostics"][0]["code"],
            json!("research-why-missing")
        );
        let archived =
            py_plan_validate(py, &no_why, "epic", "archived").unwrap();
        let archived = py_to_json_value(archived.bind(py)).unwrap();
        assert_eq!(archived["ok"], json!(true));
        assert_eq!(archived["diagnostics"][0]["severity"], json!("warning"));
        assert!(archived["plan"].get("research").is_none());
        assert!(archived["plan"].get("research_entries").is_none());

        for tier in ["tale", "epic"] {
            let schema = py_plan_frontmatter_schema(py, tier).unwrap();
            let schema = py_to_json_value(schema.bind(py)).unwrap();
            assert!(schema.as_array().unwrap().iter().any(|field| {
                field["name"] == json!("research")
                    && field["required"] == json!(false)
            }));
        }

        let schema = py_plan_frontmatter_schema(py, "legend").unwrap();
        let schema_value = py_to_json_value(schema.bind(py)).unwrap();
        let fields = schema_value.as_array().unwrap();
        assert_eq!(fields[0]["type"], json!("tale | epic | legend"));
        assert!(fields.iter().any(|field| {
            field["name"] == json!("research")
                && field["required"] == json!(true)
        }));
        assert!(fields.iter().any(|field| {
            field["name"] == json!("phases[].description")
                && field["required"] == json!(true)
        }));

        let temp = tempfile::tempdir().unwrap();
        let sdd = temp.path().join("sdd");
        fs::create_dir_all(sdd.join("plans").join("202612")).unwrap();
        fs::write(
            sdd.join("plans").join("202612").join("epic.md"),
            "---\ntier: epic\n---\n# Epic\n",
        )
        .unwrap();
        fs::write(
            sdd.join("plans").join("202612").join("legend.md"),
            scalar_legend,
        )
        .unwrap();
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let kwargs = PyDict::new_bound(py);
        kwargs
            .set_item("repo_sdd_root", sdd.to_string_lossy().into_owned())
            .unwrap();
        kwargs
            .set_item("kinds", vec!["legend".to_string()])
            .unwrap();
        let search_res = module
            .getattr("plan_search")
            .unwrap()
            .call((), Some(&kwargs))
            .unwrap();
        let search_value = py_to_json_value(&search_res).unwrap();
        assert_eq!(search_value.as_array().unwrap().len(), 1);
        assert_eq!(search_value[0]["plan"]["kind"], json!("legend"));
        assert_eq!(
            search_value[0]["plan"]["relpath"],
            json!("plans/202612/legend.md")
        );
    });
}
