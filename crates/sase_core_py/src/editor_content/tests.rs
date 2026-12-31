use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use serde_json::json;

#[test]
fn prompt_stash_lifecycle_bindings_are_registered_and_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        assert_eq!(
            py_prompt_stash_lifecycle_wire_schema_version(),
            PROMPT_STASH_LIFECYCLE_WIRE_SCHEMA_VERSION
        );
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_editor_content(&module).unwrap();
        for name in [
            "prompt_stash_lifecycle_wire_schema_version",
            "read_prompt_stash_lifecycle",
            "trash_prompt_stash",
            "restore_prompt_stash",
            "purge_prompt_stash",
            "reconcile_prompt_stash_trash",
            "prompt_stash_archive_wire_schema_version",
            "read_prompt_stash_archive",
            "recover_prompt_stash_archive",
        ] {
            assert!(module.hasattr(name).unwrap(), "missing binding {name}");
        }
        assert_eq!(
            py_prompt_stash_archive_wire_schema_version(),
            PROMPT_STASH_ARCHIVE_WIRE_SCHEMA_VERSION
        );

        let temp = tempfile::tempdir().unwrap();
        let path = temp
            .path()
            .join("prompt_stash.jsonl")
            .to_string_lossy()
            .into_owned();
        let entry = json_value_to_py(
            py,
            &json!({
                "id": "bound",
                "created_at": "2026-06-16T01:02:03+00:00",
                "text": "bound draft",
                "frontmatter": "model: claude\n",
                "project": "proj-a",
                "source": "all",
                "pane_index": 1,
                "pinned": true,
                "cursor": {"pane_index": 1, "row": 2, "column": 3},
            }),
        )
        .unwrap();
        let entry = entry.bind(py).downcast::<PyDict>().unwrap();
        module
            .getattr("append_prompt_stash")
            .unwrap()
            .call1((path.clone(), entry))
            .unwrap();

        let trashed_at = "2026-09-26T14:00:00+00:00";
        let outcome = module
            .getattr("trash_prompt_stash")
            .unwrap()
            .call1((
                path.clone(),
                vec!["bound".to_string()],
                20_u64,
                trashed_at,
            ))
            .unwrap();
        let outcome = py_to_json_value(&outcome).unwrap();
        assert_eq!(outcome["schema_version"], json!(1));
        assert_eq!(outcome["changed"], json!(["bound"]));
        assert_eq!(outcome["evicted"], json!([]));
        assert_eq!(outcome["snapshot"]["active"], json!([]));
        assert_eq!(
            outcome["snapshot"]["trash"][0]["trashed_at"],
            json!(trashed_at)
        );
        assert_eq!(
            outcome["snapshot"]["trash"][0]["entry"]["cursor"],
            json!({"pane_index": 1, "row": 2, "column": 3})
        );

        let snapshot = module
            .getattr("read_prompt_stash_lifecycle")
            .unwrap()
            .call1((path.clone(),))
            .unwrap();
        let snapshot = py_to_json_value(&snapshot).unwrap();
        assert_eq!(snapshot["trash"][0]["entry"]["id"], json!("bound"));

        let outcome = module
            .getattr("restore_prompt_stash")
            .unwrap()
            .call1((path.clone(), vec!["bound".to_string()]))
            .unwrap();
        let outcome = py_to_json_value(&outcome).unwrap();
        assert_eq!(outcome["changed"], json!(["bound"]));
        assert_eq!(outcome["snapshot"]["active"][0]["id"], json!("bound"));

        let outcome = module
            .getattr("reconcile_prompt_stash_trash")
            .unwrap()
            .call1((path.clone(), 0_u64))
            .unwrap();
        assert_eq!(py_to_json_value(&outcome).unwrap()["evicted"], json!([]));

        module
            .getattr("trash_prompt_stash")
            .unwrap()
            .call1((
                path.clone(),
                vec!["bound".to_string()],
                20_u64,
                trashed_at,
            ))
            .unwrap();
        let outcome = module
            .getattr("purge_prompt_stash")
            .unwrap()
            .call1((path.clone(), vec!["bound".to_string()]))
            .unwrap();
        let outcome = py_to_json_value(&outcome).unwrap();
        assert_eq!(outcome["changed"], json!(["bound"]));
        assert_eq!(outcome["snapshot"]["trash"], json!([]));

        let snapshot = module
            .getattr("read_prompt_stash_archive")
            .unwrap()
            .call1((path.clone(), 20_u64))
            .unwrap();
        let snapshot = py_to_json_value(&snapshot).unwrap();
        assert_eq!(snapshot["schema_version"], json!(1));
        assert_eq!(snapshot["records"][0]["reason"], json!("purged"));
        assert_eq!(snapshot["records"][0]["entry"]["id"], json!("bound"));
        assert_eq!(snapshot["records"][0]["trashed_at"], json!(trashed_at));

        let outcome = module
            .getattr("recover_prompt_stash_archive")
            .unwrap()
            .call1((path.clone(), vec!["bound".to_string()]))
            .unwrap();
        let outcome = py_to_json_value(&outcome).unwrap();
        assert_eq!(outcome["changed"], json!(["bound"]));
        assert_eq!(outcome["snapshot"]["active"][0]["id"], json!("bound"));
    });
}

#[test]
fn prompt_stash_archive_bindings_round_trip_pop_and_overwrite() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_editor_content(&module).unwrap();
        let temp = tempfile::tempdir().unwrap();
        let path = temp
            .path()
            .join("prompt_stash.jsonl")
            .to_string_lossy()
            .into_owned();

        let entry = json_value_to_py(
            py,
            &json!({
                "id": "arch",
                "created_at": "2026-06-16T01:02:03+00:00",
                "text": "v1",
            }),
        )
        .unwrap();
        let entry = entry.bind(py).downcast::<PyDict>().unwrap();
        module
            .getattr("append_prompt_stash")
            .unwrap()
            .call1((path.clone(), entry))
            .unwrap();

        let updated = json_value_to_py(
            py,
            &json!({
                "id": "arch",
                "created_at": "2026-06-16T01:02:03+00:00",
                "text": "v2",
            }),
        )
        .unwrap();
        // rewrite takes a list; build it from the single dict.
        let list = PyList::new_bound(py, [updated]);
        module
            .getattr("rewrite_prompt_stash")
            .unwrap()
            .call1((path.clone(), list))
            .unwrap();

        let snapshot = module
            .getattr("read_prompt_stash_archive")
            .unwrap()
            .call1((path.clone(), 20_u64))
            .unwrap();
        let snapshot = py_to_json_value(&snapshot).unwrap();
        assert_eq!(snapshot["records"][0]["reason"], json!("overwritten"));
        assert_eq!(snapshot["records"][0]["entry"]["text"], json!("v1"));

        module
            .getattr("pop_prompt_stash")
            .unwrap()
            .call1((path.clone(), vec!["arch".to_string()]))
            .unwrap();
        let snapshot = module
            .getattr("read_prompt_stash_archive")
            .unwrap()
            .call1((path.clone(), 1_u64))
            .unwrap();
        let snapshot = py_to_json_value(&snapshot).unwrap();
        assert_eq!(snapshot["records"].as_array().unwrap().len(), 1);
        assert_eq!(snapshot["records"][0]["reason"], json!("popped"));
        assert_eq!(snapshot["stats"]["loaded_rows"], json!(2));
    });
}

#[test]
fn source_language_bindings_round_trip_wire_payloads() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        assert_eq!(
            py_source_language_wire_schema_version(),
            SOURCE_LANGUAGE_WIRE_SCHEMA_VERSION
        );
        assert_eq!(
            py_source_language_prefix_budget_bytes(),
            SOURCE_LANGUAGE_PREFIX_BUDGET_BYTES
        );

        let request = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "category": "raw_file",
                "logical_filename": "src/app.py",
                "prefix": null
            }),
        )
        .unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let selected = py_resolve_source_language(py, request).unwrap();
        let value = py_to_json_value(selected.bind(py)).unwrap();
        assert_eq!(value["schema_version"], json!(1));
        assert_eq!(value["language"], json!("python"));
        assert_eq!(value["reason"], json!("filename"));
        assert_eq!(value["supported_text"], json!(true));

        let hints = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "source_path": "/orig/app.py",
                "vcs_relpath": "docs/app.py",
                "resolved_path": "/objects/abc"
            }),
        )
        .unwrap();
        let hints = hints.bind(py).downcast::<PyDict>().unwrap();
        let filename = py_logical_source_filename(py, hints).unwrap();
        let filename = py_to_json_value(filename.bind(py)).unwrap();
        assert_eq!(filename, json!("/orig/app.py"));
    });
}

#[test]
fn memory_macro_bindings_expose_the_shared_contract() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        assert_eq!(py_memory_reference_name("glossary"), "memory/glossary");
        assert_eq!(
            py_memory_reference_stem("memory/glossary").as_deref(),
            Some("glossary")
        );
        assert_eq!(py_memory_reference_stem("glossary"), None);

        let layout = py_to_json_value(
            py_sase_content_layout(
                py,
                "/home/alice",
                Some("/repo"),
                None,
                Some("demo"),
            )
            .unwrap()
            .bind(py),
        )
        .unwrap();
        assert_eq!(layout["schema_version"], json!(7));
        assert_eq!(
            layout["memory_sources"][0]["paths"]["canonical"]["path"],
            json!("/repo/sase/memory")
        );
        assert_eq!(
            layout["memory_sources"][0]["paths"]["read_policy"],
            json!("error")
        );
        assert_eq!(layout["memory_sources"][1]["id"], json!("home_memory"));
        assert_eq!(py_skill_reference_name("plan", None), "skill/plan");
        assert_eq!(
            py_skill_reference_name("plan", Some("demo")),
            "demo/skill/plan"
        );

        let reserved = py_to_json_value(
            py_reserved_memory_namespace_issue(
                py,
                "config xprompt",
                "memory/glossary",
            )
            .unwrap()
            .bind(py),
        )
        .unwrap();
        assert_eq!(reserved["rule"], json!("reserved_namespace"));
        assert!(py_reserved_memory_namespace_issue(py, "src", "foo")
            .unwrap()
            .is_none(py));

        let bad_type = py_to_json_value(
            py_memory_note_issue(
                py,
                "sase/memory/notes.md",
                "notes",
                Some("dynamic"),
            )
            .unwrap()
            .bind(py),
        )
        .unwrap();
        assert_eq!(bad_type["rule"], json!("invalid_note_type"));
        assert!(py_memory_note_issue(
            py,
            "sase/memory/glossary.md",
            "glossary",
            Some("short")
        )
        .unwrap()
        .is_none(py));
    });
}

#[test]
fn inline_code_binding_returns_plain_byte_offset_tuples() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_inline_code_ranges, &module).unwrap(),
            )
            .unwrap();
        let value = module
            .getattr("inline_code_ranges")
            .unwrap()
            .call1(("é`值`/`ß`",))
            .unwrap();
        assert_eq!(py_to_json_value(&value).unwrap(), json!([[2, 7], [8, 12]]));
    });
}

#[test]
fn text_tail_binding_returns_plain_dict_and_counts_unicode_chars() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_tail_text_by_lines_and_chars, &module)
                    .unwrap(),
            )
            .unwrap();
        let value = module
            .getattr("tail_text_by_lines_and_chars")
            .unwrap()
            .call1(("alpha\nbeta\nééévalue", 2_usize, 7_usize))
            .unwrap();
        assert_eq!(
            py_to_json_value(&value).unwrap(),
            json!({
                "text": "éévalue",
                "omitted_lines": 1,
                "omitted_chars": 6
            })
        );
    });
}

#[test]
fn alternation_scan_binding_is_registered_and_uses_char_offsets() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_editor_content(&module).unwrap();
        assert!(module.hasattr("alternation_scan").unwrap());

        let value = module
            .getattr("alternation_scan")
            .unwrap()
            .call1(("foo%{bar | baz}qux",))
            .unwrap();
        assert_eq!(
            py_to_json_value(&value).unwrap(),
            json!([{
                "form": "brace",
                "marker_start": 3,
                "opener_end": 5,
                "close": 14,
                "separators": [9],
                "branch_names": [],
                "depth": 0,
            }])
        );

        let value = module
            .getattr("alternation_scan")
            .unwrap()
            .call1(("foo%{bar",))
            .unwrap();
        assert_eq!(
            py_to_json_value(&value).unwrap(),
            json!([{
                "form": "brace",
                "marker_start": 3,
                "opener_end": 5,
                "close": null,
                "separators": [],
                "branch_names": [],
                "depth": 0,
            }])
        );
    });
}

#[test]
fn alternation_scan_binding_converts_non_ascii_to_char_offsets() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_alternation_scan, &module).unwrap(),
            )
            .unwrap();
        // `é` is two bytes but one code point: the byte-based marker
        // would sit at 7, the code-point marker at 6.
        let value = module
            .getattr("alternation_scan")
            .unwrap()
            .call1(("héllo %{a | b} wörld",))
            .unwrap();
        assert_eq!(
            py_to_json_value(&value).unwrap(),
            json!([{
                "form": "brace",
                "marker_start": 6,
                "opener_end": 8,
                "close": 13,
                "separators": [10],
                "branch_names": [],
                "depth": 0,
            }])
        );

        // A multibyte branch name converts at its own span, proving
        // every span goes through the shared table.
        let value = module
            .getattr("alternation_scan")
            .unwrap()
            .call1(("%{☃=x | y}",))
            .unwrap();
        assert_eq!(
            py_to_json_value(&value).unwrap(),
            json!([{
                "form": "brace",
                "marker_start": 0,
                "opener_end": 2,
                "close": 9,
                "separators": [6],
                "branch_names": [[2, 3]],
                "depth": 0,
            }])
        );
    });
}

fn assist_entry(
    name: &str,
    tags: &[&str],
    task_dispatch: bool,
    extra_inputs: Vec<serde_json::Value>,
) -> serde_json::Value {
    let mut inputs = vec![
        json!({
            "name": "prompt",
            "type": "text",
            "required": true,
            "default_display": null,
            "position": 0,
            "repeatable": false,
            "keyword_only": false,
            "choices": []
        }),
        json!({
            "name": "bead_id",
            "type": "word",
            "required": false,
            "default_display": "null",
            "position": 1,
            "repeatable": false,
            "keyword_only": false,
            "choices": []
        }),
        json!({
            "name": "plan",
            "type": "bool",
            "required": false,
            "default_display": "false",
            "position": 2,
            "repeatable": false,
            "keyword_only": false,
            "choices": []
        }),
        json!({
            "name": "linker",
            "type": "bool",
            "required": false,
            "default_display": "false",
            "position": 3,
            "repeatable": false,
            "keyword_only": false,
            "choices": []
        }),
        json!({
            "name": "image",
            "type": "bool",
            "required": false,
            "default_display": "false",
            "position": 4,
            "repeatable": false,
            "keyword_only": false,
            "choices": []
        }),
        json!({
            "name": "diagrams",
            "type": "bool",
            "required": false,
            "default_display": "false",
            "position": 5,
            "repeatable": false,
            "keyword_only": false,
            "choices": []
        }),
        json!({
            "name": "audio",
            "type": "bool",
            "required": false,
            "default_display": "false",
            "position": 6,
            "repeatable": false,
            "keyword_only": false,
            "choices": []
        }),
    ];
    inputs.extend(extra_inputs);
    let mut entry = json!({
        "name": name,
        "display_label": name,
        "insertion": format!("#{name}"),
        "reference_prefix": "#",
        "kind": null,
        "source_bucket": "test",
        "project": null,
        "tags": tags,
        "input_signature": null,
        "inputs": inputs,
        "content_preview": null,
        "is_skill": false
    });
    if task_dispatch {
        entry["task_dispatch"] = json!({
            "prompt_input": "prompt",
            "bead_input": "bead_id",
            "delivery_kind": "research",
            "output_stores": ["research", "agents"],
            "plan_arg": "plan",
            "linker_args": ["linker", "image", "diagrams", "audio"]
        });
    }
    entry
}

fn block_request(
    text: &str,
    macros: Vec<serde_json::Value>,
) -> serde_json::Value {
    json!({
        "text": text,
        "project_targets": [{
            "key": "gh_org__dev",
            "name": "dev",
            "aliases": ["notes"],
            "workflow_type": "gh",
            "state": "enabled"
        }],
        "macros": macros
    })
}

#[test]
fn analyze_sase_block_swarm_syntax_requires_explicit_opt_in() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_editor_content(&module).unwrap();
        let analyze = module.getattr("analyze_sase_block").unwrap();
        let mut request = json!({
            "text": "%id:impl %{%m:opus | %m:sonnet}\n---\n%wait\n%m:haiku Review."
        });
        let call = |request: &serde_json::Value| {
            let dict = json_value_to_py(py, request).unwrap();
            py_to_json_value(&analyze.call1((dict,)).unwrap()).unwrap()
        };
        let legacy = call(&request);
        assert!(!legacy["diagnostics"].as_array().unwrap().is_empty());
        request["allow_swarms"] = json!(true);
        let result = call(&request);
        assert_eq!(result["schema_version"], json!(1));
        assert_eq!(result["step_count"], json!(2));
        assert_eq!(result["fork_count"], json!(1));
        assert_eq!(result["diagnostics"], json!([]));
    });
}

#[test]
fn analyze_sase_block_binding_round_trips_fixtures() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_editor_content(&module).unwrap();
        assert!(module.hasattr("analyze_sase_block").unwrap());
        assert_eq!(
            module
                .getattr("sase_block_analysis_wire_schema_version")
                .unwrap()
                .call0()
                .unwrap()
                .extract::<u32>()
                .unwrap(),
            SASE_BLOCK_ANALYSIS_WIRE_SCHEMA_VERSION
        );
        let analyze = module.getattr("analyze_sase_block").unwrap();
        let macros = vec![
            assist_entry("research_swarm", &[], true, Vec::new()),
            assist_entry("research_squad", &[], true, Vec::new()),
            json!({
                "name": "typed",
                "display_label": "typed",
                "insertion": "#typed",
                "reference_prefix": "#",
                "kind": null,
                "source_bucket": "test",
                "project": null,
                "tags": [],
                "input_signature": null,
                "inputs": [{
                    "name": "mode",
                    "type": "enum",
                    "required": true,
                    "default_display": null,
                    "position": 0,
                    "repeatable": false,
                    "keyword_only": false,
                    "choices": [
                        {"value": "fast", "label": "Fast"},
                        {"value": "deep", "label": "Deep"}
                    ]
                }],
                "content_preview": null,
                "is_skill": false
            }),
        ];

        let bare = json_value_to_py(
            py,
            &block_request("#research_swarm", macros.clone()),
        )
        .unwrap();
        let bare = analyze
            .call1((bare.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let bare = py_to_json_value(&bare).unwrap();
        assert_eq!(bare["schema_version"], json!(1));
        assert_eq!(bare["macros"][0]["name"], json!("research_swarm"));
        assert_eq!(bare["macros"][0]["is_dispatch"], json!(true));
        assert_eq!(bare["macros"][0]["prompt_omitted"], json!(true));
        assert_eq!(bare["macros"][0]["plan_requested"], json!(false));
        assert_eq!(bare["has_command_substitution"], json!(false));

        let planned = json_value_to_py(
            py,
            &block_request("#research_swarm(plan=true)", macros.clone()),
        )
        .unwrap();
        let planned = analyze
            .call1((planned.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let planned = py_to_json_value(&planned).unwrap();
        assert_eq!(planned["macros"][0]["plan_requested"], json!(true));

        let linked = json_value_to_py(
            py,
            &block_request("#research_swarm(image=true)", macros.clone()),
        )
        .unwrap();
        let linked = analyze
            .call1((linked.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let linked = py_to_json_value(&linked).unwrap();
        assert_eq!(linked["macros"][0]["linker_requested"], json!(true));

        let second = json_value_to_py(
            py,
            &block_request("#research_squad:: 日本語", macros.clone()),
        )
        .unwrap();
        let second = analyze
            .call1((second.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let second = py_to_json_value(&second).unwrap();
        assert_eq!(second["macros"][0]["name"], json!("research_squad"));
        assert_eq!(second["macros"][0]["framing"]["text"], json!("日本語"));

        let invalid =
            json_value_to_py(py, &block_request("#typed:nope", macros.clone()))
                .unwrap();
        let invalid = analyze
            .call1((invalid.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let invalid = py_to_json_value(&invalid).unwrap();
        let codes = invalid["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|diagnostic| diagnostic["code"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        assert!(
            codes.iter().any(|code| code == "invalid_macro_arg_choice"),
            "{codes:?}"
        );

        let mut with_bodies =
            block_request("%m:sonnet #research_swarm", macros.clone());
        with_bodies["macro_bodies"] = json!({"research_swarm": "%m:opus"});
        let with_bodies = json_value_to_py(py, &with_bodies).unwrap();
        let with_bodies = analyze
            .call1((with_bodies.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let with_bodies = py_to_json_value(&with_bodies).unwrap();
        assert_eq!(with_bodies["macros"][0]["sets_model"], json!(true));
        assert_eq!(
            with_bodies["diagnostics"][0]["code"],
            json!("multiple_models_in_sase_block")
        );

        let malformed = json_value_to_py(
            py,
            &block_request("#research_swarm:bar(baz)", macros.clone()),
        )
        .unwrap();
        let malformed = analyze
            .call1((malformed.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let malformed = py_to_json_value(&malformed).unwrap();
        let codes = malformed["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|diagnostic| diagnostic["code"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        assert!(
            codes.iter().any(|code| code == "malformed_macro_call"),
            "{codes:?}"
        );

        let mut undeclared_macros = macros;
        undeclared_macros.push(assist_entry(
            "three_phase",
            &[],
            false,
            Vec::new(),
        ));
        let mut undeclared =
            block_request("#three_phase", undeclared_macros.clone());
        undeclared["macro_bodies"] =
            json!({"three_phase": "Step 1\n---\nStep 2\n---\nStep 3"});
        let undeclared = json_value_to_py(py, &undeclared).unwrap();
        let undeclared = analyze
            .call1((undeclared.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let undeclared = py_to_json_value(&undeclared).unwrap();
        let undeclared_codes = undeclared["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["code"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        assert!(
            undeclared_codes
                .iter()
                .any(|c| c == "missing_task_dispatch"),
            "{undeclared_codes:?}"
        );

        let script_if = json_value_to_py(
            py,
            &block_request(
                "%if::\n```bash\nexit 1\n```\nFix it.",
                undeclared_macros.clone(),
            ),
        )
        .unwrap();
        let script_if = analyze
            .call1((script_if.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let script_if = py_to_json_value(&script_if).unwrap();
        let script_if_codes = script_if["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["code"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        assert!(
            script_if_codes
                .iter()
                .any(|c| c == "unsupported_if_directive"),
            "{script_if_codes:?}"
        );

        let proc_req = json_value_to_py(
            py,
            &block_request(
                "%proc(bash=\"echo hi\")",
                undeclared_macros.clone(),
            ),
        )
        .unwrap();
        let proc_res = analyze
            .call1((proc_req.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let proc_res = py_to_json_value(&proc_res).unwrap();
        let proc_codes = proc_res["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["code"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        assert!(
            proc_codes.iter().any(|c| c == "unsupported_proc_directive"),
            "{proc_codes:?}"
        );

        let static_if = json_value_to_py(
            py,
            &block_request("%if(should_run=true)\nFix it.", undeclared_macros),
        )
        .unwrap();
        let static_if = analyze
            .call1((static_if.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        let static_if = py_to_json_value(&static_if).unwrap();
        assert_eq!(static_if["diagnostics"], json!([]));
    });
}

fn dispatch_inputs(short: bool) -> serde_json::Value {
    let mut inputs = vec![
        serde_json::json!({"name": "prompt", "type": "text", "required": true, "default_display": null, "position": 0, "repeatable": false, "keyword_only": false, "choices": []}),
        serde_json::json!({"name": "bead_id", "type": "word", "required": false, "default_display": "null", "position": 1, "repeatable": false, "keyword_only": false, "choices": []}),
        serde_json::json!({"name": "plan", "type": "bool", "required": false, "default_display": "false", "position": 2, "repeatable": false, "keyword_only": false, "choices": []}),
        serde_json::json!({"name": "linker", "type": "bool", "required": false, "default_display": "false", "position": 3, "repeatable": false, "keyword_only": false, "choices": []}),
    ];
    if !short {
        inputs.push(serde_json::json!({"name": "image", "type": "bool", "required": false, "default_display": "false", "position": 4, "repeatable": false, "keyword_only": false, "choices": []}));
        inputs.push(serde_json::json!({"name": "diagrams", "type": "bool", "required": false, "default_display": null, "position": 5, "repeatable": false, "keyword_only": false, "choices": []}));
        inputs.push(serde_json::json!({"name": "audio", "type": "bool", "required": false, "default_display": "false", "position": 6, "repeatable": false, "keyword_only": false, "choices": []}));
    }
    serde_json::Value::Array(inputs)
}

#[test]
fn validate_task_dispatch_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_editor_content(&module).unwrap();
        assert!(module.hasattr("validate_task_dispatch").unwrap());
        let validate = module.getattr("validate_task_dispatch").unwrap();

        let call = |dispatch: serde_json::Value, inputs: serde_json::Value| {
            let request = json_value_to_py(py, &serde_json::json!({"task_dispatch": dispatch, "inputs": inputs})).unwrap();
            validate.call1((request.bind(py).downcast::<PyDict>().unwrap(),))
        };

        let good = serde_json::json!({"prompt_input": "prompt", "bead_input": "bead_id", "delivery_kind": "research", "output_stores": ["research", "agents"], "plan_arg": "plan", "linker_args": ["linker"]});
        let out = call(good, dispatch_inputs(true)).unwrap();
        let out = py_to_json_value(&out).unwrap();
        assert_eq!(out["delivery_kind"], serde_json::json!("research"));

        // Nullable diagrams default is accepted.
        let out = call(serde_json::json!({"prompt_input": "prompt", "bead_input": "bead_id", "delivery_kind": "research", "output_stores": ["research"], "plan_arg": "plan", "linker_args": ["linker"]}), dispatch_inputs(false)).unwrap();
        let out = py_to_json_value(&out).unwrap();
        assert_eq!(out["prompt_input"], serde_json::json!("prompt"));

        // Absent declaration is not an error.
        let request = json_value_to_py(
            py,
            &serde_json::json!({"inputs": dispatch_inputs(true)}),
        )
        .unwrap();
        let out = validate
            .call1((request.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        assert!(out.is_none());
        let request = json_value_to_py(py, &serde_json::json!({"task_dispatch": null, "inputs": dispatch_inputs(true)})).unwrap();
        let out = validate
            .call1((request.bind(py).downcast::<PyDict>().unwrap(),))
            .unwrap();
        assert!(out.is_none());

        // Error cases raise with core messages.
        for bad in [
            serde_json::json!({"prompt_input": "prompt"}),
            serde_json::json!({"prompt_input": "prompt", "bead_input": "bead_id", "delivery_kind": "research", "output_stores": ["research"], "plan_arg": "plan", "linker_args": ["linker", "linker"]}),
            serde_json::json!({"prompt_input": "prompt", "bead_input": "bead_id", "delivery_kind": "wrong", "output_stores": ["research"], "plan_arg": "plan", "linker_args": ["linker"]}),
            serde_json::json!({"prompt_input": "prompt", "bead_input": "bead_id", "delivery_kind": "research", "output_stores": ["other"], "plan_arg": "plan", "linker_args": ["linker"]}),
            serde_json::json!({"prompt_input": "missing", "bead_input": "bead_id", "delivery_kind": "research", "output_stores": ["research"], "plan_arg": "plan", "linker_args": ["linker"]}),
            serde_json::json!({"prompt_input": "prompt", "bead_input": "bead_id", "delivery_kind": "research", "output_stores": ["research"], "plan_arg": "plan", "linker_args": ["plan"]}),
            serde_json::json!("not-a-mapping"),
        ] {
            assert!(call(bad, dispatch_inputs(true)).is_err());
        }
    });
}
