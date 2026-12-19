use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use serde_json::json;
use std::fs;

#[test]
fn compose_snippet_catalog_binding_returns_plain_dict_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_compose_snippet_catalog, &module).unwrap(),
            )
            .unwrap();
        let templates = PyDict::new_bound(py);
        templates.set_item("foo", "foo #[helper] $1$0").unwrap();
        templates.set_item("helper", "helper $1$0").unwrap();

        let result = module
            .getattr("compose_snippet_catalog")
            .unwrap()
            .call1((templates,))
            .unwrap();
        let value = py_to_json_value(&result).unwrap();

        assert_eq!(
            value["templates"],
            json!({
                "Foo": "Foo helper $1 $2$0",
                "Helper": "Helper $1$0",
                "foo": "foo helper $1 $2$0",
                "helper": "helper $1$0"
            })
        );
        assert_eq!(
            value["alias_provenance"],
            json!({
                "Foo": "foo",
                "Helper": "helper"
            })
        );
        assert_eq!(
            value["triggers"],
            json!({
                "foo": {
                    "trigger": "foo",
                    "valid": true,
                    "reason": null
                },
                "helper": {
                    "trigger": "helper",
                    "valid": true,
                    "reason": null
                }
            })
        );
        assert_eq!(
            value["calls"],
            json!({
                "foo": [{
                    "authored_target": "helper",
                    "canonical_target": "helper",
                    "positional_args": [],
                    "span": {"start": 4, "end": 13},
                    "status": "resolved"
                }],
                "helper": []
            })
        );
        assert_eq!(
            value["outbound"],
            json!({
                "foo": ["helper"],
                "helper": []
            })
        );
        assert_eq!(
            value["inbound"],
            json!({
                "foo": [],
                "helper": ["foo"]
            })
        );
        assert_eq!(value["diagnostics"], json!([]));
    });
}

#[test]
fn validate_snippet_trigger_binding_returns_plain_dict_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_validate_snippet_trigger, &module).unwrap(),
            )
            .unwrap();

        let valid = module
            .getattr("validate_snippet_trigger")
            .unwrap()
            .call1(("fix_it2",))
            .unwrap();
        assert_eq!(
            py_to_json_value(&valid).unwrap(),
            json!({
                "trigger": "fix_it2",
                "valid": true,
                "reason": null
            })
        );

        let invalid = module
            .getattr("validate_snippet_trigger")
            .unwrap()
            .call1(("bad-name!",))
            .unwrap();
        assert_eq!(
            py_to_json_value(&invalid).unwrap(),
            json!({
                "trigger": "bad-name!",
                "valid": false,
                "reason": "invalid_characters"
            })
        );
    });
}

static SNIPSTOP_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn load_editor_snippet_catalog_binding_returns_plain_dict_shape() {
    let _lock = SNIPSTOP_ENV_LOCK.lock().unwrap();
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let xprompts = root.join("sase/xprompts");
        fs::create_dir_all(&xprompts).unwrap();
        fs::write(
            xprompts.join("fix.md"),
            "---\nsnippet: fixit\ndescription: Fix a bug\n---\nFix it",
        )
        .unwrap();
        let config_path = root.join("snippets.yml");
        fs::write(
            &config_path,
            "version: 1\nsettings:\n  chezmoi: false\nsnippets:\n  todo: TODO $1$0\n",
        )
        .unwrap();
        let prev = std::env::var_os("SNIPSTOP_CONFIG");
        unsafe {
            std::env::set_var("SNIPSTOP_CONFIG", &config_path);
        }

        let result = py_load_editor_snippet_catalog(
            py,
            None,
            Some(root.to_string_lossy().to_string()),
            true,
        )
        .unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        let triggers = value["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["trigger"].as_str().unwrap())
            .collect::<Vec<_>>();

        assert!(triggers.contains(&"fixit"));
        assert!(triggers.contains(&"Fixit"));
        assert!(triggers.contains(&"todo"));
        assert_eq!(value["result"]["status"], json!("success"));

        unsafe {
            if let Some(value) = prev {
                std::env::set_var("SNIPSTOP_CONFIG", value);
            } else {
                std::env::remove_var("SNIPSTOP_CONFIG");
            }
        }
    });
}

#[test]
fn filter_model_completion_entries_binding_returns_plain_dict_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_filter_model_completion_entries, &module)
                    .unwrap(),
            )
            .unwrap();
        let entries = json_value_to_py(
            py,
            &json!([
                model_completion_entry_json(
                    "claude-fable-5",
                    "model",
                    "claude",
                    ["fable"],
                    0,
                ),
                model_completion_entry_json("opus", "model", "claude", [], 0,),
                model_completion_entry_json(
                    "@scout",
                    "user_alias",
                    "",
                    ["scout"],
                    0,
                ),
                model_completion_entry_json(
                    "claude/",
                    "provider",
                    "claude",
                    [],
                    2,
                ),
            ]),
        )
        .unwrap();

        let scoped = module
            .getattr("filter_model_completion_entries")
            .unwrap()
            .call1((entries, "claude/fa"))
            .unwrap();
        let value = py_to_json_value(&scoped).unwrap();

        assert_eq!(
            value,
            json!([model_completion_entry_json(
                "claude/claude-fable-5",
                "model",
                "claude",
                ["fable"],
                0,
            )])
        );
        assert_eq!(value[0]["display"], json!("claude/claude-fable-5"));
    });
}

#[test]
fn filter_model_completion_entries_binding_rejects_malformed_rows() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let rows = json_value_to_py(py, &json!([{"value": "model"}]))
            .unwrap()
            .into_bound(py);
        let rows = rows.downcast::<PyList>().unwrap();
        let error = py_filter_model_completion_entries(py, rows, "")
            .unwrap_err()
            .to_string();
        assert!(error.contains("missing field"), "unexpected error: {error}");
    });
}

#[test]
fn model_shortcut_bindings_return_plain_dict_list_and_none_shapes() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_model_shortcut_context, &module).unwrap(),
            )
            .unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_model_shortcut_edit, &module).unwrap(),
            )
            .unwrap();
        module
            .add_function(
                wrap_pyfunction!(
                    py_filter_explicit_model_shortcut_entries,
                    &module
                )
                .unwrap(),
            )
            .unwrap();
        let entries = json_value_to_py(
            py,
            &json!([
                model_completion_entry_json(
                    "gpt-5.6-sol",
                    "model",
                    "codex",
                    ["gpt56sol"],
                    0,
                ),
                model_completion_entry_json(
                    "@large",
                    "user_alias",
                    "",
                    ["large"],
                    0,
                ),
                model_completion_entry_json(
                    "codex/",
                    "provider",
                    "codex",
                    [],
                    1,
                ),
            ]),
        )
        .unwrap();
        let position =
            json_value_to_py(py, &json!({"line": 0, "character": 7})).unwrap();

        let context = module
            .getattr("model_shortcut_context")
            .unwrap()
            .call1(("🙂 ==gp", position.clone_ref(py)))
            .unwrap();
        assert_eq!(
            py_to_json_value(&context).unwrap(),
            json!({
                "schema_version": 1,
                "kind": "model",
                "query": "gp",
                "token": "==gp",
                "caret": {"line": 0, "character": 7},
                "token_range": {
                    "start": {"line": 0, "character": 3},
                    "end": {"line": 0, "character": 7}
                },
                "replacement_range": {
                    "start": {"line": 0, "character": 3},
                    "end": {"line": 0, "character": 7}
                }
            })
        );

        let legacy_star_context = module
            .getattr("model_shortcut_context")
            .unwrap()
            .call1(("🙂 **gp", position.clone_ref(py)))
            .unwrap();
        assert!(legacy_star_context.is_none());

        let filtered = module
            .getattr("filter_explicit_model_shortcut_entries")
            .unwrap()
            .call1((entries.clone_ref(py), "codex/gp"))
            .unwrap();
        assert_eq!(
            py_to_json_value(&filtered).unwrap(),
            json!([model_completion_entry_json(
                "codex/gpt-5.6-sol",
                "model",
                "codex",
                ["gpt56sol"],
                0,
            )])
        );

        let scoped_position =
            json_value_to_py(py, &json!({"line": 0, "character": 13})).unwrap();
        let edit = module
            .getattr("model_shortcut_edit")
            .unwrap()
            .call1((
                "🙂 ==codex/gp",
                scoped_position.clone_ref(py),
                entries.clone_ref(py),
                "codex/gpt-5.6-sol",
            ))
            .unwrap();
        assert_eq!(
            py_to_json_value(&edit).unwrap(),
            json!({
                "schema_version": 1,
                "kind": "model",
                "value": "codex/gpt-5.6-sol",
                "replacement": "%m:codex/gpt-5.6-sol ",
                "edit": {
                    "range": {
                        "start": {"line": 0, "character": 3},
                        "end": {"line": 0, "character": 13}
                    },
                    "new_text": "%m:codex/gpt-5.6-sol "
                },
                "caret": {"line": 0, "character": 24},
                "status": "applied"
            })
        );

        let stale = module
            .getattr("model_shortcut_edit")
            .unwrap()
            .call1(("🙂 ==codex/gp", scoped_position, entries, "gpt-5.6-sol"))
            .unwrap();
        assert!(stale.is_none());

        let unsafe_entries =
            json_value_to_py(
                py,
                &json!([
                    model_completion_entry_json(
                        "gpt\u{0000}bad",
                        "model",
                        "codex",
                        [],
                        0,
                    ),
                    model_completion_entry_json(
                        "gpt bad",
                        "model",
                        "codex",
                        [],
                        0,
                    ),
                ]),
            )
            .unwrap();
        let unsafe_position =
            json_value_to_py(py, &json!({"line": 0, "character": 9})).unwrap();
        for unsafe_value in ["gpt\u{0000}bad", "gpt bad"] {
            let unsafe_edit = module
                .getattr("model_shortcut_edit")
                .unwrap()
                .call1((
                    "Use ==gpt",
                    unsafe_position.clone_ref(py),
                    unsafe_entries.clone_ref(py),
                    unsafe_value,
                ))
                .unwrap();
            assert!(
                unsafe_edit.is_none(),
                "unsafe selected value {unsafe_value:?}"
            );
        }
    });
}

#[test]
fn model_shortcut_binding_rejects_malformed_inputs() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let position_error =
            py_model_shortcut_context(py, "==", PyDict::new_bound(py).as_any())
                .unwrap_err()
                .to_string();
        assert!(
            position_error.contains("UTF-16 line/character"),
            "unexpected error: {position_error}"
        );

        let rows = json_value_to_py(py, &json!([{"value": "gpt-5"}]))
            .unwrap()
            .into_bound(py);
        let rows = rows.downcast::<PyList>().unwrap();
        let catalog_error =
            py_filter_explicit_model_shortcut_entries(py, rows, "")
                .unwrap_err()
                .to_string();
        assert!(
            catalog_error.contains("missing field"),
            "unexpected error: {catalog_error}"
        );
    });
}

#[test]
fn argument_colon_to_parentheses_binding_returns_plain_edit_or_none() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(
                    py_argument_colon_to_parentheses_edit,
                    &module
                )
                .unwrap(),
            )
            .unwrap();
        let position =
            json_value_to_py(py, &json!({"line": 0, "character": 3})).unwrap();
        let edit = module
            .getattr("argument_colon_to_parentheses_edit")
            .unwrap()
            .call1(("%q:", position.clone_ref(py)))
            .unwrap();
        assert_eq!(
            py_to_json_value(&edit).unwrap(),
            json!({
                "range": {
                    "start": {"line": 0, "character": 2},
                    "end": {"line": 0, "character": 3}
                },
                "new_text": ""
            })
        );

        let ordinary = module
            .getattr("argument_colon_to_parentheses_edit")
            .unwrap()
            .call1(("Note:", position.clone_ref(py)))
            .unwrap();
        assert!(ordinary.is_none());

        let malformed_position =
            json_value_to_py(py, &json!({"line": "0", "character": 3}))
                .unwrap();
        let error = module
            .getattr("argument_colon_to_parentheses_edit")
            .unwrap()
            .call1(("%q:", malformed_position))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("position is not a valid EditorPosition"),
            "unexpected error: {error}"
        );
    });
}

#[test]
fn argument_double_colon_to_parentheses_binding_returns_plain_edit_or_none() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(
                    py_argument_double_colon_to_parentheses_edit,
                    &module
                )
                .unwrap(),
            )
            .unwrap();
        let position =
            json_value_to_py(py, &json!({"line": 0, "character": 8})).unwrap();
        let edit = module
            .getattr("argument_double_colon_to_parentheses_edit")
            .unwrap()
            .call1(("#foo::  ", position.clone_ref(py)))
            .unwrap();
        assert_eq!(
            py_to_json_value(&edit).unwrap(),
            json!({
                "range": {
                    "start": {"line": 0, "character": 4},
                    "end": {"line": 0, "character": 8}
                },
                "new_text": "()::  "
            })
        );

        let ordinary = module
            .getattr("argument_double_colon_to_parentheses_edit")
            .unwrap()
            .call1(("%q::  ", position.clone_ref(py)))
            .unwrap();
        assert!(ordinary.is_none());

        let utf16_position =
            json_value_to_py(py, &json!({"line": 1, "character": 12})).unwrap();
        let utf16_edit = module
            .getattr("argument_double_colon_to_parentheses_edit")
            .unwrap()
            .call1(("é🙂\nText #foo:: ", utf16_position))
            .unwrap();
        assert_eq!(
            py_to_json_value(&utf16_edit).unwrap()["range"],
            json!({
                "start": {"line": 1, "character": 9},
                "end": {"line": 1, "character": 12}
            })
        );

        let malformed_position =
            json_value_to_py(py, &json!({"line": "0", "character": 8}))
                .unwrap();
        let error = module
            .getattr("argument_double_colon_to_parentheses_edit")
            .unwrap()
            .call1(("#foo::  ", malformed_position))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("position is not a valid EditorPosition"),
            "unexpected error: {error}"
        );
    });
}

#[test]
fn argument_list_continuation_binding_returns_plain_edit_or_none() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_argument_list_continuation_edit, &module)
                    .unwrap(),
            )
            .unwrap();

        let position =
            json_value_to_py(py, &json!({"line": 0, "character": 11})).unwrap();
        let edit = module
            .getattr("argument_list_continuation_edit")
            .unwrap()
            .call1(("#foo(bar=1)", position.clone_ref(py)))
            .unwrap();
        assert_eq!(
            py_to_json_value(&edit).unwrap(),
            json!({
                "range": {
                    "start": {"line": 0, "character": 10},
                    "end": {"line": 0, "character": 10}
                },
                "new_text": ","
            })
        );

        let empty_position =
            json_value_to_py(py, &json!({"line": 0, "character": 6})).unwrap();
        let empty = module
            .getattr("argument_list_continuation_edit")
            .unwrap()
            .call1(("#foo()", empty_position))
            .unwrap();
        assert_eq!(
            py_to_json_value(&empty).unwrap(),
            json!({
                "range": {
                    "start": {"line": 0, "character": 5},
                    "end": {"line": 0, "character": 5}
                },
                "new_text": ""
            })
        );

        let ordinary = module
            .getattr("argument_list_continuation_edit")
            .unwrap()
            .call1(("%q(a)", position.clone_ref(py)))
            .unwrap();
        assert!(ordinary.is_none());

        let utf16_position =
            json_value_to_py(py, &json!({"line": 0, "character": 15})).unwrap();
        let utf16 = module
            .getattr("argument_list_continuation_edit")
            .unwrap()
            .call1(("é🙂 #foo(bar=1)", utf16_position))
            .unwrap();
        assert_eq!(
            py_to_json_value(&utf16).unwrap()["range"],
            json!({
                "start": {"line": 0, "character": 14},
                "end": {"line": 0, "character": 14}
            })
        );

        let malformed_position =
            json_value_to_py(py, &json!({"line": "0", "character": 11}))
                .unwrap();
        let error = module
            .getattr("argument_list_continuation_edit")
            .unwrap()
            .call1(("#foo(bar=1)", malformed_position))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("position is not a valid EditorPosition"),
            "unexpected error: {error}"
        );
    });
}

#[test]
fn xprompt_spacer_to_parentheses_binding_round_trips_utf16() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(
                    py_macro_completion_spacer_to_parentheses_edit,
                    &module
                )
                .unwrap(),
            )
            .unwrap();
        let position =
            json_value_to_py(py, &json!({"line": 0, "character": 10})).unwrap();
        let record = json_value_to_py(
            py,
            &json!({
                "reference_text": "#optional",
                "reference_start": {"line": 0, "character": 0},
                "spacer_start": {"line": 0, "character": 9},
                "has_optional_inputs": true
            }),
        )
        .unwrap();
        let edit = module
            .getattr("macro_completion_spacer_to_parentheses_edit")
            .unwrap()
            .call1(("#optional ", position.clone_ref(py), record))
            .unwrap();
        assert_eq!(
            py_to_json_value(&edit).unwrap(),
            json!({
                "range": {
                    "start": {"line": 0, "character": 9},
                    "end": {"line": 0, "character": 10}
                },
                "new_text": ""
            })
        );

        let zero_input_record = json_value_to_py(
            py,
            &json!({
                "reference_text": "#plain",
                "reference_start": {"line": 0, "character": 0},
                "spacer_start": {"line": 0, "character": 6},
                "has_optional_inputs": false
            }),
        )
        .unwrap();
        let zero_position =
            json_value_to_py(py, &json!({"line": 0, "character": 7})).unwrap();
        let ordinary = module
            .getattr("macro_completion_spacer_to_parentheses_edit")
            .unwrap()
            .call1(("#plain ", zero_position, zero_input_record))
            .unwrap();
        assert!(ordinary.is_none());

        let utf16_position =
            json_value_to_py(py, &json!({"line": 1, "character": 15})).unwrap();
        let utf16_record = json_value_to_py(
            py,
            &json!({
                "reference_text": "#optional",
                "reference_start": {"line": 1, "character": 5},
                "spacer_start": {"line": 1, "character": 14},
                "has_optional_inputs": true
            }),
        )
        .unwrap();
        let utf16_edit = module
            .getattr("macro_completion_spacer_to_parentheses_edit")
            .unwrap()
            .call1(("é🙂\nText #optional ", utf16_position, utf16_record))
            .unwrap();
        assert_eq!(
            py_to_json_value(&utf16_edit).unwrap()["range"],
            json!({
                "start": {"line": 1, "character": 14},
                "end": {"line": 1, "character": 15}
            })
        );
    });
}

#[test]
fn macro_argument_spans_binding_returns_open_structural_spans() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_macro_argument_spans, &module).unwrap(),
            )
            .unwrap();

        let source = "#foo(key=42, other=true";
        let result = module
            .getattr("macro_argument_spans")
            .unwrap()
            .call1((source,))
            .unwrap();
        let value = py_to_json_value(&result).unwrap();
        let spans = value.as_array().unwrap();
        let has = |role: &str, raw: &str| {
            spans.iter().any(|span| {
                let start = span["start"].as_u64().unwrap() as usize;
                let end = span["end"].as_u64().unwrap() as usize;
                span["role"] == json!(role) && &source[start..end] == raw
            })
        };

        assert!(has("arg_delimiter", "("), "{spans:?}");
        assert!(has("arg_delimiter", ","), "{spans:?}");
        assert!(has("arg_key", "key"), "{spans:?}");
        assert!(has("arg_value_number", "42"), "{spans:?}");
        assert!(has("arg_key", "other"), "{spans:?}");
        assert!(has("arg_value_bool", "true"), "{spans:?}");
    });
}

#[test]
fn macro_bindings_are_canonical_and_legacy_names_are_absent() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        crate::sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("xprompt_argument_spans").is_err());
        assert!(module.getattr("resolve_xprompt_skill_definition").is_err());
        assert!(module
            .getattr("xprompt_skill_definition_wire_schema_version")
            .is_err());
        assert!(module
            .getattr("xprompt_completion_spacer_to_parentheses_edit")
            .is_err());

        let version: u64 = module
            .getattr("macro_skill_definition_wire_schema_version")
            .unwrap()
            .call0()
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(version, 1);

        let bad = PyDict::new_bound(py);
        let err = module
            .getattr("resolve_macro_skill_definition")
            .unwrap()
            .call1((&bad, py.None()))
            .unwrap_err()
            .to_string();
        assert!(err.contains("MacroSkillDefinitionRequestWire"), "{err}");
    });
}

#[test]
fn model_alias_shortcut_bindings_return_plain_dict_shapes() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_model_alias_shortcut_context, &module)
                    .unwrap(),
            )
            .unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_model_alias_shortcut_edit, &module)
                    .unwrap(),
            )
            .unwrap();
        let position =
            json_value_to_py(py, &json!({"line": 0, "character": 6})).unwrap();
        let entries = json_value_to_py(
            py,
            &json!([
                model_completion_entry_json("@large", "user_alias", "", [], 0,),
                model_completion_entry_json(
                    "@small",
                    "implicit_alias",
                    "",
                    [],
                    0,
                ),
                model_completion_entry_json(
                    "large-model",
                    "model",
                    "openai",
                    [],
                    0,
                ),
            ]),
        )
        .unwrap();

        let context = module
            .getattr("model_alias_shortcut_context")
            .unwrap()
            .call1(("🙂 =la", position.clone_ref(py)))
            .unwrap();
        assert_eq!(
            py_to_json_value(&context).unwrap(),
            json!({
                "schema_version": 1,
                "query": "la",
                "token": "=la",
                "caret": {"line": 0, "character": 6},
                "token_range": {
                    "start": {"line": 0, "character": 3},
                    "end": {"line": 0, "character": 6}
                },
                "replacement_range": {
                    "start": {"line": 0, "character": 3},
                    "end": {"line": 0, "character": 6}
                }
            })
        );

        let legacy_star_context = module
            .getattr("model_alias_shortcut_context")
            .unwrap()
            .call1(("🙂 *la", position.clone_ref(py)))
            .unwrap();
        assert!(legacy_star_context.is_none());

        let edit = module
            .getattr("model_alias_shortcut_edit")
            .unwrap()
            .call1((
                "🙂 =la",
                position.clone_ref(py),
                entries.clone_ref(py),
                "@large",
            ))
            .unwrap();
        assert_eq!(
            py_to_json_value(&edit).unwrap(),
            json!({
                "schema_version": 1,
                "alias": "@large",
                "replacement": "%m:@large ",
                "edit": {
                    "range": {
                        "start": {"line": 0, "character": 3},
                        "end": {"line": 0, "character": 6}
                    },
                    "new_text": "%m:@large "
                },
                "caret": {"line": 0, "character": 13},
                "status": "applied"
            })
        );

        let stale = module
            .getattr("model_alias_shortcut_edit")
            .unwrap()
            .call1(("🙂 =la", position, entries, "@small"))
            .unwrap();
        assert!(stale.is_none());
    });
}

#[test]
fn model_shortcut_edit_binding_reports_segment_replacement_edits() {
    // `%model:old Use =la` accepting `@large`: the binding round-trips the
    // multi-edit wire (trigger deletion plus destination replacement) as
    // plain dicts, and the `==` kind does the same for concrete models.
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_model_shortcut_edit, &module).unwrap(),
            )
            .unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_model_alias_shortcut_edit, &module)
                    .unwrap(),
            )
            .unwrap();
        let entries = json_value_to_py(
            py,
            &json!([
                model_completion_entry_json("@large", "user_alias", "", [], 0,),
                model_completion_entry_json("opus", "model", "claude", [], 0,),
            ]),
        )
        .unwrap();

        let alias_position =
            json_value_to_py(py, &json!({"line": 0, "character": 18})).unwrap();
        let alias_edit = module
            .getattr("model_alias_shortcut_edit")
            .unwrap()
            .call1((
                "%model:old Use =la",
                alias_position,
                entries.clone_ref(py),
                "@large",
            ))
            .unwrap();
        assert_eq!(
            py_to_json_value(&alias_edit).unwrap(),
            json!({
                "schema_version": 1,
                "alias": "@large",
                "replacement": "%m:@large ",
                "edit": {
                    "range": {
                        "start": {"line": 0, "character": 15},
                        "end": {"line": 0, "character": 18}
                    },
                    "new_text": ""
                },
                "caret": {"line": 0, "character": 10},
                "additional_edits": [
                    {
                        "range": {
                            "start": {"line": 0, "character": 0},
                            "end": {"line": 0, "character": 11}
                        },
                        "new_text": "%m:@large "
                    }
                ],
                "status": "applied"
            })
        );

        let model_position =
            json_value_to_py(py, &json!({"line": 0, "character": 19})).unwrap();
        let model_edit = module
            .getattr("model_shortcut_edit")
            .unwrap()
            .call1(("%model:old Use ==op", model_position, entries, "opus"))
            .unwrap();
        assert_eq!(
            py_to_json_value(&model_edit).unwrap(),
            json!({
                "schema_version": 1,
                "kind": "model",
                "value": "opus",
                "replacement": "%m:opus ",
                "edit": {
                    "range": {
                        "start": {"line": 0, "character": 15},
                        "end": {"line": 0, "character": 19}
                    },
                    "new_text": ""
                },
                "caret": {"line": 0, "character": 8},
                "additional_edits": [
                    {
                        "range": {
                            "start": {"line": 0, "character": 0},
                            "end": {"line": 0, "character": 11}
                        },
                        "new_text": "%m:opus "
                    }
                ],
                "status": "applied"
            })
        );
    });
}

#[test]
fn model_shortcut_edit_bindings_take_an_accept_mode() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_model_shortcut_edit, &module).unwrap(),
            )
            .unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_model_alias_shortcut_edit, &module)
                    .unwrap(),
            )
            .unwrap();
        let entries = json_value_to_py(
            py,
            &json!([
                model_completion_entry_json("@large", "user_alias", "", [], 0,),
                model_completion_entry_json("opus", "model", "claude", [], 0,),
            ]),
        )
        .unwrap();
        let call = |name: &str, text: &str, row: &str, mode: &str| {
            let position = json_value_to_py(
                py,
                &json!({"line": 0, "character": text.chars().count()}),
            )
            .unwrap();
            module
                .getattr(name)
                .unwrap()
                .call1((text, position, entries.clone_ref(py), row, mode))
                .map(|edit| py_to_json_value(&edit).unwrap())
        };

        let added = call(
            "model_alias_shortcut_edit",
            "%m:opus é =la",
            "@large",
            "add",
        )
        .unwrap();
        assert_eq!(added["status"], json!("applied"));
        assert_eq!(added["alias"], json!("@large"));
        assert_eq!(added["replacement"], json!("%m:%{opus | @large} "));
        assert_eq!(added["caret"], json!({"line": 0, "character": 20}));
        assert_eq!(added.get("message"), None);

        let present =
            call("model_shortcut_edit", "%m:opus é ==op", "opus", "add")
                .unwrap();
        assert_eq!(present["status"], json!("already_present"));
        assert_eq!(present["message"], json!("opus is already included"));
        assert_eq!(present.get("additional_edits"), None);

        let refused = call(
            "model_shortcut_edit",
            "%m(opus, small=haiku) ==op",
            "opus",
            "add",
        )
        .unwrap();
        let caret = json!({"line": 0, "character": 26});
        assert_eq!(refused["status"], json!("refused"));
        assert_eq!(
            refused["edit"],
            json!({"range": {"start": caret, "end": caret}, "new_text": ""})
        );
        assert_eq!(refused["caret"], caret);

        let error =
            call("model_shortcut_edit", "==op", "opus", "append").unwrap_err();
        assert!(error.to_string().contains("\"replace\" or \"add\""));
    });
}

#[test]
fn model_alias_shortcut_binding_rejects_malformed_position() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let error = py_model_alias_shortcut_context(
            py,
            "=",
            PyDict::new_bound(py).as_any(),
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("UTF-16 line/character"),
            "unexpected error: {error}"
        );
    });
}

#[test]
fn filter_model_alias_shortcut_entries_binding_restricts_to_alias_kinds() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(
                    py_filter_model_alias_shortcut_entries,
                    &module
                )
                .unwrap(),
            )
            .unwrap();
        let entries = json_value_to_py(
            py,
            &json!([
                model_completion_entry_json("@large", "user_alias", "", [], 0,),
                model_completion_entry_json(
                    "@launch",
                    "implicit_alias",
                    "",
                    [],
                    0,
                ),
                model_completion_entry_json(
                    "large-model",
                    "model",
                    "openai",
                    [],
                    0,
                ),
            ]),
        )
        .unwrap();

        let filtered = module
            .getattr("filter_model_alias_shortcut_entries")
            .unwrap()
            .call1((entries, "la"))
            .unwrap();

        assert_eq!(
            py_to_json_value(&filtered).unwrap(),
            json!([
                model_completion_entry_json("@large", "user_alias", "", [], 0,),
                model_completion_entry_json(
                    "@launch",
                    "implicit_alias",
                    "",
                    [],
                    0,
                ),
            ])
        );
    });
}

#[test]
fn filter_model_alias_shortcut_entries_binding_rejects_malformed_rows() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let rows = json_value_to_py(py, &json!([{"value": "@large"}]))
            .unwrap()
            .into_bound(py);
        let rows = rows.downcast::<PyList>().unwrap();
        let error = py_filter_model_alias_shortcut_entries(py, rows, "")
            .unwrap_err()
            .to_string();
        assert!(error.contains("missing field"), "unexpected error: {error}");
    });
}

#[test]
fn compose_snippet_catalog_binding_exposes_missing_and_cycle_graph() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_compose_snippet_catalog, &module).unwrap(),
            )
            .unwrap();
        let templates = PyDict::new_bound(py);
        templates.set_item("selfish", "#[selfish]$0").unwrap();
        templates.set_item("outer", "#[missing]$0").unwrap();
        templates.set_item("via_alias", "#[Selfish]$0").unwrap();

        let result = module
            .getattr("compose_snippet_catalog")
            .unwrap()
            .call1((templates,))
            .unwrap();
        let value = py_to_json_value(&result).unwrap();

        assert_eq!(value["calls"]["selfish"][0]["status"], json!("cycle"));
        assert_eq!(
            value["calls"]["selfish"][0]["canonical_target"],
            json!("selfish")
        );
        assert_eq!(value["calls"]["outer"][0]["status"], json!("missing"));
        assert_eq!(
            value["calls"]["via_alias"][0]["authored_target"],
            json!("Selfish")
        );
        assert_eq!(
            value["calls"]["via_alias"][0]["canonical_target"],
            json!("selfish")
        );
        assert_eq!(value["calls"]["via_alias"][0]["status"], json!("resolved"));
        assert_eq!(
            value["inbound"]["selfish"],
            json!(["selfish", "via_alias"])
        );
        let codes: Vec<&str> = value["diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["code"].as_str().unwrap())
            .collect();
        assert_eq!(codes, vec!["missing_target", "direct_cycle"]);
    });
}

fn model_completion_entry_json<const N: usize>(
    value: &str,
    kind: &str,
    provider: &str,
    aliases: [&str; N],
    provider_model_count: u64,
) -> JsonValue {
    json!({
        "value": value,
        "display": value,
        "description": "",
        "kind": kind,
        "provider": provider,
        "provider_display": "",
        "aliases": aliases.to_vec(),
        "alias_kind": "",
        "target_provider": "",
        "target_model": "",
        "target_effort": "",
        "provenance": "",
        "reference": "",
        "reference_effort": "",
        "selector_mode": "",
        "pool_available": 0,
        "pool_total": 0,
        "config_source": "",
        "bucket": "",
        "advisory_label": "",
        "advisory_severity": "",
        "provider_model_count": provider_model_count
    })
}

#[test]
fn apply_snippet_session_event_binding_drives_nesting_through_dicts() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_apply_snippet_session_event, &module)
                    .unwrap(),
            )
            .unwrap();
        let apply_event = |state: &PyObject, event: JsonValue| {
            let state_dict = json_value_to_py(
                py,
                &py_to_json_value(state.bind(py)).unwrap(),
            )
            .unwrap();
            let event_dict = json_value_to_py(py, &event).unwrap();
            let result = module
                .getattr("apply_snippet_session_event")
                .unwrap()
                .call1((state_dict, event_dict))
                .unwrap();
            py_to_json_value(&result).unwrap()
        };

        let empty_state: PyObject = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "stops": [],
                "index": 0,
                "sessions": [],
                "next_session_id": 0
            }),
        )
        .unwrap();

        let planned = apply_event(
            &empty_state,
            json!({
                "kind": "plan",
                "template": "foo $1 bar $2 baz $3 buz",
                "line_indent": "",
                "indent_continuation_lines": true
            }),
        );
        assert_eq!(planned["text"], json!("foo  bar  baz  buz"));
        assert_eq!(planned["tabstop_offsets"], json!([4, 9, 14, 18]));
        assert_eq!(
            planned["state"],
            json!({
                "schema_version": 1,
                "stops": [],
                "index": 0,
                "sessions": [],
                "next_session_id": 0
            }),
            "planning is stateless and must echo the input state back"
        );
        assert_eq!(planned["cursor_offset"], JsonValue::Null);

        let expanded_state: PyObject =
            json_value_to_py(py, &planned["state"]).unwrap();
        let expanded = apply_event(
            &expanded_state,
            json!({
                "kind": "expand",
                "range_start": 0,
                "range_end": 100,
                "tabstop_offsets": planned["tabstop_offsets"]
            }),
        );
        let after_expand: PyObject =
            json_value_to_py(py, &expanded["state"]).unwrap();

        let advanced = apply_event(&after_expand, json!({"kind": "advance"}));
        assert_eq!(advanced["cursor_offset"], json!(9));
        let after_advance: PyObject =
            json_value_to_py(py, &advanced["state"]).unwrap();

        let inner_planned = apply_event(
            &after_advance,
            json!({
                "kind": "plan",
                "template": "inner $1 done",
                "line_indent": "",
                "indent_continuation_lines": true
            }),
        );

        let nested = apply_event(
            &after_advance,
            json!({
                "kind": "expand",
                "range_start": 8,
                "range_end": 19,
                "tabstop_offsets": inner_planned["tabstop_offsets"]
            }),
        );
        let after_nest: PyObject =
            json_value_to_py(py, &nested["state"]).unwrap();

        let advanced_inner =
            apply_event(&after_nest, json!({"kind": "advance"}));
        assert_eq!(
            advanced_inner["cursor_offset"],
            json!(19),
            "inner's own last stop"
        );
        let after_inner_advance: PyObject =
            json_value_to_py(py, &advanced_inner["state"]).unwrap();

        let resumed =
            apply_event(&after_inner_advance, json!({"kind": "advance"}));
        assert_eq!(
            resumed["cursor_offset"],
            json!(14),
            "resumes outer's $3 after inner exhausts"
        );
    });
}

#[test]
fn apply_snippet_session_event_binding_substitutes_variables_from_a_dict() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_apply_snippet_session_event, &module)
                    .unwrap(),
            )
            .unwrap();

        let empty_state: PyObject = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "stops": [],
                "index": 0,
                "sessions": [],
                "next_session_id": 0
            }),
        )
        .unwrap();
        let state_dict = json_value_to_py(
            py,
            &py_to_json_value(empty_state.bind(py)).unwrap(),
        )
        .unwrap();
        let event_dict = json_value_to_py(
            py,
            &json!({
                "kind": "plan",
                "template": "the #{project}-$1 epic bead",
                "line_indent": "",
                "indent_continuation_lines": true,
                "variables": {"project": "sase"}
            }),
        )
        .unwrap();
        let result = module
            .getattr("apply_snippet_session_event")
            .unwrap()
            .call1((state_dict, event_dict))
            .unwrap();
        let value = py_to_json_value(&result).unwrap();

        assert_eq!(value["text"], json!("the sase- epic bead"));
        assert_eq!(value["tabstop_offsets"], json!([9, 19]));
    });
}

#[test]
fn apply_snippet_session_event_binding_rejects_malformed_input() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_apply_snippet_session_event, &module)
                    .unwrap(),
            )
            .unwrap();

        let valid_state = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "stops": [],
                "index": 0,
                "sessions": [],
                "next_session_id": 0
            }),
        )
        .unwrap();
        let malformed_state =
            json_value_to_py(py, &json!({"stops": []})).unwrap();
        let advance_event =
            json_value_to_py(py, &json!({"kind": "advance"})).unwrap();
        let unknown_kind_event =
            json_value_to_py(py, &json!({"kind": "teleport"})).unwrap();

        let call = |state: &PyObject, event: &PyObject| {
            module
                .getattr("apply_snippet_session_event")
                .unwrap()
                .call1((state, event))
        };

        assert!(
            call(&malformed_state, &advance_event).is_err(),
            "missing required state fields must be rejected"
        );
        assert!(
            call(&valid_state, &unknown_kind_event).is_err(),
            "an unrecognized event kind must be rejected"
        );
    });
}

#[test]
fn apply_snippet_session_event_binding_round_trips_rich_placeholder_lengths() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_apply_snippet_session_event, &module)
                    .unwrap(),
            )
            .unwrap();
        let state = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "stops": [],
                "index": 0,
                "sessions": [],
                "next_session_id": 0
            }),
        )
        .unwrap();
        let event = json_value_to_py(
            py,
            &json!({
                "kind": "plan_rich",
                "template": "Hello, ${1:team}!$0",
                "line_indent": "",
                "indent_continuation_lines": true,
                "variables": {}
            }),
        )
        .unwrap();
        let planned = module
            .getattr("apply_snippet_session_event")
            .unwrap()
            .call1((state, event))
            .unwrap();
        let planned = py_to_json_value(&planned).unwrap();
        assert_eq!(planned["text"], json!("Hello, team!"));
        assert_eq!(planned["stops"][0]["location"], json!(7));
        assert_eq!(planned["stops"][0]["length"], json!(4));

        let event = json_value_to_py(
            py,
            &json!({
                "kind": "expand_rich",
                "range_start": 10,
                "range_end": 22,
                "stops": planned["stops"]
            }),
        )
        .unwrap();
        let planned_state = json_value_to_py(py, &planned["state"]).unwrap();
        let expanded = module
            .getattr("apply_snippet_session_event")
            .unwrap()
            .call1((planned_state, event))
            .unwrap();
        let expanded = py_to_json_value(&expanded).unwrap();
        assert_eq!(expanded["cursor_offset"], json!(17));
        assert_eq!(expanded["cursor_length"], json!(4));
        assert_eq!(expanded["state"]["stops"][0]["length"], json!(4));

        let advance_event =
            json_value_to_py(py, &json!({ "kind": "advance" })).unwrap();
        let expanded_state = json_value_to_py(py, &expanded["state"]).unwrap();
        let advanced = module
            .getattr("apply_snippet_session_event")
            .unwrap()
            .call1((expanded_state, advance_event))
            .unwrap();
        let advanced = py_to_json_value(&advanced).unwrap();
        assert_eq!(advanced["cursor_offset"], json!(22));
        assert_eq!(advanced["cursor_length"], json!(0));

        let retreat_event =
            json_value_to_py(py, &json!({ "kind": "retreat" })).unwrap();
        let advanced_state = json_value_to_py(py, &advanced["state"]).unwrap();
        let retreated = module
            .getattr("apply_snippet_session_event")
            .unwrap()
            .call1((advanced_state, retreat_event))
            .unwrap();
        let retreated = py_to_json_value(&retreated).unwrap();
        assert_eq!(retreated["cursor_length"], json!(4));

        let edit_event = json_value_to_py(
            py,
            &json!({
                "kind": "apply_edit",
                "edit_start": 17,
                "edit_end": 21,
                "inserted_len": 5
            }),
        )
        .unwrap();
        let retreated_state =
            json_value_to_py(py, &retreated["state"]).unwrap();
        let edited = module
            .getattr("apply_snippet_session_event")
            .unwrap()
            .call1((retreated_state, edit_event))
            .unwrap();
        let edited = py_to_json_value(&edited).unwrap();
        assert_eq!(edited["state"]["stops"][0]["length"], json!(5));

        let stopless_event = json_value_to_py(
            py,
            &json!({
                "kind": "expand_rich",
                "range_start": 12,
                "range_end": 15,
                "stops": []
            }),
        )
        .unwrap();
        let edited_state_for_stopless =
            json_value_to_py(py, &edited["state"]).unwrap();
        let stopless = module
            .getattr("apply_snippet_session_event")
            .unwrap()
            .call1((edited_state_for_stopless, stopless_event))
            .unwrap();
        let stopless = py_to_json_value(&stopless).unwrap();
        let stopless_obj = stopless.as_object().unwrap();
        assert_eq!(stopless_obj.get("cursor_offset"), Some(&json!(null)));
        assert_eq!(stopless_obj.get("cursor_length"), Some(&json!(null)));
        assert_eq!(stopless["state"], edited["state"]);

        let advance_after_stopless_event =
            json_value_to_py(py, &json!({ "kind": "advance" })).unwrap();
        let stopless_state = json_value_to_py(py, &stopless["state"]).unwrap();
        let advanced_after_stopless = module
            .getattr("apply_snippet_session_event")
            .unwrap()
            .call1((stopless_state, advance_after_stopless_event))
            .unwrap();
        let advanced_after_stopless =
            py_to_json_value(&advanced_after_stopless).unwrap();
        assert_eq!(advanced_after_stopless["cursor_offset"], json!(23));
        assert_eq!(advanced_after_stopless["cursor_length"], json!(0));

        let nested_event = json_value_to_py(
            py,
            &json!({
                "kind": "expand_rich",
                "range_start": 18,
                "range_end": 20,
                "stops": [{ "index": 1, "location": 0, "length": 0 }]
            }),
        )
        .unwrap();
        let edited_state = json_value_to_py(py, &edited["state"]).unwrap();
        let nested = module
            .getattr("apply_snippet_session_event")
            .unwrap()
            .call1((edited_state, nested_event))
            .unwrap();
        let nested = py_to_json_value(&nested).unwrap();
        assert_eq!(nested["state"]["sessions"].as_array().unwrap().len(), 2);
    });
}

#[test]
fn snipstop_python_bindings_load_scope_and_validate_suffix_triggers() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_load_snipstop_catalog, &module).unwrap(),
            )
            .unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_validate_snippet_trigger_for_mode, &module)
                    .unwrap(),
            )
            .unwrap();

        let temp = tempfile::tempdir().unwrap();
        let config_path = temp.path().join("snippets.yml");
        fs::write(
            &config_path,
            "version: 1\nsnippets:\n  demo: 'Hello $1$0'\n  --:\n    body: '—$0'\n    match: suffix\nscopes:\n  sase:\n    greet: 'Hello ${1:team}!$0'\n",
        )
        .unwrap();
        let request = json_value_to_py(
            py,
            &json!({ "config_path": config_path, "project_dir": temp.path() }),
        )
        .unwrap();
        let loaded = module
            .getattr("load_snipstop_catalog")
            .unwrap()
            .call1((request,))
            .unwrap();
        let loaded = py_to_json_value(&loaded).unwrap();
        assert!(loaded["entries"].as_array().unwrap().iter().any(|entry| {
            entry["trigger"] == "greet" && entry["scope"] == "sase"
        }));
        assert!(loaded["entries"].as_array().unwrap().iter().any(|entry| {
            entry["trigger"] == "--" && entry["match_mode"] == "suffix"
        }));

        let validation = module
            .getattr("validate_snippet_trigger_for_mode")
            .unwrap()
            .call1(("--", "suffix"))
            .unwrap();
        assert_eq!(
            py_to_json_value(&validation).unwrap()["valid"],
            json!(true)
        );
    });
}

#[test]
fn register_editor_completion_exposes_the_snipstop_wire_surface() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_editor_completion(&module).unwrap();
        for name in [
            "snipstop_wire_schema_version",
            "validate_snippet_trigger_for_mode",
            "resolve_snipstop_config_path",
            "resolve_snipstop_write_target",
            "snipstop_content_digest",
            "load_snipstop_catalog",
            "plan_snipstop_upsert",
            "plan_snipstop_delete",
            "plan_snipstop_move",
            "apply_snipstop_upsert",
            "apply_snipstop_delete",
            "apply_snipstop_move",
            "retry_snipstop_chezmoi_apply",
            "render_snipstop_entry_yaml",
            "snipstop_lookup_trigger",
        ] {
            assert!(module.hasattr(name).unwrap(), "missing binding {name}");
        }
    });
}

#[test]
fn catalog_options_accept_only_macro_keys() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let temp = tempfile::tempdir().unwrap();
        let macros_dir = temp.path().join("macros");
        std::fs::create_dir_all(&macros_dir).unwrap();

        // Macro keys are accepted.
        let options = PyDict::new_bound(py);
        options
            .set_item(
                "package_macros_dir",
                macros_dir.to_string_lossy().to_string(),
            )
            .unwrap();
        let parsed = macro_catalog_options_from_py(Some(&options)).unwrap();
        assert_eq!(parsed.package_macros_dir, Some(macros_dir.clone()));
        assert!(parsed.accept_legacy_xprompt_names);

        // Retired xprompt keys are rejected. // legacy xprompt spelling
        let options = PyDict::new_bound(py);
        options.set_item("package_xprompts_dir", "a").unwrap();
        assert!(macro_catalog_options_from_py(Some(&options)).is_err());

        let options = PyDict::new_bound(py);
        options.set_item("default_xprompts_dir", "a").unwrap();
        assert!(macro_catalog_options_from_py(Some(&options)).is_err());

        let retired = PyDict::new_bound(py);
        retired
            .set_item(
                "plugin_xprompt_dirs",
                json_value_to_py(py, &json!({})).unwrap(),
            )
            .unwrap();
        assert!(macro_catalog_options_from_py(Some(&retired)).is_err());

        // Policy defaults true and is settable.
        assert!(
            macro_catalog_options_from_py(None)
                .unwrap()
                .accept_legacy_xprompt_names
        );
        let options = PyDict::new_bound(py);
        options
            .set_item("accept_legacy_xprompt_names", false)
            .unwrap();
        assert!(
            !macro_catalog_options_from_py(Some(&options))
                .unwrap()
                .accept_legacy_xprompt_names
        );
    });
}
