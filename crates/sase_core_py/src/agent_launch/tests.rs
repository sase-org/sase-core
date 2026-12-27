use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use serde_json::{json, Value};

#[test]
fn hold_directive_bindings_collect_format_and_expand() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let occurrences_obj = json_value_to_py(
                py,
                &json!([
                    {
                        "source": "%hold:reviewer,planner",
                        "source_span": [0, 22],
                        "args": [{"value": "reviewer,planner"}],
                        "has_plus_suffix": false
                    },
                    {
                        "source": "%hold(pending, future, hood=sase-11l, ttl=5m, scope=host)",
                        "source_span": [23, 84],
                        "args": [
                            {"value": "pending"},
                            {"value": "future"},
                            {"name": "hood", "value": "sase-11l"},
                            {"name": "ttl", "value": "5m"},
                            {"name": "scope", "value": "host"}
                        ],
                        "has_plus_suffix": false
                    }
                ]),
            )
            .unwrap();

        let result =
            py_collect_hold_fields(py, occurrences_obj.bind(py), None).unwrap();
        let result_value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(result_value["errors"], json!([]));
        assert_eq!(
            result_value["fields"]["names"],
            json!(["planner", "reviewer"])
        );
        assert_eq!(result_value["fields"]["pending"], json!(true));
        assert_eq!(result_value["fields"]["future"], json!(true));
        assert_eq!(result_value["fields"]["ttl_seconds"], json!(300));

        let fields_obj = json_value_to_py(py, &result_value["fields"]).unwrap();
        let formatted = py_format_hold_directive(fields_obj.bind(py)).unwrap();
        assert_eq!(
                formatted.as_deref(),
                Some(
                    "%hold(planner, reviewer, pending, future, hood=sase-11l, ttl=5m, scope=host)"
                )
            );

        let selectors = py_hold_fields_to_selectors(
            py,
            fields_obj.bind(py),
            Some(vec!["artifact/a".to_string(), "artifact/a".to_string()]),
            None,
        )
        .unwrap();
        let selectors_value = py_to_json_value(selectors.bind(py)).unwrap();
        assert_eq!(selectors_value["names"], json!(["planner", "reviewer"]));
        assert_eq!(
            selectors_value["agent_sessions"],
            json!(["planner", "reviewer"])
        );
        assert_eq!(selectors_value["hoods"], json!(["sase-11l"]));
        assert_eq!(selectors_value["artifact_dirs"], json!(["artifact/a"]));
    });
}

#[test]
fn auto_directive_bindings_classify_and_describe_vocabulary() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        crate::sase_core_rs(py, &module).unwrap();
        assert!(
            module.getattr("classify_auto_directive").is_ok(),
            "missing classify_auto_directive"
        );
        assert!(
            module.getattr("auto_directive_vocabulary").is_ok(),
            "missing auto_directive_vocabulary"
        );

        let vocabulary = py_auto_directive_vocabulary(py).unwrap();
        let vocabulary_value = py_to_json_value(vocabulary.bind(py)).unwrap();
        assert_eq!(vocabulary_value["modes"], json!(["plan", "tale", "epic"]));
        assert_eq!(vocabulary_value["manual_values"], json!(["manual", "off"]));
        assert_eq!(vocabulary_value["diagnostic_code"], json!("invalid-auto"));

        let classify = |form: &str, value: &str, spelling: &str| {
            let request = json_value_to_py(
                py,
                &json!({
                    "form": form,
                    "value": value,
                    "spelling": spelling,
                }),
            )
            .unwrap();
            py_classify_auto_directive(py, request.bind(py))
                .map(|result| py_to_json_value(result.bind(py)).unwrap())
        };
        let bare = classify("bare", "", "%auto").unwrap();
        assert_eq!(bare["enabled"], json!(true));
        assert_eq!(bare["mode"], json!("plan"));
        assert_eq!(bare["argument"], json!(null));
        let tale = classify("colon", "tale", "%auto:tale").unwrap();
        assert_eq!(tale["enabled"], json!(true));
        assert_eq!(tale["mode"], json!("tale"));
        assert_eq!(tale["argument"], json!("tale"));
        let manual = classify("colon", "off", "%auto:off").unwrap();
        assert_eq!(manual["enabled"], json!(false));
        assert_eq!(manual["mode"], json!(null));
        assert_eq!(manual["argument"], json!(null));

        let err = classify("paren", "", "%auto(plan=ask)").unwrap_err();
        assert!(err.to_string().contains("%auto(plan=ask)"));
        let err = classify("colon", "foo", "%auto:foo").unwrap_err();
        assert!(err.to_string().contains("%auto:foo"));
    });
}

#[test]
fn standalone_named_proc_validator_has_no_legacy_binding_name() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        crate::sase_core_rs(py, &module).unwrap();
        assert!(
            module
                .getattr("validate_standalone_named_proc_name")
                .is_ok(),
            "missing validate_standalone_named_proc_name"
        );
        assert!(
            module
                .getattr("validate_standalone_proc_shell_name")
                .is_err(),
            "legacy validate_standalone_proc_shell_name must stay unregistered"
        );

        py_validate_standalone_named_proc_name(Some("checks")).unwrap();
        let err = py_validate_standalone_named_proc_name(Some("agent--checks"))
            .unwrap_err();
        assert!(err.to_string().contains("`--`"));
    });
}

#[test]
fn prompt_proc_origin_returns_canonical_and_legacy_is_absent() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        crate::sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("xprompt_proc_origin").is_err());
        let new: String = module
            .getattr("prompt_proc_origin")
            .unwrap()
            .call0()
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(new, "prompt-proc");
    });
}

#[test]
fn pin_and_checked_release_claim_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        crate::sase_core_rs(py, &module).unwrap();
        let content =
            "RUNNING:\n  #17 | 111 | run | demo | 20260501120000\n\n\nNAME: demo\n";
        let owner = json_value_to_py(
            py,
            &json!({
                "workspace_num": 17,
                "workflow": "run",
                "cl_name": "demo",
                "artifacts_timestamp": "20260501120000",
                "pid": 111
            }),
        )
        .unwrap();
        let pin = module
            .getattr("plan_pin_workspace_claim_from_content")
            .unwrap()
            .call1((content, owner.bind(py)))
            .unwrap();
        let pin_value = py_to_json_value(&pin).unwrap();
        assert_eq!(pin_value["outcome"]["success"], json!(true));
        assert!(pin_value["content"].as_str().unwrap().contains("PINNED"));

        let release = module
            .getattr("plan_checked_release_workspace_claim_from_content")
            .unwrap()
            .call1((content, owner.bind(py)))
            .unwrap();
        let release_value = py_to_json_value(&release).unwrap();
        assert_eq!(release_value["outcome"]["success"], json!(true));
        assert!(!release_value["content"]
            .as_str()
            .unwrap()
            .contains("RUNNING:"));
    });
}

#[test]
fn next_admission_actions_binding_keeps_old_callers_on_launch_time_waits() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let unit = |logical_id: &str, source_order: u32, waits: Value| {
            json!({
                "logical_id": logical_id,
                "source_order": source_order,
                "waits": waits,
                "payload": {"kind": "agent", "prompt": "Do work"}
            })
        };
        let wait = json!({"kind": "logical", "logical_id": "unit-1"});
        let plan = json!({
            "schema_version": 2,
            "launch_kind": "multi_prompt",
            "units": [
                unit("unit-1", 0, json!([])),
                unit("unit-2", 1, json!([wait.clone()]))
            ],
            "content_digest": "d".repeat(64)
        });
        let states = json!({
            "unit-1": {
                "logical_id": "unit-1",
                "phase": "launched",
                "identity": "builder",
                "last_seq": 1
            },
            "unit-2": {
                "logical_id": "unit-2",
                "phase": "waiting",
                "last_seq": 2
            }
        });
        let next_actions =
            wrap_pyfunction_bound!(py_next_admission_actions, py)
                .unwrap()
                .into_any();
        let call = |facts: Value, settled: Option<bool>| {
            let arguments = [&plan, &states, &facts, &json!([])]
                .map(|value| json_value_to_py(py, value).unwrap());
            let keywords = pyo3::types::PyDict::new_bound(py);
            if let Some(settled) = settled {
                keywords.set_item("require_settled_waits", settled).unwrap();
            }
            let [plan, states, facts, holds] = arguments;
            let actions = next_actions
                .call((plan, states, facts, holds), Some(&keywords))
                .unwrap();
            py_to_json_value(&actions).unwrap()
        };

        let released_caller = call(json!([]), None);
        assert_eq!(released_caller[0]["kind"], json!("eligible"));
        assert_eq!(
            released_caller[0]["waited_outcomes"][0]["outcome"],
            json!("launched")
        );

        assert_eq!(call(json!([]), Some(true)), json!([]));
        let fact = json!({
            "target": wait,
            "resolved": true,
            "outcome": "launch_error",
            "message": "failed"
        });
        let settled = call(json!([fact]), Some(true));
        let waited = &settled[0]["waited_outcomes"][0];
        assert_eq!(waited["outcome"], json!("launch_error"));
        assert_eq!(waited["message"], json!("failed"));
        assert_eq!(waited["identity"], json!("builder"));
    });
}

#[cfg(unix)]
#[test]
fn spawned_process_appends_to_its_output_only_when_asked() {
    use pyo3::types::PyDict;

    pyo3::prepare_freethreaded_python();
    let tmp = tempfile::tempdir().unwrap();
    let output = tmp.path().join("output.txt");
    let spawn = |text: &str, append_output: bool| {
        Python::with_gil(|py| {
            let prepared = json_value_to_py(
                py,
                &json!({
                    "schema_version": 1,
                    "prompt_file": "",
                    "output_path": output,
                    "safe_name": "demo",
                    "argv": ["/bin/sh", "-c", format!("echo {text}; echo {text} >&2")],
                    "cwd": tmp.path(),
                    "env_delta": {},
                    "claim_request": null,
                }),
            )
            .unwrap();
            py_spawn_prepared_agent_process(
                py,
                prepared.bind(py).downcast::<PyDict>().unwrap(),
                &PyDict::new_bound(py),
                None,
                append_output,
            )
            .unwrap();
        });
    };
    let wait_for = |expected: &str| {
        for _ in 0..1000 {
            if std::fs::read_to_string(&output).unwrap_or_default() == expected
            {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        panic!("{:?}", std::fs::read_to_string(&output));
    };

    spawn("first", true);
    wait_for("first\nfirst\n");
    spawn("second", true);
    wait_for("first\nfirst\nsecond\nsecond\n");
    spawn("third", false);
    wait_for("third\nthird\n");
}
