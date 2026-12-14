use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use serde_json::json;

fn targets(py: Python<'_>) -> Bound<'_, PyList> {
    let targets = json_value_to_py(
        py,
        &json!([
            {
                "key": "gh_sase-org__sase",
                "name": "sase",
                "aliases": ["sa"],
                "workflow_type": "gh",
            },
            {
                "key": "git_notes",
                "name": "notes",
                "aliases": [],
                "workflow_type": "git",
            },
            {
                "key": "home",
                "name": "home",
                "aliases": [],
                "workflow_type": null,
            },
        ]),
    )
    .unwrap();
    targets.bind(py).downcast::<PyList>().unwrap().clone()
}

#[test]
fn project_tag_bindings_are_registered() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_tag(&module).unwrap();
        for name in [
            "project_tag_scan",
            "project_tag_resolve",
            "project_tag_expand",
            "project_tag_clusters",
            "project_tag_rewrite_clusters",
            "project_tag_errors",
            "project_tag_trigger",
            "project_tag_apply_selection",
        ] {
            assert!(module.getattr(name).is_ok(), "{name} is registered");
        }
    });
}

#[test]
fn project_tag_scan_binding_returns_char_offsets() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        // `é` is one code point but two bytes: the `+` sits at byte 3 and
        // char 2.
        let result = py_project_tag_scan(py, "é +sase").unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(
            value,
            json!([{
                "start": 2,
                "end": 7,
                "name_start": 3,
                "name": "sase",
                "anchored": false,
            }])
        );
    });
}

#[test]
fn project_tag_resolve_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = targets(py);
        let resolved = py_project_tag_resolve(py, "Sase", &targets).unwrap();
        assert_eq!(
            py_to_json_value(resolved.bind(py)).unwrap(),
            json!({"kind": "resolved", "target_index": 0})
        );

        let unknown = py_project_tag_resolve(py, "ssae", &targets).unwrap();
        let unknown = py_to_json_value(unknown.bind(py)).unwrap();
        assert_eq!(unknown["kind"], json!("unknown"));
        assert_eq!(
            unknown["suggestions"][0],
            json!("+sase"),
            "transposed names still suggest"
        );
    });
}

#[test]
fn project_tag_expand_binding_rewrites_and_reports() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = targets(py);
        let expanded =
            py_project_tag_expand(py, "é +sase and +ssae", &targets).unwrap();
        let value = py_to_json_value(expanded.bind(py)).unwrap();
        assert_eq!(value["text"], json!("é #gh:gh_sase-org__sase and +ssae"));
        assert_eq!(
            value["tags"][0]["replacement"],
            json!("#gh:gh_sase-org__sase")
        );
        // Char offsets despite the multibyte prefix.
        assert_eq!(value["tags"][0]["start"], json!(2));
        assert_eq!(value["tags"][0]["end"], json!(7));
        assert_eq!(value["tags"][1]["replacement"], json!(null));
        assert_eq!(value["tags"][0]["in_cluster"], json!(false));
    });
}

#[test]
fn project_tag_expand_binding_keeps_clusters_as_typed() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = targets(py);
        let expanded =
            py_project_tag_expand(py, "+sase +notes é", &targets).unwrap();
        let value = py_to_json_value(expanded.bind(py)).unwrap();
        assert_eq!(value["text"], json!("+sase +notes é"));
        assert_eq!(value["tags"][0]["in_cluster"], json!(true));
        assert_eq!(value["tags"][1]["in_cluster"], json!(true));
        assert_eq!(value["tags"][1]["replacement"], json!("#git:git_notes"));
    });
}

#[test]
fn project_tag_clusters_binding_returns_char_offsets() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let text = "é\n---\n+sase +notes do x";
        let found = py_project_tag_clusters(py, text, None).unwrap();
        assert_eq!(
            py_to_json_value(found.bind(py)).unwrap(),
            json!([{
                "start": 6,
                "end": 18,
                "segment_start": 6,
                "segment_end": 23,
                "members": [
                    {
                        "start": 6,
                        "end": 11,
                        "name_start": 7,
                        "name": "sase",
                        "resolution": null,
                        "replacement": null,
                    },
                    {
                        "start": 12,
                        "end": 18,
                        "name_start": 13,
                        "name": "notes",
                        "resolution": null,
                        "replacement": null,
                    },
                ],
            }]),
            "a cold catalog still finds the cluster"
        );

        let targets = targets(py);
        let found = py_project_tag_clusters(py, text, Some(&targets)).unwrap();
        let value = py_to_json_value(found.bind(py)).unwrap();
        assert_eq!(
            value[0]["members"][0]["resolution"],
            json!({"kind": "resolved", "target_index": 0})
        );
        assert_eq!(
            value[0]["members"][1]["replacement"],
            json!("#git:git_notes")
        );
    });
}

#[test]
fn project_tag_rewrite_clusters_binding_reports_what_changed() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = targets(py);
        let rewritten = py_project_tag_rewrite_clusters(
            py,
            "é\n---\n+sase +notes do x",
            &targets,
        )
        .unwrap();
        let value = py_to_json_value(rewritten.bind(py)).unwrap();
        assert_eq!(
            value["text"],
            json!("é\n---\n%{#gh:gh_sase-org__sase | #git:git_notes} do x")
        );
        assert_eq!(value["clusters"][0]["start"], json!(6));

        let untouched =
            py_project_tag_rewrite_clusters(py, "+sase do x", &targets)
                .unwrap();
        assert_eq!(
            py_to_json_value(untouched.bind(py)).unwrap(),
            json!({"text": "+sase do x", "clusters": []})
        );
    });
}

#[test]
fn project_tag_errors_binding_returns_codes_and_char_offsets() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = targets(py);
        let errors = py_project_tag_errors(
            py,
            "é\n---\n+sase +SA do x",
            &targets,
            vec!["gh".to_string(), "git".to_string()],
        )
        .unwrap();
        let value = py_to_json_value(errors.bind(py)).unwrap();
        assert_eq!(value.as_array().unwrap().len(), 1);
        assert_eq!(value[0]["code"], json!("duplicate_project_tag"));
        assert_eq!(value[0]["start"], json!(12));
        assert_eq!(value[0]["end"], json!(15));
        assert!(value[0]["message"].as_str().unwrap().contains("`+SA`"));
    });
}

#[test]
fn project_tag_trigger_binding_uses_char_offsets() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let trigger = py_project_tag_trigger(py, "é +sa", 5).unwrap();
        assert_eq!(
            py_to_json_value(trigger.bind(py)).unwrap(),
            json!({"start": 2, "end": 5, "query": "sa"})
        );

        let missing = py_project_tag_trigger(py, "a+b", 3).unwrap();
        assert!(py_to_json_value(missing.bind(py)).unwrap().is_null());
    });
}

#[test]
fn project_tag_targets_with_state_fields_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = json_value_to_py(
            py,
            &json!([
                {
                    "key": "gh_sase-org__sase",
                    "name": "sase",
                    "aliases": ["sa"],
                    "workflow_type": "gh",
                    "state": "enabled",
                    "workspace_dir": "/tmp/sase",
                },
                {
                    "key": "home",
                    "name": "home",
                    "aliases": [],
                    "workflow_type": null,
                },
            ]),
        )
        .unwrap();
        let targets = targets.bind(py).downcast::<PyList>().unwrap().clone();
        let resolved = py_project_tag_resolve(py, "Sase", &targets).unwrap();
        assert_eq!(
            py_to_json_value(resolved.bind(py)).unwrap(),
            json!({"kind": "resolved", "target_index": 0})
        );
    });
}

#[test]
fn project_tag_apply_selection_binding_returns_char_cursor() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = targets(py);
        // No live target, so the row lands at the leading position with the
        // caret just past it; `é` keeps char offsets distinct from bytes.
        let applied = py_project_tag_apply_selection(
            py,
            "é +sa",
            (2, 5),
            "+sase ",
            vec!["gh".to_string(), "git".to_string()],
            &targets,
            "replace",
        )
        .unwrap();
        let value = py_to_json_value(applied.bind(py)).unwrap();
        assert_eq!(value["text"], json!("+sase é "));
        assert_eq!(value["cursor"], json!(6));
    });
}

#[test]
fn project_tag_apply_selection_binding_replaces_target_position() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = targets(py);
        // The existing `+notes` target receives the row; the typed trigger
        // is removed and the caret lands after the replacement.
        let text = "+notes +sa";
        let applied = py_project_tag_apply_selection(
            py,
            text,
            (7, 10),
            "+sase ",
            vec!["gh".to_string(), "git".to_string()],
            &targets,
            "replace",
        )
        .unwrap();
        let value = py_to_json_value(applied.bind(py)).unwrap();
        assert_eq!(value["text"], json!("+sase "));
        assert_eq!(value["cursor"], json!(6));
    });
}

#[test]
fn project_tag_apply_selection_binding_adds_beside_existing_tags() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_tag(&module).unwrap();
        let apply = module.getattr("project_tag_apply_selection").unwrap();
        let accept = |text: &str, span: (usize, usize), mode: Option<&str>| {
            let workflows = vec!["gh", "git"];
            let row = "+sase ";
            let applied = match mode {
                None => apply.call1((text, span, row, workflows, targets(py))),
                Some(mode) => {
                    apply.call1((text, span, row, workflows, targets(py), mode))
                }
            };
            applied.map(|value| py_to_json_value(&value).unwrap())
        };

        assert_eq!(
            accept("+notes é +sa", (9, 12), Some("add")).unwrap(),
            json!({
                "text": "+notes +sase é ",
                "cursor": 13,
                "status": "applied",
                "message": null,
            })
        );
        // Replace stays the default.
        assert_eq!(
            accept("+notes é +sa", (9, 12), None).unwrap(),
            json!({
                "text": "+sase é ",
                "cursor": 6,
                "status": "applied",
                "message": null,
            })
        );
        assert_eq!(
            accept("+sase é +sa", (8, 11), Some("add")).unwrap(),
            json!({
                "text": "+sase é ",
                "cursor": 8,
                "status": "already_present",
                "message": "+sase is already included",
            })
        );
        let refused = accept("é #gh:x +sa", (8, 11), Some("add")).unwrap();
        assert_eq!(refused["status"], json!("refused"));
        assert_eq!(refused["text"], json!("é #gh:x +sa"));
        assert_eq!(refused["cursor"], json!(11));
        assert!(refused["message"].as_str().unwrap().contains("`#gh:x`"));

        let error = accept("+sa", (0, 3), Some("append")).unwrap_err();
        assert!(error.to_string().contains("\"replace\" or \"add\""));
    });
}
