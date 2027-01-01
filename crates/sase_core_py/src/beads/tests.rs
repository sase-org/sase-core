use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::sase_core_rs;
use crate::test_support::append_json;
use sase_core::bead::IssueTypeWire;
use serde_json::json;
use std::fs;
use tempfile::tempdir;

#[test]
fn epic_symbol_bindings_round_trip_parser_and_freshness_evidence() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "bead_parse_epic_symbol_entries",
            "bead_assess_epic_symbol_freshness",
        ] {
            assert!(module.getattr(name).is_ok(), "{name}");
        }

        let parsed = py_bead_parse_epic_symbol_entries(
            py,
            r#"--epic-symbol "sase-1(OldSymbol)" --epic-symbol=sase-2(NewSymbol)"#,
        )
        .unwrap();
        let parsed = py_to_json_value(parsed.bind(py)).unwrap();
        assert_eq!(parsed[0]["bead_id"], json!("sase-1"));
        assert_eq!(parsed[1]["symbol"], json!("NewSymbol"));

        let request = json_value_to_py(
            py,
            &json!({
                "local_rows": [{"bead_id": "sase-1", "symbol": "OldSymbol"}],
                "head_rows": [{"bead_id": "sase-1", "symbol": "OldSymbol"}],
                "statuses": {"sase-1": "closed"},
                "local_head": "abc123",
                "upstream_revision": "def456",
                "upstream_fetch_succeeded": true,
                "upstream_rows": [],
                "upstream_descends_from_head": true
            }),
        )
        .unwrap()
        .into_bound(py);
        let result =
            py_bead_assess_epic_symbol_freshness(py, &request).unwrap();
        let result = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(result[0]["classification"], json!("stale_checkout"));
        assert_eq!(result[0]["local_head"], json!("abc123"));
        assert_eq!(result[0]["upstream_revision"], json!("def456"));
    });
}

#[test]
fn bead_target_routing_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_route_targets").is_ok());
        assert_eq!(py_bead_target_routing_wire_schema_version(), 1);

        let request = json_value_to_py(
            py,
            &json!({
                "targets": ["bob-cli-1"],
                "candidate_stores": [{
                    "store_key": "bob",
                    "project_key": "gh_acme__bob-cli",
                    "project_label": "bob-cli",
                    "issue_ids": ["bob-cli-1"]
                }]
            }),
        )
        .unwrap()
        .into_bound(py);
        let request = request.downcast::<PyDict>().unwrap();
        let result = py_bead_route_targets(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();

        assert_eq!(value["routes"][0]["resolved_id"], json!("bob-cli-1"));
        assert_eq!(
            value["routes"][0]["store"]["project_label"],
            json!("bob-cli")
        );
    });
}

#[test]
fn bead_touch_index_bindings_round_trip_the_complete_snapshot() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "bead_touch_index_wire_schema_version",
            "bead_touch_index_refresh",
            "bead_touch_index_query",
            "bead_touch_index_status",
        ] {
            assert!(module.getattr(name).is_ok(), "{name}");
        }
        assert_eq!(py_bead_touch_index_wire_schema_version(), 5);

        let dir = tempdir().unwrap();
        let beads_dir = dir.path().join("beads");
        let streams = beads_dir.join("events/streams");
        fs::create_dir_all(&streams).unwrap();
        let event =
            |id: &str, actor: &str, op: &str, at: &str, body: JsonValue| {
                let mut payload = body;
                payload["kind"] = json!(op);
                json!({
                    "schema_version": 1,
                    "event_id": format!("b-1:{id}"),
                    "timestamp": at,
                    "actor": actor,
                    "operation": op,
                    "issue_id": "b-1",
                    "payload": payload,
                })
                .to_string()
            };
        let text = [
                event(
                    "1",
                    "owner@example.com",
                    "issue_created",
                    "2026-01-01T00:00:00Z",
                    json!({"issue": {"id": "b-1", "title": "Bead", "status": "open", "issue_type": "task", "creation_reason": "filed from triage"}}),
                ),
                event(
                    "2",
                    "bbugyi200.athena.0aa",
                    "note_appended",
                    "2026-01-01T00:01:00Z",
                    json!({"entry": "x"}),
                ),
                event(
                    "3",
                    "bbugyi200.athena.0aa",
                    "issue_closed",
                    "2026-01-01T00:02:00Z",
                    json!({"close_reason": null}),
                ),
                event(
                    "4",
                    "013",
                    "note_appended",
                    "2026-01-01T00:03:00Z",
                    json!({"entry": "y"}),
                ),
            ]
            .join("\n");
        fs::write(streams.join("b-1.jsonl"), format!("{text}\n")).unwrap();
        let beads_dir_str = beads_dir.to_str().unwrap();
        let index_path = dir.path().join("project/agent_bead_touches.json");
        let index_str = index_path.to_str().unwrap();

        let missing =
            py_bead_touch_index_status(py, beads_dir_str, index_str).unwrap();
        let missing = py_to_json_value(missing.bind(py)).unwrap();
        assert_eq!(missing["state"], json!("missing"));

        let miss = py_bead_touch_index_query(py, index_str, None).unwrap();
        let miss = py_to_json_value(miss.bind(py)).unwrap();
        assert_eq!(
            miss,
            json!({"schema_version": 5, "generation": "", "touches": []})
        );

        let refresh =
            py_bead_touch_index_refresh(py, beads_dir_str, index_str).unwrap();
        let refresh = py_to_json_value(refresh.bind(py)).unwrap();
        let generation = refresh["generation"].clone();
        assert_eq!(
            refresh,
            json!({
                "schema_version": 5,
                "generation": generation,
                "full_rebuild": true,
                "wrote": true,
                "stream_count": 1,
                "reduced_streams": ["b-1"],
                "reused_streams": 0,
                "removed_streams": [],
                "touch_count": 2,
            })
        );

        let query = py_bead_touch_index_query(py, index_str, None).unwrap();
        let query = py_to_json_value(query.bind(py)).unwrap();
        assert_eq!(
            query,
            json!({
                "schema_version": 5,
                "generation": generation,
                "touches": [
                    {
                        "actor": "013",
                        "bead_id": "b-1",
                        "title": "Bead",
                        "issue_type": "task",
                        "status": "closed",
                        "verbs": {"noted": 1},
                        "first_at": "2026-01-01T00:03:00Z",
                        "last_at": "2026-01-01T00:03:00Z",
                        "current_note_count": 1,
                        "note_preview": {
                            "id": "b-1:4",
                            "author": "013",
                            "timestamp": "2026-01-01T00:03:00Z",
                            "text": "y",
                            "truncated": false,
                        },
                        "creation_reason_truncated": false,
                        "stream_id": "b-1",
                    },
                    {
                        "actor": "bbugyi200.athena.0aa",
                        "bead_id": "b-1",
                        "title": "Bead",
                        "issue_type": "task",
                        "status": "closed",
                        "verbs": {"noted": 1},
                        "first_at": "2026-01-01T00:01:00Z",
                        "last_at": "2026-01-01T00:01:00Z",
                        "current_note_count": 1,
                        "note_preview": {
                            "id": "b-1:2",
                            "author": "bbugyi200.athena.0aa",
                            "timestamp": "2026-01-01T00:01:00Z",
                            "text": "x",
                            "truncated": false,
                        },
                        "creation_reason_truncated": false,
                        "stream_id": "b-1",
                    },
                ],
            })
        );

        let only = py_bead_touch_index_query(
            py,
            index_str,
            Some(vec!["013".to_string()]),
        )
        .unwrap();
        let only = py_to_json_value(only.bind(py)).unwrap();
        assert_eq!(only["touches"], json!([query["touches"][0].clone()]));

        let fresh =
            py_bead_touch_index_status(py, beads_dir_str, index_str).unwrap();
        let fresh = py_to_json_value(fresh.bind(py)).unwrap();
        assert_eq!(
            fresh,
            json!({
                "schema_version": 5,
                "state": "fresh",
                "index_schema_version": 5,
                "generation": generation,
                "indexed_streams": 1,
                "current_streams": 1,
                "changed_streams": [],
                "vanished_streams": [],
            })
        );
    });
}

#[test]
fn bead_touch_member_bindings_return_only_claimed_rows() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "bead_touch_member_query",
            "bead_view_member_query",
            "bead_touch_member_query_wire_schema_version",
        ] {
            assert!(module.getattr(name).is_ok(), "{name}");
        }
        assert_eq!(py_bead_touch_member_query_wire_schema_version(), 1);

        let dir = tempdir().unwrap();
        let index_path = dir.path().join("agent_bead_touches.json");
        let index_str = index_path.to_str().unwrap();
        fs::write(
            &index_path,
            json!({
                "schema_version": 5,
                "generation": "gen-9",
                "streams": {"s-1": [1, 100]},
                "touches": [
                    {
                        "actor": "bbugyi200.athena.coder",
                        "bead_id": "sase-1.1",
                        "title": "Mine",
                        "issue_type": "task",
                        "status": "open",
                        "verbs": {"updated": 1},
                        "first_at": "2026-06-01T00:00:00Z",
                        "last_at": "2026-06-02T00:00:00Z",
                        "current_note_count": 0,
                        "creation_reason_truncated": false,
                        "stream_id": "s-1",
                    },
                    {
                        "actor": "stranger",
                        "bead_id": "sase-9.9",
                        "title": "Theirs",
                        "issue_type": "task",
                        "status": "open",
                        "verbs": {"updated": 1},
                        "first_at": "2026-06-01T00:00:00Z",
                        "last_at": "2026-06-03T00:00:00Z",
                        "current_note_count": 0,
                        "creation_reason_truncated": false,
                        "stream_id": "s-1",
                    },
                ],
            })
            .to_string(),
        )
        .unwrap();

        let request = json!({
            "members": [
                {"globalized_name": "bbugyi200.athena.coder", "local_name": "coder"},
            ],
            "owner": {"username": "bbugyi200", "machine_name": "athena"},
            "known_owner_roots": ["athena", "bbugyi200.athena"],
        });
        let request_obj = json_value_to_py(py, &request).unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
        let out = py_bead_touch_member_query(py, index_str, request).unwrap();
        let out = py_to_json_value(out.bind(py)).unwrap();
        assert_eq!(out["schema_version"], json!(5));
        assert_eq!(out["generation"], json!("gen-9"));
        assert_eq!(out["source"]["missing"], json!(false));
        assert_eq!(out["rows"].as_array().unwrap().len(), 1);
        assert_eq!(out["rows"][0]["member_index"], json!(0));
        assert_eq!(out["rows"][0]["touch"]["bead_id"], json!("sase-1.1"));

        // Legacy bare-local recovery resolves through the passed owner.
        let bare = json!({
            "members": [{"globalized_name": "bbugyi200.athena.coder"}],
            "owner": {"username": "bbugyi200", "machine_name": "athena"},
            "known_owner_roots": ["athena", "bbugyi200.athena"],
        });
        let bare_obj = json_value_to_py(py, &bare).unwrap();
        let bare = bare_obj.bind(py).downcast::<PyDict>().unwrap();
        fs::write(
            &index_path,
            json!({
                "schema_version": 5,
                "generation": "gen-9",
                "streams": {},
                "touches": [
                    {
                        "actor": "coder",
                        "bead_id": "sase-1.2",
                        "title": "Bare",
                        "issue_type": "task",
                        "status": "open",
                        "verbs": {"noted": 1},
                        "first_at": "2026-06-01T00:00:00Z",
                        "last_at": "2026-06-01T00:00:00Z",
                        "current_note_count": 0,
                        "creation_reason_truncated": false,
                        "stream_id": "s-1",
                    },
                ],
            })
            .to_string(),
        )
        .unwrap();
        let out = py_bead_touch_member_query(py, index_str, bare).unwrap();
        let out = py_to_json_value(out.bind(py)).unwrap();
        assert_eq!(out["rows"].as_array().unwrap().len(), 1);

        let views_path = dir.path().join("bead_views.jsonl");
        let views_str = views_path.to_str().unwrap();
        fs::write(
            &views_path,
            format!(
                "{}\n{}\n",
                json!({"schema_version": 1, "id": "v-1", "timestamp": "2026-06-01T00:00:00Z", "project": "p", "cwd": "/", "bead_id": "sase-1.1", "agent_name": "bbugyi200.athena.coder"}),
                json!({"schema_version": 1, "id": "v-2", "timestamp": "2026-06-02T00:00:00Z", "project": "p", "cwd": "/", "bead_id": "sase-1.1", "agent_name": "stranger"}),
            ),
        )
        .unwrap();
        let out = py_bead_view_member_query(py, views_str, request).unwrap();
        let out = py_to_json_value(out.bind(py)).unwrap();
        assert_eq!(out["complete"], json!(true));
        assert_eq!(out["source"]["missing"], json!(false));
        assert_eq!(out["rows"].as_array().unwrap().len(), 1);
        assert_eq!(out["rows"][0]["touch"]["verbs"], json!({"viewed": 1}));

        let absent = py_bead_touch_member_query(
            py,
            dir.path().join("absent.json").to_str().unwrap(),
            request,
        )
        .unwrap();
        let absent = py_to_json_value(absent.bind(py)).unwrap();
        assert_eq!(absent["rows"], json!([]));
        assert_eq!(absent["source"]["missing"], json!(true));

        let bad_obj = json_value_to_py(py, &json!({"members": [7]})).unwrap();
        let bad = bad_obj.bind(py).downcast::<PyDict>().unwrap();
        assert!(py_bead_touch_member_query(py, index_str, bad).is_err());
    });
}

#[test]
fn bead_doctor_binding_keeps_contexts_optional_and_marks_unavailable() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    let beads_dir = temp.path().join("beads");
    fs::create_dir_all(&beads_dir).unwrap();
    fs::write(beads_dir.join("config.json"), "{}\n").unwrap();
    fs::write(beads_dir.join("beads.db"), "").unwrap();
    fs::write(beads_dir.join("issues.jsonl"), "").unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let doctor = module.getattr("bead_doctor").unwrap();
        let path = beads_dir.to_str().unwrap();

        let compatibility: Vec<String> =
            doctor.call1((path,)).unwrap().extract().unwrap();
        assert_eq!(compatibility, vec!["OK: no issues found"]);

        let unavailable: Vec<String> = doctor
            .call1((path, Vec::<String>::new()))
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(
                unavailable,
                vec![
                    "NOTE: bead design reference validation skipped: plan roots unavailable",
                    "NOTE: bead artifact reference validation skipped: reference context unavailable"
                ]
            );

        let available: Vec<String> = doctor
            .call1((path, Vec::<String>::new(), PyDict::new_bound(py)))
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(
                available,
                vec![
                    "NOTE: bead design reference validation skipped: plan roots unavailable"
                ]
            );
    });
}

#[test]
fn bead_mutation_bindings_preserve_changed_and_epic_preclaim() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let epic = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Epic".to_string(),
            issue_type: IssueTypeWire::Plan,
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();
    let phase = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Phase".to_string(),
            issue_type: IssueTypeWire::Phase,
            parent_id: Some(epic.id.clone()),
            now: Some("2026-01-01T00:01:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        let first = py_bead_claim_for_agent_launch(
            py,
            path,
            &phase.id,
            "worker",
            Some("2026-01-01T00:02:00Z".to_string()),
            None,
            None,
            None,
        )
        .unwrap();
        assert!(py_to_json_value(first.bind(py)).unwrap()["changed"]
            .as_bool()
            .unwrap());

        let repeated = py_bead_claim_for_agent_launch(
            py,
            path,
            &phase.id,
            "worker",
            Some("2026-01-01T00:03:00Z".to_string()),
            None,
            None,
            None,
        )
        .unwrap();
        let repeated = py_to_json_value(repeated.bind(py)).unwrap();
        assert!(!repeated["changed"].as_bool().unwrap());
        assert_eq!(repeated["issue"]["updated_at"], "2026-01-01T00:02:00Z");

        let retained = py_bead_claim_for_agent_wait(
            py,
            path,
            &phase.id,
            "worker",
            Some("2026-01-01T00:04:00Z".to_string()),
            None,
        )
        .unwrap();
        let retained = py_to_json_value(retained.bind(py)).unwrap();
        assert!(!retained["changed"].as_bool().unwrap());
        assert_eq!(retained["message"], "");

        let fields = json_value_to_py(
            py,
            &json!({
                "title": "Phase",
                "now": "2026-01-01T00:05:00Z"
            }),
        )
        .unwrap();
        let fields = fields.bind(py).downcast::<PyDict>().unwrap();
        let unchanged =
            py_bead_update(py, path, &phase.id, fields, None).unwrap();
        assert!(!py_to_json_value(unchanged.bind(py)).unwrap()["changed"]
            .as_bool()
            .unwrap());

        let assignments = PyList::empty_bound(py);
        append_json(
            py,
            &assignments,
            json!({
                "bead_id": phase.id,
                "agent_name": "worker-2"
            }),
        );
        let preclaimed = py_bead_preclaim_epic_work(
            py,
            path,
            &epic.id,
            &assignments,
            Some("land".to_string()),
            Some("2026-01-01T00:06:00Z".to_string()),
            None,
        )
        .unwrap();
        let preclaimed = py_to_json_value(preclaimed.bind(py)).unwrap();
        assert!(preclaimed["changed"].as_bool().unwrap());
        assert_eq!(preclaimed["issue_ids"], json!([phase.id, epic.id]));
        assert_eq!(preclaimed["rollback_preclaims"][1]["bead_id"], epic.id);
    });
}

#[test]
fn bead_claim_for_agent_launch_attaches_or_refuses_closed_beads() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let epic = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Epic".to_string(),
            issue_type: IssueTypeWire::Plan,
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();
    let phase = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Phase".to_string(),
            issue_type: IssueTypeWire::Phase,
            parent_id: Some(epic.id.clone()),
            now: Some("2026-01-01T00:01:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();
    core_bead_close_issues_with_note(
        &beads_dir,
        std::slice::from_ref(&phase.id),
        Some("phase done".to_string()),
        Some(BeadResolutionWire::Done),
        false,
        None,
        None,
        Some("2026-01-01T00:02:00Z".to_string()),
        None,
    )
    .unwrap();
    core_bead_close_issues_with_note(
        &beads_dir,
        std::slice::from_ref(&epic.id),
        Some("epic done".to_string()),
        Some(BeadResolutionWire::Done),
        false,
        None,
        None,
        Some("2026-01-01T00:03:00Z".to_string()),
        None,
    )
    .unwrap();

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        let attached = py_bead_claim_for_agent_launch(
            py,
            path,
            &phase.id,
            "worker",
            Some("2026-01-01T00:05:00Z".to_string()),
            Some("2026-01-01T00:04:00Z".to_string()),
            Some("20260101_000400".to_string()),
            None,
        )
        .unwrap();
        let attached = py_to_json_value(attached.bind(py)).unwrap();
        assert!(attached["changed"].as_bool().unwrap());
        assert_eq!(attached["issue"]["status"], json!("closed"));
        assert_eq!(attached["noted_ids"], json!([phase.id.clone()]));
        let notes = attached["issue"]["notes"].as_array().unwrap();
        assert!(notes.iter().any(|note| {
            note["text"]
                .as_str()
                .unwrap()
                .starts_with("CLOSED-BEAD LAUNCH:")
        }));

        let queued = py_bead_claim_for_agent_launch(
            py,
            path,
            &epic.id,
            "worker",
            Some("2026-01-01T00:06:00Z".to_string()),
            Some("2026-01-01T00:02:30Z".to_string()),
            Some("20260101_000230".to_string()),
            None,
        )
        .unwrap_err();
        let message = queued.to_string();
        assert!(
            message.starts_with("closed_while_queued:")
                || message.contains("closed_while_queued:"),
            "{message}"
        );
    });
}

#[test]
fn bead_update_binding_preserves_resolution_presence_semantics() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let issue = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Closable".to_string(),
            issue_type: IssueTypeWire::Task,
            size: Some(PhaseSizeWire::Small),
            task_type: Some("bug".to_string()),
            task_type_fields: [
                ("location".to_string(), "tests".to_string()),
                ("repro".to_string(), "run pytest".to_string()),
            ]
            .into_iter()
            .collect(),
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();
    core_bead_close_issues_with_note(
        &beads_dir,
        std::slice::from_ref(&issue.id),
        Some("verified".to_string()),
        Some(BeadResolutionWire::Done),
        false,
        None,
        None,
        Some("2026-01-01T00:01:00Z".to_string()),
        None,
    )
    .unwrap();

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        let omitted = json_value_to_py(
            py,
            &json!({
                "title": "Retitled",
                "now": "2026-01-01T00:02:00Z"
            }),
        )
        .unwrap();
        let omitted = omitted.bind(py).downcast::<PyDict>().unwrap();
        let result =
            py_bead_update(py, path, &issue.id, omitted, None).unwrap();
        let result = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(result["issue"]["resolution"], json!("done"));

        let clear = json_value_to_py(
            py,
            &json!({
                "resolution": null,
                "now": "2026-01-01T00:03:00Z"
            }),
        )
        .unwrap();
        let clear = clear.bind(py).downcast::<PyDict>().unwrap();
        let result = py_bead_update(py, path, &issue.id, clear, None).unwrap();
        let result = py_to_json_value(result.bind(py)).unwrap();
        assert!(result["issue"].get("resolution").is_none());

        let set = json_value_to_py(
            py,
            &json!({
                "resolution": "superseded",
                "now": "2026-01-01T00:04:00Z"
            }),
        )
        .unwrap();
        let set = set.bind(py).downcast::<PyDict>().unwrap();
        let result = py_bead_update(py, path, &issue.id, set, None).unwrap();
        let result = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(result["issue"]["resolution"], json!("superseded"));
    });
}

#[test]
fn bead_update_many_binding_applies_batch_and_reports_unchanged() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let first = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "First task".to_string(),
            issue_type: IssueTypeWire::Task,
            size: Some(PhaseSizeWire::Small),
            task_type: Some("bug".to_string()),
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();
    let second = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Second task".to_string(),
            issue_type: IssueTypeWire::Task,
            size: Some(PhaseSizeWire::Small),
            task_type: Some("bug".to_string()),
            now: Some("2026-01-01T00:01:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_update_many").is_ok());

        let fields = json_value_to_py(
            py,
            &json!({
                "status": "in_progress",
                "now": "2026-01-01T00:02:00Z"
            }),
        )
        .unwrap();
        let fields = fields.bind(py).downcast::<PyDict>().unwrap();

        let first_call = py_bead_update_many(
            py,
            path,
            vec![first.id.clone(), second.id.clone()],
            fields,
            None,
        )
        .unwrap();
        let first_call = py_to_json_value(first_call.bind(py)).unwrap();
        assert!(first_call["changed"].as_bool().unwrap());
        assert_eq!(
            first_call["issue_ids"],
            json!([first.id.clone(), second.id.clone()])
        );
        assert_eq!(first_call["unchanged_ids"], json!([]));
        assert_eq!(first_call["issues"][0]["status"], "in_progress");
        assert_eq!(first_call["issues"][1]["status"], "in_progress");

        let repeat_call = py_bead_update_many(
            py,
            path,
            vec![first.id.clone(), second.id.clone()],
            fields,
            None,
        )
        .unwrap();
        let repeat_call = py_to_json_value(repeat_call.bind(py)).unwrap();
        assert!(!repeat_call["changed"].as_bool().unwrap());
        assert_eq!(repeat_call["issue_ids"], json!([]));
        assert_eq!(repeat_call["unchanged_ids"], json!([first.id, second.id]));
    });
}

#[test]
fn bead_plus_one_binding_exports_structured_atomic_result() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let task = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Task".to_string(),
            issue_type: IssueTypeWire::Task,
            size: Some(PhaseSizeWire::Small),
            task_type: Some("bug".to_string()),
            created_by: Some("creator-agent".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_plus_one").is_ok());
        let result = py_bead_plus_one(
            py,
            beads_dir.to_str().unwrap(),
            &task.id,
            "reporter-agent",
            "reproduced",
            Some(vec!["research:202608/repro.md".to_string()]),
            Some("2026-01-02T00:00:00Z".to_string()),
            None,
            None,
            None,
        )
        .unwrap();
        let result = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(result["issue"]["status"], "ready");
        assert_eq!(
            result["issue"]["plus_one_evidence"][0]["reporter"],
            "reporter-agent"
        );
    });
}

#[test]
fn bead_note_edit_and_remove_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let issue = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Notes".to_string(),
            issue_type: IssueTypeWire::Plan,
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();
    let noted = core_bead_append_issue_note(
        &beads_dir,
        &issue.id,
        "first draft",
        Some("agent-1".to_string()),
        Some("2026-01-01T00:01:00Z".to_string()),
        None,
    )
    .unwrap()
    .issue
    .unwrap();
    let note_id = noted.notes[0].id.clone();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_note_edit").is_ok());
        assert!(module.getattr("bead_note_remove").is_ok());

        let edited = py_bead_note_edit(
            py,
            beads_dir.to_str().unwrap(),
            &issue.id,
            &note_id,
            "corrected",
            Some("agent-2".to_string()),
            Some("2026-01-01T00:02:00Z".to_string()),
            None,
            None,
        )
        .unwrap();
        let edited = py_to_json_value(edited.bind(py)).unwrap();
        assert_eq!(edited["issue"]["notes"][0]["text"], "corrected");
        assert_eq!(edited["issue"]["notes"][0]["edited_by"], "agent-2");

        let removed = py_bead_note_remove(
            py,
            beads_dir.to_str().unwrap(),
            &issue.id,
            &note_id,
            Some("agent-2".to_string()),
            Some("2026-01-01T00:03:00Z".to_string()),
            None,
        )
        .unwrap();
        let removed = py_to_json_value(removed.bind(py)).unwrap();
        assert!(removed["issue"]["notes"]
            .as_array()
            .map(|notes| notes.is_empty())
            .unwrap_or(true));

        let missing = py_bead_note_edit(
            py,
            beads_dir.to_str().unwrap(),
            &issue.id,
            &note_id,
            "too late",
            None,
            None,
            None,
            None,
        );
        assert!(missing.is_err());
    });
}

#[test]
fn bead_snooze_bindings_round_trip_the_whole_lifecycle() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let task = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Task".to_string(),
            issue_type: IssueTypeWire::Task,
            size: Some(PhaseSizeWire::Small),
            task_type: Some("bug".to_string()),
            created_by: Some("creator-agent".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();
    let beads_dir = beads_dir.to_str().unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "bead_snooze",
            "bead_snooze_cancel",
            "bead_needs_snoozed_status_migration",
            "bead_snoozed_status_migration_sql",
            "bead_needs_flag_type_migration",
            "bead_flag_type_migration_sql",
            "bead_needs_drop_flag_type_migration",
            "bead_drop_flag_type_migration_sql",
            "bead_prune_removed_flag_event_streams",
        ] {
            assert!(module.getattr(name).is_ok(), "missing {name}");
        }

        let snoozed = py_bead_snooze(
            py,
            beads_dir,
            &task.id,
            "2026-01-04T00:00:00Z",
            Some(2),
            "waiting on upstream",
            "owner",
            Some("2026-01-01T00:02:00Z".to_string()),
            None,
        )
        .unwrap();
        let snoozed = py_to_json_value(snoozed.bind(py)).unwrap();
        assert_eq!(snoozed["issue"]["status"], "snoozed");
        assert_eq!(snoozed["issue"]["snooze"]["until"], "2026-01-04T00:00:00Z");
        assert_eq!(snoozed["issue"]["snooze"]["plus_one_target"], 2);

        let canceled = py_bead_snooze_cancel(
            py,
            beads_dir,
            &task.id,
            "owner",
            Some("2026-01-02T00:00:00Z".to_string()),
            None,
        )
        .unwrap();
        let canceled = py_to_json_value(canceled.bind(py)).unwrap();
        assert_eq!(canceled["issue"]["status"], "ready");
        assert!(canceled["issue"].get("snooze").is_none());
    });
}

#[test]
fn bead_drop_flag_type_migration_bindings_are_exported() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module
            .getattr("bead_needs_drop_flag_type_migration")
            .is_ok());
        assert!(module.getattr("bead_drop_flag_type_migration_sql").is_ok());
        assert!(module
            .getattr("bead_prune_removed_flag_event_streams")
            .is_ok());
        assert!(py_bead_needs_drop_flag_type_migration(Some(
                "flag        TEXT, CHECK((issue_type = 'flag') = (flag IS NOT NULL))"
            )));
        assert!(!py_bead_needs_drop_flag_type_migration(Some(
            "CREATE TABLE issues (id TEXT, task_type_fields TEXT)"
        )));
        assert_eq!(
            py_bead_drop_flag_type_migration_sql(),
            core_bead_drop_flag_type_migration_sql()
        );
    });
}

fn temp_beads_dir() -> (tempfile::TempDir, PathBuf) {
    let temp = tempfile::Builder::new()
        .prefix("sase-core-py-bead-")
        .tempdir()
        .unwrap();
    let beads_dir = temp.path().join("sdd/beads");
    fs::create_dir_all(&beads_dir).unwrap();
    (temp, beads_dir)
}

#[test]
fn bead_search_binding_round_trips_json_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let (_temp, beads_dir) = temp_beads_dir();
        fs::write(
            beads_dir.join("issues.jsonl"),
            serde_json::to_string(&json!({
                "id": "beads-1.1",
                "title": "Needle binding",
                "status": "open",
                "issue_type": "phase",
                "parent_id": "beads-1",
                "created_at": "2026-01-01T00:01:00Z",
                "updated_at": "2026-01-01T00:01:00Z"
            }))
            .unwrap()
                + "\n",
        )
        .unwrap();

        let result = py_bead_search(
            py,
            beads_dir.to_str().unwrap(),
            "needle",
            None,
            None,
            None,
            Some(1),
            false,
        )
        .unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();

        assert_eq!(value[0]["issue"]["id"], json!("beads-1.1"));
        assert_eq!(value[0]["matched_fields"], json!(["title"]));
    });
}

#[test]
fn bead_search_binding_accepts_regex_keyword() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let (_temp, beads_dir) = temp_beads_dir();
        fs::write(
            beads_dir.join("issues.jsonl"),
            serde_json::to_string(&json!({
                "id": "beads-1.1",
                "title": "Auth binding",
                "status": "open",
                "issue_type": "phase",
                "parent_id": "beads-1",
                "created_at": "2026-01-01T00:01:00Z",
                "updated_at": "2026-01-01T00:01:00Z"
            }))
            .unwrap()
                + "\n",
        )
        .unwrap();
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(wrap_pyfunction!(py_bead_search, &module).unwrap())
            .unwrap();
        let kwargs = PyDict::new_bound(py);
        kwargs.set_item("regex", true).unwrap();

        let result = module
            .getattr("bead_search")
            .unwrap()
            .call(
                (beads_dir.to_str().unwrap(), r"auth\s+binding"),
                Some(&kwargs),
            )
            .unwrap();
        let value = py_to_json_value(&result).unwrap();

        assert_eq!(value[0]["issue"]["id"], json!("beads-1.1"));
        assert_eq!(value[0]["matched_fields"], json!(["title"]));
    });
}

#[test]
fn bead_list_query_statuses_and_closed_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let (_temp, beads_dir) = temp_beads_dir();
        let rows = [
            json!({
                "id": "beads-1",
                "title": "Open plan",
                "status": "open",
                "issue_type": "plan",
                "created_at": "2026-01-01T00:00:00Z",
                "updated_at": "2026-01-01T00:00:00Z"
            }),
            json!({
                "id": "beads-2",
                "title": "Bug task",
                "status": "ready",
                "issue_type": "task",
                "task_type": "bug",
                "created_at": "2026-01-01T00:01:00Z",
                "updated_at": "2026-01-01T00:01:00Z"
            }),
            json!({
                "id": "beads-3",
                "title": "Closed task",
                "status": "closed",
                "issue_type": "task",
                "created_at": "2026-01-01T00:02:00Z",
                "updated_at": "2026-01-01T00:02:00Z"
            }),
        ];
        fs::write(
            beads_dir.join("issues.jsonl"),
            rows.iter()
                .map(serde_json::to_string)
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .join("\n")
                + "\n",
        )
        .unwrap();
        let dir = beads_dir.to_str().unwrap();

        let page =
            py_bead_list_query(py, dir, None, None, None, None, None).unwrap();
        let page = py_to_json_value(page.bind(py)).unwrap();
        assert_eq!(page["total"], json!(3));
        assert_eq!(page["issues"].as_array().unwrap().len(), 3);

        let page = py_bead_list_query(
            py,
            dir,
            Some(vec!["closed".to_string()]),
            None,
            None,
            None,
            Some(5),
        )
        .unwrap();
        let page = py_to_json_value(page.bind(py)).unwrap();
        assert_eq!(page["total"], json!(1));
        assert_eq!(page["issues"][0]["id"], json!("beads-3"));

        let page = py_bead_list_query(
            py,
            dir,
            None,
            None,
            None,
            Some(vec!["bug".to_string()]),
            None,
        )
        .unwrap();
        let page = py_to_json_value(page.bind(py)).unwrap();
        assert_eq!(page["total"], json!(1));
        assert_eq!(page["issues"][0]["id"], json!("beads-2"));

        let statuses = py_bead_statuses_for_ids(
            py,
            dir,
            vec![
                "beads-2".to_string(),
                "2".to_string(),
                "missing".to_string(),
            ],
        )
        .unwrap();
        let statuses = py_to_json_value(statuses.bind(py)).unwrap();
        assert_eq!(statuses, json!({"beads-2": "ready", "2": "ready"}));

        let closed = py_bead_closed_ids(py, dir).unwrap();
        let closed = py_to_json_value(closed.bind(py)).unwrap();
        assert_eq!(closed, json!(["beads-3"]));
    });
}

#[test]
fn bead_stranded_snapshot_binding_returns_slim_candidate_context() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let (_temp, beads_dir) = temp_beads_dir();
        let rows = [
            json!({
                "id": "beads-1",
                "title": "Epic",
                "status": "in_progress",
                "issue_type": "plan",
                "tier": "epic",
                "description": "heavy description that must not cross",
                "notes": [{"id": "n1", "timestamp": "2026-01-01T00:00:00Z", "author": "a", "text": "heavy"}],
                "created_at": "2026-01-01T00:00:03Z",
                "updated_at": "2026-01-01T00:00:03Z"
            }),
            json!({
                "id": "beads-1.1",
                "title": "Phase",
                "status": "in_progress",
                "issue_type": "phase",
                "parent_id": "beads-1",
                "assignee": "beads-1.1",
                "created_at": "2026-01-01T00:00:01Z",
                "updated_at": "2026-01-01T00:00:01Z"
            }),
            json!({
                "id": "beads-1.2",
                "title": "Child",
                "status": "closed",
                "issue_type": "plan",
                "tier": "plan",
                "parent_id": "beads-1.1",
                "created_at": "2026-01-01T00:00:02Z",
                "updated_at": "2026-01-01T00:00:02Z"
            }),
            json!({
                "id": "beads-9",
                "title": "Backlog",
                "status": "open",
                "issue_type": "phase",
                "parent_id": "beads-1",
                "created_at": "2026-01-01T00:00:04Z",
                "updated_at": "2026-01-01T00:00:04Z"
            }),
        ];
        fs::write(
            beads_dir.join("issues.jsonl"),
            rows.iter()
                .map(serde_json::to_string)
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .join("\n")
                + "\n",
        )
        .unwrap();
        let dir = beads_dir.to_str().unwrap();

        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_stranded_snapshot").is_ok());
        assert!(module.getattr("bead_zombie_plan_tree_snapshot").is_ok());

        let snapshot = py_bead_stranded_snapshot(py, dir, None).unwrap();
        let snapshot = py_to_json_value(snapshot.bind(py)).unwrap();
        let candidate_ids: Vec<&str> = snapshot["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect();
        assert_eq!(candidate_ids, vec!["beads-1.1", "beads-1"]);
        let context_ids: Vec<&str> = snapshot["context"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_str().unwrap())
            .collect();
        assert_eq!(context_ids, vec!["beads-1.2"]);
        // Heavy free text and note histories never cross the projection.
        for row in snapshot["candidates"].as_array().unwrap() {
            for key in ["description", "design", "notes", "refs", "links"] {
                assert!(row.get(key).is_none(), "leaked {key}");
            }
        }
        assert_eq!(snapshot["candidates"][0]["assignee"], json!("beads-1.1"));

        let scoped = py_bead_stranded_snapshot(
            py,
            dir,
            Some(vec!["beads-1".to_string()]),
        )
        .unwrap();
        let scoped = py_to_json_value(scoped.bind(py)).unwrap();
        assert_eq!(scoped["candidates"].as_array().unwrap().len(), 1);
        assert_eq!(scoped["candidates"][0]["id"], json!("beads-1"));
        assert!(scoped["context"].as_array().unwrap().is_empty());

        let tree = py_bead_zombie_plan_tree_snapshot(py, dir).unwrap();
        let tree = py_to_json_value(tree.bind(py)).unwrap();
        assert_eq!(tree["complete"], json!(true));
        assert_eq!(tree["beads"].as_array().unwrap().len(), 4);
        assert_eq!(tree["beads"][0]["id"], json!("beads-1"));
    });
}

#[test]
fn bead_triage_owner_candidates_binding_returns_candidate_fields_only() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let (_temp, beads_dir) = temp_beads_dir();
        let rows = [
            json!({
                "id": "beads-1",
                "title": "Flaky owner",
                "status": "ready",
                "issue_type": "task",
                "task_type": "flake",
                "task_type_fields": {
                    "node_id": "tests/test_owner.py::test_it",
                    "location": "tests/test_owner.py"
                },
                "description": "heavy description that must not cross",
                "notes": [{"id": "n1", "timestamp": "2026-01-01T00:00:00Z", "author": "a", "text": "heavy"}],
                "created_at": "2026-01-01T00:00:01Z",
                "updated_at": "2026-01-01T00:00:01Z"
            }),
            json!({
                "id": "beads-2",
                "title": "Recently fixed",
                "status": "closed",
                "issue_type": "task",
                "task_type": "ci",
                "closed_at": "2026-03-09T00:00:00Z",
                "created_at": "2026-01-01T00:00:02Z",
                "updated_at": "2026-03-09T00:00:00Z"
            }),
            json!({
                "id": "beads-3",
                "title": "Idea",
                "status": "open",
                "issue_type": "task",
                "task_type": "feature",
                "created_at": "2026-01-01T00:00:03Z",
                "updated_at": "2026-01-01T00:00:03Z"
            }),
        ];
        fs::write(
            beads_dir.join("issues.jsonl"),
            rows.iter()
                .map(serde_json::to_string)
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
                .join("\n")
                + "\n",
        )
        .unwrap();
        let dir = beads_dir.to_str().unwrap();

        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_triage_owner_candidates").is_ok());

        // 2026-03-10T00:00:00Z: beads-2 closed one day earlier.
        let now = 1_773_100_800_i64;
        let projected =
            py_bead_triage_owner_candidates(py, dir, Some(now)).unwrap();
        let projected = py_to_json_value(projected.bind(py)).unwrap();
        assert_eq!(
            projected,
            json!({
                "schema_version": 1,
                "candidates": [
                    {
                        "node_id": "beads-1",
                        "location": "tests/test_owner.py::test_it",
                        "title": "Flaky owner",
                        "status": "open",
                        "closed_ts": null
                    },
                    {
                        "node_id": "beads-2",
                        "location": null,
                        "title": "Recently fixed",
                        "status": "closed",
                        "closed_ts": now - 86_400
                    }
                ],
                "diagnostics": []
            })
        );

        // Eight days later the closed task has left the lookback.
        let later =
            py_bead_triage_owner_candidates(py, dir, Some(now + 7 * 86_400))
                .unwrap();
        let later = py_to_json_value(later.bind(py)).unwrap();
        let later_ids: Vec<&str> = later["candidates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["node_id"].as_str().unwrap())
            .collect();
        assert_eq!(later_ids, vec!["beads-1"]);

        let missing = py_bead_triage_owner_candidates(
            py,
            beads_dir.join("absent").to_str().unwrap(),
            Some(now),
        );
        assert!(missing.is_err());
    });
}

#[test]
fn bead_merge_event_streams_binding_preserves_replay_stable_union() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_merge_event_streams").is_ok());

        let event = |event_id: &str, timestamp: &str, operation: &str| {
            json!({
                "schema_version": 1,
                "event_id": event_id,
                "timestamp": timestamp,
                "actor": "owner@example.com",
                "operation": operation,
                "issue_id": "gold-1",
                "payload": {"kind": operation},
            })
        };
        let first =
            event("legacy-first", "2026-01-01T00:01:00Z", "ready_marked");
        let second =
            event("legacy-second", "2026-01-01T00:02:00Z", "ready_unmarked");
        let before =
            event("added-before", "2026-01-01T00:00:00Z", "ready_marked");
        let between =
            event("added-between", "2026-01-01T00:01:30Z", "ready_unmarked");
        let stream = |events: Vec<JsonValue>| {
            json!({
                "stream_id": "gold-1",
                "root_issue_id": "gold-1",
                "events": events,
            })
        };
        let base_value = stream(vec![first.clone(), second.clone()]);
        let ours_value = stream(vec![before, first.clone(), second.clone()]);
        let theirs_value = stream(vec![first, between, second]);
        let base_obj = json_value_to_py(py, &base_value).unwrap();
        let ours_obj = json_value_to_py(py, &ours_value).unwrap();
        let theirs_obj = json_value_to_py(py, &theirs_value).unwrap();
        let base = base_obj.bind(py).downcast::<PyDict>().unwrap();
        let ours = ours_obj.bind(py).downcast::<PyDict>().unwrap();
        let theirs = theirs_obj.bind(py).downcast::<PyDict>().unwrap();

        let result =
            py_bead_merge_event_streams(py, base, ours, theirs).unwrap();
        let result = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(
            result["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| event["event_id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec![
                "legacy-first",
                "legacy-second",
                "added-before",
                "added-between",
            ]
        );
    });
}

#[test]
fn bead_merge_event_streams_binding_exposes_typed_relocations() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let issue = |id: &str, title: &str, created_at: &str| {
            json!({
                "id": id,
                "title": title,
                "status": "open",
                "issue_type": "plan",
                "tier": "epic",
                "parent_id": null,
                "owner": "owner@example.com",
                "assignee": "",
                "created_at": created_at,
                "created_by": "owner@example.com",
                "updated_at": created_at,
                "closed_at": null,
                "close_reason": null,
                "resolution": null,
                "close_history": [],
                "description": "",
                "notes": "",
                "design": "",
                "refs": [],
                "links": [],
                "plus_one_evidence": [],
                "snooze": null,
                "model": "",
                "size": null,
                "task_type": null,
                "task_type_fields": {},
                "is_ready_to_work": false,
                "changespec_name": "",
                "changespec_bug_id": "",
                "external_ref": "",
                "dependencies": [],
            })
        };
        let created_event = |event_id: &str, title: &str, created_at: &str| {
            json!({
                "schema_version": 1,
                "event_id": event_id,
                "timestamp": created_at,
                "actor": "owner@example.com",
                "operation": "issue_created",
                "issue_id": "sase-ey",
                "payload": {
                    "kind": "issue_created",
                    "issue": issue("sase-ey", title, created_at),
                },
            })
        };
        let stream = |events: Vec<JsonValue>| {
            json!({
                "stream_id": "sase-ey",
                "root_issue_id": "sase-ey",
                "events": events,
            })
        };
        let base_value = stream(vec![]);
        let ours_value = stream(vec![created_event(
            "sase-ey:000001:issue_created:sase-ey:ours",
            "Ours",
            "2026-08-03T11:00:00Z",
        )]);
        let theirs_value = stream(vec![created_event(
            "sase-ey:000001:issue_created:sase-ey:theirs",
            "Theirs",
            "2026-08-03T11:00:01Z",
        )]);
        let base_obj = json_value_to_py(py, &base_value).unwrap();
        let ours_obj = json_value_to_py(py, &ours_value).unwrap();
        let theirs_obj = json_value_to_py(py, &theirs_value).unwrap();
        let base = base_obj.bind(py).downcast::<PyDict>().unwrap();
        let ours = ours_obj.bind(py).downcast::<PyDict>().unwrap();
        let theirs = theirs_obj.bind(py).downcast::<PyDict>().unwrap();

        let result = py_bead_merge_event_streams_with_relocation(
            py,
            base,
            ours,
            theirs,
            Some("sase-ez".to_string()),
        )
        .unwrap();
        let result = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(result["relocations"], json!([["sase-ey", "sase-ez"]]));
        assert_eq!(
            result["relocation_records"],
            json!([{
                "old_id": "sase-ey",
                "new_id": "sase-ez",
                "kind": "top_level_duplicate",
            }])
        );
    });
}

#[test]
fn bead_remove_many_binding_is_exported_and_removes_multiple_roots() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_remove").is_ok());
        assert!(module.getattr("bead_remove_many").is_ok());

        let (_temp, beads_dir) = temp_beads_dir();
        fs::write(
            beads_dir.join("issues.jsonl"),
            [
                json!({
                    "id": "beads-1",
                    "title": "First",
                    "status": "open",
                    "issue_type": "plan",
                    "parent_id": null,
                    "created_at": "2026-01-01T00:00:00Z",
                    "updated_at": "2026-01-01T00:00:00Z"
                }),
                json!({
                    "id": "beads-2",
                    "title": "Second",
                    "status": "open",
                    "issue_type": "plan",
                    "parent_id": null,
                    "created_at": "2026-01-01T00:01:00Z",
                    "updated_at": "2026-01-01T00:01:00Z"
                }),
            ]
            .into_iter()
            .map(|issue| serde_json::to_string(&issue).unwrap())
            .collect::<Vec<_>>()
            .join("\n")
                + "\n",
        )
        .unwrap();

        let result = py_bead_remove_many(
            py,
            beads_dir.to_str().unwrap(),
            vec!["beads-2".to_string(), "beads-1".to_string()],
            None,
        )
        .unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();

        assert_eq!(value["issue_ids"], json!(["beads-2", "beads-1"]));
        assert_eq!(value["issues"][0]["id"], json!("beads-2"));
        assert_eq!(value["issues"][1]["id"], json!("beads-1"));
    });
}

#[test]
fn bead_size_check_relax_bindings_are_exported_and_forward_core_policy() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "bead_needs_resolution_migration",
            "bead_resolution_migration_sql",
            "bead_needs_external_ref_migration",
            "bead_external_ref_migration_sql",
            "bead_needs_size_check_relax_migration",
            "bead_size_check_relax_migration_sql",
            "bead_needs_task_ready_migration",
            "bead_task_ready_migration_sql",
            "bead_needs_task_type_migration",
            "bead_task_type_migration_sql",
        ] {
            assert!(module.getattr(name).is_ok(), "missing {name}");
        }

        assert!(!py_bead_needs_size_check_relax_migration(None));
        assert!(py_bead_needs_size_check_relax_migration(Some(
            "size TEXT CHECK(size IN ('small','medium','large'))"
        )));
        assert!(!py_bead_needs_size_check_relax_migration(Some(
            "size TEXT CHECK(size IN \
                 ('xsmall','small','medium','large','xlarge'))"
        )));
        assert_eq!(
            py_bead_size_check_relax_migration_sql(),
            core_bead_size_check_relax_migration_sql()
        );
        assert!(py_bead_needs_task_ready_migration(Some(
            "CHECK(issue_type IN ('plan','phase'))"
        )));
        assert!(!py_bead_needs_task_ready_migration(Some(
            "CHECK(issue_type IN ('plan','phase','task')); \
                 CHECK(status IN ('open','ready','closed')); \
                 CHECK(status!='ready' OR issue_type='task')"
        )));
        assert_eq!(
            py_bead_task_ready_migration_sql(),
            core_bead_task_ready_migration_sql()
        );
        assert!(py_bead_needs_external_ref_migration(Some(
            "CREATE TABLE issues(id TEXT)"
        )));
        assert!(!py_bead_needs_external_ref_migration(Some(
            "external_ref TEXT"
        )));
        assert_eq!(
            py_bead_external_ref_migration_sql(),
            core_bead_external_ref_migration_sql()
        );
        assert!(py_bead_needs_resolution_migration(Some(
            "CREATE TABLE issues(id TEXT)"
        )));
        assert_eq!(
            py_bead_resolution_migration_sql(),
            core_bead_resolution_migration_sql()
        );
        assert!(!py_bead_needs_task_type_migration(None));
        assert!(py_bead_needs_task_type_migration(Some(
            "CREATE TABLE issues(id TEXT)"
        )));
        assert!(!py_bead_needs_task_type_migration(Some(
            "task_type_fields TEXT NOT NULL DEFAULT '{}'"
        )));
        assert_eq!(
            py_bead_task_type_migration_sql(),
            core_bead_task_type_migration_sql()
        );
    });
}

#[test]
fn bead_create_binding_round_trips_task_type_and_fields() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");

    Python::with_gil(|py| {
        let request = json_value_to_py(
            py,
            &json!({
                "title": "Flaky test",
                "issue_type": "task",
                "size": "small",
                "task_type": "flake",
                "task_type_fields": {
                    "node_id": "tests/foo.py::test_bar",
                    "evidence": "failed then passed"
                },
                "now": "2026-01-01T00:00:00Z"
            }),
        )
        .unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let created =
            py_bead_create(py, beads_dir.to_str().unwrap(), request, None)
                .unwrap();
        let value = py_to_json_value(created.bind(py)).unwrap();
        assert_eq!(value["issue"]["task_type"], "flake");
        assert_eq!(
            value["issue"]["task_type_fields"]["node_id"],
            "tests/foo.py::test_bar"
        );
        assert_eq!(
            value["issue"]["task_type_fields"]["evidence"],
            "failed then passed"
        );
    });
}

#[test]
fn bead_create_binding_round_trips_the_phase_commit_opt_out() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        let create = |request: serde_json::Value| {
            let request = json_value_to_py(py, &request).unwrap();
            let request = request.bind(py).downcast::<PyDict>().unwrap();
            py_bead_create(py, path, request, None)
                .map(|created| py_to_json_value(created.bind(py)).unwrap())
        };
        let epic = create(json!({
            "title": "Epic",
            "issue_type": "plan",
            "now": "2026-01-01T00:00:00Z"
        }))
        .unwrap();
        let epic_id = epic["issue"]["id"].as_str().unwrap().to_string();

        let opted_out = create(json!({
            "title": "Verify only",
            "issue_type": "phase",
            "parent_id": epic_id,
            "size": "xsmall",
            "expect_commit": false,
            "now": "2026-01-01T00:01:00Z"
        }))
        .unwrap();
        assert_eq!(opted_out["issue"]["expect_commit"], json!(false));
        let phase_id = opted_out["issue"]["id"].as_str().unwrap().to_string();
        let shown = py_bead_show(py, path, &phase_id).unwrap();
        let shown = py_to_json_value(shown.bind(py)).unwrap();
        assert_eq!(shown["expect_commit"], json!(false));

        // A released client sends no key (or null) and keeps the default,
        // which never reaches the wire.
        for expect_commit in [None, Some(json!(null)), Some(json!(true))] {
            let mut request = json!({
                "title": "Code",
                "issue_type": "phase",
                "parent_id": epic_id,
                "size": "small",
                "now": "2026-01-01T00:02:00Z"
            });
            if let Some(value) = expect_commit {
                request["expect_commit"] = value;
            }
            let created = create(request).unwrap();
            assert!(created["issue"].get("expect_commit").is_none());
        }

        let error = create(json!({
            "title": "Task",
            "issue_type": "task",
            "size": "small",
            "task_type": "bug",
            "expect_commit": false
        }))
        .unwrap_err();
        assert!(error.to_string().contains(
            "Only phase issues can opt out of the commit expectation"
        ));
    });
}

#[test]
fn bead_create_binding_round_trips_delegated_parent_close_stamp() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");

    Python::with_gil(|py| {
        let request = json_value_to_py(
            py,
            &json!({
                "title": "Plan-sponsored task",
                "issue_type": "task",
                "size": "small",
                "task_type": "bug",
                "close_on_delegated_child": true,
                "now": "2026-01-01T00:00:00Z"
            }),
        )
        .unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let created =
            py_bead_create(py, beads_dir.to_str().unwrap(), request, None)
                .unwrap();
        let value = py_to_json_value(created.bind(py)).unwrap();
        assert_eq!(value["issue"]["close_on_delegated_child"], json!(true));

        let id = value["issue"]["id"].as_str().unwrap();
        let fields = json_value_to_py(
            py,
            &json!({
                "description": "Updated after creation",
                "close_on_delegated_child": false,
                "now": "2026-01-01T00:01:00Z"
            }),
        )
        .unwrap();
        let fields = fields.bind(py).downcast::<PyDict>().unwrap();
        py_bead_update(py, beads_dir.to_str().unwrap(), id, fields, None)
            .unwrap();
        let shown = py_bead_show(py, beads_dir.to_str().unwrap(), id).unwrap();
        let shown = py_to_json_value(shown.bind(py)).unwrap();
        assert_eq!(shown["close_on_delegated_child"], json!(true));
    });
}

#[test]
fn bead_create_binding_round_trips_creation_reason() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        // An explicit reason is trimmed, stored, and read back intact.
        let request = json_value_to_py(
            py,
            &json!({
                "title": "Retry race",
                "issue_type": "task",
                "size": "small",
                "task_type": "bug",
                "creation_reason": "  a second agent reproduced dropped retries  ",
                "now": "2026-01-01T00:00:00Z"
            }),
        )
        .unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let created = py_bead_create(py, path, request, None).unwrap();
        let value = py_to_json_value(created.bind(py)).unwrap();
        assert_eq!(
            value["issue"]["creation_reason"],
            "a second agent reproduced dropped retries"
        );
        let issue_id = value["issue"]["id"].as_str().unwrap().to_string();

        let shown = py_bead_show(py, path, &issue_id).unwrap();
        let shown = py_to_json_value(shown.bind(py)).unwrap();
        assert_eq!(
            shown["creation_reason"],
            "a second agent reproduced dropped retries"
        );

        // A request from a released client predates the field: the reason
        // stays absent rather than failing or fabricating one.
        let legacy = json_value_to_py(
            py,
            &json!({
                "title": "Reasonless",
                "issue_type": "plan",
                "now": "2026-01-01T00:01:00Z"
            }),
        )
        .unwrap();
        let legacy = legacy.bind(py).downcast::<PyDict>().unwrap();
        let created = py_bead_create(py, path, legacy, None).unwrap();
        let value = py_to_json_value(created.bind(py)).unwrap();
        assert!(value["issue"].get("creation_reason").is_none());

        // Blank and overlong reasons are rejected before any mutation.
        for reason in [json!(""), json!("   ")] {
            let bad = json_value_to_py(
                py,
                &json!({
                    "title": "Bad reason",
                    "issue_type": "plan",
                    "creation_reason": reason,
                    "now": "2026-01-01T00:02:00Z"
                }),
            )
            .unwrap();
            let bad = bad.bind(py).downcast::<PyDict>().unwrap();
            let error = py_bead_create(py, path, bad, None).unwrap_err();
            assert!(
                error.to_string().contains("cannot be empty or blank"),
                "{error}"
            );
        }
        let bad = json_value_to_py(
            py,
            &json!({
                "title": "Overlong reason",
                "issue_type": "plan",
                "creation_reason": "r".repeat(2001),
                "now": "2026-01-01T00:03:00Z"
            }),
        )
        .unwrap();
        let bad = bad.bind(py).downcast::<PyDict>().unwrap();
        let error = py_bead_create(py, path, bad, None).unwrap_err();
        assert!(error.to_string().contains("at most"), "{error}");
    });
}

#[test]
fn bead_set_link_projections_binding_is_registered_and_projects_batch() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let issue = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Plan".to_string(),
            issue_type: IssueTypeWire::Plan,
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_set_link_projection").is_ok());
        assert!(module.getattr("bead_set_link_projections").is_ok());

        let requests = PyList::empty_bound(py);
        append_json(
            py,
            &requests,
            json!({
                "issue_id": issue.id,
                "target_ref": "plan:202609/a.md",
                "relation": "related",
                "direction": "out",
                "present": true,
                "operation_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "description": "present edge",
                "origin": "manual",
                "uses": 1,
                "now": "2026-01-01T00:01:00Z"
            }),
        );
        append_json(
            py,
            &requests,
            json!({
                "issue_id": "sase-999",
                "target_ref": "plan:202609/missing.md",
                "relation": "related",
                "direction": "out",
                "present": true,
                "operation_id": "cccccccccccccccccccccccccccccccc",
                "description": "missing holder",
                "origin": "manual",
                "uses": 1,
                "missing_holder": "skip"
            }),
        );
        append_json(
            py,
            &requests,
            json!({
                "issue_id": issue.id,
                "target_ref": "plan:202609/a.md",
                "relation": "related",
                "direction": "out",
                "present": false,
                "operation_id": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "now": "2026-01-01T00:02:00Z"
            }),
        );
        let result = py_bead_set_link_projections(
            py,
            beads_dir.to_str().unwrap(),
            &requests,
            None,
        )
        .unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["operation"], json!("link_project"));
        assert_eq!(value["changed"], json!(true));
        assert_eq!(value["issue_ids"], json!([issue.id]));
        assert_eq!(
            value["link_projection_outcomes"].as_array().unwrap().len(),
            3
        );
        assert_eq!(
            value["link_projection_outcomes"][0]["status"],
            json!("applied")
        );
        assert_eq!(
            value["link_projection_outcomes"][1]["status"],
            json!("missing")
        );
        assert_eq!(
            value["link_projection_outcomes"][1]["missing_kind"],
            json!("absent")
        );
        assert_eq!(
            value["link_projection_outcomes"][2]["status"],
            json!("applied")
        );
    });
}

#[test]
fn bead_set_link_projections_binding_rejects_invalid_request_dicts() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let requests = PyList::empty_bound(py);
        append_json(py, &requests, json!("not-a-dict"));
        let error =
            py_bead_set_link_projections(py, "/tmp/beads", &requests, None)
                .unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(error.to_string().contains(
            "requests[0] is not a valid BeadLinkProjectionRequestWire dict"
        ));

        let requests = PyList::empty_bound(py);
        append_json(
            py,
            &requests,
            json!({
                "issue_id": "sase-1",
                "target_ref": "plan:202609/a.md",
                "relation": "related",
                "direction": "sideways",
                "present": true,
                "operation_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
            }),
        );
        let error =
            py_bead_set_link_projections(py, "/tmp/beads", &requests, None)
                .unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        let message = error.to_string();
        assert!(
            message.contains(
                "requests[0] is not a valid BeadLinkProjectionRequestWire dict"
            ),
            "{message}"
        );
        assert!(
            message.contains("sideways") || message.contains("unknown variant"),
            "{message}"
        );
    });
}

#[test]
fn bead_set_link_projections_binding_surfaces_core_validation() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let issue = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Plan".to_string(),
            issue_type: IssueTypeWire::Plan,
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let requests = PyList::empty_bound(py);
        append_json(
            py,
            &requests,
            json!({
                "issue_id": issue.id,
                "target_ref": "plan:202609/a.md",
                "relation": "related",
                "direction": "out",
                "present": true,
                "operation_id": "not-a-hex-operation-id",
                "description": "present edge",
                "origin": "manual",
                "now": "2026-01-01T00:01:00Z"
            }),
        );
        let error = py_bead_set_link_projections(
            py,
            beads_dir.to_str().unwrap(),
            &requests,
            None,
        )
        .unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(error.to_string().contains(
                "artifact link operation_id must be 32 lowercase hexadecimal characters"
            ));
    });
}

#[test]
fn bead_manifest_repair_binding_round_trips_structured_outcome() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let (_temp, beads_dir) = temp_beads_dir();

        let result = py_bead_repair_event_store_manifest(
            py,
            beads_dir.to_str().unwrap(),
        )
        .unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();

        assert_eq!(value["status"], json!("noop"));
        assert_eq!(value["stream_count"], json!(0));
        assert!(value["manifest_path"]
            .as_str()
            .unwrap()
            .ends_with("events/manifest.json"));
    });
}

#[test]
fn bead_work_plan_binding_exposes_additive_bead_id_fields() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let issues = PyList::empty_bound(py);
        append_json(
            py,
            &issues,
            json!({
                "id": "beads-1",
                "title": "Epic",
                "status": "open",
                "issue_type": "plan",
                "tier": "epic",
                "parent_id": null
            }),
        );
        append_json(
            py,
            &issues,
            json!({
                "id": "beads-1.0",
                "title": "Closed blocker",
                "status": "closed",
                "issue_type": "phase",
                "parent_id": "beads-1"
            }),
        );
        append_json(
            py,
            &issues,
            json!({
                "id": "beads-1.1",
                "title": "Large phase",
                "status": "open",
                "issue_type": "phase",
                "parent_id": "beads-1",
                "size": "large",
                "dependencies": [{
                    "issue_id": "beads-1.1",
                    "depends_on_id": "beads-1.0"
                }]
            }),
        );

        let result =
            py_bead_build_epic_work_plan_from_issues(py, &issues, "beads-1")
                .unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();

        assert_eq!(value["epic_id"], json!("beads-1"));
        assert_eq!(value["launch_tag_id"], json!("beads-1"));
        assert_eq!(value["total_phase_count"], json!(2));
        assert_eq!(value["phase_bead_ids"], json!(["beads-1.0", "beads-1.1"]));
        assert_eq!(value["waves"][0][0]["bead_id"], json!("beads-1.1"));
        assert_eq!(value["waves"][0][0]["agent_name"], json!("beads-1.1"));
        assert_eq!(value["waves"][0][0]["size"], json!("large"));
        assert_eq!(value["waves"][0][0]["waits_on"], json!([]));
        assert_eq!(
            value["waves"][0][0]["blocker_bead_ids"],
            json!(["beads-1.0"])
        );
        assert_eq!(value["waves"][0][0]["wave"], json!(0));
        assert_eq!(value["waves"][0][0]["expect_commit"], json!(true));
        assert_eq!(value["land_agent_name"], json!("beads-1.land"));
        assert_eq!(value["land_waits_on"], json!(["beads-1.1"]));
    });
}

#[test]
fn bead_work_plan_binding_carries_the_phase_commit_opt_out() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let issues = PyList::empty_bound(py);
        append_json(
            py,
            &issues,
            json!({
                "id": "beads-1",
                "title": "Epic",
                "status": "open",
                "issue_type": "plan",
                "tier": "epic",
                "parent_id": null
            }),
        );
        append_json(
            py,
            &issues,
            json!({
                "id": "beads-1.1",
                "title": "Verify only",
                "status": "open",
                "issue_type": "phase",
                "parent_id": "beads-1",
                "size": "xsmall",
                "expect_commit": false
            }),
        );

        let result =
            py_bead_build_epic_work_plan_from_issues(py, &issues, "beads-1")
                .unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["waves"][0][0]["bead_id"], json!("beads-1.1"));
        assert_eq!(value["waves"][0][0]["expect_commit"], json!(false));
    });
}

#[test]
fn bead_close_binding_stamps_the_supplied_author_on_the_close_event() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let issue = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Closable".to_string(),
            issue_type: IssueTypeWire::Task,
            size: Some(PhaseSizeWire::Small),
            task_type: Some("bug".to_string()),
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        py_bead_close(
            py,
            path,
            vec![issue.id.clone()],
            None,
            None,
            false,
            Some("2026-01-01T00:01:00Z".to_string()),
            None,
            Some("worker".to_string()),
            None,
            None,
            false,
            None,
        )
        .unwrap();
    });

    let streams = beads_dir.join("events/streams");
    let mut found = false;
    for entry in fs::read_dir(&streams).unwrap() {
        let text = fs::read_to_string(entry.unwrap().path()).unwrap();
        for line in text.lines() {
            let value: serde_json::Value = serde_json::from_str(line).unwrap();
            if value["operation"] == "issue_closed"
                && value["issue_id"] == issue.id.as_str()
            {
                assert_eq!(value["actor"], "worker");
                assert_eq!(value["payload"]["closed_by"], "worker");
                found = true;
            }
        }
    }
    assert!(found, "expected one stamped issue_closed event");
}

#[test]
fn failed_close_recovery_binding_round_trips_provenance_and_failure_facts() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let issue = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Recoverable close".to_string(),
            issue_type: IssueTypeWire::Task,
            size: Some(PhaseSizeWire::Small),
            task_type: Some("bug".to_string()),
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_recover_failed_closes").is_ok());
        let close_provenance = json_value_to_py(
            py,
            &json!({
                "run_id": "run-origin-42",
                "agent_name": "worker.agent",
                "artifact_dir": "/tmp/run-origin-42"
            }),
        )
        .unwrap()
        .into_bound(py)
        .downcast::<PyDict>()
        .unwrap()
        .to_owned();
        let close = py_bead_close(
            py,
            beads_dir.to_str().unwrap(),
            vec![issue.id.clone()],
            None,
            None,
            false,
            Some("2026-01-01T00:01:00Z".to_string()),
            None,
            Some("worker.agent".to_string()),
            None,
            Some(close_provenance),
            false,
            None,
        )
        .unwrap();
        let close = py_to_json_value(close.bind(py)).unwrap();
        let close_event_id = close["issues"][0]["close_event_id"]
            .as_str()
            .unwrap()
            .to_string();

        let request = json_value_to_py(
            py,
            &json!({
                "run_id": "run-origin-42",
                "failed_at": "2026-01-01T00:02:00Z",
                "failure_code": "hook_failed",
                "evidence_locations": ["/tmp/run-origin-42/finalizer.json"],
                "note": "STITCH FAILED: finalizer hook failed; workspace /tmp/worker.",
                "actor": "sase-finalizer"
            }),
        )
        .unwrap()
        .into_bound(py)
        .downcast::<PyDict>()
        .unwrap()
        .to_owned();
        let recovered = py_bead_recover_failed_closes(
            py,
            beads_dir.to_str().unwrap(),
            &request,
            None,
        )
        .unwrap();
        let recovered = py_to_json_value(recovered.bind(py)).unwrap();
        assert_eq!(recovered["changed"], json!(true));
        assert_eq!(recovered["recovered"][0]["close_event_id"], close_event_id);
        assert!(recovered["skipped"].as_array().unwrap().is_empty());
    });

    let issue = core_bead_read_event_store_issues(&beads_dir)
        .unwrap()
        .into_iter()
        .find(|candidate| candidate.id == issue.id)
        .unwrap();
    assert_eq!(issue.status, sase_core::bead::StatusWire::Open);
    assert_eq!(
        issue.completion_failure.as_ref().unwrap().run_id,
        "run-origin-42"
    );
    assert_eq!(issue.close_history.len(), 1);
    assert!(issue
        .notes
        .iter()
        .any(|note| note.text.starts_with("STITCH FAILED:")));
}

#[test]
fn bead_attachment_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let issue = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Notes".to_string(),
            issue_type: IssueTypeWire::Plan,
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_attachment_roster").is_ok());
        assert!(module.getattr("bead_attachment_references").is_ok());

        let attachments = json_value_to_py(
            py,
            &json!([{
                "name": "login.png",
                "sha256": "9f2c1e0b77aa4c10d5e6f3a2b1c9d8e7f6a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1",
                "size_bytes": 188416,
                "mime_type": "image/png",
            }]),
        )
        .unwrap()
        .into_bound(py);
        let attachments = attachments.downcast::<PyList>().unwrap().clone();
        let noted = py_bead_append_note(
            py,
            beads_dir.to_str().unwrap(),
            &issue.id,
            "Crash @attachment:login.png",
            Some("agent-1".to_string()),
            Some("2026-01-01T00:01:00Z".to_string()),
            Some(attachments),
            None,
        )
        .unwrap();
        let noted = py_to_json_value(noted.bind(py)).unwrap();
        assert_eq!(
            noted["issue"]["notes"][0]["attachments"][0]["name"],
            json!("login.png")
        );

        let roster = py_bead_attachment_roster(
            py,
            beads_dir.to_str().unwrap(),
            &issue.id,
        )
        .unwrap();
        let roster = py_to_json_value(roster.bind(py)).unwrap();
        assert_eq!(roster.as_array().unwrap().len(), 1);
        assert_eq!(roster[0]["name"], json!("login.png"));
        assert_eq!(roster[0]["ordinal"], json!(1));

        let references =
            py_bead_attachment_references(py, beads_dir.to_str().unwrap())
                .unwrap();
        let references = py_to_json_value(references.bind(py)).unwrap();
        assert_eq!(references.as_array().unwrap().len(), 1);
        assert_eq!(references[0]["current"], json!(true));
    });
}

#[test]
fn bead_record_return_binding_round_trips_and_validates() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let plan = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Plan".to_string(),
            issue_type: IssueTypeWire::Plan,
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();
    let phase = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Phase".to_string(),
            issue_type: IssueTypeWire::Phase,
            parent_id: Some(plan.id.clone()),
            close_requires_return: Some(true),
            now: Some("2026-01-01T00:01:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_record_return").is_ok());

        let request = json_value_to_py(
            py,
            &json!({
                "outcome": "done",
                "summary": "Did the work",
                "verify": "Ran just check",
                "evidence": ["abc1234567890"],
                "recorded_by": "worker",
                "run": "run-1",
                "now": "2026-01-01T00:02:00Z"
            }),
        )
        .unwrap()
        .into_bound(py)
        .downcast::<PyDict>()
        .unwrap()
        .to_owned();
        let recorded = py_bead_record_return(
            py,
            beads_dir.to_str().unwrap(),
            &phase.id,
            &request,
            None,
        )
        .unwrap();
        let recorded = py_to_json_value(recorded.bind(py)).unwrap();
        assert_eq!(recorded["issue"]["return"]["outcome"], json!("done"));

        // Invalid shape surfaces as ValueError.
        let bad = json_value_to_py(
            py,
            &json!({
                "outcome": "done",
                "summary": "Did the work",
                "verify": "Ran just check",
                "evidence": ["abc1234"],
                "no_evidence": "reason",
                "now": "2026-01-01T00:03:00Z"
            }),
        )
        .unwrap()
        .into_bound(py)
        .downcast::<PyDict>()
        .unwrap()
        .to_owned();
        let error = py_bead_record_return(
            py,
            beads_dir.to_str().unwrap(),
            &phase.id,
            &bad,
            None,
        )
        .unwrap_err();
        assert!(error.to_string().contains("exactly one of evidence"));
    });
}

#[test]
fn bead_record_contribution_binding_round_trips_and_validates() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let plan = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Plan".to_string(),
            issue_type: IssueTypeWire::Plan,
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let record = |request: JsonValue| {
            let request = json_value_to_py(py, &request).unwrap();
            module
                .getattr("bead_record_contribution")
                .unwrap()
                .call1((beads_dir.to_str().unwrap(), &plan.id, request))
                .map(|recorded| py_to_json_value(&recorded).unwrap())
        };

        // Only the agent and the outcome are required.
        let recorded =
            record(json!({"agent": "demo.cdx", "outcome": "stopped"})).unwrap();
        assert_eq!(recorded["changed"], json!(true));
        assert_eq!(
            recorded["issue"]["contributions"],
            json!([{
                "schema_version": 1,
                "agent": "demo.cdx",
                "outcome": "stopped",
                "tries": 1,
            }])
        );

        let crashed = record(json!({
            "agent": "demo.cdx", "outcome": "failed",
            "cause": {"kind": "failed", "text": "no /home/me/reply.md"},
        }))
        .unwrap();
        assert_eq!(
            crashed["issue"]["contributions"][0]["cause"],
            json!({"kind": "failed", "text": "no reply.md"})
        );

        let error = record(json!({"agent": "demo.cdx", "outcome": "partial"}))
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("not a valid BeadRecordContributionRequestWire dict"));
    });
}

#[test]
fn bead_bindings_carry_the_answer_requirement_and_receipt() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let path = beads_dir.to_str().unwrap();
    let digest = format!("sha256:{}", "a".repeat(64));

    Python::with_gil(|py| {
        let dict = |value: JsonValue| {
            json_value_to_py(py, &value)
                .unwrap()
                .into_bound(py)
                .downcast_into::<PyDict>()
                .unwrap()
        };
        let created = py_bead_create(
            py,
            path,
            &dict(json!({
                "title": "Question",
                "issue_type": "task",
                "size": "small",
                "task_type": "bug",
                "close_requires_answer": true,
                "now": "2026-01-01T00:00:00Z"
            })),
            None,
        )
        .unwrap();
        let created = py_to_json_value(created.bind(py)).unwrap();
        assert_eq!(created["issue"]["close_requires_answer"], json!(true));
        let bead_id = created["issue"]["id"].as_str().unwrap();

        let error = py_bead_update(
            py,
            path,
            bead_id,
            &dict(json!({
                "status": "closed",
                "now": "2026-01-02T00:00:00Z"
            })),
            None,
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("close_requires_answer: "),
            "update refusal must keep the typed prefix, got: {error}"
        );

        let recorded = py_bead_record_return(
            py,
            path,
            bead_id,
            &dict(json!({
                "outcome": "done",
                "summary": "Answered",
                "verify": "Read the answer",
                "no_evidence": "The answer is the evidence",
                "answer_digest": digest,
                "now": "2026-01-03T00:00:00Z"
            })),
            None,
        )
        .unwrap();
        let recorded = py_to_json_value(recorded.bind(py)).unwrap();
        assert_eq!(recorded["issue"]["return"]["answer_digest"], json!(digest));
    });
}

#[test]
fn bead_update_binding_exposes_close_requires_return_prefix() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let plan = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Plan".to_string(),
            issue_type: IssueTypeWire::Plan,
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();
    let phase = core_bead_create_issue(
        &beads_dir,
        BeadCreateRequestWire {
            title: "Stamped".to_string(),
            issue_type: IssueTypeWire::Phase,
            parent_id: Some(plan.id.clone()),
            close_requires_return: Some(true),
            now: Some("2026-01-01T00:01:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap();

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        let fields = json_value_to_py(
            py,
            &json!({
                "status": "closed",
                "now": "2026-01-02T00:00:00Z"
            }),
        )
        .unwrap();
        let fields = fields.bind(py).downcast::<PyDict>().unwrap();
        let error =
            py_bead_update(py, path, &phase.id, fields, None).unwrap_err();
        let text = error.to_string();
        assert!(
            text.contains("close_requires_return"),
            "update refusal must keep the typed prefix, got: {text}"
        );
        assert!(text.contains(&phase.id));
    });
}

#[test]
fn bead_active_blocker_ids_binding_reports_open_closed_and_missing_targets() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");
    let create = |title: &str, now: &str| {
        core_bead_create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: title.to_string(),
                issue_type: IssueTypeWire::Task,
                size: Some(PhaseSizeWire::Small),
                task_type: Some("bug".to_string()),
                now: Some(now.to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
    };
    let open_blocker = create("Open blocker", "2026-01-01T00:00:00Z");
    let closed_blocker = create("Closed blocker", "2026-01-01T00:00:01Z");
    let dependent = create("Dependent", "2026-01-01T00:00:02Z");
    let unblocked = create("Unblocked", "2026-01-01T00:00:03Z");
    core_bead_add_dependency(&beads_dir, &dependent.id, &open_blocker.id, None)
        .unwrap();
    core_bead_add_dependency(
        &beads_dir,
        &dependent.id,
        &closed_blocker.id,
        None,
    )
    .unwrap();

    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        assert!(module.getattr("bead_active_blocker_ids").is_ok());
        let path = beads_dir.to_str().unwrap();
        py_bead_close(
            py,
            path,
            vec![closed_blocker.id.clone()],
            None,
            None,
            false,
            Some("2026-01-01T00:01:00Z".to_string()),
            None,
            Some("owner".to_string()),
            None,
            None,
            false,
            None,
        )
        .unwrap();

        let blocked =
            py_bead_active_blocker_ids(py, path, &dependent.id).unwrap();
        assert_eq!(blocked, vec![open_blocker.id.clone()]);

        let suffix = dependent.id.rsplit_once('-').unwrap().1.to_string();
        let via_shorthand =
            py_bead_active_blocker_ids(py, path, &suffix).unwrap();
        assert_eq!(via_shorthand, vec![open_blocker.id.clone()]);

        let clear =
            py_bead_active_blocker_ids(py, path, &unblocked.id).unwrap();
        assert!(clear.is_empty());
    });
}

#[test]
fn bead_create_binding_supports_initial_attachments_capability() {
    assert!(py_bead_create_supports_initial_attachments());
    assert_eq!(py_bead_create_wire_schema_version(), 1);
}

#[test]
fn bead_bindings_round_trip_works_on_through_a_delivered_close() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        let dict = |value: JsonValue| {
            json_value_to_py(py, &value)
                .unwrap()
                .into_bound(py)
                .downcast_into::<PyDict>()
                .unwrap()
        };
        let create = |title: &str, works_on: JsonValue| {
            let request = dict(json!({
                "title": title,
                "issue_type": "task",
                "size": "small",
                "task_type": "bug",
                "works_on": works_on,
                "now": "2026-01-01T00:00:00Z"
            }));
            let created = py_bead_create(py, path, &request, None).unwrap();
            py_to_json_value(created.bind(py)).unwrap()["issue"].clone()
        };
        assert!(py_bead_create_supports_works_on());

        let named = create("Named", JsonValue::Null);
        assert!(named.get("works_on").is_none());
        let works_on = json!({"bead_id": named["id"], "close": "when_done"});
        let run = create("Run", works_on.clone());
        assert_eq!(run["works_on"], works_on);
        assert_eq!(run["close_requires_return"], json!(true));

        let run_id = run["id"].as_str().unwrap();
        py_bead_record_return(
            py,
            path,
            run_id,
            &dict(json!({
                "outcome": "done",
                "summary": "Fixed",
                "verify": "Ran the tests",
                "no_evidence": "test",
                "now": "2026-01-02T00:00:00Z"
            })),
            None,
        )
        .unwrap();
        let closed = py_bead_close(
            py,
            path,
            vec![run_id.to_string()],
            None,
            None,
            false,
            Some("2026-01-03T00:00:00Z".to_string()),
            None,
            None,
            None,
            None,
            false,
            None,
        )
        .unwrap();
        let closed = py_to_json_value(closed.bind(py)).unwrap();
        assert_eq!(closed["closed_ids"], json!([run["id"], named["id"]]));
        assert_eq!(closed["cascade_closed_ids"], json!([named["id"]]));
        assert_eq!(closed["issues"][0]["works_on"], works_on);
        let reason = closed["issues"][1]["close_reason"].as_str();
        assert_eq!(py_bead_delivered_by(reason), Some(run_id));
        assert_eq!(py_bead_delivered_by(Some("finished")), None);
        assert_eq!(py_bead_delivered_by(None), None);
    });
}

#[test]
fn bead_create_binding_round_trips_initial_attachments() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let beads_dir = temp.path().join("beads");

    Python::with_gil(|py| {
        let path = beads_dir.to_str().unwrap();
        // Detect the capability before any write: older bindings lack it.
        assert!(py_bead_create_supports_initial_attachments());
        let request = json_value_to_py(
            py,
            &json!({
                "title": "Image task",
                "issue_type": "task",
                "size": "small",
                "task_type": "bug",
                "notes": "Shot @attachment:shot.png",
                "initial_attachments": [{
                    "name": "shot.png",
                    "sha256": "9f2c1e0b77aa4c10d5e6f3a2b1c9d8e7f6a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1",
                    "size_bytes": 188416,
                    "mime_type": "image/png",
                    "image": {"width": 1280, "height": 720},
                    "origin": "athena",
                }],
                "now": "2026-01-01T00:00:00Z"
            }),
        )
        .unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let created = py_bead_create(py, path, request, None).unwrap();
        let value = py_to_json_value(created.bind(py)).unwrap();
        assert_eq!(
            value["issue"]["notes"][0]["attachments"][0]["name"],
            json!("shot.png")
        );

        // Attachments without note text are rejected before any write.
        let bad = json_value_to_py(
            py,
            &json!({
                "title": "Orphan",
                "issue_type": "plan",
                "notes": "   ",
                "initial_attachments": [{
                    "name": "shot.png",
                    "sha256": "9f2c1e0b77aa4c10d5e6f3a2b1c9d8e7f6a5b4c3d2e1f0a9b8c7d6e5f4a3b2c1",
                    "size_bytes": 188416,
                    "mime_type": "image/png",
                }],
                "now": "2026-01-01T00:01:00Z"
            }),
        )
        .unwrap();
        let bad = bad.bind(py).downcast::<PyDict>().unwrap();
        let error = py_bead_create(py, path, bad, None).unwrap_err();
        assert!(error.to_string().contains("require note text"), "{error}");

        // A released client omits the field and keeps the legacy behavior.
        let legacy = json_value_to_py(
            py,
            &json!({
                "title": "Legacy",
                "issue_type": "plan",
                "now": "2026-01-01T00:02:00Z"
            }),
        )
        .unwrap();
        let legacy = legacy.bind(py).downcast::<PyDict>().unwrap();
        let created = py_bead_create(py, path, legacy, None).unwrap();
        let value = py_to_json_value(created.bind(py)).unwrap();
        let notes = value["issue"]
            .get("notes")
            .and_then(|notes| notes.as_array());
        assert!(notes.is_none_or(|notes| notes.is_empty()));
    });
}

#[test]
fn standing_bindings_round_trip_an_open_and_settled_run() {
    pyo3::prepare_freethreaded_python();
    let temp = tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let dir = temp.path().join("beads");
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let path = dir.to_str().unwrap();
        let dict = |value: JsonValue| json_value_to_py(py, &value).unwrap();
        let create = dict(json!({
            "issue_type": "task", "task_type": "standing", "title": "Files fit",
            "size": "small", "external_ref": "standing:files"
        }));
        let created = module
            .getattr("bead_create")
            .unwrap()
            .call1((path, create, "human"))
            .unwrap();
        let task = py_to_json_value(&created).unwrap();
        let id = task["issue"]["id"].as_str().unwrap();
        let pause = module.getattr("bead_standing_pause").unwrap();
        assert!(pause.call1((path, id, "stop", py.None(), "agent")).is_err());
        pause.call1((path, id, "stop", py.None(), "host")).unwrap();
        module
            .getattr("bead_standing_resume")
            .unwrap()
            .call1((path, id, py.None(), "bridge"))
            .unwrap();
        let job = "job-run:docs/check/123";
        let request = dict(json!({
            "standing_id": id, "title": "Fix docs", "external_ref": job,
            "size": "small", "item": "docs", "evidence": "docs out of date"
        }));
        let started = module
            .getattr("bead_standing_start")
            .unwrap()
            .call1((path, request, "host"))
            .unwrap();
        let started = py_to_json_value(&started).unwrap();
        let run = started["issue"]["id"].as_str().unwrap();
        assert_eq!(
            started["issue"]["works_on"],
            json!({"bead_id": id, "close": "never"})
        );
        let held = module
            .getattr("bead_standing_hold")
            .unwrap()
            .call1((path, job, py.None(), "host"))
            .unwrap();
        assert_eq!(
            py_to_json_value(&held).unwrap()["dependency"]["depends_on_id"],
            run
        );
        let finish = dict(json!({
            "verdict": "fixed", "summary": "Updated", "verify": "Check docs", "evidence": ["abcdef0"]
        }));
        module
            .getattr("bead_standing_settle")
            .unwrap()
            .call1((path, run, finish, "host"))
            .unwrap();
        let page = module
            .getattr("bead_runs")
            .unwrap()
            .call1((path, id))
            .unwrap();
        let page = py_to_json_value(&page).unwrap();
        assert_eq!(page["total"], 1);
        let closed = &page["runs"][0];
        assert_eq!(closed["id"], run);
        assert_eq!(closed["status"], "closed");
        assert_eq!(closed["task_type_fields"]["verdict"], "fixed");
        assert_eq!(closed["return"]["outcome"], "done");

        let log = module.getattr("bead_standing_log").unwrap();
        let ask = |limit: u64| {
            log.call1((dict(json!({
                "now": "2026-01-02T12:00:00Z", "timezone": "UTC", "limit": limit,
                "sources": [{
                    "beads_dir": path, "task_id": id,
                    "project_key": "gh_acme__docs", "project_name": "docs",
                    "last_check": {
                        "at": "2026-01-02T11:00:00Z", "machine": "one",
                        "answer": "true"
                    }
                }]
            })),))
        };
        let answer = py_to_json_value(&ask(5).unwrap()).unwrap();
        assert_eq!(answer["tasks"][0]["state"], "true");
        assert_eq!(answer["tasks"][0]["totals"]["fixed"], 1);
        assert_eq!(answer["periods"][0]["kind"], "today");
        let entries = answer["periods"][0]["entries"].as_array().unwrap();
        let listed = entries.iter().find(|e| e["type"] == "run").unwrap();
        assert_eq!(listed["run_id"], run);
        assert!(ask(0).unwrap_err().is_instance_of::<PyValueError>(py));
    });
}

#[test]
fn reviewed_verdict_bindings_store_and_read_one_close() {
    pyo3::prepare_freethreaded_python();
    let temp = tempdir().unwrap();
    core_bead_init_store(temp.path(), "beads", "sase", "owner").unwrap();
    let dir = temp.path().join("beads");
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let path = dir.to_str().unwrap();
        let dict = |value: JsonValue| json_value_to_py(py, &value).unwrap();
        let create = |fields: JsonValue| {
            let created = module
                .getattr("bead_create")
                .unwrap()
                .call1((path, dict(fields), "human"))
                .unwrap();
            py_to_json_value(&created).unwrap()["issue"]["id"]
                .as_str()
                .unwrap()
                .to_string()
        };
        let task = create(json!({
            "issue_type": "task", "task_type": "standing", "title": "Docs fit",
            "size": "small", "external_ref": "standing:docs"
        }));
        let bead = create(json!({
            "issue_type": "task", "task_type": "bob", "title": "Fix docs",
            "size": "small", "works_on": {"bead_id": task, "close": "never"}
        }));
        let closed_at = "2026-01-02T00:00:00Z";
        sase_core::bead::mutation::close_issues(
            &dir,
            std::slice::from_ref(&bead),
            Some("reviewed".into()),
            Some(sase_core::bead::wire::BeadResolutionWire::Canceled),
            false,
            Some(closed_at.into()),
        )
        .unwrap();
        let store = |origin: &str| {
            let request = dict(json!({
                "verdict": "fixed", "items": ["docs"], "closed_at": closed_at
            }));
            module
                .getattr("bead_store_reviewed_verdict")
                .unwrap()
                .call1((path, &bead, request, origin))
                .map(|stored| py_to_json_value(&stored).unwrap())
        };
        assert!(store("agent").is_err());
        let stored = store("host").unwrap();
        assert_eq!(stored["changed"], json!(true));
        assert_eq!(store("host").unwrap()["changed"], json!(false));

        let read = |closed_at: Option<&str>| {
            let fields = dict(stored["issue"]["task_type_fields"].clone());
            let verdict = module
                .getattr("bead_reviewed_verdict")
                .unwrap()
                .call1((fields, closed_at))
                .unwrap();
            py_to_json_value(&verdict).unwrap()
        };
        assert_eq!(
            read(Some(closed_at)),
            json!({"verdict": "fixed", "items": ["docs"], "missed_items": []})
        );
        assert_eq!(read(Some("2026-01-03T00:00:00Z")), JsonValue::Null);
        assert_eq!(read(None), JsonValue::Null);
    });
}
