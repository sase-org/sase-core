use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::sase_core_rs;
use serde_json::json;

fn healthy_chop_overrun_request_json() -> JsonValue {
    json!({
        "schema_version": CHOP_OVERRUN_SCHEMA_VERSION,
        "now": "2026-08-12T09:15:00-04:00",
        "interval_seconds": 60,
        "runs": [{
            "status": "success",
            "started_at": "2026-08-12T09:12:35-04:00",
            "duration_ms": 65_000,
            "script_duration_ms": null
        }]
    })
}

#[test]
fn chop_overrun_binding_returns_exact_plain_python_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        assert_eq!(
            py_chop_overrun_wire_schema_version(),
            CHOP_OVERRUN_SCHEMA_VERSION
        );
        let request_obj =
            json_value_to_py(py, &healthy_chop_overrun_request_json()).unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
        let result = py_classify_chop_overrun(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(
            value,
            json!({
                "schema_version": CHOP_OVERRUN_SCHEMA_VERSION,
                "level": "over",
                "sampled_runs": 1,
                "over_runs": 1,
                "worst_ratio": 65_000.0 / 60_000.0,
                "worst_blocking_ms": 65_000,
                "latest_ratio": 65_000.0 / 60_000.0,
                "run_ratios": [65_000.0 / 60_000.0],
            })
        );
        assert!(result.bind(py).downcast::<PyDict>().is_ok());
        let keys = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        assert_eq!(
            keys,
            vec![
                "schema_version",
                "level",
                "sampled_runs",
                "over_runs",
                "worst_ratio",
                "worst_blocking_ms",
                "latest_ratio",
                "run_ratios",
            ]
        );
    });
}

#[test]
fn chop_overrun_binding_maps_schema_and_structural_errors_to_value_error() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let mut schema = healthy_chop_overrun_request_json();
        schema["schema_version"] = json!(CHOP_OVERRUN_SCHEMA_VERSION + 1);

        let mut structural = healthy_chop_overrun_request_json();
        structural["interval_seconds"] = json!(0);

        let mut unknown = healthy_chop_overrun_request_json();
        unknown
            .as_object_mut()
            .unwrap()
            .insert("surprise".to_string(), json!(true));

        for (value, expected) in [
            (schema, "schema_version_mismatch"),
            (structural, "non_positive_interval"),
            (unknown, "unknown field `surprise`"),
        ] {
            let request_obj = json_value_to_py(py, &value).unwrap();
            let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
            let error = py_classify_chop_overrun(py, request).unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
            assert!(error.to_string().contains(expected), "{}", error);
        }
    });
}

fn healthy_axe_status_request_json() -> JsonValue {
    json!({
        "schema_version": 1,
        "generated_at": "2026-07-23T12:00:00-04:00",
        "desired_state": {
            "state": "running",
            "source": "binding-test",
            "timestamp": "2026-07-23T11:55:00-04:00"
        },
        "orchestrator": {
            "lifecycle_lock_held": true,
            "lock_holder": {"pid": 100, "live": true},
            "orchestrator_pid_file": {"pid": 100, "live": true},
            "legacy_pid_file": {"pid": null, "live": null}
        },
        "maintenance": null,
        "hook_runners": {"current": 1, "maximum": 3},
        "agent_runners": {"current": 2, "maximum": 4},
        "lumberjacks": [{
            "name": "hooks",
            "configured": true,
            "interval_seconds": 60,
            "configured_chops": ["zeta", "alpha", "zeta"],
            "recorded_pid": 200,
            "reported_state": "running",
            "process_live": true,
            "started_at": "2026-07-23T11:50:00-04:00",
            "start_age_seconds": 600,
            "heartbeat_at": "2026-07-23T11:59:30-04:00",
            "heartbeat_age_seconds": 30,
            "cycles_run": 10,
            "errors_encountered": 2,
            "uptime_seconds": 600
        }],
        "latest_lifecycle_event": {
            "event": "start",
            "timestamp": "2026-07-23T11:50:00-04:00",
            "source": "binding-test",
            "outcome": "started",
            "success": true,
            "reason": null,
            "orchestrator_pid": 100,
            "age_seconds": 600
        },
        "collection_error": null
    })
}

#[test]
fn axe_status_binding_returns_exact_plain_python_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        assert_eq!(
            py_axe_status_wire_schema_version(),
            AXE_STATUS_SCHEMA_VERSION
        );
        let request_obj =
            json_value_to_py(py, &healthy_axe_status_request_json()).unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
        let result = py_classify_axe_status(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(
            value,
            json!({
                "schema_version": 1,
                "generated_at": "2026-07-23T12:00:00-04:00",
                "state": "running",
                "health": "healthy",
                "summary": "AXE is running and healthy.",
                "exit_code": 0,
                "desired_state": {
                    "state": "running",
                    "source": "binding-test",
                    "timestamp": "2026-07-23T11:55:00-04:00"
                },
                "orchestrator": {
                    "state": "running",
                    "coherence": "coherent",
                    "live_pids": [100],
                    "lifecycle_lock_held": true,
                    "lock_holder": {"pid": 100, "live": true},
                    "orchestrator_pid_file": {"pid": 100, "live": true},
                    "legacy_pid_file": {"pid": null, "live": null}
                },
                "maintenance": null,
                "hook_runners": {"current": 1, "maximum": 3},
                "agent_runners": {"current": 2, "maximum": 4},
                "lumberjacks": [{
                    "name": "hooks",
                    "state": "running",
                    "stale_threshold_seconds": 180,
                    "configured": true,
                    "interval_seconds": 60,
                    "configured_chops": ["alpha", "zeta"],
                    "recorded_pid": 200,
                    "reported_state": "running",
                    "process_live": true,
                    "started_at": "2026-07-23T11:50:00-04:00",
                    "start_age_seconds": 600,
                    "heartbeat_at": "2026-07-23T11:59:30-04:00",
                    "heartbeat_age_seconds": 30,
                    "cycles_run": 10,
                    "errors_encountered": 2,
                    "uptime_seconds": 600
                }],
                "latest_lifecycle_event": {
                    "event": "start",
                    "timestamp": "2026-07-23T11:50:00-04:00",
                    "source": "binding-test",
                    "outcome": "started",
                    "success": true,
                    "reason": null,
                    "orchestrator_pid": 100,
                    "age_seconds": 600
                },
                "issues": [],
                "collection_error": null
            })
        );
        assert!(result.bind(py).downcast::<PyDict>().is_ok());
        let keys = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        assert_eq!(
            keys,
            vec![
                "schema_version",
                "generated_at",
                "state",
                "health",
                "summary",
                "exit_code",
                "desired_state",
                "orchestrator",
                "maintenance",
                "hook_runners",
                "agent_runners",
                "lumberjacks",
                "latest_lifecycle_event",
                "issues",
                "collection_error",
            ]
        );
    });
}

#[test]
fn axe_status_public_projection_binding_preserves_user_values() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let mut request_json = healthy_axe_status_request_json();
        request_json["lumberjacks"][0]["name"] = json!("chop-watch");
        request_json["lumberjacks"][0]["configured_chops"] =
            json!(["chop-test"]);
        request_json["lumberjacks"][0]["heartbeat_age_seconds"] = json!(500);

        let request_obj = json_value_to_py(py, &request_json).unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
        let snapshot = py_classify_axe_status(py, request).unwrap();
        let snapshot = snapshot.bind(py).downcast::<PyDict>().unwrap();
        let projected = py_project_axe_status_public(py, snapshot).unwrap();
        let value = py_to_json_value(projected.bind(py)).unwrap();

        assert_eq!(value["schema_version"], json!(2));
        assert_eq!(value["routines"][0]["name"], json!("chop-watch"));
        assert_eq!(value["routines"][0]["routine_name"], json!("chop-watch"));
        assert_eq!(
            value["routines"][0]["configured_jobs"],
            json!(["chop-test"])
        );
        assert_eq!(
            value["issues"][0]["code"],
            json!("routine_stale_heartbeat")
        );
        assert_eq!(value["issues"][0]["subject"], json!("chop-watch"));
        assert_eq!(
                value["issues"][0]["summary"],
                json!(
                    "Configured routine `chop-watch` has a stale heartbeat (500s; threshold 180s)."
                )
            );
        assert!(!value.to_string().contains("job-watch"));
        assert!(!value.to_string().contains("job-test"));
    });
}

#[test]
fn axe_status_binding_maps_schema_structural_and_unknown_errors_to_value_error()
{
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let mut schema = healthy_axe_status_request_json();
        schema["schema_version"] = json!(2);

        let mut structural = healthy_axe_status_request_json();
        structural["lumberjacks"][0]["interval_seconds"] = JsonValue::Null;

        let mut unknown = healthy_axe_status_request_json();
        unknown
            .as_object_mut()
            .unwrap()
            .insert("surprise".to_string(), json!(true));

        for (value, expected) in [
            (schema, "schema_version_mismatch"),
            (structural, "missing_interval"),
            (unknown, "unknown field `surprise`"),
        ] {
            let request_obj = json_value_to_py(py, &value).unwrap();
            let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
            let error = py_classify_axe_status(py, request).unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
            assert!(error.to_string().contains(expected), "{}", error);
        }
    });
}

#[test]
fn chop_clan_contracts_round_trip_through_python_bindings() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let proposal_obj = json_value_to_py(
            py,
            &json!({
                "prompt": "Split the file.",
                "workspace": "git:sase",
                "agent_name": "split_file.src_lib.a1b2",
                "clan": "toobig-@",
                "clan_summary": "[bold]Large module[/bold]"
            }),
        )
        .unwrap();
        let proposal = proposal_obj.bind(py).downcast::<PyDict>().unwrap();
        let normalized =
            py_validate_chop_proposal(py, proposal, 0, None).unwrap();
        let normalized = py_to_json_value(normalized.bind(py)).unwrap();
        assert_eq!(normalized["clan"], json!("toobig-@"));
        assert_eq!(
            normalized["clan_summary"],
            json!("[bold]Large module[/bold]")
        );
        assert_eq!(normalized["agent_name"], json!("split_file.src_lib.a1b2"));

        let decision_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "inhibit_if": [{
                    "provider": "agent_clan",
                    "name_prefix": "toobig-"
                }],
                "agents": [{
                    "name": "toobig-0.split_file.src_lib.a1b2",
                    "agent_clan": "toobig-0",
                    "active": true
                }],
                "now": "2026-07-19T12:00:00Z"
            }),
        )
        .unwrap();
        let decision = decision_obj.bind(py).downcast::<PyDict>().unwrap();
        let evaluated = py_evaluate_chop_decision(py, decision).unwrap();
        let evaluated = py_to_json_value(evaluated.bind(py)).unwrap();
        assert_eq!(evaluated["outcome"], json!("skip"));
        assert_eq!(evaluated["provider"], json!("agent_clan"));

        let config_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "config": {"lumberjacks": {"guard": {"chops": {
                    "split": {"inhibit_if": {"agent_clan": {
                        "name_prefix": "toobig-"
                    }}}
                }}}}
            }),
        )
        .unwrap();
        let config = config_obj.bind(py).downcast::<PyDict>().unwrap();
        let diagnostics = py_validate_axe_config(py, config).unwrap();
        assert_eq!(py_to_json_value(diagnostics.bind(py)).unwrap(), json!([]));
    });
}

#[test]
fn chop_agent_runners_contracts_round_trip_through_python_bindings() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let decision_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "inhibit_if": [{
                    "provider": "agent_runners",
                    "max": 0
                }],
                "agents": [{
                    "name": "foo.cld",
                    "active": true,
                    "holds_runner_slot": true
                }],
                "now": "2026-08-12T12:00:00Z"
            }),
        )
        .unwrap();
        let decision = decision_obj.bind(py).downcast::<PyDict>().unwrap();
        let evaluated = py_evaluate_chop_decision(py, decision).unwrap();
        let evaluated = py_to_json_value(evaluated.bind(py)).unwrap();
        assert_eq!(evaluated["outcome"], json!("skip"));
        assert_eq!(evaluated["provider"], json!("agent_runners"));

        let config_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "config": {"lumberjacks": {"guard": {"chops": {
                    "watch": {"inhibit_if": {"agent_runners": {
                        "max": 0
                    }}}
                }}}}
            }),
        )
        .unwrap();
        let config = config_obj.bind(py).downcast::<PyDict>().unwrap();
        let diagnostics = py_validate_axe_config(py, config).unwrap();
        assert_eq!(py_to_json_value(diagnostics.bind(py)).unwrap(), json!([]));
    });
}

#[test]
fn required_axe_descriptions_round_trip_through_python_binding() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let config_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": 1,
                "require_descriptions": true,
                "config": {"axe": {"lumberjacks": {"checks": {
                    "chops": {"hooks": {}}
                }}}}
            }),
        )
        .unwrap();
        let config = config_obj.bind(py).downcast::<PyDict>().unwrap();

        let diagnostics = py_validate_axe_config(py, config).unwrap();
        let diagnostics = py_to_json_value(diagnostics.bind(py)).unwrap();

        assert_eq!(diagnostics.as_array().unwrap().len(), 2);
        assert!(diagnostics.as_array().unwrap().iter().any(|item| {
            item["code"] == "required_missing"
                && item["path"] == "axe.lumberjacks.checks.description"
        }));
        assert!(diagnostics.as_array().unwrap().iter().any(|item| {
            item["code"] == "required_missing"
                && item["path"]
                    == "axe.lumberjacks.checks.chops.hooks.description"
        }));
    });
}

#[test]
fn axe_description_split_round_trips_through_python_binding() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();

        let result = module
            .getattr("split_axe_description")
            .unwrap()
            .call1(("  Run checks  \r\n\r\nBody line  \r\n",))
            .unwrap()
            .extract::<(String, String)>()
            .unwrap();

        assert_eq!(result, ("Run checks".to_string(), "Body line".to_string()));
    });
}

#[test]
fn chop_subprocess_diagnostic_binding_returns_plain_dict() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(
                    py_normalize_chop_subprocess_diagnostic,
                    &module
                )
                .unwrap(),
            )
            .unwrap();
        let request = json_value_to_py(
                py,
                &json!({
                    "schema_version": 1,
                    "run_id": "20260906T211142_996558",
                    "exit_code": -7,
                    "source_log_path": "/tmp/run.log",
                    "output": "\u{1b}[31mplain failure\u{1b}[0m\nhttps://api.telegram.org/bot123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghi/getUpdates\ntelegram.error.TimedOut: Timed out",
                    "input_omitted_bytes": 4,
                    "had_decode_errors": true,
                    "max_lines": 2,
                    "max_bytes": 200
                }),
            )
            .unwrap();
        let value = module
            .getattr("normalize_chop_subprocess_diagnostic")
            .unwrap()
            .call1((request,))
            .unwrap();
        assert_eq!(
            py_to_json_value(&value).unwrap(),
            json!({
                "schema_version": 1,
                "run_id": "20260906T211142_996558",
                "exit_code": -7,
                "source_log_path": "/tmp/run.log",
                "output_status": "captured",
                "unavailable_reason": null,
                "output_excerpt": "https://api.telegram.org/bot<redacted>/getUpdates\ntelegram.error.TimedOut: Timed out",
                "truncated": true,
                "omitted_lines": 1,
                "omitted_bytes": 4,
                "had_decode_errors": true
            })
        );
    });
}

fn healthy_chop_batch_manifest_json() -> JsonValue {
    json!({
        "schema_version": CHOP_BATCH_SCHEMA_VERSION,
        "batch_id": "batch-1",
        "run": {
            "routine": "guard",
            "job": "split",
            "run_id": "20261117T120000_000001",
        },
        "typed_bundle": {
            "bundle_id": "bundle-7",
            "bundle_digest": "digest-7",
        },
        "clan": "toobig-68",
        "clan_generation": "gen-1",
        "members": [
            {
                "source_index": 0,
                "proposal_id": "fix",
                "agent_name": "toobig-68.split.a1",
                "clan": "toobig-68",
                "clan_generation": "gen-1",
                "launch_role": "join",
                "prompt": "Fix the finding.\n#pr",
                "workspace": "git:sase",
            },
            {
                "source_index": 1,
                "proposal_id": "docs",
                "agent_name": "toobig-68.split.a2",
                "clan": "toobig-68",
                "clan_generation": "gen-1",
                "launch_role": "join",
                "prompt": "Document the fix.\n#pr",
                "workspace": "git:sase",
            },
        ],
    })
}

fn chop_batch_manifest_dict<'py>(
    py: Python<'py>,
    value: &JsonValue,
) -> Bound<'py, PyDict> {
    let obj = json_value_to_py(py, value).unwrap();
    obj.bind(py).downcast::<PyDict>().unwrap().clone()
}

#[test]
fn chop_batch_binding_returns_exact_plain_python_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        assert_eq!(
            py_chop_batch_wire_schema_version(),
            CHOP_BATCH_SCHEMA_VERSION
        );
        let manifest =
            chop_batch_manifest_dict(py, &healthy_chop_batch_manifest_json());
        let validated = py_validate_chop_batch_manifest(py, &manifest).unwrap();
        let value = py_to_json_value(validated.bind(py)).unwrap();
        assert_eq!(value["batch_id"], json!("batch-1"));
        assert_eq!(value["status"], json!("open"));
        assert!(validated.bind(py).downcast::<PyDict>().is_ok());

        let summary = py_summarize_chop_batch(py, &manifest).unwrap();
        let value = py_to_json_value(summary.bind(py)).unwrap();
        assert_eq!(
            value,
            json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "batch_id": "batch-1",
                "batch_status": "open",
                "counts": {
                    "total": 2,
                    "pending": 2,
                    "dispatching": 0,
                    "launched": 0,
                    "skipped": 0,
                    "blocked": 0,
                    "cancelled": 0,
                },
            })
        );
    });
}

#[test]
fn chop_batch_binding_applies_transitions_and_reconciles() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let dispatch_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": healthy_chop_batch_manifest_json(),
                "event": "begin_dispatch",
                "member_index": 0,
            }),
        )
        .unwrap();
        let dispatch = dispatch_obj.bind(py).downcast::<PyDict>().unwrap();
        let next = py_apply_chop_batch_transition(py, dispatch).unwrap();
        let next_value = py_to_json_value(next.bind(py)).unwrap();
        assert_eq!(next_value["members"][0]["status"], json!("dispatching"));

        let ack_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": next_value,
                "event": "acknowledge_launch",
                "member_index": 0,
            }),
        )
        .unwrap();
        let ack = ack_obj.bind(py).downcast::<PyDict>().unwrap();
        let launched = py_apply_chop_batch_transition(py, ack).unwrap();
        let launched_value = py_to_json_value(launched.bind(py)).unwrap();
        assert_eq!(launched_value["members"][0]["status"], json!("launched"));

        let reconcile_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": launched_value,
                "observations": [{
                    "agent_name": "toobig-68.split.a2",
                    "observation": "reservation_only",
                }],
            }),
        )
        .unwrap();
        let reconcile = reconcile_obj.bind(py).downcast::<PyDict>().unwrap();
        let resume = py_reconcile_chop_batch(py, reconcile).unwrap();
        let resume_value = py_to_json_value(resume.bind(py)).unwrap();
        assert_eq!(resume_value["to_launch"], json!([1]));
        assert_eq!(resume_value["already_launched"], json!([0]));
        assert_eq!(resume_value["blocked"], json!([]));

        // Launching without a prior dispatch is rejected, so Python
        // callers cannot mark a member launched before spawning it.
        let bad_ack_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": healthy_chop_batch_manifest_json(),
                "event": "acknowledge_launch",
                "member_index": 1,
            }),
        )
        .unwrap();
        let bad_ack = bad_ack_obj.bind(py).downcast::<PyDict>().unwrap();
        let error = py_apply_chop_batch_transition(py, bad_ack).unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(
            error.to_string().contains("launch_without_dispatch"),
            "{}",
            error
        );

        // Unknown wire fields are rejected fail-closed.
        let mut unknown = healthy_chop_batch_manifest_json();
        unknown["surprise"] = json!(true);
        let unknown_manifest = chop_batch_manifest_dict(py, &unknown);
        let error =
            py_validate_chop_batch_manifest(py, &unknown_manifest).unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(error.to_string().contains("surprise"), "{}", error);
    });
}

#[test]
fn chop_batch_binding_settles_a_launch_that_crosses_cancellation() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let dispatch_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": healthy_chop_batch_manifest_json(),
                "event": "begin_dispatch",
                "member_index": 0,
            }),
        )
        .unwrap();
        let dispatch = dispatch_obj.bind(py).downcast::<PyDict>().unwrap();
        let dispatching = py_apply_chop_batch_transition(py, dispatch).unwrap();
        let dispatching_value = py_to_json_value(dispatching.bind(py)).unwrap();

        let cancel_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": dispatching_value,
                "event": "cancel_clan_generation",
                "reason": "user killed clan",
            }),
        )
        .unwrap();
        let cancel = cancel_obj.bind(py).downcast::<PyDict>().unwrap();
        let cancelled = py_apply_chop_batch_transition(py, cancel).unwrap();
        let cancelled_value = py_to_json_value(cancelled.bind(py)).unwrap();
        assert_eq!(cancelled_value["status"], json!("cancelled"));
        assert_eq!(
            cancelled_value["members"][0]["status"],
            json!("dispatching")
        );
        assert_eq!(cancelled_value["members"][1]["status"], json!("cancelled"));

        let ack_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": cancelled_value,
                "event": "acknowledge_launch",
                "member_index": 0,
            }),
        )
        .unwrap();
        let ack = ack_obj.bind(py).downcast::<PyDict>().unwrap();
        let settled = py_apply_chop_batch_transition(py, ack).unwrap();
        let settled_value = py_to_json_value(settled.bind(py)).unwrap();
        assert_eq!(settled_value["status"], json!("cancelled"));
        assert_eq!(settled_value["members"][0]["status"], json!("launched"));
        assert_eq!(settled_value["members"][1]["status"], json!("cancelled"));
    });
}

#[test]
fn chop_batch_binding_matches_generation_by_clan_and_settles_cancelled_dispatch(
) {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let manifest = healthy_chop_batch_manifest_json();
        let scoped_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": manifest,
                "clan": "toobig-68",
                "generation": "gen-1",
            }),
        )
        .unwrap();
        let scoped = scoped_obj.bind(py).downcast::<PyDict>().unwrap();
        assert!(py_chop_batch_generation_matches(py, scoped).unwrap());

        let wrong_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": manifest,
                "clan": "toobig-68",
                "generation": "gen-2",
            }),
        )
        .unwrap();
        let wrong = wrong_obj.bind(py).downcast::<PyDict>().unwrap();
        assert!(!py_chop_batch_generation_matches(py, wrong).unwrap());

        let dispatch_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": manifest,
                "event": "begin_dispatch",
                "member_index": 0,
            }),
        )
        .unwrap();
        let dispatch = dispatch_obj.bind(py).downcast::<PyDict>().unwrap();
        let dispatching = py_apply_chop_batch_transition(py, dispatch).unwrap();
        let dispatching_value = py_to_json_value(dispatching.bind(py)).unwrap();

        let cancel_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": dispatching_value,
                "event": "cancel_clan_generation",
                "reason": "user killed clan",
            }),
        )
        .unwrap();
        let cancel = cancel_obj.bind(py).downcast::<PyDict>().unwrap();
        let cancelled = py_apply_chop_batch_transition(py, cancel).unwrap();
        let cancelled_value = py_to_json_value(cancelled.bind(py)).unwrap();

        let settle_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": CHOP_BATCH_SCHEMA_VERSION,
                "manifest": cancelled_value,
                "event": "settle_cancelled_dispatch",
                "member_index": 0,
                "reason": "dead executor; no spawn evidence",
            }),
        )
        .unwrap();
        let settle = settle_obj.bind(py).downcast::<PyDict>().unwrap();
        let settled = py_apply_chop_batch_transition(py, settle).unwrap();
        let settled_value = py_to_json_value(settled.bind(py)).unwrap();
        assert_eq!(settled_value["members"][0]["status"], json!("cancelled"));
    });
}

fn healthy_digest_standing_request_json() -> JsonValue {
    json!({
        "schema_version": AXE_ERROR_WIRE_SCHEMA_VERSION,
        "now": "2026-11-19T12:00:00-05:00",
        "groups": [{
            "routine": "axe",
            "job": "agent_publication",
            "signature": "storm",
            "count": 3,
            "first_ts": "2026-11-19T11:00:00-05:00",
            "last_ts": "2026-11-19T11:55:00-05:00",
        }],
        "prior": [{
            "routine": "axe",
            "job": "agent_publication",
            "signature": "storm",
            "first_seen": "2026-11-19T10:00:00-05:00",
            "last_seen": "2026-11-19T10:55:00-05:00",
            "announced_at": "2026-11-19T10:00:00-05:00",
            "dedup_key": "axe-error-digest:interval-old",
        }],
        "quiet_gap_seconds": 10800,
        "reannounce_after_seconds": 86400,
        "new_dedup_key": "axe-error-digest:interval-new",
    })
}

#[test]
fn digest_standing_binding_round_trips_repeat_then_open() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request_obj =
            json_value_to_py(py, &healthy_digest_standing_request_json())
                .unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
        let result = py_decide_axe_error_digest_standing(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(
            value["schema_version"],
            json!(AXE_ERROR_WIRE_SCHEMA_VERSION)
        );
        assert_eq!(value["action"], json!("repeat"));
        assert_eq!(value["repeating"].as_array().unwrap().len(), 1);
        assert!(value["new_causes"].as_array().unwrap().is_empty());
        assert_eq!(
            value["next_state"][0]["dedup_key"],
            json!("axe-error-digest:interval-old")
        );
        assert!(result.bind(py).downcast::<PyDict>().is_ok());

        let mut reannounced = healthy_digest_standing_request_json();
        reannounced["prior"][0]["announced_at"] =
            json!("2026-11-18T09:00:00-05:00");
        let request_obj = json_value_to_py(py, &reannounced).unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
        let result = py_decide_axe_error_digest_standing(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["action"], json!("open"));
        assert_eq!(value["new_causes"].as_array().unwrap().len(), 1);
        assert_eq!(
            value["next_state"][0]["dedup_key"],
            json!("axe-error-digest:interval-new")
        );
    });
}

#[test]
fn digest_standing_binding_maps_schema_and_structural_errors_to_value_error() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let mut schema = healthy_digest_standing_request_json();
        schema["schema_version"] = json!(AXE_ERROR_WIRE_SCHEMA_VERSION + 1);

        let mut structural = healthy_digest_standing_request_json();
        structural["groups"][0]["first_ts"] = json!("not-a-timestamp");

        let mut unknown = healthy_digest_standing_request_json();
        unknown
            .as_object_mut()
            .unwrap()
            .insert("surprise".to_string(), json!(true));

        for (value, expected) in [
            (schema, "schema_version_mismatch"),
            (structural, "must be a timezone-aware RFC-3339 timestamp"),
            (unknown, "unknown field `surprise`"),
        ] {
            let request_obj = json_value_to_py(py, &value).unwrap();
            let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
            let error =
                py_decide_axe_error_digest_standing(py, request).unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
            assert!(error.to_string().contains(expected), "{}", error);
        }
    });
}

#[test]
fn standing_job_contracts_round_trip_through_registered_bindings() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let call = |name: &str, value: &JsonValue| {
            let input = json_value_to_py(py, value).unwrap();
            let result = module.getattr(name).unwrap().call1((input,))?;
            py_to_json_value(&result)
        };
        let findings = json!([{"item":"a.py", "evidence":"715 lines", "title":"Split a.py"}]);
        let result = call("validate_chop_result", &json!({
            "schema_version":1, "status":"ok", "findings":findings,
            "proposed_launches":[{"prompt":"Split it", "workspace":"git:sase", "item":"a.py"}]
        })).unwrap();
        assert_eq!(result["findings"], findings);
        assert_eq!(result["proposed_launches"][0]["item"], "a.py");

        // The script writes through one binding and the runner reads through the other.
        let undecided = json!({
            "schema_version":1, "status":"undecided", "reason":"nothing tried the fix yet"
        });
        let written = call("validate_chop_result", &undecided).unwrap();
        let text = json!(written.to_string());
        assert_eq!(call("parse_chop_result", &text).unwrap(), written);
        assert_eq!(written["status"], "undecided");
        assert!(written.get("findings").is_none());
        let mut answered = undecided.clone();
        answered["findings"] = json!([]);
        for (name, input) in [
            ("validate_chop_result", answered.clone()),
            ("parse_chop_result", json!(answered.to_string())),
        ] {
            let error = call(name, &input).unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py), "{name}");
        }

        let mut request = json!({
            "schema_version":1, "now":"2026-12-27T15:00:00Z", "timezone":"America/New_York",
            "paused":false, "findings":result["findings"], "recent_runs":[{"state":"ready"}]
        });
        let start = call("decide_standing_start", &request).unwrap();
        assert_eq!(start["may_start"], true);
        assert_eq!(start["items"], json!(["a.py"]));
        assert_eq!(start["set_aside"], json!([]));
        assert_eq!(start["set_aside_until"], json!({}));
        request["timezone"] = json!("invalid");
        let error = call("decide_standing_start", &request).unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(error.to_string().contains("invalid_timezone"));

        request.as_object_mut().unwrap().remove("timezone");
        request["items"] = start["items"].clone();
        request["end"] = json!("completed");
        request["findings"] = JsonValue::Null;
        let unknown = call("decide_standing_verdict", &request).unwrap();
        assert_eq!(unknown["verdict"], JsonValue::Null);
        assert_eq!(unknown["pause"], false);
        request["findings"] = json!([]);
        let fixed = call("decide_standing_verdict", &request).unwrap();
        assert_eq!(fixed["verdict"], "fixed");
        assert_eq!(fixed["pause"], false);
    });
}
