use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use serde_json::json;

fn plan_record() -> serde_json::Value {
    json!({
        "schema_version": 1,
        "staged_id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        "kind": "plan",
        "created_at": "2026-10-28T12:00:00Z",
        "payload": {
            "plan_file": "/tmp/archive/plan.md",
            "original_file": "/tmp/scratch/plan.md"
        },
        "successor_workspace": "none",
        "carry_allowed": false,
        "dirty_obligations_at_stage": []
    })
}

#[test]
fn staged_handoff_bindings_are_registered() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_staged_handoff(&module).unwrap();
        for name in [
            "staged_handoff_wire_schema_version",
            "validate_staged_handoff",
            "validate_staged_handoff_receipt",
            "evaluate_stage_admission",
            "evaluate_host_stage_admission",
            "evaluate_inactive_staged_handoff",
            "staged_handoff_receipt_authorizes",
            "gate_staged_payload_schema_version",
            "validate_gate_staged_payload",
            "build_gate_staged_payload",
            "staged_monitor_launch_payload_schema_version",
            "validate_staged_monitor_launch_payload",
            "evaluate_staged_monitor_membership",
            "evaluate_staged_owner_liveness",
            "evaluate_staged_self_wait",
            "evaluate_readopted_monitor_supersession",
            "project_monitor_turn_state",
            "recovery_context_wire_schema_version",
            "recovery_adoption_lock_filename",
            "validate_recovery_context",
            "evaluate_recovery_decision",
            "staged_handoff_receipt_transition_allowed",
        ] {
            assert!(module.getattr(name).is_ok(), "{name}");
        }
        assert_eq!(py_staged_handoff_wire_schema_version(), 1);
        assert_eq!(py_gate_staged_payload_schema_version(), 1);
    });
}

#[test]
fn inactive_staged_handoff_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request = json!({
            "schema_version": 1,
            "stage_validity": "valid",
            "stage_id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
            "receipt_validity": "absent",
            "receipt_id": null,
            "receipt_outcome": null,
            "origin_id": "origin-turn",
            "origin_identity_valid": true,
            "origin_outcome": "failed",
            "origin_finalizing": false,
            "execution_state": "absent",
            "recovery_state": "inactive",
            "successor_delivered": false
        });
        let request = json_value_to_py(py, &request).unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let result = py_evaluate_inactive_staged_handoff(py, request).unwrap();
        let result = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(
            result,
            json!({
                "schema_version": 1,
                "inactive": true,
                "pending_owner": false,
                "settlement_eligible": true,
                "reason": "origin_failed"
            })
        );
    });
}

fn gate_payload() -> serde_json::Value {
    json!({
        "gate_schema_version": 1,
        "request_id": "custom-aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        "spec": {
            "request_id": "custom-aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
            "resources": [
                {
                    "path": "notes.md",
                    "role": "editable",
                    "executable": false,
                    "source": "/tmp/work/notes.md"
                }
            ]
        },
        "auto": {
            "decision": {"profile": "manual"},
            "policy_block": {},
            "auto_execute": false
        },
        "resources": [
            {
                "path": "notes.md",
                "role": "editable",
                "executable": false,
                "sha256": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
                "size_bytes": 3,
                "origin": "/tmp/work/notes.md",
                "staged_relpath": "snapshots/notes.md"
            }
        ],
        "creator": {
            "project": "sase",
            "project_file": "/tmp/sase.project.json",
            "artifacts_dir": "/tmp/artifacts/20261029T000000Z",
            "timestamp": "20261029T000000Z",
            "agent": "agent-1"
        },
        "workspace_mode": "inherit"
    })
}

#[test]
fn validate_staged_handoff_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let raw = plan_record();
        let record = json_value_to_py(py, &raw).unwrap();
        let record = record.bind(py).downcast::<PyDict>().unwrap();
        let result = py_validate_staged_handoff(py, record).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value, raw);
    });
}

#[test]
fn validate_staged_handoff_binding_rejects_plan_carry() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let mut raw = plan_record();
        raw["carry_allowed"] = json!(true);
        let record = json_value_to_py(py, &raw).unwrap();
        let record = record.bind(py).downcast::<PyDict>().unwrap();
        let error = py_validate_staged_handoff(py, record).unwrap_err();
        assert!(error.to_string().contains("carry_allowed"));
    });
}

#[test]
fn admission_binding_refuses_occupying_and_submission() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let occupying = json!({
            "schema_version": 1,
            "command": "sase plan propose",
            "is_agent": true,
            "artifacts_dir_present": true,
            "is_finalizer_owned": false,
            "is_native_helper": false,
            "occupying": [".sase_plan_pending"],
            "has_accepted_current_submission": false
        });
        let request = json_value_to_py(py, &occupying).unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let error = py_evaluate_stage_admission(request).unwrap_err();
        assert!(error.to_string().contains(".sase_plan_pending"));

        let submitted = json!({
            "schema_version": 1,
            "command": "sase plan propose",
            "is_agent": true,
            "artifacts_dir_present": true,
            "is_finalizer_owned": false,
            "is_native_helper": false,
            "occupying": [],
            "has_accepted_current_submission": true
        });
        let request = json_value_to_py(py, &submitted).unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let error = py_evaluate_stage_admission(request).unwrap_err();
        assert!(error.to_string().contains("/sase_final"));
    });
}

#[test]
fn host_admission_binding_allows_review_despite_submission() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let admitted = json!({
            "schema_version": 1,
            "command": "workflow review",
            "is_agent": true,
            "artifacts_dir_present": true,
            "is_finalizer_owned": false,
            "is_native_helper": false,
            "occupying": [],
            "has_accepted_current_submission": true,
            "host_workflow": "review-doc",
            "host_step": "draft",
            "host_step_type": "agent",
            "host_provider_evidence": "nonce:abc sha256:def"
        });
        let request = json_value_to_py(py, &admitted).unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        py_evaluate_host_stage_admission(request)
            .expect("host review with evidence must stage");

        let refused = json!({
            "schema_version": 1,
            "command": "workflow review",
            "is_agent": true,
            "artifacts_dir_present": true,
            "is_finalizer_owned": false,
            "is_native_helper": false,
            "occupying": [],
            "has_accepted_current_submission": false,
            "host_workflow": "review-doc",
            "host_step": "draft",
            "host_step_type": "agent"
        });
        let request = json_value_to_py(py, &refused).unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let error = py_evaluate_host_stage_admission(request).unwrap_err();
        assert!(error.to_string().contains("completed-provider evidence"));
    });
}

#[test]
fn receipt_authorizes_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let receipt = json!({
            "staged_id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
            "adopted_at": "2026-10-28T12:01:00Z",
            "outcome": "adopted",
            "refs": {"successor": "next"}
        });
        let py_receipt = json_value_to_py(py, &receipt).unwrap();
        let py_receipt = py_receipt.bind(py).downcast::<PyDict>().unwrap();
        let normalized =
            py_validate_staged_handoff_receipt(py, py_receipt).unwrap();
        let value = py_to_json_value(normalized.bind(py)).unwrap();
        assert_eq!(value, receipt);
        assert!(py_staged_handoff_receipt_authorizes(
            py_receipt,
            "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
        )
        .unwrap());
        assert!(!py_staged_handoff_receipt_authorizes(
            py_receipt,
            "bbbbbbbb-bbbb-4ccc-8ddd-eeeeeeeeeeee"
        )
        .unwrap());
    });
}

#[test]
fn gate_payload_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let raw = gate_payload();
        let record = json_value_to_py(py, &raw).unwrap();
        let record = record.bind(py).downcast::<PyDict>().unwrap();
        let result = py_build_gate_staged_payload(py, record).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["gate_schema_version"], json!(1));
        let validated = {
            let normalized = json_value_to_py(py, &value).unwrap();
            let normalized = normalized.bind(py).downcast::<PyDict>().unwrap();
            let result =
                py_validate_gate_staged_payload(py, normalized).unwrap();
            py_to_json_value(result.bind(py)).unwrap()
        };
        assert_eq!(validated, value);
    });
}

fn launch_payload() -> serde_json::Value {
    serde_json::json!({
        "schema_version": 1,
        "staged_id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        "monitor_id": "monitor-1",
        "member_id": "member-1",
        "request_fingerprint": "fp-1",
        "command": ["sase", "tool", "run", "check"],
        "execution_argv": ["sase", "tool", "run", "check"],
        "label": "check",
        "policy_digest": "a".repeat(64),
        "lane": "followup",
        "cwd": "/tmp/work",
        "starter": {
            "agent_id": "agent-1",
            "run_id": "run-1",
            "artifacts_dir": "/tmp/artifacts/1"
        },
        "workspace": {"mode": "inherit"},
        "continuation": {"parent_node_ids": [], "protocol": "legacy"},
        "resources": {"tool_run_id": "run-abc"}
    })
}

#[test]
fn launch_payload_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        assert_eq!(py_staged_monitor_launch_payload_schema_version(), 1);
        let raw = launch_payload();
        let payload = json_value_to_py(py, &raw).unwrap();
        let payload = payload.bind(py).downcast::<PyDict>().unwrap();
        let result =
            py_validate_staged_monitor_launch_payload(py, payload).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value, raw);
    });
}

#[test]
fn gate_payload_binding_rejects_request_id_mismatch() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let mut raw = gate_payload();
        raw["request_id"] = json!("custom-other-id");
        let record = json_value_to_py(py, &raw).unwrap();
        let record = record.bind(py).downcast::<PyDict>().unwrap();
        let error = py_build_gate_staged_payload(py, record).unwrap_err();
        assert!(error.to_string().contains("payload.spec.request_id"));

        let mut missing = gate_payload();
        missing["spec"]["resources"][0]
            .as_object_mut()
            .expect("object")
            .remove("source");
        let record = json_value_to_py(py, &missing).unwrap();
        let record = record.bind(py).downcast::<PyDict>().unwrap();
        let error = py_validate_gate_staged_payload(py, record).unwrap_err();
        assert!(error
            .to_string()
            .contains("exactly one of content or source"));
    });
}

#[test]
fn membership_liveness_self_wait_bindings_decide() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let membership = serde_json::json!({
            "schema_version": 1,
            "monitor_state": "staged",
            "supervisor_present": false
        });
        let request = json_value_to_py(py, &membership).unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let result =
            py_evaluate_staged_monitor_membership(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["nonterminal"], serde_json::json!(true));
        assert_eq!(value["has_supervisor"], serde_json::json!(false));

        let liveness = serde_json::json!({
            "schema_version": 1,
            "owner_kind": "monitor",
            "owner_id": "monitor-1",
            "staged_id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
            "stage_record_present": true,
            "proc_exists": false
        });
        let request = json_value_to_py(py, &liveness).unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let result = py_evaluate_staged_owner_liveness(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["pending_owner"], serde_json::json!(true));

        let wait = serde_json::json!({
            "schema_version": 1,
            "caller_owner_kind": "monitor",
            "caller_owner_id": "monitor-1",
            "caller_staged_id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
            "run_owner_kind": "monitor",
            "run_owner_id": "monitor-1",
            "run_staged_id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
            "run_proc_exists": false
        });
        let request = json_value_to_py(py, &wait).unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let result = py_evaluate_staged_self_wait(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["is_self_wait"], serde_json::json!(true));
    });
}
#[test]
fn readopted_monitor_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let staged_id = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
        let stage = serde_json::json!({
            "schema_version": 1,
            "staged_id": staged_id,
            "kind": "monitor",
            "created_at": "2026-12-20T17:10:00Z",
            "payload": {
                "monitor_id": "qvdaxehx0rj2",
                "member_artifacts_dir": "/tmp/artifacts/20261220183134",
                "starter": {"artifacts_dir": "/tmp/artifacts/20261220171046"}
            },
            "successor_workspace": "inherit",
            "carry_allowed": true,
            "dirty_obligations_at_stage": []
        });
        let receipt = serde_json::json!({
            "staged_id": staged_id,
            "adopted_at": "2026-12-20T18:31:34Z",
            "outcome": "adopted",
            "refs": {
                "staged_id": staged_id,
                "monitor_id": "qvdaxehx0rj2",
                "member_artifacts_dir": "/tmp/artifacts/20261220183134"
            }
        });
        let request = serde_json::json!({
            "schema_version": 1,
            "starter_name": "sase-21s.3--1",
            "starter_timestamp": "20261220171046",
            "starter_project": "sase",
            "starter_session": "sase-21s.3",
            "starter_artifact_dir": "/tmp/artifacts/20261220171046",
            "starter_parent_timestamp": "20261220170000",
            "starter_finished_at": 1797787800.0,
            "starter_outcome": "failed",
            "starter_has_done_marker": true,
            "starter_turn_kind": null,
            "starter_remote": false,
            "stage_record": stage,
            "receipt": receipt,
            "response_present": true,
            "response_partial": false,
            "monitor_id": "qvdaxehx0rj2",
            "monitor_artifact_dir": "/tmp/artifacts/20261220183134",
            "monitor_parent_timestamp": "20261220171046",
            "monitor_project": "sase",
            "monitor_session": "sase-21s.3",
            "monitor_has_done_marker": true,
            "monitor_state": "completed",
            "monitor_settled": true,
            "monitor_exit_code": 0,
            "monitor_next_action": null,
            "monitor_completion_ref": null,
            "monitor_followup_outcome": null,
            "monitor_followup_agent": null,
            "monitor_followup_error": null,
            "monitor_remote": false
        });
        let request = json_value_to_py(py, &request).unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let result =
            py_evaluate_readopted_monitor_supersession(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["supersede_starter"], serde_json::json!(true));
    });
}

#[test]
fn project_monitor_turn_state_binding_projects_held() {
    pyo3::prepare_freethreaded_python();
    assert_eq!(
        py_project_monitor_turn_state(Some("staged".to_string()), true)
            .as_deref(),
        Some("held")
    );
    assert_eq!(
        py_project_monitor_turn_state(Some("staged".to_string()), false)
            .as_deref(),
        Some("staged")
    );
    assert_eq!(
        py_project_monitor_turn_state(Some("running".to_string()), true)
            .as_deref(),
        Some("running")
    );
    assert_eq!(py_project_monitor_turn_state(None, true), None);
}

#[test]
fn reconciliation_binding_is_registered_and_cursor_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "staged_test").unwrap();
        register_staged_handoff(&module).unwrap();
        let temp = tempfile::tempdir().unwrap();
        let index = temp.path().join("absent.sqlite");
        let root = temp.path().join("projects");
        let cursor = PyDict::new_bound(py);
        let result = module
            .getattr("staged_reconcile_page")
            .unwrap()
            .call1((index.to_str().unwrap(), root.to_str().unwrap(), cursor, 2))
            .unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["candidates"], serde_json::json!([]));
        assert_eq!(
            value["cursor"],
            serde_json::json!({"index_after": "", "backfill": []})
        );
    });
}
