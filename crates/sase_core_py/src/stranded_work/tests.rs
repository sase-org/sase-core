use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::sase_core_rs;
use serde_json::json;

fn leaf_request() -> serde_json::Value {
    json!({
        "schema_version": 2,
        "now": 1_800_000_000.0,
        "settle_grace_seconds": 120.0,
        "beads": [
            {
                "id": "w.1",
                "kind": "phase",
                "status": "in_progress",
                "candidate": true,
                "assignee": "w.1",
                "parent_id": "w",
                "closed_at": null,
                "records_available": true,
                "members": [
                    {
                        "name": "w.1--3",
                        "artifact_dir": "/artifacts/w.1--3",
                        "turn_kind": "agent",
                        "lifecycle": "done",
                        "process_live": false,
                        "remote": false,
                        "finalizing": false,
                        "pending_handoff": null,
                        "handoff_inflight": false,
                        "recovery_in_flight": false,
                        "workspace_retention": false,
                        "turn_state": null,
                        "followup_pending": false,
                        "followup_outcome": null,
                        "followup_agent": null,
                        "declared_bead_action": "keep",
                        "started_at": 1_799_996_400.0,
                        "ended_at": 1_799_996_400.0,
                    }
                ]
            },
            {
                "id": "w",
                "kind": "epic",
                "status": "in_progress",
                "candidate": true,
                "assignee": "w",
                "parent_id": null,
                "closed_at": null,
                "records_available": true,
                "members": [
                    {
                        "name": "w--land",
                        "artifact_dir": "/artifacts/w--land",
                        "turn_kind": "agent",
                        "lifecycle": "waiting",
                        "process_live": true,
                        "remote": false,
                        "finalizing": false,
                        "pending_handoff": null,
                        "handoff_inflight": false,
                        "recovery_in_flight": false,
                        "workspace_retention": false,
                        "turn_state": null,
                        "followup_pending": false,
                        "followup_outcome": null,
                        "followup_agent": null,
                        "declared_bead_action": null,
                        "started_at": 1_799_996_400.0,
                        "ended_at": null,
                    }
                ]
            }
        ]
    })
}

#[test]
fn stranded_work_binding_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request_obj = json_value_to_py(py, &leaf_request()).unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();
        let result = py_stranded_work_reduce(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["schema_version"], json!(2));
        assert_eq!(value["stranded_ids"], json!(["w.1"]));
        assert_eq!(value["blocked_ids"], json!(["w"]));
        let verdicts = value["verdicts"].as_array().unwrap();
        assert_eq!(verdicts.len(), 2);
        assert_eq!(verdicts[0]["bead_id"], json!("w"));
        assert_eq!(verdicts[1]["bead_id"], json!("w.1"));
        assert_eq!(verdicts[1]["state"], json!("stranded"));
        assert_eq!(verdicts[1]["reason"], json!("kept"));
        assert!(result.bind(py).downcast::<PyDict>().is_ok());
    });
}

#[test]
fn stranded_work_binding_registered_by_name() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let reduce = module.getattr("stranded_work_reduce").unwrap();
        let request_obj = json_value_to_py(py, &leaf_request()).unwrap();
        let result = reduce.call1((request_obj,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["stranded_ids"], json!(["w.1"]));
        assert_eq!(value["blocked_ids"], json!(["w"]));
    });
}

#[test]
fn zombie_plan_binding_round_trips_the_shared_predicate() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let evaluate = module.getattr("zombie_plan_evaluate").unwrap();
        let request = json!({
            "schema_version": 1,
            "snapshot": {
                "schema_version": 1,
                "complete": true,
                "unknown_reason": null,
                "beads": [
                    {
                        "id": "z",
                        "title": "Epic",
                        "status": "in_progress",
                        "issue_type": "plan",
                        "tier": "epic",
                        "parent_id": null,
                        "assignee": "z--land",
                        "closed_at": null,
                        "close_event_id": null
                    },
                    {
                        "id": "z.1",
                        "title": "Phase",
                        "status": "closed",
                        "issue_type": "phase",
                        "tier": null,
                        "parent_id": "z",
                        "assignee": "",
                        "closed_at": "2026-01-01T00:00:00Z",
                        "close_event_id": "close-1"
                    }
                ]
            },
            "owners": [{
                "plan_id": "z",
                "records_available": true,
                "unknown_reason": null,
                "members": [{
                    "name": "z--land",
                    "turn_kind": "agent",
                    "lifecycle": "done",
                    "started_at": 1767225600.0,
                    "ended_at": 1767225700.0
                }]
            }]
        });
        let request_obj = json_value_to_py(py, &request).unwrap();
        let result = evaluate.call1((request_obj,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["schema_version"], json!(1));
        assert_eq!(value["rows"][0]["state"], json!("zombie"));
        assert_eq!(value["rows"][0]["recovery_eligible"], json!(true));
        assert_eq!(value["rows"][0]["close_token"], json!("z.1:close-1"));
    });
}

fn epic_rearm_request() -> serde_json::Value {
    json!({
        "schema_version": 1,
        "current_boot_id": "boot-now",
        "cutoff": 1_800_000_000.0,
        "guard": false,
        "epics": [
            {
                "project_id": "proj",
                "epic_id": "e",
                "epic_status": "in_progress",
                "zombie_state": null,
                "already_rearmed": false,
                "slots": [
                    {
                        "name": "e.land",
                        "artifact_dir": "/artifacts/e.land",
                        "role": "land",
                        "pending_wait": true,
                        "done": false,
                        "remote": false,
                        "liveness": "dead",
                        "identity_boot_id": "boot-old",
                        "stopped": false,
                        "user_kill_intent": false,
                        "started_at": 1_800_000_060.0,
                        "observed_alive_after_cutoff": false
                    },
                    {
                        "name": "e.1",
                        "artifact_dir": "/artifacts/e.1",
                        "role": "phase",
                        "pending_wait": true,
                        "liveness": "dead",
                        "identity_boot_id": "boot-now",
                        "started_at": 1_800_000_060.0
                    }
                ]
            },
            {
                "project_id": "proj",
                "epic_id": "d",
                "epic_status": "closed",
                "slots": []
            }
        ]
    })
}

#[test]
fn epic_rearm_binding_round_trips_the_reducer() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let evaluate = module.getattr("epic_rearm_evaluate").unwrap();
        let request_obj = json_value_to_py(py, &epic_rearm_request()).unwrap();
        let result = evaluate.call1((request_obj,)).unwrap();
        assert!(result.downcast::<PyDict>().is_ok());
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["schema_version"], json!(1));
        let verdicts = value["verdicts"].as_array().unwrap();
        assert_eq!(verdicts.len(), 2);
        assert_eq!(verdicts[0]["epic_id"], json!("d"));
        assert_eq!(verdicts[0]["action"], json!("skip"));
        assert_eq!(verdicts[0]["reason"], json!("epic_closed"));
        assert_eq!(verdicts[1]["epic_id"], json!("e"));
        assert_eq!(verdicts[1]["action"], json!("rearm"));
        assert_eq!(verdicts[1]["reason"], json!("eligible"));
        assert_eq!(verdicts[1]["rearm_slots"], json!(["e.land"]));
        assert_eq!(verdicts[1]["land_agent"], json!("e.land"));
        assert_eq!(
            verdicts[1]["crashed_slots"],
            json!([{"name": "e.1", "artifact_dir": "/artifacts/e.1"}])
        );
        assert_eq!(verdicts[1]["slot_skips"], json!({"same_boot": 1}));
        assert_eq!(value["counts"]["epic_eligible"], json!(1));
        assert_eq!(value["counts"]["epic_epic_closed"], json!(1));
        assert_eq!(value["counts"]["slot_previous_boot"], json!(1));
        assert_eq!(value["counts"]["slot_same_boot"], json!(1));
    });
}

#[test]
fn stranded_work_binding_round_trips_relaunch_in_flight() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let reduce = module.getattr("stranded_work_reduce").unwrap();
        let mut request = leaf_request();
        request["beads"][0]["relaunch_in_flight"] = json!(true);
        let request_obj = json_value_to_py(py, &request).unwrap();
        let result = reduce.call1((request_obj,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        let verdicts = value["verdicts"].as_array().unwrap();
        let held = verdicts
            .iter()
            .find(|verdict| verdict["bead_id"] == json!("w.1"))
            .unwrap();
        assert_eq!(held["state"], json!("owned"));
        assert_eq!(held["reason"], json!("relaunch"));

        let mut omitted = leaf_request();
        for bead in omitted["beads"].as_array_mut().unwrap() {
            bead.as_object_mut().unwrap().remove("relaunch_in_flight");
        }
        let request_obj = json_value_to_py(py, &omitted).unwrap();
        let result = reduce.call1((request_obj,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["stranded_ids"], json!(["w.1"]));
    });
}

#[test]
fn zombie_plan_binding_round_trips_relaunch_in_flight() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let evaluate = module.getattr("zombie_plan_evaluate").unwrap();
        let request = json!({
            "schema_version": 1,
            "snapshot": {
                "schema_version": 1,
                "complete": true,
                "unknown_reason": null,
                "beads": [
                    {
                        "id": "z",
                        "title": "Epic",
                        "status": "in_progress",
                        "issue_type": "plan",
                        "tier": "epic",
                        "parent_id": null,
                        "assignee": "z--land",
                        "closed_at": null,
                        "close_event_id": null
                    },
                    {
                        "id": "z.1",
                        "title": "Phase",
                        "status": "closed",
                        "issue_type": "phase",
                        "tier": null,
                        "parent_id": "z",
                        "assignee": "",
                        "closed_at": "2026-01-01T00:00:00Z",
                        "close_event_id": "close-1"
                    }
                ]
            },
            "owners": [{
                "plan_id": "z",
                "records_available": true,
                "unknown_reason": null,
                "relaunch_in_flight": true,
                "members": [{
                    "name": "z--land",
                    "turn_kind": "agent",
                    "lifecycle": "done",
                    "started_at": 1767225600.0,
                    "ended_at": 1767225700.0
                }]
            }]
        });
        let request_obj = json_value_to_py(py, &request).unwrap();
        let result = evaluate.call1((request_obj,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["rows"][0]["state"], json!("owned"));
        assert_eq!(value["rows"][0]["ownership_reason"], json!("relaunch"));
        assert_eq!(value["rows"][0]["zombie"], json!(false));
    });
}

#[test]
fn epic_rearm_binding_reads_the_restart_account() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let evaluate = module.getattr("epic_rearm_evaluate").unwrap();
        let mut request = epic_rearm_request();
        request["restarts"] = json!({
            "recovers": true,
            "scan_complete": true,
            "handled_boot_ids": ["boot-old"],
            "records": [],
        });
        let request_obj = json_value_to_py(py, &request).unwrap();
        let result = evaluate.call1((request_obj,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["verdicts"][1]["action"], json!("skip"));
        assert_eq!(value["verdicts"][1]["reason"], json!("left_to_restart"));
        assert_eq!(value["counts"]["epic_left_to_restart"], json!(1));
    });
}

#[test]
fn epic_rearm_binding_rejects_bad_requests() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let evaluate = module.getattr("epic_rearm_evaluate").unwrap();

        let unknown_field = json!({"current_boot_id": "b", "surprise": true});
        let request_obj = json_value_to_py(py, &unknown_field).unwrap();
        let error = evaluate.call1((request_obj,)).unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(error.to_string().contains("EpicRearmInputWire"));

        let future = json!({"schema_version": 99, "current_boot_id": "b"});
        let request_obj = json_value_to_py(py, &future).unwrap();
        let error = evaluate.call1((request_obj,)).unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(error.to_string().contains("schema_version 99"));
    });
}

#[test]
fn bead_takeover_binding_round_trips_takeover_ordinary_and_refusals() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let evaluate = module.getattr("bead_takeover_evaluate").unwrap();

        // Takeover at the exact end of the two-minute settle window.
        let takeover_req = json!({
            "schema_version": 1,
            "status": "in_progress",
            "assignee": "alice",
            "claiming_agent": "bob",
            "now": 1_800_000_120.0,
            "verdict": {
                "bead_id": "dev-3m",
                "kind": "task",
                "state": "stranded",
                "reason": "failed",
                "session": "alice",
                "last_turn": "alice--1",
                "since": 1_800_000_000.0
            }
        });
        let result = evaluate
            .call1((json_value_to_py(py, &takeover_req).unwrap(),))
            .unwrap();
        assert!(result.downcast::<PyDict>().is_ok());
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["schema_version"], json!(1));
        assert_eq!(value["action"], json!("takeover"));
        assert_eq!(value["reason"], json!("stranded"));
        assert_eq!(value["earlier_owner"], json!("alice"));
        assert_eq!(value["holder"], json!(null));
        assert_eq!(value["verdict_reason"], json!("failed"));
        assert_eq!(value["settle_remaining_seconds"], json!(null));

        // Settling refusal with seconds remaining.
        let mut settling_req = takeover_req.clone();
        settling_req["now"] = json!(1_800_000_090.0);
        settling_req["verdict"]["state"] = json!("settling");
        settling_req["verdict"]["reason"] = json!(null);
        let result = evaluate
            .call1((json_value_to_py(py, &settling_req).unwrap(),))
            .unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["action"], json!("refuse"));
        assert_eq!(value["reason"], json!("settling"));
        assert_eq!(value["holder"], json!("alice--1"));
        assert_eq!(value["holder_kind"], json!("settling"));
        assert_eq!(value["settle_remaining_seconds"], json!(30.0));

        // Ordinary claim when open without a completion failure.
        let open_req = json!({
            "status": "open",
            "claiming_agent": "bob",
            "now": 1_800_000_120.0
        });
        let result = evaluate
            .call1((json_value_to_py(py, &open_req).unwrap(),))
            .unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["action"], json!("ordinary_claim"));
        assert_eq!(value["reason"], json!("unclaimed"));

        // Open bead with a completion failure refuses at step 3.
        let completion_failure_req = json!({
            "status": "open",
            "claiming_agent": "bob",
            "now": 1_800_000_120.0,
            "completion_failure": {
                "close_event_id": "evt-1",
                "run_id": "run-1",
                "agent_name": "alice--1",
                "artifact_dir": "/artifacts/alice--1",
                "failed_at": "2026-12-29T10:00:00Z",
                "evidence_locations": ["/tmp/work.patch"],
                "failure_code": "commit_failed"
            }
        });
        let result = evaluate
            .call1((json_value_to_py(py, &completion_failure_req).unwrap(),))
            .unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["action"], json!("refuse"));
        assert_eq!(value["reason"], json!("completion_failed"));
        assert_eq!(value["earlier_owner"], json!("alice--1"));
        assert_eq!(value["holder"], json!("alice--1"));
        assert_eq!(value["holder_kind"], json!("completion_failure"));
        assert_eq!(value["verdict_reason"], json!("commit_failed"));
    });
}

#[test]
fn bead_takeover_binding_rejects_bad_requests() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let evaluate = module.getattr("bead_takeover_evaluate").unwrap();

        let unknown_field = json!({"status": "open", "surprise": true});
        let error = evaluate
            .call1((json_value_to_py(py, &unknown_field).unwrap(),))
            .unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(error.to_string().contains("BeadTakeoverInputWire"));

        let future = json!({"schema_version": 99, "status": "open"});
        let error = evaluate
            .call1((json_value_to_py(py, &future).unwrap(),))
            .unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(error.to_string().contains("schema_version 99"));
    });
}

#[test]
fn bead_takeover_binding_consumes_stranded_work_reduce_verdicts() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let reduce = module.getattr("stranded_work_reduce").unwrap();
        let evaluate = module.getattr("bead_takeover_evaluate").unwrap();

        let report_obj = reduce
            .call1((json_value_to_py(py, &leaf_request()).unwrap(),))
            .unwrap();
        let report = py_to_json_value(&report_obj).unwrap();
        let verdicts = report["verdicts"].as_array().unwrap();
        assert_eq!(verdicts.len(), 2);

        // verdicts[0] is epic `w` (blocked by `w.1`, owned by `w--land`).
        let epic_req = json!({
            "status": "in_progress",
            "assignee": "w",
            "claiming_agent": "rescue",
            "now": 1_800_000_000.0,
            "verdict": verdicts[0]
        });
        let epic_out = evaluate
            .call1((json_value_to_py(py, &epic_req).unwrap(),))
            .unwrap();
        let epic_val = py_to_json_value(&epic_out).unwrap();
        assert_eq!(epic_val["action"], json!("refuse"));
        assert_eq!(epic_val["reason"], json!("blocked"));
        assert_eq!(epic_val["holder"], json!("w--land"));
        assert_eq!(epic_val["holder_kind"], json!("waiting"));
        assert_eq!(epic_val["blocked_by"], json!(["w.1"]));

        // verdicts[1] is phase `w.1` (stranded with cause `kept`).
        let phase_req = json!({
            "status": "in_progress",
            "assignee": "w.1",
            "claiming_agent": "rescue",
            "now": 1_800_000_000.0,
            "verdict": verdicts[1]
        });
        let phase_out = evaluate
            .call1((json_value_to_py(py, &phase_req).unwrap(),))
            .unwrap();
        let phase_val = py_to_json_value(&phase_out).unwrap();
        assert_eq!(phase_val["action"], json!("takeover"));
        assert_eq!(phase_val["reason"], json!("stranded"));
        assert_eq!(phase_val["earlier_owner"], json!("w.1"));
        assert_eq!(phase_val["verdict_reason"], json!("kept"));
    });
}
