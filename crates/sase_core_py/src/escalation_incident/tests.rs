use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use serde_json::json;

fn dict<'py>(py: Python<'py>, value: serde_json::Value) -> Bound<'py, PyDict> {
    json_value_to_py(py, &value)
        .unwrap()
        .bind(py)
        .downcast::<PyDict>()
        .unwrap()
        .clone()
}

fn reserve_event() -> serde_json::Value {
    json!({
        "event": "reserve",
        "at": "2026-12-11T00:00:00Z",
        "incident_id": "inc-1",
        "trigger": "question",
        "episode_key": {"kind": "session_boundary", "session_id": "sess-a"},
        "from_rung": "@medium",
        "to_rung": "@xlarge",
        "concrete": "claude/opus@xhigh",
        "provider_switched": false,
        "policy_digest": "v1:test",
        "predecessor": "agent.1",
        "successor": null,
        "payload": null,
        "staged_identity": "stage-1",
        "launch_identity": null,
        "category": null,
        "reason": null,
    })
}

fn eligibility_request() -> serde_json::Value {
    json!({
        "schema_version": 1,
        "verdict": {
            "bead_id": "sase-1x4.2",
            "kind": "phase",
            "state": "stranded",
            "reason": "kept",
            "owner": null,
            "delegates": [],
            "session": null,
            "last_turn": null,
            "last_turn_artifact_dir": null,
            "completion_failure": null,
            "declared_bead_action": null,
            "since": 1_799_999_400.0,
            "parent_id": null,
            "blocked_by": [],
            "blocks": [],
        },
        "last_turn_facts": {
            "model_facts": {
                "alias": "medium",
                "alias_trail": [],
                "provider": "claude",
                "model": "sonnet",
                "effort": "xhigh",
                "lineage_to_rung": null,
                "stalled_concrete": null,
            },
            "pinned": false,
            "killed": false,
            "hijacked": false,
            "recovery_in_flight": false,
            "auto_restart_claim": false,
            "staged_handoff": false,
            "live_monitor": false,
            "live_gate": false,
            "live_owner": false,
        },
        "policy": {
            "floors": {
                "question": null,
                "tale_plan": null,
                "epic_plan": null,
                "strand": "@xlarge",
                "voluntary": null,
            },
            "ladder": ["@xsmall", "@small", "@medium", "@large", "@xlarge"],
            "top_models": ["claude/claude-fable-*"],
            "respect_pinned_models": true,
            "strand_causes": ["kept", "unclosed"],
            "rollout_cutoff": 1_799_913_600.0,
            "settle_grace_seconds": 120.0,
        },
        "ledger": {"incidents": []},
        "now": 1_800_000_000.0,
        "project": "sase",
        "alias_candidates": {
            "@medium": ["claude/sonnet@xhigh"],
            "@xlarge": ["claude/opus@xhigh"],
        },
    })
}

#[test]
fn incident_bindings_are_registered() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_escalation_incident(&module).unwrap();
        assert!(module.getattr("escalation_episode_key").is_ok());
        assert!(module.getattr("escalation_episode_budget").is_ok());
        assert!(module
            .getattr("apply_escalation_incident_transition")
            .is_ok());
        assert!(module.getattr("strand_escalation_eligible").is_ok());
        assert_eq!(py_escalation_incident_wire_schema_version(), 1);
    });
}

#[test]
fn episode_key_binding_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request = dict(
            py,
            json!({
                "schema_version": 1,
                "trigger": "question",
                "session_id": "sess-a",
                "project": null,
                "bead_id": null,
                "stranded_since": null,
            }),
        );
        let out = py_escalation_episode_key(py, &request).unwrap();
        let value = py_to_json_value(out.bind(py)).unwrap();
        assert_eq!(value["kind"], json!("session_boundary"));
        assert_eq!(value["session_id"], json!("sess-a"));
    });
}

#[test]
fn transition_binding_reserves_and_replays() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let first = py_apply_escalation_incident_transition(
            py,
            &dict(
                py,
                json!({
                    "schema_version": 1,
                    "current": null,
                    "event": reserve_event(),
                }),
            ),
        )
        .unwrap();
        let first = py_to_json_value(first.bind(py)).unwrap();
        assert_eq!(first["replayed"], json!(false));
        assert_eq!(first["incident"]["state"], json!("reserved"));
        let replay = py_apply_escalation_incident_transition(
            py,
            &dict(
                py,
                json!({
                    "schema_version": 1,
                    "current": first["incident"].clone(),
                    "event": reserve_event(),
                }),
            ),
        )
        .unwrap();
        let replay = py_to_json_value(replay.bind(py)).unwrap();
        assert_eq!(replay["replayed"], json!(true));
        assert_eq!(replay["incident"], first["incident"]);
    });
}

#[test]
fn eligibility_binding_reports_eligible() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let out =
            py_strand_escalation_eligible(py, &dict(py, eligibility_request()))
                .unwrap();
        let value = py_to_json_value(out.bind(py)).unwrap();
        assert_eq!(value["eligible"], json!(true));
        assert_eq!(value["recovery"], json!("pending"));
        assert_eq!(value["episode_key"]["kind"], json!("strand"));
        assert_eq!(value["episode_key"]["bead_id"], json!("sase-1x4.2"));
    });
}

#[test]
fn bindings_reject_unknown_fields() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let mut raw = eligibility_request();
        raw["policy"]["bogus"] = json!(true);
        let result = py_strand_escalation_eligible(py, &dict(py, raw));
        assert!(result.is_err());
    });
}

#[test]
fn budget_binding_reports_existing_incident() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request = dict(
            py,
            json!({
                "schema_version": 1,
                "episode_key": {
                    "kind": "session_boundary",
                    "session_id": "sess-a",
                },
                "ledger": {
                    "incidents": [{
                        "incident_id": "inc-1",
                        "episode_key": {
                            "kind": "session_boundary",
                            "session_id": "sess-a",
                        },
                        "state": "reserved",
                    }],
                },
            }),
        );
        let out = py_escalation_episode_budget(py, &request).unwrap();
        let value = py_to_json_value(out.bind(py)).unwrap();
        assert_eq!(value["available"], json!(false));
        assert_eq!(value["existing_incident_id"], json!("inc-1"));
    });
}
