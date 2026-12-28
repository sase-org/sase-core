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

fn escalation_request() -> serde_json::Value {
    json!({
        "schema_version": 1,
        "model_facts": {
            "alias": "large",
            "alias_trail": [],
            "origin": null,
            "provider": "claude",
            "model": "opus",
            "effort": "high",
        },
        "ladder": ["@large", "@xlarge"],
        "alias_candidates": {
            "@large": ["claude/opus@high", "codex/gpt-6.1-sol@xhigh"],
            "@xlarge": ["claude/opus@xhigh", "codex/gpt-6.1-sol@xhigh"],
        },
        "lineage_to_rung": null,
        "stalled_concrete": "claude/opus@high",
    })
}

fn continuation_request() -> serde_json::Value {
    json!({
        "schema_version": 1,
        "original_prompt": "Do the thing.\n%model:@large\n",
        "hijacked_name": "sase-7f.2",
        "model_target": "claude/opus@xhigh",
        "evidence": {
            "run_duration_display": "47m",
            "last_tool": "Bash `just check`",
            "last_tool_age": "22m",
            "files_changed": 5,
            "insertions": 212,
            "deletions": 31,
            "snapshot_ref": "snap-abc",
            "model_display": "claude/opus@high",
        },
        "context_mode": "fork",
        "transcript_path": null,
        "guidance_requested": false,
        "stale_lock_files": [],
    })
}

#[test]
fn hijack_bindings_are_registered() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_agent_hijack(&module).unwrap();
        assert!(module.getattr("agent_hijack_escalation_target").is_ok());
        assert!(module.getattr("agent_hijack_continuation_prompt").is_ok());
        assert!(module.getattr("strip_hijack_launch_directives").is_ok());
        assert!(module.getattr("normalize_hijack_rung").is_ok());
        assert!(module.getattr("hijack_recovery_preview").is_ok());
        assert!(module.getattr("hijack_recovery_reconcile").is_ok());
        assert!(module.getattr("agent_hijack_latch_observe").is_ok());
        assert!(module.getattr("hijack_latch_reconcile").is_ok());
        assert!(module.getattr("hijack_latch_force_eligibility").is_ok());
        assert!(module.getattr("hijack_recovery_effective_target").is_ok());
        assert!(module.getattr("hijack_recovery_validate_execution").is_ok());
        assert!(module.getattr("hijack_recovery_confirm").is_ok());
        assert!(module.getattr("hijack_recovery_rollback").is_ok());
        assert_eq!(py_agent_hijack_continuation_wire_schema_version(), 1);
        assert_eq!(py_hijack_recovery_preview_wire_schema_version(), 1);
        assert_eq!(py_hijack_recovery_reconcile_wire_schema_version(), 1);
        assert_eq!(py_hijack_recovery_execution_wire_schema_version(), 1);
        assert_eq!(py_agent_hijack_escalation_wire_schema_version(), 2);
        assert_eq!(py_agent_hijack_latch_wire_schema_version(), 1);
    });
}

#[test]
fn latch_bindings_round_trip_observation_reconcile_and_force_policy() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let record = dict(
            py,
            json!({
                "schema_version": 1,
                "hijack_id": "h-1",
                "agent_name": "agent.1",
                "artifacts_dir": "/artifacts/agent.1",
                "target_key": "target-1",
                "state": "latched",
                "latched_at": 100_000,
                "owner_pid": 42,
                "owner_identity": "boot:123"
            }),
        );
        let observation = dict(
            py,
            json!({
                "schema_version": 1,
                "target_key": "target-1",
                "boundary": "finalizer_done",
                "member": "agent.1",
                "artifacts_dir": "/artifacts/agent.1",
                "owner_pid": 42,
                "owner_identity": "boot:123"
            }),
        );
        let observed =
            py_agent_hijack_latch_observe(py, &record, &observation).unwrap();
        assert_eq!(
            py_to_json_value(observed.bind(py)).unwrap()["verdict"],
            json!("pending")
        );

        let reconciliation = dict(
            py,
            json!({
                "schema_version": 1,
                "owner": {
                    "lookup_succeeded": true,
                    "pid": null,
                    "process_identity": null
                },
                "successor": {"kind": "absent"},
                "boundary_outcome": null
            }),
        );
        let reconciled =
            py_hijack_latch_reconcile(py, &record, &reconciliation).unwrap();
        assert_eq!(
            py_to_json_value(reconciled.bind(py)).unwrap()["outcome"],
            json!("apply_latch")
        );
        let early =
            py_hijack_latch_force_eligibility(py, &record, 219.0).unwrap();
        assert_eq!(
            py_to_json_value(early.bind(py)).unwrap()["eligible"],
            json!(false)
        );
        let ready =
            py_hijack_latch_force_eligibility(py, &record, 220.0).unwrap();
        assert_eq!(
            py_to_json_value(ready.bind(py)).unwrap()["eligible"],
            json!(true)
        );
    });
}

#[test]
fn escalation_binding_escalates() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request = dict(py, escalation_request());
        let result = py_agent_hijack_escalation_target(py, &request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["available"], json!(true));
        assert_eq!(value["kind"], json!("escalate"));
        assert_eq!(value["to_rung"], json!("@xlarge"));
        assert_eq!(value["concrete"], json!("claude/opus@xhigh"));
    });
}

#[test]
fn escalation_binding_accepts_v1_payload_without_top_models() {
    // Schema version 1 payloads omit `top_models`; the v2 wire defaults it.
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let mut raw = escalation_request();
        raw["top_models"] = json!(["claude/claude-fable-*"]);
        let with_top =
            py_agent_hijack_escalation_target(py, &dict(py, raw)).unwrap();
        let with_top = py_to_json_value(with_top.bind(py)).unwrap();
        assert_eq!(with_top["kind"], json!("escalate"));

        let mut fable = escalation_request();
        fable["model_facts"] = json!({
            "alias": null,
            "alias_trail": [],
            "origin": null,
            "provider": "claude",
            "model": "claude-fable-5",
            "effort": "xhigh",
        });
        fable["stalled_concrete"] = json!("claude/claude-fable-5@xhigh");
        fable["top_models"] = json!(["claude/claude-fable-*"]);
        let result =
            py_agent_hijack_escalation_target(py, &dict(py, fable)).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["kind"], json!("switch"));
        assert_eq!(value["from_rung"], json!("@xlarge"));
        assert_eq!(value["schema_version"], json!(2));
    });
}

#[test]
fn continuation_binding_builds_prompt() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request = dict(py, continuation_request());
        let result = py_agent_hijack_continuation_prompt(py, &request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        let prompt = value.as_str().unwrap().to_owned();
        assert!(prompt.starts_with("%model:claude/opus@xhigh\n"));
        assert!(prompt.contains("#fork:sase-7f.2"));
        assert!(prompt.contains("Hijack continuation."));
        assert!(!prompt.contains("%model:@large"));
    });
}

#[test]
fn reboot_hold_round_trips_from_the_ledger_to_the_prompt() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_agent_hijack(&module).unwrap();
        assert!(module.getattr("agent_hijack_provenance").is_ok());

        let turn = json!({
            "turn_dir": "/artifacts/3",
            "artifacts_dir": "/artifacts/1",
            "pid": 42,
            "process_identity": "boot-1:99",
            "claim": null,
            "turn_phase": "finalizing",
            "finalizer_phase": null,
        });
        let record = dict(
            py,
            json!({
                "schema_version": 1,
                "state": "stopping",
                "revision": 1,
                "origin": "reboot",
                "restart_id": "restart-1",
                "interrupted_turn": turn,
            }),
        );
        let event = dict(
            py,
            json!({
                "event": "record_save",
                "save_result": {
                    "state": "failed",
                    "reason": "the pack is corrupt",
                },
            }),
        );
        let updated =
            py_advance_agent_hijack_record(py, &record, &event).unwrap();
        let value = py_to_json_value(updated.bind(py)).unwrap();
        assert_eq!(value["state"], json!("stopping"));
        assert_eq!(value["revision"], json!(2));
        assert_eq!(value["origin"], json!("reboot"));
        assert_eq!(value["restart_id"], json!("restart-1"));
        assert_eq!(value["interrupted_turn"], turn);
        assert_eq!(
            value["save_result"]["reason"],
            json!("the pack is corrupt")
        );

        let held_by = |value: &serde_json::Value| {
            let verdict = py_agent_hijack_provenance(
                py,
                value["origin"].as_str(),
                value["restart_id"].as_str(),
            )
            .unwrap();
            py_to_json_value(verdict.bind(py)).unwrap()["held_by"].clone()
        };
        assert_eq!(held_by(&value), json!("reboot"));
        assert_eq!(held_by(&json!({})), json!("person"));
        assert_eq!(held_by(&json!({"origin": "reboot"})), json!("uncertain"));

        let mut request = continuation_request();
        for field in ["origin", "restart_id", "interrupted_turn", "save_result"]
        {
            request[field] = value[field].clone();
        }
        let prompt =
            py_agent_hijack_continuation_prompt(py, &dict(py, request.clone()))
                .unwrap();
        let prompt = py_to_json_value(prompt.bind(py)).unwrap();
        let prompt = prompt.as_str().unwrap();
        assert!(prompt.contains("**Restart continuation.**"));
        assert!(prompt.contains("a commit may be half done"));
        assert!(prompt.contains("snapshot: the pack is corrupt"));

        request["current_boot_id"] = json!("boot-1");
        let same_boot =
            py_agent_hijack_continuation_prompt(py, &dict(py, request))
                .unwrap();
        let same_boot = py_to_json_value(same_boot.bind(py)).unwrap();
        let same_boot = same_boot.as_str().unwrap();
        assert!(same_boot.contains("This machine has not restarted"));
        assert!(!same_boot.contains("A restart of this machine interrupted"));
        assert!(same_boot.contains("a commit may be half done"));

        let unbound = dict(
            py,
            json!({"schema_version": 1, "state": "requested", "origin": "reboot"}),
        );
        let begin = dict(py, json!({"event": "begin_stop"}));
        assert!(py_advance_agent_hijack_record(py, &unbound, &begin).is_err());
    });
}

#[test]
fn strip_binding_preserves_fenced_model() {
    assert_eq!(
        py_strip_hijack_launch_directives(
            "```\n%model:keep\n```\n%model:drop\nok"
        ),
        "```\n%model:keep\n```\nok",
    );
}

#[test]
fn hijack_bindings_are_registered_and_advance_records() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_agent_hijack(&module).unwrap();
        assert_eq!(py_agent_hijack_wire_schema_version(), 1);
        assert_eq!(py_agent_hijack_eligibility_wire_schema_version(), 2);
        assert!(module.getattr("agent_hijack_eligibility").is_ok());
        assert!(module.getattr("agent_hijack_decide").is_ok());
        assert!(module.getattr("agent_hijack_select_occupant").is_ok());

        let record = dict(
            py,
            json!({
                "schema_version": 1,
                "state": "requested",
                "revision": 0,
            }),
        );
        let event = dict(py, json!({"event": "begin_stop"}));
        let updated =
            py_advance_agent_hijack_record(py, &record, &event).unwrap();
        let value = py_to_json_value(updated.bind(py)).unwrap();
        assert_eq!(value["state"], json!("stopping"));
        assert_eq!(value["revision"], json!(1));
    });
}

#[test]
fn eligibility_and_done_status_bindings_share_core_rules() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let facts = dict(
            py,
            json!({
                "schema_version": 1,
                "is_local": true,
                "is_llm_agent": true,
                "workspace_num": 4,
                "status": "RUNNING",
                "lifecycle_phase": "provider_running",
                "has_hijack_capability": true,
                "pid": 42,
            }),
        );
        let decision = py_agent_hijack_eligibility(py, &facts).unwrap();
        let value = py_to_json_value(decision.bind(py)).unwrap();
        assert_eq!(value["eligible"], json!(true));

        let pause = dict(
            py,
            json!({"state": "pending", "origin": "reboot", "restart_id": "restart-1"}),
        );
        assert_eq!(
            py_agent_hijack_status_for_done_marker(
                Some("hijacked"),
                Some(&pause)
            )
            .unwrap()
            .as_deref(),
            Some("⏻ PAUSED · reboot")
        );

        let recovery =
            dict(py, json!({"state": "resolved", "model_changed": true}));
        assert_eq!(
            py_agent_hijack_status_for_done_marker(
                Some("hijacked"),
                Some(&recovery),
            )
            .unwrap()
            .as_deref(),
            Some("ESCALATED")
        );
    });
}

#[test]
fn decide_and_occupant_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let facts = dict(
            py,
            json!({
                "schema_version": 2,
                "is_local": true,
                "occupying_kind": "llm",
                "status": "RUNNING",
                "workspace_num": 4,
                "has_numbered_claim": true,
                "pid": 42,
                "process_alive": true,
                "has_hijack_capability": true,
                "successor_attachable": true,
            }),
        );
        let decision = py_agent_hijack_decide(py, &facts).unwrap();
        let value = py_to_json_value(decision.bind(py)).unwrap();
        assert_eq!(value["mode"], json!("immediate"));
        assert_eq!(value["eligible"], json!(true));
        assert_eq!(value["adapter"], json!("llm"));

        let request = dict(
            py,
            json!({
                "schema_version": 2,
                "members": [
                    {"name": "s.t.1", "settled": true, "order": 1},
                    {"name": "s.t.2", "in_flight": true, "order": 2},
                ],
            }),
        );
        let selection = py_agent_hijack_select_occupant(py, &request).unwrap();
        let value = py_to_json_value(selection.bind(py)).unwrap();
        assert_eq!(value["selected_index"], json!(1));
        assert!(value["reason"].as_str().unwrap().contains("s.t.2"));
    });
}

#[test]
fn preview_and_reconcile_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request = dict(
            py,
            json!({
                "schema_version": 1,
                "hijack_id": "h-1",
                "revision": 4,
                "state": "held",
                "header": {"agent_name": "agent.1", "workspace_num": 4},
                "escalate": {
                    "schema_version": 1,
                    "available": true,
                    "kind": "escalate",
                    "from_rung": "@large",
                    "to_rung": "@xlarge",
                    "concrete": "claude/opus@xhigh",
                },
                "continue_target": "claude/opus@high",
            }),
        );
        let preview = py_hijack_recovery_preview(py, &request).unwrap();
        let value = py_to_json_value(preview.bind(py)).unwrap();
        assert_eq!(value["default_action"], json!("escalate"));
        assert_eq!(value["actions"][0]["target"], json!("claude/opus@xhigh"));

        let monitor_request = dict(
            py,
            json!({
                "schema_version": 1,
                "hijack_id": "h-mon",
                "revision": 2,
                "state": "held",
                "scope": "monitor",
                "followup_available": true,
                "continue_target": "codex/gpt-5.4@high",
                "header": {"agent_name": "lane--mon-3", "workspace_num": 4},
                "escalate": {
                    "schema_version": 1,
                    "available": true,
                    "kind": "escalate",
                    "from_rung": "@large",
                    "to_rung": "@xlarge",
                    "concrete": "codex/gpt-5.4@xhigh",
                },
                "rerun_reason": "re-run command is not yet available",
            }),
        );
        let monitor_preview =
            py_hijack_recovery_preview(py, &monitor_request).unwrap();
        let monitor_value = py_to_json_value(monitor_preview.bind(py)).unwrap();
        let actions = monitor_value["actions"].as_array().unwrap();
        let names: Vec<&str> = actions
            .iter()
            .map(|item| item["action"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            ["escalate", "continue", "rerun", "view", "shell", "dismiss"]
        );
        assert_eq!(monitor_value["default_action"], json!("escalate"));
        assert_eq!(actions[1]["target"], json!("codex/gpt-5.4@high"));
        assert_eq!(actions[2]["available"], json!(false));
        assert_eq!(actions[5]["available"], json!(true));

        let record = dict(
            py,
            json!({
                "schema_version": 1,
                "state": "resolving",
                "revision": 4,
                "reserved_successor_name": "agent.2",
                "resolver_pid": 99,
                "resolver_process_identity_token": "boot:1",
            }),
        );
        let facts = dict(
            py,
            json!({
                "schema_version": 1,
                "resolving_age_seconds": 90.0,
                "min_age_seconds": 60.0,
                "resolver": {
                    "pid_live": false,
                    "identity_matches": false,
                },
                "successor": {"kind": "absent"},
            }),
        );
        let decision =
            py_hijack_recovery_reconcile(py, &record, &facts).unwrap();
        let value = py_to_json_value(decision.bind(py)).unwrap();
        assert_eq!(value["outcome"], json!("return_to_held"));
        assert_eq!(value["code"], json!("absent"));

        let record = dict(
            py,
            json!({
                "schema_version": 1,
                "state": "resolving",
                "revision": 4,
                "reserved_successor_name": "agent.2",
                "resolver_pid": 99,
                "resolver_process_identity_token": "boot:1",
                "launch_identity": "launch-abc",
                "admission_request_id": "req-1",
            }),
        );
        let facts = dict(
            py,
            json!({
                "schema_version": 1,
                "resolving_age_seconds": 90.0,
                "min_age_seconds": 60.0,
                "resolver": {
                    "pid_live": false,
                    "identity_matches": false,
                },
                "successor": {"kind": "not_dispatched", "name": "agent.2"},
            }),
        );
        let decision =
            py_hijack_recovery_reconcile(py, &record, &facts).unwrap();
        let value = py_to_json_value(decision.bind(py)).unwrap();
        assert_eq!(value["outcome"], json!("return_to_held"));
        assert_eq!(value["code"], json!("not_dispatched"));

        let record = dict(
            py,
            json!({
                "schema_version": 1,
                "state": "resolving",
                "revision": 4,
                "reserved_successor_name": "agent.2",
                "resolver_pid": 99,
                "resolver_process_identity_token": "boot:1",
                "launch_identity": "launch-abc",
                "admission_request_id": "req-1",
            }),
        );
        let facts = dict(
            py,
            json!({
                "schema_version": 1,
                "resolving_age_seconds": 90.0,
                "min_age_seconds": 60.0,
                "resolver": {
                    "pid_live": false,
                    "identity_matches": false,
                },
                "successor": {"kind": "vacated", "name": "agent.2"},
            }),
        );
        let decision =
            py_hijack_recovery_reconcile(py, &record, &facts).unwrap();
        let value = py_to_json_value(decision.bind(py)).unwrap();
        assert_eq!(value["outcome"], json!("return_to_held"));
        assert_eq!(value["code"], json!("successor_vacated"));
    });
}

#[test]
fn execution_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request = dict(
            py,
            json!({
                "schema_version": 1,
                "action": "instruct",
                "stalled_concrete": "claude/opus@high",
                "explicit_model_override": "codex/gpt-x",
            }),
        );
        let result = py_hijack_recovery_effective_target(py, &request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["concrete_target"], json!("codex/gpt-x@high"));
        assert_eq!(value["model_changed"], json!(true));

        let record = dict(
            py,
            json!({
                "schema_version": 1,
                "state": "resolving",
                "revision": 4,
                "concrete_target_model": "claude/opus@high",
                "reserved_successor_name": "agent.2",
                "resolver_pid": 99,
                "resolver_process_identity_token": "boot:1",
                "launch_identity": "launch-1",
            }),
        );
        let facts = dict(
            py,
            json!({
                "schema_version": 1,
                "observed_resolver_pid": 99,
                "resolver_pid_live": true,
                "resolver_identity_matches": true,
                "pinned_available": true,
                "current_target": "claude/opus@high",
            }),
        );
        let decision = py_hijack_recovery_validate_execution(
            py,
            &record,
            "claude/opus@high",
            &facts,
        )
        .unwrap();
        let value = py_to_json_value(decision.bind(py)).unwrap();
        assert_eq!(value["outcome"], json!("proceed"));
        assert_eq!(value["mode"], json!("dispatch"));

        let facts = dict(
            py,
            json!({
                "schema_version": 1,
                "launch_identity_matches": true,
                "model_matches": true,
                "workspace_matches": true,
                "lineage_matches": true,
                "ack_bound": true,
                "ack_matches": true,
            }),
        );
        let decision = py_hijack_recovery_confirm(py, &record, &facts).unwrap();
        let value = py_to_json_value(decision.bind(py)).unwrap();
        assert_eq!(value["outcome"], json!("settle"));

        let facts = dict(
            py,
            json!({
                "schema_version": 1,
                "child_state": "dead",
                "custody": "restored",
                "request_state": "canceled",
            }),
        );
        let decision =
            py_hijack_recovery_rollback(py, &record, &facts).unwrap();
        let value = py_to_json_value(decision.bind(py)).unwrap();
        assert_eq!(value["outcome"], json!("return_to_held"));
    });
}

#[test]
fn reboot_pause_and_missed_warning_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_agent_hijack(&module).unwrap();
        let call = |name: &str, facts| {
            let answer = module
                .getattr(name)
                .unwrap()
                .call1((dict(py, facts),))
                .unwrap();
            py_to_json_value(&answer).unwrap()
        };
        let turn = json!({
            "turn_dir":"/turn","artifacts_dir":"/runs/20261226121512",
            "project_file":"/project","pid":42,"process_identity":"old:22",
            "claim":"#7 | 42 | run | demo | 20261226121512"
        });
        let request = json!({
            "restart_id":"r", "turn":turn, "observed":turn, "current_boot_id":"new",
            "ended_boot_ids":["old"], "finalizer_alive":false, "has_staged_handoff":false,
            "agent":{"key":"/turn","work":"agent","remote":false,"liveness":"dead",
                "finished":false,"boot_id":"old","stop_requested":false,"bead_canceled":false,
                "pause":"not_paused","started":true,"own_workspace":true,"turn_phase":"provider_running"}
        });
        assert_eq!(
            call("agent_hijack_reboot_pause", request)["adapter"],
            "processless"
        );
        let request = json!({
            "record":{"schema_version":1,"hijack_id":"h","origin":"reboot","restart_id":"r","state":"held"},
            "hijacked_at":10, "ttl_days":2,"now":200000
        });
        let expiry = call("agent_hijack_reboot_expiry", request);
        assert_eq!(expiry["action"], "warn");
        assert_eq!(expiry["warn_at"], 86410.0);
    });
}
