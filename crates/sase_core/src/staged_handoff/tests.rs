use serde_json::{json, Value as JsonValue};

use super::{
    build_gate_staged_payload, evaluate_host_stage_admission,
    evaluate_inactive_stage, evaluate_readopted_monitor_supersession,
    evaluate_recovery_decision, evaluate_stage_admission,
    evaluate_staged_monitor_membership, evaluate_staged_owner_liveness,
    evaluate_staged_self_wait, gate_staged_payload_schema_version,
    project_monitor_turn_state, receipt_authorizes, receipt_transition_allowed,
    recovery_adoption_lock_filename, recovery_context_wire_schema_version,
    staged_handoff_wire_schema_version,
    staged_monitor_launch_payload_schema_version, validate_gate_staged_payload,
    validate_recovery_context, validate_staged_handoff,
    validate_staged_handoff_receipt, validate_staged_monitor_launch_payload,
    InactiveStageDecisionRequestWire, InactiveStageEvidenceValidityWire,
    InactiveStageExecutionStateWire, InactiveStageOriginOutcomeWire,
    InactiveStageReceiptOutcomeWire, InactiveStageRecoveryStateWire,
    ReadoptedMonitorRequestWire, StagedHandoffError,
    StagedMonitorMembershipRequestWire, StagedOwnerLivenessRequestWire,
    StagedSelfWaitRequestWire, GATE_STAGED_PAYLOAD_SCHEMA_VERSION,
    RECOVERY_CONTEXT_WIRE_SCHEMA_VERSION, STAGED_HANDOFF_WIRE_SCHEMA_VERSION,
};

const STAGED_ID: &str = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";

fn plan_record() -> JsonValue {
    json!({
        "schema_version": 1,
        "staged_id": STAGED_ID,
        "kind": "plan",
        "created_at": "2026-10-28T12:00:00Z",
        "payload": {
            "plan_file": "/tmp/archive/plan.md",
            "original_file": "/tmp/scratch/plan.md",
            "proposed_by": "agent-1"
        },
        "successor_workspace": "none",
        "carry_allowed": false,
        "dirty_obligations_at_stage": ["repo:main"]
    })
}

fn adopted_receipt() -> JsonValue {
    json!({
        "staged_id": STAGED_ID,
        "adopted_at": "2026-10-28T12:01:00Z",
        "outcome": "adopted",
        "refs": {"gate_id": "gate-1"}
    })
}

fn admission(
    occupying: Vec<&str>,
    has_accepted_current_submission: bool,
) -> JsonValue {
    json!({
        "schema_version": 1,
        "command": "sase plan propose",
        "is_agent": true,
        "artifacts_dir_present": true,
        "is_finalizer_owned": false,
        "is_native_helper": false,
        "occupying": occupying,
        "has_accepted_current_submission": has_accepted_current_submission
    })
}

#[test]
fn wire_schema_version_is_one() {
    assert_eq!(STAGED_HANDOFF_WIRE_SCHEMA_VERSION, 1);
    assert_eq!(staged_handoff_wire_schema_version(), 1);
}

#[test]
fn valid_plan_record_round_trips() {
    let record = plan_record();
    let normalized =
        validate_staged_handoff(&record).expect("valid plan must normalize");
    assert_eq!(normalized, record);
}

#[test]
fn questions_and_pipe_require_inherit_and_carry() {
    for kind in ["questions", "pipe"] {
        let mut record = plan_record();
        record["kind"] = json!(kind);
        record["successor_workspace"] = json!("inherit");
        record["carry_allowed"] = json!(true);
        validate_staged_handoff(&record)
            .unwrap_or_else(|_| panic!("{kind} must validate"));
    }
}

#[test]
fn monitor_requires_inherit() {
    let mut record = plan_record();
    record["kind"] = json!("monitor");
    record["successor_workspace"] = json!("inherit");
    record["carry_allowed"] = json!(true);
    validate_staged_handoff(&record).expect("monitor must validate");
}

#[test]
fn gate_none_forbids_carry() {
    let mut record = gate_record("release");
    record["successor_workspace"] = json!("none");
    record["carry_allowed"] = json!(true);
    let error = validate_staged_handoff(&record).expect_err("gate none+carry");
    assert!(error.to_string().contains("carry_allowed"));
}

#[test]
fn plan_rejects_carry_or_inherit() {
    let mut record = plan_record();
    record["carry_allowed"] = json!(true);
    let error = validate_staged_handoff(&record).expect_err("plan carry");
    assert!(error.to_string().contains("carry_allowed"));

    record = plan_record();
    record["successor_workspace"] = json!("inherit");
    let error = validate_staged_handoff(&record).expect_err("plan inherit");
    assert!(error.to_string().contains("successor_workspace none"));
}

#[test]
fn plan_requires_payload_paths() {
    let mut record = plan_record();
    record["payload"]
        .as_object_mut()
        .expect("payload")
        .remove("plan_file");
    let error =
        validate_staged_handoff(&record).expect_err("missing plan_file");
    assert!(error.to_string().contains("plan_file"));
}

#[test]
fn malformed_uuid_and_timestamp_are_invalid() {
    let mut record = plan_record();
    record["staged_id"] = json!("not-a-uuid");
    let error = validate_staged_handoff(&record).expect_err("bad uuid");
    assert!(error.to_string().contains("UUID"));

    record = plan_record();
    record["created_at"] = json!("yesterday");
    let error = validate_staged_handoff(&record).expect_err("bad timestamp");
    assert!(error.to_string().contains("RFC3339"));
}

#[test]
fn unknown_fields_and_schema_are_rejected() {
    let mut record = plan_record();
    record["extra"] = json!(true);
    validate_staged_handoff(&record).expect_err("unknown field");

    record = plan_record();
    record["schema_version"] = json!(0);
    let error = validate_staged_handoff(&record).expect_err("schema 0");
    assert_eq!(error, StagedHandoffError::UnsupportedSchema(0));
}

#[test]
fn empty_obligation_ids_are_rejected() {
    let mut record = plan_record();
    record["dirty_obligations_at_stage"] = json!([""]);
    let error = validate_staged_handoff(&record).expect_err("empty obligation");
    assert!(error.to_string().contains("dirty_obligations_at_stage"));
}

#[test]
fn adopted_receipt_round_trips_and_authorizes() {
    let receipt = adopted_receipt();
    let normalized = validate_staged_handoff_receipt(&receipt)
        .expect("valid receipt must normalize");
    assert_eq!(normalized, receipt);
    assert!(receipt_authorizes(&receipt, STAGED_ID).expect("authorizes"));
    assert!(!receipt_authorizes(
        &receipt,
        "bbbbbbbb-bbbb-4ccc-8ddd-eeeeeeeeeeee"
    )
    .expect("other id"));
}

#[test]
fn held_receipt_requires_reason_and_does_not_authorize() {
    let receipt = json!({
        "staged_id": STAGED_ID,
        "adopted_at": "2026-10-28T12:01:00Z",
        "outcome": "handoff_not_adopted",
        "reason": "commit failed"
    });
    validate_staged_handoff_receipt(&receipt).expect("held receipt");
    assert!(!receipt_authorizes(&receipt, STAGED_ID).expect("held"));

    let mut missing_reason = receipt.clone();
    missing_reason
        .as_object_mut()
        .expect("object")
        .remove("reason");
    let error = validate_staged_handoff_receipt(&missing_reason)
        .expect_err("held without reason");
    assert!(error.to_string().contains("reason"));
}

#[test]
fn admission_allows_a_clean_root_turn() {
    evaluate_stage_admission(&admission(Vec::new(), false))
        .expect("clean turn must stage");
}

#[test]
fn admission_refuses_occupying_artifacts() {
    let error = evaluate_stage_admission(&admission(
        vec![".sase_plan_pending", ".sase_handoff_staged.json"],
        false,
    ))
    .expect_err("occupying");
    assert!(error.to_string().contains(".sase_plan_pending"));
    assert!(error.to_string().contains(".sase_handoff_staged.json"));
}

#[test]
fn admission_refuses_accepted_current_submission() {
    let error = evaluate_stage_admission(&admission(Vec::new(), true))
        .expect_err("accepted submission");
    assert_eq!(error, StagedHandoffError::AcceptedSubmission);
    assert!(error.to_string().contains("/sase_final"));
}

#[test]
fn admission_refuses_helpers_and_finalizer_turns() {
    let mut request = admission(Vec::new(), false);
    request["is_native_helper"] = json!(true);
    let error = evaluate_stage_admission(&request).expect_err("helper");
    assert!(error.to_string().contains("native helper"));

    request = admission(Vec::new(), false);
    request["is_finalizer_owned"] = json!(true);
    let error = evaluate_stage_admission(&request).expect_err("finalizer");
    assert!(error.to_string().contains("host finalizer turn"));
}

#[test]
fn admission_refuses_missing_agent_or_artifacts() {
    let mut request = admission(Vec::new(), false);
    request["is_agent"] = json!(false);
    assert_eq!(
        evaluate_stage_admission(&request).expect_err("agent"),
        StagedHandoffError::MissingAgent
    );

    request = admission(Vec::new(), false);
    request["artifacts_dir_present"] = json!(false);
    assert_eq!(
        evaluate_stage_admission(&request).expect_err("artifacts"),
        StagedHandoffError::MissingArtifactsDir
    );
}

fn host_admission(
    step_type: &str,
    evidence: Option<&str>,
    has_accepted_current_submission: bool,
) -> JsonValue {
    let mut request = admission(Vec::new(), has_accepted_current_submission);
    request["host_workflow"] = json!("review-doc");
    request["host_step"] = json!("draft");
    request["host_step_type"] = json!(step_type);
    if let Some(proof) = evidence {
        request["host_provider_evidence"] = json!(proof);
    }
    request
}

#[test]
fn host_admission_allows_agent_review_with_evidence_despite_submission() {
    evaluate_host_stage_admission(&host_admission(
        "agent",
        Some("nonce:0123456789abcdef0123456789abcdef sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"),
        true,
    ))
    .expect("host agent review with evidence must stage");
}

#[test]
fn host_admission_allows_script_review_without_evidence() {
    for step_type in ["bash", "python"] {
        evaluate_host_stage_admission(&host_admission(step_type, None, true))
            .expect("host script review must stage without provider evidence");
    }
}

#[test]
fn host_admission_refuses_agent_review_without_evidence() {
    for request in [
        host_admission("agent", None, false),
        host_admission("agent", Some("   "), false),
    ] {
        let error =
            evaluate_host_stage_admission(&request).expect_err("evidence");
        assert!(
            matches!(error, StagedHandoffError::HostPreparation(_)),
            "unexpected: {error:?}"
        );
        assert!(error.to_string().contains("completed-provider evidence"));
    }
}

#[test]
fn host_admission_requires_explicit_step_identity() {
    let mut request = host_admission("bash", None, false);
    request["host_workflow"] = json!("  ");
    let error = evaluate_host_stage_admission(&request).expect_err("workflow");
    assert!(error.to_string().contains("originating workflow"));

    let mut request = host_admission("bash", None, false);
    request["host_step"] = json!("");
    let error = evaluate_host_stage_admission(&request).expect_err("step");
    assert!(error.to_string().contains("originating step"));

    let mut request = host_admission("bash", None, false);
    request["host_step_type"] = json!("shell");
    let error = evaluate_host_stage_admission(&request).expect_err("type");
    assert!(error
        .to_string()
        .contains("unknown host workflow step type"));

    let request = admission(Vec::new(), false);
    let error = evaluate_host_stage_admission(&request).expect_err("identity");
    assert!(error.to_string().contains("originating workflow"));
}

#[test]
fn host_admission_keeps_one_handoff_and_finalizer_owned_guards() {
    let mut request = host_admission("bash", None, false);
    request["occupying"] = json!([".sase_handoff_staged.json"]);
    let error = evaluate_host_stage_admission(&request).expect_err("occupying");
    assert!(error.to_string().contains(".sase_handoff_staged.json"));

    let mut request = host_admission("bash", None, false);
    request["is_finalizer_owned"] = json!(true);
    let error = evaluate_host_stage_admission(&request).expect_err("finalizer");
    assert!(error.to_string().contains("host finalizer turn"));

    let mut request = host_admission("bash", None, false);
    request["is_native_helper"] = json!(true);
    let error = evaluate_host_stage_admission(&request).expect_err("helper");
    assert!(error.to_string().contains("native helper"));

    let mut request = host_admission("bash", None, false);
    request["is_agent"] = json!(false);
    assert_eq!(
        evaluate_host_stage_admission(&request).expect_err("agent"),
        StagedHandoffError::MissingAgent
    );
}

const GATE_REQUEST_ID: &str = "custom-aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";

fn gate_payload() -> JsonValue {
    json!({
        "gate_schema_version": 1,
        "request_id": GATE_REQUEST_ID,
        "spec": {
            "request_id": GATE_REQUEST_ID,
            "resources": [
                {
                    "path": "notes.md",
                    "role": "editable",
                    "executable": false,
                    "source": "/tmp/work/notes.md"
                },
                {
                    "path": "run.sh",
                    "role": "command",
                    "executable": true,
                    "source": "scripts/run.sh"
                },
                {
                    "path": "prompt.txt",
                    "role": "attachment",
                    "executable": false,
                    "content": "review this"
                }
            ]
        },
        "auto": {
            "decision": {"profile": "manual", "outcome": "ask"},
            "policy_block": {"kind": "custom"},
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
            },
            {
                "path": "run.sh",
                "role": "command",
                "executable": true,
                "sha256": "5feceb66ffc86f38d952786c6d696c79c2dbc239dd4e91b46729d73a27fb57e9",
                "size_bytes": 11,
                "origin": "scripts/run.sh",
                "staged_relpath": "snapshots/run.sh"
            }
        ],
        "creator": {
            "project": "sase",
            "project_file": "/tmp/sase.project.json",
            "artifacts_dir": "/tmp/artifacts/20261029T000000Z",
            "timestamp": "20261029T000000Z",
            "agent": "agent-1",
            "agent_session": "agent-1--session",
            "workspace_num": 23,
            "runner_pid": 4242,
            "cl_name": "cl-1",
            "meta": {"name": "agent-1"}
        },
        "workspace_mode": "inherit"
    })
}

fn gate_record(mode: &str) -> JsonValue {
    let (successor_workspace, carry_allowed) = match mode {
        "release" => ("none", false),
        _ => ("inherit", true),
    };
    let mut payload = gate_payload();
    payload["workspace_mode"] = json!(mode);
    json!({
        "schema_version": 1,
        "staged_id": STAGED_ID,
        "kind": "gate",
        "created_at": "2026-10-28T12:00:00Z",
        "payload": payload,
        "successor_workspace": successor_workspace,
        "carry_allowed": carry_allowed,
        "dirty_obligations_at_stage": []
    })
}

fn launch_payload() -> JsonValue {
    json!({
        "schema_version": 1,
        "staged_id": STAGED_ID,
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
            "artifacts_dir": "/tmp/artifacts/1",
            "workspace_id": "ws-1"
        },
        "workspace": {"mode": "inherit"},
        "continuation": {
            "parent_node_ids": [],
            "protocol": "legacy"
        },
        "resources": {
            "tool_run_id": "run-abc",
            "prepared_intent_ref": "local:continuation/completion_intents/intent.json",
            "prepared_reservation": {
                "staged_id": STAGED_ID,
                "monitor_id": "monitor-1",
                "request_fingerprint": "fp-1",
                "command": ["sase", "tool", "run", "check"]
            }
        }
    })
}

#[test]
fn gate_payload_schema_version_is_one() {
    assert_eq!(GATE_STAGED_PAYLOAD_SCHEMA_VERSION, 1);
    assert_eq!(gate_staged_payload_schema_version(), 1);
}

#[test]
fn valid_gate_payload_round_trips() {
    let payload = gate_payload();
    let normalized = validate_gate_staged_payload(&payload)
        .expect("gate payload must validate");
    assert_eq!(normalized, payload);
}

#[test]
fn monitor_launch_payload_round_trips() {
    assert_eq!(staged_monitor_launch_payload_schema_version(), 1);
    let payload = launch_payload();
    let normalized = validate_staged_monitor_launch_payload(&payload)
        .expect("valid payload");
    assert_eq!(normalized, payload);
}

#[test]
fn build_gate_payload_defaults_schema_version() {
    let mut payload = gate_payload();
    payload
        .as_object_mut()
        .expect("object")
        .remove("gate_schema_version");
    let normalized =
        build_gate_staged_payload(&payload).expect("build must default schema");
    assert_eq!(normalized["gate_schema_version"], json!(1));
    assert_eq!(
        validate_gate_staged_payload(&normalized).expect("built payload"),
        normalized
    );
}

#[test]
fn gate_payload_rejects_schema_and_unknown_fields() {
    let mut payload = gate_payload();
    payload["gate_schema_version"] = json!(0);
    let error = validate_gate_staged_payload(&payload).expect_err("schema 0");
    assert_eq!(error, StagedHandoffError::UnsupportedSchema(0));

    payload = gate_payload();
    payload["extra"] = json!(true);
    validate_gate_staged_payload(&payload).expect_err("unknown field");
}

#[test]
fn gate_payload_rejects_request_id_mismatch() {
    let mut payload = gate_payload();
    payload["request_id"] = json!("custom-other-id");
    let error = validate_gate_staged_payload(&payload)
        .expect_err("request id mismatch");
    assert!(error.to_string().contains("payload.spec.request_id"));

    payload = gate_payload();
    payload["spec"]["request_id"] = json!(JsonValue::Null);
    let error = validate_gate_staged_payload(&payload)
        .expect_err("missing spec request id");
    assert!(error.to_string().contains("payload.spec.request_id"));
}

#[test]
fn gate_payload_requires_snapshots_for_source_resources() {
    let mut payload = gate_payload();
    payload["resources"] = json!([]);
    let error =
        validate_gate_staged_payload(&payload).expect_err("missing snapshots");
    assert!(error.to_string().contains("has no resource snapshot"));

    payload = gate_payload();
    payload["resources"][0]["origin"] = json!("/tmp/other/notes.md");
    let error =
        validate_gate_staged_payload(&payload).expect_err("origin mismatch");
    assert!(error.to_string().contains("origin must preserve"));

    payload = gate_payload();
    payload["resources"][1]["executable"] = json!(false);
    let error = validate_gate_staged_payload(&payload)
        .expect_err("executable mismatch");
    assert!(error.to_string().contains("executable must match"));

    payload = gate_payload();
    payload["resources"][0]["sha256"] = json!("not-hex");
    let error = validate_gate_staged_payload(&payload).expect_err("bad sha256");
    assert!(error.to_string().contains("sha256"));

    payload = gate_payload();
    payload["resources"][0]["role"] = json!("bundle");
    let error = validate_gate_staged_payload(&payload).expect_err("bad role");
    assert!(error.to_string().contains("role"));

    payload = gate_payload();
    let snapshot = payload["resources"][0].clone();
    payload["spec"]["resources"]
        .as_array_mut()
        .expect("array")
        .retain(|resource| resource["path"] != json!("prompt.txt"));
    payload["resources"] = json!([
        snapshot,
        payload["resources"][1].clone(),
        {
            "path": "extra.bin",
            "role": "attachment",
            "executable": false,
            "sha256": "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
            "size_bytes": 3,
            "staged_relpath": "snapshots/extra.bin"
        }
    ]);
    let error =
        validate_gate_staged_payload(&payload).expect_err("orphan snapshot");
    assert!(error.to_string().contains("no matching spec resource"));

    payload = gate_payload();
    payload["spec"]["resources"][2]["source"] = json!("prompt.txt");
    let error = validate_gate_staged_payload(&payload)
        .expect_err("content plus source");
    assert!(error
        .to_string()
        .contains("exactly one of content or source"));

    payload = gate_payload();
    payload["spec"]["resources"][2] = json!({
        "path": "prompt.txt",
        "role": "attachment",
        "executable": false
    });
    let error = validate_gate_staged_payload(&payload)
        .expect_err("neither content nor source");
    assert!(error
        .to_string()
        .contains("exactly one of content or source"));
}

#[test]
fn gate_payload_rejects_inline_content_with_snapshot() {
    let mut payload = gate_payload();
    let snapshot = payload["resources"][0].clone();
    payload["spec"]["resources"][0] = json!({
        "path": "notes.md",
        "role": "editable",
        "executable": false,
        "content": "inline"
    });
    payload["resources"] = json!([snapshot, payload["resources"][1].clone()]);
    let error = validate_gate_staged_payload(&payload)
        .expect_err("content with snapshot");
    assert!(error.to_string().contains("inline content"));
}

#[test]
fn gate_payload_rejects_incomplete_creator() {
    for field in [
        "project",
        "project_file",
        "artifacts_dir",
        "timestamp",
        "agent",
    ] {
        let mut payload = gate_payload();
        payload["creator"][field] = json!("  ");
        let error = validate_gate_staged_payload(&payload)
            .expect_err("blank creator field");
        assert!(
            error.to_string().contains(&format!("creator.{field}")),
            "field {field}: {error}"
        );
    }
}

#[test]
fn monitor_launch_payload_rejects_unknown_fields() {
    let mut payload = launch_payload();
    payload["extra"] = json!(true);
    let error = validate_staged_monitor_launch_payload(&payload)
        .expect_err("unknown field");
    assert!(error.to_string().contains("StagedMonitorLaunchPayloadWire"));
}

#[test]
fn monitor_launch_payload_requires_frozen_fields() {
    for field in [
        "staged_id",
        "monitor_id",
        "request_fingerprint",
        "command",
        "label",
        "policy_digest",
        "lane",
        "cwd",
    ] {
        let mut payload = launch_payload();
        if field == "command" {
            payload[field] = json!([]);
        } else {
            payload[field] = json!("");
        }
        assert!(
            validate_staged_monitor_launch_payload(&payload).is_err(),
            "{field} must be validated"
        );
    }
}

#[test]
fn valid_gate_records_round_trip_for_both_dispositions() {
    for mode in ["inherit", "release"] {
        let record = gate_record(mode);
        let normalized = validate_staged_handoff(&record)
            .unwrap_or_else(|_| panic!("gate {mode} must validate"));
        assert_eq!(normalized, record);
    }
}

#[test]
fn monitor_launch_payload_rejects_bad_digest_and_workspace() {
    let mut payload = launch_payload();
    payload["policy_digest"] = json!("not-a-digest");
    assert!(
        validate_staged_monitor_launch_payload(&payload).is_err(),
        "policy digest must be sha256"
    );

    let mut payload = launch_payload();
    payload["workspace"] = json!({"mode": "none"});
    let error = validate_staged_monitor_launch_payload(&payload)
        .expect_err("workspace mode");
    assert!(error.to_string().contains("inherit"));
}

#[test]
fn monitor_launch_payload_rejects_bad_protocol() {
    let mut payload = launch_payload();
    payload["continuation"]["protocol"] = json!("someday");
    assert!(
        validate_staged_monitor_launch_payload(&payload).is_err(),
        "protocol is a closed vocabulary"
    );
    let mut payload = launch_payload();
    payload["continuation"]["protocol"] = json!("records_v1");
    assert!(
        validate_staged_monitor_launch_payload(&payload).is_ok(),
        "records_v1 is supported"
    );
}

#[test]
fn historic_minimal_monitor_records_still_validate() {
    let record = json!({
        "schema_version": 1,
        "staged_id": STAGED_ID,
        "kind": "monitor",
        "created_at": "2026-10-28T12:00:00Z",
        "payload": {},
        "successor_workspace": "inherit",
        "carry_allowed": false,
        "dirty_obligations_at_stage": []
    });
    assert!(validate_staged_handoff(&record).is_ok());
}

fn membership(
    state: &str,
    supervisor_present: bool,
) -> StagedMonitorMembershipRequestWire {
    StagedMonitorMembershipRequestWire {
        schema_version: STAGED_HANDOFF_WIRE_SCHEMA_VERSION,
        monitor_state: state.to_string(),
        supervisor_present,
        inactive_stage: None,
    }
}

fn failed_stage_policy() -> InactiveStageDecisionRequestWire {
    InactiveStageDecisionRequestWire {
        schema_version: STAGED_HANDOFF_WIRE_SCHEMA_VERSION,
        stage_validity: InactiveStageEvidenceValidityWire::Valid,
        stage_id: Some(STAGED_ID.to_string()),
        receipt_validity: InactiveStageEvidenceValidityWire::Absent,
        receipt_id: None,
        receipt_outcome: None,
        origin_id: Some("origin-turn".to_string()),
        origin_identity_valid: true,
        origin_outcome: InactiveStageOriginOutcomeWire::Failed,
        origin_finalizing: false,
        execution_state: InactiveStageExecutionStateWire::Absent,
        recovery_state: InactiveStageRecoveryStateWire::Inactive,
        successor_delivered: false,
    }
}

#[test]
fn failed_never_started_stage_is_inactive_and_settlement_eligible() {
    let decision = evaluate_inactive_stage(failed_stage_policy())
        .expect("valid failed-origin facts");
    assert!(decision.inactive);
    assert!(!decision.pending_owner);
    assert!(decision.settlement_eligible);
    assert_eq!(decision.reason, "origin_failed");

    let mut held = failed_stage_policy();
    held.receipt_validity = InactiveStageEvidenceValidityWire::Valid;
    held.receipt_id = Some(STAGED_ID.to_string());
    held.receipt_outcome = Some(InactiveStageReceiptOutcomeWire::Held);
    let decision =
        evaluate_inactive_stage(held).expect("matching held receipt");
    assert!(decision.inactive);
    assert!(!decision.pending_owner);
    assert!(decision.settlement_eligible);
}

#[test]
fn failed_receipt_only_is_inactive_but_has_no_stage_to_settle() {
    let mut receipt_only = failed_stage_policy();
    receipt_only.stage_validity = InactiveStageEvidenceValidityWire::Absent;
    receipt_only.stage_id = None;
    receipt_only.receipt_validity = InactiveStageEvidenceValidityWire::Valid;
    receipt_only.receipt_id = Some(STAGED_ID.to_string());
    receipt_only.receipt_outcome = Some(InactiveStageReceiptOutcomeWire::Held);

    let decision = evaluate_inactive_stage(receipt_only)
        .expect("valid held receipt from failed origin");
    assert!(decision.inactive);
    assert!(!decision.pending_owner);
    assert!(!decision.settlement_eligible);
    assert_eq!(decision.reason, "origin_failed_receipt_only");
}

#[test]
fn unknown_execution_and_recovery_preserve_pending_ownership() {
    let mut request = failed_stage_policy();
    request.execution_state = InactiveStageExecutionStateWire::Unknown;
    let decision = evaluate_inactive_stage(request.clone()).unwrap();
    assert!(!decision.inactive);
    assert!(decision.pending_owner);
    assert!(!decision.settlement_eligible);
    assert_eq!(decision.reason, "execution_unknown");

    request.execution_state = InactiveStageExecutionStateWire::Absent;
    request.recovery_state = InactiveStageRecoveryStateWire::Unknown;
    let decision = evaluate_inactive_stage(request.clone()).unwrap();
    assert!(!decision.inactive);
    assert!(decision.pending_owner);
    assert_eq!(decision.reason, "recovery_unknown");

    request.execution_state = InactiveStageExecutionStateWire::Present;
    request.recovery_state = InactiveStageRecoveryStateWire::Inactive;
    let decision = evaluate_inactive_stage(request).unwrap();
    assert!(decision.inactive);
    assert!(!decision.pending_owner);
    assert!(!decision.settlement_eligible);
    assert_eq!(decision.reason, "execution_present");
}

#[test]
fn live_finalizing_successful_and_adopted_stages_keep_their_window() {
    let mut request = failed_stage_policy();
    request.origin_outcome = InactiveStageOriginOutcomeWire::Running;
    let decision = evaluate_inactive_stage(request.clone()).unwrap();
    assert!(decision.pending_owner);
    assert_eq!(decision.reason, "origin_not_failed");

    request.origin_outcome = InactiveStageOriginOutcomeWire::Failed;
    request.origin_finalizing = true;
    let decision = evaluate_inactive_stage(request.clone()).unwrap();
    assert!(decision.pending_owner);
    assert_eq!(decision.reason, "origin_finalizing");

    request.origin_finalizing = false;
    request.origin_outcome = InactiveStageOriginOutcomeWire::Succeeded;
    let decision = evaluate_inactive_stage(request.clone()).unwrap();
    assert!(decision.pending_owner);
    assert_eq!(decision.reason, "origin_not_failed");

    request.origin_outcome = InactiveStageOriginOutcomeWire::Failed;
    request.receipt_validity = InactiveStageEvidenceValidityWire::Valid;
    request.receipt_id = Some(STAGED_ID.to_string());
    request.receipt_outcome = Some(InactiveStageReceiptOutcomeWire::Adopted);
    let decision = evaluate_inactive_stage(request).unwrap();
    assert!(decision.pending_owner);
    assert!(!decision.settlement_eligible);
    assert_eq!(decision.reason, "receipt_adopted");
}

#[test]
fn active_recovery_and_delivered_successors_are_not_settlement_candidates() {
    let mut request = failed_stage_policy();
    request.recovery_state = InactiveStageRecoveryStateWire::Active;
    let decision = evaluate_inactive_stage(request.clone()).unwrap();
    assert!(decision.inactive);
    assert!(!decision.pending_owner);
    assert!(!decision.settlement_eligible);
    assert_eq!(decision.reason, "recovery_active");

    request.recovery_state = InactiveStageRecoveryStateWire::Inactive;
    request.successor_delivered = true;
    let decision = evaluate_inactive_stage(request).unwrap();
    assert!(decision.inactive);
    assert!(!decision.pending_owner);
    assert!(!decision.settlement_eligible);
    assert_eq!(decision.reason, "successor_delivered");
}

#[test]
fn malformed_mismatched_and_unverified_evidence_stays_pending() {
    let mut request = failed_stage_policy();
    request.stage_validity = InactiveStageEvidenceValidityWire::Malformed;
    let decision = evaluate_inactive_stage(request.clone()).unwrap();
    assert!(decision.pending_owner);
    assert_eq!(decision.reason, "stage_evidence_malformed");

    request = failed_stage_policy();
    request.receipt_validity = InactiveStageEvidenceValidityWire::Valid;
    request.receipt_id =
        Some("bbbbbbbb-bbbb-4ccc-8ddd-eeeeeeeeeeee".to_string());
    request.receipt_outcome = Some(InactiveStageReceiptOutcomeWire::Held);
    let decision = evaluate_inactive_stage(request.clone()).unwrap();
    assert!(decision.pending_owner);
    assert_eq!(decision.reason, "stage_receipt_identity_mismatch");

    request = failed_stage_policy();
    request.origin_identity_valid = false;
    let decision = evaluate_inactive_stage(request).unwrap();
    assert!(decision.pending_owner);
    assert_eq!(decision.reason, "origin_identity_unverified");

    let mut request = failed_stage_policy();
    request.stage_validity = InactiveStageEvidenceValidityWire::Absent;
    let decision = evaluate_inactive_stage(request).unwrap();
    assert!(decision.pending_owner);
    assert_eq!(decision.reason, "stage_evidence_malformed");
}

#[test]
fn inactive_stage_policy_drives_monitor_membership_and_owner_liveness() {
    let mut membership = membership("held", false);
    membership.inactive_stage = Some(failed_stage_policy());
    let facts = evaluate_staged_monitor_membership(membership)
        .expect("inactive staged monitor membership");
    assert!(!facts.nonterminal);
    assert!(!facts.blocks_lane_start);
    assert!(!facts.occupies_runner_capacity);

    let mut owner = liveness("monitor-1", STAGED_ID, true, false);
    owner.inactive_stage = Some(failed_stage_policy());
    let decision =
        evaluate_staged_owner_liveness(owner).expect("inactive owner liveness");
    assert!(!decision.pending_owner);
    assert_eq!(decision.reason.as_deref(), Some("origin_failed"));
}

#[test]
fn gate_record_rejects_disposition_mismatch() {
    let mut record = gate_record("inherit");
    record["successor_workspace"] = json!("none");
    record["carry_allowed"] = json!(false);
    let error = validate_staged_handoff(&record)
        .expect_err("inherit payload, none outer");
    assert!(error.to_string().contains("successor_workspace inherit"));

    record = gate_record("inherit");
    record["carry_allowed"] = json!(false);
    let error =
        validate_staged_handoff(&record).expect_err("inherit without carry");
    assert!(error.to_string().contains("carry_allowed"));

    record = gate_record("release");
    record["successor_workspace"] = json!("inherit");
    record["carry_allowed"] = json!(true);
    let error = validate_staged_handoff(&record)
        .expect_err("release payload, inherit outer");
    assert!(error.to_string().contains("successor_workspace none"));

    let mut payload = gate_payload();
    payload["workspace_mode"] = json!("release");
    let mut record = gate_record("release");
    record["payload"] = payload;
    record["carry_allowed"] = json!(true);
    let error =
        validate_staged_handoff(&record).expect_err("release with carry");
    assert!(error.to_string().contains("carry_allowed"));
}

#[test]
fn gate_record_rejects_malformed_payload() {
    let mut record = gate_record("inherit");
    record["payload"]["request_id"] = json!("other-id");
    let error = validate_staged_handoff(&record).expect_err("bad gate payload");
    assert!(error.to_string().contains("payload.spec.request_id"));
}

#[test]
fn staged_membership_has_no_supervisor_or_capacity() {
    let facts = evaluate_staged_monitor_membership(membership("staged", false))
        .expect("staged membership");
    assert!(facts.nonterminal);
    assert!(facts.blocks_lane_start);
    assert!(!facts.has_supervisor);
    assert!(!facts.occupies_runner_capacity);
}

#[test]
fn staged_membership_refuses_a_supervisor() {
    assert!(
        evaluate_staged_monitor_membership(membership("staged", true)).is_err(),
        "staged monitors never spawn a supervisor"
    );
}

#[test]
fn running_membership_preserves_current_behavior() {
    let facts = evaluate_staged_monitor_membership(membership("running", true))
        .expect("running membership");
    assert!(facts.nonterminal);
    assert!(facts.blocks_lane_start);
    assert!(facts.has_supervisor);
    assert!(facts.occupies_runner_capacity);
}

#[test]
fn held_membership_matches_staged() {
    let facts = evaluate_staged_monitor_membership(membership("held", false))
        .expect("held membership");
    assert!(facts.nonterminal);
    assert!(facts.blocks_lane_start);
    assert!(!facts.has_supervisor);
    assert!(!facts.occupies_runner_capacity);
}

#[test]
fn held_membership_refuses_a_supervisor() {
    assert!(
        evaluate_staged_monitor_membership(membership("held", true)).is_err(),
        "held monitors never spawn a supervisor"
    );
}

#[test]
fn project_monitor_turn_state_holds_staged_with_flag() {
    assert_eq!(
        project_monitor_turn_state(Some("staged"), true).as_deref(),
        Some("held"),
        "staged plus the held flag projects as held"
    );
    assert_eq!(
        project_monitor_turn_state(Some("staged"), false).as_deref(),
        Some("staged"),
        "staged without the flag stays staged"
    );
    assert_eq!(
        project_monitor_turn_state(Some("running"), true).as_deref(),
        Some("running"),
        "a stale held flag on running is ignored"
    );
    for state in [
        "completed",
        "failed",
        "timeout",
        "stopped",
        "lost",
        "pending",
    ] {
        assert_eq!(
            project_monitor_turn_state(Some(state), true).as_deref(),
            Some(state),
            "terminal and other states are unchanged ({state})"
        );
    }
    assert_eq!(project_monitor_turn_state(None, true), None);
    assert_eq!(project_monitor_turn_state(None, false), None);
}

#[test]
fn terminal_membership_is_not_pending() {
    for state in ["completed", "failed", "timeout", "stopped", "lost"] {
        let facts =
            evaluate_staged_monitor_membership(membership(state, false))
                .expect("terminal membership");
        assert!(!facts.nonterminal, "{state}");
        assert!(!facts.blocks_lane_start, "{state}");
        assert!(!facts.has_supervisor, "{state}");
        assert!(!facts.occupies_runner_capacity, "{state}");
    }
    assert!(
        evaluate_staged_monitor_membership(membership("adrift", false))
            .is_err(),
        "unknown states are not membership facts"
    );
}

fn liveness(
    owner_id: &str,
    staged_id: &str,
    stage_record_present: bool,
    proc_exists: bool,
) -> StagedOwnerLivenessRequestWire {
    StagedOwnerLivenessRequestWire {
        schema_version: STAGED_HANDOFF_WIRE_SCHEMA_VERSION,
        owner_kind: "monitor".to_string(),
        owner_id: owner_id.to_string(),
        staged_id: staged_id.to_string(),
        stage_record_present,
        proc_exists,
        inactive_stage: None,
    }
}

#[test]
fn staged_owner_stays_pending_before_its_proc_exists() {
    let decision = evaluate_staged_owner_liveness(liveness(
        "monitor-1",
        STAGED_ID,
        true,
        false,
    ))
    .expect("liveness");
    assert!(decision.pending_owner);
    assert!(decision.reason.is_none());
}

#[test]
fn liveness_fails_closed_on_unknown_facts() {
    for (owner_id, staged_id, present, proc, reason) in [
        ("", STAGED_ID, true, false, "owner_id_is_missing"),
        (
            "monitor-1",
            "not-a-uuid",
            true,
            false,
            "staged_id_is_not_a_uuid",
        ),
        (
            "monitor-1",
            STAGED_ID,
            false,
            false,
            "no_durable_staged_record",
        ),
        ("monitor-1", STAGED_ID, true, true, "proc_already_exists"),
    ] {
        let decision = evaluate_staged_owner_liveness(liveness(
            owner_id, staged_id, present, proc,
        ))
        .expect("liveness decides");
        assert!(!decision.pending_owner, "{reason}");
        assert_eq!(decision.reason.as_deref(), Some(reason));
    }
    let mut request = liveness("monitor-1", STAGED_ID, true, false);
    request.owner_kind = "proc".to_string();
    let decision =
        evaluate_staged_owner_liveness(request).expect("liveness decides");
    assert!(!decision.pending_owner);
    assert_eq!(decision.reason.as_deref(), Some("owner_is_not_a_monitor"));
}

fn self_wait(
    caller_owner_id: &str,
    caller_staged_id: Option<&str>,
    run_staged_id: Option<&str>,
    run_proc_exists: bool,
) -> StagedSelfWaitRequestWire {
    StagedSelfWaitRequestWire {
        schema_version: STAGED_HANDOFF_WIRE_SCHEMA_VERSION,
        caller_owner_kind: "monitor".to_string(),
        caller_owner_id: caller_owner_id.to_string(),
        caller_staged_id: caller_staged_id.map(str::to_string),
        caller_agent_name: Some("agent-1".to_string()),
        run_owner_kind: "monitor".to_string(),
        run_owner_id: "monitor-1".to_string(),
        run_staged_id: run_staged_id.map(str::to_string),
        run_starter_agent_name: Some("agent-1".to_string()),
        run_proc_exists,
    }
}

#[test]
fn caller_cannot_wait_on_its_own_pending_staged_run() {
    let decision = evaluate_staged_self_wait(self_wait(
        "monitor-1",
        Some(STAGED_ID),
        Some(STAGED_ID),
        false,
    ))
    .expect("self wait");
    assert!(decision.is_self_wait);
    assert!(decision.reason.is_none());
}

#[test]
fn self_wait_ignores_agent_name_coincidence() {
    // Same agent name on both sides, but different durable owners: not self.
    let decision = evaluate_staged_self_wait(self_wait(
        "monitor-2",
        Some(STAGED_ID),
        Some(STAGED_ID),
        false,
    ))
    .expect("self wait decides");
    assert!(!decision.is_self_wait);
    assert_eq!(decision.reason.as_deref(), Some("different_owner"));
}

#[test]
fn self_wait_requires_durable_stage_ownership() {
    for (caller, run, proc, reason) in [
        (Some(STAGED_ID), None, false, "run_is_not_staged"),
        (
            Some(STAGED_ID),
            Some(STAGED_ID),
            true,
            "run_already_launched",
        ),
        (None, Some(STAGED_ID), false, "stage_identity_mismatch"),
        (
            Some("bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"),
            Some(STAGED_ID),
            false,
            "stage_identity_mismatch",
        ),
    ] {
        let decision = evaluate_staged_self_wait(self_wait(
            "monitor-1",
            caller,
            run,
            proc,
        ))
        .expect("self wait decides");
        assert!(!decision.is_self_wait, "{reason}");
        assert_eq!(decision.reason.as_deref(), Some(reason));
    }
}

fn recovery_context() -> JsonValue {
    json!({
        "schema_version": 1,
        "staged_id": STAGED_ID,
        "kind": "pipe",
        "origin_agent": "agent-1",
        "origin_artifacts_dir": "/tmp/artifacts/20261029T000000Z",
        "workspace_dir": "/tmp/work",
        "project": "sase",
        "model": "muse-spark",
        "provider": "meta",
        "prompt_ref": "prompt:abc",
        "created_at": "2026-10-28T12:00:00Z"
    })
}

fn recovery_request(
    receipt: &str,
    runner: &str,
    killed: bool,
    mode: &str,
    settlement: &str,
    destination: &str,
) -> JsonValue {
    json!({
        "schema_version": 1,
        "staged_id": STAGED_ID,
        "receipt": receipt,
        "runner": runner,
        "killed_or_discarded": killed,
        "mode": mode,
        "settlement": settlement,
        "destination": destination
    })
}

fn recovery_action(request: JsonValue) -> (String, bool) {
    let decision =
        evaluate_recovery_decision(&request).expect("recovery decides");
    let action = decision
        .get("action")
        .and_then(JsonValue::as_str)
        .expect("action")
        .to_string();
    let already = decision
        .get("already_adopted")
        .and_then(JsonValue::as_bool)
        .expect("already_adopted");
    (action, already)
}

#[test]
fn recovery_context_schema_version_is_one() {
    assert_eq!(RECOVERY_CONTEXT_WIRE_SCHEMA_VERSION, 1);
    assert_eq!(recovery_context_wire_schema_version(), 1);
    assert_eq!(recovery_adoption_lock_filename(), ".sase_handoff.lock");
}

#[test]
fn recovery_context_round_trips() {
    let context = recovery_context();
    assert_eq!(
        validate_recovery_context(&context).expect("context"),
        context
    );
}

#[test]
fn recovery_context_rejects_missing_origin() {
    let mut context = recovery_context();
    context["origin_agent"] = json!("  ");
    let error = validate_recovery_context(&context).expect_err("origin_agent");
    assert!(error.to_string().contains("origin_agent"));

    let mut context = recovery_context();
    context
        .as_object_mut()
        .expect("object")
        .remove("origin_artifacts_dir");
    validate_recovery_context(&context).expect_err("origin dir");
}

#[test]
fn recovery_decision_table() {
    assert_eq!(
        recovery_action(recovery_request(
            "adopted",
            "dead",
            false,
            "automatic",
            "settled",
            "absent"
        )),
        ("adopt".to_string(), true)
    );
    assert_eq!(
        recovery_action(recovery_request(
            "absent",
            "dead",
            false,
            "automatic",
            "settled",
            "absent"
        )),
        ("adopt".to_string(), false)
    );
    assert_eq!(
        recovery_action(recovery_request(
            "absent", "dead", false, "explicit", "settled", "terminal"
        )),
        ("adopt".to_string(), false)
    );
    assert_eq!(
        recovery_action(recovery_request(
            "absent", "dead", false, "explicit", "settled", "pending"
        )),
        ("deliver_only".to_string(), false)
    );
    for receipt in ["malformed", "mismatched"] {
        assert_eq!(
            recovery_action(recovery_request(
                receipt, "dead", false, "explicit", "settled", "absent"
            )),
            ("refuse".to_string(), false)
        );
    }
    assert_eq!(
        recovery_action(recovery_request(
            "absent", "dead", true, "explicit", "settled", "absent"
        )),
        ("refuse".to_string(), false)
    );
    assert_eq!(
        recovery_action(recovery_request(
            "held", "dead", true, "explicit", "settled", "absent"
        )),
        ("refuse".to_string(), false)
    );
    for (runner, mode) in [("alive", "automatic"), ("unknown", "automatic")] {
        assert_eq!(
            recovery_action(recovery_request(
                "absent", runner, false, mode, "settled", "absent"
            )),
            ("hold".to_string(), false)
        );
    }
    assert_eq!(
        recovery_action(recovery_request(
            "absent", "unknown", false, "explicit", "settled", "absent"
        )),
        ("hold".to_string(), false)
    );
    for settlement in ["held", "missing"] {
        assert_eq!(
            recovery_action(recovery_request(
                "absent", "dead", false, "explicit", settlement, "absent"
            )),
            ("hold".to_string(), false)
        );
    }
}

#[test]
fn receipt_transition_is_monotonic() {
    let adopted = json!({
        "staged_id": STAGED_ID,
        "adopted_at": "2026-10-28T12:01:00Z",
        "outcome": "adopted",
        "refs": {}
    });
    let held = json!({
        "staged_id": STAGED_ID,
        "adopted_at": "2026-10-28T12:01:00Z",
        "outcome": "handoff_not_adopted",
        "reason": "commit failed"
    });
    assert!(
        receipt_transition_allowed(&JsonValue::Null, &adopted, STAGED_ID)
            .expect("absent to adopted")
    );
    assert!(
        receipt_transition_allowed(&JsonValue::Null, &held, STAGED_ID)
            .expect("absent to held")
    );
    assert!(receipt_transition_allowed(&held, &adopted, STAGED_ID)
        .expect("held to adopted"));
    assert!(receipt_transition_allowed(&held, &held, STAGED_ID)
        .expect("held to held"));
    assert!(receipt_transition_allowed(&adopted, &adopted, STAGED_ID)
        .expect("adopted replay"));
    assert!(!receipt_transition_allowed(&adopted, &held, STAGED_ID)
        .expect("adopted blocks hold"));
    let mut other = adopted.clone();
    other["staged_id"] = json!("bbbbbbbb-cccc-4ddd-8eee-ffffffffffff");
    receipt_transition_allowed(&JsonValue::Null, &other, STAGED_ID)
        .expect_err("staged mismatch");
}
#[test]
fn automatic_recovery_skips_holds_and_live_pending_delivery() {
    let mut facts = serde_json::json!({
        "schema_version": 1,
        "staged_id": "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        "receipt": "held", "runner": "dead", "killed_or_discarded": false,
        "mode": "automatic", "settlement": "settled", "destination": "absent"
    });
    assert_eq!(
        super::evaluate_recovery_decision(&facts).unwrap()["action"],
        "hold"
    );
    facts["mode"] = serde_json::json!("explicit");
    assert_eq!(
        super::evaluate_recovery_decision(&facts).unwrap()["action"],
        "adopt"
    );
    facts["mode"] = serde_json::json!("automatic");
    facts["receipt"] = serde_json::json!("adopted");
    facts["destination"] = serde_json::json!("pending");
    for runner in ["alive", "unknown"] {
        facts["runner"] = serde_json::json!(runner);
        assert_eq!(
            super::evaluate_recovery_decision(&facts).unwrap()["action"],
            "hold"
        );
    }
    facts["runner"] = serde_json::json!("dead");
    facts["killed_or_discarded"] = serde_json::json!(true);
    assert_eq!(
        super::evaluate_recovery_decision(&facts).unwrap()["action"],
        "refuse"
    );
    facts["killed_or_discarded"] = serde_json::json!(false);
    facts["settlement"] = serde_json::json!("missing");
    assert_eq!(
        super::evaluate_recovery_decision(&facts).unwrap()["action"],
        "adopt"
    );
}

#[test]
fn repaired_recovery_adopts_only_a_matching_held_receipt() {
    // (receipt, runner, killed, settlement, destination) -> (action, already)
    let cases = [
        (
            ("held", "dead", false, "settled", "absent"),
            ("adopt", false),
        ),
        (
            ("held", "dead", false, "settled", "pending"),
            ("deliver_only", false),
        ),
        (
            ("held", "dead", false, "settled", "owned"),
            ("adopt", false),
        ),
        (
            ("held", "dead", false, "settled", "terminal"),
            ("adopt", false),
        ),
        (
            ("absent", "dead", false, "settled", "absent"),
            ("hold", false),
        ),
        (
            ("absent", "dead", false, "settled", "pending"),
            ("hold", false),
        ),
        (
            ("mismatched", "dead", false, "settled", "absent"),
            ("refuse", false),
        ),
        (
            ("malformed", "dead", false, "settled", "absent"),
            ("refuse", false),
        ),
        (
            ("held", "alive", false, "settled", "absent"),
            ("hold", false),
        ),
        (
            ("held", "unknown", false, "settled", "absent"),
            ("hold", false),
        ),
        (
            ("held", "alive", false, "settled", "pending"),
            ("hold", false),
        ),
        (
            ("held", "dead", true, "settled", "absent"),
            ("refuse", false),
        ),
        (("held", "dead", false, "held", "absent"), ("hold", false)),
        (
            ("held", "dead", false, "missing", "absent"),
            ("hold", false),
        ),
        // A matching success already owns the stage, whoever recorded it.
        (
            ("adopted", "alive", false, "missing", "owned"),
            ("adopt", true),
        ),
        (
            ("adopted", "dead", true, "settled", "absent"),
            ("adopt", true),
        ),
        (
            ("adopted", "dead", false, "settled", "pending"),
            ("adopt", true),
        ),
        // Its pending delivery still needs a proven-dead runner.
        (
            ("adopted", "alive", false, "settled", "pending"),
            ("hold", true),
        ),
        (
            ("adopted", "unknown", false, "settled", "pending"),
            ("hold", true),
        ),
        (
            ("adopted", "dead", true, "settled", "pending"),
            ("refuse", true),
        ),
    ];
    for ((receipt, runner, killed, settlement, destination), expected) in cases
    {
        let (action, already) = recovery_action(recovery_request(
            receipt,
            runner,
            killed,
            "repaired",
            settlement,
            destination,
        ));
        assert_eq!(
            (action.as_str(), already),
            expected,
            "{receipt} {runner} killed={killed} {settlement} {destination}"
        );
    }
}

fn readopted_request() -> ReadoptedMonitorRequestWire {
    use super::{
        StagedHandoffReceiptWire, StagedHandoffWire, SuccessorWorkspaceWire,
    };
    use std::collections::BTreeMap;

    let mut payload = BTreeMap::new();
    payload.insert("monitor_id".to_string(), json!("qvdaxehx0rj2"));
    payload.insert(
        "member_artifacts_dir".to_string(),
        json!("/tmp/artifacts/20261220183134"),
    );
    let mut starter = serde_json::Map::new();
    starter.insert(
        "artifacts_dir".to_string(),
        json!("/tmp/artifacts/20261220171046"),
    );
    starter.insert("agent_id".to_string(), json!("sase-21s.3--1"));
    payload.insert("starter".to_string(), json!(starter));
    // The staged record also carries the launch payload's monitor_id at the
    // top level; the outer handoff payload preserves it.
    let stage = StagedHandoffWire {
        schema_version: 1,
        staged_id: STAGED_ID.to_string(),
        kind: super::StagedHandoffKindWire::Monitor,
        created_at: "2026-12-20T17:10:00Z".to_string(),
        payload: payload
            .into_iter()
            .collect::<serde_json::Map<String, JsonValue>>(),
        successor_workspace: SuccessorWorkspaceWire::Inherit,
        carry_allowed: true,
        dirty_obligations_at_stage: vec![],
    };
    let mut refs = serde_json::Map::new();
    refs.insert("staged_id".to_string(), json!(STAGED_ID));
    refs.insert("monitor_id".to_string(), json!("qvdaxehx0rj2"));
    refs.insert(
        "member_artifacts_dir".to_string(),
        json!("/tmp/artifacts/20261220183134"),
    );
    let receipt = StagedHandoffReceiptWire {
        staged_id: STAGED_ID.to_string(),
        adopted_at: "2026-12-20T18:31:34Z".to_string(),
        outcome: "adopted".to_string(),
        reason: None,
        refs,
    };
    ReadoptedMonitorRequestWire {
        schema_version: 1,
        starter_name: "sase-21s.3--1".to_string(),
        starter_timestamp: "20261220171046".to_string(),
        starter_project: "sase".to_string(),
        starter_session: "sase-21s.3".to_string(),
        starter_artifact_dir: "/tmp/artifacts/20261220171046".to_string(),
        starter_parent_timestamp: Some("20261220170000".to_string()),
        starter_finished_at: Some(1797787800.0),
        starter_outcome: "failed".to_string(),
        starter_has_done_marker: true,
        starter_turn_kind: None,
        starter_remote: false,
        stage_record: stage,
        receipt,
        response_present: true,
        response_partial: false,
        monitor_id: "qvdaxehx0rj2".to_string(),
        monitor_artifact_dir: "/tmp/artifacts/20261220183134".to_string(),
        monitor_parent_timestamp: "20261220171046".to_string(),
        monitor_project: "sase".to_string(),
        monitor_session: "sase-21s.3".to_string(),
        monitor_has_done_marker: true,
        monitor_state: "completed".to_string(),
        monitor_settled: true,
        monitor_exit_code: Some(0),
        monitor_next_action: None,
        monitor_completion_ref: None,
        monitor_followup_outcome: None,
        monitor_followup_agent: None,
        monitor_followup_error: None,
        monitor_remote: false,
    }
}

#[test]
fn readopted_monitor_happy_path_supersedes() {
    let decision = evaluate_readopted_monitor_supersession(readopted_request())
        .expect("valid readopted proof must decide");
    assert!(decision.supersede_starter);
    assert_eq!(decision.reason, "readopted_monitor_completed");
}

type ReadoptedMutation =
    (&'static str, Box<dyn Fn(&mut ReadoptedMonitorRequestWire)>);

#[test]
fn readopted_monitor_decision_table_fails_closed() {
    // Each mutation removes one required proof; none may release the session.
    let cases: Vec<ReadoptedMutation> = vec![
        (
            "starter_has_no_done_marker",
            Box::new(|request| {
                request.starter_has_done_marker = false;
            }),
        ),
        (
            "starter_outcome_not_failed",
            Box::new(|request| {
                request.starter_outcome = "completed".to_string();
            }),
        ),
        (
            "starter_is_not_an_agent_turn",
            Box::new(|request| {
                request.starter_turn_kind = Some("monitor".to_string());
            }),
        ),
        (
            "starter_finished_at_missing",
            Box::new(|request| {
                request.starter_finished_at = None;
            }),
        ),
        (
            "monitor_has_no_done_marker",
            Box::new(|request| {
                request.monitor_has_done_marker = false;
            }),
        ),
        (
            "monitor_not_parented_to_starter",
            Box::new(|request| {
                request.monitor_parent_timestamp = "20261220170000".to_string();
            }),
        ),
        (
            "session_mismatch",
            Box::new(|request| {
                request.monitor_session = "other".to_string();
            }),
        ),
        (
            "project_mismatch",
            Box::new(|request| {
                request.monitor_project = "other".to_string();
            }),
        ),
        (
            "monitor_state_not_completed",
            Box::new(|request| {
                request.monitor_state = "failed".to_string();
            }),
        ),
        (
            "monitor_not_settled",
            Box::new(|request| {
                request.monitor_settled = false;
            }),
        ),
        (
            "monitor_exit_not_zero",
            Box::new(|request| {
                request.monitor_exit_code = Some(1);
            }),
        ),
        (
            "monitor_next_action_owed",
            Box::new(|request| {
                request.monitor_next_action = Some("retry".to_string());
            }),
        ),
        (
            "monitor_completion_owed",
            Box::new(|request| {
                request.monitor_completion_ref = Some("ref".to_string());
            }),
        ),
        (
            "monitor_followup_present",
            Box::new(|request| {
                request.monitor_followup_outcome = Some("launched".to_string());
            }),
        ),
        (
            "monitor_followup_agent_present",
            Box::new(|request| {
                request.monitor_followup_agent =
                    Some("sase-21s.3--2".to_string());
            }),
        ),
        (
            "monitor_followup_error_present",
            Box::new(|request| {
                request.monitor_followup_error = Some("boom".to_string());
            }),
        ),
        (
            "receipt_not_adopted",
            Box::new(|request| {
                request.receipt.outcome = "handoff_not_adopted".to_string();
                request.receipt.reason = Some("commit failed".to_string());
            }),
        ),
        (
            "receipt_refs_monitor_mismatch",
            Box::new(|request| {
                request
                    .receipt
                    .refs
                    .insert("monitor_id".to_string(), json!("other"));
            }),
        ),
        (
            "receipt_refs_member_dir_mismatch",
            Box::new(|request| {
                request.receipt.refs.insert(
                    "member_artifacts_dir".to_string(),
                    json!("/tmp/other"),
                );
            }),
        ),
        (
            "stage_payload_monitor_mismatch",
            Box::new(|request| {
                request
                    .stage_record
                    .payload
                    .insert("monitor_id".to_string(), json!("other"));
            }),
        ),
        (
            "stage_does_not_predate_failure",
            Box::new(|request| {
                request.stage_record.created_at =
                    "2026-12-20T19:00:00Z".to_string();
            }),
        ),
        (
            "adoption_does_not_follow_failure",
            Box::new(|request| {
                request.receipt.adopted_at = "2026-12-20T17:00:00Z".to_string();
            }),
        ),
        (
            "stage_response_missing",
            Box::new(|request| {
                request.response_present = false;
            }),
        ),
        (
            "stage_response_partial",
            Box::new(|request| {
                request.response_partial = true;
            }),
        ),
    ];
    for (expected_reason, mutate) in cases {
        let mut request = readopted_request();
        mutate(&mut request);
        let decision = evaluate_readopted_monitor_supersession(request)
            .unwrap_or_else(|error| {
                panic!("{expected_reason} must fail closed, not error: {error}")
            });
        assert!(
            !decision.supersede_starter,
            "{expected_reason} must not supersede"
        );
        assert_eq!(decision.reason, expected_reason);
    }
    // Terminal monitor states other than completed never supersede.
    for state in ["failed", "timeout", "lost", "stopped"] {
        let mut request = readopted_request();
        request.monitor_state = state.to_string();
        let decision = evaluate_readopted_monitor_supersession(request)
            .expect("terminal state must decide");
        assert!(!decision.supersede_starter, "{state} must not supersede");
    }
    // A held receipt never authorizes, even with otherwise valid proof.
    let mut held = readopted_request();
    held.receipt.outcome = "handoff_not_adopted".to_string();
    held.receipt.reason = Some("commit failed".to_string());
    let decision = evaluate_readopted_monitor_supersession(held)
        .expect("held receipt must decide");
    assert!(!decision.supersede_starter);
    // A non-monitor stage kind fails closed through the existing record
    // contract (gate payload validation rejects the monitor payload).
    let mut wrong_kind = readopted_request();
    wrong_kind.stage_record.kind = super::StagedHandoffKindWire::Gate;
    evaluate_readopted_monitor_supersession(wrong_kind)
        .expect_err("wrong stage kind must not validate");
}
