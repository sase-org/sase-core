use super::*;
use crate::agent_scan::wire::{
    AgentArtifactRecordShapeWire, AgentMetaWire, AgentSessionTurnGateWire,
    AgentSessionTurnMonitorWire, AgentSessionTurnWire, DoneMarkerWire,
    GateExecutionFailureWire,
};
use crate::host_liveness::{HostProcessObservation, RecordIdentityMatch};
use serde_json::json;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(label: &str) -> std::path::PathBuf {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "sase-host-completion-gate-{label}-{nonce}-{}",
        std::process::id()
    ))
}

fn base_record(path: &Path, timestamp: &str) -> AgentArtifactRecordWire {
    AgentArtifactRecordWire {
        project_name: "fixture".into(),
        project_dir: "/fixture".into(),
        project_file: "/fixture/project.yml".into(),
        workflow_dir_name: "agent".into(),
        artifact_dir: path.to_string_lossy().into_owned(),
        timestamp: timestamp.into(),
        agent_meta: Some(AgentMetaWire {
            name: Some("worker".into()),
            ..Default::default()
        }),
        done: None,
        running: None,
        waiting: None,
        pending_question: None,
        workflow_state: None,
        plan_path: None,
        prompt_steps: Vec::new(),
        raw_prompt_snippet: None,
        used_macros: Vec::new(),
        has_done_marker: false,
        record_shape: AgentArtifactRecordShapeWire::Full,
    }
}

fn gate_turn(
    state: &str,
    kind: Option<&str>,
    stop_status: Option<&str>,
) -> AgentSessionTurnWire {
    AgentSessionTurnWire {
        kind: "gate".to_string(),
        id: Some("gate-1".to_string()),
        state: Some(state.to_string()),
        stop_status: stop_status.map(str::to_string),
        gate: Some(AgentSessionTurnGateWire {
            kind: kind.map(str::to_string),
            notification_id: Some("notif-1".to_string()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn write_meta(path: &Path, value: serde_json::Value) {
    fs::create_dir_all(path).unwrap();
    fs::write(
        path.join("agent_meta.json"),
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap();
}

#[allow(clippy::too_many_arguments)]
fn gate_record_with_done(
    path: &Path,
    timestamp: &str,
    mut turn: AgentSessionTurnWire,
    followup_outcome: Option<&str>,
    followup_agent: Option<&str>,
    followup_error: Option<&str>,
    attempt_stage: Option<&str>,
    failure: bool,
    next_action: Option<&str>,
    selected_ids: Option<Vec<&str>>,
) -> AgentArtifactRecordWire {
    turn.followup_outcome = followup_outcome.map(str::to_string);
    turn.followup_agent = followup_agent.map(str::to_string);
    turn.followup_error = followup_error.map(str::to_string);
    turn.followup_attempt_stage = attempt_stage.map(str::to_string);
    turn.next_action = next_action.map(str::to_string);
    if failure {
        turn.gate = turn.gate.map(|mut gate| {
            gate.failure = Some(GateExecutionFailureWire {
                stage: Some("settle".to_string()),
                ..Default::default()
            });
            gate
        });
    }
    if let Some(ids) = selected_ids {
        write_meta(
            path,
            json!({
                "gate_selected_option_ids": ids,
                "gate_id": "gate-1",
                "gate_notification_id": "notif-1",
            }),
        );
    } else {
        fs::create_dir_all(path).unwrap();
    }
    let mut record = base_record(path, timestamp);
    record.agent_meta.as_mut().unwrap().agent_session_turn = Some(turn.clone());
    record.done = Some(DoneMarkerWire {
        outcome: Some("gated".into()),
        status_label: turn.stop_status.clone(),
        agent_session_turn: Some(turn),
        ..Default::default()
    });
    record.has_done_marker = true;
    record
}

fn assert_pending_cleared(verdict: &HostCompletionWire) {
    assert_eq!(verdict.pending_gate_id, None);
    assert_eq!(verdict.pending_notification_id, None);
    assert_eq!(verdict.pending_gate_kind, None);
}

#[test]
fn pending_gate_reports_kind_and_identity() {
    let path = temp_dir("pending-kind");
    fs::create_dir_all(&path).unwrap();
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn =
        Some(gate_turn("pending", Some("plan"), None));
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::NeedsYou);
    assert_eq!(verdict.pending_gate_id.as_deref(), Some("gate-1"));
    assert_eq!(verdict.pending_notification_id.as_deref(), Some("notif-1"));
    assert_eq!(verdict.pending_gate_kind.as_deref(), Some("plan"));
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn seeded_approval_label_while_pending_stays_needs_you() {
    let path = temp_dir("pending-seeded");
    fs::create_dir_all(&path).unwrap();
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn =
        Some(gate_turn("pending", Some("plan"), Some("TALE APPROVED")));
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::NeedsYou);
    assert_eq!(verdict.pending_gate_kind.as_deref(), Some("plan"));
    assert!(!verdict.waiting);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn settling_with_execution_failure_stays_needs_you() {
    let path = temp_dir("settling-failure");
    fs::create_dir_all(&path).unwrap();
    let mut turn = gate_turn("settling", Some("plan"), None);
    turn.gate = turn.gate.map(|mut gate| {
        gate.failure = Some(GateExecutionFailureWire {
            stage: Some("settle".to_string()),
            ..Default::default()
        });
        gate
    });
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn = Some(turn);
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::NeedsYou);
    assert_eq!(verdict.pending_gate_kind.as_deref(), Some("plan"));
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn settling_without_failure_is_running() {
    let path = temp_dir("settling-running");
    fs::create_dir_all(&path).unwrap();
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn =
        Some(gate_turn("settling", Some("plan"), None));
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Running);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn stale_markers_do_not_override_known_waiting() {
    let path = temp_dir("stale-markers");
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join(".sase_gate_pending"), "pending").unwrap();
    write_meta(
        &path,
        json!({"gate_id": "stale-gate", "gate_notification_id": "stale-notif"}),
    );
    let turn = gate_turn("answered", Some("plan"), Some("TALE APPROVED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        Some("launched"),
        Some("coder--1"),
        None,
        None,
        false,
        None,
        Some(vec!["approve", "commit"]),
    );
    // Keep the stale on-disk marker; the known launched handoff still wins.
    fs::write(path.join(".sase_gate_pending"), "pending").unwrap();
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn terminal_failure_overrides_approval_label() {
    let path = temp_dir("failure-over-approval");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("failed", Some("plan"), Some("TALE APPROVED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Failed);
    assert_eq!(verdict.outcome.as_deref(), Some("failed"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn failed_gate_with_recovery_launch_waits() {
    let path = temp_dir("failed-recovery");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("failed", Some("plan"), Some("PLAN FAILED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        Some("launched"),
        Some("coder--1"),
        None,
        None,
        false,
        None,
        None,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn stopped_gate_normalizes_to_cancelled() {
    let path = temp_dir("stopped-cancelled");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("stopped", Some("plan"), None);
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Failed);
    assert_eq!(verdict.outcome.as_deref(), Some("cancelled"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn answered_approval_without_launch_waits() {
    let path = temp_dir("answered-approval");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("answered", Some("plan"), Some("TALE APPROVED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        Some(vec!["approve", "commit"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn approve_commit_both_orders_wait() {
    for ids in [vec!["approve", "commit"], vec!["commit", "approve"]] {
        let path = temp_dir("approve-commit-order");
        fs::create_dir_all(&path).unwrap();
        let turn = gate_turn("answered", Some("plan"), Some("TALE APPROVED"));
        let record = gate_record_with_done(
            &path,
            "20261216120000",
            turn,
            None,
            None,
            None,
            None,
            false,
            None,
            Some(ids),
        );
        let verdict = host_completion_verdict(&[record]);
        assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
        assert!(verdict.waiting, "ids order should not matter");
        let _ = fs::remove_dir_all(&path);
    }
}

#[test]
fn rejected_plan_fails_with_plan_rejected() {
    let path = temp_dir("rejected");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("answered", Some("plan"), Some("PLAN REJECTED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        Some(vec!["reject"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Failed);
    assert_eq!(verdict.outcome.as_deref(), Some("plan_rejected"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn commit_only_plan_is_unknown_plan_committed() {
    let path = temp_dir("commit-only");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("answered", Some("plan"), Some("PLAN COMMITTED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        Some(vec!["commit"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(!verdict.waiting);
    assert_eq!(verdict.outcome.as_deref(), Some("plan_committed"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn custom_gate_named_reject_does_not_reject_plan() {
    let path = temp_dir("custom-reject");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("answered", Some("custom"), Some("ANSWERED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        Some(vec!["reject"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert_eq!(verdict.outcome.as_deref(), Some("gate_answered"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn suppressed_followup_is_unknown_gate_answered() {
    let path = temp_dir("suppressed");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("answered", Some("plan"), Some("TALE APPROVED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        Some("suppressed"),
        None,
        None,
        None,
        false,
        None,
        Some(vec!["approve", "commit"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(!verdict.waiting);
    assert_eq!(verdict.outcome.as_deref(), Some("gate_answered"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn degraded_launch_waits_for_successor() {
    let path = temp_dir("degraded");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("answered", Some("plan"), Some("TALE APPROVED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        Some("launched-degraded"),
        Some("coder--1"),
        None,
        None,
        false,
        None,
        Some(vec!["approve"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn not_launchable_is_failed_followup() {
    let path = temp_dir("not-launchable");
    fs::create_dir_all(&path).unwrap();
    let turn = gate_turn("answered", Some("plan"), Some("TALE APPROVED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        Some("not-launchable"),
        None,
        None,
        None,
        false,
        None,
        Some(vec!["approve"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Failed);
    assert_eq!(verdict.outcome.as_deref(), Some("followup_failed"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn mismatched_gate_identity_is_unknown_without_ids() {
    let path = temp_dir("mismatched");
    fs::create_dir_all(&path).unwrap();
    let mut meta_turn =
        gate_turn("answered", Some("plan"), Some("TALE APPROVED"));
    meta_turn.id = Some("gate-1".to_string());
    let mut done_turn =
        gate_turn("answered", Some("plan"), Some("TALE APPROVED"));
    done_turn.id = Some("gate-2".to_string());
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn = Some(meta_turn);
    record.done = Some(DoneMarkerWire {
        outcome: Some("gated".into()),
        agent_session_turn: Some(done_turn),
        ..Default::default()
    });
    record.has_done_marker = true;
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn metadata_and_done_must_describe_the_same_gate_state_and_kind() {
    let path = temp_dir("conflicting-member");
    fs::create_dir_all(&path).unwrap();
    let mut meta_turn = gate_turn("pending", Some("plan"), None);
    let mut done_turn =
        gate_turn("answered", Some("custom"), Some("PLAN REJECTED"));
    meta_turn.id = Some("gate-1".to_string());
    done_turn.id = Some("gate-1".to_string());
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn = Some(meta_turn);
    record.done = Some(DoneMarkerWire {
        outcome: Some("gated".into()),
        status_label: Some("PLAN REJECTED".into()),
        agent_session_turn: Some(done_turn),
        ..Default::default()
    });
    record.has_done_marker = true;

    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(!verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn settling_metadata_can_precede_the_terminal_done_marker() {
    let path = temp_dir("settling-done-order");
    let meta_turn = gate_turn("settling", Some("plan"), None);
    let done_turn = gate_turn("answered", Some("plan"), Some("TALE APPROVED"));
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn = Some(meta_turn);
    record.done = Some(DoneMarkerWire {
        outcome: Some("gated".into()),
        agent_session_turn: Some(done_turn),
        ..Default::default()
    });
    record.has_done_marker = true;

    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Running);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn metadata_projection_can_update_a_plan_failure_after_done() {
    let path = temp_dir("plan-failure-projection");
    fs::create_dir_all(&path).unwrap();
    let mut meta_turn =
        gate_turn("answered", Some("plan"), Some("PLAN FAILED"));
    meta_turn.followup_outcome = Some("failed".to_string());
    meta_turn.followup_error = Some("launch failed".to_string());
    let done_turn = gate_turn("answered", Some("plan"), Some("PLAN APPROVED"));
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn = Some(meta_turn);
    record.done = Some(DoneMarkerWire {
        outcome: Some("gated".into()),
        status_label: Some("PLAN APPROVED".into()),
        agent_session_turn: Some(done_turn),
        ..Default::default()
    });
    record.has_done_marker = true;

    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Failed);
    assert_eq!(verdict.outcome.as_deref(), Some("followup_failed"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn malformed_or_conflicting_selection_sets_do_not_prove_a_verdict() {
    let path = temp_dir("malformed-selection");
    let turn = gate_turn("answered", Some("plan"), Some("PLAN REJECTED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
    );
    write_meta(&path, json!({"gate_selected_option_ids": ["reject", null]}));
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(!verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);

    let path = temp_dir("conflicting-selection");
    let turn = gate_turn("answered", Some("plan"), Some("PLAN REJECTED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        Some(vec!["reject"]),
    );
    fs::write(
        path.join("done.json"),
        json!({"gate_selected_option_ids": ["approve"]}).to_string(),
    )
    .unwrap();
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(!verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn plan_labels_are_scoped_and_selection_matches_are_exact() {
    let path = temp_dir("custom-plan-failure-label");
    let turn = gate_turn("answered", Some("custom"), Some("PLAN FAILED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        None,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert_eq!(verdict.outcome.as_deref(), Some("gate_answered"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);

    let path = temp_dir("commit-subset");
    let turn = gate_turn("answered", Some("plan"), Some("PLAN COMMITTED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        Some(vec!["commit", "other"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert_ne!(verdict.outcome.as_deref(), Some("plan_committed"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);

    let path = temp_dir("approval-reject-conflict");
    let turn = gate_turn("answered", Some("plan"), Some("PLAN APPROVED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        Some(vec!["reject"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(!verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);

    let path = temp_dir("epic-commit-only");
    let turn = gate_turn("answered", Some("epic_plan"), Some("PLAN COMMITTED"));
    let record = gate_record_with_done(
        &path,
        "20261216120000",
        turn,
        None,
        None,
        None,
        None,
        false,
        None,
        Some(vec!["commit"]),
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert_ne!(verdict.outcome.as_deref(), Some("plan_committed"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn standalone_pending_question_reports_question_kind() {
    let path = temp_dir("question-kind");
    fs::create_dir_all(&path).unwrap();
    let mut record = base_record(&path, "20261216120000");
    record.pending_question = Some(Default::default());
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::NeedsYou);
    assert_eq!(verdict.pending_gate_kind.as_deref(), Some("question"));
    assert_eq!(verdict.pending_gate_id, None);
    assert_eq!(verdict.pending_notification_id, None);
    let _ = fs::remove_dir_all(&path);
}

#[allow(clippy::too_many_arguments)]
fn monitor_record(
    path: &Path,
    timestamp: &str,
    state: &str,
    stop_status: Option<&str>,
    done_outcome: Option<&str>,
    followup_outcome: Option<&str>,
    followup_agent: Option<&str>,
    followup_error: Option<&str>,
    supervisor: bool,
) -> AgentArtifactRecordWire {
    fs::create_dir_all(path).unwrap();
    let mut turn = AgentSessionTurnWire {
        kind: "monitor".to_string(),
        id: Some("mon-1".to_string()),
        state: Some(state.to_string()),
        stop_status: stop_status.map(str::to_string),
        followup_outcome: followup_outcome.map(str::to_string),
        followup_agent: followup_agent.map(str::to_string),
        followup_error: followup_error.map(str::to_string),
        monitor: Some(AgentSessionTurnMonitorWire {
            supervisor_identity: supervisor.then(|| "sup:1".to_string()),
            pgid: supervisor.then_some(1234),
            ..Default::default()
        }),
        ..Default::default()
    };
    let _ = &mut turn;
    let mut record = base_record(path, timestamp);
    record.agent_meta.as_mut().unwrap().agent_session_turn = Some(turn.clone());
    if let Some(outcome) = done_outcome {
        record.done = Some(DoneMarkerWire {
            outcome: Some(outcome.to_string()),
            status_label: stop_status.map(str::to_string),
            agent_session_turn: Some(turn),
            ..Default::default()
        });
        record.has_done_marker = true;
    }
    record
}

#[test]
fn staged_monitor_without_done_waits() {
    let path = temp_dir("mon-staged");
    let record = monitor_record(
        &path,
        "20261216120000",
        "staged",
        None,
        None,
        None,
        None,
        None,
        false,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn held_monitor_without_done_is_unknown() {
    let path = temp_dir("mon-held");
    let record = monitor_record(
        &path,
        "20261216120000",
        "held",
        None,
        None,
        None,
        None,
        None,
        false,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(!verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn running_monitor_without_supervisor_waits() {
    let path = temp_dir("mon-pre-pid");
    let record = monitor_record(
        &path,
        "20261216120000",
        "running",
        None,
        None,
        None,
        None,
        None,
        false,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn running_monitor_without_optional_identity_uses_owner_evidence() {
    let mut record = monitor_record(
        &temp_dir("mon-live-owner"),
        "20261216120000",
        "running",
        None,
        None,
        None,
        None,
        None,
        false,
    );
    record.agent_meta.as_mut().unwrap().pid = Some(4242);
    let live = host_completion_verdict_with_probes(
        std::slice::from_ref(&record),
        &|_| HostProcessObservation::LiveAgent,
        &|_: &AgentArtifactRecordWire, _: i64| RecordIdentityMatch::Matches,
    );
    assert_eq!(live.verdict, HostCompletionVerdictWire::Running);
    assert!(!live.waiting);

    for identity in
        [RecordIdentityMatch::Matches, RecordIdentityMatch::Mismatch]
    {
        let dead = host_completion_verdict_with_probes(
            std::slice::from_ref(&record),
            &|_| HostProcessObservation::Missing,
            &move |_: &AgentArtifactRecordWire, _: i64| identity,
        );
        assert_eq!(dead.verdict, HostCompletionVerdictWire::Unknown);
        assert!(!dead.waiting);
        assert_pending_cleared(&dead);
    }
    let mismatched = host_completion_verdict_with_probes(
        &[record],
        &|_| HostProcessObservation::LiveAgent,
        &|_: &AgentArtifactRecordWire, _: i64| RecordIdentityMatch::Mismatch,
    );
    assert_eq!(mismatched.verdict, HostCompletionVerdictWire::Unknown);
    assert!(!mismatched.waiting);
}

#[test]
fn failed_monitor_with_epic_created_label_still_fails() {
    let path = temp_dir("mon-failed-label");
    let record = monitor_record(
        &path,
        "20261216120000",
        "failed",
        Some("EPIC CREATED"),
        Some("monitored"),
        None,
        None,
        None,
        false,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Failed);
    assert_eq!(verdict.outcome.as_deref(), Some("failed"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn completed_monitor_with_epic_created_waits() {
    let path = temp_dir("mon-epic-created");
    let record = monitor_record(
        &path,
        "20261216120000",
        "completed",
        Some("EPIC CREATED"),
        Some("monitored"),
        None,
        None,
        None,
        true,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(verdict.waiting);
    assert_eq!(verdict.outcome.as_deref(), Some("monitored"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn failed_monitor_with_recovery_launch_waits() {
    let path = temp_dir("mon-recovery");
    let record = monitor_record(
        &path,
        "20261216120000",
        "failed",
        Some("EPIC CREATED"),
        Some("monitored"),
        Some("launched"),
        Some("coder--1"),
        None,
        true,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(verdict.waiting);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn prepared_monitor_bypasses_terminal_rules() {
    let path = temp_dir("mon-prepared");
    fs::create_dir_all(&path).unwrap();
    let mut turn = AgentSessionTurnWire {
        kind: "monitor".to_string(),
        id: Some("mon-1".to_string()),
        state: Some("completed".to_string()),
        stop_status: Some("EPIC CREATED".to_string()),
        completion_ref: Some("intent-1".to_string()),
        monitor: Some(AgentSessionTurnMonitorWire {
            supervisor_identity: Some("sup:1".to_string()),
            pgid: Some(1234),
            ..Default::default()
        }),
        ..Default::default()
    };
    let _ = &mut turn;
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn = Some(turn.clone());
    record.done = Some(DoneMarkerWire {
        outcome: Some("monitored".to_string()),
        status_label: Some("EPIC CREATED".to_string()),
        agent_session_turn: Some(turn),
        ..Default::default()
    });
    record.has_done_marker = true;
    let verdict = host_completion_verdict(&[record]);
    // Prepared completion never promotes and never claims fresh waiting.
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
    assert!(!verdict.waiting);
    assert_eq!(verdict.outcome.as_deref(), Some("monitored"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn failed_followup_on_completed_monitor_fails() {
    let path = temp_dir("mon-followup-failed");
    let record = monitor_record(
        &path,
        "20261216120000",
        "completed",
        Some("EPIC CREATED"),
        Some("monitored"),
        Some("failed"),
        None,
        Some("launch exploded"),
        true,
    );
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Failed);
    assert_eq!(verdict.outcome.as_deref(), Some("followup_failed"));
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn non_needs_you_clears_all_pending_fields() {
    let path = temp_dir("pending-cleared");
    fs::create_dir_all(&path).unwrap();
    // Settling without failure is Running: pending fields must be empty.
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn =
        Some(gate_turn("settling", Some("epic_plan"), None));
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::Running);
    assert_pending_cleared(&verdict);
    let _ = fs::remove_dir_all(&path);
}

#[test]
fn epic_plan_kind_reported_for_needs_you() {
    let path = temp_dir("epic-kind");
    fs::create_dir_all(&path).unwrap();
    let mut record = base_record(&path, "20261216120000");
    record.agent_meta.as_mut().unwrap().agent_session_turn =
        Some(gate_turn("pending", Some("epic_plan"), None));
    let verdict = host_completion_verdict(&[record]);
    assert_eq!(verdict.verdict, HostCompletionVerdictWire::NeedsYou);
    assert_eq!(verdict.pending_gate_kind.as_deref(), Some("epic_plan"));
    let _ = fs::remove_dir_all(&path);
}
