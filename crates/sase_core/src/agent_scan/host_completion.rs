//! Stable host-owned completion verdicts for named agent sessions.
//!
//! The caller supplies the artifact records for one named session. A session
//! can contain ordinary turns (`<name>`, `<name>--1`, …) and staged monitor or
//! gate successors. The newest record by artifact timestamp owns the verdict;
//! an earlier `monitored`/`gated` turn never hides a later settled successor.

use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::host_liveness::{
    verified_owner_is_live, FilesystemRecordIdentityProbe, HostProcessProbe,
    ProcHostProcessProbe, RecordIdentityProbe,
};

use super::wire::AgentArtifactRecordWire;

/// A plugin-readable result of inspecting the latest turn in an agent session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HostCompletionWire {
    pub verdict: HostCompletionVerdictWire,
    #[serde(default)]
    pub waiting: bool,
    pub outcome: Option<String>,
    pub finalizer_status: Option<String>,
    pub commits: Vec<String>,
    pub artifacts: Vec<String>,
    pub host: Option<String>,
    pub model: Option<String>,
    pub launched_at: Option<String>,
    pub ended_at: Option<f64>,
    pub latest_turn: Option<String>,
    #[serde(default)]
    pub pending_gate_id: Option<String>,
    #[serde(default)]
    pub pending_notification_id: Option<String>,
    #[serde(default)]
    pub pending_gate_kind: Option<String>,
}

/// The completion buckets shared by plugins and host frontends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostCompletionVerdictWire {
    Running,
    NeedsYou,
    Settled,
    FinalizerFailed,
    Failed,
    Unknown,
}

impl HostCompletionWire {
    fn unknown() -> Self {
        Self {
            verdict: HostCompletionVerdictWire::Unknown,
            waiting: false,
            outcome: None,
            finalizer_status: None,
            commits: Vec::new(),
            artifacts: Vec::new(),
            host: None,
            model: None,
            launched_at: None,
            ended_at: None,
            latest_turn: None,
            pending_gate_id: None,
            pending_notification_id: None,
            pending_gate_kind: None,
        }
    }
}

/// Compute one completion verdict from the artifact records for a session.
///
/// The input must include the session root and its recorded staged successors.
/// Records are selected by their artifact timestamp, which preserves the
/// actual continuation order for plan-chain names, monitor turns and gate
/// turns. Any missing or unreadable latest record evidence degrades to
/// `unknown`; callers should never infer success from absent host records.
pub fn host_completion_verdict(
    records: &[AgentArtifactRecordWire],
) -> HostCompletionWire {
    host_completion_verdict_with_probes(
        records,
        &ProcHostProcessProbe,
        &FilesystemRecordIdentityProbe::default(),
    )
}

/// Same verdict as [`host_completion_verdict`], with injectable process and
/// identity observations so tests never depend on host PIDs.
pub fn host_completion_verdict_with_probes(
    records: &[AgentArtifactRecordWire],
    process: &dyn HostProcessProbe,
    identity: &dyn RecordIdentityProbe,
) -> HostCompletionWire {
    let Some(latest) = records.iter().max_by(|left, right| {
        left.timestamp
            .cmp(&right.timestamp)
            .then_with(|| left.artifact_dir.cmp(&right.artifact_dir))
    }) else {
        return HostCompletionWire::unknown();
    };

    let mut result = HostCompletionWire {
        verdict: HostCompletionVerdictWire::Unknown,
        waiting: false,
        outcome: latest.done.as_ref().and_then(|done| done.outcome.clone()),
        finalizer_status: latest
            .agent_meta
            .as_ref()
            .and_then(|meta| meta.finalizer_status.as_ref())
            .and_then(|status| status.status.clone()),
        commits: latest
            .agent_meta
            .as_ref()
            .and_then(|meta| meta.commit_result.clone())
            .into_iter()
            .collect(),
        artifacts: artifact_paths(latest),
        host: latest
            .agent_meta
            .as_ref()
            .and_then(|meta| meta.source_machine.clone())
            .or_else(|| {
                latest
                    .done
                    .as_ref()
                    .and_then(|done| done.source_machine.clone())
            }),
        model: latest
            .done
            .as_ref()
            .and_then(|done| done.model.clone())
            .or_else(|| {
                latest
                    .agent_meta
                    .as_ref()
                    .and_then(|meta| meta.model.clone())
            }),
        launched_at: nonempty(&latest.timestamp),
        ended_at: latest.done.as_ref().and_then(|done| done.finished_at),
        latest_turn: latest
            .agent_meta
            .as_ref()
            .and_then(|meta| meta.name.clone())
            .or_else(|| nonempty(&latest.workflow_dir_name)),
        pending_gate_id: None,
        pending_notification_id: None,
        pending_gate_kind: None,
    };

    if !latest.record_shape.is_full()
        || latest.timestamp.is_empty()
        || latest.agent_meta.is_none()
    {
        return result;
    }

    // Actual gate turns with a known state classify before the legacy
    // pending check. Residual markers must never override a known settled
    // member. Contradictory evidence degrades to unknown without identity.
    match classify_known_gate_turn(latest) {
        GateClassification::Contradictory => return result,
        GateClassification::Decided(decision) => {
            apply_gate_decision(&mut result, latest, decision);
            return result;
        }
        GateClassification::NoGate => {}
    }

    match pending_gate(latest) {
        Ok(true) => {
            result.verdict = HostCompletionVerdictWire::NeedsYou;
            let (gate_id, notification_id) = pending_gate_identity(latest);
            let has_identity = gate_id.is_some();
            result.pending_gate_id = gate_id;
            result.pending_notification_id = notification_id;
            result.pending_gate_kind =
                pending_kind_for_legacy_gate(latest, has_identity);
            return result;
        }
        Err(()) => return result,
        Ok(false) => {}
    }
    if latest.pending_question.is_some() {
        result.verdict = HostCompletionVerdictWire::NeedsYou;
        let (gate_id, notification_id) = pending_gate_identity(latest);
        result.pending_gate_id = gate_id;
        result.pending_notification_id = notification_id;
        // Standalone questions carry no gate identity by construction.
        result.pending_gate_kind = Some("question".to_string());
        return result;
    }

    let Some(done) = latest.done.as_ref() else {
        // No done marker: preserve explicit waits and verified execution,
        // with monitor-aware staged / pre-PID / held / terminal handling.
        if let Some(monitor_decision) =
            classify_monitor_without_done(latest, process, identity)
        {
            apply_monitor_no_done_decision(&mut result, monitor_decision);
            return result;
        }
        if latest.running.is_some() {
            result.verdict = HostCompletionVerdictWire::Running;
        } else if latest.waiting.is_some() {
            result.waiting = true;
        } else if verified_owner_is_live(latest, process, identity) {
            result.verdict = HostCompletionVerdictWire::Running;
        }
        return result;
    };
    // Monitored terminal records classify on actual state before the
    // configured stop label. Prepared monitors keep fail-closed behavior.
    if done.outcome.as_deref() == Some("monitored") && monitor_turn_kind(latest)
    {
        if let Some(decision) = classify_monitored_terminal(latest) {
            apply_monitored_terminal_decision(&mut result, decision);
            return result;
        }
        return result;
    }
    let Some(outcome) = done.outcome.as_deref() else {
        return result;
    };
    if matches!(
        outcome,
        "failed" | "killed" | "timeout" | "lost" | "plan_rejected" | "rejected"
    ) {
        result.verdict = HostCompletionVerdictWire::Failed;
        return result;
    }
    if outcome != "completed" {
        return result;
    }

    match finalizer_settled(latest) {
        FinalizerSettlement::Settled => {
            result.verdict = HostCompletionVerdictWire::Settled;
        }
        FinalizerSettlement::Failed => {
            result.verdict = HostCompletionVerdictWire::FinalizerFailed;
        }
        FinalizerSettlement::Unknown => {}
    }
    result
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum GateClassification {
    NoGate,
    Contradictory,
    Decided(GateDecision),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GateDecision {
    verdict: HostCompletionVerdictWire,
    waiting: bool,
    outcome: Option<String>,
    needs_kind: bool,
}

fn apply_gate_decision(
    result: &mut HostCompletionWire,
    latest: &AgentArtifactRecordWire,
    decision: GateDecision,
) {
    result.verdict = decision.verdict;
    result.waiting = decision.waiting;
    if let Some(outcome) = decision.outcome {
        result.outcome = Some(outcome);
    }
    if decision.verdict == HostCompletionVerdictWire::NeedsYou {
        let (gate_id, notification_id) = pending_gate_identity(latest);
        result.pending_gate_id = gate_id;
        result.pending_notification_id = notification_id;
        result.pending_gate_kind = pending_kind_for_gate_turn(latest);
    } else {
        result.pending_gate_id = None;
        result.pending_notification_id = None;
        result.pending_gate_kind = None;
    }
}

fn pending_kind_for_gate_turn(
    record: &AgentArtifactRecordWire,
) -> Option<String> {
    let turn = record
        .agent_meta
        .as_ref()
        .and_then(|meta| meta.agent_session_turn.as_ref())?;
    if turn.kind != "gate" {
        return None;
    }
    if let Some(kind) = turn
        .gate
        .as_ref()
        .and_then(|gate| gate.kind.clone())
        .map(|kind| kind.trim().to_string())
        .filter(|kind| !kind.is_empty())
    {
        return Some(kind);
    }
    // Existing metadata fallback pattern for identity, extended to kind.
    if let Ok(text) = fs::read_to_string(
        Path::new(&record.artifact_dir).join("agent_meta.json"),
    ) {
        if let Ok(meta) = serde_json::from_str::<Value>(&text) {
            if let Some(kind) = meta
                .get("gate_kind")
                .and_then(Value::as_str)
                .map(|kind| kind.trim().to_string())
                .filter(|kind| !kind.is_empty())
            {
                return Some(kind);
            }
        }
    }
    // Done-side fallback for the same member when metadata lags settlement.
    if let Some(kind) = record
        .done
        .as_ref()
        .and_then(|done| done.agent_session_turn.as_ref())
        .filter(|turn| turn.kind == "gate")
        .and_then(|turn| turn.gate.as_ref())
        .and_then(|gate| gate.kind.clone())
        .map(|kind| kind.trim().to_string())
        .filter(|kind| !kind.is_empty())
    {
        return Some(kind);
    }
    None
}

fn pending_kind_for_legacy_gate(
    record: &AgentArtifactRecordWire,
    has_identity: bool,
) -> Option<String> {
    if has_identity {
        return pending_kind_for_gate_turn(record);
    }
    if record.pending_question.is_some() {
        return Some("question".to_string());
    }
    None
}

#[derive(Debug, Clone)]
struct ResolvedGateTurn {
    state: String,
    kind: Option<String>,
    stop_status: Option<String>,
    next_action: Option<String>,
    followup_outcome: Option<String>,
    followup_agent: Option<String>,
    followup_error: Option<String>,
    followup_attempt_stage: Option<String>,
    has_execution_failure: bool,
}

fn nonzero_opt(value: Option<String>) -> Option<String> {
    value
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty())
}

fn turn_str(
    meta_value: Option<String>,
    done_value: Option<String>,
) -> Option<String> {
    nonzero_opt(meta_value).or_else(|| nonzero_opt(done_value))
}

fn classify_known_gate_turn(
    record: &AgentArtifactRecordWire,
) -> GateClassification {
    let meta_turn = record
        .agent_meta
        .as_ref()
        .and_then(|meta| meta.agent_session_turn.as_ref());
    let done_turn = record
        .done
        .as_ref()
        .and_then(|done| done.agent_session_turn.as_ref());

    let meta_is_gate = meta_turn.is_some_and(|turn| turn.kind == "gate");
    let done_is_gate = done_turn.is_some_and(|turn| turn.kind == "gate");
    // A monitor member and a gate member in one artifact never merge: the
    // kinds must match when both sides name a turn.
    if let (Some(meta), Some(done)) = (meta_turn, done_turn) {
        if meta.kind != done.kind {
            return GateClassification::Contradictory;
        }
        let meta_id = meta
            .id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty());
        let done_id = done
            .id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty());
        if let (Some(left), Some(right)) = (meta_id, done_id) {
            if left != right {
                return GateClassification::Contradictory;
            }
        }
    }
    if !meta_is_gate && !done_is_gate {
        return GateClassification::NoGate;
    }
    let meta_gate = meta_turn.filter(|turn| turn.kind == "gate");
    let done_gate = done_turn.filter(|turn| turn.kind == "gate");
    let meta_state = meta_gate.and_then(|turn| nonzero_opt(turn.state.clone()));
    let done_state = done_gate.and_then(|turn| nonzero_opt(turn.state.clone()));
    if let (Some(meta), Some(done)) = (&meta_state, &done_state) {
        let settlement_write_order = meta == "settling"
            && matches!(
                done.as_str(),
                "answered"
                    | "completed"
                    | "failed"
                    | "timeout"
                    | "stopped"
                    | "lost"
            );
        if meta != done && !settlement_write_order {
            return GateClassification::Contradictory;
        }
    }
    let meta_kind = meta_gate
        .and_then(|turn| turn.gate.as_ref())
        .and_then(|gate| nonzero_opt(gate.kind.clone()));
    let done_kind = done_gate
        .and_then(|turn| turn.gate.as_ref())
        .and_then(|gate| nonzero_opt(gate.kind.clone()));
    let flat_kind = read_flat_gate_kind(&record.artifact_dir);
    let typed_kind = meta_kind.as_ref().or(done_kind.as_ref());
    if meta_kind
        .as_ref()
        .zip(done_kind.as_ref())
        .is_some_and(|(meta, done)| meta != done)
        || typed_kind
            .zip(flat_kind.as_ref())
            .is_some_and(|(typed, flat)| typed != flat)
    {
        return GateClassification::Contradictory;
    }
    // Prefer current metadata; the done marker is published before the
    // metadata update finishes and follow-up fields may move again.
    let state = meta_state
        .or(done_state)
        .or_else(|| read_flat_gate_state(&record.artifact_dir));
    let Some(state) = state else {
        // Stateless legacy records keep the historical pending paths.
        return GateClassification::NoGate;
    };
    if !matches!(
        state.as_str(),
        "pending"
            | "settling"
            | "answered"
            | "completed"
            | "failed"
            | "timeout"
            | "stopped"
            | "lost"
    ) {
        return GateClassification::Contradictory;
    }
    let kind = meta_kind.or(done_kind).or(flat_kind);
    let stop_status =
        nonzero_opt(meta_gate.and_then(|turn| turn.stop_status.clone()))
            .or_else(|| {
                nonzero_opt(done_gate.and_then(|turn| turn.stop_status.clone()))
            })
            .or_else(|| {
                nonzero_opt(
                    record
                        .done
                        .as_ref()
                        .and_then(|done| done.status_label.clone()),
                )
            });
    let next_action = turn_str(
        meta_gate.and_then(|turn| turn.next_action.clone()),
        done_gate.and_then(|turn| turn.next_action.clone()),
    );
    let followup_outcome = turn_str(
        meta_gate.and_then(|turn| turn.followup_outcome.clone()),
        done_gate.and_then(|turn| turn.followup_outcome.clone()),
    );
    let followup_agent = turn_str(
        meta_gate.and_then(|turn| turn.followup_agent.clone()),
        done_gate.and_then(|turn| turn.followup_agent.clone()),
    );
    let followup_error = turn_str(
        meta_gate.and_then(|turn| turn.followup_error.clone()),
        done_gate.and_then(|turn| turn.followup_error.clone()),
    );
    let followup_attempt_stage = turn_str(
        meta_gate.and_then(|turn| turn.followup_attempt_stage.clone()),
        done_gate.and_then(|turn| turn.followup_attempt_stage.clone()),
    );
    let has_execution_failure = meta_gate
        .and_then(|turn| turn.gate.as_ref())
        .and_then(|gate| gate.failure.as_ref())
        .is_some()
        || done_gate
            .and_then(|turn| turn.gate.as_ref())
            .and_then(|gate| gate.failure.as_ref())
            .is_some();
    let resolved = ResolvedGateTurn {
        state: state.clone(),
        kind,
        stop_status,
        next_action,
        followup_outcome,
        followup_agent,
        followup_error,
        followup_attempt_stage,
        has_execution_failure,
    };
    // A partially written snapshot must never prove final failure or
    // delivery: terminal rows require their gated done marker.
    if matches!(
        state.as_str(),
        "answered" | "completed" | "failed" | "timeout" | "stopped" | "lost"
    ) && record
        .done
        .as_ref()
        .and_then(|done| done.outcome.as_deref())
        != Some("gated")
    {
        return GateClassification::Contradictory;
    }
    if matches!(state.as_str(), "answered" | "completed")
        && matches!(
            read_gate_selected_ids(&record.artifact_dir),
            GateSelectionEvidence::Invalid
        )
    {
        return GateClassification::Contradictory;
    }
    match classify_resolved_gate(&resolved, &record.artifact_dir) {
        Some(decision) => GateClassification::Decided(decision),
        None => GateClassification::Contradictory,
    }
}

fn classify_resolved_gate(
    resolved: &ResolvedGateTurn,
    artifact_dir: &str,
) -> Option<GateDecision> {
    match resolved.state.as_str() {
        "pending" => Some(GateDecision {
            verdict: HostCompletionVerdictWire::NeedsYou,
            waiting: false,
            outcome: None,
            needs_kind: true,
        }),
        "settling" => {
            if resolved.has_execution_failure {
                Some(GateDecision {
                    verdict: HostCompletionVerdictWire::NeedsYou,
                    waiting: false,
                    outcome: None,
                    needs_kind: true,
                })
            } else {
                Some(GateDecision {
                    verdict: HostCompletionVerdictWire::Running,
                    waiting: false,
                    outcome: None,
                    needs_kind: false,
                })
            }
        }
        "failed" | "timeout" | "stopped" | "lost" => {
            if is_confirmed_launch(
                resolved.followup_outcome.as_deref(),
                resolved.followup_agent.as_deref(),
                resolved.followup_error.as_deref(),
                resolved.followup_attempt_stage.as_deref(),
            ) {
                Some(GateDecision {
                    verdict: HostCompletionVerdictWire::Unknown,
                    waiting: true,
                    outcome: None,
                    needs_kind: false,
                })
            } else {
                Some(GateDecision {
                    verdict: HostCompletionVerdictWire::Failed,
                    waiting: false,
                    outcome: Some(
                        gate_terminal_outcome(&resolved.state).to_string(),
                    ),
                    needs_kind: false,
                })
            }
        }
        "answered" | "completed" => {
            classify_answered_gate(resolved, artifact_dir)
        }
        _ => None,
    }
}

fn gate_terminal_outcome(state: &str) -> &str {
    match state {
        "failed" => "failed",
        "timeout" => "timeout",
        "stopped" => "cancelled",
        "lost" => "lost",
        _ => "failed",
    }
}

fn is_confirmed_launch(
    outcome: Option<&str>,
    agent: Option<&str>,
    error: Option<&str>,
    attempt_stage: Option<&str>,
) -> bool {
    let outcome = outcome.map(str::trim).filter(|item| !item.is_empty());
    if matches!(outcome, Some("launched" | "launched-degraded")) {
        return true;
    }
    // A nonblank follow-up agent with no conflicting disposition also
    // indicates handoff. Suppressed alone proves neither launch nor
    // failure, and a configured next action is never a receipt.
    if matches!(outcome, Some("suppressed")) {
        return false;
    }
    let agent = agent.map(str::trim).filter(|item| !item.is_empty());
    let error = error.map(str::trim).filter(|item| !item.is_empty());
    let attempt_stage =
        attempt_stage.map(str::trim).filter(|item| !item.is_empty());
    agent.is_some()
        && outcome.is_none()
        && error.is_none()
        && attempt_stage != Some("failed")
}

fn has_failed_handoff(
    outcome: Option<&str>,
    error: Option<&str>,
    attempt_stage: Option<&str>,
) -> bool {
    let outcome = outcome.map(str::trim).filter(|item| !item.is_empty());
    if matches!(outcome, Some("launched" | "launched-degraded")) {
        return false;
    }
    if matches!(outcome, Some("failed" | "not-launchable")) {
        return true;
    }
    if attempt_stage.map(str::trim) == Some("failed") {
        return true;
    }
    error
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .is_some()
}

fn classify_answered_gate(
    resolved: &ResolvedGateTurn,
    artifact_dir: &str,
) -> Option<GateDecision> {
    if is_confirmed_launch(
        resolved.followup_outcome.as_deref(),
        resolved.followup_agent.as_deref(),
        resolved.followup_error.as_deref(),
        resolved.followup_attempt_stage.as_deref(),
    ) {
        return Some(GateDecision {
            verdict: HostCompletionVerdictWire::Unknown,
            waiting: true,
            outcome: None,
            needs_kind: false,
        });
    }
    let stop = resolved
        .stop_status
        .as_deref()
        .map(str::trim)
        .filter(|item| !item.is_empty());
    let is_plan_kind = matches!(
        resolved.kind.as_deref().map(str::trim),
        Some("plan" | "epic_plan")
    );
    let has_plan_failure_label = is_plan_kind
        && matches!(
            stop,
            Some("PLAN FAILED" | "EPIC FAILED" | "LEGEND FAILED")
        );
    if has_plan_failure_label
        || has_failed_handoff(
            resolved.followup_outcome.as_deref(),
            resolved.followup_error.as_deref(),
            resolved.followup_attempt_stage.as_deref(),
        )
    {
        return Some(GateDecision {
            verdict: HostCompletionVerdictWire::Failed,
            waiting: false,
            outcome: Some("followup_failed".to_string()),
            needs_kind: false,
        });
    }
    // Metadata and done snapshots are one member. A present selection must
    // be a complete, valid set that agrees across both persisted sources.
    let selected = match read_gate_selected_ids(artifact_dir) {
        GateSelectionEvidence::Absent => None,
        GateSelectionEvidence::Valid(ids) => Some(ids),
        GateSelectionEvidence::Invalid => return None,
    };
    let exact_selection = |expected: &[&str]| {
        selected.as_ref().is_some_and(|ids| {
            ids.len() == expected.len()
                && expected.iter().all(|id| ids.contains(*id))
        })
    };
    // Plan branches resolve only after terminal settlement and only for
    // plan kinds (epic_plan carries epic and legend).
    if is_plan_kind {
        let rejection_label = matches!(
            stop,
            Some("PLAN REJECTED" | "EPIC REJECTED" | "LEGEND REJECTED")
        );
        let commit_label = stop == Some("PLAN COMMITTED");
        let approval_stop = matches!(
            stop,
            Some(
                "PLAN APPROVED"
                    | "TALE APPROVED"
                    | "EPIC APPROVED"
                    | "LEGEND APPROVED"
                    | "FEEDBACK"
            )
        );
        let approval_selection = exact_selection(&["approve"])
            || exact_selection(&["approve", "commit"])
            || exact_selection(&["feedback"]);
        if rejection_label
            && selected.is_some()
            && !exact_selection(&["reject"])
        {
            return None;
        }
        if approval_stop && selected.is_some() && !approval_selection {
            return None;
        }
        if resolved.kind.as_deref() == Some("plan")
            && commit_label
            && selected.is_some()
            && !exact_selection(&["commit"])
        {
            return None;
        }
        if exact_selection(&["reject"]) || rejection_label {
            return Some(GateDecision {
                verdict: HostCompletionVerdictWire::Failed,
                waiting: false,
                outcome: Some("plan_rejected".to_string()),
                needs_kind: false,
            });
        }
        if resolved.kind.as_deref() == Some("plan")
            && exact_selection(&["commit"])
            && commit_label
            && resolved.next_action.is_none()
            && resolved.followup_agent.is_none()
        {
            return Some(GateDecision {
                verdict: HostCompletionVerdictWire::Unknown,
                waiting: false,
                outcome: Some("plan_committed".to_string()),
                needs_kind: false,
            });
        }
        if resolved.followup_outcome.as_deref().map(str::trim)
            == Some("suppressed")
        {
            return Some(GateDecision {
                verdict: HostCompletionVerdictWire::Unknown,
                waiting: false,
                outcome: Some("gate_answered".to_string()),
                needs_kind: false,
            });
        }
        let approval_selected = approval_selection;
        if approval_stop || approval_selected || resolved.next_action.is_some()
        {
            return Some(GateDecision {
                verdict: HostCompletionVerdictWire::Unknown,
                waiting: true,
                outcome: None,
                needs_kind: false,
            });
        }
        return Some(GateDecision {
            verdict: HostCompletionVerdictWire::Unknown,
            waiting: false,
            outcome: Some("gate_answered".to_string()),
            needs_kind: false,
        });
    }
    if resolved.followup_outcome.as_deref().map(str::trim) == Some("suppressed")
    {
        return Some(GateDecision {
            verdict: HostCompletionVerdictWire::Unknown,
            waiting: false,
            outcome: Some("gate_answered".to_string()),
            needs_kind: false,
        });
    }
    if resolved.next_action.is_some() {
        return Some(GateDecision {
            verdict: HostCompletionVerdictWire::Unknown,
            waiting: true,
            outcome: None,
            needs_kind: false,
        });
    }
    Some(GateDecision {
        verdict: HostCompletionVerdictWire::Unknown,
        waiting: false,
        outcome: Some("gate_answered".to_string()),
        needs_kind: false,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum GateSelectionEvidence {
    Absent,
    Valid(std::collections::BTreeSet<String>),
    Invalid,
}

fn read_gate_selected_ids(artifact_dir: &str) -> GateSelectionEvidence {
    let mut resolved = None;
    for file in ["agent_meta.json", "done.json"] {
        match read_json_string_set(
            artifact_dir,
            file,
            "gate_selected_option_ids",
        ) {
            GateSelectionEvidence::Absent => {}
            GateSelectionEvidence::Invalid => {
                return GateSelectionEvidence::Invalid;
            }
            GateSelectionEvidence::Valid(ids) => {
                if resolved.as_ref().is_some_and(|prior| prior != &ids) {
                    return GateSelectionEvidence::Invalid;
                }
                resolved = Some(ids);
            }
        }
    }
    resolved.map_or(GateSelectionEvidence::Absent, GateSelectionEvidence::Valid)
}

fn read_json_string_set(
    artifact_dir: &str,
    file: &str,
    field: &str,
) -> GateSelectionEvidence {
    let path = Path::new(artifact_dir).join(file);
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return GateSelectionEvidence::Absent;
        }
        Err(_) => return GateSelectionEvidence::Invalid,
    };
    let value: Value = match serde_json::from_str(&text) {
        Ok(value) => value,
        Err(_) => return GateSelectionEvidence::Invalid,
    };
    let Some(raw_ids) = value.get(field) else {
        return GateSelectionEvidence::Absent;
    };
    let Some(items) = raw_ids.as_array() else {
        return GateSelectionEvidence::Invalid;
    };
    let mut ids = std::collections::BTreeSet::new();
    for item in items {
        let Some(id) = item.as_str() else {
            return GateSelectionEvidence::Invalid;
        };
        let id = id.trim();
        if id.is_empty() || !ids.insert(id.to_string()) {
            return GateSelectionEvidence::Invalid;
        }
    }
    GateSelectionEvidence::Valid(ids)
}

fn read_flat_gate_state(artifact_dir: &str) -> Option<String> {
    read_json_string(artifact_dir, "agent_meta.json", "gate_state")
}

fn read_flat_gate_kind(artifact_dir: &str) -> Option<String> {
    read_json_string(artifact_dir, "agent_meta.json", "gate_kind")
}

fn read_json_string(
    artifact_dir: &str,
    file: &str,
    field: &str,
) -> Option<String> {
    let text = fs::read_to_string(Path::new(artifact_dir).join(file)).ok()?;
    let value: Value = serde_json::from_str(&text).ok()?;
    value
        .get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MonitorNoDone {
    Running,
    Waiting,
    TerminalUnknown,
}

fn classify_monitor_without_done(
    record: &AgentArtifactRecordWire,
    process: &dyn HostProcessProbe,
    identity: &dyn RecordIdentityProbe,
) -> Option<MonitorNoDone> {
    let meta_turn = record
        .agent_meta
        .as_ref()
        .and_then(|meta| meta.agent_session_turn.as_ref())?;
    if meta_turn.kind != "monitor" {
        return None;
    }
    let flat_state = read_flat_monitor_state(&record.artifact_dir);
    let state = meta_turn
        .state
        .as_deref()
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .or(flat_state)
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty())?;
    let state = state.as_str();
    // Explicit waits stay waiting; terminal mid-write never claims running.
    if record.waiting.is_some() {
        return Some(MonitorNoDone::Waiting);
    }
    match state {
        "staged" => Some(MonitorNoDone::Waiting),
        "held" => Some(MonitorNoDone::TerminalUnknown),
        "running" => {
            if record.running.is_some() {
                Some(MonitorNoDone::Running)
            } else if record
                .agent_meta
                .as_ref()
                .and_then(|meta| meta.pid)
                .or_else(|| {
                    record.running.as_ref().and_then(|running| running.pid)
                })
                .is_none()
            {
                Some(MonitorNoDone::Waiting)
            } else if verified_owner_is_live(record, process, identity) {
                Some(MonitorNoDone::Running)
            } else {
                Some(MonitorNoDone::TerminalUnknown)
            }
        }
        "completed" | "failed" | "timeout" | "stopped" | "lost" => {
            Some(MonitorNoDone::TerminalUnknown)
        }
        _ => None,
    }
}

fn read_flat_monitor_state(artifact_dir: &str) -> Option<String> {
    read_json_string(artifact_dir, "agent_meta.json", "monitor_state")
}

fn apply_monitor_no_done_decision(
    result: &mut HostCompletionWire,
    decision: MonitorNoDone,
) {
    match decision {
        MonitorNoDone::Running => {
            result.verdict = HostCompletionVerdictWire::Running;
        }
        MonitorNoDone::Waiting => {
            result.waiting = true;
        }
        MonitorNoDone::TerminalUnknown => {}
    }
    result.pending_gate_id = None;
    result.pending_notification_id = None;
    result.pending_gate_kind = None;
}

fn monitor_turn_kind(record: &AgentArtifactRecordWire) -> bool {
    let meta_is_monitor = record
        .agent_meta
        .as_ref()
        .and_then(|meta| meta.agent_session_turn.as_ref())
        .is_some_and(|turn| turn.kind == "monitor");
    let done_is_monitor = record
        .done
        .as_ref()
        .and_then(|done| done.agent_session_turn.as_ref())
        .is_some_and(|turn| turn.kind == "monitor");
    if let (Some(meta), Some(done)) = (
        record
            .agent_meta
            .as_ref()
            .and_then(|meta| meta.agent_session_turn.as_ref()),
        record
            .done
            .as_ref()
            .and_then(|done| done.agent_session_turn.as_ref()),
    ) {
        if meta.kind != done.kind {
            return false;
        }
    }
    meta_is_monitor || done_is_monitor
}

#[derive(Debug, Clone)]
struct MonitoredTerminalDecision {
    verdict: HostCompletionVerdictWire,
    waiting: bool,
    outcome: Option<String>,
}

fn classify_monitored_terminal(
    record: &AgentArtifactRecordWire,
) -> Option<MonitoredTerminalDecision> {
    let meta_turn = record
        .agent_meta
        .as_ref()
        .and_then(|meta| meta.agent_session_turn.as_ref())
        .filter(|turn| turn.kind == "monitor");
    let done_turn = record
        .done
        .as_ref()
        .and_then(|done| done.agent_session_turn.as_ref())
        .filter(|turn| turn.kind == "monitor");
    if meta_turn.is_none() && done_turn.is_none() {
        return None;
    }
    // Prepared monitors keep fail-closed behavior and never promote.
    let completion_ref =
        nonzero_opt(meta_turn.and_then(|turn| turn.completion_ref.clone()))
            .or_else(|| {
                nonzero_opt(
                    done_turn.and_then(|turn| turn.completion_ref.clone()),
                )
            });
    let host_status = nonzero_opt(
        meta_turn.and_then(|turn| turn.host_completion_status.clone()),
    )
    .or_else(|| {
        nonzero_opt(
            done_turn.and_then(|turn| turn.host_completion_status.clone()),
        )
    });
    if completion_ref.is_some() || host_status.is_some() {
        return None;
    }
    let state = nonzero_opt(meta_turn.and_then(|turn| turn.state.clone()))
        .or_else(|| nonzero_opt(done_turn.and_then(|turn| turn.state.clone())))
        .or_else(|| read_flat_monitor_state(&record.artifact_dir))?;
    if !matches!(
        state.as_str(),
        "staged"
            | "running"
            | "held"
            | "completed"
            | "failed"
            | "timeout"
            | "stopped"
            | "lost"
    ) {
        return None;
    }
    let stop = nonzero_opt(meta_turn.and_then(|turn| turn.stop_status.clone()))
        .or_else(|| {
            nonzero_opt(done_turn.and_then(|turn| turn.stop_status.clone()))
        })
        .or_else(|| {
            nonzero_opt(
                record
                    .done
                    .as_ref()
                    .and_then(|done| done.status_label.clone()),
            )
        });
    let followup_outcome = turn_str(
        meta_turn.and_then(|turn| turn.followup_outcome.clone()),
        done_turn.and_then(|turn| turn.followup_outcome.clone()),
    );
    let followup_agent = turn_str(
        meta_turn.and_then(|turn| turn.followup_agent.clone()),
        done_turn.and_then(|turn| turn.followup_agent.clone()),
    );
    let followup_error = turn_str(
        meta_turn.and_then(|turn| turn.followup_error.clone()),
        done_turn.and_then(|turn| turn.followup_error.clone()),
    );
    let attempt_stage = turn_str(
        meta_turn.and_then(|turn| turn.followup_attempt_stage.clone()),
        done_turn.and_then(|turn| turn.followup_attempt_stage.clone()),
    );
    let launched = is_confirmed_launch(
        followup_outcome.as_deref(),
        followup_agent.as_deref(),
        followup_error.as_deref(),
        attempt_stage.as_deref(),
    );
    match state.as_str() {
        "failed" | "timeout" | "stopped" | "lost" => {
            if launched {
                Some(MonitoredTerminalDecision {
                    verdict: HostCompletionVerdictWire::Unknown,
                    waiting: true,
                    outcome: None,
                })
            } else {
                Some(MonitoredTerminalDecision {
                    verdict: HostCompletionVerdictWire::Failed,
                    waiting: false,
                    outcome: Some(gate_terminal_outcome(&state).to_string()),
                })
            }
        }
        "completed" => {
            if launched {
                Some(MonitoredTerminalDecision {
                    verdict: HostCompletionVerdictWire::Unknown,
                    waiting: true,
                    outcome: None,
                })
            } else if has_failed_handoff(
                followup_outcome.as_deref(),
                followup_error.as_deref(),
                attempt_stage.as_deref(),
            ) {
                Some(MonitoredTerminalDecision {
                    verdict: HostCompletionVerdictWire::Failed,
                    waiting: false,
                    outcome: Some("followup_failed".to_string()),
                })
            } else if matches!(
                stop.as_deref().map(str::trim),
                Some("EPIC CREATED" | "LEGEND CREATED")
            ) && followup_error.is_none()
            {
                Some(MonitoredTerminalDecision {
                    verdict: HostCompletionVerdictWire::Unknown,
                    waiting: true,
                    outcome: None,
                })
            } else {
                Some(MonitoredTerminalDecision {
                    verdict: HostCompletionVerdictWire::Unknown,
                    waiting: false,
                    outcome: None,
                })
            }
        }
        // Nonterminal monitored states with a done marker stay unknown;
        // running/staged liveness is handled on the no-done path.
        _ => Some(MonitoredTerminalDecision {
            verdict: HostCompletionVerdictWire::Unknown,
            waiting: false,
            outcome: None,
        }),
    }
}

fn apply_monitored_terminal_decision(
    result: &mut HostCompletionWire,
    decision: MonitoredTerminalDecision,
) {
    result.verdict = decision.verdict;
    result.waiting = decision.waiting;
    if let Some(outcome) = decision.outcome {
        result.outcome = Some(outcome);
    }
    result.pending_gate_id = None;
    result.pending_notification_id = None;
    result.pending_gate_kind = None;
}

enum FinalizerSettlement {
    Settled,
    Failed,
    Unknown,
}

fn finalizer_settled(record: &AgentArtifactRecordWire) -> FinalizerSettlement {
    let Some(summary) = record
        .agent_meta
        .as_ref()
        .and_then(|meta| meta.finalizer_status.as_ref())
    else {
        return FinalizerSettlement::Unknown;
    };
    if summary.phase.as_deref() != Some("settled") {
        return if matches!(
            summary.status.as_deref(),
            Some("failed" | "refused")
        ) {
            FinalizerSettlement::Failed
        } else {
            FinalizerSettlement::Unknown
        };
    }

    let result_path =
        Path::new(&record.artifact_dir).join("finalizer_result.json");
    let result_text = match fs::read_to_string(&result_path) {
        Ok(text) => text,
        Err(_) => return FinalizerSettlement::Unknown,
    };
    let result: Value = match serde_json::from_str(&result_text) {
        Ok(value) => value,
        Err(_) => return FinalizerSettlement::Unknown,
    };
    let Some(status) = result.get("status").and_then(Value::as_str) else {
        return FinalizerSettlement::Unknown;
    };
    if matches!(status, "failed" | "refused") {
        return FinalizerSettlement::Failed;
    }
    if !matches!(status, "success" | "deferred")
        || summary.status.as_deref() != Some(status)
        || summary.run_id.as_deref().is_none_or(str::is_empty)
        || summary.plan_digest.as_deref().is_none_or(str::is_empty)
        || summary.started_at.is_none()
    {
        return FinalizerSettlement::Unknown;
    }

    let plan_path = Path::new(&record.artifact_dir).join("finalizer_plan.json");
    let plan_text = match fs::read_to_string(plan_path) {
        Ok(text) => text,
        Err(_) => return FinalizerSettlement::Unknown,
    };
    let plan_value: Value = match serde_json::from_str(&plan_text) {
        Ok(value) => value,
        Err(_) => return FinalizerSettlement::Unknown,
    };
    // The sealed `finalizer_plan.json` wraps the strict plan under its
    // `"plan"` key alongside host metadata the strict decoder rejects.
    // Only the inner plan is validated, mirroring the Python projection.
    let inner = match plan_value.get("plan") {
        Some(Value::Object(_)) => match plan_value.get("plan") {
            Some(value) => value,
            None => return FinalizerSettlement::Unknown,
        },
        _ => &plan_value,
    };
    let plan: crate::finalizer::FinalizerPlanWire =
        match serde_json::from_value(inner.clone()) {
            Ok(plan) => plan,
            Err(_) => return FinalizerSettlement::Unknown,
        };
    if crate::finalizer::validate_finalizer_plan(&plan).is_err()
        || crate::finalizer::finalizer_plan_digest(&plan)
            .ok()
            .as_deref()
            != Some(plan.plan_digest.as_str())
        || summary.plan_digest.as_deref() != Some(plan.plan_digest.as_str())
    {
        return FinalizerSettlement::Unknown;
    }

    let Some(instances) = result.get("instances").and_then(Value::as_array)
    else {
        return FinalizerSettlement::Unknown;
    };
    let mut saw_deferred = false;
    let mut ids = std::collections::BTreeSet::new();
    let expected_ids = plan
        .entries
        .iter()
        .map(|entry| entry.instance_id.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    for instance in instances {
        let Some(id) = instance.get("instance_id").and_then(Value::as_str)
        else {
            return FinalizerSettlement::Unknown;
        };
        if !ids.insert(id) {
            return FinalizerSettlement::Unknown;
        }
        match instance.get("status").and_then(Value::as_str) {
            Some("success") => {}
            Some("deferred") => {
                saw_deferred = true;
                if !plan.entries.iter().any(|entry| {
                    entry.instance_id == id
                        && entry.provider_ref == "builtin@commit"
                }) {
                    return FinalizerSettlement::Failed;
                }
            }
            Some("failed" | "refused" | "skipped" | "pending") => {
                return FinalizerSettlement::Failed;
            }
            _ => return FinalizerSettlement::Unknown,
        }
    }
    if ids != expected_ids {
        return FinalizerSettlement::Unknown;
    }
    if (status == "deferred") != saw_deferred {
        return FinalizerSettlement::Unknown;
    }
    FinalizerSettlement::Settled
}

fn pending_gate(record: &AgentArtifactRecordWire) -> Result<bool, ()> {
    if record
        .done
        .as_ref()
        .and_then(|done| done.outcome.as_deref())
        == Some("gated")
    {
        return Ok(true);
    }
    let marker = Path::new(&record.artifact_dir).join(".sase_gate_pending");
    if marker.try_exists().map_err(|_| ())? {
        return Ok(true);
    }
    let meta_path = Path::new(&record.artifact_dir).join("agent_meta.json");
    if !meta_path.try_exists().map_err(|_| ())? {
        return Ok(false);
    }
    let text = fs::read_to_string(meta_path).map_err(|_| ())?;
    let meta: Value = serde_json::from_str(&text).map_err(|_| ())?;
    Ok(meta
        .get("gate_id")
        .and_then(Value::as_str)
        .is_some_and(|id| !id.trim().is_empty()))
}

fn pending_gate_identity(
    record: &AgentArtifactRecordWire,
) -> (Option<String>, Option<String>) {
    let turn = record
        .agent_meta
        .as_ref()
        .and_then(|meta| meta.agent_session_turn.as_ref());
    let Some(turn) = turn else {
        return (None, None);
    };
    if turn.kind != "gate" {
        return (None, None);
    }
    let mut gate_id = turn.id.clone().filter(|id| !id.trim().is_empty());
    let mut notification_id = turn
        .gate
        .as_ref()
        .and_then(|gate| gate.notification_id.clone())
        .filter(|id| !id.trim().is_empty());
    if gate_id.is_none() || notification_id.is_none() {
        let meta_path = Path::new(&record.artifact_dir).join("agent_meta.json");
        if let Ok(text) = fs::read_to_string(&meta_path) {
            if let Ok(meta) = serde_json::from_str::<Value>(&text) {
                if gate_id.is_none() {
                    gate_id = meta
                        .get("gate_id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.trim().is_empty())
                        .map(str::to_string);
                }
                if notification_id.is_none() {
                    notification_id = meta
                        .get("gate_notification_id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.trim().is_empty())
                        .map(str::to_string);
                }
            }
        }
    }
    (gate_id, notification_id)
}

fn artifact_paths(record: &AgentArtifactRecordWire) -> Vec<String> {
    let Some(done) = record.done.as_ref() else {
        return Vec::new();
    };
    let mut paths = Vec::new();
    paths.extend(done.diff_path.clone());
    paths.extend(done.output_path.clone());
    paths.extend(done.response_path.clone());
    paths.extend(done.markdown_pdf_paths.iter().cloned());
    paths.extend(done.image_paths.iter().cloned());
    paths.extend(done.video_paths.iter().cloned());
    paths.sort();
    paths.dedup();
    paths
}

fn nonempty(value: &str) -> Option<String> {
    (!value.is_empty()).then(|| value.to_string())
}

/// Evaluate same-turn staged-handoff finalizer proof from host-supplied facts.
///
/// Filesystem and VCS observations are gathered by sase and passed in this
/// request; the acceptance rules live here so Python has no second copy.
pub fn staged_finalizer_settlement_refusal(request: &Value) -> Option<String> {
    let Some(staged) = request.get("staged_record") else {
        return Some("staged handoff record is missing".into());
    };
    let Some(artifact_dir) =
        request.get("artifacts_dir").and_then(Value::as_str)
    else {
        return Some("staged turn artifact directory is missing".into());
    };
    let Some(metadata) = request.get("run_metadata") else {
        return Some("persisted agent metadata is missing".into());
    };
    let Some(plan) = request.get("plan") else {
        return Some("authenticated finalizer plan is missing".into());
    };
    let Some(entries) = plan.get("entries").and_then(Value::as_array) else {
        return Some("authenticated finalizer plan is invalid".into());
    };
    let Some(plan_digest) = plan.get("plan_digest").and_then(Value::as_str)
    else {
        return Some("authenticated finalizer plan has no digest".into());
    };
    let result_path = Path::new(artifact_dir).join("finalizer_result.json");
    let result_text = match fs::read_to_string(result_path) {
        Ok(text) => text,
        Err(_) => return Some("finalizer result is unreadable".into()),
    };
    let result: Value = match serde_json::from_str(&result_text) {
        Ok(value) => value,
        Err(_) => return Some("finalizer result is unreadable".into()),
    };
    let result_status = result.get("status").and_then(Value::as_str);
    if !matches!(result_status, Some("success" | "deferred")) {
        return Some("finalizer controller did not settle successfully".into());
    }
    let summary = metadata
        .get("finalizer_status")
        .filter(|value| value.is_object());
    let Some(summary) = summary else {
        return Some("finalizer settlement summary is missing".into());
    };
    if summary.get("phase").and_then(Value::as_str) != Some("settled")
        || summary.get("status").and_then(Value::as_str) != result_status
    {
        return Some(
            "finalizer settlement summary does not match the result".into(),
        );
    }
    if summary
        .get("run_id")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Some("finalizer settlement has no run identity".into());
    }
    if summary
        .get("plan_digest")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Some("finalizer settlement has no plan identity".into());
    }
    let started_at = summary.get("started_at").and_then(Value::as_f64);
    let Some(started_at) = started_at else {
        return Some("finalizer settlement has no start time".into());
    };
    let Some(staged_at) = staged
        .get("created_at")
        .and_then(Value::as_str)
        .and_then(parse_rfc3339_epoch)
    else {
        return Some(
            "finalizer settlement does not follow this staged handoff".into(),
        );
    };
    if started_at < staged_at {
        return Some(
            "finalizer settlement does not follow this staged handoff".into(),
        );
    }
    if summary.get("plan_digest").and_then(Value::as_str) != Some(plan_digest) {
        return Some(
            "finalizer settlement does not match the sealed plan".into(),
        );
    }

    if !entries.is_empty() {
        let Some(context) =
            request.get("context").filter(|value| value.is_object())
        else {
            return Some(
                "finalizer context is missing its persisted context".into(),
            );
        };
        let expected_run_id = Path::new(artifact_dir)
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        if context.get("run_id").and_then(Value::as_str)
            != Some(expected_run_id)
        {
            return Some(
                "finalizer context belongs to a different turn".into(),
            );
        }
        if context.get("plan_digest").and_then(Value::as_str)
            != Some(plan_digest)
        {
            return Some(
                "finalizer context does not match the settled plan".into(),
            );
        }
        let Some(agent_id) = context.get("agent_id").and_then(Value::as_str)
        else {
            return Some(
                "finalizer context is missing its persisted context".into(),
            );
        };
        let persisted_name = metadata.get("name").and_then(Value::as_str);
        if persisted_name.is_some_and(|name| name != agent_id)
            && !is_in_process_session_member(agent_id, persisted_name)
        {
            return Some(
                "finalizer context does not match the persisted agent identity"
                    .into(),
            );
        }
    }

    let instance_values = result.get("instances").and_then(Value::as_array);
    let Some(instance_values) = instance_values else {
        return Some("finalizer result has no instance results".into());
    };
    let plan_by_id = entries
        .iter()
        .filter_map(|entry| {
            Some((
                entry.get("instance_id")?.as_str()?.to_string(),
                entry.get("provider_ref")?.as_str()?.to_string(),
            ))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    if plan_by_id.len() != entries.len() {
        return Some(
            "finalizer result does not cover the selected instances".into(),
        );
    }
    let mut results_by_id = std::collections::BTreeMap::new();
    for item in instance_values {
        let Some(id) = item.get("instance_id").and_then(Value::as_str) else {
            continue;
        };
        if results_by_id.insert(id.to_string(), item).is_some() {
            return Some(
                "finalizer result does not cover the selected instances".into(),
            );
        }
    }
    if results_by_id
        .keys()
        .collect::<std::collections::BTreeSet<_>>()
        != plan_by_id.keys().collect::<std::collections::BTreeSet<_>>()
    {
        return Some(
            "finalizer result does not cover the selected instances".into(),
        );
    }
    let mut deferred_commit_ids = std::collections::BTreeSet::new();
    for (instance_id, provider_ref) in &plan_by_id {
        match results_by_id
            .get(instance_id)
            .and_then(|item| item.get("status"))
            .and_then(Value::as_str)
        {
            Some("success") => {}
            Some("deferred") if provider_ref == "builtin@commit" => {
                deferred_commit_ids.insert(instance_id.clone());
            }
            _ => {
                return Some(format!(
                    "finalizer instance {instance_id:?} did not settle successfully"
                ));
            }
        }
    }
    if deferred_commit_ids.is_empty() != (result_status == Some("success")) {
        return Some(
            "finalizer result status does not match its deferred instances"
                .into(),
        );
    }

    let dirty_ids = request
        .get("dirty_repository_ids")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_string)
        .collect::<std::collections::BTreeSet<_>>();
    let submission =
        request.get("submission").filter(|value| value.is_object());
    let accepted_deferrals = submission
        .and_then(|value| value.get("accepted_deferrals"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let commit_ids = plan_by_id
        .iter()
        .filter_map(|(id, provider)| {
            (provider == "builtin@commit").then_some(id.clone())
        })
        .collect::<std::collections::BTreeSet<_>>();
    let deferred_repo_ids = accepted_deferrals
        .iter()
        .filter_map(|item| {
            let instance_id = item.get("instance_id")?.as_str()?;
            if !commit_ids.contains(instance_id) {
                return None;
            }
            item.get("repo_id")?.as_str().map(str::to_string)
        })
        .collect::<std::collections::BTreeSet<_>>();

    let has_submission = request
        .get("has_submission")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let current_submission = request
        .get("submission_current")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let context = request.get("context").filter(|value| value.is_object());

    if !dirty_ids.is_empty() || !deferred_commit_ids.is_empty() {
        if !has_submission {
            if deferred_commit_ids.is_empty() && !dirty_ids.is_empty() {
                let Some(context) = context else {
                    return Some("remaining repository work has no accepted final declaration".into());
                };
                if !staged_context_matches(staged, context)
                    || context
                        .get("handoff")
                        .and_then(|handoff| handoff.get("prepared_intent_ref"))
                        .and_then(Value::as_str)
                        .is_none_or(str::is_empty)
                {
                    return Some("remaining repository work has no accepted final declaration".into());
                }
                let proven = proven_repository_ids(
                    &result,
                    context,
                    staged
                        .get("staged_id")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                    "prepared_repo",
                );
                if dirty_ids.is_subset(&proven) {
                    return None;
                }
                return Some("prepared starter coverage does not cover the remaining work".into());
            }
            return Some(
                "remaining repository work has no accepted final declaration"
                    .into(),
            );
        }
        if !deferred_commit_ids.is_subset(
            &accepted_deferrals
                .iter()
                .filter_map(|item| {
                    item.get("instance_id")
                        .and_then(Value::as_str)
                        .filter(|id| commit_ids.contains(*id))
                        .map(str::to_string)
                })
                .collect(),
        ) {
            return Some(
                "deferred commit finalizer has no accepted typed deferral"
                    .into(),
            );
        }
    }
    if dirty_ids.is_empty() {
        return None;
    }
    if commit_ids.is_empty() {
        return Some(
            "remaining repository work is not covered by a commit finalizer"
                .into(),
        );
    }
    let Some(context) = context else {
        return Some("finalizer context is unreadable".into());
    };
    let obligations = context
        .get("obligations")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| {
            item.get("kind").and_then(Value::as_str) == Some("repository")
        })
        .filter_map(|item| {
            Some((
                item.get("obligation_id")?.as_str()?.to_string(),
                item.get("digest")?.as_str()?.to_string(),
            ))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    if !dirty_ids.iter().all(|id| obligations.contains_key(id)) {
        return Some("finalizer re-observation found repository work outside its context".into());
    }
    let staged_ref = staged
        .get("staged_id")
        .and_then(Value::as_str)
        .unwrap_or("");
    let handoff_matches = staged_context_matches(staged, context);
    let carried_ids = if handoff_matches {
        proven_repository_ids(&result, context, staged_ref, "carried_repo")
    } else {
        std::collections::BTreeSet::new()
    };
    let allowed = deferred_repo_ids
        .union(&carried_ids)
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    if dirty_ids.is_subset(&allowed) {
        return None;
    }
    if !current_submission {
        return Some(
            "remaining repository work is not covered by a current declaration"
                .into(),
        );
    }
    if !deferred_repo_ids.is_empty()
        && handoff_matches
        && !carried_ids.is_empty()
    {
        Some("remaining repository work is neither committed, carried, prepared, nor an accepted deferral".into())
    } else {
        Some("remaining repository work is neither committed nor an accepted deferral".into())
    }
}

fn parse_rfc3339_epoch(value: &str) -> Option<f64> {
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|parsed| parsed.timestamp_millis() as f64 / 1000.0)
}

fn is_in_process_session_member(
    agent_id: &str,
    persisted_name: Option<&str>,
) -> bool {
    let Some(persisted_name) = persisted_name else {
        return false;
    };
    let Ok(parsed) =
        crate::agent_identity::parse_agent_session_name(persisted_name)
    else {
        return false;
    };
    parsed.agent_session_name == agent_id && parsed.member_role.is_some()
}

fn staged_context_matches(staged: &Value, context: &Value) -> bool {
    let Some(stage_id) = staged.get("staged_id").and_then(Value::as_str) else {
        return false;
    };
    let Some(handoff) = context.get("handoff") else {
        return false;
    };
    if handoff.get("staged_ref").and_then(Value::as_str) != Some(stage_id) {
        return false;
    }
    for key in ["kind", "successor_workspace", "carry_allowed"] {
        if let Some(expected) = staged.get(key) {
            if let Some(actual) = handoff.get(key) {
                if expected != actual {
                    return false;
                }
            }
        }
    }
    let Some(context_digest) =
        context.get("plan_digest").and_then(Value::as_str)
    else {
        return false;
    };
    let Some(metadata_digest) =
        context.get("_expected_plan_digest").and_then(Value::as_str)
    else {
        return true;
    };
    context_digest == metadata_digest
}

fn proven_repository_ids(
    result: &Value,
    context: &Value,
    staged_ref: &str,
    evidence_kind: &str,
) -> std::collections::BTreeSet<String> {
    let digest_by_id = context
        .get("obligations")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| {
            item.get("kind").and_then(Value::as_str) == Some("repository")
        })
        .filter_map(|item| {
            Some((
                item.get("obligation_id")?.as_str()?.to_string(),
                item.get("digest")?.as_str()?.to_string(),
            ))
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    result
        .get("instances")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|instance| {
            instance.get("evidence").and_then(Value::as_array)
        })
        .flatten()
        .filter(|evidence| {
            evidence.get("kind").and_then(Value::as_str) == Some(evidence_kind)
        })
        .filter_map(|evidence| {
            let raw = evidence.get("value")?.as_str()?;
            let value: Value = serde_json::from_str(raw).ok()?;
            let id = value.get("repo_id")?.as_str()?;
            let digest = value.get("digest")?.as_str()?;
            (value.get("staged_ref").and_then(Value::as_str)
                == Some(staged_ref)
                && digest_by_id
                    .get(id)
                    .is_some_and(|expected| expected == digest))
            .then(|| id.to_string())
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_scan::wire::{
        AgentArtifactRecordShapeWire, AgentMetaWire, DoneMarkerWire,
        FinalizerStatusSummaryWire, RunningMarkerWire, WaitingMarkerWire,
    };
    use serde_json::json;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn record(
        path: &Path,
        name: &str,
        timestamp: &str,
    ) -> AgentArtifactRecordWire {
        AgentArtifactRecordWire {
            project_name: "fixture".into(),
            project_dir: "/fixture".into(),
            project_file: "/fixture/project.yml".into(),
            workflow_dir_name: "agent".into(),
            artifact_dir: path.to_string_lossy().into_owned(),
            timestamp: timestamp.into(),
            agent_meta: Some(AgentMetaWire {
                name: Some(name.into()),
                finalizer_status: Some(FinalizerStatusSummaryWire {
                    phase: Some("settled".into()),
                    status: Some("success".into()),
                    run_id: Some("run-1".into()),
                    plan_digest: Some(empty_plan_digest()),
                    started_at: Some(100.0),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            done: Some(DoneMarkerWire {
                outcome: Some("completed".into()),
                finished_at: Some(110.0),
                model: Some("model".into()),
                diff_path: Some("diff.patch".into()),
                ..Default::default()
            }),
            running: None,
            waiting: None,
            pending_question: None,
            workflow_state: None,
            plan_path: None,
            prompt_steps: Vec::new(),
            raw_prompt_snippet: None,
            used_macros: Vec::new(),
            has_done_marker: true,
            record_shape: AgentArtifactRecordShapeWire::Full,
        }
    }

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir()
            .join(format!("sase-host-completion-{label}-{nonce}"))
    }

    fn write_finalizer_result(path: &Path, status: &str) {
        fs::create_dir_all(path).unwrap();
        if status == "success" {
            let mut plan = crate::finalizer::FinalizerPlanWire {
                schema_version: crate::finalizer::FINALIZER_WIRE_SCHEMA_VERSION,
                entries: Vec::new(),
                required: Vec::new(),
                selectors: Vec::new(),
                plan_digest: String::new(),
            };
            plan.plan_digest =
                crate::finalizer::finalizer_plan_digest(&plan).unwrap();
            fs::write(
                path.join("finalizer_plan.json"),
                serde_json::to_vec(&plan).unwrap(),
            )
            .unwrap();
            fs::write(
                path.join("finalizer_result.json"),
                serde_json::to_vec(&json!({"status": status, "instances": []}))
                    .unwrap(),
            )
            .unwrap();
            return;
        }
        fs::write(
            path.join("finalizer_result.json"),
            serde_json::to_vec(&json!({
                "status": status,
                "instances": [{"instance_id": "lint", "status": status}]
            }))
            .unwrap(),
        )
        .unwrap();
    }

    fn empty_plan_digest() -> String {
        let plan = crate::finalizer::FinalizerPlanWire {
            schema_version: crate::finalizer::FINALIZER_WIRE_SCHEMA_VERSION,
            entries: Vec::new(),
            required: Vec::new(),
            selectors: Vec::new(),
            plan_digest: String::new(),
        };
        crate::finalizer::finalizer_plan_digest(&plan).unwrap()
    }

    fn write_deferred_commit(path: &Path) -> String {
        let mut plan = crate::finalizer::FinalizerPlanWire {
            schema_version: crate::finalizer::FINALIZER_WIRE_SCHEMA_VERSION,
            entries: vec![crate::finalizer::FinalizerPlanEntryWire {
                instance_id: "commit".into(),
                provider_ref: "builtin@commit".into(),
                after: Vec::new(),
                policy: Default::default(),
                config_digest: None,
                provenance_id: None,
                selector_index: 0,
                resolved_index: 0,
            }],
            required: Vec::new(),
            selectors: Vec::new(),
            plan_digest: String::new(),
        };
        plan.plan_digest =
            crate::finalizer::finalizer_plan_digest(&plan).unwrap();
        fs::create_dir_all(path).unwrap();
        fs::write(
            path.join("finalizer_plan.json"),
            serde_json::to_vec(&plan).unwrap(),
        )
        .unwrap();
        fs::write(
            path.join("finalizer_result.json"),
            serde_json::to_vec(&json!({
                "status": "deferred",
                "instances": [{"instance_id": "commit", "status": "deferred"}]
            }))
            .unwrap(),
        )
        .unwrap();
        plan.plan_digest
    }

    #[test]
    fn accepted_carry_can_settle_before_current_declaration_revalidation() {
        let path = temp_dir("staged-carry");
        fs::create_dir_all(&path).unwrap();
        let staged_id = "stage-1";
        let staged = json!({
            "staged_id": staged_id,
            "kind": "questions",
            "successor_workspace": "inherit",
            "carry_allowed": true,
            "created_at": "2026-12-16T12:00:00Z"
        });
        let result = json!({
            "status": "success",
            "instances": [{
                "instance_id": "commit",
                "status": "success",
                "evidence": [{
                    "kind": "carried_repo",
                    "value": json!({
                        "repo_id": "repo-1",
                        "digest": "digest-repo-1",
                        "staged_ref": staged_id
                    }).to_string()
                }]
            }]
        });
        fs::write(
            path.join("finalizer_result.json"),
            serde_json::to_vec(&result).unwrap(),
        )
        .unwrap();
        let run_id = path.file_name().unwrap().to_string_lossy();
        let request = json!({
            "staged_record": staged,
            "artifacts_dir": path,
            "run_metadata": {
                "name": "agent",
                "finalizer_status": {
                    "phase": "settled",
                    "status": "success",
                    "run_id": "controller-1",
                    "plan_digest": "plan-1",
                    "started_at": 1797422401.0
                }
            },
            "plan": {
                "plan_digest": "plan-1",
                "entries": [{
                    "instance_id": "commit",
                    "provider_ref": "builtin@commit"
                }]
            },
            "dirty_repository_ids": ["repo-1"],
            "context": {
                "run_id": run_id,
                "agent_id": "agent",
                "plan_digest": "plan-1",
                "_expected_plan_digest": "plan-1",
                "obligations": [{
                    "kind": "repository",
                    "obligation_id": "repo-1",
                    "digest": "digest-repo-1"
                }],
                "handoff": {
                    "kind": "questions",
                    "staged_ref": staged_id,
                    "successor_workspace": "inherit",
                    "carry_allowed": true,
                    "prepared_intent_ref": null
                }
            },
            "has_submission": true,
            "submission": {"accepted_deferrals": []},
            "submission_current": false
        });

        assert_eq!(staged_finalizer_settlement_refusal(&request), None);
        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn latest_staged_successor_decides_the_session_verdict() {
        let old = temp_dir("old");
        let latest = temp_dir("latest");
        write_finalizer_result(&latest, "success");
        let mut first = record(&old, "worker", "20261216120000");
        first.done.as_mut().unwrap().outcome = Some("monitored".into());
        let second = record(&latest, "worker--1", "20261216120500");
        let verdict = host_completion_verdict(&[first, second]);
        assert_eq!(verdict.verdict, HostCompletionVerdictWire::Settled);
        assert_eq!(verdict.latest_turn.as_deref(), Some("worker--1"));
        assert_eq!(verdict.artifacts, ["diff.patch"]);
        let _ = fs::remove_dir_all(old);
        let _ = fs::remove_dir_all(latest);
    }

    #[test]
    fn a_typed_commit_deferral_is_a_settled_verdict() {
        let path = temp_dir("deferred-commit");
        let digest = write_deferred_commit(&path);
        let mut record = record(&path, "worker", "20261216120000");
        let summary = record
            .agent_meta
            .as_mut()
            .unwrap()
            .finalizer_status
            .as_mut()
            .unwrap();
        summary.status = Some("deferred".into());
        summary.plan_digest = Some(digest);
        assert_eq!(
            host_completion_verdict(&[record]).verdict,
            HostCompletionVerdictWire::Settled
        );
        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn running_and_failed_outcomes_are_not_reviewable() {
        let path = temp_dir("running");
        let mut running = record(&path, "worker", "20261216120000");
        running.done = None;
        running.running = Some(RunningMarkerWire::default());
        assert_eq!(
            host_completion_verdict(&[running]).verdict,
            HostCompletionVerdictWire::Running
        );
        let mut failed = record(&path, "worker", "20261216120000");
        failed.done.as_mut().unwrap().outcome = Some("killed".into());
        assert_eq!(
            host_completion_verdict(&[failed]).verdict,
            HostCompletionVerdictWire::Failed
        );
        let mut lost = record(&path, "worker", "20261216120000");
        lost.done.as_mut().unwrap().outcome = Some("lost".into());
        assert_eq!(
            host_completion_verdict(&[lost]).verdict,
            HostCompletionVerdictWire::Failed
        );
        for outcome in ["plan_rejected", "rejected"] {
            let mut rejected = record(&path, "worker", "20261216120000");
            rejected.done.as_mut().unwrap().outcome = Some(outcome.to_string());
            let verdict = host_completion_verdict(&[rejected]);
            assert_eq!(verdict.verdict, HostCompletionVerdictWire::Failed);
            assert_eq!(verdict.outcome.as_deref(), Some(outcome));
        }
    }

    #[test]
    fn bare_waiting_is_reported_without_becoming_running() {
        let path = temp_dir("waiting");
        let mut waiting = record(&path, "worker", "20261216120000");
        waiting.done = None;
        waiting.running = None;
        waiting.waiting = Some(WaitingMarkerWire::default());
        let verdict = host_completion_verdict(&[waiting.clone()]);
        assert_eq!(verdict.verdict, HostCompletionVerdictWire::Unknown);
        assert!(verdict.waiting);

        waiting.pending_question = Some(Default::default());
        let verdict = host_completion_verdict(&[waiting]);
        assert_eq!(verdict.verdict, HostCompletionVerdictWire::NeedsYou);
        assert!(!verdict.waiting);
        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn pending_gate_and_finalizer_failure_take_precedence() {
        let gate = temp_dir("gate");
        fs::create_dir_all(&gate).unwrap();
        fs::write(gate.join(".sase_gate_pending"), "pending").unwrap();
        assert_eq!(
            host_completion_verdict(&[record(
                &gate,
                "worker",
                "20261216120000"
            )])
            .verdict,
            HostCompletionVerdictWire::NeedsYou
        );
        let outcome_gate = record(&gate, "worker", "20261216120000");
        let mut outcome_gate = outcome_gate;
        outcome_gate.done.as_mut().unwrap().outcome = Some("gated".into());
        assert_eq!(
            host_completion_verdict(&[outcome_gate]).verdict,
            HostCompletionVerdictWire::NeedsYou
        );
        fs::remove_file(gate.join(".sase_gate_pending")).unwrap();
        fs::write(gate.join("agent_meta.json"), r#"{"gate_id":"gate-1"}"#)
            .unwrap();
        assert_eq!(
            host_completion_verdict(&[record(
                &gate,
                "worker",
                "20261216120000"
            )])
            .verdict,
            HostCompletionVerdictWire::NeedsYou
        );
        let failed = temp_dir("finalizer-failed");
        write_finalizer_result(&failed, "failed");
        let mut failed_record = record(&failed, "worker", "20261216120000");
        failed_record
            .agent_meta
            .as_mut()
            .unwrap()
            .finalizer_status
            .as_mut()
            .unwrap()
            .status = Some("failed".into());
        assert_eq!(
            host_completion_verdict(&[failed_record]).verdict,
            HostCompletionVerdictWire::FinalizerFailed
        );
        let _ = fs::remove_dir_all(gate);
        let _ = fs::remove_dir_all(failed);
    }

    #[test]
    fn unreadable_finalizer_evidence_degrades_to_unknown() {
        let path = temp_dir("lost");
        fs::create_dir_all(&path).unwrap();
        assert_eq!(
            host_completion_verdict(&[record(
                &path,
                "worker",
                "20261216120000"
            )])
            .verdict,
            HostCompletionVerdictWire::Unknown
        );
        let _ = fs::remove_dir_all(path);
    }

    #[test]
    fn pending_gate_identity_populates_only_for_real_gate_turns() {
        use crate::agent_scan::wire::{
            AgentSessionTurnGateWire, AgentSessionTurnWire,
        };
        let path = temp_dir("pending-identity");
        fs::create_dir_all(&path).unwrap();
        fs::write(
            path.join("agent_meta.json"),
            r#"{"gate_id":"gate-1","gate_notification_id":"notif-1"}"#,
        )
        .unwrap();
        let mut gated = record(&path, "worker", "20261216120000");
        gated.done.as_mut().unwrap().outcome = Some("gated".into());
        gated.agent_meta.as_mut().unwrap().agent_session_turn =
            Some(AgentSessionTurnWire {
                kind: "gate".to_string(),
                id: Some("gate-1".to_string()),
                gate: Some(AgentSessionTurnGateWire {
                    notification_id: Some("notif-1".to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            });
        let verdict = host_completion_verdict(&[gated]);
        assert_eq!(verdict.verdict, HostCompletionVerdictWire::NeedsYou);
        assert_eq!(verdict.pending_gate_id.as_deref(), Some("gate-1"));
        assert_eq!(verdict.pending_notification_id.as_deref(), Some("notif-1"));

        let mut settled = record(&path, "worker", "20261216120000");
        settled.done.as_mut().unwrap().outcome = Some("completed".into());
        write_finalizer_result(&path, "success");
        let verdict = host_completion_verdict(&[settled]);
        assert_eq!(verdict.pending_gate_id, None);
        assert_eq!(verdict.pending_notification_id, None);

        let mut inherited = record(&path, "worker", "20261216120000");
        inherited.done.as_mut().unwrap().outcome = Some("gated".into());
        inherited.agent_meta.as_mut().unwrap().agent_session_turn =
            Some(AgentSessionTurnWire {
                kind: "monitor".to_string(),
                ..Default::default()
            });
        let verdict = host_completion_verdict(&[inherited]);
        assert_eq!(verdict.verdict, HostCompletionVerdictWire::NeedsYou);
        assert_eq!(verdict.pending_gate_id, None);
        assert_eq!(verdict.pending_notification_id, None);
        let _ = fs::remove_dir_all(path);
    }
}

#[cfg(test)]
#[path = "host_completion_liveness_tests.rs"]
mod liveness_tests;

#[cfg(test)]
#[path = "host_completion_gate_tests.rs"]
mod gate_tests;
