//! Readopted-monitor supersession decision for session waits.
//!
//! A failed agent turn that staged a monitor, whose host adoption was held
//! and later readopted, stays `failed` on disk. When that readopted monitor
//! finishes successfully with no follow-up owed, a wait on the session
//! should succeed while the exact turn still reports its own failure.
//!
//! This module owns the pure policy. Hosts gather typed observations from
//! durable markers (starter `done.json`, staged record, adopted receipt,
//! staged response, monitor terminal markers); this decision only compares
//! those observations. Filesystem reads stay in the Python adapter.

use chrono::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value as JsonValue};

use super::validate::{
    validate_staged_handoff, validate_staged_handoff_receipt,
    StagedHandoffError,
};
use super::wire::{
    StagedHandoffKindWire, StagedHandoffReceiptWire, StagedHandoffWire,
    STAGED_HANDOFF_OUTCOME_ADOPTED, STAGED_HANDOFF_WIRE_SCHEMA_VERSION,
};

/// Typed host observations for one readopted-monitor supersession check.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadoptedMonitorRequestWire {
    pub schema_version: u32,
    pub starter_name: String,
    pub starter_timestamp: String,
    pub starter_project: String,
    pub starter_session: String,
    pub starter_artifact_dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starter_parent_timestamp: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starter_finished_at: Option<f64>,
    pub starter_outcome: String,
    pub starter_has_done_marker: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub starter_turn_kind: Option<String>,
    #[serde(default)]
    pub starter_remote: bool,
    pub stage_record: StagedHandoffWire,
    pub receipt: StagedHandoffReceiptWire,
    pub response_present: bool,
    pub response_partial: bool,
    pub monitor_id: String,
    pub monitor_artifact_dir: String,
    pub monitor_parent_timestamp: String,
    pub monitor_project: String,
    pub monitor_session: String,
    pub monitor_has_done_marker: bool,
    pub monitor_state: String,
    pub monitor_settled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monitor_exit_code: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monitor_next_action: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monitor_completion_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monitor_followup_outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monitor_followup_agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monitor_followup_error: Option<String>,
    #[serde(default)]
    pub monitor_remote: bool,
}

/// Decision for one readopted-monitor supersession check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadoptedMonitorDecisionWire {
    pub schema_version: u32,
    pub supersede_starter: bool,
    pub reason: String,
}

/// Decide whether a readopted monitor supersedes its failed starter.
pub fn evaluate_readopted_monitor_supersession(
    request: ReadoptedMonitorRequestWire,
) -> Result<ReadoptedMonitorDecisionWire, StagedHandoffError> {
    decide(&request)
}

fn decide(
    request: &ReadoptedMonitorRequestWire,
) -> Result<ReadoptedMonitorDecisionWire, StagedHandoffError> {
    let decided = |supersede: bool, reason: &str| {
        Ok::<ReadoptedMonitorDecisionWire, StagedHandoffError>(
            ReadoptedMonitorDecisionWire {
                schema_version: STAGED_HANDOFF_WIRE_SCHEMA_VERSION,
                supersede_starter: supersede,
                reason: reason.to_string(),
            },
        )
    };

    if request.schema_version != STAGED_HANDOFF_WIRE_SCHEMA_VERSION {
        return Err(StagedHandoffError::UnsupportedSchema(
            request.schema_version,
        ));
    }

    // Reuse existing record and receipt contracts before trusting any field.
    let stage_value =
        serde_json::to_value(&request.stage_record).map_err(|error| {
            StagedHandoffError::Invalid(format!(
                "unable to re-encode stage record: {error}"
            ))
        })?;
    validate_staged_handoff(&stage_value)?;
    let receipt_value =
        serde_json::to_value(&request.receipt).map_err(|error| {
            StagedHandoffError::Invalid(format!(
                "unable to re-encode receipt: {error}"
            ))
        })?;
    validate_staged_handoff_receipt(&receipt_value)?;

    // Starter must be a local agent turn with a real failed marker.
    if request.starter_remote {
        return decided(false, "starter_is_remote");
    }
    if !request.starter_has_done_marker {
        return decided(false, "starter_has_no_done_marker");
    }
    if request.starter_outcome != "failed" {
        return decided(false, "starter_outcome_not_failed");
    }
    if request.starter_turn_kind.is_some() {
        return decided(false, "starter_is_not_an_agent_turn");
    }
    if request.starter_name.trim().is_empty()
        || request.starter_timestamp.trim().is_empty()
        || request.starter_project.trim().is_empty()
        || request.starter_session.trim().is_empty()
        || request.starter_artifact_dir.trim().is_empty()
    {
        return decided(false, "starter_identity_incomplete");
    }
    let finished_at = match request.starter_finished_at {
        Some(value) if value.is_finite() && value > 0.0 => value,
        _ => return decided(false, "starter_finished_at_missing"),
    };

    // Monitor must be a local terminal child in the same generation.
    if request.monitor_remote {
        return decided(false, "monitor_is_remote");
    }
    if !request.monitor_has_done_marker {
        return decided(false, "monitor_has_no_done_marker");
    }
    if request.monitor_id.trim().is_empty()
        || request.monitor_artifact_dir.trim().is_empty()
        || request.monitor_parent_timestamp.trim().is_empty()
        || request.monitor_project.trim().is_empty()
        || request.monitor_session.trim().is_empty()
    {
        return decided(false, "monitor_identity_incomplete");
    }
    if request.monitor_parent_timestamp != request.starter_timestamp {
        return decided(false, "monitor_not_parented_to_starter");
    }
    if request.monitor_project != request.starter_project {
        return decided(false, "project_mismatch");
    }
    if request.monitor_session != request.starter_session {
        return decided(false, "session_mismatch");
    }
    if request.monitor_state != "completed" {
        return decided(false, "monitor_state_not_completed");
    }
    if !request.monitor_settled {
        return decided(false, "monitor_not_settled");
    }
    if request.monitor_exit_code != Some(0) {
        return decided(false, "monitor_exit_not_zero");
    }
    if request
        .monitor_next_action
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty())
    {
        return decided(false, "monitor_next_action_owed");
    }
    if request
        .monitor_completion_ref
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty())
    {
        return decided(false, "monitor_completion_owed");
    }
    if request
        .monitor_followup_outcome
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty())
    {
        return decided(false, "monitor_followup_present");
    }
    if request
        .monitor_followup_agent
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty())
    {
        return decided(false, "monitor_followup_agent_present");
    }
    if request
        .monitor_followup_error
        .as_deref()
        .is_some_and(|value| !value.trim().is_empty())
    {
        return decided(false, "monitor_followup_error_present");
    }

    // Stage must be a monitor stage; receipt must be an adopted receipt for
    // the same stage.
    if request.stage_record.kind != StagedHandoffKindWire::Monitor {
        return decided(false, "stage_kind_not_monitor");
    }
    if request.stage_record.staged_id != request.receipt.staged_id {
        return decided(false, "stage_receipt_id_mismatch");
    }
    if request.receipt.outcome != STAGED_HANDOFF_OUTCOME_ADOPTED {
        return decided(false, "receipt_not_adopted");
    }
    // Receipt authorization reuses the existing contract: held or mismatched
    // receipts never authorize.
    let authorizes = super::validate::receipt_authorizes(
        &receipt_value,
        &request.stage_record.staged_id,
    )?;
    if !authorizes {
        return decided(false, "receipt_does_not_authorize_stage");
    }

    // Receipt refs must identify this exact monitor by ID and directory.
    let refs = &request.receipt.refs;
    let ref_staged_id = string_ref(refs, "staged_id");
    let ref_monitor_id = string_ref(refs, "monitor_id");
    let ref_member_dir = string_ref(refs, "member_artifacts_dir");
    if ref_staged_id.as_deref() != Some(request.stage_record.staged_id.as_str())
    {
        return decided(false, "receipt_refs_stage_mismatch");
    }
    if ref_monitor_id.as_deref() != Some(request.monitor_id.as_str()) {
        return decided(false, "receipt_refs_monitor_mismatch");
    }
    let ref_member_dir = match ref_member_dir {
        Some(value) if !value.trim().is_empty() => value,
        _ => return decided(false, "receipt_refs_member_dir_missing"),
    };
    if !paths_equal(&ref_member_dir, &request.monitor_artifact_dir) {
        return decided(false, "receipt_refs_member_dir_mismatch");
    }

    // Stage payload must agree on the same monitor and starter identity.
    // Never follow a receipt path to discover members: both sides were
    // already paired by parent timestamp, and every path is compared here.
    let payload = &request.stage_record.payload;
    let stage_monitor_id = payload
        .get("monitor_id")
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if stage_monitor_id != Some(request.monitor_id.as_str()) {
        return decided(false, "stage_payload_monitor_mismatch");
    }
    let stage_member_dir = payload
        .get("member_artifacts_dir")
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    match stage_member_dir {
        Some(value) if paths_equal(value, &request.monitor_artifact_dir) => {}
        _ => return decided(false, "stage_payload_member_dir_mismatch"),
    }
    let stage_starter_dir = payload
        .get("starter")
        .and_then(JsonValue::as_object)
        .and_then(|starter| starter.get("artifacts_dir"))
        .and_then(JsonValue::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    match stage_starter_dir {
        Some(value) if paths_equal(value, &request.starter_artifact_dir) => {}
        _ => return decided(false, "stage_payload_starter_mismatch"),
    }

    // Recovery must be proven after the failure: the stage predates the
    // starter's finished_at and adoption follows it. An adoption recorded
    // before a later failure cannot clear that failure.
    let stage_created = parse_rfc3339(&request.stage_record.created_at)
        .ok_or_else(|| {
            StagedHandoffError::Invalid(format!(
                "stage created_at is not RFC3339: {:?}",
                request.stage_record.created_at
            ))
        })?;
    let adopted_at =
        parse_rfc3339(&request.receipt.adopted_at).ok_or_else(|| {
            StagedHandoffError::Invalid(format!(
                "receipt adopted_at is not RFC3339: {:?}",
                request.receipt.adopted_at
            ))
        })?;
    if stage_created.timestamp_millis() as f64 / 1000.0 >= finished_at {
        return decided(false, "stage_does_not_predate_failure");
    }
    if adopted_at.timestamp_millis() as f64 / 1000.0 <= finished_at {
        return decided(false, "adoption_does_not_follow_failure");
    }

    // The saved stage response distinguishes a completed provider reply
    // from a failed provider's recovery fallback. A missing or partial
    // response leaves the failure in place.
    if !request.response_present {
        return decided(false, "stage_response_missing");
    }
    if request.response_partial {
        return decided(false, "stage_response_partial");
    }

    decided(true, "readopted_monitor_completed")
}

fn string_ref(refs: &Map<String, JsonValue>, key: &str) -> Option<String> {
    refs.get(key)
        .and_then(JsonValue::as_str)
        .map(|value| {
            // Receipt refs only carry non-empty strings by contract, but trim
            // here so whitespace never authorizes a member.
            value.trim().to_string()
        })
        .filter(|value| !value.is_empty())
}

fn paths_equal(left: &str, right: &str) -> bool {
    // Both sides arrive canonicalized from Python's artifact_dir_key, which
    // resolves symlinked parents. Trim one trailing slash so a stored path
    // with or without it still matches; any deeper difference stays a miss.
    let left = left.trim();
    let right = right.trim();
    if left.is_empty() || right.is_empty() {
        return false;
    }
    let left = left.strip_suffix('/').unwrap_or(left);
    let right = right.strip_suffix('/').unwrap_or(right);
    left == right
}

fn parse_rfc3339(value: &str) -> Option<DateTime<chrono::FixedOffset>> {
    DateTime::parse_from_rfc3339(value).ok()
}
