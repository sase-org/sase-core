//! Session commit-status projection.
//!
//! Pure and I/O-free: the host supplies already-normalized facts for one
//! stamped assignment and persists the returned record.

use std::collections::BTreeSet;

use super::reason::parse_no_commit_reason;
use super::wire::{
    AssignedBeadStateWire, CommitExpectationFactsWire,
    CommitExpectationModeWire, CommitExpectationStatusKindWire,
    CommitExpectationStatusWire, CommitExpectationTerminalWire,
    CommitMarkerFactWire, NoCommitReasonKindWire, NoCommitReasonWire,
    UnexplainedCauseWire, COMMIT_EXPECTATION_LIST_MAX_LEN,
    COMMIT_EXPECTATION_WIRE_SCHEMA_VERSION, QUALIFYING_COMMIT_METHODS,
};
use crate::finalizer::FinalizerError;

/// Whether one commit marker is a qualifying host-owned stitch.
///
/// Qualifying means a `create_commit`, `create_proposal`, or
/// `create_pull_request` row that records a commit or result, is not known
/// unpushed, is not superseded or settled, and is not in the beads sidecar.
/// `sdd_commit` bookkeeping rows never qualify.
pub fn classify_qualifying_commit(marker: &CommitMarkerFactWire) -> bool {
    QUALIFYING_COMMIT_METHODS.contains(&marker.method.trim())
        && marker.pushed != Some(false)
        && !marker.settled
        && marker.superseded_by.is_none()
        && !marker.beads_sidecar
        && marker_identity(marker).is_some()
}

/// Project one stamped assignment's commit-expectation status.
///
/// Precedence:
/// 1. an absent stamp is `not_expected`;
/// 2. a staged successor that inherits the stamp leaves the assignment
///    `pending`;
/// 3. evidence read errors give `unavailable`;
/// 4. a qualifying commit or an upheld deferral gives `met`;
/// 5. optional mode with neither gives `optional_none`;
/// 6. a dead chain gives `unexplained` with its terminal cause;
/// 7. a valid reason gives `explained`, after light adjudication against
///    the assigned bead;
/// 8. a missing or invalid reason gives `unexplained`.
pub fn project_session_commit_status(
    facts: &CommitExpectationFactsWire,
) -> Result<CommitExpectationStatusWire, FinalizerError> {
    validate_facts(facts)?;
    let mode = facts.mode;
    if mode == CommitExpectationModeWire::Absent {
        return Ok(status(
            CommitExpectationStatusKindWire::NotExpected,
            mode,
            "no commit expected",
        ));
    }
    if facts.terminal == CommitExpectationTerminalWire::HandoffPending {
        return Ok(status(
            CommitExpectationStatusKindWire::Pending,
            mode,
            "commit expectation pending: a successor inherits the assignment",
        ));
    }
    let errors: Vec<&str> = facts
        .evidence_errors
        .iter()
        .map(|error| error.trim())
        .filter(|error| !error.is_empty())
        .collect();
    if !errors.is_empty() {
        let error = errors.join("; ");
        let mut out = status(
            CommitExpectationStatusKindWire::Unavailable,
            mode,
            format!("commit expectation unavailable: {error}"),
        );
        out.error = Some(error);
        return Ok(out);
    }

    let commit_count = qualifying_commit_count(&facts.markers);
    let deferral_count = facts.upheld_deferrals.len() as u64;
    if commit_count > 0 || deferral_count > 0 {
        let mut out = status(
            CommitExpectationStatusKindWire::Met,
            mode,
            met_summary(commit_count, deferral_count),
        );
        out.commit_count = commit_count;
        out.deferral_count = deferral_count;
        return Ok(out);
    }
    if mode == CommitExpectationModeWire::Optional {
        return Ok(status(
            CommitExpectationStatusKindWire::OptionalNone,
            mode,
            "no commit (optional)",
        ));
    }

    let raw_reason = facts
        .no_commit_reason
        .as_deref()
        .map(str::trim)
        .filter(|raw| !raw.is_empty());
    let parsed = raw_reason.map(parse_no_commit_reason);
    if facts.terminal == CommitExpectationTerminalWire::DeadChain {
        let cause = facts
            .terminal_cause
            .as_deref()
            .map(str::trim)
            .filter(|cause| !cause.is_empty())
            .unwrap_or("a chain with no successor");
        let mut out = unexplained(
            mode,
            UnexplainedCauseWire::DeadChain,
            format!("ended at {cause}"),
        );
        if let Some(Ok(reason)) = parsed {
            attach_reason(&mut out, reason);
        }
        return Ok(out);
    }

    match parsed {
        None => Ok(unexplained(
            mode,
            UnexplainedCauseWire::MissingReason,
            "no qualifying commit and no NO_COMMIT_REASON",
        )),
        Some(Err(error)) => Ok(unexplained(
            mode,
            UnexplainedCauseWire::InvalidReason,
            format!("invalid NO_COMMIT_REASON: {error}"),
        )),
        Some(Ok(reason)) => Ok(adjudicate(facts, mode, reason)),
    }
}

fn adjudicate(
    facts: &CommitExpectationFactsWire,
    mode: CommitExpectationModeWire,
    reason: NoCommitReasonWire,
) -> CommitExpectationStatusWire {
    let bead = facts.assigned_bead.as_ref();
    if reason.kind.is_loud() {
        if let Some(bead) = bead.filter(|bead| bead.closed_by_session) {
            let mut out = unexplained(
                mode,
                UnexplainedCauseWire::ContradictedReason,
                format!(
                    "NO_COMMIT_REASON says {}, but this session closed its assigned bead {}",
                    reason.kind.as_str(),
                    bead.id
                ),
            );
            attach_reason(&mut out, reason);
            return out;
        }
    }
    let mut warnings = Vec::new();
    if reason.kind == NoCommitReasonKindWire::AlreadyDone {
        if let Some(bead) =
            bead.filter(|bead| bead.state == AssignedBeadStateWire::Open)
        {
            warnings.push(format!(
                "assigned bead {} is still open although NO_COMMIT_REASON says already_done",
                bead.id
            ));
        }
    }
    let mut out = status(
        CommitExpectationStatusKindWire::Explained,
        mode,
        format!("NO COMMIT ({}): {}", reason.kind.as_str(), reason.detail),
    );
    out.loud = reason.kind.is_loud();
    out.warnings = warnings;
    attach_reason(&mut out, reason);
    out
}

fn validate_facts(
    facts: &CommitExpectationFactsWire,
) -> Result<(), FinalizerError> {
    if facts.schema_version != COMMIT_EXPECTATION_WIRE_SCHEMA_VERSION {
        return Err(FinalizerError::validation(format!(
            "commit expectation facts schema_version must be {COMMIT_EXPECTATION_WIRE_SCHEMA_VERSION}, got {}",
            facts.schema_version
        )));
    }
    for (field, len) in [
        ("markers", facts.markers.len()),
        ("upheld_deferrals", facts.upheld_deferrals.len()),
        ("evidence_errors", facts.evidence_errors.len()),
    ] {
        if len > COMMIT_EXPECTATION_LIST_MAX_LEN {
            return Err(FinalizerError::validation(format!(
                "{field} has {len} entries; maximum is {COMMIT_EXPECTATION_LIST_MAX_LEN}"
            )));
        }
    }
    if let Some(bead) = facts.assigned_bead.as_ref() {
        if bead.id.trim().is_empty() {
            return Err(FinalizerError::validation(
                "assigned_bead.id must not be empty",
            ));
        }
    }
    Ok(())
}

/// Count distinct qualifying commits; copied markers count once.
fn qualifying_commit_count(markers: &[CommitMarkerFactWire]) -> u64 {
    markers
        .iter()
        .filter(|marker| classify_qualifying_commit(marker))
        .filter_map(|marker| {
            let identity = marker_identity(marker)?;
            Some((marker.cwd.as_deref().unwrap_or("").trim(), identity))
        })
        .collect::<BTreeSet<_>>()
        .len() as u64
}

fn marker_identity(marker: &CommitMarkerFactWire) -> Option<&str> {
    [marker.commit_sha.as_deref(), marker.result.as_deref()]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|value| !value.is_empty())
}

fn met_summary(commit_count: u64, deferral_count: u64) -> String {
    let mut parts = Vec::new();
    if commit_count > 0 {
        parts.push(plural(commit_count, "commit"));
    }
    if deferral_count > 0 {
        parts.push(plural(deferral_count, "upheld deferral"));
    }
    format!("commit expectation met: {}", parts.join(", "))
}

fn plural(count: u64, noun: &str) -> String {
    if count == 1 {
        format!("1 {noun}")
    } else {
        format!("{count} {noun}s")
    }
}

fn status(
    kind: CommitExpectationStatusKindWire,
    mode: CommitExpectationModeWire,
    summary: impl Into<String>,
) -> CommitExpectationStatusWire {
    CommitExpectationStatusWire {
        schema_version: COMMIT_EXPECTATION_WIRE_SCHEMA_VERSION,
        status: kind,
        mode,
        loud: false,
        commit_count: 0,
        deferral_count: 0,
        reason_kind: None,
        detail: None,
        warnings: Vec::new(),
        cause_code: None,
        cause: None,
        error: None,
        summary: summary.into(),
    }
}

fn unexplained(
    mode: CommitExpectationModeWire,
    code: UnexplainedCauseWire,
    cause: impl Into<String>,
) -> CommitExpectationStatusWire {
    let cause = cause.into();
    let mut out = status(
        CommitExpectationStatusKindWire::Unexplained,
        mode,
        format!("NO COMMIT (unexplained): {cause}"),
    );
    out.loud = true;
    out.cause_code = Some(code);
    out.cause = Some(cause);
    out
}

fn attach_reason(
    out: &mut CommitExpectationStatusWire,
    reason: NoCommitReasonWire,
) {
    out.reason_kind = Some(reason.kind);
    out.detail = Some(reason.detail);
}
