//! Per-bead classification plus the `reduce_stranded_work` entry point.
//!
//! Rule order per candidate bead: owner, delegation, unknown, settle grace,
//! then the stranded cause precedence list. See the epic plan
//! `plan:202610/stranded_epic_work.md` for the full contract.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use chrono::DateTime;

use crate::staged_handoff::{
    evaluate_inactive_stage, InactiveStageEvidenceValidityWire,
};

use super::propagate::apply_stranded_propagation;
use super::wire::{
    StrandedWorkBeadFactsWire, StrandedWorkInputWire,
    StrandedWorkMemberFactsWire, StrandedWorkReportWire,
    StrandedWorkVerdictWire, STRANDED_CAUSE_CHILD_LANDED,
    STRANDED_CAUSE_CLOSE_FAILED, STRANDED_CAUSE_FAILED,
    STRANDED_CAUSE_FOLLOWUP_FAILED, STRANDED_CAUSE_KEPT, STRANDED_CAUSE_LOST,
    STRANDED_CAUSE_STOPPED, STRANDED_CAUSE_UNCLOSED, STRANDED_OWNER_RELAUNCH,
    STRANDED_STATE_BLOCKED, STRANDED_STATE_DELEGATED, STRANDED_STATE_OWNED,
    STRANDED_STATE_SETTLING, STRANDED_STATE_STRANDED, STRANDED_STATE_UNKNOWN,
    STRANDED_UNKNOWN_NO_RECORDS, STRANDED_UNKNOWN_RECORDS_UNAVAILABLE,
    STRANDED_WORK_WIRE_SCHEMA_VERSION,
};

/// Lifecycles with no terminal marker: still outstanding, or never classified.
/// `unknown` counts as non-terminal: it carries no done marker, so a live or
/// remote `unknown` member owns the bead (never contradict ACE), while a dead
/// local one is `lost` rather than silently unowned.
fn is_non_terminal_lifecycle(lifecycle: &str) -> bool {
    matches!(
        lifecycle,
        "starting" | "running" | "asking" | "waiting" | "queued" | "unknown"
    )
}

/// Follow-up outcomes that leave nothing to resume: the follow-up errored,
/// launched degraded, could not launch, or settled lost/stopped without a
/// successor.
fn is_failed_followup_outcome(outcome: &str) -> bool {
    matches!(
        outcome,
        "error"
            | "errored"
            | "failed"
            | "degraded"
            | "launched_degraded"
            | "not_launchable"
            | "lost"
            | "stopped"
    )
}

/// Lowercase, trimmed, with `-` folded to `_` so `launched-degraded` and
/// `launched_degraded` compare equal.
fn normalize_token(value: &str) -> String {
    value.trim().to_lowercase().replace('-', "_")
}

/// Normalize an optional wire string; blank becomes absent.
fn normalize_optional(value: &Option<String>) -> Option<String> {
    value
        .as_deref()
        .map(normalize_token)
        .filter(|normed| !normed.is_empty())
}

/// Normalize a required wire string for comparison.
fn normalize_field(value: &str) -> String {
    normalize_token(value)
}

/// Recency key: `ended_at`, falling back to `started_at`. Members without
/// either timestamp sort before every timestamped member.
fn member_recency(member: &StrandedWorkMemberFactsWire) -> f64 {
    member
        .ended_at
        .or(member.started_at)
        .unwrap_or(f64::NEG_INFINITY)
}

/// Single member-ordering comparator: greatest recency (`ended_at`, else
/// `started_at`) wins; on a tie the member that started later wins; only then
/// does the name decide, for determinism.
///
/// A session root mirrors its final member's done marker with the same
/// `finished_at`, so ties on `ended_at` are expected. The root always starts
/// before its successors, so the later-started member is the real last turn.
/// A root whose own marker ends up later than its last member's is handled
/// before this ordering applies: see [`root_steps_aside`].
fn cmp_member_recency(
    left: &StrandedWorkMemberFactsWire,
    right: &StrandedWorkMemberFactsWire,
) -> Ordering {
    member_recency(left)
        .total_cmp(&member_recency(right))
        .then_with(|| {
            left.started_at
                .unwrap_or(f64::NEG_INFINITY)
                .total_cmp(&right.started_at.unwrap_or(f64::NEG_INFINITY))
        })
        .then_with(|| left.name.cmp(&right.name))
}

fn is_agent_turn(member: &StrandedWorkMemberFactsWire) -> bool {
    normalize_field(&member.turn_kind) == "agent"
}

/// Trimmed link value; blank becomes absent. Links compare exactly.
fn link_value(value: &Option<String>) -> Option<&str> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

/// A finished session root: role `root`, no parent, and a terminal
/// lifecycle.
fn is_finished_root(member: &StrandedWorkMemberFactsWire) -> bool {
    normalize_optional(&member.role).as_deref() == Some("root")
        && link_value(&member.parent_timestamp).is_none()
        && !is_non_terminal_lifecycle(&normalize_field(&member.lifecycle))
}

/// Whether `member`'s recorded parent chain leads to `root` inside one
/// session. A missing, ambiguous, or cyclic link proves nothing.
fn descends_from_root(
    member: &StrandedWorkMemberFactsWire,
    root: &StrandedWorkMemberFactsWire,
    members: &[StrandedWorkMemberFactsWire],
) -> bool {
    let Some(session) = link_value(&root.session) else {
        return false;
    };
    if link_value(&member.session) != Some(session) {
        return false;
    }
    let mut current = member;
    let mut seen = BTreeSet::new();
    while let Some(parent) = link_value(&current.parent_timestamp) {
        if !seen.insert(parent) {
            return false;
        }
        let mut matches = members.iter().filter(|candidate| {
            link_value(&candidate.session) == Some(session)
                && link_value(&candidate.artifact_timestamp) == Some(parent)
        });
        let Some(next) = matches.next() else {
            return false;
        };
        if matches.next().is_some() {
            return false;
        }
        if std::ptr::eq(next, root) {
            return true;
        }
        current = next;
    }
    false
}

/// Whether a finished root yields to a later member of its own generation.
///
/// A root's done marker can be stamped after its last member finished, so its
/// `ended_at` does not say that it ran last. The parent chain does.
fn root_steps_aside(
    member: &StrandedWorkMemberFactsWire,
    members: &[StrandedWorkMemberFactsWire],
    yields_to: fn(&StrandedWorkMemberFactsWire) -> bool,
) -> bool {
    is_finished_root(member)
        && members.iter().any(|other| {
            !other.strand_stood_down
                && yields_to(other)
                && descends_from_root(other, member, members)
        })
}

/// Newest member that ran, by the single member-ordering rule, so shuffled
/// input still reduces identically. A finished root yields to any linked
/// member, so it cannot hide a failed monitor or gate follow-up.
fn newest_member(
    members: &[StrandedWorkMemberFactsWire],
) -> Option<&StrandedWorkMemberFactsWire> {
    members
        .iter()
        .filter(|member| !member.strand_stood_down)
        .filter(|member| !root_steps_aside(member, members, |_| true))
        .max_by(|left, right| cmp_member_recency(left, right))
}

/// Newest member that ran and whose turn kind is `agent`, by the single
/// member-ordering rule. A finished root yields only to a linked agent turn:
/// with just a gate or monitor after it, the root is the last agent.
fn newest_agent_member(
    members: &[StrandedWorkMemberFactsWire],
) -> Option<&StrandedWorkMemberFactsWire> {
    members
        .iter()
        .filter(|member| !member.strand_stood_down && is_agent_turn(member))
        .filter(|member| !root_steps_aside(member, members, is_agent_turn))
        .max_by(|left, right| cmp_member_recency(left, right))
}

/// Owner kind for one member, or `None` when it owns nothing.
///
/// First match wins: `finalizing`, remaining `handoff`, `recovery`, a *live*
/// monitor/gate (active turn state or in-flight follow-up), then the lifecycle
/// rule. A core-confirmed inactive stage suppresses only that member's stale
/// handoff and synthetic staged-monitor ownership. `starting` and `unknown`
/// lifecycles report as `running`: both mean execution in flight, and the
/// owner vocabulary has no finer word for them.
///
/// A monitor or gate whose follow-up launched needs no special case here: a
/// live successor owns the bead through this same rule, which is exactly what
/// "passes ownership to `followup_agent`" means. A done member that still
/// reports `followup_pending` does not own once its process is gone: that
/// stale `next_action` is an abandoned follow-up, and settlement grace plus
/// stranded causes take over. A queued successor owns through its own member
/// facts.
fn owner_kind(member: &StrandedWorkMemberFactsWire) -> Option<String> {
    // A terminal hold is recovery evidence, not an active handoff. A real
    // successor has its own member facts and still wins through `bead_owner`.
    if member.workspace_retention {
        return None;
    }
    if member.finalizing {
        return Some("finalizing".to_string());
    }
    let staged_record_present =
        normalize_optional(&member.staged_handoff).is_some();
    let receipt_present =
        normalize_optional(&member.staged_receipt_outcome).is_some();
    let inactive_stage_decision = member
        .inactive_stage
        .as_ref()
        .filter(|facts| {
            !member.remote
                && (!staged_record_present
                    || facts.stage_validity
                        == InactiveStageEvidenceValidityWire::Valid)
                && (!receipt_present
                    || facts.receipt_validity
                        == InactiveStageEvidenceValidityWire::Valid)
                && (staged_record_present || receipt_present)
        })
        .and_then(|facts| evaluate_inactive_stage(facts.clone()).ok());
    let inactive_stage = inactive_stage_decision
        .as_ref()
        .is_some_and(|decision| decision.inactive);
    let failed_origin_stage_inactive =
        inactive_stage_decision.as_ref().is_some_and(|decision| {
            decision.inactive
                && matches!(
                    decision.reason.as_str(),
                    "origin_failed" | "origin_failed_receipt_only"
                )
        });
    let member_live =
        !failed_origin_stage_inactive && (member.process_live || member.remote);

    // Ignore all stale ownership markers together once the shared policy
    // confirms that this stage is inactive. Keep finalization and recovery
    // above/below this branch so their independent ownership still wins.
    if !inactive_stage {
        let handoff = normalize_optional(&member.pending_handoff);
        if handoff.is_some() || member.handoff_inflight {
            return Some("handoff".to_string());
        }
        // A staged record means a handoff is in flight and owns the bead like
        // a handoff until delivered. Malformed state remains conservative.
        if staged_record_present {
            let delivered = member.staged_delivered
                && normalize_optional(&member.staged_receipt_outcome)
                    .as_deref()
                    == Some("adopted");
            if !delivered {
                return Some("handoff".to_string());
            }
        }
        if let Some(outcome) =
            normalize_optional(&member.staged_receipt_outcome)
        {
            if outcome != "adopted" {
                return Some("handoff".to_string());
            }
        }
    }
    if member.recovery_in_flight {
        return Some("recovery".to_string());
    }
    let turn_kind = normalize_field(&member.turn_kind);
    if turn_kind == "monitor" || turn_kind == "gate" {
        // Bound ownership to delivery/recovery facts: a live process (or
        // remote member) with an active turn state or in-flight follow-up
        // still owns. A dead member with a stale turn_state or abandoned
        // `followup_pending` does not; classify_bead then applies settle
        // grace and stranded causes.
        let live = member_live;
        if live {
            let turn_state = normalize_optional(&member.turn_state);
            if matches!(
                turn_state.as_deref(),
                Some("running") | Some("pending") | Some("settling")
            ) || member.followup_pending
            {
                return Some(turn_kind);
            }
        }
    }
    let lifecycle = normalize_field(&member.lifecycle);
    if is_non_terminal_lifecycle(&lifecycle) && member_live {
        if lifecycle == "asking"
            || lifecycle == "waiting"
            || lifecycle == "queued"
        {
            return Some(lifecycle);
        }
        return Some("running".to_string());
    }
    None
}

/// Newest qualifying member plus its owner kind, if any own the bead.
/// Uses the single member-ordering rule.
fn bead_owner(
    members: &[StrandedWorkMemberFactsWire],
) -> Option<(&StrandedWorkMemberFactsWire, String)> {
    members
        .iter()
        .filter_map(|member| owner_kind(member).map(|kind| (member, kind)))
        .max_by(|left, right| cmp_member_recency(left.0, right.0))
}

/// Direct children of a bead, candidates and context alike.
fn child_beads<'a>(
    beads: &'a [StrandedWorkBeadFactsWire],
    id: &str,
) -> Vec<&'a StrandedWorkBeadFactsWire> {
    beads
        .iter()
        .filter(|bead| bead.parent_id.as_deref() == Some(id))
        .collect()
}

/// Launched child epics: the delegation targets, sorted.
fn launched_child_epics(
    beads: &[StrandedWorkBeadFactsWire],
    id: &str,
) -> Vec<String> {
    let mut delegates = BTreeSet::new();
    for child in child_beads(beads, id) {
        if normalize_field(&child.kind) != "epic" {
            continue;
        }
        if matches!(
            normalize_field(&child.status).as_str(),
            "in_progress" | "claimed"
        ) {
            delegates.insert(child.id.clone());
        }
    }
    delegates.into_iter().collect()
}

/// Latest activity: the maximum of members' recency and closed children's
/// `closed_at`. `None` when nothing carries a timestamp.
fn activity_since(
    bead: &StrandedWorkBeadFactsWire,
    beads: &[StrandedWorkBeadFactsWire],
) -> Option<f64> {
    let mut since: Option<f64> = None;
    for member in &bead.members {
        let recency = member.ended_at.or(member.started_at);
        since = match (since, recency) {
            (Some(current), Some(next)) => Some(current.max(next)),
            (None, next) => next,
            (current, None) => current,
        };
    }
    for child in child_beads(beads, &bead.id) {
        if let Some(closed_at) = child.closed_at {
            since =
                Some(since.map_or(closed_at, |current| current.max(closed_at)));
        }
    }
    since
}

/// True when a closed child epic landed with no newer agent turn after it:
/// the child carries the work, but the phase is still open.
fn is_child_landed(
    bead: &StrandedWorkBeadFactsWire,
    beads: &[StrandedWorkBeadFactsWire],
) -> bool {
    for child in child_beads(beads, &bead.id) {
        if normalize_field(&child.kind) != "epic" {
            continue;
        }
        let closed = normalize_field(&child.status) == "closed"
            || child.closed_at.is_some();
        if !closed {
            continue;
        }
        let landed_at = child.closed_at.unwrap_or(f64::NEG_INFINITY);
        let newer_agent = bead.members.iter().any(|member| {
            !member.strand_stood_down
                && is_agent_turn(member)
                && member_recency(member) > landed_at
        });
        if !newer_agent {
            return true;
        }
    }
    false
}

/// Stranded cause for a bead with no owner, no delegate, and cold activity.
/// First match wins over the precedence list.
fn stranded_cause(
    bead: &StrandedWorkBeadFactsWire,
    beads: &[StrandedWorkBeadFactsWire],
) -> &'static str {
    if let Some(newest) = newest_member(&bead.members) {
        let turn_kind = normalize_field(&newest.turn_kind);
        if turn_kind == "monitor" || turn_kind == "gate" {
            if let Some(outcome) = normalize_optional(&newest.followup_outcome)
            {
                if is_failed_followup_outcome(&outcome) {
                    return STRANDED_CAUSE_FOLLOWUP_FAILED;
                }
            } else if newest.followup_pending {
                // Stale next_action, never recorded an outcome: the
                // follow-up was abandoned rather than launched.
                return STRANDED_CAUSE_FOLLOWUP_FAILED;
            }
        }
    }
    if bead.completion_failure.is_some() {
        return STRANDED_CAUSE_FAILED;
    }
    if let Some(latest) = newest_agent_member(&bead.members) {
        let lifecycle = normalize_field(&latest.lifecycle);
        if lifecycle == "failed" {
            return STRANDED_CAUSE_FAILED;
        }
        if lifecycle == "stopped" {
            return STRANDED_CAUSE_STOPPED;
        }
        if is_non_terminal_lifecycle(&lifecycle)
            && !latest.process_live
            && !latest.remote
        {
            return STRANDED_CAUSE_LOST;
        }
        if is_child_landed(bead, beads) {
            return STRANDED_CAUSE_CHILD_LANDED;
        }
        match normalize_optional(&latest.declared_bead_action).as_deref() {
            Some("close") => return STRANDED_CAUSE_CLOSE_FAILED,
            Some("keep") => return STRANDED_CAUSE_KEPT,
            _ => {}
        }
    } else if is_child_landed(bead, beads) {
        return STRANDED_CAUSE_CHILD_LANDED;
    }
    STRANDED_CAUSE_UNCLOSED
}

fn classify_bead(
    input: &StrandedWorkInputWire,
    bead: &StrandedWorkBeadFactsWire,
) -> StrandedWorkVerdictWire {
    let latest_agent = newest_agent_member(&bead.members);
    let mut verdict = StrandedWorkVerdictWire {
        bead_id: bead.id.clone(),
        kind: bead.kind.clone(),
        state: String::new(),
        reason: None,
        owner: None,
        delegates: Vec::new(),
        session: bead.assignee.clone(),
        last_turn: bead
            .completion_failure
            .as_ref()
            .map(|failure| failure.agent_name.clone())
            .or_else(|| latest_agent.map(|member| member.name.clone())),
        last_turn_artifact_dir: bead
            .completion_failure
            .as_ref()
            .map(|failure| failure.artifact_dir.clone())
            .or_else(|| latest_agent.map(|member| member.artifact_dir.clone())),
        completion_failure: bead.completion_failure.clone(),
        declared_bead_action: latest_agent
            .and_then(|member| member.declared_bead_action.clone()),
        since: activity_since(bead, &input.beads),
        parent_id: bead.parent_id.clone(),
        blocked_by: Vec::new(),
        blocks: Vec::new(),
    };
    if verdict.last_turn_artifact_dir.as_deref() == Some("") {
        verdict.last_turn_artifact_dir = None;
    }

    if let Some((owner, kind)) = bead_owner(&bead.members) {
        verdict.state = STRANDED_STATE_OWNED.to_string();
        verdict.reason = Some(kind);
        verdict.owner = Some(owner.name.clone());
        return verdict;
    }

    if bead.relaunch_in_flight {
        verdict.state = STRANDED_STATE_OWNED.to_string();
        verdict.reason = Some(STRANDED_OWNER_RELAUNCH.to_string());
        verdict.owner = bead.assignee.clone();
        return verdict;
    }

    let delegates = launched_child_epics(&input.beads, &bead.id);
    if !delegates.is_empty() {
        verdict.state = STRANDED_STATE_DELEGATED.to_string();
        verdict.delegates = delegates;
        return verdict;
    }

    if bead.members.is_empty() && bead.completion_failure.is_none() {
        verdict.state = STRANDED_STATE_UNKNOWN.to_string();
        verdict.reason = Some(
            if bead.records_available {
                STRANDED_UNKNOWN_NO_RECORDS
            } else {
                STRANDED_UNKNOWN_RECORDS_UNAVAILABLE
            }
            .to_string(),
        );
        return verdict;
    }

    if let Some(failed_at) = bead
        .completion_failure
        .as_ref()
        .and_then(|failure| {
            DateTime::parse_from_rfc3339(&failure.failed_at).ok()
        })
        .map(|timestamp| timestamp.timestamp_millis() as f64 / 1_000.0)
    {
        verdict.since = Some(
            verdict
                .since
                .map_or(failed_at, |since| since.max(failed_at)),
        );
    }
    if let Some(since) = verdict.since {
        if input.now - since < input.settle_grace_seconds {
            verdict.state = STRANDED_STATE_SETTLING.to_string();
            return verdict;
        }
    }

    verdict.state = STRANDED_STATE_STRANDED.to_string();
    verdict.reason = Some(stranded_cause(bead, &input.beads).to_string());
    verdict
}

/// Map bead and session-member facts to per-bead verdicts with ancestor
/// propagation. Verdicts come out sorted by bead id; `stranded_ids` and
/// `blocked_ids` are sorted.
pub fn reduce_stranded_work(
    input: &StrandedWorkInputWire,
) -> StrandedWorkReportWire {
    let mut verdicts: Vec<StrandedWorkVerdictWire> = input
        .beads
        .iter()
        .filter(|bead| {
            bead.candidate
                || (normalize_field(&bead.status) == "open"
                    && bead.completion_failure.is_some())
        })
        .map(|bead| classify_bead(input, bead))
        .collect();
    apply_stranded_propagation(&mut verdicts, &input.beads);
    verdicts.sort_by(|left, right| left.bead_id.cmp(&right.bead_id));
    let mut stranded_ids = Vec::new();
    let mut blocked_ids = Vec::new();
    for verdict in &verdicts {
        if verdict.state == STRANDED_STATE_STRANDED {
            stranded_ids.push(verdict.bead_id.clone());
        } else if verdict.state == STRANDED_STATE_BLOCKED {
            blocked_ids.push(verdict.bead_id.clone());
        }
    }
    stranded_ids.sort();
    blocked_ids.sort();
    StrandedWorkReportWire {
        schema_version: STRANDED_WORK_WIRE_SCHEMA_VERSION,
        verdicts,
        stranded_ids,
        blocked_ids,
    }
}
