//! Seven-step bead takeover evaluator.
//!
//! Order of checks:
//! 1. Bead is closed (or has an unrecognized status) -> refuse.
//! 2. Nobody worked on it, or the claimer already owns it -> ordinary claim.
//! 3. Earlier turn finished but its finalizer failed (`completion_failure` or
//!    verdict cause `close_failed`) -> refuse.
//! 4. Somebody is on it (`owned`, `delegated`, or `blocked`) -> refuse.
//! 5. Earlier turn ended less than `settle_grace_seconds` ago (`settling`
//!    state or `now - since < settle_grace_seconds`) -> refuse with seconds
//!    remaining.
//! 6. End is not proven, or the agent ran on another machine (`owner_remote`/
//!    `owner_machine`, missing verdict, `unknown`, unknown state, or unknown
//!    stranded cause) -> refuse.
//! 7. Earlier agent is proven dead (`stranded` with a known dead-owner cause)
//!    -> take over.

use crate::agent_identity::{
    normalize_agent_archive_name, parse_agent_session_name,
};
use crate::bead::wire::BeadCompletionFailureWire;
use crate::stranded_work::{
    StrandedWorkVerdictWire, STRANDED_CAUSE_CHILD_LANDED,
    STRANDED_CAUSE_CLOSE_FAILED, STRANDED_CAUSE_FAILED,
    STRANDED_CAUSE_FOLLOWUP_FAILED, STRANDED_CAUSE_KEPT, STRANDED_CAUSE_LOST,
    STRANDED_CAUSE_STOPPED, STRANDED_CAUSE_UNCLOSED, STRANDED_STATE_BLOCKED,
    STRANDED_STATE_DELEGATED, STRANDED_STATE_OWNED, STRANDED_STATE_SETTLING,
    STRANDED_STATE_STRANDED, STRANDED_STATE_UNKNOWN,
    STRANDED_UNKNOWN_NO_RECORDS,
};

use super::wire::{
    BeadTakeoverActionWire, BeadTakeoverDecisionWire, BeadTakeoverError,
    BeadTakeoverInputWire, BeadTakeoverReasonWire,
    BEAD_TAKEOVER_WIRE_SCHEMA_VERSION,
};

/// Lowercase, trimmed, with `-` folded to `_` for status/state/cause tokens.
fn normalize_token(value: &str) -> String {
    value.trim().to_lowercase().replace('-', "_")
}

/// Normalize an optional token; blank becomes `None`.
fn normalize_optional_token(value: Option<&str>) -> Option<String> {
    value
        .map(normalize_token)
        .filter(|normed| !normed.is_empty())
}

/// Trim an identity string without altering case or hyphens; blank becomes
/// `None`.
fn trimmed_non_empty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|trimmed| !trimmed.is_empty())
        .map(str::to_owned)
}

/// Trim each entry in a list, dropping blank entries while preserving order.
fn clean_list(items: &[String]) -> Vec<String> {
    items
        .iter()
        .filter_map(|item| trimmed_non_empty(Some(item.as_str())))
        .collect()
}

/// True for stranded causes that prove the earlier agent stopped without a
/// finalizer/close failure.
fn is_takeover_stranded_cause(cause: &str) -> bool {
    matches!(
        cause,
        STRANDED_CAUSE_FOLLOWUP_FAILED
            | STRANDED_CAUSE_FAILED
            | STRANDED_CAUSE_STOPPED
            | STRANDED_CAUSE_LOST
            | STRANDED_CAUSE_CHILD_LANDED
            | STRANDED_CAUSE_KEPT
            | STRANDED_CAUSE_UNCLOSED
    )
}

/// True when the claiming agent or session already owns `assignee`.
///
/// Exact match on `claiming_agent` or `claiming_session` always matches.
/// When `claiming_session` is supplied and `assignee` is a non-archived
/// session member (`<session>--<role>`), matching its session root also counts
/// as already owned.
fn claimer_owns_assignee(
    assignee: &str,
    claiming_agent: Option<&str>,
    claiming_session: Option<&str>,
) -> bool {
    if claiming_agent == Some(assignee) {
        return true;
    }
    let Some(session) = claiming_session else {
        return false;
    };
    if session == assignee {
        return true;
    }
    // Never treat an archived (`YYMMDD.`) name as live session ownership.
    let Ok(unarchived) = normalize_agent_archive_name(assignee) else {
        return false;
    };
    if unarchived != assignee {
        return false;
    }
    parse_agent_session_name(assignee).is_ok_and(|parsed| {
        parsed.member_role.is_some() && parsed.agent_session_name == session
    })
}

fn decision(
    action: BeadTakeoverActionWire,
    reason: BeadTakeoverReasonWire,
) -> BeadTakeoverDecisionWire {
    BeadTakeoverDecisionWire {
        schema_version: BEAD_TAKEOVER_WIRE_SCHEMA_VERSION,
        action,
        reason,
        earlier_owner: None,
        holder: None,
        holder_kind: None,
        delegates: Vec::new(),
        blocked_by: Vec::new(),
        verdict_reason: None,
        settle_remaining_seconds: None,
    }
}

fn earlier_owner_from(
    assignee: Option<&str>,
    failure: Option<&BeadCompletionFailureWire>,
    verdict: Option<&StrandedWorkVerdictWire>,
) -> Option<String> {
    trimmed_non_empty(assignee)
        .or_else(|| {
            failure
                .and_then(|record| trimmed_non_empty(Some(&record.agent_name)))
        })
        .or_else(|| {
            verdict.and_then(|item| trimmed_non_empty(item.session.as_deref()))
        })
        .or_else(|| {
            verdict.and_then(|item| trimmed_non_empty(item.owner.as_deref()))
        })
        .or_else(|| {
            verdict
                .and_then(|item| trimmed_non_empty(item.last_turn.as_deref()))
        })
}

fn refuse_completion_failed(
    assignee: Option<&str>,
    failure: &BeadCompletionFailureWire,
    verdict: Option<&StrandedWorkVerdictWire>,
) -> BeadTakeoverDecisionWire {
    let earlier_owner = earlier_owner_from(assignee, Some(failure), verdict);
    let holder = trimmed_non_empty(Some(&failure.agent_name))
        .or_else(|| earlier_owner.clone());
    let verdict_reason = trimmed_non_empty(Some(&failure.failure_code))
        .or_else(|| {
            verdict.and_then(|item| {
                normalize_optional_token(item.reason.as_deref())
            })
        });
    BeadTakeoverDecisionWire {
        earlier_owner,
        holder,
        holder_kind: Some("completion_failure".to_owned()),
        verdict_reason,
        ..decision(
            BeadTakeoverActionWire::Refuse,
            BeadTakeoverReasonWire::CompletionFailed,
        )
    }
}

fn refuse_close_failed(
    assignee: Option<&str>,
    verdict: &StrandedWorkVerdictWire,
) -> BeadTakeoverDecisionWire {
    let earlier_owner = earlier_owner_from(assignee, None, Some(verdict));
    let holder = trimmed_non_empty(verdict.last_turn.as_deref())
        .or_else(|| earlier_owner.clone());
    BeadTakeoverDecisionWire {
        earlier_owner,
        holder,
        holder_kind: Some(STRANDED_CAUSE_CLOSE_FAILED.to_owned()),
        verdict_reason: Some(STRANDED_CAUSE_CLOSE_FAILED.to_owned()),
        ..decision(
            BeadTakeoverActionWire::Refuse,
            BeadTakeoverReasonWire::CloseFailed,
        )
    }
}

fn refuse_owned(
    assignee: Option<&str>,
    verdict: &StrandedWorkVerdictWire,
) -> BeadTakeoverDecisionWire {
    let earlier_owner = earlier_owner_from(assignee, None, Some(verdict));
    let holder = trimmed_non_empty(verdict.owner.as_deref())
        .or_else(|| trimmed_non_empty(verdict.last_turn.as_deref()))
        .or_else(|| earlier_owner.clone());
    let verdict_reason = normalize_optional_token(verdict.reason.as_deref());
    let holder_kind = verdict_reason
        .clone()
        .or_else(|| Some(STRANDED_STATE_OWNED.to_owned()));
    BeadTakeoverDecisionWire {
        earlier_owner,
        holder,
        holder_kind,
        verdict_reason,
        ..decision(
            BeadTakeoverActionWire::Refuse,
            BeadTakeoverReasonWire::Owned,
        )
    }
}

fn refuse_delegated(
    assignee: Option<&str>,
    verdict: &StrandedWorkVerdictWire,
) -> BeadTakeoverDecisionWire {
    let earlier_owner = earlier_owner_from(assignee, None, Some(verdict));
    let delegates = clean_list(&verdict.delegates);
    let holder = delegates.first().cloned().or_else(|| earlier_owner.clone());
    BeadTakeoverDecisionWire {
        earlier_owner,
        holder,
        holder_kind: Some(STRANDED_STATE_DELEGATED.to_owned()),
        delegates,
        verdict_reason: normalize_optional_token(verdict.reason.as_deref()),
        ..decision(
            BeadTakeoverActionWire::Refuse,
            BeadTakeoverReasonWire::Delegated,
        )
    }
}

fn refuse_blocked(
    assignee: Option<&str>,
    verdict: &StrandedWorkVerdictWire,
) -> BeadTakeoverDecisionWire {
    let earlier_owner = earlier_owner_from(assignee, None, Some(verdict));
    let owner = trimmed_non_empty(verdict.owner.as_deref());
    let delegates = clean_list(&verdict.delegates);
    let blocked_by = clean_list(&verdict.blocked_by);
    let verdict_reason = normalize_optional_token(verdict.reason.as_deref());
    let holder = owner
        .clone()
        .or_else(|| delegates.first().cloned())
        .or_else(|| blocked_by.first().cloned())
        .or_else(|| earlier_owner.clone());
    let holder_kind = if owner.is_some() {
        verdict_reason
            .clone()
            .or_else(|| Some(STRANDED_STATE_OWNED.to_owned()))
    } else if !delegates.is_empty() {
        Some(STRANDED_STATE_DELEGATED.to_owned())
    } else {
        Some(STRANDED_STATE_BLOCKED.to_owned())
    };
    BeadTakeoverDecisionWire {
        earlier_owner,
        holder,
        holder_kind,
        delegates,
        blocked_by,
        verdict_reason,
        ..decision(
            BeadTakeoverActionWire::Refuse,
            BeadTakeoverReasonWire::Blocked,
        )
    }
}

fn refuse_settling(
    assignee: Option<&str>,
    verdict: &StrandedWorkVerdictWire,
    remaining_seconds: Option<f64>,
) -> BeadTakeoverDecisionWire {
    let earlier_owner = earlier_owner_from(assignee, None, Some(verdict));
    let holder = trimmed_non_empty(verdict.last_turn.as_deref())
        .or_else(|| earlier_owner.clone());
    BeadTakeoverDecisionWire {
        earlier_owner,
        holder,
        holder_kind: Some(STRANDED_STATE_SETTLING.to_owned()),
        verdict_reason: normalize_optional_token(verdict.reason.as_deref()),
        settle_remaining_seconds: remaining_seconds,
        ..decision(
            BeadTakeoverActionWire::Refuse,
            BeadTakeoverReasonWire::Settling,
        )
    }
}

fn remaining_settle_seconds(
    now: f64,
    since: f64,
    settle_grace_seconds: f64,
) -> f64 {
    let elapsed = now - since;
    (settle_grace_seconds - elapsed).max(0.0)
}

/// Evaluate whether a claim on a bead should take over, perform an ordinary
/// claim, or refuse with a stable reason code.
pub fn evaluate_bead_takeover(
    input: &BeadTakeoverInputWire,
) -> Result<BeadTakeoverDecisionWire, BeadTakeoverError> {
    if input.schema_version != BEAD_TAKEOVER_WIRE_SCHEMA_VERSION {
        return Err(BeadTakeoverError::UnsupportedSchema(input.schema_version));
    }
    if !input.now.is_finite() {
        return Err(BeadTakeoverError::InvalidTimestamp {
            field: "now",
            value: input.now,
        });
    }
    if !input.settle_grace_seconds.is_finite()
        || input.settle_grace_seconds < 0.0
    {
        return Err(BeadTakeoverError::InvalidSettleGrace(
            input.settle_grace_seconds,
        ));
    }
    if let Some(since) = input.verdict.as_ref().and_then(|v| v.since) {
        if !since.is_finite() {
            return Err(BeadTakeoverError::InvalidTimestamp {
                field: "verdict.since",
                value: since,
            });
        }
    }

    let status = normalize_token(&input.status);
    let assignee = trimmed_non_empty(input.assignee.as_deref());
    let claiming_agent = trimmed_non_empty(input.claiming_agent.as_deref());
    let claiming_session = trimmed_non_empty(input.claiming_session.as_deref());
    let owner_machine = trimmed_non_empty(input.owner_machine.as_deref());
    let owner_remote = input.owner_remote || owner_machine.is_some();
    let verdict = input.verdict.as_ref();
    let verdict_state = verdict.map(|v| normalize_token(&v.state));
    let verdict_reason =
        verdict.and_then(|v| normalize_optional_token(v.reason.as_deref()));

    // Step 1: Closed bead (or unrecognized status -> fail closed).
    if status == "closed" {
        return Ok(BeadTakeoverDecisionWire {
            earlier_owner: assignee,
            ..decision(
                BeadTakeoverActionWire::Refuse,
                BeadTakeoverReasonWire::BeadClosed,
            )
        });
    }
    let is_unworked_status =
        matches!(status.as_str(), "open" | "ready" | "snoozed");
    let is_active_status = matches!(status.as_str(), "in_progress" | "claimed");
    if !is_unworked_status && !is_active_status {
        return Ok(BeadTakeoverDecisionWire {
            earlier_owner: assignee,
            holder_kind: Some("unknown".to_owned()),
            verdict_reason: if status.is_empty() {
                None
            } else {
                Some(status)
            },
            ..decision(
                BeadTakeoverActionWire::Refuse,
                BeadTakeoverReasonWire::UnknownStatus,
            )
        });
    }

    let effective_completion_failure = input
        .completion_failure
        .as_ref()
        .or_else(|| verdict.and_then(|v| v.completion_failure.as_ref()));
    let verdict_is_close_failed = verdict_state.as_deref()
        == Some(STRANDED_STATE_STRANDED)
        && verdict_reason.as_deref() == Some(STRANDED_CAUSE_CLOSE_FAILED);
    let has_step3_failure =
        effective_completion_failure.is_some() || verdict_is_close_failed;

    // Step 2: Nobody worked on it, or the claimer already owns it.
    // A bead with an unresolved completion failure or close_failed verdict
    // never short-circuits as an ordinary claim because claiming would clear
    // the failure record and risk dropping unlanded work.
    if is_unworked_status && !has_step3_failure {
        return Ok(decision(
            BeadTakeoverActionWire::OrdinaryClaim,
            BeadTakeoverReasonWire::Unclaimed,
        ));
    }

    if is_active_status && !has_step3_failure {
        if let Some(current_assignee) = assignee.as_deref() {
            if claimer_owns_assignee(
                current_assignee,
                claiming_agent.as_deref(),
                claiming_session.as_deref(),
            ) {
                return Ok(BeadTakeoverDecisionWire {
                    earlier_owner: Some(current_assignee.to_owned()),
                    ..decision(
                        BeadTakeoverActionWire::OrdinaryClaim,
                        BeadTakeoverReasonWire::AlreadyOwned,
                    )
                });
            }
        } else {
            // Active status with no assignee: treat as unclaimed only when no
            // remote owner and no verdict contradicts it (either no verdict,
            // or `unknown(no_records)` from an unassigned bead with no
            // members). Any other verdict state falls through to steps 3-7 so
            // active holders, settling turns, and unknown states fail closed.
            let uncontradicted = !owner_remote
                && (verdict.is_none()
                    || (verdict_state.as_deref()
                        == Some(STRANDED_STATE_UNKNOWN)
                        && verdict_reason.as_deref()
                            == Some(STRANDED_UNKNOWN_NO_RECORDS)));
            if uncontradicted {
                return Ok(decision(
                    BeadTakeoverActionWire::OrdinaryClaim,
                    BeadTakeoverReasonWire::Unclaimed,
                ));
            }
        }
    }

    // Step 3: Earlier turn finished but its finalizer failed.
    if let Some(failure) = effective_completion_failure {
        return Ok(refuse_completion_failed(
            assignee.as_deref(),
            failure,
            verdict,
        ));
    }
    if verdict_is_close_failed {
        let verdict = verdict.expect("close_failed requires a verdict");
        return Ok(refuse_close_failed(assignee.as_deref(), verdict));
    }

    // Step 4: Somebody is on it (`owned`, `delegated`, or `blocked`).
    if let Some(verdict) = verdict {
        match verdict_state.as_deref() {
            Some(STRANDED_STATE_OWNED) => {
                return Ok(refuse_owned(assignee.as_deref(), verdict));
            }
            Some(STRANDED_STATE_DELEGATED) => {
                return Ok(refuse_delegated(assignee.as_deref(), verdict));
            }
            Some(STRANDED_STATE_BLOCKED) => {
                return Ok(refuse_blocked(assignee.as_deref(), verdict));
            }
            _ => {}
        }
    }

    // Step 5: Earlier turn ended less than settle_grace_seconds ago.
    if let Some(verdict) = verdict {
        if verdict_state.as_deref() == Some(STRANDED_STATE_SETTLING) {
            let remaining = verdict.since.map(|since| {
                remaining_settle_seconds(
                    input.now,
                    since,
                    input.settle_grace_seconds,
                )
            });
            return Ok(refuse_settling(
                assignee.as_deref(),
                verdict,
                remaining,
            ));
        }
        if verdict_state.as_deref() == Some(STRANDED_STATE_STRANDED) {
            if let Some(since) = verdict.since {
                if input.now - since < input.settle_grace_seconds {
                    let remaining = remaining_settle_seconds(
                        input.now,
                        since,
                        input.settle_grace_seconds,
                    );
                    return Ok(refuse_settling(
                        assignee.as_deref(),
                        verdict,
                        Some(remaining),
                    ));
                }
            }
        }
    }

    // Step 6: End is not proven, or the agent ran on another machine.
    if owner_remote {
        let earlier_owner =
            earlier_owner_from(assignee.as_deref(), None, verdict);
        let holder = owner_machine.or_else(|| earlier_owner.clone());
        return Ok(BeadTakeoverDecisionWire {
            earlier_owner,
            holder,
            holder_kind: Some("remote".to_owned()),
            verdict_reason,
            ..decision(
                BeadTakeoverActionWire::Refuse,
                BeadTakeoverReasonWire::RemoteOwner,
            )
        });
    }

    let Some(verdict) = verdict else {
        let holder = assignee.clone();
        return Ok(BeadTakeoverDecisionWire {
            earlier_owner: assignee,
            holder,
            holder_kind: Some(STRANDED_STATE_UNKNOWN.to_owned()),
            ..decision(
                BeadTakeoverActionWire::Refuse,
                BeadTakeoverReasonWire::MissingVerdict,
            )
        });
    };

    let state = verdict_state.as_deref().unwrap_or_default();
    if state == STRANDED_STATE_UNKNOWN {
        let earlier_owner =
            earlier_owner_from(assignee.as_deref(), None, Some(verdict));
        let holder = earlier_owner.clone();
        return Ok(BeadTakeoverDecisionWire {
            earlier_owner,
            holder,
            holder_kind: Some(STRANDED_STATE_UNKNOWN.to_owned()),
            verdict_reason,
            ..decision(
                BeadTakeoverActionWire::Refuse,
                BeadTakeoverReasonWire::VerdictUnknown,
            )
        });
    }

    if state != STRANDED_STATE_STRANDED {
        let earlier_owner =
            earlier_owner_from(assignee.as_deref(), None, Some(verdict));
        let holder = earlier_owner.clone();
        return Ok(BeadTakeoverDecisionWire {
            earlier_owner,
            holder,
            holder_kind: Some(STRANDED_STATE_UNKNOWN.to_owned()),
            verdict_reason: if state.is_empty() {
                None
            } else {
                Some(state.to_owned())
            },
            ..decision(
                BeadTakeoverActionWire::Refuse,
                BeadTakeoverReasonWire::UnknownVerdictState,
            )
        });
    }

    // Step 7: Earlier agent is proven dead (must carry a known dead-owner
    // stranded cause; blank or unrecognized causes fail closed at step 6).
    let Some(cause) = verdict_reason.as_deref() else {
        let earlier_owner =
            earlier_owner_from(assignee.as_deref(), None, Some(verdict));
        let holder = trimmed_non_empty(verdict.last_turn.as_deref())
            .or_else(|| earlier_owner.clone());
        return Ok(BeadTakeoverDecisionWire {
            earlier_owner,
            holder,
            holder_kind: Some(STRANDED_STATE_UNKNOWN.to_owned()),
            ..decision(
                BeadTakeoverActionWire::Refuse,
                BeadTakeoverReasonWire::UnknownStrandedCause,
            )
        });
    };

    if !is_takeover_stranded_cause(cause) {
        let earlier_owner =
            earlier_owner_from(assignee.as_deref(), None, Some(verdict));
        let holder = trimmed_non_empty(verdict.last_turn.as_deref())
            .or_else(|| earlier_owner.clone());
        return Ok(BeadTakeoverDecisionWire {
            earlier_owner,
            holder,
            holder_kind: Some(STRANDED_STATE_UNKNOWN.to_owned()),
            verdict_reason: Some(cause.to_owned()),
            ..decision(
                BeadTakeoverActionWire::Refuse,
                BeadTakeoverReasonWire::UnknownStrandedCause,
            )
        });
    }

    let earlier_owner =
        earlier_owner_from(assignee.as_deref(), None, Some(verdict));
    Ok(BeadTakeoverDecisionWire {
        earlier_owner,
        verdict_reason: Some(cause.to_owned()),
        ..decision(
            BeadTakeoverActionWire::Takeover,
            BeadTakeoverReasonWire::Stranded,
        )
    })
}
