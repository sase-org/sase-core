use super::*;
use crate::bead::wire::BeadCompletionFailureWire;
use crate::stranded_work::{
    reduce_stranded_work, StrandedWorkBeadFactsWire, StrandedWorkInputWire,
    StrandedWorkMemberFactsWire, StrandedWorkVerdictWire,
    STRANDED_CAUSE_CHILD_LANDED, STRANDED_CAUSE_CLOSE_FAILED,
    STRANDED_CAUSE_FAILED, STRANDED_CAUSE_FOLLOWUP_FAILED, STRANDED_CAUSE_KEPT,
    STRANDED_CAUSE_LOST, STRANDED_CAUSE_STOPPED, STRANDED_CAUSE_UNCLOSED,
    STRANDED_OWNER_RELAUNCH, STRANDED_STATE_BLOCKED, STRANDED_STATE_DELEGATED,
    STRANDED_STATE_OWNED, STRANDED_STATE_SETTLING, STRANDED_STATE_STRANDED,
    STRANDED_STATE_UNKNOWN, STRANDED_UNKNOWN_NO_RECORDS,
    STRANDED_UNKNOWN_RECORDS_UNAVAILABLE,
};

const NOW: f64 = 1_800_000_000.0;
const COLD_SINCE: f64 = NOW - 600.0;

fn sample_failure(agent_name: &str) -> BeadCompletionFailureWire {
    BeadCompletionFailureWire {
        close_event_id: "evt-close-1".to_owned(),
        run_id: "run-1".to_owned(),
        agent_name: agent_name.to_owned(),
        artifact_dir: "/artifacts/origin".to_owned(),
        failed_at: "2026-12-29T10:00:00Z".to_owned(),
        evidence_locations: vec!["/tmp/patch.diff".to_owned()],
        failure_code: "commit_failed".to_owned(),
    }
}

fn base_verdict(state: &str) -> StrandedWorkVerdictWire {
    StrandedWorkVerdictWire {
        bead_id: "dev-3m".to_owned(),
        kind: "task".to_owned(),
        state: state.to_owned(),
        session: Some("alice".to_owned()),
        last_turn: Some("alice--1".to_owned()),
        since: Some(COLD_SINCE),
        ..StrandedWorkVerdictWire::default()
    }
}

fn in_progress_input(
    verdict: Option<StrandedWorkVerdictWire>,
) -> BeadTakeoverInputWire {
    BeadTakeoverInputWire {
        schema_version: BEAD_TAKEOVER_WIRE_SCHEMA_VERSION,
        status: "in_progress".to_owned(),
        assignee: Some("alice".to_owned()),
        completion_failure: None,
        verdict,
        claiming_agent: Some("bob".to_owned()),
        claiming_session: None,
        now: NOW,
        settle_grace_seconds: DEFAULT_TAKEOVER_SETTLE_GRACE_SECONDS,
        owner_remote: false,
        owner_machine: None,
    }
}

#[test]
fn step1_closed_bead_refuses_even_for_same_agent_or_missing_verdict() {
    let mut input = in_progress_input(None);
    input.status = "closed".to_owned();
    input.claiming_agent = Some("alice".to_owned());
    input.claiming_session = Some("alice".to_owned());

    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::BeadClosed);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
    assert_eq!(out.holder, None);
    assert_eq!(out.settle_remaining_seconds, None);
}

#[test]
fn step1_closed_beats_completion_failure_and_stranded_verdict() {
    let mut verdict = base_verdict(STRANDED_STATE_STRANDED);
    verdict.reason = Some(STRANDED_CAUSE_FAILED.to_owned());
    let mut input = in_progress_input(Some(verdict));
    input.status = " CLOSED ".to_owned();
    input.completion_failure = Some(sample_failure("alice--1"));

    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::BeadClosed);
}

#[test]
fn step1_unknown_or_blank_status_fails_closed() {
    for bad_status in ["", "   ", "archived", "mystery-state"] {
        let mut input = in_progress_input(None);
        input.status = bad_status.to_owned();
        let out = evaluate_bead_takeover(&input).unwrap();
        assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
        assert_eq!(out.reason, BeadTakeoverReasonWire::UnknownStatus);
    }
}

#[test]
fn step2_unworked_statuses_return_ordinary_claim() {
    for status in ["open", "ready", "snoozed", "OPEN"] {
        let input = BeadTakeoverInputWire {
            status: status.to_owned(),
            // A bead reopened with `sase bead open` retains its old assignee.
            assignee: Some("alice".to_owned()),
            claiming_agent: Some("bob".to_owned()),
            now: NOW,
            ..BeadTakeoverInputWire::default()
        };
        let out = evaluate_bead_takeover(&input).unwrap();
        assert_eq!(
            out.action,
            BeadTakeoverActionWire::OrdinaryClaim,
            "status={status}"
        );
        assert_eq!(out.reason, BeadTakeoverReasonWire::Unclaimed);
        assert_eq!(out.earlier_owner, None);
    }
}

#[test]
fn step2_unassigned_in_progress_or_claimed_returns_ordinary_claim_unless_held()
{
    for status in ["in_progress", "in-progress", "claimed"] {
        let input = BeadTakeoverInputWire {
            status: status.to_owned(),
            assignee: Some("   ".to_owned()),
            claiming_agent: Some("bob".to_owned()),
            now: NOW,
            ..BeadTakeoverInputWire::default()
        };
        let out = evaluate_bead_takeover(&input).unwrap();
        assert_eq!(out.action, BeadTakeoverActionWire::OrdinaryClaim);
        assert_eq!(out.reason, BeadTakeoverReasonWire::Unclaimed);
    }

    // An unassigned in_progress bead with an active delegated child epic still
    // refuses at step 4.
    let mut delegated = base_verdict(STRANDED_STATE_DELEGATED);
    delegated.session = None;
    delegated.delegates = vec!["dev-3m.1".to_owned()];
    let input = BeadTakeoverInputWire {
        status: "in_progress".to_owned(),
        assignee: None,
        verdict: Some(delegated),
        claiming_agent: Some("bob".to_owned()),
        now: NOW,
        ..BeadTakeoverInputWire::default()
    };
    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Delegated);
    assert_eq!(out.delegates, vec!["dev-3m.1"]);

    // An unassigned in_progress bead whose verdict is `unknown(no_records)`
    // (the natural reducer output for an unassigned bead) is still unclaimed.
    let mut no_records = base_verdict(STRANDED_STATE_UNKNOWN);
    no_records.session = None;
    no_records.reason = Some(STRANDED_UNKNOWN_NO_RECORDS.to_owned());
    let out = evaluate_bead_takeover(&BeadTakeoverInputWire {
        status: "in_progress".to_owned(),
        assignee: None,
        verdict: Some(no_records),
        claiming_agent: Some("bob".to_owned()),
        now: NOW,
        ..BeadTakeoverInputWire::default()
    })
    .unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::OrdinaryClaim);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Unclaimed);

    // An unrecognized verdict state still fails closed even without assignee.
    let mut mystery = base_verdict("future_state");
    mystery.session = None;
    let out = evaluate_bead_takeover(&BeadTakeoverInputWire {
        status: "in_progress".to_owned(),
        assignee: None,
        verdict: Some(mystery),
        claiming_agent: Some("bob".to_owned()),
        now: NOW,
        ..BeadTakeoverInputWire::default()
    })
    .unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::UnknownVerdictState);
}

#[test]
fn step2_claimer_already_owns_bead_by_agent_or_session() {
    // Exact agent match (e.g. repeating `sase bob claim`).
    let mut owned = base_verdict(STRANDED_STATE_OWNED);
    owned.owner = Some("alice".to_owned());
    owned.reason = Some("running".to_owned());
    let mut input = in_progress_input(Some(owned.clone()));
    input.claiming_agent = Some("alice".to_owned());
    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::OrdinaryClaim);
    assert_eq!(out.reason, BeadTakeoverReasonWire::AlreadyOwned);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));

    // Member joining the owner's session.
    let mut joining = in_progress_input(Some(owned));
    joining.claiming_agent = Some("alice--code".to_owned());
    joining.claiming_session = Some("alice".to_owned());
    let out = evaluate_bead_takeover(&joining).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::OrdinaryClaim);
    assert_eq!(out.reason, BeadTakeoverReasonWire::AlreadyOwned);

    // Assignee is a member of the claiming session.
    let mut member_assignee = in_progress_input(None);
    member_assignee.assignee = Some("alice--1".to_owned());
    member_assignee.claiming_agent = Some("alice--2".to_owned());
    member_assignee.claiming_session = Some("alice".to_owned());
    let out = evaluate_bead_takeover(&member_assignee).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::OrdinaryClaim);
    assert_eq!(out.reason, BeadTakeoverReasonWire::AlreadyOwned);

    // Claimed status owned by the same agent is also ordinary claim.
    let mut claimed = in_progress_input(None);
    claimed.status = "claimed".to_owned();
    claimed.claiming_agent = Some("alice".to_owned());
    let out = evaluate_bead_takeover(&claimed).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::OrdinaryClaim);
    assert_eq!(out.reason, BeadTakeoverReasonWire::AlreadyOwned);

    // Without claiming_session, a member-looking name does not auto-match.
    let mut no_session = in_progress_input(None);
    no_session.claiming_agent = Some("alice--2".to_owned());
    no_session.claiming_session = None;
    let out = evaluate_bead_takeover(&no_session).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::MissingVerdict);

    // Archived (`YYMMDD.`) assignee does not match a live claiming session.
    let mut archived = in_progress_input(None);
    archived.assignee = Some("261229.alice--1".to_owned());
    archived.claiming_agent = Some("alice--2".to_owned());
    archived.claiming_session = Some("alice".to_owned());
    let out = evaluate_bead_takeover(&archived).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::MissingVerdict);
}

#[test]
fn step3_open_bead_with_completion_failure_refuses() {
    let input = BeadTakeoverInputWire {
        status: "open".to_owned(),
        assignee: None,
        completion_failure: Some(sample_failure("alice--final")),
        verdict: None,
        claiming_agent: Some("bob".to_owned()),
        now: NOW,
        ..BeadTakeoverInputWire::default()
    };
    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::CompletionFailed);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice--final"));
    assert_eq!(out.holder.as_deref(), Some("alice--final"));
    assert_eq!(out.holder_kind.as_deref(), Some("completion_failure"));
    assert_eq!(out.verdict_reason.as_deref(), Some("commit_failed"));
}

#[test]
fn step3_completion_failure_beats_same_owner_owned_settling_and_stranded() {
    let mut stranded = base_verdict(STRANDED_STATE_STRANDED);
    stranded.reason = Some(STRANDED_CAUSE_FAILED.to_owned());
    stranded.completion_failure = Some(sample_failure("alice--2"));

    // Even if only the verdict carries completion_failure (and even if the
    // claiming session matches assignee), step 3 refuses so the failure record
    // cannot be wiped out.
    let mut input = in_progress_input(Some(stranded));
    input.claiming_agent = Some("alice".to_owned());
    input.claiming_session = Some("alice".to_owned());
    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::CompletionFailed);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
    assert_eq!(out.holder.as_deref(), Some("alice--2"));

    // Also beats settling when within 2 minutes of failure.
    let mut settling = base_verdict(STRANDED_STATE_SETTLING);
    settling.since = Some(NOW - 30.0);
    let mut input = in_progress_input(Some(settling));
    input.completion_failure = Some(sample_failure("alice--2"));
    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::CompletionFailed);
    assert_eq!(out.settle_remaining_seconds, None);
}

#[test]
fn step3_verdict_close_failed_cause_refuses() {
    let mut verdict = base_verdict(STRANDED_STATE_STRANDED);
    verdict.reason = Some(STRANDED_CAUSE_CLOSE_FAILED.to_owned());
    verdict.declared_bead_action = Some("close".to_owned());

    let input = in_progress_input(Some(verdict));
    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::CloseFailed);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
    assert_eq!(out.holder.as_deref(), Some("alice--1"));
    assert_eq!(out.holder_kind.as_deref(), Some("close_failed"));
    assert_eq!(out.verdict_reason.as_deref(), Some("close_failed"));
}

#[test]
fn step4_every_owned_kind_refuses_and_names_holder() {
    for kind in [
        "running",
        "asking",
        "waiting",
        "queued",
        "finalizing",
        "handoff",
        "monitor",
        "gate",
        "recovery",
        STRANDED_OWNER_RELAUNCH,
    ] {
        let mut verdict = base_verdict(STRANDED_STATE_OWNED);
        verdict.owner = Some(format!("alice--{kind}"));
        verdict.reason = Some(kind.to_owned());

        let out =
            evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
        assert_eq!(
            out.action,
            BeadTakeoverActionWire::Refuse,
            "owner kind={kind}"
        );
        assert_eq!(out.reason, BeadTakeoverReasonWire::Owned);
        assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
        assert_eq!(
            out.holder.as_deref(),
            Some(format!("alice--{kind}").as_str())
        );
        assert_eq!(out.holder_kind.as_deref(), Some(kind));
        assert_eq!(out.verdict_reason.as_deref(), Some(kind));
    }
}

#[test]
fn step4_delegated_child_epic_refuses_and_lists_delegates() {
    let mut verdict = base_verdict(STRANDED_STATE_DELEGATED);
    verdict.delegates = vec!["dev-3m.1".to_owned(), "dev-3m.2".to_owned()];

    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Delegated);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
    assert_eq!(out.holder.as_deref(), Some("dev-3m.1"));
    assert_eq!(out.holder_kind.as_deref(), Some("delegated"));
    assert_eq!(out.delegates, vec!["dev-3m.1", "dev-3m.2"]);
}

#[test]
fn step4_blocked_verdict_refuses_and_reports_blockers() {
    let mut verdict = base_verdict(STRANDED_STATE_BLOCKED);
    verdict.owner = Some("alice--land".to_owned());
    verdict.reason = Some("waiting".to_owned());
    verdict.blocked_by = vec!["dev-3m.1.1".to_owned()];

    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Blocked);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
    assert_eq!(out.holder.as_deref(), Some("alice--land"));
    assert_eq!(out.holder_kind.as_deref(), Some("waiting"));
    assert_eq!(out.blocked_by, vec!["dev-3m.1.1"]);

    // Blocked without a live owner falls back to delegate, then blocker.
    let mut no_owner = base_verdict(STRANDED_STATE_BLOCKED);
    no_owner.blocked_by = vec!["dev-3m.1.2".to_owned()];
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(no_owner))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Blocked);
    assert_eq!(out.holder.as_deref(), Some("dev-3m.1.2"));
    assert_eq!(out.holder_kind.as_deref(), Some("blocked"));
}

#[test]
fn step5_settling_verdict_reports_remaining_seconds_and_never_takes_over() {
    let mut verdict = base_verdict(STRANDED_STATE_SETTLING);
    verdict.since = Some(NOW - 45.0);

    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Settling);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
    assert_eq!(out.holder.as_deref(), Some("alice--1"));
    assert_eq!(out.holder_kind.as_deref(), Some("settling"));
    assert_eq!(out.settle_remaining_seconds, Some(75.0));

    // A stale `settling` verdict at or past the exact 120s mark still refuses
    // because it carries no stranded cause (could be `close_failed`).
    let mut stale = base_verdict(STRANDED_STATE_SETTLING);
    stale.since = Some(NOW - 120.0);
    let out = evaluate_bead_takeover(&in_progress_input(Some(stale))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Settling);
    assert_eq!(out.settle_remaining_seconds, Some(0.0));

    // Settling without a `since` timestamp still refuses with None remaining.
    let mut untimed = base_verdict(STRANDED_STATE_SETTLING);
    untimed.since = None;
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(untimed))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Settling);
    assert_eq!(out.settle_remaining_seconds, None);
}

#[test]
fn step5_exact_end_of_two_minute_wait_boundary() {
    let ended_at = 1_800_000_000.0;
    let mut verdict = base_verdict(STRANDED_STATE_STRANDED);
    verdict.reason = Some(STRANDED_CAUSE_FAILED.to_owned());
    verdict.since = Some(ended_at);

    // 1 second before the end of the two-minute wait: refuse with 1.0s left.
    let mut before = in_progress_input(Some(verdict.clone()));
    before.now = ended_at + 119.0;
    let out = evaluate_bead_takeover(&before).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Settling);
    assert_eq!(out.settle_remaining_seconds, Some(1.0));

    // Fractional sub-second before the boundary: still settling.
    let mut almost = in_progress_input(Some(verdict.clone()));
    almost.now = ended_at + 119.5;
    let out = evaluate_bead_takeover(&almost).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Settling);
    assert_eq!(out.settle_remaining_seconds, Some(0.5));

    // Exact end of the two-minute wait (`now - since == 120.0`): take over.
    let mut exact = in_progress_input(Some(verdict.clone()));
    exact.now = ended_at + 120.0;
    let out = evaluate_bead_takeover(&exact).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Takeover);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Stranded);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
    assert_eq!(out.verdict_reason.as_deref(), Some("failed"));
    assert_eq!(out.settle_remaining_seconds, None);

    // Past the two-minute wait: take over.
    let mut after = in_progress_input(Some(verdict));
    after.now = ended_at + 121.0;
    let out = evaluate_bead_takeover(&after).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Takeover);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Stranded);
}

#[test]
fn step6_missing_verdict_refuses() {
    let out = evaluate_bead_takeover(&in_progress_input(None)).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::MissingVerdict);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
    assert_eq!(out.holder.as_deref(), Some("alice"));
    assert_eq!(out.holder_kind.as_deref(), Some("unknown"));
}

#[test]
fn step6_unknown_verdict_refuses_and_preserves_unknown_reason() {
    for reason in [
        STRANDED_UNKNOWN_NO_RECORDS,
        STRANDED_UNKNOWN_RECORDS_UNAVAILABLE,
    ] {
        let mut verdict = base_verdict(STRANDED_STATE_UNKNOWN);
        verdict.reason = Some(reason.to_owned());
        let out =
            evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
        assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
        assert_eq!(out.reason, BeadTakeoverReasonWire::VerdictUnknown);
        assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
        assert_eq!(out.holder.as_deref(), Some("alice"));
        assert_eq!(out.holder_kind.as_deref(), Some("unknown"));
        assert_eq!(out.verdict_reason.as_deref(), Some(reason));
    }
}

#[test]
fn step6_remote_owner_refuses_even_when_stranded() {
    let mut verdict = base_verdict(STRANDED_STATE_STRANDED);
    verdict.reason = Some(STRANDED_CAUSE_FAILED.to_owned());
    let mut input = in_progress_input(Some(verdict));
    input.owner_remote = true;
    input.owner_machine = Some("apollo".to_owned());

    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::RemoteOwner);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
    assert_eq!(out.holder.as_deref(), Some("apollo"));
    assert_eq!(out.holder_kind.as_deref(), Some("remote"));
    assert_eq!(out.verdict_reason.as_deref(), Some("failed"));

    // owner_machine alone also triggers remote_owner, even without a verdict.
    let mut machine_only = in_progress_input(None);
    machine_only.owner_machine = Some("apollo".to_owned());
    let out = evaluate_bead_takeover(&machine_only).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::RemoteOwner);
    assert_eq!(out.holder.as_deref(), Some("apollo"));
}

#[test]
fn step6_unrecognized_or_blank_verdict_state_refuses() {
    for bad_state in ["", "   ", "future_state", "retrying"] {
        let verdict = base_verdict(bad_state);
        let out =
            evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
        assert_eq!(
            out.action,
            BeadTakeoverActionWire::Refuse,
            "state={bad_state:?}"
        );
        assert_eq!(out.reason, BeadTakeoverReasonWire::UnknownVerdictState);
    }
}

#[test]
fn step6_stranded_with_missing_or_unknown_cause_refuses() {
    for bad_cause in [None, Some(""), Some("   "), Some("future_cause")] {
        let mut verdict = base_verdict(STRANDED_STATE_STRANDED);
        verdict.reason = bad_cause.map(str::to_owned);
        let out =
            evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
        assert_eq!(
            out.action,
            BeadTakeoverActionWire::Refuse,
            "cause={bad_cause:?}"
        );
        assert_eq!(out.reason, BeadTakeoverReasonWire::UnknownStrandedCause);
    }
}

#[test]
fn step7_every_dead_owner_stranded_cause_allows_takeover() {
    for cause in [
        STRANDED_CAUSE_FOLLOWUP_FAILED,
        STRANDED_CAUSE_FAILED,
        STRANDED_CAUSE_STOPPED,
        STRANDED_CAUSE_LOST,
        STRANDED_CAUSE_CHILD_LANDED,
        STRANDED_CAUSE_KEPT,
        STRANDED_CAUSE_UNCLOSED,
    ] {
        let mut verdict = base_verdict(STRANDED_STATE_STRANDED);
        verdict.reason = Some(cause.to_owned());
        let out =
            evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
        assert_eq!(
            out.action,
            BeadTakeoverActionWire::Takeover,
            "cause={cause}"
        );
        assert_eq!(out.reason, BeadTakeoverReasonWire::Stranded);
        assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
        assert_eq!(out.holder, None);
        assert_eq!(out.holder_kind, None);
        assert_eq!(out.verdict_reason.as_deref(), Some(cause));
        assert_eq!(out.settle_remaining_seconds, None);
    }
}

#[test]
fn step7_stranded_without_since_and_without_claiming_name_takes_over() {
    let mut verdict = base_verdict(STRANDED_STATE_STRANDED);
    verdict.reason = Some(STRANDED_CAUSE_STOPPED.to_owned());
    verdict.since = None;

    let mut input = in_progress_input(Some(verdict));
    input.claiming_agent = None;
    input.claiming_session = None;
    let out = evaluate_bead_takeover(&input).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Takeover);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Stranded);
    assert_eq!(out.earlier_owner.as_deref(), Some("alice"));
}

#[test]
fn rejects_unsupported_schema_and_non_finite_timestamps() {
    let mut bad_schema = in_progress_input(None);
    bad_schema.schema_version = 99;
    assert_eq!(
        evaluate_bead_takeover(&bad_schema),
        Err(BeadTakeoverError::UnsupportedSchema(99))
    );

    let mut nan_now = in_progress_input(None);
    nan_now.now = f64::NAN;
    assert!(matches!(
        evaluate_bead_takeover(&nan_now),
        Err(BeadTakeoverError::InvalidTimestamp { field: "now", .. })
    ));

    let mut neg_grace = in_progress_input(None);
    neg_grace.settle_grace_seconds = -1.0;
    assert!(matches!(
        evaluate_bead_takeover(&neg_grace),
        Err(BeadTakeoverError::InvalidSettleGrace(_))
    ));

    let mut bad_since = base_verdict(STRANDED_STATE_STRANDED);
    bad_since.reason = Some(STRANDED_CAUSE_FAILED.to_owned());
    bad_since.since = Some(f64::INFINITY);
    assert!(matches!(
        evaluate_bead_takeover(&in_progress_input(Some(bad_since))),
        Err(BeadTakeoverError::InvalidTimestamp {
            field: "verdict.since",
            ..
        })
    ));
}

#[test]
fn wire_serde_round_trips_and_rejects_unknown_fields() {
    let mut verdict = base_verdict(STRANDED_STATE_SETTLING);
    verdict.since = Some(NOW - 30.0);
    let input = in_progress_input(Some(verdict));
    let raw = serde_json::to_value(&input).unwrap();
    let parsed: BeadTakeoverInputWire = serde_json::from_value(raw).unwrap();
    assert_eq!(parsed, input);

    let decision = evaluate_bead_takeover(&input).unwrap();
    let decision_json = serde_json::to_value(&decision).unwrap();
    assert_eq!(decision_json["action"], "refuse");
    assert_eq!(decision_json["reason"], "settling");
    assert_eq!(decision_json["settle_remaining_seconds"], 90.0);
    let round_trip: BeadTakeoverDecisionWire =
        serde_json::from_value(decision_json).unwrap();
    assert_eq!(round_trip, decision);

    let unknown = serde_json::json!({
        "status": "open",
        "unexpected": true
    });
    assert!(serde_json::from_value::<BeadTakeoverInputWire>(unknown).is_err());

    for reason in BeadTakeoverReasonWire::ALL {
        let serialized = serde_json::to_value(reason).unwrap();
        assert_eq!(serialized, serde_json::json!(reason.as_str()));
    }
}

fn reduced_verdict(
    now: f64,
    beads: Vec<StrandedWorkBeadFactsWire>,
    target_id: &str,
) -> StrandedWorkVerdictWire {
    let report = reduce_stranded_work(&StrandedWorkInputWire {
        now,
        settle_grace_seconds: DEFAULT_TAKEOVER_SETTLE_GRACE_SECONDS,
        beads,
        ..StrandedWorkInputWire::default()
    });
    report
        .verdicts
        .into_iter()
        .find(|verdict| verdict.bead_id == target_id)
        .expect("expected stranded-work verdict for target bead")
}

fn bead_facts(
    members: Vec<StrandedWorkMemberFactsWire>,
) -> StrandedWorkBeadFactsWire {
    StrandedWorkBeadFactsWire {
        id: "dev-3m".to_owned(),
        kind: "task".to_owned(),
        status: "in_progress".to_owned(),
        candidate: true,
        assignee: Some("alice".to_owned()),
        records_available: true,
        members,
        ..StrandedWorkBeadFactsWire::default()
    }
}

#[test]
fn integrates_with_stranded_work_reducer_end_to_end() {
    let ended_at = 1_800_000_000.0;

    // 1. Live running agent -> refuse (owned/running).
    let running = StrandedWorkMemberFactsWire {
        name: "alice--1".to_owned(),
        turn_kind: "agent".to_owned(),
        lifecycle: "running".to_owned(),
        process_live: true,
        started_at: Some(ended_at - 600.0),
        ..StrandedWorkMemberFactsWire::default()
    };
    let verdict =
        reduced_verdict(ended_at, vec![bead_facts(vec![running])], "dev-3m");
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Owned);
    assert_eq!(out.holder.as_deref(), Some("alice--1"));
    assert_eq!(out.holder_kind.as_deref(), Some("running"));

    // 2. Parked hijack (`asking` + live) -> refuse (owned/asking).
    let parked = StrandedWorkMemberFactsWire {
        name: "alice--1".to_owned(),
        turn_kind: "agent".to_owned(),
        lifecycle: "asking".to_owned(),
        process_live: true,
        started_at: Some(ended_at - 600.0),
        ..StrandedWorkMemberFactsWire::default()
    };
    let verdict =
        reduced_verdict(ended_at, vec![bead_facts(vec![parked])], "dev-3m");
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Owned);
    assert_eq!(out.holder_kind.as_deref(), Some("asking"));

    // 3. Pending approval gate -> refuse (owned/gate).
    let gate = StrandedWorkMemberFactsWire {
        name: "alice--gate".to_owned(),
        turn_kind: "gate".to_owned(),
        lifecycle: "waiting".to_owned(),
        process_live: true,
        turn_state: Some("pending".to_owned()),
        started_at: Some(ended_at - 600.0),
        ..StrandedWorkMemberFactsWire::default()
    };
    let verdict =
        reduced_verdict(ended_at, vec![bead_facts(vec![gate])], "dev-3m");
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Owned);
    assert_eq!(out.holder.as_deref(), Some("alice--gate"));
    assert_eq!(out.holder_kind.as_deref(), Some("gate"));

    // 4. Active relaunch hold -> refuse (owned/relaunch).
    let mut held = bead_facts(Vec::new());
    held.relaunch_in_flight = true;
    let verdict = reduced_verdict(ended_at, vec![held], "dev-3m");
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Owned);
    assert_eq!(out.holder_kind.as_deref(), Some(STRANDED_OWNER_RELAUNCH));

    // 5. Launched child epic -> refuse (delegated).
    let child_epic = StrandedWorkBeadFactsWire {
        id: "dev-3m.1".to_owned(),
        kind: "epic".to_owned(),
        status: "in_progress".to_owned(),
        candidate: false,
        parent_id: Some("dev-3m".to_owned()),
        ..StrandedWorkBeadFactsWire::default()
    };
    let verdict = reduced_verdict(
        ended_at,
        vec![bead_facts(Vec::new()), child_epic],
        "dev-3m",
    );
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Delegated);
    assert_eq!(out.delegates, vec!["dev-3m.1"]);

    // 6. Killed owner across the exact 120s settle boundary.
    let stopped = StrandedWorkMemberFactsWire {
        name: "alice--1".to_owned(),
        turn_kind: "agent".to_owned(),
        lifecycle: "stopped".to_owned(),
        process_live: false,
        started_at: Some(ended_at - 300.0),
        ended_at: Some(ended_at),
        ..StrandedWorkMemberFactsWire::default()
    };
    let verdict_before = reduced_verdict(
        ended_at + 119.0,
        vec![bead_facts(vec![stopped.clone()])],
        "dev-3m",
    );
    let mut input_before = in_progress_input(Some(verdict_before));
    input_before.now = ended_at + 119.0;
    let out = evaluate_bead_takeover(&input_before).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Settling);
    assert_eq!(out.settle_remaining_seconds, Some(1.0));

    let verdict_exact = reduced_verdict(
        ended_at + 120.0,
        vec![bead_facts(vec![stopped])],
        "dev-3m",
    );
    let mut input_exact = in_progress_input(Some(verdict_exact));
    input_exact.now = ended_at + 120.0;
    let out = evaluate_bead_takeover(&input_exact).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Takeover);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Stranded);
    assert_eq!(out.verdict_reason.as_deref(), Some("stopped"));

    // 7. Open bead with completion failure -> refuse (completion_failed).
    let failure = sample_failure("alice--final");
    let open_recovered = StrandedWorkBeadFactsWire {
        id: "dev-3m".to_owned(),
        kind: "task".to_owned(),
        status: "open".to_owned(),
        candidate: false,
        assignee: Some("alice".to_owned()),
        completion_failure: Some(failure.clone()),
        ..StrandedWorkBeadFactsWire::default()
    };
    let verdict = reduced_verdict(NOW, vec![open_recovered], "dev-3m");
    assert_eq!(verdict.state, STRANDED_STATE_STRANDED);
    assert_eq!(verdict.reason.as_deref(), Some(STRANDED_CAUSE_FAILED));
    let out = evaluate_bead_takeover(&BeadTakeoverInputWire {
        status: "open".to_owned(),
        assignee: Some("alice".to_owned()),
        completion_failure: Some(failure),
        verdict: Some(verdict),
        claiming_agent: Some("bob".to_owned()),
        now: NOW,
        ..BeadTakeoverInputWire::default()
    })
    .unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::CompletionFailed);

    // 8. Declared `bead_action: close` left unclosed -> refuse (close_failed).
    let unclosed_close = StrandedWorkMemberFactsWire {
        name: "alice--1".to_owned(),
        turn_kind: "agent".to_owned(),
        lifecycle: "done".to_owned(),
        process_live: false,
        declared_bead_action: Some("close".to_owned()),
        started_at: Some(COLD_SINCE - 60.0),
        ended_at: Some(COLD_SINCE),
        ..StrandedWorkMemberFactsWire::default()
    };
    let verdict =
        reduced_verdict(NOW, vec![bead_facts(vec![unclosed_close])], "dev-3m");
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::CloseFailed);

    // 9. Missing records -> refuse (verdict_unknown/no_records).
    let verdict = reduced_verdict(NOW, vec![bead_facts(Vec::new())], "dev-3m");
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::VerdictUnknown);
    assert_eq!(
        out.verdict_reason.as_deref(),
        Some(STRANDED_UNKNOWN_NO_RECORDS)
    );

    // 10. Remote non-terminal agent -> refuse (owned/running).
    let remote = StrandedWorkMemberFactsWire {
        name: "apollo.alice--1".to_owned(),
        turn_kind: "agent".to_owned(),
        lifecycle: "running".to_owned(),
        process_live: false,
        remote: true,
        started_at: Some(COLD_SINCE),
        ..StrandedWorkMemberFactsWire::default()
    };
    let verdict =
        reduced_verdict(NOW, vec![bead_facts(vec![remote])], "dev-3m");
    let out =
        evaluate_bead_takeover(&in_progress_input(Some(verdict))).unwrap();
    assert_eq!(out.action, BeadTakeoverActionWire::Refuse);
    assert_eq!(out.reason, BeadTakeoverReasonWire::Owned);
    assert_eq!(out.holder_kind.as_deref(), Some("running"));
}
