//! Growing the claim of a running turn.

use super::super::*;
use super::support::*;
use crate::agent_hold::{AgentHoldRecordWire, AgentHoldSelectorsWire};

use ClaimGrowthOutcomeWire::{AlreadyEnough, Blocked, Grant, Refused};

fn grow_with_holds(
    limit: f64,
    records: Vec<RunnerCapacityRecordWire>,
    weight: f64,
    holds: Vec<AgentHoldRecordWire>,
) -> ClaimGrowthDecisionWire {
    decide_claim_growth(&ClaimGrowthRequestWire {
        capacity: RunnerCapacityRequestWire {
            schema_version: RUNNER_CAPACITY_POLICY_SCHEMA_VERSION,
            effective_limit: limit,
            records,
            holds,
            candidate: None,
            now: Some("2026-09-10T00:01:00Z".to_string()),
            deference_seconds_per_step: 5,
            deference_max_seconds: 60,
            feature_flags: Vec::new(),
            urgency: None,
        },
        artifact_dir: "/tmp/me".to_string(),
        weight,
        urgency_level: None,
    })
}

fn grow(
    limit: f64,
    records: Vec<RunnerCapacityRecordWire>,
    weight: f64,
) -> ClaimGrowthDecisionWire {
    grow_with_holds(limit, records, weight, Vec::new())
}

fn codes(decision: &ClaimGrowthDecisionWire) -> Vec<&str> {
    decision
        .blockers
        .iter()
        .map(|blocker| blocker.code.as_str())
        .collect()
}

#[test]
fn a_claim_counts_once_at_its_new_size() {
    let records = || vec![running("me", None), running("other", Some(2.0))];
    let decision = grow(6.0, records(), 4.0);
    assert_eq!(decision.outcome, Grant);
    assert_eq!((decision.held_weight, decision.free_capacity), (1.0, 3.0));

    let decision = grow(5.0, records(), 4.0);
    assert_eq!(decision.outcome, Blocked);
    assert_eq!(codes(&decision), ["insufficient-capacity"]);
}

#[test]
fn earlier_live_turns_of_the_session_share_the_claim() {
    let mut first = running("first", Some(1.0));
    let mut me = running("me", Some(1.0));
    for record in [&mut first, &mut me] {
        record.runner_claim_owner_key = Some("first".to_string());
    }
    assert_eq!(grow(4.0, vec![first, me], 4.0).outcome, Grant);
}

#[test]
fn a_claim_that_holds_enough_does_not_grow() {
    for weight in [1.0, 4.0] {
        // Even on a machine that has been turned down since.
        let decision = grow(2.0, vec![running("me", Some(4.0))], weight);
        assert_eq!(decision.outcome, AlreadyEnough);
        assert_eq!(decision.held_weight, 4.0);
    }
}

#[test]
fn a_weight_above_the_machine_limit_is_refused() {
    let decision = grow(2.0, vec![running("me", None)], 4.0);
    assert_eq!(decision.outcome, Refused);
    assert_eq!(codes(&decision), ["weight-exceeds-limit"]);
}

#[test]
fn only_a_running_turn_can_grow() {
    let mut done = running("me", None);
    done.has_done_marker = true;
    let queued = waiting("me", "2026-09-10T00:00:00Z", None);
    for records in [Vec::new(), vec![done], vec![queued]] {
        let decision = grow(8.0, records, 4.0);
        assert_eq!(decision.outcome, Refused);
        assert_eq!(codes(&decision), ["not-running"]);
    }
    for weight in [0.0, -1.0, f64::NAN] {
        let decision = grow(8.0, vec![running("me", None)], weight);
        assert_eq!(codes(&decision), ["invalid-request-weight"]);
    }
}

#[test]
fn a_queued_agent_that_can_start_goes_first() {
    let queued = |weight| {
        vec![
            running("me", None),
            waiting("queued", "2026-09-10T00:00:00Z", Some(weight)),
        ]
    };
    let decision = grow(8.0, queued(2.0), 4.0);
    assert_eq!(decision.outcome, Blocked);
    assert_eq!(codes(&decision), ["queue-order"]);
    // One that is too heavy to start now does not hold the turn back.
    assert_eq!(grow(8.0, queued(8.0), 4.0).outcome, Grant);
}

#[test]
fn a_matching_hold_stops_only_the_extra_units() {
    let hold = || {
        hold(
            "agent:hold-a",
            AgentHoldSelectorsWire {
                names: vec!["target.agent--code".to_string()],
                ..AgentHoldSelectorsWire::default()
            },
        )
    };
    let mut me = running("me", None);
    me.agent_name = Some("target.agent--code".to_string());
    let decision = grow_with_holds(8.0, vec![me.clone()], 4.0, vec![hold()]);
    assert_eq!(decision.outcome, Blocked);
    assert_eq!(codes(&decision), ["hold-barrier"]);
    assert_eq!(decision.held_weight, 1.0);
    me.agent_name = Some("someone.else".to_string());
    assert_eq!(
        grow_with_holds(8.0, vec![me], 4.0, vec![hold()]).outcome,
        Grant
    );
}

#[test]
fn an_unreadable_live_claim_fails_closed() {
    let mut bad = running("bad", None);
    bad.queue_weight_invalid = true;
    let decision = grow(8.0, vec![running("me", None), bad], 4.0);
    assert_eq!(decision.outcome, Blocked);
    assert_eq!(codes(&decision), ["capacity-snapshot-invalid"]);
}
