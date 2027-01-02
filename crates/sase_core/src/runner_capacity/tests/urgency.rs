//! Urgency levels at the queue check, in a growing claim and in a preview.

use super::super::*;
use super::support::*;
use crate::urgency::tests::support::{shared_block, state};

fn levelled(
    name: &str,
    requested_at: &str,
    level: u32,
    saved: (i64, i64),
) -> RunnerCapacityRecordWire {
    let mut record = waiting(name, requested_at, Some(4.0));
    record.urgency_level = Some(level);
    record.urgency_capacity = true;
    record.urgency_priority = true;
    record.queue_capacity = Some(saved.0);
    record.queue_capacity_explicit = true;
    record.queue_capacity_from_role = true;
    record.wait_priority = Some(saved.1);
    record
}

fn request(
    limit: f64,
    profile: &str,
    records: Vec<RunnerCapacityRecordWire>,
) -> RunnerCapacityRequestWire {
    RunnerCapacityRequestWire {
        schema_version: RUNNER_CAPACITY_POLICY_SCHEMA_VERSION,
        effective_limit: limit,
        records,
        holds: Vec::new(),
        candidate: None,
        now: Some("2026-09-10T00:01:00Z".to_string()),
        deference_seconds_per_step: 0,
        deference_max_seconds: 0,
        feature_flags: Vec::new(),
        urgency: Some(state(&shared_block(), profile)),
    }
}

fn dirs(waiters: &[RunnerCapacityWaiterWire]) -> Vec<&str> {
    waiters
        .iter()
        .map(|waiter| waiter.artifact_dir.trim_start_matches("/tmp/"))
        .collect()
}

const EARLY: &str = "2026-09-10T00:00:10Z";
const LATE: &str = "2026-09-10T00:00:20Z";

/// Blocks release: after a change, whoever checks first, the more urgent agent
/// starts first. U4 asked earlier, and both saved their limits under Active.
#[test]
fn two_waiters_start_in_priority_order_whichever_checks_first() {
    let u3 = || levelled("u3", LATE, 3, (24, 10));
    let u4 = || levelled("u4", EARLY, 4, (20, 20));
    let check = |profile: &str, load: f64, candidate, other| {
        let mut request =
            request(32.0, profile, vec![running("load", Some(load)), other]);
        request.candidate = Some(candidate);
        runner_capacity_snapshot(&request)
            .candidate_decision
            .unwrap()
    };
    assert!(!check("active", 24.0, u3(), u4()).eligible);
    assert!(!check("active", 24.0, u4(), u3()).eligible);

    // There is room for either one now, and U4 happens to check first.
    let waits = check("sleeping", 24.0, u4(), u3());
    assert_eq!(waits.decision, "blocked");
    assert_eq!(waits.blockers[0].code, "queue-order");
    assert!(check("sleeping", 24.0, u3(), u4()).eligible);
    // U3 has started. U4 still does not fit under its own 28.
    let waits = check("sleeping", 28.0, u4(), running("u3", Some(0.5)));
    assert_eq!(waits.blockers[0].code, "insufficient-capacity");
}

#[test]
fn saved_numbers_never_matter_while_the_level_is_known() {
    // These saved values would put the two in the other order.
    let records = vec![
        levelled("u3", LATE, 3, (1, 90)),
        levelled("u2", LATE, 2, (400, 95)),
        levelled("u0", LATE, 0, (1, 99)),
    ];
    let snapshot = runner_capacity_snapshot(&request(32.0, "active", records));
    assert_eq!(dirs(&snapshot.waiters), ["u0", "u2", "u3"]);
    let numbers: Vec<(f64, i32)> = snapshot
        .waiters
        .iter()
        .map(|waiter| (waiter.admission_limit, waiter.priority))
        .collect();
    assert_eq!(numbers, [(48.0, 1), (28.0, 8), (24.0, 10)]);
    // What the host saves as the last limit.
    let u0 = waiter(&snapshot, "u0");
    assert_eq!(u0.queue_capacity_multiplier, Some(1.5));
    assert!(!u0.urgency_capacity_bounded);
    let u3 = waiter(&snapshot, "u3");
    assert_eq!((u3.queue_capacity, u3.urgency_level), (Some(24), Some(3)));
    assert!(u3.urgency_capacity_bounded);
    assert!(snapshot.diagnostics.is_empty());
}

#[test]
fn a_typed_limit_or_priority_stays_beside_the_level() {
    let mut typed_limit = levelled("limit", LATE, 2, (10, 50));
    typed_limit.urgency_capacity = false;
    typed_limit.queue_capacity_from_role = false;
    let mut typed_priority = levelled("priority", LATE, 2, (10, 50));
    typed_priority.urgency_priority = false;
    let snapshot = runner_capacity_snapshot(&request(
        32.0,
        "active",
        vec![typed_limit, typed_priority],
    ));
    let limit = waiter(&snapshot, "limit");
    assert_eq!((limit.admission_limit, limit.priority), (10.0, 8));
    let priority = waiter(&snapshot, "priority");
    assert_eq!((priority.admission_limit, priority.priority), (28.0, 50));
}

#[test]
fn a_level_that_cannot_be_looked_up_keeps_the_saved_values() {
    let records = || {
        vec![
            running("load", Some(22.0)),
            levelled("u3", LATE, 3, (24, 12)),
            levelled("gone", LATE, 9, (24, 12)),
        ]
    };
    let mut broken = request(32.0, "active", records());
    broken.urgency = None;
    for (request, unresolved) in
        [(broken, 2), (request(32.0, "active", records()), 1)]
    {
        let snapshot = runner_capacity_snapshot(&request);
        let gone = waiter(&snapshot, "gone");
        assert_eq!((gone.admission_limit, gone.priority), (24.0, 12));
        assert!(!gone.eligible);
        assert_eq!(gone.urgency_level, Some(9));
        assert!(gone.urgency_capacity_bounded);
        let codes: Vec<&str> = snapshot
            .diagnostics
            .iter()
            .map(|d| d.code.as_str())
            .collect();
        assert_eq!(codes, vec!["urgency-level-unresolved"; unresolved]);
    }
}

#[test]
fn records_without_a_level_are_judged_as_before() {
    let mut own = waiting("own", LATE, Some(4.0));
    own.queue_capacity = Some(12);
    own.queue_capacity_explicit = true;
    let records = vec![own, waiting("plain", EARLY, None)];
    let mut without = request(32.0, "sleeping", records);
    let with = runner_capacity_snapshot(&without);
    without.urgency = None;
    assert_eq!(with, runner_capacity_snapshot(&without));
    let wire = serde_json::to_value(&with).unwrap();
    for key in ["urgency_level", "urgency_capacity_bounded"] {
        assert!(wire["waiters"][0].get(key).is_none(), "{key}");
    }
}

#[test]
fn a_level_that_covers_the_turn_sets_how_far_its_claim_may_grow() {
    let grow = |level, load: f64, limit: f64| {
        decide_claim_growth(&ClaimGrowthRequestWire {
            capacity: request(
                limit,
                "active",
                vec![running("me", None), running("load", Some(load))],
            ),
            artifact_dir: "/tmp/me".to_string(),
            weight: 4.0,
            urgency_level: level,
        })
    };
    use ClaimGrowthOutcomeWire::{Blocked, Grant, Refused};
    // U0 may pass the machine's limit, up to its own 48.
    assert_eq!(grow(None, 30.0, 32.0).outcome, Blocked);
    let urgent = grow(Some(0), 30.0, 32.0);
    assert_eq!((urgent.outcome, urgent.effective_limit), (Grant, 48.0));
    assert_eq!(urgent.free_capacity, 17.0);
    assert_eq!(grow(Some(0), 45.0, 32.0).outcome, Blocked);
    // A level that keeps units free holds an agent with no role back.
    assert_eq!(grow(None, 26.0, 32.0).outcome, Grant);
    assert_eq!(grow(Some(2), 26.0, 32.0).outcome, Blocked);
    // An unknown level leaves the machine's limit in place.
    assert_eq!(grow(Some(9), 26.0, 32.0).outcome, Grant);
    assert_eq!(grow(Some(2), 0.5, 2.0).outcome, Refused);
}

#[test]
fn a_preview_gives_each_agent_its_room_before_the_next_one() {
    let records = vec![
        running("load", Some(20.0)),
        levelled("first", EARLY, 3, (24, 10)),
        levelled("second", LATE, 3, (24, 10)),
        levelled("third", LATE, 3, (24, 10)),
        levelled("upkeep", EARLY, 5, (16, 30)),
        levelled("urgent", LATE, 2, (28, 8)),
    ];
    let preview = |profile: &str| {
        preview_urgency_profile(&UrgencyPreviewRequestWire {
            capacity: request(32.0, "active", records.clone()),
            profile: profile.to_string(),
        })
        .unwrap()
    };
    let active = preview("active");
    assert_eq!(dirs(&active.starts), ["urgent"]);
    assert_eq!(active.waits.len(), 4);

    // Sleeping has 12 free units, which is three workers and not four.
    let sleeping = preview("sleeping");
    assert_eq!(dirs(&sleeping.starts), ["urgent", "first", "second"]);
    assert_eq!(dirs(&sleeping.waits), ["third", "upkeep"]);
    for waiter in &sleeping.waits {
        assert_eq!(waiter.blockers[0].code, "insufficient-capacity");
    }
    assert_eq!(waiter_limit(&sleeping.waits, "third"), 32.0);
    assert_eq!(waiter_limit(&sleeping.waits, "upkeep"), 24.0);

    // Starting them for real, one check at a time, gives the same order.
    let mut live = request(32.0, "sleeping", records.clone());
    for expected in &sleeping.starts {
        let first = runner_capacity_snapshot(&live)
            .first_eligible_artifact_dir
            .unwrap();
        assert_eq!(first, expected.artifact_dir);
        for record in &mut live.records {
            if record.artifact_dir == first {
                record.slot_requested_at = None;
                record.run_started_at = Some(LATE.to_string());
            }
        }
    }
    assert_eq!(
        runner_capacity_snapshot(&live).first_eligible_artifact_dir,
        None
    );
}

fn waiter_limit(waiters: &[RunnerCapacityWaiterWire], name: &str) -> f64 {
    waiters
        .iter()
        .find(|waiter| waiter.artifact_dir == format!("/tmp/{name}"))
        .unwrap()
        .admission_limit
}

#[test]
fn a_preview_needs_levels_and_a_known_profile() {
    let mut capacity = request(32.0, "active", Vec::new());
    let preview = |capacity: &RunnerCapacityRequestWire, profile: &str| {
        preview_urgency_profile(&UrgencyPreviewRequestWire {
            capacity: capacity.clone(),
            profile: profile.to_string(),
        })
    };
    assert_eq!(
        preview(&capacity, "away"),
        Err(UrgencyPreviewError::UnknownProfile("away".to_string()))
    );
    capacity.urgency = None;
    assert_eq!(
        preview(&capacity, "active"),
        Err(UrgencyPreviewError::NoLevels)
    );
}

fn turn(
    role: Option<&str>,
    level: Option<u32>,
    source: Option<UrgencyLevelSourceWire>,
) -> TurnQueueWeightRequestWire {
    TurnQueueWeightRequestWire {
        turn_role: role.map(str::to_string),
        urgency: Some(TurnUrgencyWire {
            table: state(&shared_block(), "active").table,
            level,
            source,
            base_role: None,
            holds_others: false,
        }),
        roles: serde_json::from_value(serde_json::json!({
            "worker": {"weight": 4.0, "capacity_multiplier": 0.75}
        }))
        .unwrap(),
        ..Default::default()
    }
}

fn covering(request: &TurnQueueWeightRequestWire) -> Option<u32> {
    let resolved = resolve_turn_queue_weight(request).unwrap();
    let level = resolved.urgency_level;
    assert_eq!(resolved.urgency_source.is_some(), level.is_some());
    assert_eq!(
        resolved.capacity_source == Some(TurnQueueWeightSourceWire::Urgency),
        level.is_some()
    );
    level
}

/// Every cell of the plan's table "Who a level covers".
#[test]
fn a_level_covers_the_planned_turns() {
    use UrgencyLevelSourceWire::{Job, Typed};
    for (role, plain, urgent_two) in [
        (Some("worker"), Some(3), Some(2)),
        (None, None, Some(2)),
        (Some("default"), None, Some(2)),
        (Some("planner"), None, None),
        (Some("researcher"), None, None),
    ] {
        assert_eq!(covering(&turn(role, None, None)), plain, "{role:?}");
        for source in [None, Some(Typed)] {
            let typed = |level| covering(&turn(role, Some(level), source));
            assert_eq!(typed(2), urgent_two, "{role:?}");
            assert_eq!(typed(0), Some(0), "{role:?}");
        }
        assert_eq!(
            covering(&turn(role, Some(5), Some(Job))),
            Some(5),
            "{role:?}"
        );
    }
}

#[test]
fn a_borrowed_role_is_covered_as_the_role_that_borrowed_it() {
    let borrowed = |base: Option<&str>, level| {
        let mut request = turn(Some("worker"), level, None);
        request.borrowed_role = true;
        request.urgency.as_mut().unwrap().base_role = base.map(str::to_string);
        covering(&request)
    };
    for role in ["planner", "researcher"] {
        assert_eq!(borrowed(Some(role), None), None);
        assert_eq!(borrowed(Some(role), Some(2)), None);
        assert_eq!(borrowed(Some(role), Some(0)), Some(0));
    }
    assert_eq!(borrowed(None, None), None);
    assert_eq!(borrowed(None, Some(2)), Some(2));
}

#[test]
fn a_removed_level_falls_back_to_the_default_level() {
    assert_eq!(covering(&turn(Some("worker"), Some(9), None)), Some(3));
    assert_eq!(covering(&turn(None, Some(9), None)), None);
}

#[test]
fn a_level_sits_between_the_role_line_and_the_configured_role() {
    use TurnQueueWeightSourceWire::{Role, RoleLine, Urgency};
    let plain = resolve_turn_queue_weight(&turn(Some("worker"), Some(2), None))
        .unwrap();
    assert_eq!((plain.capacity, plain.capacity_multiplier), (None, None));
    assert_eq!(plain.capacity_source, Some(Urgency));
    assert_eq!(
        (plain.priority, plain.priority_source),
        (Some(8), Some(Urgency))
    );
    // A level never changes the weight.
    assert_eq!((plain.weight, plain.source), (4.0, Role));

    for (line, capacity, priority) in [
        (
            serde_json::json!({"queue_capacity": 6}),
            (Some(6), Some(RoleLine)),
            (Some(8), Some(Urgency)),
        ),
        (
            serde_json::json!({"priority": 40}),
            (None, Some(Urgency)),
            (Some(40), Some(RoleLine)),
        ),
    ] {
        let mut request = turn(Some("worker"), Some(2), None);
        request.queue_roles =
            serde_json::from_value(serde_json::json!({ "worker": line }))
                .unwrap();
        let out = resolve_turn_queue_weight(&request).unwrap();
        assert_eq!((out.capacity, out.capacity_source), capacity);
        assert_eq!((out.priority, out.priority_source), priority);
        assert_eq!(out.urgency_level, Some(2));
    }

    let mut without = turn(Some("worker"), Some(2), None);
    without.urgency = None;
    let out = resolve_turn_queue_weight(&without).unwrap();
    assert_eq!(out.capacity_multiplier, Some(0.75));
    let wire = serde_json::to_value(&out).unwrap();
    assert!(wire.get("urgency_level").is_none());
    assert!(wire.get("urgency_source").is_none());
}

#[test]
fn only_a_typed_level_replaces_the_priority_of_an_agent_that_holds_others() {
    use UrgencyLevelSourceWire::{Job, Typed};
    for (level, source, priority) in [
        (None, None, None),
        (Some(5), Some(Job), None),
        (Some(5), Some(Typed), Some(30)),
    ] {
        let mut request = turn(Some("worker"), level, source);
        request.urgency.as_mut().unwrap().holds_others = true;
        let out = resolve_turn_queue_weight(&request).unwrap();
        assert_eq!(out.priority, priority, "{source:?}");
        assert_eq!(
            out.capacity_source,
            Some(TurnQueueWeightSourceWire::Urgency)
        );
    }
}
