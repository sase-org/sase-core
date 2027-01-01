use super::super::*;
use super::support::{running, snapshot, waiting};

fn pred(weight: f64, role: &str) -> Option<TurnQueueWeightPredecessorWire> {
    Some(TurnQueueWeightPredecessorWire {
        weight: Some(weight),
        weight_explicit: weight == 0.0,
        agent_role: Some(role.into()),
    })
}

fn request() -> TurnQueueWeightRequestWire {
    serde_json::from_value(serde_json::json!({
        "roles": {
            "worker": {"weight": 4.0, "capacity_multiplier": 0.75},
            "review_2": {"capacity": 10},
            "default": {"weight": 2, "description":"General work", "capacity": 8}
        },
        "turn_role": "worker",
        "predecessor": {"agent_role": "planner", "weight": 1.0}
    })).unwrap()
}

#[test]
fn role_switches_and_inheritance_resolve_each_field_independently() {
    let mut req = request();
    let worker = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!(worker.weight, 4.0);
    assert_eq!(worker.capacity_multiplier, Some(0.75));
    assert_eq!(worker.capacity, None);
    assert_eq!(worker.description.as_deref(), Some("General work"));
    assert!(worker.explicit && worker.starts_role && worker.weight_increased);
    assert_eq!(worker.claim_action, TurnClaimActionWire::Acquire);
    req.prompt_weight = Some(3.0);
    req.panel_weight = Some(0.0);
    let zero = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!(zero.weight, 0.0);
    assert!(zero.explicit);
    assert_eq!(zero.source, TurnQueueWeightSourceWire::Panel);
    req.panel_weight = None;
    assert_eq!(resolve_turn_queue_weight(&req).unwrap().weight, 3.0);
    req.prompt_weight = None;
    req.predecessor = pred(3.0, "worker");
    for role in [Some("worker".into()), None] {
        req.turn_role = role;
        let inherited = resolve_turn_queue_weight(&req).unwrap();
        assert_eq!(inherited.agent_role, "worker");
        assert_eq!(inherited.weight, 3.0);
        assert!(!inherited.starts_role);
        assert_eq!(inherited.claim_action, TurnClaimActionWire::Reuse);
    }
    req.turn_role = Some("review_2".into());
    let custom = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!(custom.weight, 2.0);
    assert_eq!(custom.capacity, Some(10));
    assert_eq!(custom.capacity_multiplier, None);
    req.turn_role = Some("researcher".into());
    assert_eq!(resolve_turn_queue_weight(&req).unwrap().capacity, Some(8));
    let fresh =
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire::default())
            .unwrap();
    assert_eq!(fresh.agent_role, "default");
    assert_eq!(fresh.weight, 1.0);
    assert!(!fresh.explicit);
}

#[test]
fn only_role_capacity_is_capped_after_lifting() {
    let mut worker = waiting("worker", "2026-09-10T00:00:00Z", Some(4.0));
    worker.queue_capacity_from_role = true;
    worker.queue_capacity_multiplier = Some(0.75);
    for (limit, expected, fits) in [
        (32., 24., true),
        (20., 15., true),
        (4., 4., true),
        (2., 2., false),
    ] {
        let result = snapshot(limit, vec![worker.clone()]);
        assert_eq!(result.waiters[0].admission_limit, expected);
        assert_eq!(result.waiters[0].eligible, fits);
    }
    assert!(
        !snapshot(4., vec![running("other", Some(0.1)), worker.clone()])
            .waiters[0]
            .eligible
    );
    worker.queue_capacity = Some(20);
    worker.queue_capacity_multiplier = None;
    worker.queue_capacity_explicit = true;
    assert_eq!(
        snapshot(2., vec![worker.clone()]).waiters[0].admission_limit,
        2.
    );
    worker.queue_capacity_from_role = false;
    assert_eq!(snapshot(2., vec![worker]).waiters[0].admission_limit, 20.);
}

#[test]
fn the_shared_normalizer_agrees_with_the_waiter_for_both_origins() {
    use crate::queue_directive::normalize_persisted_queue_capacity_for_origin;
    for (capacity, multiplier) in
        [(Some(48_u32), None), (None, Some(1.5)), (None, Some(0.75))]
    {
        for from_role in [false, true] {
            for limit in [2.0, 32.0] {
                let mut worker =
                    waiting("worker", "2026-09-10T00:00:00Z", Some(4.0));
                worker.queue_capacity = capacity.map(i64::from);
                worker.queue_capacity_explicit = capacity.is_some();
                worker.queue_capacity_multiplier = multiplier;
                worker.queue_capacity_from_role = from_role;
                let waiter =
                    snapshot(limit, vec![worker]).waiters[0].admission_limit;
                let shared = normalize_persisted_queue_capacity_for_origin(
                    capacity,
                    capacity.is_some(),
                    multiplier,
                    from_role,
                    4.0,
                    limit,
                );
                assert_eq!(shared.admission_limit, waiter);
                assert_eq!(
                    waiter <= limit,
                    from_role || multiplier == Some(0.75) && limit == 32.0
                );
                assert_eq!(shared.reauthor_capacity, capacity);
                assert_eq!(shared.reauthor_multiplier, multiplier);
            }
        }
    }
}

#[test]
fn claim_reuse_and_acquire_cover_equal_increased_and_decreased_weights() {
    // Separate process: equal reuses, increase acquires, decrease acquires.
    for (prev, next, same_process, expected_action, changed, increased) in [
        (1.0, 1.0, false, TurnClaimActionWire::Reuse, false, false),
        (4.0, 4.0, false, TurnClaimActionWire::Reuse, false, false),
        (1.0, 4.0, false, TurnClaimActionWire::Acquire, true, true),
        (8.0, 4.0, false, TurnClaimActionWire::Acquire, true, false),
        (4.0, 2.0, false, TurnClaimActionWire::Acquire, true, false),
        (4.0, 0.0, false, TurnClaimActionWire::Acquire, true, false),
        // Same process: equal reuses, increase acquires, decrease reuses.
        (1.0, 1.0, true, TurnClaimActionWire::Reuse, false, false),
        (4.0, 4.0, true, TurnClaimActionWire::Reuse, false, false),
        (1.0, 4.0, true, TurnClaimActionWire::Acquire, true, true),
        (2.0, 4.0, true, TurnClaimActionWire::Acquire, true, true),
        (8.0, 4.0, true, TurnClaimActionWire::Reuse, true, false),
        (4.0, 2.0, true, TurnClaimActionWire::Reuse, true, false),
        (1.0, 0.0, true, TurnClaimActionWire::Reuse, true, false),
    ] {
        let out = resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            prompt_weight: Some(next),
            predecessor: pred(prev, "default"),
            same_process,
            ..TurnQueueWeightRequestWire::default()
        })
        .unwrap();
        assert_eq!(
            (out.claim_action, out.weight_changed, out.weight_increased),
            (expected_action, changed, increased),
            "prev={prev} next={next} same_process={same_process}"
        );
    }

    // Float ULP-equal weights count as unchanged (reuse).
    let ulp_equal = resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
        prompt_weight: Some(0.1 + 0.2),
        predecessor: pred(0.3, "default"),
        same_process: false,
        ..TurnQueueWeightRequestWire::default()
    })
    .unwrap();
    assert!(!ulp_equal.weight_changed);
    assert_eq!(ulp_equal.claim_action, TurnClaimActionWire::Reuse);
}

#[test]
fn rejects_invalid_weights() {
    assert!(matches!(
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            panel_weight: Some(-1.0),
            ..TurnQueueWeightRequestWire::default()
        }),
        Err(TurnQueueWeightError::InvalidAuthoredWeight {
            field: "panel_weight",
            ..
        })
    ));
    assert!(matches!(
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            prompt_weight: Some(f64::NAN),
            ..TurnQueueWeightRequestWire::default()
        }),
        Err(TurnQueueWeightError::InvalidAuthoredWeight {
            field: "prompt_weight",
            ..
        })
    ));
    for value in [0.0, f64::INFINITY, -2.0] {
        let mut req = request();
        req.roles.get_mut("worker").unwrap().weight = Some(value);
        assert!(matches!(
            resolve_turn_queue_weight(&req),
            Err(TurnQueueWeightError::InvalidRoleWeight { .. })
        ));
    }
    assert!(matches!(
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            predecessor: Some(TurnQueueWeightPredecessorWire {
                weight: Some(0.0),
                ..Default::default()
            }),
            ..Default::default()
        }),
        Err(TurnQueueWeightError::InvalidPredecessorWeight {
            explicit: false,
            ..
        })
    ));
}

fn request_with_line(line: serde_json::Value) -> TurnQueueWeightRequestWire {
    let mut req = request();
    req.queue_roles =
        serde_json::from_value(serde_json::json!({ "worker": line })).unwrap();
    req
}

#[test]
fn a_role_line_sits_between_the_prompt_and_the_configured_role() {
    use TurnQueueWeightSourceWire::{Panel, Prompt, Role, RoleLine};
    let mut req = request_with_line(serde_json::json!({
        "queue_capacity_multiplier": 1.5, "priority": 20, "weight": 2.0
    }));
    let worker = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!((worker.weight, worker.source), (2.0, RoleLine));
    assert_eq!(worker.capacity_multiplier, Some(1.5));
    assert_eq!(worker.capacity_source, Some(RoleLine));
    assert_eq!(worker.priority, Some(20));
    assert_eq!(worker.priority_source, Some(RoleLine));
    assert!(worker.explicit && worker.weight_increased);
    assert_eq!(worker.claim_action, TurnClaimActionWire::Acquire);

    req.prompt_weight = Some(3.0);
    let typed = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!((typed.weight, typed.source), (3.0, Prompt));
    assert_eq!(typed.capacity_multiplier, Some(1.5));
    req.panel_weight = Some(5.0);
    let panel = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!((panel.weight, panel.source), (5.0, Panel));

    // Each value falls through on its own.
    for (line, weight, capacity) in [
        (
            serde_json::json!({"priority": 20}),
            (4.0, Role),
            (None, Some(0.75), Some(Role)),
        ),
        (
            serde_json::json!({"weight": 0.0}),
            (0.0, RoleLine),
            (None, Some(0.75), Some(Role)),
        ),
        (
            serde_json::json!({"queue_capacity": 6}),
            (4.0, Role),
            (Some(6), None, Some(RoleLine)),
        ),
    ] {
        let out = resolve_turn_queue_weight(&request_with_line(line)).unwrap();
        assert_eq!((out.weight, out.source), weight);
        assert_eq!(
            (out.capacity, out.capacity_multiplier, out.capacity_source),
            capacity
        );
    }
}

#[test]
fn a_role_line_reaches_only_its_own_role_and_only_when_the_role_starts() {
    let line = serde_json::json!({
        "queue_capacity": 6, "priority": 20, "weight": 2.0
    });
    let mut req = request_with_line(line.clone());
    req.turn_role = Some("researcher".into());
    let other = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!((other.weight, other.priority), (2.0, None));
    assert_eq!(other.source, TurnQueueWeightSourceWire::Default);
    assert_eq!(
        (other.capacity, other.capacity_source),
        (Some(8), Some(TurnQueueWeightSourceWire::Default))
    );

    // A set for `default` is not a fallback the way `roles.default` is.
    req.turn_role = Some("worker".into());
    req.queue_roles =
        serde_json::from_value(serde_json::json!({ "default": line })).unwrap();
    let worker = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!((worker.weight, worker.priority), (4.0, None));
    assert_eq!(worker.capacity_multiplier, Some(0.75));
    req.turn_role = None;
    req.predecessor = None;
    let plain = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!((plain.weight, plain.capacity), (2.0, Some(6)));
    assert_eq!(plain.source, TurnQueueWeightSourceWire::RoleLine);

    // The same role again keeps its weight, and still follows the line's limit.
    let mut again = request_with_line(line);
    again.predecessor = pred(3.0, "worker");
    let again = resolve_turn_queue_weight(&again).unwrap();
    assert_eq!(again.weight, 3.0);
    assert_eq!(again.source, TurnQueueWeightSourceWire::Predecessor);
    assert_eq!((again.capacity, again.priority), (Some(6), Some(20)));
}

#[test]
fn a_borrowed_role_takes_nothing_from_the_line_or_the_configured_limit() {
    let mut req = request_with_line(serde_json::json!({
        "queue_capacity_multiplier": 0.5, "priority": 20, "weight": 2.0
    }));
    req.borrowed_role = true;
    let out = resolve_turn_queue_weight(&req).unwrap();
    assert_eq!((out.weight, out.priority), (4.0, None));
    assert_eq!(out.source, TurnQueueWeightSourceWire::Role);
    assert_eq!((out.capacity, out.capacity_multiplier), (None, None));
    assert_eq!(out.capacity_source, None);
}

#[test]
fn a_role_line_with_a_broken_weight_is_refused() {
    let req = request_with_line(serde_json::json!({"weight": -1.0}));
    assert!(matches!(
        resolve_turn_queue_weight(&req),
        Err(TurnQueueWeightError::InvalidAuthoredWeight { .. })
    ));
}
