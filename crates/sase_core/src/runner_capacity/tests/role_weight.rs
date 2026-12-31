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
