//! Precedence, explicit-zero, role-retention, and claim-reuse tests for the
//! pure turn queue-weight resolver.

use super::super::{
    resolve_turn_queue_weight, QueueRoleWeightsWire, QueueWeightRoleWire,
    TurnClaimActionWire, TurnQueueWeightError, TurnQueueWeightPredecessorWire,
    TurnQueueWeightRequestWire, TurnQueueWeightSourceWire,
};

fn role_weights(
    coder: Option<f64>,
    epic_phase: Option<f64>,
    epic_land: Option<f64>,
) -> QueueRoleWeightsWire {
    QueueRoleWeightsWire {
        coder,
        epic_phase,
        epic_land,
    }
}

fn pred(
    weight: Option<f64>,
    weight_explicit: bool,
    queue_weight_role: Option<QueueWeightRoleWire>,
    is_coder: bool,
) -> Option<TurnQueueWeightPredecessorWire> {
    Some(TurnQueueWeightPredecessorWire {
        weight,
        weight_explicit,
        queue_weight_role,
        is_coder,
    })
}

#[test]
fn precedence_table_orders_panel_prompt_role_predecessor_default() {
    let all = TurnQueueWeightRequestWire {
        panel_weight: Some(3.0),
        prompt_weight: Some(2.0),
        turn_role: Some(QueueWeightRoleWire::Coder),
        role_weights: role_weights(Some(4.0), Some(4.0), Some(4.0)),
        predecessor: pred(Some(8.0), true, None, false),
        same_process: false,
    };
    let r1 = resolve_turn_queue_weight(&all).unwrap();
    assert_eq!(r1.weight, 3.0);
    assert_eq!(r1.source, TurnQueueWeightSourceWire::Panel);
    assert!(r1.explicit);
    assert!(r1.starts_role);
    assert_eq!(r1.queue_weight_role, Some(QueueWeightRoleWire::Coder));
    assert_eq!(r1.claim_action, TurnClaimActionWire::Acquire);

    let without_panel = TurnQueueWeightRequestWire {
        panel_weight: None,
        ..all.clone()
    };
    let r2 = resolve_turn_queue_weight(&without_panel).unwrap();
    assert_eq!(r2.weight, 2.0);
    assert_eq!(r2.source, TurnQueueWeightSourceWire::Prompt);
    assert!(r2.explicit);
    assert_eq!(r2.queue_weight_role, Some(QueueWeightRoleWire::Coder));

    let without_prompt = TurnQueueWeightRequestWire {
        prompt_weight: None,
        ..without_panel.clone()
    };
    let r3 = resolve_turn_queue_weight(&without_prompt).unwrap();
    assert_eq!(r3.weight, 4.0);
    assert_eq!(r3.source, TurnQueueWeightSourceWire::Role);
    assert!(r3.explicit);
    assert_eq!(r3.queue_weight_role, Some(QueueWeightRoleWire::Coder));

    let without_role_weight = TurnQueueWeightRequestWire {
        role_weights: QueueRoleWeightsWire::default(),
        ..without_prompt.clone()
    };
    let r4 = resolve_turn_queue_weight(&without_role_weight).unwrap();
    assert_eq!(r4.weight, 8.0);
    assert_eq!(r4.source, TurnQueueWeightSourceWire::Predecessor);
    assert!(!r4.explicit);
    assert_eq!(r4.queue_weight_role, None);
    assert_eq!(r4.claim_action, TurnClaimActionWire::Reuse);

    let fallback = TurnQueueWeightRequestWire {
        predecessor: None,
        ..without_role_weight
    };
    let r5 = resolve_turn_queue_weight(&fallback).unwrap();
    assert_eq!(r5.weight, 1.0);
    assert_eq!(r5.source, TurnQueueWeightSourceWire::Default);
    assert!(!r5.explicit);
    assert_eq!(r5.queue_weight_role, None);
    assert_eq!(r5.claim_action, TurnClaimActionWire::Acquire);
}

#[test]
fn explicit_zero_beats_lower_sources_and_persists_explicit() {
    let panel_zero = TurnQueueWeightRequestWire {
        panel_weight: Some(0.0),
        prompt_weight: Some(2.0),
        turn_role: Some(QueueWeightRoleWire::Coder),
        role_weights: role_weights(Some(4.0), None, None),
        predecessor: pred(Some(1.0), false, None, false),
        same_process: false,
    };
    let out = resolve_turn_queue_weight(&panel_zero).unwrap();
    assert_eq!(out.weight, 0.0);
    assert!(!out.weight.is_sign_negative());
    assert!(out.explicit);
    assert_eq!(out.source, TurnQueueWeightSourceWire::Panel);
    assert_eq!(out.queue_weight_role, Some(QueueWeightRoleWire::Coder));
    assert!(out.weight_changed);
    assert!(!out.weight_increased);
    assert_eq!(out.claim_action, TurnClaimActionWire::Acquire);

    let prompt_zero = TurnQueueWeightRequestWire {
        panel_weight: None,
        prompt_weight: Some(-0.0),
        ..panel_zero
    };
    let out = resolve_turn_queue_weight(&prompt_zero).unwrap();
    assert_eq!(out.weight, 0.0);
    assert!(!out.weight.is_sign_negative());
    assert!(out.explicit);
    assert_eq!(out.source, TurnQueueWeightSourceWire::Prompt);
    assert_eq!(out.queue_weight_role, Some(QueueWeightRoleWire::Coder));

    // User-authored zero inherited by a plain follow-up stays explicit 0.0.
    let inherited_zero = TurnQueueWeightRequestWire {
        predecessor: pred(Some(0.0), true, None, false),
        ..TurnQueueWeightRequestWire::default()
    };
    let out = resolve_turn_queue_weight(&inherited_zero).unwrap();
    assert_eq!(out.weight, 0.0);
    assert!(out.explicit);
    assert_eq!(out.source, TurnQueueWeightSourceWire::Predecessor);
    assert_eq!(out.queue_weight_role, None);
    assert!(!out.weight_changed);
    assert_eq!(out.claim_action, TurnClaimActionWire::Reuse);

    // Role weight replaces a planner's explicit zero when entering coder.
    let coder_after_zero_planner = TurnQueueWeightRequestWire {
        turn_role: Some(QueueWeightRoleWire::Coder),
        role_weights: role_weights(Some(4.0), None, None),
        predecessor: pred(Some(0.0), true, None, false),
        same_process: true,
        ..TurnQueueWeightRequestWire::default()
    };
    let out = resolve_turn_queue_weight(&coder_after_zero_planner).unwrap();
    assert_eq!(out.weight, 4.0);
    assert!(out.explicit);
    assert_eq!(out.source, TurnQueueWeightSourceWire::Role);
    assert!(out.weight_changed);
    assert!(out.weight_increased);
    assert_eq!(out.claim_action, TurnClaimActionWire::Acquire);

    // A phase that authored zero keeps zero into its coder even when coder=4.
    let coder_after_zero_phase = TurnQueueWeightRequestWire {
        turn_role: Some(QueueWeightRoleWire::Coder),
        role_weights: role_weights(Some(4.0), Some(4.0), None),
        predecessor: pred(
            Some(0.0),
            true,
            Some(QueueWeightRoleWire::EpicPhase),
            false,
        ),
        same_process: true,
        ..TurnQueueWeightRequestWire::default()
    };
    let out = resolve_turn_queue_weight(&coder_after_zero_phase).unwrap();
    assert_eq!(out.weight, 0.0);
    assert!(out.explicit);
    assert!(!out.starts_role);
    assert_eq!(out.source, TurnQueueWeightSourceWire::Predecessor);
    assert_eq!(out.queue_weight_role, Some(QueueWeightRoleWire::EpicPhase));
    assert_eq!(out.claim_action, TurnClaimActionWire::Reuse);
}

#[test]
fn role_starts_once_and_carries_explicit_weight_across_followups() {
    // Phase starts with epic_phase=4 -> queue_weight_role=epic_phase.
    let phase = resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
        turn_role: Some(QueueWeightRoleWire::EpicPhase),
        role_weights: role_weights(Some(6.0), Some(4.0), Some(4.0)),
        ..TurnQueueWeightRequestWire::default()
    })
    .unwrap();
    assert_eq!(phase.weight, 4.0);
    assert!(phase.explicit);
    assert!(phase.starts_role);
    assert_eq!(
        phase.queue_weight_role,
        Some(QueueWeightRoleWire::EpicPhase)
    );
    assert_eq!(phase.claim_action, TurnClaimActionWire::Acquire);

    // Phase plans then becomes a coder: keeps epic_phase's 4 even if coder=6.
    let phase_coder = resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
        turn_role: Some(QueueWeightRoleWire::Coder),
        role_weights: role_weights(Some(6.0), Some(4.0), Some(4.0)),
        predecessor: pred(
            Some(phase.weight),
            phase.explicit,
            phase.queue_weight_role,
            false,
        ),
        same_process: true,
        ..TurnQueueWeightRequestWire::default()
    })
    .unwrap();
    assert_eq!(phase_coder.weight, 4.0);
    assert!(phase_coder.explicit);
    assert!(!phase_coder.starts_role);
    assert_eq!(phase_coder.source, TurnQueueWeightSourceWire::Predecessor);
    assert_eq!(
        phase_coder.queue_weight_role,
        Some(QueueWeightRoleWire::EpicPhase)
    );
    assert_eq!(phase_coder.claim_action, TurnClaimActionWire::Reuse);

    // Coder started with %q(w=2) while coder=4: follow-up stays 2 and explicit.
    let coder_override =
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            prompt_weight: Some(2.0),
            turn_role: Some(QueueWeightRoleWire::Coder),
            role_weights: role_weights(Some(4.0), None, None),
            predecessor: pred(Some(1.0), false, None, false),
            same_process: false,
            ..TurnQueueWeightRequestWire::default()
        })
        .unwrap();
    assert_eq!(coder_override.weight, 2.0);
    assert!(coder_override.explicit);
    assert_eq!(
        coder_override.queue_weight_role,
        Some(QueueWeightRoleWire::Coder)
    );
    assert_eq!(coder_override.claim_action, TurnClaimActionWire::Acquire);

    let followup = resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
        turn_role: None,
        role_weights: role_weights(Some(4.0), None, None),
        predecessor: pred(
            Some(coder_override.weight),
            coder_override.explicit,
            coder_override.queue_weight_role,
            true,
        ),
        same_process: false,
        ..TurnQueueWeightRequestWire::default()
    })
    .unwrap();
    assert_eq!(followup.weight, 2.0);
    assert!(followup.explicit);
    assert_eq!(followup.source, TurnQueueWeightSourceWire::Predecessor);
    assert_eq!(followup.queue_weight_role, Some(QueueWeightRoleWire::Coder));
    assert_eq!(followup.claim_action, TurnClaimActionWire::Reuse);

    // Legacy coder without queue_weight_role does not re-enter coder role.
    let after_legacy_coder =
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            turn_role: Some(QueueWeightRoleWire::Coder),
            role_weights: role_weights(Some(4.0), None, None),
            predecessor: pred(Some(1.0), false, None, true),
            same_process: false,
            ..TurnQueueWeightRequestWire::default()
        })
        .unwrap();
    assert!(!after_legacy_coder.starts_role);
    assert_eq!(after_legacy_coder.weight, 1.0);
    assert!(!after_legacy_coder.explicit);
    assert_eq!(after_legacy_coder.queue_weight_role, None);
    assert_eq!(
        after_legacy_coder.source,
        TurnQueueWeightSourceWire::Predecessor
    );
    assert_eq!(after_legacy_coder.claim_action, TurnClaimActionWire::Reuse);

    // A phase launched before role_weights existed leaves queue_weight_role unset
    // so admission can re-read config before its first slot request.
    let pre_setting_phase =
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            turn_role: Some(QueueWeightRoleWire::EpicPhase),
            role_weights: QueueRoleWeightsWire::default(),
            ..TurnQueueWeightRequestWire::default()
        })
        .unwrap();
    assert!(pre_setting_phase.starts_role);
    assert_eq!(pre_setting_phase.weight, 1.0);
    assert!(!pre_setting_phase.explicit);
    assert_eq!(pre_setting_phase.queue_weight_role, None);
    assert_eq!(pre_setting_phase.source, TurnQueueWeightSourceWire::Default);
}

#[test]
fn claim_reuse_and_acquire_cover_equal_increased_and_decreased_weights() {
    // Legacy predecessor without stored queue_weight has effective weight 1.0.
    let legacy_same = resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
        predecessor: pred(None, false, None, false),
        same_process: false,
        ..TurnQueueWeightRequestWire::default()
    })
    .unwrap();
    assert_eq!(legacy_same.weight, 1.0);
    assert_eq!(legacy_same.source, TurnQueueWeightSourceWire::Default);
    assert!(!legacy_same.weight_changed);
    assert_eq!(legacy_same.claim_action, TurnClaimActionWire::Reuse);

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
            predecessor: pred(Some(prev), false, None, false),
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
        predecessor: pred(Some(0.3), false, None, false),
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
    assert!(matches!(
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            role_weights: role_weights(Some(0.0), None, None),
            ..TurnQueueWeightRequestWire::default()
        }),
        Err(TurnQueueWeightError::InvalidRoleWeight { role: "coder", .. })
    ));
    assert!(matches!(
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            role_weights: role_weights(None, Some(f64::INFINITY), None),
            ..TurnQueueWeightRequestWire::default()
        }),
        Err(TurnQueueWeightError::InvalidRoleWeight {
            role: "epic_phase",
            ..
        })
    ));
    assert!(matches!(
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            role_weights: role_weights(None, None, Some(-2.0)),
            ..TurnQueueWeightRequestWire::default()
        }),
        Err(TurnQueueWeightError::InvalidRoleWeight {
            role: "epic_land",
            ..
        })
    ));
    assert!(matches!(
        resolve_turn_queue_weight(&TurnQueueWeightRequestWire {
            predecessor: pred(Some(0.0), false, None, false),
            ..TurnQueueWeightRequestWire::default()
        }),
        Err(TurnQueueWeightError::InvalidPredecessorWeight {
            explicit: false,
            ..
        })
    ));
}
