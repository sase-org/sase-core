//! Reducer tests: one per state row, one per cause, every owner kind,
//! delegation edges, propagation shapes, the `sase-1n6` fixture, and
//! determinism under shuffled input.

use super::classify::reduce_stranded_work;
use super::wire::{
    StrandedWorkBeadFactsWire, StrandedWorkInputWire,
    StrandedWorkMemberFactsWire, StrandedWorkReportWire,
    StrandedWorkVerdictWire, STRANDED_WORK_WIRE_SCHEMA_VERSION,
};
use crate::bead::wire::BeadCompletionFailureWire;
use crate::staged_handoff::{
    InactiveStageDecisionRequestWire, InactiveStageEvidenceValidityWire,
    InactiveStageExecutionStateWire, InactiveStageOriginOutcomeWire,
    InactiveStageReceiptOutcomeWire, InactiveStageRecoveryStateWire,
};

const NOW: f64 = 1_800_000_000.0;
const OLD: f64 = NOW - 3_600.0;

fn agent(name: &str) -> StrandedWorkMemberFactsWire {
    StrandedWorkMemberFactsWire {
        name: name.to_string(),
        artifact_dir: format!("/artifacts/{name}"),
        turn_kind: "agent".to_string(),
        lifecycle: "done".to_string(),
        ended_at: Some(OLD),
        ..StrandedWorkMemberFactsWire::default()
    }
}

fn live_agent(name: &str, lifecycle: &str) -> StrandedWorkMemberFactsWire {
    StrandedWorkMemberFactsWire {
        name: name.to_string(),
        artifact_dir: format!("/artifacts/{name}"),
        turn_kind: "agent".to_string(),
        lifecycle: lifecycle.to_string(),
        process_live: true,
        started_at: Some(OLD),
        ..StrandedWorkMemberFactsWire::default()
    }
}

fn monitor(name: &str) -> StrandedWorkMemberFactsWire {
    StrandedWorkMemberFactsWire {
        name: name.to_string(),
        artifact_dir: format!("/artifacts/{name}"),
        turn_kind: "monitor".to_string(),
        lifecycle: "done".to_string(),
        ended_at: Some(OLD),
        ..StrandedWorkMemberFactsWire::default()
    }
}

fn bead(id: &str, kind: &str) -> StrandedWorkBeadFactsWire {
    StrandedWorkBeadFactsWire {
        id: id.to_string(),
        kind: kind.to_string(),
        status: "in_progress".to_string(),
        candidate: true,
        assignee: Some(id.to_string()),
        ..StrandedWorkBeadFactsWire::default()
    }
}

fn context_bead(
    id: &str,
    kind: &str,
    status: &str,
    parent: &str,
) -> StrandedWorkBeadFactsWire {
    StrandedWorkBeadFactsWire {
        id: id.to_string(),
        kind: kind.to_string(),
        status: status.to_string(),
        candidate: false,
        parent_id: Some(parent.to_string()),
        ..StrandedWorkBeadFactsWire::default()
    }
}

fn input(beads: Vec<StrandedWorkBeadFactsWire>) -> StrandedWorkInputWire {
    StrandedWorkInputWire {
        now: NOW,
        beads,
        ..StrandedWorkInputWire::default()
    }
}

fn failed_stage_policy() -> InactiveStageDecisionRequestWire {
    InactiveStageDecisionRequestWire {
        schema_version: 1,
        stage_validity: InactiveStageEvidenceValidityWire::Valid,
        stage_id: Some("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee".to_string()),
        receipt_validity: InactiveStageEvidenceValidityWire::Valid,
        receipt_id: Some("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee".to_string()),
        receipt_outcome: Some(InactiveStageReceiptOutcomeWire::Held),
        origin_id: Some("origin-run".to_string()),
        origin_identity_valid: true,
        origin_outcome: InactiveStageOriginOutcomeWire::Failed,
        origin_finalizing: false,
        execution_state: InactiveStageExecutionStateWire::Absent,
        recovery_state: InactiveStageRecoveryStateWire::Inactive,
        successor_delivered: false,
    }
}

fn recovered_failure(failed_at: &str) -> BeadCompletionFailureWire {
    BeadCompletionFailureWire {
        close_event_id: "beads-1:close-event".to_string(),
        run_id: "origin-run".to_string(),
        agent_name: "origin-agent".to_string(),
        artifact_dir: "/artifacts/origin-run".to_string(),
        failed_at: failed_at.to_string(),
        evidence_locations: vec![
            "/artifacts/origin-run/failure.json".to_string()
        ],
        failure_code: "hook_failed".to_string(),
    }
}

fn unix_seconds(timestamp: &str) -> f64 {
    chrono::DateTime::parse_from_rfc3339(timestamp)
        .unwrap()
        .timestamp() as f64
}

fn reduce(
    bead: StrandedWorkBeadFactsWire,
    context: Vec<StrandedWorkBeadFactsWire>,
) -> StrandedWorkVerdictWire {
    let bead_id = bead.id.clone();
    let mut beads = vec![bead];
    beads.extend(context);
    let report = reduce_stranded_work(&input(beads));
    report
        .verdicts
        .into_iter()
        .find(|verdict| verdict.bead_id == bead_id)
        .expect("candidate bead must have a verdict")
}

fn kept_phase(id: &str) -> StrandedWorkBeadFactsWire {
    let mut member = agent(&format!("{id}--3"));
    member.declared_bead_action = Some("keep".to_string());
    StrandedWorkBeadFactsWire {
        members: vec![member],
        ..bead(id, "phase")
    }
}

#[test]
fn open_recovery_facts_survive_missing_records_and_use_failed_liveness_cause() {
    let failed_at = "2027-01-15T08:00:00Z";
    let mut recovered = StrandedWorkBeadFactsWire {
        id: "recovered-phase".to_string(),
        kind: "phase".to_string(),
        status: "open".to_string(),
        candidate: false,
        records_available: false,
        completion_failure: Some(recovered_failure(failed_at)),
        ..StrandedWorkBeadFactsWire::default()
    };
    let now = unix_seconds(failed_at) + 3_600.0;
    let report = reduce_stranded_work(&StrandedWorkInputWire {
        now,
        settle_grace_seconds: 120.0,
        beads: vec![recovered.clone()],
        ..StrandedWorkInputWire::default()
    });
    let verdict = &report.verdicts[0];
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("failed"));
    assert_eq!(verdict.last_turn.as_deref(), Some("origin-agent"));
    assert_eq!(
        verdict.last_turn_artifact_dir.as_deref(),
        Some("/artifacts/origin-run")
    );
    assert_eq!(
        verdict.completion_failure.as_ref().unwrap().run_id,
        "origin-run"
    );
    assert_eq!(report.stranded_ids, vec!["recovered-phase"]);

    recovered.completion_failure = Some(recovered_failure(failed_at));
    let live = StrandedWorkMemberFactsWire {
        name: "successor.agent".to_string(),
        artifact_dir: "/artifacts/successor".to_string(),
        lifecycle: "running".to_string(),
        process_live: true,
        ..StrandedWorkMemberFactsWire::default()
    };
    recovered.members = vec![live];
    let live_report = reduce_stranded_work(&StrandedWorkInputWire {
        now,
        settle_grace_seconds: 120.0,
        beads: vec![recovered],
        ..StrandedWorkInputWire::default()
    });
    assert_eq!(live_report.verdicts[0].state, "owned");
    assert_eq!(
        live_report.verdicts[0].owner.as_deref(),
        Some("successor.agent")
    );
}

#[test]
fn recovery_settle_grace_applies_and_ordinary_open_drafts_stay_excluded() {
    let failed_at = "2027-01-15T08:00:00Z";
    let recovered = StrandedWorkBeadFactsWire {
        id: "recovering".to_string(),
        kind: "phase".to_string(),
        status: "open".to_string(),
        completion_failure: Some(recovered_failure(failed_at)),
        ..StrandedWorkBeadFactsWire::default()
    };
    let draft = StrandedWorkBeadFactsWire {
        id: "ordinary-draft".to_string(),
        kind: "phase".to_string(),
        status: "open".to_string(),
        ..StrandedWorkBeadFactsWire::default()
    };
    let report = reduce_stranded_work(&StrandedWorkInputWire {
        now: unix_seconds(failed_at) + 30.0,
        settle_grace_seconds: 120.0,
        beads: vec![recovered, draft],
        ..StrandedWorkInputWire::default()
    });
    assert_eq!(report.verdicts.len(), 1);
    assert_eq!(report.verdicts[0].bead_id, "recovering");
    assert_eq!(report.verdicts[0].state, "settling");
}

#[test]
fn owned_lifecycle_kinds() {
    for (lifecycle, reason) in [
        ("running", "running"),
        ("asking", "asking"),
        ("waiting", "waiting"),
        ("queued", "queued"),
        ("starting", "running"),
        ("unknown", "running"),
    ] {
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members: vec![live_agent("w--1", lifecycle)],
                ..bead("w", "phase")
            },
            Vec::new(),
        );
        assert_eq!(verdict.state, "owned", "lifecycle {lifecycle}");
        assert_eq!(verdict.reason.as_deref(), Some(reason));
        assert_eq!(verdict.owner.as_deref(), Some("w--1"));
    }
}

#[test]
fn owned_remote_non_terminal_is_never_lost() {
    let member = StrandedWorkMemberFactsWire {
        remote: true,
        process_live: false,
        ..live_agent("w--1", "running")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("running"));
}

#[test]
fn owned_finalizing_beats_done_lifecycle() {
    let member = StrandedWorkMemberFactsWire {
        finalizing: true,
        ..agent("w--1")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("finalizing"));
}

#[test]
fn owned_each_pending_handoff_kind() {
    for kind in ["plan", "questions", "monitor", "gate", "pipe"] {
        let member = StrandedWorkMemberFactsWire {
            pending_handoff: Some(kind.to_string()),
            ..agent("w--1")
        };
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members: vec![member],
                ..bead("w", "phase")
            },
            Vec::new(),
        );
        assert_eq!(verdict.state, "owned", "handoff kind {kind}");
        assert_eq!(verdict.reason.as_deref(), Some("handoff"));
    }
    let inflight = StrandedWorkMemberFactsWire {
        handoff_inflight: true,
        ..agent("w--1")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![inflight],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("handoff"));
}

#[test]
fn owned_staged_handoff_and_held_receipt() {
    for staged in ["plan", "malformed"] {
        let member = StrandedWorkMemberFactsWire {
            staged_handoff: Some(staged.to_string()),
            ..agent("w--1")
        };
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members: vec![member],
                ..bead("w", "phase")
            },
            Vec::new(),
        );
        assert_eq!(verdict.state, "owned", "staged {staged}");
        assert_eq!(verdict.reason.as_deref(), Some("handoff"));
    }
    let held = StrandedWorkMemberFactsWire {
        staged_receipt_outcome: Some("handoff_not_adopted".to_string()),
        ..agent("w--1")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![held],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("handoff"));
    let adopted_undelivered = StrandedWorkMemberFactsWire {
        staged_handoff: Some("plan".to_string()),
        staged_receipt_outcome: Some("adopted".to_string()),
        ..agent("w--1")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![adopted_undelivered],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    // A staged record with an adopted receipt still owns until the
    // collector proves the stage delivered (`staged_delivered`).
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("handoff"));
    let adopted_delivered = StrandedWorkMemberFactsWire {
        staged_handoff: Some("plan".to_string()),
        staged_receipt_outcome: Some("adopted".to_string()),
        staged_delivered: true,
        ..agent("w--1")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![adopted_delivered.clone()],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    // Delivered stages no longer own: cold members strand.
    assert_eq!(verdict.state, "stranded");
    let mut recent = adopted_delivered;
    recent.ended_at = Some(NOW - 10.0);
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![recent],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "settling");
    let receipt_only_adopted = StrandedWorkMemberFactsWire {
        staged_receipt_outcome: Some("adopted".to_string()),
        ..agent("w--1")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![receipt_only_adopted],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
}

#[test]
fn delivered_staged_handoffs_stop_owning_bob_cli_h4_4_shape() {
    fn delivered_agent(
        name: &str,
        ended_at: f64,
    ) -> StrandedWorkMemberFactsWire {
        StrandedWorkMemberFactsWire {
            staged_handoff: Some("monitor".to_string()),
            staged_receipt_outcome: Some("adopted".to_string()),
            staged_delivered: true,
            ended_at: Some(ended_at),
            ..agent(name)
        }
    }
    fn launched_monitor(
        name: &str,
        ended_at: f64,
        followup_agent: &str,
    ) -> StrandedWorkMemberFactsWire {
        StrandedWorkMemberFactsWire {
            followup_outcome: Some("launched".to_string()),
            followup_agent: Some(followup_agent.to_string()),
            ended_at: Some(ended_at),
            ..monitor(name)
        }
    }
    let mut members = vec![
        delivered_agent("bob-cli-h4.4--plan", OLD),
        launched_monitor("bob-cli-h4.4--mon", OLD + 10.0, "bob-cli-h4.4--1"),
        delivered_agent("bob-cli-h4.4--1", OLD + 20.0),
        launched_monitor("bob-cli-h4.4--mon-0", OLD + 30.0, "bob-cli-h4.4--2"),
        delivered_agent("bob-cli-h4.4--2", OLD + 40.0),
        delivered_agent("bob-cli-h4.4--3", OLD + 60.0),
        delivered_agent("bob-cli-h4.4--4", OLD + 80.0),
    ];
    let mut last = agent("bob-cli-h4.4--5");
    last.ended_at = Some(OLD + 100.0);
    members.push(last);
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members,
            ..bead("bob-cli-h4.4", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("unclosed"));
}

#[test]
fn delivered_staged_handoffs_keep_variant_reports_kept() {
    fn delivered_agent(
        name: &str,
        ended_at: f64,
    ) -> StrandedWorkMemberFactsWire {
        StrandedWorkMemberFactsWire {
            staged_handoff: Some("monitor".to_string()),
            staged_receipt_outcome: Some("adopted".to_string()),
            staged_delivered: true,
            ended_at: Some(ended_at),
            ..agent(name)
        }
    }
    let mut last = agent("bob-cli-h4.4--5");
    last.ended_at = Some(OLD + 100.0);
    last.declared_bead_action = Some("keep".to_string());
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![
                delivered_agent("bob-cli-h4.4--plan", OLD),
                delivered_agent("bob-cli-h4.4--1", OLD + 20.0),
                last,
            ],
            ..bead("bob-cli-h4.4", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("kept"));
}

#[test]
fn delivered_stage_lets_live_successor_own() {
    let stager = StrandedWorkMemberFactsWire {
        staged_handoff: Some("monitor".to_string()),
        staged_receipt_outcome: Some("adopted".to_string()),
        staged_delivered: true,
        ..agent("w--1")
    };
    let mut successor = live_agent("w--2", "running");
    successor.started_at = Some(OLD + 100.0);
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![stager, successor],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.owner.as_deref(), Some("w--2"));
}

#[test]
fn staged_delivered_without_adopted_receipt_still_owns() {
    for outcome in [
        None,
        Some("handoff_not_adopted".to_string()),
        Some("held".to_string()),
    ] {
        let member = StrandedWorkMemberFactsWire {
            staged_handoff: Some("plan".to_string()),
            staged_receipt_outcome: outcome,
            staged_delivered: true,
            ..agent("w--1")
        };
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members: vec![member],
                ..bead("w", "phase")
            },
            Vec::new(),
        );
        assert_eq!(verdict.state, "owned");
        assert_eq!(verdict.reason.as_deref(), Some("handoff"));
    }
}

#[test]
fn retained_workspace_overrides_stale_handoff_evidence_but_keeps_successor_owner(
) {
    let held = StrandedWorkMemberFactsWire {
        workspace_retention: true,
        staged_handoff: Some("monitor".to_string()),
        staged_receipt_outcome: Some("adopted".to_string()),
        ..agent("w--1")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![held.clone()],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");

    let successor = live_agent("w--2", "running");
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![held, successor],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.owner.as_deref(), Some("w--2"));
}

#[test]
fn failed_origin_inactive_stage_strands_and_blocks_its_waiting_ancestor() {
    let mut origin = agent("w.e1--origin");
    origin.lifecycle = "failed".to_string();
    origin.pending_handoff = Some("monitor".to_string());
    origin.handoff_inflight = true;
    origin.staged_handoff = Some("monitor".to_string());
    origin.staged_receipt_outcome = Some("handoff_not_adopted".to_string());
    origin.inactive_stage = Some(failed_stage_policy());

    // The monitor store can synthesize this as live/pending from staged
    // membership even though no proc was submitted. The same core decision
    // must suppress that stale member too.
    let mut staged_monitor = monitor("w.e1--monitor");
    staged_monitor.lifecycle = "running".to_string();
    staged_monitor.process_live = true;
    staged_monitor.started_at = Some(OLD + 10.0);
    staged_monitor.turn_state = Some("pending".to_string());
    staged_monitor.staged_handoff = Some("monitor".to_string());
    staged_monitor.staged_receipt_outcome =
        Some("handoff_not_adopted".to_string());
    staged_monitor.inactive_stage = Some(failed_stage_policy());

    let mut phase = bead("w.e1", "phase");
    phase.parent_id = Some("w".to_string());
    phase.members = vec![origin, staged_monitor];

    let mut ancestor = bead("w", "epic");
    ancestor.members = vec![live_agent("w--land", "waiting")];
    let report = reduce_stranded_work(&input(vec![phase, ancestor]));

    let phase = verdict_by(&report, "w.e1");
    assert_eq!(phase.state, "stranded");
    assert_eq!(phase.reason.as_deref(), Some("failed"));
    assert_eq!(phase.blocks, vec!["w".to_string()]);
    let ancestor = verdict_by(&report, "w");
    assert_eq!(ancestor.state, "blocked");
    assert_eq!(ancestor.blocked_by, vec!["w.e1".to_string()]);
}

#[test]
fn failed_origin_inactive_stage_respects_grace_and_workspace_retention() {
    let mut member = agent("w--origin");
    member.lifecycle = "failed".to_string();
    member.ended_at = Some(NOW - 10.0);
    member.pending_handoff = Some("monitor".to_string());
    member.staged_handoff = Some("monitor".to_string());
    member.staged_receipt_outcome = Some("handoff_not_adopted".to_string());
    member.inactive_stage = Some(failed_stage_policy());
    let settling = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member.clone()],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(settling.state, "settling");

    member.ended_at = Some(OLD);
    member.workspace_retention = true;
    let retained = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(retained.state, "stranded");
    assert_eq!(retained.reason.as_deref(), Some("failed"));
}

#[test]
fn failed_origin_receipt_only_is_not_a_live_owner() {
    let mut member = agent("w--origin");
    member.lifecycle = "failed".to_string();
    member.staged_receipt_outcome = Some("handoff_not_adopted".to_string());
    let mut facts = failed_stage_policy();
    facts.stage_validity = InactiveStageEvidenceValidityWire::Absent;
    facts.stage_id = None;
    member.inactive_stage = Some(facts);

    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("failed"));
}

#[test]
fn inactive_stage_keeps_independent_successor_and_recovery_owners() {
    let mut origin = agent("w--origin");
    origin.lifecycle = "failed".to_string();
    origin.staged_handoff = Some("monitor".to_string());
    origin.staged_receipt_outcome = Some("handoff_not_adopted".to_string());
    origin.inactive_stage = Some(failed_stage_policy());
    let mut successor = live_agent("w--successor", "running");
    successor.started_at = Some(OLD + 10.0);
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![origin.clone(), successor],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.owner.as_deref(), Some("w--successor"));

    let mut recovery = failed_stage_policy();
    recovery.recovery_state = InactiveStageRecoveryStateWire::Active;
    origin.inactive_stage = Some(recovery);
    origin.recovery_in_flight = true;
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![origin],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("recovery"));
}

#[test]
fn uncertain_inactive_stage_evidence_keeps_conservative_handoff_owner() {
    let mut member = agent("w--origin");
    member.lifecycle = "failed".to_string();
    member.staged_handoff = Some("monitor".to_string());
    member.staged_receipt_outcome = Some("handoff_not_adopted".to_string());
    let mut facts = failed_stage_policy();
    facts.execution_state = InactiveStageExecutionStateWire::Unknown;
    member.inactive_stage = Some(facts);

    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("handoff"));

    let mut remote = agent("w--remote-origin");
    remote.lifecycle = "failed".to_string();
    remote.remote = true;
    remote.staged_handoff = Some("monitor".to_string());
    remote.staged_receipt_outcome = Some("handoff_not_adopted".to_string());
    remote.inactive_stage = Some(failed_stage_policy());
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![remote],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("handoff"));
}

#[test]
fn inactive_stage_reduction_is_deterministic_when_member_order_is_shuffled() {
    let mut origin = agent("w.e1--origin");
    origin.lifecycle = "failed".to_string();
    origin.ended_at = Some(OLD + 20.0);
    origin.staged_handoff = Some("monitor".to_string());
    origin.staged_receipt_outcome = Some("handoff_not_adopted".to_string());
    origin.inactive_stage = Some(failed_stage_policy());
    let mut prior = agent("w.e1--prior");
    prior.ended_at = Some(OLD);

    let mut phase = bead("w.e1", "phase");
    phase.parent_id = Some("w".to_string());
    let mut ancestor = bead("w", "epic");
    ancestor.members = vec![live_agent("w--land", "waiting")];

    let mut first_phase = phase.clone();
    first_phase.members = vec![origin.clone(), prior.clone()];
    let first =
        reduce_stranded_work(&input(vec![first_phase, ancestor.clone()]));

    phase.members = vec![prior, origin];
    let second = reduce_stranded_work(&input(vec![ancestor, phase]));
    assert_eq!(first, second);
    assert_eq!(verdict_by(&first, "w.e1").state, "stranded");
    assert_eq!(verdict_by(&first, "w").state, "blocked");
}

#[test]
fn owned_recovery_in_flight_beats_failed_lifecycle() {
    let member = StrandedWorkMemberFactsWire {
        lifecycle: "failed".to_string(),
        recovery_in_flight: true,
        ..agent("w--1")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("recovery"));
}

#[test]
fn owned_monitor_and_gate_turn_states() {
    for (turn_kind, turn_state, reason) in [
        ("monitor", "running", "monitor"),
        ("monitor", "pending", "monitor"),
        ("monitor", "settling", "monitor"),
        ("gate", "pending", "gate"),
        ("gate", "running", "gate"),
    ] {
        let member = StrandedWorkMemberFactsWire {
            turn_kind: turn_kind.to_string(),
            lifecycle: "running".to_string(),
            process_live: true,
            ended_at: None,
            started_at: Some(OLD),
            turn_state: Some(turn_state.to_string()),
            ..monitor("w--mon")
        };
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members: vec![member],
                ..bead("w", "phase")
            },
            Vec::new(),
        );
        assert_eq!(
            verdict.state, "owned",
            "{turn_kind} turn_state {turn_state}"
        );
        assert_eq!(verdict.reason.as_deref(), Some(reason));
    }
}

#[test]
fn dead_monitor_stale_turn_state_does_not_own() {
    let member = StrandedWorkMemberFactsWire {
        turn_state: Some("running".to_string()),
        ..monitor("w--mon")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("unclosed"));
}

#[test]
fn stranded_dead_monitor_abandoned_followup() {
    let member = StrandedWorkMemberFactsWire {
        followup_pending: true,
        ..monitor("w--mon")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("followup_failed"));
    assert_eq!(verdict.owner, None);
}

#[test]
fn owned_live_monitor_followup_pending() {
    let member = StrandedWorkMemberFactsWire {
        lifecycle: "running".to_string(),
        process_live: true,
        ended_at: None,
        started_at: Some(OLD),
        followup_pending: true,
        ..monitor("w--mon")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("monitor"));
    assert_eq!(verdict.owner.as_deref(), Some("w--mon"));
}

#[test]
fn owned_queued_successor_beats_dead_monitor_pending() {
    let abandoned = StrandedWorkMemberFactsWire {
        followup_pending: true,
        ..monitor("w--mon")
    };
    let successor = live_agent("w--2", "queued");
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![abandoned, successor],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("queued"));
    assert_eq!(verdict.owner.as_deref(), Some("w--2"));
}

#[test]
fn settling_recent_dead_monitor_abandoned_followup() {
    let member = StrandedWorkMemberFactsWire {
        followup_pending: true,
        ended_at: Some(NOW - 10.0),
        ..monitor("w--mon")
    };
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "settling");
    assert_eq!(verdict.reason, None);
}

#[test]
fn owned_followup_launched_with_running_successor() {
    let launched = StrandedWorkMemberFactsWire {
        followup_outcome: Some("launched".to_string()),
        followup_agent: Some("w--2".to_string()),
        ..monitor("w--mon")
    };
    let successor = live_agent("w--2", "running");
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![launched, successor],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.owner.as_deref(), Some("w--2"));
}

#[test]
fn owner_is_newest_qualifying_member() {
    let old = live_agent("w--1", "running");
    let mut new = live_agent("w--2", "waiting");
    new.started_at = Some(OLD + 100.0);
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![old, new],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.owner.as_deref(), Some("w--2"));
    assert_eq!(verdict.reason.as_deref(), Some("waiting"));
}

#[test]
fn unknown_when_no_members() {
    let mut found = bead("w", "phase");
    found.records_available = true;
    let found = reduce(found, Vec::new());
    assert_eq!(found.state, "unknown");
    assert_eq!(found.reason.as_deref(), Some("no_records"));

    let mut missing = bead("w", "phase");
    missing.records_available = false;
    let missing = reduce(missing, Vec::new());
    assert_eq!(missing.state, "unknown");
    assert_eq!(missing.reason.as_deref(), Some("records_unavailable"));
}

#[test]
fn settling_within_grace_and_exact_boundary() {
    let mut recent = agent("w--1");
    recent.ended_at = Some(NOW - 10.0);
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![recent],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "settling");
    assert_eq!(verdict.reason, None);
    assert_eq!(verdict.since, Some(NOW - 10.0));

    let mut boundary = agent("w--1");
    boundary.ended_at = Some(NOW - 120.0);
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![boundary],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("unclosed"));
}

#[test]
fn delegation_needs_launched_child_epic() {
    for status in ["in_progress", "claimed"] {
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members: vec![agent("w--1")],
                ..bead("w", "phase")
            },
            vec![context_bead("w.e1", "epic", status, "w")],
        );
        assert_eq!(verdict.state, "delegated", "child status {status}");
        assert_eq!(verdict.delegates, vec!["w.e1".to_string()]);
        assert_eq!(verdict.reason, None);
    }

    for (kind, status) in [
        ("epic", "open"),
        ("epic", "closed"),
        ("task", "in_progress"),
        ("phase", "in_progress"),
    ] {
        let mut member = agent("w--1");
        member.declared_bead_action = Some("keep".to_string());
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members: vec![member],
                ..bead("w", "phase")
            },
            vec![context_bead("w.c", kind, status, "w")],
        );
        assert_eq!(
            verdict.state, "stranded",
            "child {kind}/{status} must not delegate"
        );
        assert!(verdict.delegates.is_empty());
    }
}

#[test]
fn cause_followup_failed_variants() {
    for outcome in [
        "error",
        "launched-degraded",
        "lost",
        "stopped",
        "not-launchable",
    ] {
        let mut newest = monitor("w--mon");
        newest.ended_at = Some(OLD + 200.0);
        newest.followup_outcome = Some(outcome.to_string());
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members: vec![agent("w--1"), newest],
                ..bead("w", "phase")
            },
            Vec::new(),
        );
        assert_eq!(verdict.state, "stranded", "outcome {outcome}");
        assert_eq!(verdict.reason.as_deref(), Some("followup_failed"));
        assert_eq!(verdict.last_turn.as_deref(), Some("w--1"));
    }
}

#[test]
fn cause_failed() {
    let mut member = agent("w--1");
    member.lifecycle = "failed".to_string();
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("failed"));
}

#[test]
fn cause_stopped() {
    let mut member = agent("w--1");
    member.lifecycle = "stopped".to_string();
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("stopped"));
}

#[test]
fn cause_lost_for_dead_local_non_terminal() {
    let mut member = agent("w--1");
    member.lifecycle = "running".to_string();
    member.ended_at = None;
    member.started_at = Some(OLD);
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![member],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("lost"));
}

#[test]
fn cause_child_landed_and_newer_agent_turn_wins() {
    let mut landed = context_bead("w.e1", "epic", "closed", "w");
    landed.closed_at = Some(OLD + 100.0);
    let verdict = reduce(kept_phase("w"), vec![landed]);
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("child_landed"));

    let mut landed = context_bead("w.e1", "epic", "closed", "w");
    landed.closed_at = Some(OLD - 100.0);
    let verdict = reduce(kept_phase("w"), vec![landed]);
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("kept"));
}

#[test]
fn cause_close_failed_kept_unclosed() {
    let mut close = agent("w--1");
    close.declared_bead_action = Some("close".to_string());
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![close],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.reason.as_deref(), Some("close_failed"));

    let verdict = reduce(kept_phase("w"), Vec::new());
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("kept"));
    assert_eq!(verdict.last_turn.as_deref(), Some("w--3"));
    assert_eq!(
        verdict.last_turn_artifact_dir.as_deref(),
        Some("/artifacts/w--3")
    );
    assert_eq!(verdict.declared_bead_action.as_deref(), Some("keep"));
    assert_eq!(verdict.session.as_deref(), Some("w"));

    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![agent("w--1")],
            ..bead("w", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.reason.as_deref(), Some("unclosed"));
}

#[test]
fn non_candidate_context_has_no_verdict() {
    let report = reduce_stranded_work(&input(vec![
        kept_phase("w"),
        context_bead("w.e1", "epic", "closed", "w"),
    ]));
    assert_eq!(report.verdicts.len(), 1);
    assert_eq!(report.verdicts[0].bead_id, "w");
    assert_eq!(report.schema_version, STRANDED_WORK_WIRE_SCHEMA_VERSION);
}

fn live_land(id: &str) -> StrandedWorkBeadFactsWire {
    StrandedWorkBeadFactsWire {
        members: vec![live_agent(&format!("{id}--land"), "waiting")],
        ..bead(id, "epic")
    }
}

fn verdict_by<'a>(
    report: &'a StrandedWorkReportWire,
    id: &str,
) -> &'a StrandedWorkVerdictWire {
    report
        .verdicts
        .iter()
        .find(|verdict| verdict.bead_id == id)
        .expect("verdict must exist")
}

#[test]
fn stranded_epic_blocks_parent_phase() {
    let mut epic = kept_phase("w.e1");
    epic.kind = "epic".to_string();
    let mut phase = live_land("w");
    phase.kind = "phase".to_string();
    phase.parent_id = None;
    epic.parent_id = Some("w".to_string());
    let report = reduce_stranded_work(&input(vec![epic, phase]));

    let leaf = verdict_by(&report, "w.e1");
    assert_eq!(leaf.state, "stranded");
    assert_eq!(leaf.blocks, vec!["w".to_string()]);

    let parent = verdict_by(&report, "w");
    assert_eq!(parent.state, "blocked");
    assert_eq!(parent.blocked_by, vec!["w.e1".to_string()]);
    assert!(parent.blocks.is_empty());
    assert_eq!(report.stranded_ids, vec!["w.e1".to_string()]);
    assert_eq!(report.blocked_ids, vec!["w".to_string()]);
}

#[test]
fn propagation_walks_through_stranded_ancestors() {
    let mut leaf = kept_phase("l");
    leaf.parent_id = Some("m".to_string());
    let mut middle = kept_phase("m");
    middle.kind = "epic".to_string();
    middle.parent_id = Some("r".to_string());
    let mut root = live_land("r");
    root.parent_id = None;
    let report = reduce_stranded_work(&input(vec![leaf, middle, root]));

    let middle_verdict = verdict_by(&report, "m");
    assert_eq!(middle_verdict.state, "stranded");
    assert_eq!(middle_verdict.blocks, vec!["r".to_string()]);
    assert_eq!(middle_verdict.blocked_by, vec!["l".to_string()]);

    let leaf_verdict = verdict_by(&report, "l");
    assert_eq!(leaf_verdict.state, "stranded");
    assert_eq!(leaf_verdict.blocks, vec!["m".to_string(), "r".to_string()]);

    let root_verdict = verdict_by(&report, "r");
    assert_eq!(root_verdict.state, "blocked");
    assert_eq!(
        root_verdict.blocked_by,
        vec!["l".to_string(), "m".to_string()]
    );
    assert_eq!(report.stranded_ids, vec!["l".to_string(), "m".to_string()]);
    assert_eq!(report.blocked_ids, vec!["r".to_string()]);
}

fn sase_1n6_beads() -> Vec<StrandedWorkBeadFactsWire> {
    let t1 = OLD;
    let t2 = OLD + 100.0;
    let t3 = OLD + 200.0;
    let t4 = OLD + 300.0;
    let t5 = OLD + 400.0;
    let mut first = agent("leaf--1");
    first.ended_at = Some(t1);
    let mut mon = monitor("leaf--mon");
    mon.ended_at = Some(t2);
    mon.followup_outcome = Some("launched".to_string());
    mon.followup_agent = Some("leaf--2".to_string());
    let mut second = agent("leaf--2");
    second.ended_at = Some(t3);
    let mut mon0 = monitor("leaf--mon-0");
    mon0.ended_at = Some(t4);
    mon0.followup_outcome = Some("launched".to_string());
    mon0.followup_agent = Some("leaf--3".to_string());
    let mut third = agent("leaf--3");
    third.ended_at = Some(t5);
    third.declared_bead_action = Some("keep".to_string());
    let leaf = StrandedWorkBeadFactsWire {
        id: "sase-1n6.5.1.5.2.1.2".to_string(),
        parent_id: Some("sase-1n6.5.1.5.2.1".to_string()),
        members: vec![first, mon, second, mon0, third],
        ..bead("sase-1n6.5.1.5.2.1.2", "phase")
    };
    let mut mid = live_land("sase-1n6.5.1.5.2.1");
    mid.parent_id = Some("sase-1n6.5.1.5".to_string());
    let mut delegated = StrandedWorkBeadFactsWire {
        members: vec![agent("sase-1n6.5.1.5--land")],
        ..bead("sase-1n6.5.1.5", "phase")
    };
    delegated.parent_id = Some("sase-1n6.5.1".to_string());
    let mut top = live_land("sase-1n6.5.1");
    top.parent_id = Some("sase-1n6".to_string());
    let root = live_land("sase-1n6");
    vec![leaf, mid, delegated, top, root]
}

#[test]
fn sase_1n6_shape() {
    let report = reduce_stranded_work(&input(sase_1n6_beads()));
    assert_eq!(
        report.stranded_ids,
        vec!["sase-1n6.5.1.5.2.1.2".to_string()]
    );

    let leaf = verdict_by(&report, "sase-1n6.5.1.5.2.1.2");
    assert_eq!(leaf.state, "stranded");
    assert_eq!(leaf.reason.as_deref(), Some("kept"));
    assert_eq!(leaf.last_turn.as_deref(), Some("leaf--3"));
    assert_eq!(
        leaf.blocks,
        vec![
            "sase-1n6.5.1.5.2.1".to_string(),
            "sase-1n6.5.1.5".to_string(),
            "sase-1n6.5.1".to_string(),
            "sase-1n6".to_string(),
        ]
    );

    let mid = verdict_by(&report, "sase-1n6.5.1.5.2.1");
    assert_eq!(mid.state, "blocked");
    assert_eq!(mid.blocked_by, vec!["sase-1n6.5.1.5.2.1.2".to_string()]);

    let delegated = verdict_by(&report, "sase-1n6.5.1.5");
    assert_eq!(delegated.state, "blocked");
    assert_eq!(delegated.delegates, vec!["sase-1n6.5.1.5.2.1".to_string()]);

    assert_eq!(
        report.blocked_ids,
        vec![
            "sase-1n6".to_string(),
            "sase-1n6.5.1".to_string(),
            "sase-1n6.5.1.5".to_string(),
            "sase-1n6.5.1.5.2.1".to_string(),
        ]
    );
    let ids: Vec<&str> =
        report.verdicts.iter().map(|v| v.bead_id.as_str()).collect();
    let mut sorted = ids.clone();
    sorted.sort();
    assert_eq!(ids, sorted);
}

#[test]
fn shuffled_input_reduces_identically() {
    let mut beads = sase_1n6_beads();
    beads.reverse();
    for bead in &mut beads {
        bead.members.reverse();
    }
    let baseline = reduce_stranded_work(&input(sase_1n6_beads()));
    let shuffled = reduce_stranded_work(&input(beads));
    assert_eq!(baseline, shuffled);
}

#[test]
fn session_root_mirror_never_outranks_its_final_member() {
    let t0 = OLD;
    let t1 = OLD + 100.0;
    let t2 = OLD + 200.0;
    let mut planner = agent("x.8--plan");
    planner.started_at = Some(t0);
    planner.ended_at = Some(t2);
    let mut coder = agent("x.8--code");
    coder.started_at = Some(t1);
    coder.ended_at = Some(t2);
    coder.declared_bead_action = Some("keep".to_string());
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![planner, coder],
            ..bead("x.8", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("kept"));
    assert_eq!(verdict.last_turn.as_deref(), Some("x.8--code"));
    assert_eq!(
        verdict.last_turn_artifact_dir.as_deref(),
        Some("/artifacts/x.8--code")
    );
    assert_eq!(verdict.declared_bead_action.as_deref(), Some("keep"));
}

#[test]
fn session_root_mirror_tie_is_order_independent() {
    let t0 = OLD;
    let t1 = OLD + 100.0;
    let t2 = OLD + 200.0;
    let mut planner = agent("x.8--plan");
    planner.started_at = Some(t0);
    planner.ended_at = Some(t2);
    let mut coder = agent("x.8--code");
    coder.started_at = Some(t1);
    coder.ended_at = Some(t2);
    coder.declared_bead_action = Some("keep".to_string());
    for members in [
        vec![planner.clone(), coder.clone()],
        vec![coder.clone(), planner.clone()],
    ] {
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members,
                ..bead("x.8", "phase")
            },
            Vec::new(),
        );
        assert_eq!(verdict.state, "stranded");
        assert_eq!(verdict.reason.as_deref(), Some("kept"));
        assert_eq!(verdict.last_turn.as_deref(), Some("x.8--code"));
        assert_eq!(
            verdict.last_turn_artifact_dir.as_deref(),
            Some("/artifacts/x.8--code")
        );
    }
}

#[test]
fn session_root_mirror_unclosed_still_reports_coder() {
    let t0 = OLD;
    let t1 = OLD + 100.0;
    let t2 = OLD + 200.0;
    let mut planner = agent("x.8--plan");
    planner.started_at = Some(t0);
    planner.ended_at = Some(t2);
    let mut coder = agent("x.8--code");
    coder.started_at = Some(t1);
    coder.ended_at = Some(t2);
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![planner, coder],
            ..bead("x.8", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("unclosed"));
    assert_eq!(verdict.last_turn.as_deref(), Some("x.8--code"));
    assert_eq!(
        verdict.last_turn_artifact_dir.as_deref(),
        Some("/artifacts/x.8--code")
    );
}

#[test]
fn owner_tie_prefers_later_started_member() {
    let t2 = OLD + 200.0;
    let mut early = live_agent("w--1", "running");
    early.ended_at = Some(t2);
    early.started_at = Some(OLD);
    let mut late = live_agent("w--2", "running");
    late.ended_at = Some(t2);
    late.started_at = Some(OLD + 100.0);
    for members in [
        vec![early.clone(), late.clone()],
        vec![late.clone(), early.clone()],
    ] {
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members,
                ..bead("w", "phase")
            },
            Vec::new(),
        );
        assert_eq!(verdict.state, "owned");
        assert_eq!(verdict.owner.as_deref(), Some("w--2"));
    }
}

#[test]
fn full_tie_still_breaks_by_name() {
    let t = OLD + 200.0;
    let mut first = agent("w--1");
    first.started_at = Some(t);
    first.ended_at = Some(t);
    first.declared_bead_action = Some("keep".to_string());
    let mut second = agent("w--2");
    second.started_at = Some(t);
    second.ended_at = Some(t);
    second.declared_bead_action = Some("keep".to_string());
    for members in [
        vec![first.clone(), second.clone()],
        vec![second.clone(), first.clone()],
    ] {
        let verdict = reduce(
            StrandedWorkBeadFactsWire {
                members,
                ..bead("w", "phase")
            },
            Vec::new(),
        );
        assert_eq!(verdict.last_turn.as_deref(), Some("w--2"));
        assert_eq!(verdict.reason.as_deref(), Some("kept"));
    }
}

#[test]
fn wire_defaults_and_unknown_fields() {
    let value = serde_json::json!({
        "now": NOW,
        "beads": [],
    });
    let parsed: StrandedWorkInputWire = serde_json::from_value(value).unwrap();
    assert_eq!(parsed.schema_version, STRANDED_WORK_WIRE_SCHEMA_VERSION);
    assert!((parsed.settle_grace_seconds - 120.0).abs() < f64::EPSILON);

    let bad = serde_json::json!({
        "now": NOW,
        "beads": [],
        "bogus": true,
    });
    assert!(serde_json::from_value::<StrandedWorkInputWire>(bad).is_err());
}

#[test]
fn relaunch_in_flight_owns_dead_running_past_grace() {
    let mut dead = agent("w.1--1");
    dead.lifecycle = "running".to_string();
    dead.started_at = Some(OLD);
    dead.ended_at = None;
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![dead],
            relaunch_in_flight: true,
            ..bead("w.1", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("relaunch"));
    assert_eq!(verdict.owner.as_deref(), Some("w.1"));
}

#[test]
fn relaunch_in_flight_owns_older_terminal_turn() {
    let mut kept = kept_phase("w.2");
    kept.relaunch_in_flight = true;
    let verdict = reduce(kept, Vec::new());
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("relaunch"));
    assert_eq!(verdict.owner.as_deref(), Some("w.2"));
}

#[test]
fn relaunch_in_flight_owns_empty_members_with_completion_failure() {
    let failed_at = "2027-01-15T08:00:00Z";
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            id: "w.3".to_string(),
            kind: "phase".to_string(),
            status: "in_progress".to_string(),
            candidate: true,
            assignee: Some("w.3".to_string()),
            members: Vec::new(),
            completion_failure: Some(recovered_failure(failed_at)),
            relaunch_in_flight: true,
            ..StrandedWorkBeadFactsWire::default()
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.reason.as_deref(), Some("relaunch"));
}

#[test]
fn live_replacement_member_beats_relaunch_in_flight() {
    let mut dead = agent("w.4--old");
    dead.declared_bead_action = Some("keep".to_string());
    let live = live_agent("w.4--new", "running");
    let verdict = reduce(
        StrandedWorkBeadFactsWire {
            members: vec![dead, live],
            relaunch_in_flight: true,
            ..bead("w.4", "phase")
        },
        Vec::new(),
    );
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.owner.as_deref(), Some("w.4--new"));
    assert_eq!(verdict.reason.as_deref(), Some("running"));
}

#[test]
fn relaunch_in_flight_parent_epic_is_not_blocked() {
    let mut child = kept_phase("w.5");
    child.parent_id = Some("w".to_string());
    child.relaunch_in_flight = true;
    let parent = bead("w", "epic");
    let report = reduce_stranded_work(&input(vec![child, parent]));
    let child_verdict = report
        .verdicts
        .iter()
        .find(|verdict| verdict.bead_id == "w.5")
        .unwrap();
    assert_eq!(child_verdict.state, "owned");
    let parent_verdict = report
        .verdicts
        .iter()
        .find(|verdict| verdict.bead_id == "w")
        .unwrap();
    assert_ne!(parent_verdict.state, "blocked");
    assert!(report.blocked_ids.is_empty());
}

#[test]
fn omitted_relaunch_in_flight_defaults_to_false() {
    let value = serde_json::json!({
        "id": "w.6",
        "kind": "phase",
        "status": "in_progress",
        "candidate": true,
        "assignee": "w.6",
        "members": [],
    });
    let parsed: StrandedWorkBeadFactsWire =
        serde_json::from_value(value).unwrap();
    assert!(!parsed.relaunch_in_flight);
    let kept = kept_phase("w.6");
    assert!(!kept.relaunch_in_flight);
    let verdict = reduce(kept, Vec::new());
    assert_eq!(verdict.state, "stranded");
    assert_eq!(verdict.reason.as_deref(), Some("kept"));
}

/// One linked member of the `dev-3w.1.2` incident shape.
fn linked(
    name: &str,
    kind: &str,
    timestamp: &str,
    parent: Option<&str>,
    started: f64,
    ended: f64,
) -> StrandedWorkMemberFactsWire {
    StrandedWorkMemberFactsWire {
        turn_kind: kind.to_string(),
        started_at: Some(started),
        ended_at: Some(ended),
        session: Some("dev-3w.1.2".to_string()),
        role: Some(if kind == "agent" { "root" } else { kind }.to_string()),
        artifact_timestamp: Some(timestamp.to_string()),
        parent_timestamp: parent.map(str::to_string),
        ..agent(name)
    }
}

/// A root that ends 7s after the member that really ran last.
fn late_root_session() -> Vec<StrandedWorkMemberFactsWire> {
    vec![
        linked("plan", "agent", "t1", None, OLD - 900.0, OLD),
        linked("esc", "agent", "t2", Some("t1"), OLD - 300.0, OLD - 7.0),
    ]
}

/// Verdict for `members`, asserting that input order does not matter.
fn verdict_for(
    members: Vec<StrandedWorkMemberFactsWire>,
) -> StrandedWorkVerdictWire {
    let mut reversed = members.clone();
    reversed.reverse();
    let mut forward = bead("dev-3w.1.2", "phase");
    forward.members = members;
    let mut backward = bead("dev-3w.1.2", "phase");
    backward.members = reversed;
    let verdict = reduce(forward, vec![]);
    assert_eq!(verdict, reduce(backward, vec![]));
    verdict
}

#[test]
fn late_root_steps_aside_for_its_last_agent() {
    let verdict = verdict_for(late_root_session());
    assert_eq!(verdict.last_turn.as_deref(), Some("esc"));
    assert_eq!(
        verdict.last_turn_artifact_dir.as_deref(),
        Some("/artifacts/esc")
    );

    // The declared action comes from the same turn.
    let mut kept = late_root_session();
    kept[1].declared_bead_action = Some("keep".to_string());
    let verdict = verdict_for(kept);
    assert_eq!(verdict.reason.as_deref(), Some("kept"));
    assert_eq!(verdict.declared_bead_action.as_deref(), Some("keep"));

    // A later gate changes neither.
    let mut gated = late_root_session();
    gated.push(linked(
        "gate",
        "gate",
        "t3",
        Some("t2"),
        OLD - 6.0,
        OLD - 5.0,
    ));
    assert_eq!(verdict_for(gated).last_turn.as_deref(), Some("esc"));
}

#[test]
fn late_root_does_not_hide_a_failed_followup() {
    let mut gate =
        linked("gate", "gate", "t2", Some("t1"), OLD - 9.0, OLD - 7.0);
    gate.followup_outcome = Some("failed".to_string());
    let verdict = verdict_for(vec![
        linked("plan", "agent", "t1", None, OLD - 900.0, OLD),
        gate,
    ]);
    assert_eq!(verdict.reason.as_deref(), Some("followup_failed"));
    // A gate alone leaves the root as the last agent.
    assert_eq!(verdict.last_turn.as_deref(), Some("plan"));
}

#[test]
fn root_without_a_linked_agent_keeps_the_recency_order() {
    let lone = vec![linked("plan", "agent", "t1", None, OLD - 900.0, OLD)];
    assert_eq!(verdict_for(lone).last_turn.as_deref(), Some("plan"));

    // Missing root record: nothing links to `plan`.
    let mut broken = late_root_session();
    broken[1].parent_timestamp = Some("gone".to_string());
    assert_eq!(verdict_for(broken).last_turn.as_deref(), Some("plan"));

    // Two members claim the parent timestamp, so the link is ambiguous.
    let mut ambiguous = late_root_session();
    ambiguous.push(linked(
        "twin",
        "agent",
        "t1",
        None,
        OLD - 900.0,
        OLD - 60.0,
    ));
    assert_eq!(verdict_for(ambiguous).last_turn.as_deref(), Some("plan"));

    // A cycle never reaches the root.
    let mut cyclic = late_root_session();
    cyclic[1].parent_timestamp = Some("t3".to_string());
    cyclic.push(linked(
        "c",
        "agent",
        "t3",
        Some("t2"),
        OLD - 90.0,
        OLD - 60.0,
    ));
    assert_eq!(verdict_for(cyclic).last_turn.as_deref(), Some("plan"));

    // A numbered follow-up also has role `root`, but its parent rules it out.
    let mut numbered = late_root_session();
    numbered.push(linked(
        "one",
        "agent",
        "t3",
        Some("t2"),
        OLD - 5.0,
        OLD + 5.0,
    ));
    assert_eq!(verdict_for(numbered).last_turn.as_deref(), Some("one"));
}

#[test]
fn late_root_yields_with_missing_or_tied_starts() {
    let mut missing = late_root_session();
    missing[0].started_at = None;
    missing[1].started_at = None;
    assert_eq!(verdict_for(missing).last_turn.as_deref(), Some("esc"));

    let mut tied = late_root_session();
    tied[0].started_at = Some(OLD - 300.0);
    assert_eq!(verdict_for(tied).last_turn.as_deref(), Some("esc"));
}

#[test]
fn an_older_generation_does_not_move_the_newer_root_aside() {
    // Same session name, two generations; only the older one has a follow-up.
    let mut members = late_root_session();
    members.push(linked("next", "agent", "t9", None, OLD + 10.0, OLD + 20.0));
    assert_eq!(verdict_for(members).last_turn.as_deref(), Some("next"));
}

#[test]
fn live_root_still_owns_the_bead() {
    let mut members = late_root_session();
    members[0].lifecycle = "running".to_string();
    members[0].process_live = true;
    members[0].ended_at = None;
    let verdict = verdict_for(members);
    assert_eq!(verdict.state, "owned");
    assert_eq!(verdict.owner.as_deref(), Some("plan"));
}

#[test]
fn stood_down_recovery_is_never_the_last_turn() {
    let stood_down = |parent: &str| StrandedWorkMemberFactsWire {
        strand_stood_down: true,
        ..linked("skip", "agent", "t5", Some(parent), OLD + 50.0, OLD + 60.0)
    };
    let mut members = late_root_session();
    members[1].declared_bead_action = Some("keep".to_string());
    members.push(stood_down("t2"));
    let verdict = verdict_for(members);
    assert_eq!(verdict.last_turn.as_deref(), Some("esc"));
    assert_eq!(verdict.reason.as_deref(), Some("kept"));

    // It is not the descendant that moves a root aside either.
    let verdict = verdict_for(vec![
        linked("plan", "agent", "t1", None, OLD - 900.0, OLD),
        stood_down("t1"),
    ]);
    assert_eq!(verdict.last_turn.as_deref(), Some("plan"));

    // A child that landed is still the cause when only the skip is newer.
    let mut landed = bead("dev-3w.1.2", "phase");
    landed.members = vec![
        linked("plan", "agent", "t1", None, OLD - 900.0, OLD),
        stood_down("t1"),
    ];
    let mut child = context_bead("child", "epic", "closed", "dev-3w.1.2");
    child.closed_at = Some(OLD + 30.0);
    let verdict = reduce(landed, vec![child]);
    assert_eq!(verdict.reason.as_deref(), Some("child_landed"));
}
