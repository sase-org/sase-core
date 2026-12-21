//! Transitions, replay, budget, and each strand-eligibility skip reason.

use std::collections::BTreeMap;

use crate::capability_rung::{
    CapabilityFloorsWire, CapabilityModelFactsWire, EscalationTrigger,
};
use crate::stranded_work::{
    StrandedWorkVerdictWire, STRANDED_CAUSE_FAILED, STRANDED_CAUSE_KEPT,
    STRANDED_CAUSE_STOPPED, STRANDED_CAUSE_UNCLOSED, STRANDED_STATE_BLOCKED,
    STRANDED_STATE_OWNED, STRANDED_STATE_SETTLING, STRANDED_STATE_STRANDED,
};

use super::{
    apply_escalation_incident_transition, build_escalation_episode_key,
    escalation_episode_budget, escalation_trigger_class,
    strand_escalation_eligible, EscalationEpisodeBudgetRequestWire,
    EscalationEpisodeKeyRequestWire, EscalationEpisodeKeyWire,
    EscalationIncidentError, EscalationIncidentEventKind,
    EscalationIncidentEventWire, EscalationIncidentOutcome,
    EscalationIncidentState, EscalationIncidentWire, EscalationLedgerEntryWire,
    EscalationLedgerViewWire, EscalationTriggerClass,
    StrandEligibilityPolicyWire, StrandEligibilityRequestWire,
    StrandLastTurnFactsWire, ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
    SKIP_AT_OR_ABOVE_FLOOR, SKIP_AUTO_RESTART, SKIP_BEFORE_ROLLOUT_CUTOFF,
    SKIP_CAUSE_NOT_CONFIGURED, SKIP_EPISODE_ALREADY_LEDGERED,
    SKIP_FLOOR_DISABLED, SKIP_GATE, SKIP_HIJACKED, SKIP_KILLED,
    SKIP_LIVE_OWNER, SKIP_MONITOR, SKIP_NOT_STRANDED_LEAF, SKIP_PINNED_EXEMPT,
    SKIP_RECOVERY_IN_FLIGHT, SKIP_SETTLE_GRACE, SKIP_STAGED_HANDOFF,
    SKIP_STOPPED,
};

const NOW: f64 = 1_800_000_000.0;
const SINCE: f64 = NOW - 600.0;
const CUTOFF: f64 = NOW - 86_400.0;

fn session_key(session_id: &str) -> EscalationEpisodeKeyWire {
    EscalationEpisodeKeyWire::SessionBoundary {
        session_id: session_id.to_owned(),
    }
}

fn strand_key(
    project: &str,
    bead_id: &str,
    stranded_since: f64,
) -> EscalationEpisodeKeyWire {
    EscalationEpisodeKeyWire::Strand {
        project: project.to_owned(),
        bead_id: bead_id.to_owned(),
        stranded_since,
    }
}

fn reserve_event() -> EscalationIncidentEventWire {
    EscalationIncidentEventWire {
        event: EscalationIncidentEventKind::Reserve,
        at: Some("2026-12-11T00:00:00Z".to_owned()),
        incident_id: Some("inc-1".to_owned()),
        trigger: Some(EscalationTrigger::Question),
        episode_key: Some(session_key("sess-a")),
        from_rung: Some("@medium".to_owned()),
        to_rung: Some("@xlarge".to_owned()),
        concrete: Some("claude/opus@xhigh".to_owned()),
        provider_switched: false,
        policy_digest: Some("v1:test".to_owned()),
        predecessor: Some("agent.1".to_owned()),
        successor: None,
        payload: None,
        staged_identity: Some("stage-1".to_owned()),
        launch_identity: None,
        category: None,
        reason: None,
    }
}

fn apply(
    current: Option<&EscalationIncidentWire>,
    event: &EscalationIncidentEventWire,
) -> EscalationIncidentWire {
    apply_escalation_incident_transition(current, event)
        .expect("transition")
        .incident
}

fn reserved() -> EscalationIncidentWire {
    apply(None, &reserve_event())
}

#[test]
fn reserve_preserves_application_owned_payload_fields() {
    let mut event = reserve_event();
    event.payload = Some(BTreeMap::from([
        ("project".to_owned(), serde_json::json!("demo")),
        ("bead_id".to_owned(), serde_json::json!("sase-demo.1")),
        (
            "last_turn_artifact_dir".to_owned(),
            serde_json::json!("/tmp/agent-a"),
        ),
        ("cause".to_owned(), serde_json::json!("kept")),
    ]));

    let incident = apply(None, &event);

    assert_eq!(incident.payload["project"], serde_json::json!("demo"));
    assert_eq!(
        incident.payload["bead_id"],
        serde_json::json!("sase-demo.1")
    );
    assert_eq!(
        incident.payload["last_turn_artifact_dir"],
        serde_json::json!("/tmp/agent-a")
    );
    assert_eq!(incident.payload["cause"], serde_json::json!("kept"));
}

fn launched() -> EscalationIncidentWire {
    let reserved = reserved();
    apply(
        Some(&reserved),
        &EscalationIncidentEventWire {
            event: EscalationIncidentEventKind::Launch,
            at: Some("2026-12-11T00:00:01Z".to_owned()),
            launch_identity: Some("launch-1".to_owned()),
            successor: Some("agent.1--esc".to_owned()),
            staged_identity: Some("stage-1".to_owned()),
            ..reserve_event()
        },
    )
}

fn full_candidates() -> BTreeMap<String, Vec<String>> {
    BTreeMap::from([
        ("@medium".to_owned(), vec!["claude/sonnet@xhigh".to_owned()]),
        ("@xlarge".to_owned(), vec!["claude/opus@xhigh".to_owned()]),
    ])
}

fn eligibility_policy() -> StrandEligibilityPolicyWire {
    StrandEligibilityPolicyWire {
        floors: CapabilityFloorsWire {
            strand: Some("@xlarge".to_owned()),
            ..CapabilityFloorsWire::default()
        },
        ladder: ["@xsmall", "@small", "@medium", "@large", "@xlarge"]
            .into_iter()
            .map(str::to_owned)
            .collect(),
        top_models: vec!["claude/claude-fable-*".to_owned()],
        respect_pinned_models: true,
        strand_causes: vec![
            STRANDED_CAUSE_KEPT.to_owned(),
            STRANDED_CAUSE_UNCLOSED.to_owned(),
        ],
        rollout_cutoff: Some(CUTOFF),
        settle_grace_seconds: 120.0,
    }
}

fn medium_facts() -> StrandLastTurnFactsWire {
    StrandLastTurnFactsWire {
        model_facts: CapabilityModelFactsWire {
            alias: Some("medium".to_owned()),
            provider: Some("claude".to_owned()),
            model: Some("sonnet".to_owned()),
            effort: Some("xhigh".to_owned()),
            ..CapabilityModelFactsWire::default()
        },
        ..StrandLastTurnFactsWire::default()
    }
}

fn stranded_verdict(cause: &str) -> StrandedWorkVerdictWire {
    StrandedWorkVerdictWire {
        bead_id: "sase-1x4.2".to_owned(),
        kind: "phase".to_owned(),
        state: STRANDED_STATE_STRANDED.to_owned(),
        reason: Some(cause.to_owned()),
        since: Some(SINCE),
        ..StrandedWorkVerdictWire::default()
    }
}

fn eligibility_request(
    verdict: StrandedWorkVerdictWire,
    facts: StrandLastTurnFactsWire,
) -> StrandEligibilityRequestWire {
    StrandEligibilityRequestWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        verdict,
        last_turn_facts: facts,
        policy: eligibility_policy(),
        ledger: EscalationLedgerViewWire::default(),
        now: NOW,
        project: "sase".to_owned(),
        alias_candidates: full_candidates(),
    }
}

#[test]
fn questions_and_plans_share_session_class() {
    assert_eq!(
        escalation_trigger_class(EscalationTrigger::Question),
        EscalationTriggerClass::SessionBoundary
    );
    assert_eq!(
        escalation_trigger_class(EscalationTrigger::TalePlan),
        EscalationTriggerClass::SessionBoundary
    );
    assert_eq!(
        escalation_trigger_class(EscalationTrigger::EpicPlan),
        EscalationTriggerClass::SessionBoundary
    );
    assert_eq!(
        escalation_trigger_class(EscalationTrigger::LegendPlan),
        EscalationTriggerClass::SessionBoundary
    );
    assert_eq!(
        escalation_trigger_class(EscalationTrigger::Voluntary),
        EscalationTriggerClass::SessionBoundary
    );
    assert_eq!(
        escalation_trigger_class(EscalationTrigger::Strand),
        EscalationTriggerClass::Strand
    );
}

#[test]
fn reserve_creates_reserved_incident() {
    let out = apply_escalation_incident_transition(None, &reserve_event())
        .expect("reserve");
    assert!(!out.replayed);
    assert_eq!(out.incident.state, EscalationIncidentState::Reserved);
    assert_eq!(out.incident.incident_id, "inc-1");
    assert_eq!(out.incident.from_rung.as_deref(), Some("@medium"));
    assert_eq!(out.incident.to_rung.as_deref(), Some("@xlarge"));
    assert_eq!(out.incident.concrete.as_deref(), Some("claude/opus@xhigh"));
    assert_eq!(out.incident.policy_digest, "v1:test");
    assert_eq!(out.incident.outcome, None);
    assert_eq!(out.incident.staged_identity.as_deref(), Some("stage-1"));
}

#[test]
fn reserve_replay_same_identity_is_noop() {
    let first = reserved();
    let out =
        apply_escalation_incident_transition(Some(&first), &reserve_event())
            .expect("replay");
    assert!(out.replayed);
    assert_eq!(out.incident, first);
}

#[test]
fn reserve_different_staged_identity_is_second_writer() {
    let first = reserved();
    let mut event = reserve_event();
    event.staged_identity = Some("stage-other".to_owned());
    let err = apply_escalation_incident_transition(Some(&first), &event)
        .expect_err("second writer");
    assert_eq!(
        err,
        EscalationIncidentError::SecondWriter {
            incident_id: "inc-1".to_owned(),
            field: "staged_identity".to_owned(),
        }
    );
}

#[test]
fn launch_moves_reserved_to_launched() {
    let incident = launched();
    assert_eq!(incident.state, EscalationIncidentState::Launched);
    assert_eq!(incident.launch_identity.as_deref(), Some("launch-1"));
    assert_eq!(incident.successor.as_deref(), Some("agent.1--esc"));
}

#[test]
fn launch_replay_same_identity_is_noop() {
    let first = launched();
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::Launch;
    event.launch_identity = Some("launch-1".to_owned());
    event.staged_identity = Some("stage-1".to_owned());
    let out = apply_escalation_incident_transition(Some(&first), &event)
        .expect("replay");
    assert!(out.replayed);
    assert_eq!(out.incident, first);
}

#[test]
fn launch_different_identity_is_second_writer() {
    let first = launched();
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::Launch;
    event.launch_identity = Some("launch-other".to_owned());
    let err = apply_escalation_incident_transition(Some(&first), &event)
        .expect_err("second writer");
    assert_eq!(
        err,
        EscalationIncidentError::SecondWriter {
            incident_id: "inc-1".to_owned(),
            field: "launch_identity".to_owned(),
        }
    );
}

#[test]
fn launch_without_current_is_illegal() {
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::Launch;
    event.launch_identity = Some("launch-1".to_owned());
    let err = apply_escalation_incident_transition(None, &event)
        .expect_err("illegal");
    assert_eq!(
        err,
        EscalationIncidentError::IllegalTransition {
            state: "none".to_owned(),
            event: "launch".to_owned(),
        }
    );
}

#[test]
fn launched_resolves() {
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::Resolve;
    let out = apply(Some(&launched()), &event);
    assert_eq!(out.state, EscalationIncidentState::Resolved);
    assert_eq!(out.outcome, Some(EscalationIncidentOutcome::Resolved));
}

#[test]
fn launched_forwards_with_category() {
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::Forward;
    event.category = Some("authority".to_owned());
    let out = apply(Some(&launched()), &event);
    assert_eq!(out.state, EscalationIncidentState::Forwarded);
    assert_eq!(out.outcome, Some(EscalationIncidentOutcome::Forwarded));
    assert_eq!(out.category.as_deref(), Some("authority"));
}

#[test]
fn forward_defaults_category_to_unspecified() {
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::Forward;
    let out = apply(Some(&launched()), &event);
    assert_eq!(out.category.as_deref(), Some("unspecified"));
}

#[test]
fn launched_fails_and_cancels() {
    let mut fail = reserve_event();
    fail.event = EscalationIncidentEventKind::Fail;
    fail.reason = Some("provider gone".to_owned());
    let failed = apply(Some(&launched()), &fail);
    assert_eq!(failed.state, EscalationIncidentState::Failed);
    assert_eq!(failed.reason.as_deref(), Some("provider gone"));

    let mut cancel = reserve_event();
    cancel.event = EscalationIncidentEventKind::Cancel;
    let cancelled = apply(Some(&launched()), &cancel);
    assert_eq!(cancelled.state, EscalationIncidentState::Cancelled);
    assert_eq!(
        cancelled.outcome,
        Some(EscalationIncidentOutcome::Cancelled)
    );
}

#[test]
fn reserved_can_fail_or_cancel_or_fail_open() {
    let mut fail = reserve_event();
    fail.event = EscalationIncidentEventKind::Fail;
    assert_eq!(
        apply(Some(&reserved()), &fail).state,
        EscalationIncidentState::Failed
    );
    let mut cancel = reserve_event();
    cancel.event = EscalationIncidentEventKind::Cancel;
    assert_eq!(
        apply(Some(&reserved()), &cancel).state,
        EscalationIncidentState::Cancelled
    );
    let mut fail_open = reserve_event();
    fail_open.event = EscalationIncidentEventKind::FailOpen;
    fail_open.reason = Some("pipe chain full".to_owned());
    let out = apply(Some(&reserved()), &fail_open);
    assert_eq!(out.state, EscalationIncidentState::FailOpen);
    assert_eq!(out.outcome, Some(EscalationIncidentOutcome::FailOpen));
}

#[test]
fn reserved_to_resolved_is_illegal() {
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::Resolve;
    let err = apply_escalation_incident_transition(Some(&reserved()), &event)
        .expect_err("illegal");
    assert_eq!(
        err,
        EscalationIncidentError::IllegalTransition {
            state: "reserved".to_owned(),
            event: "resolve".to_owned(),
        }
    );
}

#[test]
fn launched_to_fail_open_is_illegal() {
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::FailOpen;
    let err = apply_escalation_incident_transition(Some(&launched()), &event)
        .expect_err("illegal");
    assert_eq!(
        err,
        EscalationIncidentError::IllegalTransition {
            state: "launched".to_owned(),
            event: "fail_open".to_owned(),
        }
    );
}

#[test]
fn fail_open_from_none_records_terminal_incident() {
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::FailOpen;
    event.reason = Some("no candidates at @xlarge".to_owned());
    let out =
        apply_escalation_incident_transition(None, &event).expect("fail_open");
    assert!(!out.replayed);
    assert_eq!(out.incident.state, EscalationIncidentState::FailOpen);
    assert_eq!(
        out.incident.outcome,
        Some(EscalationIncidentOutcome::FailOpen)
    );
    assert_eq!(
        out.incident.reason.as_deref(),
        Some("no candidates at @xlarge")
    );
}

#[test]
fn terminal_replay_is_noop() {
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::Resolve;
    let resolved = apply(Some(&launched()), &event);
    let out = apply_escalation_incident_transition(Some(&resolved), &event)
        .expect("replay");
    assert!(out.replayed);
    assert_eq!(out.incident, resolved);
}

#[test]
fn forward_replay_rejects_different_category() {
    let mut event = reserve_event();
    event.event = EscalationIncidentEventKind::Forward;
    event.category = Some("authority".to_owned());
    let forwarded = apply(Some(&launched()), &event);
    event.category = Some("secret".to_owned());
    let err = apply_escalation_incident_transition(Some(&forwarded), &event)
        .expect_err("mismatch");
    assert_eq!(
        err,
        EscalationIncidentError::IllegalTransition {
            state: "forwarded".to_owned(),
            event: "forward".to_owned(),
        }
    );
}

#[test]
fn mismatched_incident_id_is_identity_error() {
    let mut event = reserve_event();
    event.incident_id = Some("inc-other".to_owned());
    let err = apply_escalation_incident_transition(Some(&reserved()), &event)
        .expect_err("mismatch");
    assert_eq!(
        err,
        EscalationIncidentError::IdentityMismatch {
            field: "incident_id".to_owned(),
        }
    );
}

#[test]
fn unsupported_schema_is_rejected() {
    let mut current = reserved();
    current.schema_version = 99;
    let err =
        apply_escalation_incident_transition(Some(&current), &reserve_event())
            .expect_err("schema");
    assert_eq!(err, EscalationIncidentError::UnsupportedSchema(99));
}

#[test]
fn episode_key_builder_session_and_strand() {
    let session =
        build_escalation_episode_key(&EscalationEpisodeKeyRequestWire {
            schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
            trigger: EscalationTrigger::Question,
            session_id: Some("sess-a".to_owned()),
            ..EscalationEpisodeKeyRequestWire::default()
        })
        .expect("session");
    assert_eq!(session, session_key("sess-a"));
    let strand =
        build_escalation_episode_key(&EscalationEpisodeKeyRequestWire {
            schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
            trigger: EscalationTrigger::Strand,
            project: Some("sase".to_owned()),
            bead_id: Some("sase-1x4.2".to_owned()),
            stranded_since: Some(SINCE),
            ..EscalationEpisodeKeyRequestWire::default()
        })
        .expect("strand");
    assert_eq!(strand, strand_key("sase", "sase-1x4.2", SINCE));
}

fn budget(
    key: EscalationEpisodeKeyWire,
    ledger: EscalationLedgerViewWire,
) -> crate::escalation_incident::EscalationEpisodeBudgetWire {
    escalation_episode_budget(&EscalationEpisodeBudgetRequestWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        episode_key: key,
        ledger,
    })
    .expect("budget")
}

#[test]
fn empty_ledger_is_available() {
    let out =
        budget(session_key("sess-a"), EscalationLedgerViewWire::default());
    assert!(out.available);
    assert_eq!(out.existing_incident_id, None);
}

#[test]
fn matching_session_key_is_unavailable() {
    let ledger = EscalationLedgerViewWire {
        incidents: vec![EscalationLedgerEntryWire {
            incident_id: "inc-1".to_owned(),
            episode_key: session_key("sess-a"),
            state: Some(EscalationIncidentState::Launched),
        }],
    };
    let out = budget(session_key("sess-a"), ledger);
    assert!(!out.available);
    assert_eq!(out.existing_incident_id.as_deref(), Some("inc-1"));
}

#[test]
fn questions_and_plans_share_budget_key() {
    let question =
        build_escalation_episode_key(&EscalationEpisodeKeyRequestWire {
            schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
            trigger: EscalationTrigger::Question,
            session_id: Some("sess-a".to_owned()),
            ..EscalationEpisodeKeyRequestWire::default()
        })
        .unwrap();
    let plan = build_escalation_episode_key(&EscalationEpisodeKeyRequestWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        trigger: EscalationTrigger::EpicPlan,
        session_id: Some("sess-a".to_owned()),
        ..EscalationEpisodeKeyRequestWire::default()
    })
    .unwrap();
    assert!(question.same_episode(&plan));
    let ledger = EscalationLedgerViewWire {
        incidents: vec![EscalationLedgerEntryWire {
            incident_id: "inc-q".to_owned(),
            episode_key: question,
            state: None,
        }],
    };
    let out = budget(plan, ledger);
    assert!(!out.available);
}

#[test]
fn lineage_inherit_keeps_session_key() {
    // A rename or fork still passes the original session_id.
    let original = session_key("sess-root");
    let successor = session_key("sess-root");
    assert!(original.same_episode(&successor));
}

#[test]
fn strand_key_is_independent_of_session() {
    let ledger = EscalationLedgerViewWire {
        incidents: vec![EscalationLedgerEntryWire {
            incident_id: "inc-q".to_owned(),
            episode_key: session_key("sess-a"),
            state: None,
        }],
    };
    let out = budget(strand_key("sase", "sase-1x4.2", SINCE), ledger);
    assert!(out.available);
}

#[test]
fn matching_strand_key_is_unavailable() {
    let key = strand_key("sase", "sase-1x4.2", SINCE);
    let ledger = EscalationLedgerViewWire {
        incidents: vec![EscalationLedgerEntryWire {
            incident_id: "inc-s".to_owned(),
            episode_key: key.clone(),
            state: Some(EscalationIncidentState::Reserved),
        }],
    };
    let out = budget(key, ledger);
    assert!(!out.available);
    assert_eq!(out.existing_incident_id.as_deref(), Some("inc-s"));
}

#[test]
fn different_stranded_since_is_a_new_episode() {
    let ledger = EscalationLedgerViewWire {
        incidents: vec![EscalationLedgerEntryWire {
            incident_id: "inc-old".to_owned(),
            episode_key: strand_key("sase", "sase-1x4.2", SINCE),
            state: None,
        }],
    };
    let out = budget(strand_key("sase", "sase-1x4.2", SINCE + 10.0), ledger);
    assert!(out.available);
}

fn assert_skip(request: StrandEligibilityRequestWire, reason: &str) {
    let out = strand_escalation_eligible(&request).expect("eligible fn");
    assert!(!out.eligible, "expected skip {reason}, got {out:?}");
    assert_eq!(out.reason.as_deref(), Some(reason));
    assert_eq!(out.episode_key, None);
}

#[test]
fn kept_leaf_below_floor_is_eligible() {
    let out = strand_escalation_eligible(&eligibility_request(
        stranded_verdict(STRANDED_CAUSE_KEPT),
        medium_facts(),
    ))
    .expect("eligible");
    assert!(out.eligible);
    assert_eq!(out.recovery, "pending");
    assert_eq!(out.reason, None);
    assert_eq!(
        out.episode_key,
        Some(strand_key("sase", "sase-1x4.2", SINCE))
    );
}

#[test]
fn unclosed_leaf_below_floor_is_eligible() {
    let out = strand_escalation_eligible(&eligibility_request(
        stranded_verdict(STRANDED_CAUSE_UNCLOSED),
        medium_facts(),
    ))
    .expect("eligible");
    assert!(out.eligible);
}

#[test]
fn unknown_rank_is_below_floor() {
    let out = strand_escalation_eligible(&eligibility_request(
        stranded_verdict(STRANDED_CAUSE_KEPT),
        StrandLastTurnFactsWire::default(),
    ))
    .expect("eligible");
    assert!(out.eligible);
}

#[test]
fn skip_cause_not_configured() {
    assert_skip(
        eligibility_request(
            stranded_verdict(STRANDED_CAUSE_FAILED),
            medium_facts(),
        ),
        SKIP_CAUSE_NOT_CONFIGURED,
    );
}

#[test]
fn skip_stopped_even_if_configured() {
    let mut request = eligibility_request(
        stranded_verdict(STRANDED_CAUSE_STOPPED),
        medium_facts(),
    );
    request
        .policy
        .strand_causes
        .push(STRANDED_CAUSE_STOPPED.to_owned());
    assert_skip(request, SKIP_STOPPED);
}

#[test]
fn skip_killed() {
    let mut facts = medium_facts();
    facts.killed = true;
    assert_skip(
        eligibility_request(stranded_verdict(STRANDED_CAUSE_KEPT), facts),
        SKIP_KILLED,
    );
}

#[test]
fn skip_hijacked() {
    let mut facts = medium_facts();
    facts.hijacked = true;
    assert_skip(
        eligibility_request(stranded_verdict(STRANDED_CAUSE_KEPT), facts),
        SKIP_HIJACKED,
    );
}

#[test]
fn skip_live_owner() {
    let mut verdict = stranded_verdict(STRANDED_CAUSE_KEPT);
    verdict.state = STRANDED_STATE_OWNED.to_owned();
    verdict.reason = Some("running".to_owned());
    assert_recovery(
        eligibility_request(verdict, medium_facts()),
        SKIP_LIVE_OWNER,
        "active",
    );
}

#[test]
fn skip_monitor() {
    let mut verdict = stranded_verdict(STRANDED_CAUSE_KEPT);
    verdict.state = STRANDED_STATE_OWNED.to_owned();
    verdict.reason = Some("monitor".to_owned());
    assert_recovery(
        eligibility_request(verdict, medium_facts()),
        SKIP_MONITOR,
        "active",
    );
}

#[test]
fn skip_gate() {
    let mut verdict = stranded_verdict(STRANDED_CAUSE_KEPT);
    verdict.state = STRANDED_STATE_OWNED.to_owned();
    verdict.reason = Some("gate".to_owned());
    assert_recovery(
        eligibility_request(verdict, medium_facts()),
        SKIP_GATE,
        "active",
    );
}

#[test]
fn skip_staged_handoff() {
    let mut facts = medium_facts();
    facts.staged_handoff = true;
    assert_recovery(
        eligibility_request(stranded_verdict(STRANDED_CAUSE_KEPT), facts),
        SKIP_STAGED_HANDOFF,
        "active",
    );
}

#[test]
fn skip_auto_restart() {
    let mut facts = medium_facts();
    facts.auto_restart_claim = true;
    assert_recovery(
        eligibility_request(stranded_verdict(STRANDED_CAUSE_KEPT), facts),
        SKIP_AUTO_RESTART,
        "none",
    );
}

#[test]
fn auto_restart_with_recovery_in_flight_is_active() {
    let mut facts = medium_facts();
    facts.auto_restart_claim = true;
    facts.recovery_in_flight = true;
    assert_recovery(
        eligibility_request(stranded_verdict(STRANDED_CAUSE_KEPT), facts),
        SKIP_AUTO_RESTART,
        "active",
    );
}

#[test]
fn skip_recovery_in_flight() {
    let mut facts = medium_facts();
    facts.recovery_in_flight = true;
    assert_recovery(
        eligibility_request(stranded_verdict(STRANDED_CAUSE_KEPT), facts),
        SKIP_RECOVERY_IN_FLIGHT,
        "active",
    );
}

#[test]
fn unknown_stranded_state_has_unknown_recovery() {
    let mut verdict = stranded_verdict(STRANDED_CAUSE_KEPT);
    verdict.state = crate::stranded_work::STRANDED_STATE_UNKNOWN.to_owned();
    assert_recovery(
        eligibility_request(verdict, medium_facts()),
        SKIP_NOT_STRANDED_LEAF,
        "unknown",
    );
}

#[test]
fn skip_not_stranded_leaf() {
    let mut verdict = stranded_verdict(STRANDED_CAUSE_KEPT);
    verdict.state = STRANDED_STATE_BLOCKED.to_owned();
    assert_skip(
        eligibility_request(verdict, medium_facts()),
        SKIP_NOT_STRANDED_LEAF,
    );
}

#[test]
fn skip_settle_grace_from_verdict_and_clock() {
    let mut settling = stranded_verdict(STRANDED_CAUSE_KEPT);
    settling.state = STRANDED_STATE_SETTLING.to_owned();
    assert_recovery(
        eligibility_request(settling, medium_facts()),
        SKIP_SETTLE_GRACE,
        "pending",
    );
    let mut recent = eligibility_request(
        stranded_verdict(STRANDED_CAUSE_KEPT),
        medium_facts(),
    );
    recent.verdict.since = Some(NOW - 30.0);
    assert_recovery(recent, SKIP_SETTLE_GRACE, "pending");
}

#[test]
fn matching_incident_recovery_depends_on_ledger_state() {
    for (state, recovery) in [
        (Some(EscalationIncidentState::Reserved), "active"),
        (Some(EscalationIncidentState::Launched), "active"),
        (Some(EscalationIncidentState::Resolved), "none"),
        (Some(EscalationIncidentState::Forwarded), "none"),
        (Some(EscalationIncidentState::Failed), "none"),
        (Some(EscalationIncidentState::Cancelled), "none"),
        (Some(EscalationIncidentState::FailOpen), "none"),
        (None, "none"),
    ] {
        let mut request = eligibility_request(
            stranded_verdict(STRANDED_CAUSE_KEPT),
            medium_facts(),
        );
        let key = strand_key("sase", "sase-1x4.2", SINCE);
        request.ledger.incidents.push(EscalationLedgerEntryWire {
            incident_id: "incident-1".to_owned(),
            episode_key: key,
            state,
        });
        assert_recovery(request, SKIP_EPISODE_ALREADY_LEDGERED, recovery);
    }
}

fn assert_recovery(
    request: StrandEligibilityRequestWire,
    reason: &str,
    recovery: &str,
) {
    let out = strand_escalation_eligible(&request).expect("eligible fn");
    assert!(!out.eligible, "expected skip {reason}, got {out:?}");
    assert_eq!(out.reason.as_deref(), Some(reason));
    assert_eq!(out.recovery, recovery);
}

#[test]
fn skip_pinned_exempt() {
    let mut facts = medium_facts();
    facts.pinned = true;
    assert_skip(
        eligibility_request(stranded_verdict(STRANDED_CAUSE_KEPT), facts),
        SKIP_PINNED_EXEMPT,
    );
}

#[test]
fn pinned_without_respect_flag_stays_eligible() {
    let mut request =
        eligibility_request(stranded_verdict(STRANDED_CAUSE_KEPT), {
            let mut facts = medium_facts();
            facts.pinned = true;
            facts
        });
    request.policy.respect_pinned_models = false;
    let out = strand_escalation_eligible(&request).expect("eligible");
    assert!(out.eligible);
}

#[test]
fn skip_at_or_above_floor() {
    let facts = StrandLastTurnFactsWire {
        model_facts: CapabilityModelFactsWire {
            alias: Some("xlarge".to_owned()),
            provider: Some("claude".to_owned()),
            model: Some("opus".to_owned()),
            effort: Some("xhigh".to_owned()),
            stalled_concrete: Some("claude/opus@xhigh".to_owned()),
            ..CapabilityModelFactsWire::default()
        },
        ..StrandLastTurnFactsWire::default()
    };
    assert_skip(
        eligibility_request(stranded_verdict(STRANDED_CAUSE_KEPT), facts),
        SKIP_AT_OR_ABOVE_FLOOR,
    );
}

#[test]
fn skip_before_rollout_cutoff() {
    let mut request = eligibility_request(
        stranded_verdict(STRANDED_CAUSE_KEPT),
        medium_facts(),
    );
    request.verdict.since = Some(CUTOFF);
    assert_skip(request, SKIP_BEFORE_ROLLOUT_CUTOFF);
}

#[test]
fn skip_episode_already_ledgered() {
    let mut request = eligibility_request(
        stranded_verdict(STRANDED_CAUSE_KEPT),
        medium_facts(),
    );
    request.ledger.incidents.push(EscalationLedgerEntryWire {
        incident_id: "inc-s".to_owned(),
        episode_key: strand_key("sase", "sase-1x4.2", SINCE),
        state: Some(EscalationIncidentState::Reserved),
    });
    assert_skip(request, SKIP_EPISODE_ALREADY_LEDGERED);
}

#[test]
fn skip_floor_disabled() {
    let mut request = eligibility_request(
        stranded_verdict(STRANDED_CAUSE_KEPT),
        medium_facts(),
    );
    request.policy.floors.strand = None;
    assert_skip(request, SKIP_FLOOR_DISABLED);
}
