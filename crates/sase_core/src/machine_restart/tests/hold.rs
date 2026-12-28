use super::*;
use crate::agent_hijack::{
    agent_hijack_reboot_pause, AgentHijackOriginWire, RebootPauseRequestWire,
};
use serde_json::json;
use RestartAgentStateWire as Agent;
use RestartEventWire as Event;

const KEY: &str = "/turn";
const CLAIM: &str = "#4 | 42 | agent | demo | 20261226121512";

fn observation() -> RestartHoldRequestWire {
    let turn = json!({
        "turn_dir": KEY, "artifacts_dir": "/launch/20261226121512",
        "project_file": "/project", "pid": 42, "process_identity": "boot-old:555", "claim": CLAIM,
    });
    let mut interrupted = turn.clone();
    interrupted["turn_phase"] = json!("provider_running");
    serde_json::from_value(json!({
        "turn": turn, "agent": paused(working(KEY), false),
        "pinned_claim": format!("{CLAIM} | PINNED"),
        "hijack": {
            "schema_version": 1, "revision": 4, "hijack_id":"h1", "state":"held",
            "origin":"reboot", "restart_id":"r1", "project_file":"/project",
            "artifacts_dir": KEY, "workspace_num":4, "expected_claim_owner_pid":42,
            "interrupted_turn": interrupted, "save_result":{"state":"verified"}
        }
    })).unwrap()
}

fn boot(previous: Option<RestartRecordWire>) -> RestartRecordWire {
    let next = previous.is_some();
    machine_restart_boot(&RestartBootRequestWire {
        schema_version: 1,
        restart_id: if next { "r2" } else { "r1" }.into(),
        host: "athena".into(),
        boot_id: if next { "newer" } else { NEW_BOOT }.into(),
        booted_at: NOW + 5.0,
        ended_boot_id: Some(OLD_BOOT.into()),
        at: NOW + 20.0,
        previous,
    })
    .unwrap()
    .record
}

fn advance(record: &RestartRecordWire, event: Event) -> RestartRecordWire {
    machine_restart_advance(record, &[event], NOW + 30.0).unwrap()
}

fn rejects(record: &RestartRecordWire, event: Event) {
    assert!(
        machine_restart_advance(
            record,
            std::slice::from_ref(&event),
            NOW + 30.0
        )
        .is_err(),
        "{event:?}"
    );
}

fn pausing() -> RestartRecordWire {
    advance(&boot(None), Event::AgentPausing { key: KEY.into() })
}

fn decision(
    record: &RestartRecordWire,
    request: &RestartHoldRequestWire,
) -> RestartHoldDecisionWire {
    machine_restart_hold(record, request).unwrap()
}

fn decide(
    record: &RestartRecordWire,
    request: &RestartHoldRequestWire,
) -> RestartRecordWire {
    advance(
        record,
        Event::AgentDecided {
            verdict: decision(record, request).verdict.unwrap(),
            name: None,
        },
    )
}

fn resume(request: &RestartHoldRequestWire) -> Event {
    Event::AgentResumed {
        key: KEY.into(),
        how: None,
        observation: Some(Box::new(request.clone())),
    }
}

fn start(record: &RestartRecordWire) -> Event {
    Event::AgentStarting {
        key: KEY.into(),
        launch_id: "l1".into(),
        hold: record.agents[KEY].hold.clone(),
    }
}

fn owner(record: &RestartRecordWire) -> RestartClaimOwnerWire {
    machine_restart_claims(&RestartClaimsRequestWire {
        schema_version: 1,
        current_boot_id: NEW_BOOT.into(),
        unhandled_boot_ids: vec![],
        turns: vec![RestartClaimFactsWire {
            boot_id: Some(OLD_BOOT.into()),
            same_process: true,
            agent: record.agents.get(KEY).cloned(),
        }],
    })
    .unwrap()[0]
}

#[test]
fn a_cut_off_continue_is_not_a_launch_permit() {
    use RestartClaimOwnerWire::*;
    let mut verdict = machine_restart_after(&RestartAfterRequestWire {
        schema_version: 1,
        current_boot_id: NEW_BOOT.into(),
        ended_boot_ids: vec![OLD_BOOT.into()],
        continue_after_unplanned: true,
        agents: vec![dead(working(KEY))],
        ..Default::default()
    })
    .unwrap()
    .remove(0);
    assert_eq!(verdict.verdict, RestartAfterWire::Continue);
    assert!(verdict.needs_pause);
    for needs_pause in [true, false] {
        verdict.needs_pause = needs_pause;
        rejects(
            &boot(None),
            Event::AgentDecided {
                verdict: verdict.clone(),
                name: None,
            },
        );
    }
    let record = pausing();
    assert_eq!(owner(&record), Restart);
    assert_eq!(record.agents[KEY].after, None);
    rejects(&record, Event::Settled);
    rejects(&record, start(&record));
    let record =
        serde_json::from_value(serde_json::to_value(record).unwrap()).unwrap();
    let mut request = observation();
    // Unbound flags in the caller do not grant planned consent.
    request.agent.continue_agreed = Some(true);
    let held = decide(&record, &request);
    assert_eq!(held.agents[KEY].state, Agent::Held);
    assert_eq!(owner(&held), Nobody); // hijack owns the claim now
    assert!(decision(&held, &request).eligible);
    request.continue_after_unplanned = true;
    assert_eq!(
        decision(&held, &request).verdict.unwrap().reason,
        RestartReasonWire::LeftToUser
    );
    let due = decide(&record, &request);
    assert_eq!(owner(&due), Restart);
    assert!(!decision(&due, &request).resume_requested);
    request.continue_after_unplanned = false;
    assert_eq!(decide(&due, &request).agents[KEY].state, Agent::Held);
    let starting = advance(&due, start(&due));
    assert_eq!(owner(&starting), Restart);
    let back = advance(
        &starting,
        Event::AgentBack {
            key: KEY.into(),
            launch_id: "l1".into(),
        },
    );
    assert_eq!(owner(&back), Nobody);
}

#[test]
fn resume_is_specific_to_the_held_revision_and_rechecks_the_live_turn() {
    let request = observation();
    let held = advance(&decide(&pausing(), &request), Event::Settled);
    let changes: &[fn(&mut RestartHoldRequestWire)] = &[
        |r| r.agent.finished = Some(true),
        |r| r.agent.remote = Some(true),
        |r| r.agent.liveness = RestartLivenessWire::Alive,
        |r| r.agent.pause = RestartPauseWire::Person,
        |r| r.agent.bead_canceled = Some(true),
        |r| r.agent.stop_requested = Some(true),
        |r| r.agent.bead_canceled = None,
        |r| r.hijack.origin = AgentHijackOriginWire::Person,
        |r| r.hijack.hijack_id.push('x'),
        |r| r.hijack.restart_id = Some("other".into()),
        |r| r.hijack.state = "resolving".into(),
        |r| r.hijack.revision -= 1,
        |r| r.hijack.revision += 1,
        |r| r.hijack.project_file = Some("elsewhere".into()),
        |r| r.turn.pid += 1,
        |r| r.turn.turn_dir.push('2'),
        |r| r.turn.artifacts_dir.push('2'),
        |r| r.turn.process_identity.push('2'),
        |r| r.pinned_claim = CLAIM.into(),
        |r| r.hijack.save_result = None,
    ];
    for change in changes {
        let mut bad = request.clone();
        change(&mut bad);
        assert!(!decision(&held, &bad).eligible, "{bad:?}");
        rejects(&held, resume(&bad));
    }
    rejects(
        &held,
        Event::AgentResumed {
            key: KEY.into(),
            how: Some(RestartHowWire::Start),
            observation: None,
        },
    );
    let mut old = held.clone();
    old.state = RestartStateWire::Superseded;
    rejects(&old, resume(&request));
    let resumed = advance(&held, resume(&request));
    rejects(&resumed, resume(&request));
    rejects(&resumed, start(&resumed));
    let mut stopped = request.clone();
    stopped.agent.stop_requested = Some(true);
    assert_eq!(
        decide(&resumed, &stopped).agents[KEY].state,
        Agent::LeftAlone
    );
}

#[test]
fn explicit_resume_of_unsafe_work_survives_deferral_but_not_an_uncertain_launch(
) {
    for finishing in [false, true] {
        let mut request = observation();
        request.continue_after_unplanned = true;
        if finishing {
            request
                .hijack
                .interrupted_turn
                .as_mut()
                .unwrap()
                .finalizer_phase = Some("executing".into());
        } else {
            let save = request.hijack.save_result.as_mut().unwrap();
            save.state = "failed".into();
            save.reason = Some("pack lost".into());
        }
        let held = decide(&pausing(), &request);
        assert_eq!(held.agents[KEY].state, Agent::Held);
        assert_eq!(
            held.agents[KEY].reason,
            if finishing {
                RestartReasonWire::Finishing
            } else {
                RestartReasonWire::WorkNotSaved
            }
        );
        let resumed = advance(&held, resume(&request));
        let deferred = advance(
            &resumed,
            Event::AgentDeferred {
                key: KEY.into(),
                note: "network".into(),
            },
        );
        assert!(decision(&deferred, &request).resume_requested);
        let due = decide(&deferred, &request);
        assert_eq!(due.agents[KEY].after, Some(RestartAfterWire::Continue));
        let starting = advance(&due, start(&due));
        let unclear = advance(
            &starting,
            Event::AgentUnclear {
                key: KEY.into(),
                launch_id: "l1".into(),
                note: "unknown".into(),
            },
        );
        assert_eq!(
            decision(&unclear, &request).reason,
            RestartHoldReasonWire::LaunchUnclear
        );
        rejects(&unclear, resume(&request));
        rejects(&unclear, start(&unclear));
    }
}

#[test]
fn interrupted_launch_carries_its_identity_and_needs_a_new_decision_after_another_boot(
) {
    let request = observation();
    let held = decide(&pausing(), &request);
    let due = decide(&advance(&held, resume(&request)), &request);
    let starting = advance(&due, start(&due));
    let carry = |record: &RestartRecordWire| Event::AgentCarried {
        key: KEY.into(),
        agent: Box::new(record.agents[KEY].clone()),
    };
    let next = boot(Some(starting.clone()));
    assert!(next.repeated);
    let mut mismatched = starting.clone();
    mismatched
        .agents
        .get_mut(KEY)
        .unwrap()
        .hold
        .as_mut()
        .unwrap()
        .turn_dir
        .push('2');
    rejects(&next, carry(&mismatched));
    let incomplete = advance(&next, carry(&pausing()));
    rejects(&incomplete, Event::Settled);
    assert_eq!(decide(&incomplete, &request).agents[KEY].state, Agent::Held);
    let carried = advance(&next, carry(&starting));
    rejects(&carried, carry(&starting));
    rejects(&carried, Event::Settled);
    rejects(
        &carried,
        Event::AgentBack {
            key: KEY.into(),
            launch_id: "old".into(),
        },
    );
    let back = advance(
        &carried,
        Event::AgentBack {
            key: KEY.into(),
            launch_id: "l1".into(),
        },
    );
    assert_eq!(back.agents[KEY].state, Agent::Back);
    let pending = advance(
        &carried,
        Event::AgentNotStarted {
            hijack: None,
            key: KEY.into(),
            launch_id: "l1".into(),
            note: "never launched".into(),
        },
    );
    rejects(
        &pending,
        Event::AgentStarting {
            key: KEY.into(),
            launch_id: "l2".into(),
            hold: pending.agents[KEY].hold.clone(),
        },
    );
    let paused = decide(
        &pending,
        &RestartHoldRequestWire {
            continue_after_unplanned: true,
            ..request.clone()
        },
    );
    assert_eq!(
        paused.agents[KEY].reason,
        RestartReasonWire::RepeatedRestart
    );
    assert!(decision(&paused, &request).eligible);
}

#[test]
fn a_canceled_restart_gives_an_earlier_hold_back_to_the_user() {
    let request = observation();
    let held = decide(&pausing(), &request);
    let settled = advance(&held, Event::Settled);
    let row = settled.agents[KEY].clone();
    let carry = || Event::AgentCarried {
        key: KEY.into(),
        agent: Box::new(row.clone()),
    };
    let planned = machine_restart_begin(&RestartBeginRequestWire {
        schema_version: 1,
        restart_id: "r2".into(),
        host: "athena".into(),
        boot_id: NEW_BOOT.into(),
        at: NOW + 60.0,
        previous: Some(settled),
    })
    .unwrap();
    rejects(&planned, carry());
    let pausing = advance(&planned, Event::PausingBegan);
    rejects(&pausing, carry());
    rejects(&advance(&pausing, Event::RebootOrdered), carry());

    let canceling = advance(&pausing, Event::CancelBegan { note: None });
    let canceled = advance(&canceling, Event::Canceled);
    for record in [
        advance(&advance(&canceling, carry()), Event::Canceled),
        advance(&canceled, carry()),
    ] {
        // Calling the restart off is no consent to continue the agent.
        assert_eq!(record.agents[KEY].state, Agent::Held);
        assert!(!record.agents[KEY].continue_agreed);
        assert!(decision(&record, &request).eligible);
        let due = decide(&advance(&record, resume(&request)), &request);
        assert_eq!(due.agents[KEY].state, Agent::Pending);
    }
}

#[test]
fn a_terminal_ledger_retires_only_its_own_hold() {
    let request = observation();
    let held = advance(&decide(&pausing(), &request), Event::Settled);
    for (state, expected) in [
        ("resolved", Agent::Back),
        ("dismissed", Agent::LeftAlone),
        ("expired", Agent::LeftAlone),
    ] {
        let mut ledger = request.hijack.clone();
        let event = |h| Event::AgentHoldEnded {
            key: KEY.into(),
            hijack: Box::new(h),
        };
        ledger.revision += 1;
        rejects(&held, event(ledger.clone()));
        ledger.state = state.into();
        let end = advance(&held, event(ledger.clone()));
        assert_eq!(end.agents[KEY].state, expected);
        assert!(machine_restart_outstanding(&end).unwrap().is_empty());
        rejects(&end, resume(&request));
        ledger.hijack_id.push('2');
        rejects(&held, event(ledger));
    }
}

#[test]
fn processless_pause_requires_an_exact_dead_local_owner_of_a_numbered_claim() {
    let turn = observation().turn;
    let request = RebootPauseRequestWire {
        restart_id: "r".into(),
        current_boot_id: NEW_BOOT.into(),
        ended_boot_ids: vec![OLD_BOOT.into()],
        observed: turn.clone(),
        turn,
        agent: dead(finishing(KEY)),
        finalizer_alive: Some(false),
        has_staged_handoff: Some(false),
    };
    assert_eq!(
        agent_hijack_reboot_pause(&request).adapter.as_deref(),
        Some("processless")
    );
    let changes: &[fn(&mut RebootPauseRequestWire)] = &[
        |r| r.agent.work = RestartWorkWire::Command,
        |r| r.agent.finished = Some(true),
        |r| r.agent.bead_canceled = Some(true),
        |r| r.agent.stop_requested = Some(true),
        |r| r.agent.pause = RestartPauseWire::Person,
        |r| r.agent.remote = None,
        |r| r.agent.started = Some(false),
        |r| r.agent.liveness = RestartLivenessWire::Unknown,
        |r| r.current_boot_id = OLD_BOOT.into(),
        |r| r.ended_boot_ids.clear(),
        |r| r.observed.turn_dir.push('2'),
        |r| r.observed.project_file.push('2'),
        |r| r.finalizer_alive = Some(true),
        |r| r.has_staged_handoff = None,
        |r| r.observed.claim.push('2'),
        |r| r.observed.process_identity.push('2'),
        |r| {
            r.turn.claim = CLAIM.replace("#4", "#0");
            r.observed = r.turn.clone();
        },
        |r| {
            r.turn.claim = CLAIM.replace("42", "44");
            r.observed = r.turn.clone();
        },
        |r| {
            r.turn.claim = CLAIM.replace("1512", "1513");
            r.observed = r.turn.clone();
        },
    ];
    for change in changes {
        let mut bad = request.clone();
        change(&mut bad);
        assert!(!agent_hijack_reboot_pause(&bad).eligible, "{bad:?}");
    }
}

#[test]
fn only_our_own_failed_attempt_can_carry_consent_to_the_next_revision() {
    use crate::agent_hijack::{
        advance_agent_hijack_record, AgentHijackEventWire,
    };
    let mut request = observation();
    let held = decide(&pausing(), &request);
    let due = decide(&advance(&held, resume(&request)), &request);
    let starting = advance(&due, start(&due));
    let begin: AgentHijackEventWire = serde_json::from_value(json!({
        "event":"begin_resolution","action":"continue","launch_identity":"l1",
        "reserved_successor_name":"family--2",
    }))
    .unwrap();
    let resolving =
        advance_agent_hijack_record(&request.hijack, &begin).unwrap();
    let fail =
        serde_json::from_value(json!({"event":"resolution_failed"})).unwrap();
    request.hijack = advance_agent_hijack_record(&resolving, &fail).unwrap();
    assert_eq!(request.hijack.launch_identity, None);
    let failure = |ledger| Event::AgentNotStarted {
        key: KEY.into(),
        launch_id: "l1".into(),
        note: "not dispatched".into(),
        hijack: Some(Box::new(ledger)),
    };
    let mut unrelated = request.hijack.clone();
    unrelated.failed_launch_identity = Some("other".into());
    rejects(&starting, failure(unrelated));
    let retry = advance(&starting, failure(request.hijack.clone()));
    assert!(decision(&retry, &request).resume_requested);
    let save = serde_json::from_value(
        json!({"event":"record_save","save_result":{"state":"verified"}}),
    )
    .unwrap();
    request.hijack =
        advance_agent_hijack_record(&request.hijack, &save).unwrap();
    rejects(&starting, failure(request.hijack.clone()));
    assert!(!decision(&retry, &request).resume_requested);

    let mut ledger = resolving;
    ledger.state = "resolved".into();
    ledger.launch_stage = Some("confirmed".into());
    let end = |record| Event::AgentHoldEnded {
        key: KEY.into(),
        hijack: Box::new(record),
    };
    rejects(&starting, end(ledger.clone()));
    ledger.inheritance_acknowledged = Some(true);
    assert_eq!(
        advance(&starting, end(ledger)).agents[KEY].state,
        Agent::Back
    );
}

fn planned_transfer() -> RestartRecordWire {
    let verdict = machine_restart_before(&RestartBeforeRequestWire {
        schema_version: 1,
        agents: vec![working(KEY)],
    })
    .unwrap()
    .remove(0);
    machine_restart_advance(
        &super::next::planned(),
        &[
            Event::AgentListed {
                verdict,
                name: None,
            },
            Event::PausingBegan,
            Event::AgentPausing { key: KEY.into() },
        ],
        NOW,
    )
    .unwrap()
}

fn failed_save() -> RestartHoldRequestWire {
    let mut request = observation();
    request.continue_after_unplanned = true;
    let save = request.hijack.save_result.as_mut().unwrap();
    save.state = "failed".into();
    save.reason = Some("broken pack".into());
    request
}

fn unsaved(hold: &RestartHoldWire, request: &RestartHoldRequestWire) -> Event {
    Event::AgentPauseUnsaved {
        key: KEY.into(),
        hold: hold.clone(),
        observation: Box::new(request.clone()),
    }
}

#[test]
fn an_unsaved_pause_requires_the_exact_live_proof() {
    let r = planned_transfer();
    let request = failed_save();
    let hold = decision(&r, &request).verdict.unwrap().hold.unwrap();
    rejects(
        &r,
        Event::AgentPaused {
            key: KEY.into(),
            hold: hold.clone(),
        },
    );
    let verified = observation();
    let saved = decision(&r, &verified).verdict.unwrap().hold.unwrap();
    rejects(&r, unsaved(&saved, &verified));
    rejects(&pausing(), unsaved(&hold, &request));
    let changes: &[fn(&mut RestartHoldRequestWire)] = &[
        |o| o.hijack.revision += 1,
        |o| o.hijack.save_result = None,
        |o| o.hijack.save_result.as_mut().unwrap().reason = None,
        |o| o.hijack.origin = AgentHijackOriginWire::Person,
        |o| o.hijack.hijack_id.push('2'),
        |o| o.hijack.restart_id = Some("r2".into()),
        |o| o.hijack.state = "stop_blocked".into(),
        |o| o.hijack.expected_claim_owner_pid = Some(43),
        |o| o.turn.process_identity.push('1'),
        |o| o.agent.key.push('2'),
        |o| o.agent.liveness = RestartLivenessWire::Alive,
        |o| o.agent.stop_requested = Some(true),
        |o| o.agent.bead_canceled = None,
        |o| o.pinned_claim = CLAIM.into(),
    ];
    for change in changes {
        let mut bad = request.clone();
        change(&mut bad);
        rejects(&r, unsaved(&hold, &bad));
    }
    let mut wrong = r.clone();
    wrong.ended_boot_id = Some("other".into());
    rejects(&wrong, unsaved(&hold, &request));
    let mut wrong = r.clone();
    wrong.agents.get_mut(KEY).unwrap().before =
        Some(RestartBeforeWire::FinishFirst);
    rejects(&wrong, unsaved(&hold, &request));
    let paused = advance(&r, unsaved(&hold, &request));
    rejects(&paused, unsaved(&hold, &request));
    rejects(
        &paused,
        Event::AgentPauseFailed {
            key: KEY.into(),
            note: "lost".into(),
        },
    );
}

#[test]
fn cancellation_and_reboot_preserve_the_warning_without_consent() {
    for cancel in [false, true] {
        let mut r = planned_transfer();
        let request = failed_save();
        let hold = decision(&r, &request).verdict.unwrap().hold.unwrap();
        if cancel {
            r = advance(&r, Event::CancelBegan { note: None });
        }
        r = advance(&r, unsaved(&hold, &request));
        assert_eq!(r.agents[KEY].state, Agent::Paused);
        assert!(!r.agents[KEY].continue_agreed);
        assert_eq!(r.agents[KEY].hold.as_ref(), Some(&hold));
        if !cancel {
            r = boot(Some(advance(&r, Event::RebootOrdered)));
        }
        let held = decide(&r, &request);
        assert_eq!(held.agents[KEY].state, Agent::Held);
        assert_eq!(held.agents[KEY].note.as_deref(), Some("broken pack"));
        assert_eq!(held.agents[KEY].reason, RestartReasonWire::WorkNotSaved);
        let done = advance(
            &held,
            if cancel {
                Event::Canceled
            } else {
                Event::Settled
            },
        );
        let resumed = advance(&done, resume(&request));
        assert_eq!(
            decision(&resumed, &request).verdict.unwrap().consent,
            Some(RestartConsentWire::Explicit)
        );
        let mut later = observation();
        later.continue_after_unplanned = true;
        later.hijack.revision += 1;
        rejects(&done, resume(&later));
        let stale = decision(&planned_transfer(), &later).verdict.unwrap();
        assert_eq!(stale.consent, Some(RestartConsentWire::UnplannedSetting));
        rejects(
            &r,
            Event::AgentDecided {
                verdict: stale,
                name: None,
            },
        );
        assert_eq!(decide(&resumed, &later).agents[KEY].state, Agent::Held);
        assert_eq!(decide(&r, &later).agents[KEY].state, Agent::Held);
    }
}

#[test]
fn only_a_complete_still_matching_pause_can_reach_the_order() {
    use RestartNextWire::*;
    let r = planned_transfer();
    let mut q = super::next::request();
    assert_eq!(machine_restart_next(&r, &q).unwrap(), Rescan);
    q.rescanned = true;
    assert_eq!(machine_restart_next(&r, &q).unwrap(), Cancel);
    let request = failed_save();
    let hold = decision(&r, &request).verdict.unwrap().hold.unwrap();
    q.observations.push(request.clone());
    assert_eq!(
        machine_restart_next(&r, &q).unwrap(),
        AskFailures {
            holds: vec![hold.clone()]
        }
    );
    q.canceled = true;
    assert_eq!(machine_restart_next(&r, &q).unwrap(), Cancel);
    q.canceled = false;
    q.interactive = false;
    assert_eq!(machine_restart_next(&r, &q).unwrap(), Cancel);
    let paused = advance(&r, unsaved(&hold, &request));
    assert_eq!(machine_restart_next(&paused, &q).unwrap(), ReadyToOrder);
    q.observations[0].hijack.revision += 1;
    assert_eq!(machine_restart_next(&paused, &q).unwrap(), Cancel);
    q.observations.clear();
    assert_eq!(machine_restart_next(&paused, &q).unwrap(), Cancel);
    q.observations.push(observation());
    assert_eq!(machine_restart_next(&r, &q).unwrap(), Cancel);
    let saved = decision(&r, &observation()).verdict.unwrap().hold.unwrap();
    let paused = advance(
        &r,
        Event::AgentPaused {
            key: KEY.into(),
            hold: saved,
        },
    );
    assert_eq!(machine_restart_next(&paused, &q).unwrap(), ReadyToOrder);
}
