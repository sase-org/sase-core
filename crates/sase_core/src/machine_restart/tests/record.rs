use super::*;
use RestartAgentStateWire as Agent;
use RestartEventWire as Event;
use RestartStateWire as State;

const LAUNCH: &str = "launch-1";

fn begin_request(
    previous: Option<RestartRecordWire>,
) -> RestartBeginRequestWire {
    RestartBeginRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        restart_id: "planned".to_string(),
        host: "athena".to_string(),
        boot_id: OLD_BOOT.to_string(),
        at: NOW,
        previous,
    }
}

fn boot_request(
    boot_id: &str,
    booted_at: f64,
    previous: Option<RestartRecordWire>,
) -> RestartBootRequestWire {
    RestartBootRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        restart_id: format!("after-{boot_id}"),
        host: "athena".to_string(),
        boot_id: boot_id.to_string(),
        booted_at,
        ended_boot_id: Some(OLD_BOOT.to_string()),
        at: booted_at + 20.0,
        previous,
    }
}

fn planned() -> RestartRecordWire {
    machine_restart_begin(&begin_request(None)).unwrap()
}

fn recovering() -> RestartRecordWire {
    machine_restart_boot(&boot_request(NEW_BOOT, NOW, None))
        .unwrap()
        .record
}

fn advance(record: &RestartRecordWire, events: &[Event]) -> RestartRecordWire {
    machine_restart_advance(record, events, NOW + 100.0).unwrap()
}

fn listed(key: &str) -> Event {
    let request = RestartBeforeRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        agents: vec![working(key)],
    };
    Event::AgentListed {
        verdict: machine_restart_before(&request).unwrap().remove(0),
        name: Some(format!("name-{key}")),
    }
}

fn decided(facts: RestartAgentFactsWire) -> Event {
    let request = RestartAfterRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        current_boot_id: NEW_BOOT.to_string(),
        ended_boot_ids: vec![OLD_BOOT.to_string()],
        repeated: false,
        recovery_off: false,
        continue_after_unplanned: false,
        agents: vec![facts],
    };
    Event::AgentDecided {
        verdict: machine_restart_after(&request).unwrap().remove(0),
        name: None,
    }
}

fn pausing(key: &str) -> Event {
    Event::AgentPausing {
        key: key.to_string(),
    }
}

fn planned_hold(key: &str) -> RestartHoldWire {
    RestartHoldWire {
        restart_id: "planned".into(),
        hijack_id: format!("h-{key}"),
        turn_dir: key.into(),
        project_file: "/project".into(),
        revision: 4,
        work_saved: true,
        finishing: false,
    }
}

fn continued(key: &str) -> Event {
    let mut event = decided(paused(working(key), true));
    if let Event::AgentDecided { verdict, .. } = &mut event {
        verdict.hold = Some(planned_hold(key));
        verdict.consent = Some(RestartConsentWire::Planned);
    }
    event
}

fn continue_launch(key: &str, launch_id: &str) -> Event {
    Event::AgentStarting {
        key: key.into(),
        launch_id: launch_id.into(),
        hold: Some(planned_hold(key)),
    }
}

fn agent_paused(key: &str) -> Event {
    Event::AgentPaused {
        hold: planned_hold(key),
        key: key.to_string(),
    }
}

fn starting(key: &str, launch_id: &str) -> Event {
    Event::AgentStarting {
        hold: None,
        key: key.to_string(),
        launch_id: launch_id.to_string(),
    }
}

fn back(key: &str, launch_id: &str) -> Event {
    Event::AgentBack {
        key: key.to_string(),
        launch_id: launch_id.to_string(),
    }
}

fn resumed(key: &str, how: Option<RestartHowWire>) -> Event {
    Event::AgentResumed {
        observation: None,
        key: key.to_string(),
        how,
    }
}

fn cancel() -> Event {
    Event::CancelBegan {
        note: Some("you pressed esc".to_string()),
    }
}

#[test]
fn a_planned_restart_pauses_reboots_and_brings_the_agent_back() {
    let record = planned();
    assert_eq!(record.kind, RestartKindWire::Planned);
    assert_eq!(record.state, State::Preparing);
    assert_eq!(record.ended_boot_id.as_deref(), Some(OLD_BOOT));

    let record = advance(
        &record,
        &[
            listed("a"),
            Event::PausingBegan,
            pausing("a"),
            agent_paused("a"),
            Event::RebootOrdered,
        ],
    );
    assert_eq!(record.state, State::Rebooting);
    assert_eq!(record.revision, 6);
    assert_eq!(record.agents["a"].state, Agent::Paused);
    assert_eq!(record.agents["a"].before, Some(RestartBeforeWire::Pause));

    let boot = machine_restart_boot(&boot_request(
        NEW_BOOT,
        NOW + 200.0,
        Some(record),
    ))
    .unwrap();
    assert_eq!(boot.outcome, RestartBootOutcomeWire::CameBack);
    assert_eq!(boot.superseded, None);
    assert_eq!(boot.record.restart_id, "planned");
    assert_eq!(boot.record.state, State::Recovering);
    assert_eq!(boot.record.boot_id.as_deref(), Some(NEW_BOOT));
    assert!(!boot.record.repeated);

    let record = advance(
        &boot.record,
        &[
            continued("a"),
            continue_launch("a", LAUNCH),
            back("a", LAUNCH),
            Event::Settled,
        ],
    );
    let agent = &record.agents["a"];
    assert_eq!(record.state, State::Settled);
    assert_eq!(agent.state, Agent::Back);
    assert_eq!(agent.name.as_deref(), Some("name-a"));
    assert_eq!(agent.how, Some(RestartHowWire::Continue));
    assert_eq!(agent.launches, 1);
    assert_eq!(record.last_recovery_at, Some(NOW + 100.0));
}

#[test]
fn a_canceled_restart_continues_paused_agents_in_place() {
    let record = advance(
        &planned(),
        &[
            listed("paused"),
            listed("in-flight"),
            listed("untouched"),
            Event::PausingBegan,
            pausing("paused"),
            agent_paused("paused"),
            pausing("in-flight"),
            cancel(),
        ],
    );
    assert_eq!(record.note.as_deref(), Some("you pressed esc"));
    let refused = machine_restart_advance(&record, &[Event::Canceled], NOW);
    assert_eq!(
        refused.unwrap_err().to_string(),
        "restart cannot take canceled while agents are unsettled: \
         in-flight (pausing), paused (paused)"
    );

    let record = advance(
        &record,
        &[
            agent_paused("in-flight"),
            continued("paused"),
            continued("in-flight"),
            continue_launch("paused", "launch-a"),
            continue_launch("in-flight", "launch-b"),
            back("paused", "launch-a"),
            back("in-flight", "launch-b"),
            Event::Canceled,
        ],
    );
    assert_eq!(record.state, State::Canceled);
    assert_eq!(record.agents["untouched"].state, Agent::Listed);
    assert!(!record.state.is_active());
}

#[test]
fn a_failed_pause_can_be_tried_again_and_keeps_its_note() {
    let record = advance(
        &planned(),
        &[
            listed("a"),
            Event::PausingBegan,
            pausing("a"),
            Event::AgentPauseFailed {
                key: "a".to_string(),
                note: "the snapshot did not match".to_string(),
            },
            // The second look at the agents, after pausing.
            listed("a"),
        ],
    );
    let agent = &record.agents["a"];
    assert_eq!(agent.state, Agent::Listed);
    assert_eq!(agent.note.as_deref(), Some("the snapshot did not match"));
    let record = advance(&record, &[pausing("a"), agent_paused("a")]);
    assert_eq!(record.agents["a"].state, Agent::Paused);
}

#[test]
fn only_one_restart_is_active_per_machine() {
    let active = planned();
    assert_eq!(
        machine_restart_begin(&begin_request(Some(active.clone()))),
        Err(MachineRestartError::AlreadyActive {
            restart_id: "planned".to_string(),
            state: "preparing".to_string(),
        })
    );
    assert!(machine_restart_begin(&begin_request(Some(recovering()))).is_err());
    let canceled = advance(&active, &[cancel(), Event::Canceled]);
    assert!(machine_restart_begin(&begin_request(Some(canceled))).is_ok());
    let settled = advance(&recovering(), &[Event::Settled]);
    assert!(machine_restart_begin(&begin_request(Some(settled))).is_ok());
}

#[test]
fn starting_the_service_host_again_changes_nothing() {
    // The planned restart has not happened yet.
    let before = advance(&planned(), &[listed("a"), Event::PausingBegan]);
    // This boot already has its recovery, finished or not.
    let during = recovering();
    let settled = advance(&during, &[Event::Settled]);
    for (boot_id, record) in
        [(OLD_BOOT, before), (NEW_BOOT, during), (NEW_BOOT, settled)]
    {
        let boot = machine_restart_boot(&boot_request(
            boot_id,
            NOW,
            Some(record.clone()),
        ))
        .unwrap();
        assert_eq!(boot.outcome, RestartBootOutcomeWire::Unchanged);
        assert_eq!(boot.record, record);
        assert_eq!(boot.superseded, None);
    }
}

#[test]
fn a_restart_during_a_recovery_replaces_its_record() {
    let first = advance(&recovering(), &[decided(dead(waiting("a")))]);
    let boot = machine_restart_boot(&boot_request(
        "boot-newest",
        NOW + 5_000.0,
        Some(first.clone()),
    ))
    .unwrap();
    assert_eq!(boot.outcome, RestartBootOutcomeWire::Created);
    assert_eq!(boot.record.restart_id, "after-boot-newest");
    assert_eq!(boot.record.kind, RestartKindWire::Unplanned);
    assert!(boot.record.agents.is_empty());
    let superseded = boot.superseded.unwrap();
    assert_eq!(superseded.state, State::Superseded);
    assert_eq!(
        superseded.superseded_by.as_deref(),
        Some("after-boot-newest")
    );
    assert_eq!(superseded.agents, first.agents);
    assert!(superseded.revision > first.revision);
    assert!(
        machine_restart_advance(&superseded, &[Event::Settled], NOW).is_err()
    );
}

#[test]
fn a_crash_at_any_point_of_a_planned_restart_still_recovers() {
    let pausing_state = advance(&planned(), &[Event::PausingBegan]);
    let rebooting = advance(&pausing_state, &[Event::RebootOrdered]);
    let canceling = advance(&pausing_state, &[cancel()]);
    for record in [planned(), pausing_state, rebooting, canceling] {
        let boot =
            machine_restart_boot(&boot_request(NEW_BOOT, NOW, Some(record)))
                .unwrap();
        assert_eq!(boot.outcome, RestartBootOutcomeWire::CameBack);
        assert_eq!(boot.record.state, State::Recovering);
        assert_eq!(boot.record.kind, RestartKindWire::Planned);
    }
}

#[test]
fn a_restart_within_ten_minutes_of_a_recovery_is_repeated() {
    let settled = advance(&recovering(), &[Event::Settled]);
    let recovered_at = settled.last_recovery_at.unwrap();
    let repeated = |previous: &RestartRecordWire, booted_at: f64| {
        machine_restart_boot(&boot_request(
            "boot-newest",
            booted_at,
            Some(previous.clone()),
        ))
        .unwrap()
        .record
        .repeated
    };
    assert!(!recovering().repeated);
    assert!(repeated(&settled, recovered_at + REPEATED_RESTART_SECONDS));
    assert!(!repeated(
        &settled,
        recovered_at + REPEATED_RESTART_SECONDS + 1.0
    ));
    // The clock went back.
    assert!(repeated(&settled, recovered_at - 86_400.0));

    // A launch counts as recovering, however late it comes.
    let late = recovered_at + 7_200.0;
    let launched = machine_restart_advance(
        &recovering(),
        &[decided(dead(waiting("a"))), starting("a", LAUNCH)],
        late,
    )
    .unwrap();
    assert!(repeated(&launched, late + 60.0));

    // Neither a planned restart nor its cancel hides the last recovery.
    let again = machine_restart_begin(&RestartBeginRequestWire {
        restart_id: "again".to_string(),
        boot_id: NEW_BOOT.to_string(),
        ..begin_request(Some(settled))
    })
    .unwrap();
    assert!(repeated(&again, recovered_at + 60.0));
    let canceled = advance(&again, &[cancel(), Event::Canceled]);
    assert!(repeated(&canceled, recovered_at + 60.0));
}

#[test]
fn an_interrupted_launch_is_looked_for_before_it_is_tried_again() {
    let record = advance(
        &recovering(),
        &[decided(dead(waiting("a"))), starting("a", LAUNCH)],
    );
    let note = || "looked for it".to_string();
    let again = machine_restart_advance(&record, &[starting("a", "2")], NOW);
    assert_eq!(
        again.unwrap_err().to_string(),
        "illegal agent change for a: starting + agent_starting"
    );
    let stale = machine_restart_advance(&record, &[back("a", "other")], NOW);
    assert!(matches!(
        stale,
        Err(MachineRestartError::LaunchMismatch { .. })
    ));

    let absent = advance(
        &record,
        &[Event::AgentNotStarted {
            hijack: None,
            key: "a".to_string(),
            launch_id: LAUNCH.to_string(),
            note: note(),
        }],
    );
    assert_eq!(absent.agents["a"].state, Agent::Pending);
    let retried = advance(&absent, &[starting("a", "2"), back("a", "2")]);
    assert_eq!(retried.agents["a"].launches, 2);
    assert_eq!(retried.agents["a"].note, None);

    let unclear = advance(
        &record,
        &[Event::AgentUnclear {
            key: "a".to_string(),
            launch_id: LAUNCH.to_string(),
            note: note(),
        }],
    );
    assert_eq!(unclear.agents["a"].state, Agent::NeedsYou);
    assert_eq!(unclear.agents["a"].note, Some(note()));
    // The rule cannot start it again. The user can.
    assert!(machine_restart_advance(
        &unclear,
        &[decided(dead(waiting("a")))],
        NOW
    )
    .is_err());
    let resumed = advance(&unclear, &[resumed("a", None)]);
    assert_eq!(resumed.agents["a"].state, Agent::Pending);
}

#[test]
fn a_legacy_hold_without_ledger_evidence_cannot_be_resumed() {
    let settled = advance(
        &recovering(),
        &[
            decided(dead(working("held"))),
            decided(dead(homeless("homeless"))),
            decided(dead(waiting("gone"))),
            decided(canceled(dead(waiting("gone")))),
            Event::Settled,
        ],
    );
    assert_eq!(settled.agents["held"].state, Agent::Held);
    assert_eq!(settled.agents["homeless"].state, Agent::NeedsYou);
    assert_eq!(settled.agents["gone"].state, Agent::LeftAlone);

    let sneaky = decided(paused(working("held"), true));
    assert!(machine_restart_advance(&settled, &[sneaky], NOW).is_err());
    let how =
        machine_restart_advance(&settled, &[resumed("homeless", None)], NOW);
    assert_eq!(how, Err(MachineRestartError::MissingField("how")));

    assert!(
        machine_restart_advance(&settled, &[resumed("held", None)], NOW)
            .is_err()
    );
    let record = advance(
        &settled,
        &[
            resumed("homeless", Some(RestartHowWire::Start)),
            // Its bead was canceled while it waited.
            decided(canceled(dead(working("homeless")))),
        ],
    );
    assert_eq!(record.state, State::Settled);
    assert_eq!(record.agents["held"].state, Agent::Held);
    assert_eq!(record.agents["homeless"].state, Agent::LeftAlone);
}

#[test]
fn a_deferred_agent_keeps_its_place_and_says_why() {
    let deferred = Event::AgentDeferred {
        key: "a".to_string(),
        note: "the network is down".to_string(),
    };
    let record =
        advance(&recovering(), &[decided(dead(waiting("a"))), deferred]);
    assert_eq!(record.agents["a"].state, Agent::Pending);
    assert_eq!(
        record.agents["a"].note.as_deref(),
        Some("the network is down")
    );
    assert!(machine_restart_advance(&record, &[Event::Settled], NOW).is_err());
    let record = advance(&record, &[starting("a", LAUNCH)]);
    assert_eq!(record.agents["a"].note, None);
}

/// Every restart state against every restart-wide event.
#[test]
fn illegal_restart_changes_are_refused() {
    let in_state = |state| RestartRecordWire { state, ..planned() };
    let states = [
        State::Preparing,
        State::Pausing,
        State::Rebooting,
        State::Canceling,
        State::Canceled,
        State::Recovering,
        State::Settled,
        State::Superseded,
    ];
    let legal = [
        (State::Preparing, "pausing_began", State::Pausing),
        (State::Preparing, "cancel_began", State::Canceling),
        (State::Pausing, "reboot_ordered", State::Rebooting),
        (State::Pausing, "cancel_began", State::Canceling),
        (State::Rebooting, "cancel_began", State::Canceling),
        (State::Canceling, "canceled", State::Canceled),
        (State::Recovering, "settled", State::Settled),
    ];
    for state in states {
        for event in [
            Event::PausingBegan,
            Event::RebootOrdered,
            cancel(),
            Event::Canceled,
            Event::Settled,
        ] {
            let expected = legal
                .iter()
                .find(|row| row.0 == state && row.1 == event.as_str())
                .map(|row| row.2);
            let result = machine_restart_advance(
                &in_state(state),
                std::slice::from_ref(&event),
                NOW,
            );
            match expected {
                Some(next) => assert_eq!(result.unwrap().state, next),
                None => assert_eq!(
                    result,
                    Err(MachineRestartError::IllegalRestartChange {
                        state: state.as_str().to_string(),
                        event: event.as_str().to_string(),
                    })
                ),
            }
        }
    }
}

/// Every agent state against every agent event, in each restart state.
#[test]
fn illegal_agent_changes_are_refused() {
    use Agent::*;

    let before = [State::Preparing, State::Pausing];
    let returning = [
        State::Recovering,
        State::Canceling,
        State::Settled,
        State::Canceled,
    ];
    let note = || "note".to_string();
    let key = || "a".to_string();
    let launch_id = || LAUNCH.to_string();
    // Event, restart states that accept it, agent states that accept it and
    // the agent state it leads to.
    let rows: Vec<(Event, Vec<State>, Vec<Agent>, Agent)> = vec![
        (listed("a"), before.to_vec(), vec![Listed], Listed),
        (
            pausing("a"),
            vec![State::Pausing, State::Recovering],
            vec![Listed],
            Pausing,
        ),
        (
            agent_paused("a"),
            vec![State::Pausing, State::Canceling],
            vec![Pausing],
            Paused,
        ),
        (
            Event::AgentPauseFailed {
                key: key(),
                note: note(),
            },
            vec![State::Pausing, State::Canceling],
            vec![Pausing],
            Listed,
        ),
        (
            decided(dead(waiting("a"))),
            returning.to_vec(),
            vec![Listed, Pausing, Paused, Pending],
            Pending,
        ),
        (
            decided(dead(working("a"))),
            returning.to_vec(),
            vec![Listed, Pausing, Paused, Pending, Held, NeedsYou],
            Held,
        ),
        (
            decided(dead(stopped(working("a")))),
            returning.to_vec(),
            vec![Listed, Pausing, Paused, Pending, Held, NeedsYou],
            LeftAlone,
        ),
        (
            Event::AgentDeferred {
                key: key(),
                note: note(),
            },
            returning.to_vec(),
            // An unfinished pause also takes a note. See below.
            vec![Pending],
            Pending,
        ),
        (
            starting("a", LAUNCH),
            returning.to_vec(),
            vec![Pending],
            Starting,
        ),
        (back("a", LAUNCH), returning.to_vec(), vec![Starting], Back),
        (
            Event::AgentNotStarted {
                hijack: None,
                key: key(),
                launch_id: launch_id(),
                note: note(),
            },
            returning.to_vec(),
            vec![Starting],
            Pending,
        ),
        (
            Event::AgentUnclear {
                key: key(),
                launch_id: launch_id(),
                note: note(),
            },
            returning.to_vec(),
            vec![Starting],
            NeedsYou,
        ),
        (
            resumed("a", Some(RestartHowWire::Start)),
            returning.to_vec(),
            vec![Held, NeedsYou],
            Pending,
        ),
    ];
    let mut template = advance(&planned(), &[listed("a")]);
    template.agents.get_mut("a").unwrap().launch_id = Some(launch_id());
    for (event, restart_states, agent_states, next) in rows {
        for state in [
            State::Preparing,
            State::Pausing,
            State::Rebooting,
            State::Canceling,
            State::Canceled,
            State::Recovering,
            State::Settled,
            State::Superseded,
        ] {
            for agent_state in [
                Listed, Pausing, Paused, Pending, Starting, Back, Held,
                NeedsYou, LeftAlone,
            ] {
                let mut record = template.clone();
                record.state = state;
                record.agents.get_mut("a").unwrap().state = agent_state;
                let result = machine_restart_advance(
                    &record,
                    std::slice::from_ref(&event),
                    NOW,
                );
                let label = format!("{state:?} {agent_state:?} {event:?}");
                if !restart_states.contains(&state) {
                    assert!(
                        matches!(
                            result,
                            Err(
                                MachineRestartError::IllegalRestartChange { .. }
                            )
                        ),
                        "{label}"
                    );
                } else if matches!(event, Event::AgentDeferred { .. })
                    && matches!(agent_state, Pausing | Paused)
                {
                    let row = &result.unwrap().agents["a"];
                    assert_eq!(row.state, agent_state, "{label}");
                    assert_eq!(row.note.as_deref(), Some("note"), "{label}");
                } else if !agent_states.contains(&agent_state) {
                    assert!(
                        matches!(
                            result,
                            Err(MachineRestartError::IllegalAgentChange { .. })
                        ),
                        "{label}"
                    );
                } else {
                    let result = result.unwrap();
                    assert_eq!(result.agents["a"].state, next, "{label}");
                    assert_eq!(result.revision, record.revision + 1);
                }
            }
        }
    }
}

#[test]
fn the_machine_does_not_reboot_while_a_pause_is_under_way() {
    let record = advance(
        &planned(),
        &[listed("a"), Event::PausingBegan, pausing("a")],
    );
    assert!(matches!(
        machine_restart_advance(&record, &[Event::RebootOrdered], NOW),
        Err(MachineRestartError::AgentsUnsettled { .. })
    ));
}

#[test]
fn a_recovery_settles_only_when_every_agent_is_at_rest() {
    let mut record = advance(&planned(), &[listed("a")]);
    record.state = State::Recovering;
    for (state, at_rest) in [
        (Agent::Listed, false),
        (Agent::Pausing, false),
        (Agent::Paused, false),
        (Agent::Pending, false),
        (Agent::Starting, false),
        (Agent::Back, true),
        (Agent::Held, true),
        (Agent::NeedsYou, true),
        (Agent::LeftAlone, true),
    ] {
        record.agents.get_mut("a").unwrap().state = state;
        let result = machine_restart_advance(&record, &[Event::Settled], NOW);
        assert_eq!(result.is_ok(), at_rest, "{state:?}");
    }
}

#[test]
fn a_replaced_record_names_the_agents_it_still_owes() {
    let mut record = advance(&planned(), &[listed("a"), listed("b")]);
    record.agents.get_mut("b").unwrap().state = Agent::Back;
    for state in [State::Superseded, State::Settled, State::Canceled] {
        record.state = state;
        for (agent, outstanding) in [
            (Agent::Listed, state != State::Canceled),
            (Agent::Pausing, true),
            (Agent::Paused, true),
            (Agent::Pending, true),
            (Agent::Starting, true),
            (Agent::Back, false),
            (Agent::Held, true),
            (Agent::NeedsYou, true),
            (Agent::LeftAlone, false),
        ] {
            record.agents.get_mut("a").unwrap().state = agent;
            let expected: &[&str] = if outstanding { &["a"] } else { &[] };
            assert_eq!(
                machine_restart_outstanding(&record).unwrap(),
                expected,
                "{state:?} {agent:?}"
            );
        }
    }
}

#[test]
fn events_apply_all_or_none() {
    let record = recovering();
    let events = [decided(dead(waiting("a"))), back("a", LAUNCH)];
    assert!(machine_restart_advance(&record, &events, NOW).is_err());
    assert!(record.agents.is_empty());
}

#[test]
fn only_a_recovery_adds_agents_that_no_preview_listed() {
    let canceling = advance(&planned(), &[cancel()]);
    let decide = || decided(dead(waiting("a")));
    assert!(machine_restart_advance(&canceling, &[decide()], NOW).is_err());
    assert_eq!(
        machine_restart_advance(&recovering(), &[starting("a", "1")], NOW),
        Err(MachineRestartError::IllegalAgentChange {
            key: "a".to_string(),
            state: "unlisted".to_string(),
            event: "agent_starting".to_string(),
        })
    );
    assert!(machine_restart_advance(&recovering(), &[decide()], NOW).is_ok());
}

#[test]
fn unusable_records_and_times_are_refused() {
    let newer = RestartRecordWire {
        schema_version: 2,
        ..planned()
    };
    let unsupported = MachineRestartError::UnsupportedSchema {
        found: 2,
        expected: 1,
    };
    assert_eq!(
        machine_restart_advance(&newer, &[], NOW),
        Err(unsupported.clone())
    );
    assert_eq!(
        machine_restart_outstanding(&newer),
        Err(unsupported.clone())
    );
    assert_eq!(
        machine_restart_begin(&begin_request(Some(newer.clone()))),
        Err(unsupported.clone())
    );
    assert_eq!(
        machine_restart_boot(&boot_request(NEW_BOOT, NOW, Some(newer))),
        Err(unsupported)
    );
    for at in [f64::NAN, f64::INFINITY, 0.0, -1.0] {
        assert_eq!(
            machine_restart_advance(&planned(), &[], at),
            Err(MachineRestartError::InvalidTime("at"))
        );
        assert_eq!(
            machine_restart_boot(&RestartBootRequestWire {
                booted_at: at,
                ..boot_request(NEW_BOOT, NOW, None)
            }),
            Err(MachineRestartError::InvalidTime("booted_at"))
        );
    }
    assert_eq!(
        machine_restart_begin(&RestartBeginRequestWire {
            restart_id: String::new(),
            ..begin_request(None)
        }),
        Err(MachineRestartError::MissingField("restart_id"))
    );
    assert_eq!(
        machine_restart_boot(&boot_request(" ", NOW, None)),
        Err(MachineRestartError::MissingField("boot_id"))
    );
}

#[test]
fn a_record_survives_a_round_trip_and_an_event_is_strict() {
    let record = advance(
        &recovering(),
        &[decided(dead(waiting("a"))), starting("a", LAUNCH)],
    );
    let saved = serde_json::to_string(&record).unwrap();
    assert_eq!(
        serde_json::from_str::<RestartRecordWire>(&saved).unwrap(),
        record
    );
    let event = serde_json::json!({
        "event": "agent_starting", "key": "a", "launch_id": LAUNCH,
    });
    assert_eq!(
        serde_json::from_value::<Event>(event).unwrap(),
        starting("a", LAUNCH)
    );
    for bad in [
        serde_json::json!({"event": "agent_starting", "key": "a"}),
        serde_json::json!({"event": "agent_back", "key": "a", "launch_id": "1", "x": 1}),
        serde_json::json!({"event": "nonsense"}),
    ] {
        assert!(serde_json::from_value::<Event>(bad).is_err());
    }
}
