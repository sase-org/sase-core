use super::*;
use RestartAgentStateWire as Agent;
use RestartEpicHoldWire::{LeftToRestart, RecoveryOff, RestartActive};
use RestartStateWire as State;

fn legacy() -> RestartAgentRecordWire {
    RestartAgentRecordWire {
        after: Some(RestartAfterWire::NeedsUser),
        reason: RestartReasonWire::NoSavedStart,
        ..row(Agent::NeedsYou)
    }
}

fn left_alone(after: RestartAfterWire) -> RestartAgentRecordWire {
    RestartAgentRecordWire {
        after: Some(after),
        ..row(Agent::LeftAlone)
    }
}

fn record(
    state: RestartStateWire,
    agents: &[(&str, RestartAgentRecordWire)],
) -> RestartRecordWire {
    let mut record = machine_restart_begin(&RestartBeginRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        restart_id: "restart".to_string(),
        host: "athena".to_string(),
        boot_id: OLD_BOOT.to_string(),
        at: NOW,
        previous: None,
    })
    .unwrap();
    record.state = state;
    record.agents = agents
        .iter()
        .map(|(key, agent)| (key.to_string(), agent.clone()))
        .collect();
    record
}

fn history(records: Vec<RestartRecordWire>) -> RestartHistoryWire {
    RestartHistoryWire {
        recovers: true,
        scan_complete: true,
        handled_boot_ids: vec![OLD_BOOT.to_string()],
        records,
    }
}

/// The hold on an epic whose agents are `keys`, all of them waiting.
fn hold(
    history: &RestartHistoryWire,
    keys: &[&str],
) -> Option<RestartEpicHoldWire> {
    let waiters: Vec<_> = keys
        .iter()
        .map(|key| RestartEpicWaiter {
            boot_id: OLD_BOOT,
            key: Some(key),
        })
        .collect();
    let keys: Vec<_> = keys.iter().map(ToString::to_string).collect();
    machine_restart_epic_hold(history, &keys, &waiters).unwrap()
}

#[test]
fn only_legacy_waiters_leave_the_epic_to_the_fallback() {
    let agents = [("a", legacy()), ("b", legacy())];
    let settled = history(vec![record(State::Settled, &agents)]);
    assert_eq!(hold(&settled, &["a", "b"]), None);
    // The restart may still be busy with other work.
    let active = history(vec![record(State::Recovering, &agents)]);
    assert_eq!(hold(&active, &["a", "b"]), Some(RestartActive));
    assert_eq!(hold(&active, &["c"]), None);
}

#[test]
fn an_unfinished_search_defers_every_epic() {
    let searching = RestartHistoryWire {
        scan_complete: false,
        ..history(vec![])
    };
    assert_eq!(hold(&searching, &[]), Some(RestartActive));
}

#[test]
fn one_agent_that_the_restart_dealt_with_keeps_the_whole_epic() {
    let unclear = RestartAgentRecordWire {
        launches: 1,
        ..legacy()
    };
    let damaged = RestartAgentRecordWire {
        reason: RestartReasonWire::MissingFact,
        ..legacy()
    };
    for other in [
        row(Agent::Back),
        row(Agent::Held),
        left_alone(RestartAfterWire::StayStopped),
        unclear,
        damaged,
    ] {
        let state = other.state;
        let agents = [("a", legacy()), ("b", other)];
        let settled = history(vec![record(State::Settled, &agents)]);
        assert_eq!(
            hold(&settled, &["a", "b"]),
            Some(LeftToRestart),
            "{state:?}"
        );
    }
}

#[test]
fn an_agent_that_no_restart_touched_does_not_count() {
    let agents = [
        ("a", legacy()),
        ("b", left_alone(RestartAfterWire::Unchanged)),
    ];
    let settled = history(vec![record(State::Settled, &agents)]);
    assert_eq!(hold(&settled, &["a", "b"]), None);

    let listed = record(State::Canceled, &[("b", row(Agent::Listed))]);
    let newest = record(State::Settled, &[("a", legacy())]);
    assert_eq!(hold(&history(vec![listed, newest]), &["a", "b"]), None);
}

#[test]
fn a_later_restart_does_not_forget_what_an_earlier_one_did() {
    // "b" came back and finished. "a" was left to the user back then.
    let mixed = [("a", legacy()), ("b", row(Agent::Back))];
    let earlier = record(State::Settled, &mixed);
    let newest = record(State::Settled, &[("a", legacy())]);
    let both = history(vec![earlier, newest.clone()]);
    assert_eq!(hold(&both, &["a", "b"]), Some(LeftToRestart));

    let seen = record(State::Superseded, &[("a", legacy())]);
    let twice = history(vec![seen, newest]);
    assert_eq!(hold(&twice, &["a"]), Some(LeftToRestart));
}

#[test]
fn a_repeated_restart_starts_nothing_through_the_fallback() {
    let mut newest = record(State::Settled, &[("a", legacy())]);
    newest.repeated = true;
    let repeated = history(vec![newest]);
    assert_eq!(hold(&repeated, &["a"]), Some(LeftToRestart));
    assert_eq!(hold(&repeated, &[]), Some(LeftToRestart));
}

#[test]
fn a_boot_that_was_passed_over_is_not_made_up_for_later() {
    let waiter = |boot_id| [RestartEpicWaiter { boot_id, key: None }];
    let past = history(vec![]);
    let ask = |waiters: &[RestartEpicWaiter<'_>]| {
        machine_restart_epic_hold(&past, &[], waiters).unwrap()
    };
    assert_eq!(ask(&waiter(OLD_BOOT)), Some(LeftToRestart));
    // This one died before the host kept an account.
    assert_eq!(ask(&waiter("boot-before-that")), None);
}

#[test]
fn the_off_switch_covers_the_fallback() {
    let off = RestartHistoryWire {
        recovers: false,
        ..history(vec![])
    };
    assert_eq!(hold(&off, &[]), Some(RecoveryOff));
}

#[test]
fn a_record_from_another_version_is_refused() {
    let mut newest = record(State::Settled, &[]);
    newest.schema_version = 99;
    let past = history(vec![newest]);
    let answer = machine_restart_epic_hold(&past, &[], &[]);
    assert!(matches!(
        answer,
        Err(MachineRestartError::UnsupportedSchema { found: 99, .. })
    ));
}
