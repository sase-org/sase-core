use super::*;
use RestartAgentStateWire as Agent;
use RestartClaimOwnerWire::{Nobody, Restart, User};

const OLDER_BOOT: &str = "boot-older";

fn turn(
    boot: Option<&str>,
    agent: Option<RestartAgentRecordWire>,
) -> RestartClaimFactsWire {
    RestartClaimFactsWire {
        boot_id: boot.map(ToString::to_string),
        agent,
        same_process: true,
    }
}

fn owner(
    turn: RestartClaimFactsWire,
    unhandled: &[&str],
) -> RestartClaimOwnerWire {
    let request = RestartClaimsRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        current_boot_id: NEW_BOOT.to_string(),
        unhandled_boot_ids: unhandled.iter().map(|b| b.to_string()).collect(),
        turns: vec![turn],
    };
    machine_restart_claims(&request).unwrap().remove(0)
}

#[test]
fn every_turn_of_an_unhandled_boot_is_left_alone() {
    assert_eq!(owner(turn(Some(OLD_BOOT), None), &[OLD_BOOT]), Restart);
    // A launch that never said a word can come from any boot.
    assert_eq!(owner(turn(None, None), &[OLD_BOOT]), Restart);
    assert_eq!(owner(turn(Some(" "), None), &[OLD_BOOT]), Restart);
}

#[test]
fn an_unknown_turn_is_free_once_its_boot_is_handled() {
    assert_eq!(owner(turn(Some(OLD_BOOT), None), &[]), Nobody);
    assert_eq!(owner(turn(None, None), &[]), Nobody);
    assert_eq!(owner(turn(Some(OLDER_BOOT), None), &[OLD_BOOT]), Nobody);
}

#[test]
fn a_turn_that_ended_after_the_restart_is_free_during_the_search() {
    assert_eq!(owner(turn(Some(NEW_BOOT), None), &[OLD_BOOT]), Nobody);
    let back = turn(Some(NEW_BOOT), Some(row(Agent::Back)));
    assert_eq!(owner(back, &[OLD_BOOT]), Nobody);
}

#[test]
fn each_decision_names_the_owner() {
    let held = |how| RestartAgentRecordWire {
        how: Some(how),
        ..row(Agent::Held)
    };
    let unclear = RestartAgentRecordWire {
        launches: 1,
        ..row(Agent::NeedsYou)
    };
    for (agent, expected) in [
        (row(Agent::Listed), Restart),
        (row(Agent::Pausing), Restart),
        (row(Agent::Paused), Restart),
        (row(Agent::Pending), Restart),
        (row(Agent::Starting), Restart),
        (held(RestartHowWire::Start), User),
        (held(RestartHowWire::Continue), Restart),
        (unclear, User),
        (row(Agent::NeedsYou), Nobody),
        (row(Agent::Back), Nobody),
        (row(Agent::LeftAlone), Nobody),
    ] {
        let state = agent.state;
        let known = turn(Some(OLD_BOOT), Some(agent));
        assert_eq!(owner(known.clone(), &[]), expected, "{state:?}");
        // It is decided, even while others are still looked for.
        assert_eq!(owner(known, &[OLD_BOOT]), expected, "{state:?}");
    }
}

#[test]
fn a_launch_under_way_keeps_its_claims_whatever_process_the_turn_names() {
    for state in [Agent::Pending, Agent::Starting] {
        for boot in [Some(OLD_BOOT), Some(NEW_BOOT), None] {
            let turn = RestartClaimFactsWire {
                same_process: false,
                ..turn(boot, Some(row(state)))
            };
            assert_eq!(owner(turn, &[]), Restart, "{state:?} {boot:?}");
        }
    }
}

#[test]
fn a_decision_about_an_earlier_process_says_nothing_about_the_next_one() {
    // It came back after one restart and was cut off again by the next.
    let again = RestartClaimFactsWire {
        same_process: false,
        ..turn(Some(OLD_BOOT), Some(row(Agent::Back)))
    };
    assert_eq!(owner(again.clone(), &[OLD_BOOT]), Restart);
    assert_eq!(owner(again, &[]), Nobody);
}

#[test]
fn the_running_boot_must_be_known() {
    let request = RestartClaimsRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        current_boot_id: " ".to_string(),
        ..RestartClaimsRequestWire::default()
    };
    assert_eq!(
        machine_restart_claims(&request),
        Err(MachineRestartError::MissingField("current_boot_id"))
    );
}
