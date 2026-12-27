//! Say whether a whole epic may be relaunched after a restart.
//!
//! The waiting agents of an epic come back one by one, each in its own place.
//! Relaunching the epic as a whole is the fallback for agents that SASE never
//! could start again in place. It must not run beside the return of a single
//! agent, and it must not undo what a restart or the user decided.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::after::RestartAfterWire;
use super::error::MachineRestartError;
use super::reason::RestartReasonWire;
use super::record::{
    check_schema, RestartAgentRecordWire, RestartAgentStateWire as Agent,
    RestartRecordWire, RestartStateWire,
};

/// What the host remembers about the restarts of this machine.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartHistoryWire {
    /// The `reboot.recover_agents` setting.
    pub recovers: bool,
    /// Every agent that an ended boot cut off is accounted for. False as well
    /// if the host cannot read its own account.
    pub scan_complete: bool,
    /// The ended boots that were accounted for.
    #[serde(default)]
    pub handled_boot_ids: Vec<String>,
    /// Every saved record, oldest first.
    #[serde(default)]
    pub records: Vec<RestartRecordWire>,
}

/// A waiting agent of the epic that died with an earlier boot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestartEpicWaiter<'a> {
    pub boot_id: &'a str,
    /// Its key in the records, if a restart knows it.
    pub key: Option<&'a str>,
}

/// Why nothing may relaunch the epic by itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartEpicHoldWire {
    /// Bringing agents back is switched off.
    RecoveryOff,
    /// A restart still decides about agents of the epic. Ask again later.
    RestartActive,
    /// A restart brought agents of the epic back, or left them to the user.
    LeftToRestart,
}

/// Return what keeps the epic from being relaunched, if anything does.
///
/// `keys` are all agents of the epic that any record names, whatever became of
/// them, and `waiters` those that the relaunch is for.
pub fn machine_restart_epic_hold(
    history: &RestartHistoryWire,
    keys: &[String],
    waiters: &[RestartEpicWaiter<'_>],
) -> Result<Option<RestartEpicHoldWire>, MachineRestartError> {
    use RestartEpicHoldWire::*;

    for record in &history.records {
        check_schema(record.schema_version)?;
    }
    if !history.recovers {
        return Ok(Some(RecoveryOff));
    }
    if !history.scan_complete {
        return Ok(Some(RestartActive));
    }
    let handled: BTreeSet<&str> = history
        .handled_boot_ids
        .iter()
        .map(|boot| boot.trim())
        .collect();
    // Its boot was accounted for without a word about it. That is how the host
    // passes over a restart while recovery is off.
    let was_passed_over = waiters.iter().any(|waiter| {
        waiter.key.is_none() && handled.contains(waiter.boot_id.trim())
    });
    let Some((newest, earlier)) = history.records.split_last() else {
        return Ok(was_passed_over.then_some(LeftToRestart));
    };
    if newest.state.is_active()
        && keys.iter().any(|key| newest.agents.contains_key(key))
    {
        return Ok(Some(RestartActive));
    }
    let was_handled = keys.iter().any(|key| {
        newest.agents.get(key).is_some_and(|agent| {
            !was_untouched(newest, agent) && !is_legacy_waiter(agent)
        }) || earlier.iter().any(|record| {
            record
                .agents
                .get(key)
                .is_some_and(|agent| !was_untouched(record, agent))
        })
    });
    // After a repeated restart, nothing starts before the user says so.
    let is_left = newest.repeated || was_handled || was_passed_over;
    Ok(is_left.then_some(LeftToRestart))
}

/// Whether the restart had nothing to do with this agent.
fn was_untouched(
    record: &RestartRecordWire,
    agent: &RestartAgentRecordWire,
) -> bool {
    match agent.state {
        Agent::LeftAlone => agent.after == Some(RestartAfterWire::Unchanged),
        Agent::Listed => record.state == RestartStateWire::Canceled,
        _ => false,
    }
}

/// Whether it was waiting and comes from before SASE saved how to start an
/// agent again.
fn is_legacy_waiter(agent: &RestartAgentRecordWire) -> bool {
    agent.state == Agent::NeedsYou
        && agent.reason == RestartReasonWire::NoSavedStart
        && agent.launches == 0
}
