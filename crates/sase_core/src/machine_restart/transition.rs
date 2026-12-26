//! Legal changes of a restart record.

use serde::{Deserialize, Serialize};

use super::after::{RestartAfterVerdictWire, RestartAfterWire, RestartHowWire};
use super::before::RestartBeforeVerdictWire;
use super::error::MachineRestartError;
use super::record::{
    check_schema, required, usable_time, RestartAgentRecordWire,
    RestartAgentStateWire as Agent, RestartRecordWire,
    RestartStateWire as Restart,
};

/// Something that happened to the restart or to one of its agents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case", deny_unknown_fields)]
pub enum RestartEventWire {
    /// The password is in and commits had their time. Start pausing agents.
    PausingBegan,
    /// Written and flushed to disk before the machine is told to reboot.
    RebootOrdered,
    /// The user canceled, the reboot failed, or `sase reboot` died.
    CancelBegan {
        #[serde(default)]
        note: Option<String>,
    },
    Canceled,
    Settled,

    /// Add an agent to the preview, or refresh one that is still untouched.
    AgentListed {
        verdict: RestartBeforeVerdictWire,
        #[serde(default)]
        name: Option<String>,
    },
    AgentPausing {
        key: String,
    },
    /// The agent stopped and its snapshot was read back.
    AgentPaused {
        key: String,
    },
    AgentPauseFailed {
        key: String,
        note: String,
    },

    /// Record what the rule says now that the machine is back. An agent that
    /// is on hold or listed for the user never comes back this way: that takes
    /// `agent_resumed`.
    AgentDecided {
        verdict: RestartAfterVerdictWire,
        #[serde(default)]
        name: Option<String>,
    },
    /// It cannot start yet, for example because the network is down.
    AgentDeferred {
        key: String,
        note: String,
    },
    /// Written before the launch that `launch_id` identifies.
    AgentStarting {
        key: String,
        launch_id: String,
    },
    /// The launch was found alive, or found finished.
    AgentBack {
        key: String,
        launch_id: String,
    },
    /// The launch provably never happened, so it may be tried again.
    AgentNotStarted {
        key: String,
        launch_id: String,
        note: String,
    },
    /// Nobody can tell whether the launch happened.
    AgentUnclear {
        key: String,
        launch_id: String,
        note: String,
    },
    /// The user continues an agent. `how` is needed when the record has none.
    AgentResumed {
        key: String,
        #[serde(default)]
        how: Option<RestartHowWire>,
    },
}

impl RestartEventWire {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PausingBegan => "pausing_began",
            Self::RebootOrdered => "reboot_ordered",
            Self::CancelBegan { .. } => "cancel_began",
            Self::Canceled => "canceled",
            Self::Settled => "settled",
            Self::AgentListed { .. } => "agent_listed",
            Self::AgentPausing { .. } => "agent_pausing",
            Self::AgentPaused { .. } => "agent_paused",
            Self::AgentPauseFailed { .. } => "agent_pause_failed",
            Self::AgentDecided { .. } => "agent_decided",
            Self::AgentDeferred { .. } => "agent_deferred",
            Self::AgentStarting { .. } => "agent_starting",
            Self::AgentBack { .. } => "agent_back",
            Self::AgentNotStarted { .. } => "agent_not_started",
            Self::AgentUnclear { .. } => "agent_unclear",
            Self::AgentResumed { .. } => "agent_resumed",
        }
    }
}

/// Apply `events` in order at Unix time `at`, all of them or none.
pub fn machine_restart_advance(
    record: &RestartRecordWire,
    events: &[RestartEventWire],
    at: f64,
) -> Result<RestartRecordWire, MachineRestartError> {
    check_schema(record.schema_version)?;
    let at = usable_time(at, "at")?;
    let mut updated = record.clone();
    for event in events {
        apply(&mut updated, event, at)?;
        updated.touch(at)?;
    }
    Ok(updated)
}

fn apply(
    record: &mut RestartRecordWire,
    event: &RestartEventWire,
    at: f64,
) -> Result<(), MachineRestartError> {
    use RestartEventWire as Event;

    if !accepts(record.state, event) {
        return Err(MachineRestartError::IllegalRestartChange {
            state: record.state.as_str().to_string(),
            event: event.as_str().to_string(),
        });
    }
    match event {
        Event::PausingBegan => record.state = Restart::Pausing,
        Event::RebootOrdered => {
            refuse_while(record, event, &[Agent::Pausing])?;
            record.state = Restart::Rebooting;
        }
        Event::CancelBegan { note } => {
            record.state = Restart::Canceling;
            record.note = note.clone();
        }
        Event::Canceled => {
            // An untouched agent never stopped, so it does not hold this up.
            refuse_while(
                record,
                event,
                &[
                    Agent::Pausing,
                    Agent::Paused,
                    Agent::Pending,
                    Agent::Starting,
                ],
            )?;
            record.state = Restart::Canceled;
            record.ended_at = Some(at);
        }
        Event::Settled => {
            refuse_while(
                record,
                event,
                &[
                    Agent::Listed,
                    Agent::Pausing,
                    Agent::Paused,
                    Agent::Pending,
                    Agent::Starting,
                ],
            )?;
            record.state = Restart::Settled;
            record.ended_at = Some(at);
        }

        Event::AgentListed { verdict, name } => {
            let key = required(&verdict.key, "verdict.key")?;
            let mut note = None;
            if let Some(agent) = record.agents.get(&key) {
                expect(&key, agent, event, &[Agent::Listed])?;
                note = agent.note.clone();
            }
            record.agents.insert(
                key,
                RestartAgentRecordWire {
                    name: name.clone(),
                    state: Agent::Listed,
                    before: Some(verdict.verdict),
                    after: None,
                    how: None,
                    reason: verdict.reason,
                    text: verdict.text.clone(),
                    note,
                    launch_id: None,
                    launches: 0,
                    updated_at: at,
                },
            );
        }
        Event::AgentPausing { key } => {
            let agent = change(record, key, event, &[Agent::Listed], at)?;
            agent.state = Agent::Pausing;
            agent.note = None;
        }
        Event::AgentPaused { key } => {
            let agent = change(record, key, event, &[Agent::Pausing], at)?;
            agent.state = Agent::Paused;
        }
        Event::AgentPauseFailed { key, note } => {
            let agent = change(record, key, event, &[Agent::Pausing], at)?;
            agent.state = Agent::Listed;
            agent.note = Some(note.clone());
        }

        Event::AgentDecided { verdict, name } => {
            decide(record, event, verdict, name, at)?;
        }
        Event::AgentDeferred { key, note } => {
            let agent = change(record, key, event, &[Agent::Pending], at)?;
            agent.note = Some(note.clone());
        }
        Event::AgentStarting { key, launch_id } => {
            let launch_id = required(launch_id, "launch_id")?;
            let agent = change(record, key, event, &[Agent::Pending], at)?;
            agent.state = Agent::Starting;
            agent.launch_id = Some(launch_id);
            agent.launches = agent.launches.saturating_add(1);
            agent.note = None;
            record.last_recovery_at = Some(at);
        }
        Event::AgentBack { key, launch_id } => {
            let agent = settle_launch(record, key, launch_id, event, at)?;
            agent.state = Agent::Back;
        }
        Event::AgentNotStarted {
            key,
            launch_id,
            note,
        } => {
            let agent = settle_launch(record, key, launch_id, event, at)?;
            agent.state = Agent::Pending;
            agent.note = Some(note.clone());
        }
        Event::AgentUnclear {
            key,
            launch_id,
            note,
        } => {
            let agent = settle_launch(record, key, launch_id, event, at)?;
            agent.state = Agent::NeedsYou;
            agent.note = Some(note.clone());
        }
        Event::AgentResumed { key, how } => {
            let agent = change(
                record,
                key,
                event,
                &[Agent::Held, Agent::NeedsYou],
                at,
            )?;
            agent.how = how.or(agent.how);
            if agent.how.is_none() {
                return Err(MachineRestartError::MissingField("how"));
            }
            agent.state = Agent::Pending;
            agent.note = None;
        }
    }
    Ok(())
}

/// Whether the restart as a whole can take this event in this state.
fn accepts(state: Restart, event: &RestartEventWire) -> bool {
    use RestartEventWire as Event;

    match event {
        Event::PausingBegan => state == Restart::Preparing,
        Event::RebootOrdered => state == Restart::Pausing,
        Event::CancelBegan { .. } => matches!(
            state,
            Restart::Preparing | Restart::Pausing | Restart::Rebooting
        ),
        Event::Canceled => state == Restart::Canceling,
        Event::Settled => state == Restart::Recovering,
        Event::AgentListed { .. } => {
            matches!(state, Restart::Preparing | Restart::Pausing)
        }
        Event::AgentPausing { .. } => state == Restart::Pausing,
        // A cancel does not take back a pause that is under way.
        Event::AgentPaused { .. } | Event::AgentPauseFailed { .. } => {
            matches!(state, Restart::Pausing | Restart::Canceling)
        }
        Event::AgentDecided { .. }
        | Event::AgentDeferred { .. }
        | Event::AgentStarting { .. }
        | Event::AgentBack { .. }
        | Event::AgentNotStarted { .. }
        | Event::AgentUnclear { .. }
        | Event::AgentResumed { .. } => matches!(
            state,
            Restart::Recovering
                | Restart::Canceling
                // The user may continue a held agent days later.
                | Restart::Settled
                | Restart::Canceled
        ),
    }
}

fn decide(
    record: &mut RestartRecordWire,
    event: &RestartEventWire,
    verdict: &RestartAfterVerdictWire,
    name: &Option<String>,
    at: f64,
) -> Result<(), MachineRestartError> {
    let key = required(&verdict.key, "verdict.key")?;
    let state = match verdict.verdict {
        RestartAfterWire::Start
        | RestartAfterWire::Continue
        | RestartAfterWire::HandOver => Agent::Pending,
        RestartAfterWire::Hold => Agent::Held,
        RestartAfterWire::NeedsUser => Agent::NeedsYou,
        RestartAfterWire::StayStopped | RestartAfterWire::Unchanged => {
            Agent::LeftAlone
        }
    };
    if state == Agent::Pending && verdict.how != verdict.verdict.how() {
        return Err(MachineRestartError::MissingField("verdict.how"));
    }
    if !record.agents.contains_key(&key) {
        // Only a recovery finds agents that no preview listed.
        if record.state != Restart::Recovering {
            return Err(illegal(&key, "unlisted", event));
        }
        record.agents.insert(
            key.clone(),
            RestartAgentRecordWire {
                name: None,
                state: Agent::Listed,
                before: None,
                after: None,
                how: None,
                reason: verdict.reason,
                text: String::new(),
                note: None,
                launch_id: None,
                launches: 0,
                updated_at: at,
            },
        );
    }
    let mut from =
        vec![Agent::Listed, Agent::Pausing, Agent::Paused, Agent::Pending];
    if state != Agent::Pending {
        from.extend([Agent::Held, Agent::NeedsYou]);
    }
    let agent = change(record, &key, event, &from, at)?;
    agent.state = state;
    agent.after = Some(verdict.verdict);
    agent.how = verdict.how;
    agent.reason = verdict.reason;
    agent.text = verdict.text.clone();
    if name.is_some() {
        agent.name = name.clone();
    }
    Ok(())
}

/// The launch under way, provided it is the one the caller means.
fn settle_launch<'a>(
    record: &'a mut RestartRecordWire,
    key: &str,
    launch_id: &str,
    event: &RestartEventWire,
    at: f64,
) -> Result<&'a mut RestartAgentRecordWire, MachineRestartError> {
    let agent = change(record, key, event, &[Agent::Starting], at)?;
    let expected = agent.launch_id.as_deref().unwrap_or_default();
    if expected.is_empty() || launch_id.trim() != expected {
        return Err(MachineRestartError::LaunchMismatch {
            key: key.trim().to_string(),
            found: launch_id.to_string(),
            expected: expected.to_string(),
        });
    }
    agent.note = None;
    Ok(agent)
}

/// The agent to change, provided it is in one of the `from` states.
fn change<'a>(
    record: &'a mut RestartRecordWire,
    key: &str,
    event: &RestartEventWire,
    from: &[Agent],
    at: f64,
) -> Result<&'a mut RestartAgentRecordWire, MachineRestartError> {
    let key = key.trim();
    let agent = record
        .agents
        .get_mut(key)
        .ok_or_else(|| illegal(key, "unlisted", event))?;
    expect(key, agent, event, from)?;
    agent.updated_at = at;
    Ok(agent)
}

fn expect(
    key: &str,
    agent: &RestartAgentRecordWire,
    event: &RestartEventWire,
    from: &[Agent],
) -> Result<(), MachineRestartError> {
    if from.contains(&agent.state) {
        return Ok(());
    }
    Err(illegal(key, agent.state.as_str(), event))
}

fn illegal(
    key: &str,
    state: &str,
    event: &RestartEventWire,
) -> MachineRestartError {
    MachineRestartError::IllegalAgentChange {
        key: key.to_string(),
        state: state.to_string(),
        event: event.as_str().to_string(),
    }
}

/// Refuse to move the whole restart on while an agent is in one of `states`.
fn refuse_while(
    record: &RestartRecordWire,
    event: &RestartEventWire,
    states: &[Agent],
) -> Result<(), MachineRestartError> {
    let unsettled: Vec<String> = record
        .agents
        .iter()
        .filter(|(_, agent)| states.contains(&agent.state))
        .map(|(key, agent)| format!("{key} ({})", agent.state.as_str()))
        .collect();
    if unsettled.is_empty() {
        return Ok(());
    }
    Err(MachineRestartError::AgentsUnsettled {
        event: event.as_str().to_string(),
        agents: unsettled.join(", "),
    })
}
