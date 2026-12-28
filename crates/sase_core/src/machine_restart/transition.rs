//! Legal changes of a restart record.

use serde::{Deserialize, Serialize};

use super::after::{RestartAfterVerdictWire, RestartAfterWire, RestartHowWire};
use super::before::{RestartBeforeVerdictWire, RestartBeforeWire};
use super::error::MachineRestartError;
use super::hold::{
    machine_restart_hold, planned_hold, RestartConsentWire,
    RestartHoldRequestWire, RestartHoldWire,
};
use super::record::{
    check_schema, required, usable_time, RestartAgentRecordWire,
    RestartAgentStateWire as Agent, RestartRecordWire,
    RestartStateWire as Restart,
};
use super::{RestartKindWire, RestartReasonWire};
use crate::agent_hijack::{
    AgentHijackRecordWire, HIJACK_DISMISSED, HIJACK_EXPIRED, HIJACK_RESOLVED,
};

/// Something that happened to the restart or to one of its agents.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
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
        hold: RestartHoldWire,
    },
    /// Complete custody without agreeing to a continuation. The observation
    /// must still prove the exact failed save that was presented for review.
    AgentPauseUnsaved {
        key: String,
        hold: RestartHoldWire,
        observation: Box<RestartHoldRequestWire>,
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
    /// It cannot go on yet, for example because the network is down. A pause
    /// that a rollback cannot reconcile stays as it is and says why.
    AgentDeferred {
        key: String,
        note: String,
    },
    /// Written before the launch that `launch_id` identifies.
    AgentStarting {
        key: String,
        #[serde(default)]
        hold: Option<RestartHoldWire>,
        launch_id: String,
    },
    /// The launch was found alive, or found finished.
    AgentBack {
        key: String,
        launch_id: String,
    },
    /// The launch provably never happened, so it may be tried again.
    AgentNotStarted {
        /// The hijack CAS returned this same attempt to held. A crash
        /// before reservation leaves the original revision unchanged.
        #[serde(default)]
        hijack: Option<Box<AgentHijackRecordWire>>,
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
        /// A fresh observation for a continuation. Never infer consent
        /// from an old row or turn name.
        #[serde(default)]
        observation: Option<Box<RestartHoldRequestWire>>,
    },
    /// Adopt the exact outstanding row from the host's carried map. Keep
    /// any launch identity until agent_back/not_started/unclear settles it.
    AgentCarried {
        key: String,
        agent: Box<RestartAgentRecordWire>,
    },
    /// Ordinary recovery or the expiry sweep settled this hold independently.
    AgentHoldEnded {
        key: String,
        hijack: Box<AgentHijackRecordWire>,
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
            Self::AgentPauseUnsaved { .. } => "agent_pause_unsaved",
            Self::AgentPauseFailed { .. } => "agent_pause_failed",
            Self::AgentDecided { .. } => "agent_decided",
            Self::AgentDeferred { .. } => "agent_deferred",
            Self::AgentStarting { .. } => "agent_starting",
            Self::AgentBack { .. } => "agent_back",
            Self::AgentNotStarted { .. } => "agent_not_started",
            Self::AgentUnclear { .. } => "agent_unclear",
            Self::AgentResumed { .. } => "agent_resumed",
            Self::AgentCarried { .. } => "agent_carried",
            Self::AgentHoldEnded { .. } => "agent_hold_ended",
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
                    before: Some(verdict.verdict),
                    text: verdict.text.clone(),
                    note,
                    ..new_agent(verdict.reason, at)
                },
            );
        }
        Event::AgentPausing { key } => {
            if record.state == Restart::Recovering
                && !record.agents.contains_key(key)
            {
                let key = required(key, "key")?;
                record
                    .agents
                    .insert(key, new_agent(RestartReasonWire::Working, at));
            }
            let restart_id = record.restart_id.clone();
            let agent = change(record, key, event, &[Agent::Listed], at)?;
            agent.pause_restart_id = Some(restart_id);
            agent.state = Agent::Pausing;
            agent.note = None;
        }
        Event::AgentPaused { key, hold } => {
            if record.kind != RestartKindWire::Planned
                || hold.restart_id != record.restart_id
                || !hold.valid_for(key)
                || !hold.work_saved
            {
                return Err(illegal(key, "unverified pause", event));
            }
            let agent = change(record, key, event, &[Agent::Pausing], at)?;
            if agent.before != Some(RestartBeforeWire::Pause) {
                return Err(illegal(key, "not agreed", event));
            }
            agent.pause_restart_id = None;
            agent.state = Agent::Paused;
            agent.hold = Some(hold.clone());
            agent.continue_agreed = true;
            agent.note = None;
        }
        Event::AgentPauseUnsaved {
            key,
            hold,
            observation,
        } => {
            if hold.work_saved
                || !hold.valid_for(key)
                || planned_hold(record, observation)?.as_ref() != Some(hold)
            {
                return Err(illegal(key, "unproven failed save", event));
            }
            let agent = change(record, key, event, &[Agent::Pausing], at)?;
            agent.pause_restart_id = None;
            agent.state = Agent::Paused;
            agent.hold = Some(hold.clone());
            agent.continue_agreed = false;
            agent.resume_requested = false;
            agent.reason = RestartReasonWire::WorkNotSaved;
            agent.text = super::after::WORK_NOT_SAVED.into();
            agent.note = observation
                .hijack
                .save_result
                .as_ref()
                .and_then(|save| save.reason.clone());
        }
        Event::AgentPauseFailed { key, note } => {
            let agent = change(record, key, event, &[Agent::Pausing], at)?;
            agent.pause_restart_id = None;
            agent.state = Agent::Listed;
            agent.note = Some(note.clone());
        }

        Event::AgentDecided { verdict, name } => {
            decide(record, event, verdict, name, at)?;
        }
        Event::AgentDeferred { key, note } => {
            let from = [Agent::Pausing, Agent::Paused, Agent::Pending];
            let agent = change(record, key, event, &from, at)?;
            agent.note = Some(note.clone());
        }
        Event::AgentStarting {
            key,
            launch_id,
            hold,
        } => {
            let launch_id = required(launch_id, "launch_id")?;
            let agent = change(record, key, event, &[Agent::Pending], at)?;
            if agent.how == Some(RestartHowWire::Continue) {
                if agent.after != Some(RestartAfterWire::Continue)
                    || !hold.as_ref().is_some_and(|h| h.valid_for(key))
                    || &agent.hold != hold
                    || agent.launch_id.as_ref() == Some(&launch_id)
                {
                    return Err(illegal(
                        key,
                        "unconfirmed continuation",
                        event,
                    ));
                }
            } else if hold.is_some() || agent.hold.is_some() {
                return Err(illegal(key, "wrong launch kind", event));
            }
            agent.state = Agent::Starting;
            agent.launch_id = Some(launch_id);
            agent.launches = agent.launches.saturating_add(1);
            agent.note = None;
            record.last_recovery_at = Some(at);
        }
        Event::AgentBack { key, launch_id } => {
            let agent = settle_launch(record, key, launch_id, event, at)?;
            agent.state = Agent::Back;
            agent.resume_requested = false;
        }
        Event::AgentNotStarted {
            hijack,
            key,
            launch_id,
            note,
        } => {
            let agent = settle_launch(record, key, launch_id, event, at)?;
            if let Some(ledger) = hijack {
                let Some(hold) = agent.hold.as_mut() else {
                    return Err(illegal(key, "no hold", event));
                };
                if !hold.matches_ledger(ledger)
                    || ledger.state != crate::agent_hijack::HIJACK_HELD
                    || ledger.revision <= hold.revision
                    || ledger.failed_launch_identity.as_ref() != Some(launch_id)
                {
                    return Err(illegal(key, "not this failed attempt", event));
                }
                // Retain consent only across our own proven rollback. A
                // subsequent save or resolution invalidates this evidence.
                hold.revision = ledger.revision;
            }
            agent.state = Agent::Pending;
            // Rejudge the live hold before another attempt, even in this boot.
            if agent.hold.is_some() {
                agent.after = Some(RestartAfterWire::Hold);
            }
            agent.note = Some(note.clone());
        }
        Event::AgentUnclear {
            key,
            launch_id,
            note,
        } => {
            let agent = settle_launch(record, key, launch_id, event, at)?;
            agent.state = Agent::NeedsYou;
            agent.resume_requested = false;
            agent.note = Some(note.clone());
        }
        Event::AgentCarried { key, agent } => {
            carry(record, key, agent, event, at)?
        }
        Event::AgentHoldEnded { key, hijack } => {
            let agent = change(
                record,
                key,
                event,
                &[
                    Agent::Paused,
                    Agent::Held,
                    Agent::NeedsYou,
                    Agent::Pending,
                    Agent::Starting,
                ],
                at,
            )?;
            if !agent.hold.as_ref().is_some_and(|hold| {
                hold.valid_for(key)
                    && hold.matches_ledger(hijack)
                    && hijack.revision > hold.revision
            }) {
                return Err(illegal(key, "different hold", event));
            }
            let own = agent.launch_id.is_some()
                && agent.launch_id == hijack.launch_identity;
            if hijack.state == HIJACK_RESOLVED
                && (hijack.launch_identity.is_some()
                    || matches!(
                        hijack.resolution_action.as_deref(),
                        Some("continue" | "instruct" | "escalate")
                    )
                    || (agent.state == Agent::Starting
                        && hijack.resolution_action.is_none()))
                && (hijack
                    .launch_identity
                    .as_deref()
                    .is_none_or(|id| id.trim().is_empty())
                    || hijack.inheritance_acknowledged != Some(true)
                    || hijack.launch_stage.as_deref() != Some("confirmed")
                    || hijack
                        .reserved_successor_name
                        .as_deref()
                        .is_none_or(|s| s.trim().is_empty()))
            {
                return Err(illegal(key, "unconfirmed takeover", event));
            }
            let (state, reason, text) = match hijack.state.as_str() {
                HIJACK_RESOLVED if own => (
                    Agent::Back,
                    RestartReasonWire::HoldResolved,
                    "continued in the same workspace",
                ),
                HIJACK_RESOLVED => (
                    Agent::Back,
                    RestartReasonWire::HoldResolved,
                    "was continued separately",
                ),
                HIJACK_DISMISSED => (
                    Agent::LeftAlone,
                    RestartReasonWire::HoldDismissed,
                    "was dismissed",
                ),
                HIJACK_EXPIRED => (
                    Agent::LeftAlone,
                    RestartReasonWire::HoldExpired,
                    "had its pause expire",
                ),
                _ => return Err(illegal(key, "hold still active", event)),
            };
            agent.state = state;
            agent.reason = reason;
            agent.text = text.into();
            agent.note = None;
            agent.resume_requested = false;
            agent.after = Some(if state == Agent::Back {
                RestartAfterWire::Continue
            } else {
                RestartAfterWire::StayStopped
            });
        }
        Event::AgentResumed {
            key,
            how,
            observation,
        } => {
            let continuing = record.agents.get(key).is_some_and(|agent| {
                agent.how == Some(RestartHowWire::Continue)
                    || agent.hold.is_some()
            }) || *how == Some(RestartHowWire::Continue);
            if continuing {
                let Some(request) = observation else {
                    return Err(illegal(key, "no live hold", event));
                };
                if request.agent.key != *key
                    || how.is_some_and(|h| h != RestartHowWire::Continue)
                    || !machine_restart_hold(record, request)?.eligible
                {
                    return Err(illegal(key, "ineligible hold", event));
                }
            } else if observation.is_some() {
                return Err(illegal(key, "not a continuation", event));
            }
            let agent = change(
                record,
                key,
                event,
                &[Agent::Held, Agent::NeedsYou],
                at,
            )?;
            agent.resume_requested = continuing;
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
        Event::AgentPausing { .. } => {
            matches!(state, Restart::Pausing | Restart::Recovering)
        }
        // A canceled restart gives back what it took over from an earlier one,
        // so the user can still continue those agents.
        Event::AgentCarried { .. } => matches!(
            state,
            Restart::Recovering | Restart::Canceling | Restart::Canceled
        ),
        // A cancel does not take back a pause that is under way.
        Event::AgentPaused { .. }
        | Event::AgentPauseUnsaved { .. }
        | Event::AgentPauseFailed { .. } => {
            matches!(state, Restart::Pausing | Restart::Canceling)
        }
        Event::AgentDecided { .. }
        | Event::AgentDeferred { .. }
        | Event::AgentStarting { .. }
        | Event::AgentBack { .. }
        | Event::AgentNotStarted { .. }
        | Event::AgentUnclear { .. }
        | Event::AgentHoldEnded { .. }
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

fn new_agent(reason: RestartReasonWire, at: f64) -> RestartAgentRecordWire {
    RestartAgentRecordWire {
        name: None,
        state: Agent::Listed,
        before: None,
        after: None,
        how: None,
        reason,
        text: String::new(),
        note: None,
        launch_id: None,
        launches: 0,
        pause_restart_id: None,
        hold: None,
        continue_agreed: false,
        resume_requested: false,
        updated_at: at,
    }
}

fn carry(
    record: &mut RestartRecordWire,
    key: &str,
    agent: &RestartAgentRecordWire,
    event: &RestartEventWire,
    at: f64,
) -> Result<(), MachineRestartError> {
    let outstanding = match agent.state {
        Agent::Pausing => {
            agent.hold.is_none()
                && agent.pause_restart_id.as_deref().is_some_and(|id| {
                    !id.trim().is_empty() && id != record.restart_id
                })
        }
        Agent::Paused
        | Agent::Starting
        | Agent::Pending
        | Agent::Held
        | Agent::NeedsYou => {
            agent.hold.as_ref().is_some_and(|hold| {
                hold.valid_for(key) && hold.restart_id != record.restart_id
            }) && (agent.state == Agent::Paused
                || agent.how == Some(RestartHowWire::Continue))
        }
        _ => false,
    };
    if key.trim().is_empty()
        || record.agents.contains_key(key)
        || !outstanding
        || (agent.state == Agent::Starting
            && (agent.launches == 0
                || agent
                    .launch_id
                    .as_deref()
                    .is_none_or(|id| id.trim().is_empty())))
    {
        return Err(illegal(key, "not an outstanding continuation", event));
    }
    let mut carried = agent.clone();
    carried.updated_at = at;
    // A pending continuation needs a fresh decision in this boot. A launch
    // that was in flight must settle against its original id first.
    if matches!(agent.state, Agent::Pending | Agent::Starting) {
        carried.after = Some(RestartAfterWire::Hold);
        if record.repeated {
            carried.resume_requested = false;
        }
    }
    record.agents.insert(key.into(), carried);
    Ok(())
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
        record
            .agents
            .insert(key.clone(), new_agent(verdict.reason, at));
    }
    let mut from =
        vec![Agent::Listed, Agent::Pausing, Agent::Paused, Agent::Pending];
    if state != Agent::Pending {
        from.extend([Agent::Held, Agent::NeedsYou]);
    }
    let repeated = record.repeated;
    let restart_id = record.restart_id.clone();
    let agent = change(record, &key, event, &from, at)?;
    if agent.state == Agent::NeedsYou
        && agent.launches > 0
        && agent.hold.is_some()
    {
        return Err(illegal(&key, "launch unclear", event));
    }
    if agent.pause_restart_id.is_some() && verdict.needs_pause {
        return Err(illegal(&key, "pause incomplete", event));
    }
    // A verdict computed before the failed-save checkpoint must not grant
    // automatic consent against the checkpoint, even with a newer save.
    let was_unsaved = agent.hold.as_ref().is_some_and(|h| !h.work_saved);
    if let Some(hold) = &verdict.hold {
        let current = agent.hold.as_ref();
        if !hold.valid_for(&key)
            || verdict.needs_pause
            || verdict.how != Some(RestartHowWire::Continue)
            || !matches!(
                verdict.verdict,
                RestartAfterWire::Continue | RestartAfterWire::Hold
            )
            || !hold.follows(agent, &restart_id)
        {
            return Err(illegal(&key, "stale hold", event));
        }
        if current != Some(hold) {
            agent.continue_agreed = false;
            agent.resume_requested = false;
        }
        agent.hold = Some(hold.clone());
    } else if agent.hold.is_some()
        && matches!(state, Agent::Pending | Agent::Held)
    {
        return Err(illegal(&key, "missing hold", event));
    }
    if verdict.verdict == RestartAfterWire::Continue {
        let Some(hold) = &verdict.hold else {
            return Err(illegal(&key, "needs custody", event));
        };
        let automatic =
            !repeated && !was_unsaved && hold.work_saved && !hold.finishing;
        let authorized = match verdict.consent {
            Some(RestartConsentWire::Explicit) => agent.resume_requested,
            Some(RestartConsentWire::Planned) => {
                automatic && agent.continue_agreed
            }
            Some(RestartConsentWire::UnplannedSetting) => automatic,
            None => false,
        };
        if !authorized {
            return Err(illegal(&key, "missing consent", event));
        }
    }
    if state != Agent::Pending {
        agent.resume_requested = false;
    }
    agent.pause_restart_id = None;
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
