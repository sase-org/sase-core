//! Join a saved restart row to the hijack ledger. A session, a name or a
//! "continue" verdict from the initial scan is never authority to dispatch.

use serde::{Deserialize, Serialize};

use super::record::check_schema;
use super::{
    machine_restart_after, MachineRestartError, RestartAfterRequestWire,
    RestartAfterVerdictWire, RestartAfterWire, RestartAgentFactsWire,
    RestartAgentRecordWire, RestartAgentStateWire as Agent, RestartHowWire,
    RestartPauseWire, RestartReasonWire, RestartRecordWire, RestartStateWire,
    RestartWorkWire,
};
use crate::agent_hijack::{
    agent_hijack_provenance, AgentHijackInterruptedTurnWire,
    AgentHijackRecordWire, RebootTurnWire, AGENT_HIJACK_WIRE_SCHEMA_VERSION,
    HIJACK_HELD, HIJACK_SAVE_FAILED, HIJACK_SAVE_VERIFIED,
};

/// Durable proof of custody, small enough to keep after the original restart
/// has fallen out of history. A new ledger revision invalidates a stale request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartHoldWire {
    pub restart_id: String,
    pub hijack_id: String,
    pub revision: u64,
    pub turn_dir: String,
    pub project_file: String,
    pub work_saved: bool,
    pub finishing: bool,
}

impl RestartHoldWire {
    pub(super) fn valid_for(&self, key: &str) -> bool {
        self.turn_dir == key
            && !key.trim().is_empty()
            && !self.restart_id.trim().is_empty()
            && !self.hijack_id.trim().is_empty()
            && !self.project_file.trim().is_empty()
            && self.revision > 0
    }

    /// The first proof belongs to the restart that began the transfer.
    /// Later observations may move the ledger forward, never sideways.
    pub(super) fn follows(
        &self,
        row: &RestartAgentRecordWire,
        restart_id: &str,
    ) -> bool {
        match &row.hold {
            Some(old) => {
                old == self
                    || (old.same_hold(self) && self.revision > old.revision)
            }
            None => {
                row.state == Agent::Pausing
                    && self.restart_id
                        == row.pause_restart_id.as_deref().unwrap_or(restart_id)
            }
        }
    }

    fn same_hold(&self, other: &Self) -> bool {
        self.restart_id == other.restart_id
            && self.hijack_id == other.hijack_id
            && self.turn_dir == other.turn_dir
            && self.project_file == other.project_file
    }

    pub(super) fn matches_ledger(
        &self,
        record: &AgentHijackRecordWire,
    ) -> bool {
        let origin = agent_hijack_provenance(
            Some(record.origin.as_str()),
            record.restart_id.as_deref(),
        );
        record.schema_version == AGENT_HIJACK_WIRE_SCHEMA_VERSION
            && origin.restart_id.as_ref() == Some(&self.restart_id)
            && record.hijack_id == self.hijack_id
            && record.revision >= self.revision
            && record.project_file.as_ref() == Some(&self.project_file)
            && record.artifacts_dir == self.turn_dir
            && record
                .interrupted_turn
                .as_ref()
                .is_some_and(|turn| turn.turn_dir == self.turn_dir)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartConsentWire {
    Planned,
    Explicit,
    UnplannedSetting,
}

/// The claim is read under its lock. It must still be the saved row, with
/// only the pin allowed to differ. The agent facts include fresh stop, result
/// and bead checks, even for an explicit resume.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartHoldRequestWire {
    pub turn: RebootTurnWire,
    pub agent: RestartAgentFactsWire,
    pub hijack: AgentHijackRecordWire,
    pub pinned_claim: String,
    #[serde(default)]
    pub recovery_off: bool,
    #[serde(default)]
    pub continue_after_unplanned: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartHoldReasonWire {
    Unlisted,
    Superseded,
    LaunchUnclear,
    NotHeld,
    CustodyMismatch,
    StaleHold,
    TurnMismatch,
    Held,
    NotReady,
    #[serde(untagged)]
    Agent(RestartReasonWire),
}

use RestartHoldReasonWire as Reason;

/// Only eligible rows may be offered by either named or bulk resume. The
/// verdict, when present, goes into agent_decided. agent_paused uses its hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartHoldDecisionWire {
    pub eligible: bool,
    pub reason: Reason,
    pub text: String,
    pub continue_agreed: bool,
    pub resume_requested: bool,
    pub verdict: Option<RestartAfterVerdictWire>,
}

fn refused(reason: Reason, text: &str) -> RestartHoldDecisionWire {
    RestartHoldDecisionWire {
        eligible: false,
        reason,
        text: text.into(),
        continue_agreed: false,
        resume_requested: false,
        verdict: None,
    }
}

fn observe(
    request: &RestartHoldRequestWire,
) -> Option<(RestartHoldWire, &AgentHijackInterruptedTurnWire)> {
    let turn = &request.turn;
    let ledger = &request.hijack;
    let saved = ledger.interrupted_turn.as_ref()?;
    let claim = turn.numbered_claim()?;
    let original = turn.claim.trim();
    let pinned = if claim.pinned {
        original.to_owned()
    } else {
        format!("{original} | PINNED")
    };
    if !turn.matches(saved)
        || turn.boot().is_none()
        || request.pinned_claim.trim() != pinned
        || ledger.workspace_num != Some(i64::from(claim.workspace_num))
        || ledger.expected_claim_owner_pid != Some(turn.pid)
        || saved
            .turn_phase
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
    {
        return None;
    }
    let save = ledger.save_result.as_ref()?;
    let problem = save.reason.as_deref().is_some_and(|s| !s.trim().is_empty());
    let work_saved = match (save.state.as_str(), problem) {
        (HIJACK_SAVE_VERIFIED, false) => true,
        (HIJACK_SAVE_FAILED, true) => false,
        _ => return None,
    };
    let hold = RestartHoldWire {
        restart_id: ledger.restart_id.clone()?,
        hijack_id: ledger.hijack_id.clone(),
        revision: ledger.revision,
        turn_dir: turn.turn_dir.clone(),
        project_file: turn.project_file.clone(),
        work_saved,
        finishing: saved.was_finishing(),
    };
    (hold.valid_for(&request.agent.key) && hold.matches_ledger(ledger))
        .then_some((hold, saved))
}

/// Check custody before the order, including the original boot and the
/// transfer that was actually requested. Recovery may also see older holds.
pub(super) fn planned_hold(
    record: &RestartRecordWire,
    request: &RestartHoldRequestWire,
) -> Result<Option<RestartHoldWire>, MachineRestartError> {
    let Some(row) = record.agents.get(&request.agent.key) else {
        return Ok(None);
    };
    let transferring = match row.state {
        Agent::Pausing => {
            row.pause_restart_id.as_ref() == Some(&record.restart_id)
                && row.hold.is_none()
        }
        Agent::Paused => row.hold.is_some(),
        _ => false,
    };
    if !transferring
        || record.kind != super::RestartKindWire::Planned
        || row.before != Some(super::RestartBeforeWire::Pause)
        || request.turn.boot() != record.ended_boot_id.as_deref()
    {
        return Ok(None);
    }
    let verdict = machine_restart_hold(record, request)?.verdict;
    Ok(verdict
        .and_then(|v| v.hold)
        .filter(|hold| hold.restart_id == record.restart_id && !hold.finishing))
}

pub fn machine_restart_hold(
    record: &RestartRecordWire,
    request: &RestartHoldRequestWire,
) -> Result<RestartHoldDecisionWire, MachineRestartError> {
    check_schema(record.schema_version)?;
    let mut agent = request.agent.clone();
    let Some(row) = record.agents.get(&agent.key) else {
        return Ok(refused(
            Reason::Unlisted,
            "the restart does not know this turn",
        ));
    };
    if record.state == RestartStateWire::Superseded
        || record.superseded_by.is_some()
    {
        return Ok(refused(
            Reason::Superseded,
            "a later restart owns this turn",
        ));
    }
    if row.state == Agent::NeedsYou && row.launches > 0 {
        return Ok(refused(
            Reason::LaunchUnclear,
            "check whether the successor started",
        ));
    }
    if !matches!(
        row.state,
        Agent::Pausing | Agent::Paused | Agent::Held | Agent::Pending
    ) || row.how.is_some_and(|how| how != RestartHowWire::Continue)
        || request.hijack.state != HIJACK_HELD
    {
        return Ok(refused(
            Reason::NotHeld,
            "this turn is not awaiting continuation",
        ));
    }
    let Some((hold, saved)) = observe(request) else {
        return Ok(refused(
            Reason::CustodyMismatch,
            "cannot verify the saved turn, hold and claim",
        ));
    };
    if !hold.follows(row, &record.restart_id) {
        return Ok(refused(
            Reason::StaleHold,
            "the hold does not match the recorded pause",
        ));
    }
    if agent.work != RestartWorkWire::Agent
        || agent.pause != RestartPauseWire::Restart
        || agent.started != Some(true)
        || agent.own_workspace != Some(true)
        || agent.boot_id.as_deref() != request.turn.boot()
    {
        return Ok(refused(
            Reason::TurnMismatch,
            "the current turn does not match the pause",
        ));
    }

    // Neither a pending launch nor the preview is a person's consent.
    let agreed = row.continue_agreed && row.hold.as_ref() == Some(&hold);
    let explicit = row.resume_requested
        && row.state == Agent::Pending
        && row.hold.as_ref() == Some(&hold);
    agent.turn_phase.clone_from(&saved.turn_phase);
    agent.finalizer_phase.clone_from(&saved.finalizer_phase);
    agent.continue_agreed = Some(agreed);
    agent.work_saved = Some(hold.work_saved);
    // A later successful readback cannot turn an unsaved exception into
    // permission to start, even when unplanned recovery is enabled.
    agent.left_to_user |= row.state == Agent::Held
        || (hold.work_saved
            && row.hold.as_ref().is_some_and(|h| !h.work_saved));
    let current_boot = record
        .boot_id
        .as_ref()
        .or(record.ended_boot_id.as_ref())
        .ok_or(MachineRestartError::MissingField("boot_id"))?;
    let mut verdict = machine_restart_after(&RestartAfterRequestWire {
        schema_version: record.schema_version,
        current_boot_id: current_boot.clone(),
        ended_boot_ids: vec![],
        repeated: record.repeated,
        recovery_off: request.recovery_off,
        continue_after_unplanned: request.continue_after_unplanned,
        agents: vec![agent],
    })?
    .remove(0);
    let safe = verdict.how == Some(RestartHowWire::Continue);
    if safe {
        if explicit {
            // Only this hold. Even a finishing or unsaved turn can be
            // continued by hand. Preserve the warning in reason and text.
            verdict.verdict = RestartAfterWire::Continue;
            verdict.consent = Some(RestartConsentWire::Explicit);
        } else if verdict.verdict == RestartAfterWire::Continue {
            verdict.consent = Some(if agreed {
                RestartConsentWire::Planned
            } else {
                RestartConsentWire::UnplannedSetting
            });
        }
        verdict.hold = Some(hold);
    }
    let eligible = safe
        && row.state == Agent::Held
        && row.hold == verdict.hold
        && row.how == Some(RestartHowWire::Continue)
        && matches!(
            record.state,
            RestartStateWire::Settled
                | RestartStateWire::Canceled
                | RestartStateWire::Recovering
                | RestartStateWire::Canceling
        );
    Ok(RestartHoldDecisionWire {
        eligible,
        reason: if !safe {
            Reason::Agent(verdict.reason)
        } else if eligible {
            Reason::Held
        } else {
            Reason::NotReady
        },
        text: verdict.text.clone(),
        continue_agreed: agreed,
        resume_requested: explicit,
        verdict: Some(verdict),
    })
}
