//! The durable account of one restart of this machine.
//!
//! ```text
//! preparing -> pausing -> rebooting -> recovering -> settled
//!      \          |          /             \-> superseded
//!       `-> canceling -> canceled
//! ```
//!
//! `recovering` is entered only by [`super::machine_restart_boot`], from any
//! state left of it, because the machine can go down at any time. Every other
//! change goes through [`super::machine_restart_advance`]. The host saves the
//! record before it acts on it.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::after::{RestartAfterWire, RestartHowWire};
use super::before::RestartBeforeWire;
use super::error::MachineRestartError;
use super::hold::RestartHoldWire;
use super::reason::RestartReasonWire;

/// Version of the saved record and of every request in this module.
pub const MACHINE_RESTART_WIRE_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartKindWire {
    /// `sase reboot`: the user saw the preview and agreed.
    Planned,
    /// A plain reboot, a crash or a power cut.
    Unplanned,
}

/// Where the whole restart stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartStateWire {
    /// Agreed. Nothing is paused yet.
    Preparing,
    Pausing,
    /// The reboot was ordered, or is about to be.
    Rebooting,
    /// The restart was called off and paused agents continue in place.
    Canceling,
    Canceled,
    /// The machine is back and agents are returning.
    Recovering,
    /// Every agent is back, on hold, listed for the user or left alone.
    Settled,
    /// The machine restarted again first, and a newer record took over.
    Superseded,
}

impl RestartStateWire {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "preparing",
            Self::Pausing => "pausing",
            Self::Rebooting => "rebooting",
            Self::Canceling => "canceling",
            Self::Canceled => "canceled",
            Self::Recovering => "recovering",
            Self::Settled => "settled",
            Self::Superseded => "superseded",
        }
    }

    /// Whether this restart still holds the machine's one active slot.
    pub fn is_active(self) -> bool {
        self.is_before_boot() || self == Self::Recovering
    }

    /// Whether the machine has not come back since this restart began.
    pub(super) fn is_before_boot(self) -> bool {
        matches!(
            self,
            Self::Preparing | Self::Pausing | Self::Rebooting | Self::Canceling
        )
    }
}

/// Where one agent stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartAgentStateWire {
    /// In the preview, and untouched.
    Listed,
    /// Its pause was requested and is not confirmed.
    Pausing,
    Paused,
    /// It will come back. No launch is under way.
    Pending,
    /// Written before its launch, so an interrupted run looks for `launch_id`
    /// before it tries again.
    Starting,
    Back,
    /// On hold until the user continues it.
    Held,
    NeedsYou,
    /// It stays stopped, or the restart did not touch it.
    LeftAlone,
}

impl RestartAgentStateWire {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Listed => "listed",
            Self::Pausing => "pausing",
            Self::Paused => "paused",
            Self::Pending => "pending",
            Self::Starting => "starting",
            Self::Back => "back",
            Self::Held => "held",
            Self::NeedsYou => "needs_you",
            Self::LeftAlone => "left_alone",
        }
    }
}

/// One agent's part of the record.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RestartAgentRecordWire {
    /// For display. The record's map key is the identity.
    #[serde(default)]
    pub name: Option<String>,
    pub state: RestartAgentStateWire,
    /// What the preview promised.
    #[serde(default)]
    pub before: Option<RestartBeforeWire>,
    /// What the rule decided once the machine was back.
    #[serde(default)]
    pub after: Option<RestartAfterWire>,
    /// How the agent comes back.
    #[serde(default)]
    pub how: Option<RestartHowWire>,
    /// The reason of the newest verdict.
    pub reason: RestartReasonWire,
    #[serde(default)]
    pub text: String,
    /// What went wrong or what it waits for, such as the network.
    #[serde(default)]
    pub note: Option<String>,
    /// The newest launch. Kept after the launch settles.
    #[serde(default)]
    pub launch_id: Option<String>,
    #[serde(default)]
    pub launches: u32,
    /// The original restart while custody is being transferred across boots.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_restart_id: Option<String>,
    /// Absent on legacy rows and until the ledger confirms custody.
    #[serde(default)]
    pub hold: Option<RestartHoldWire>,
    /// Earned only by agent_paused during the particular planned restart.
    #[serde(default)]
    pub continue_agreed: bool,
    /// Earned only by agent_resumed, retained while that request is deferred.
    #[serde(default)]
    pub resume_requested: bool,
    pub updated_at: f64,
}

/// One restart. Times are Unix seconds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RestartRecordWire {
    pub schema_version: u32,
    pub restart_id: String,
    #[serde(default)]
    pub host: String,
    pub kind: RestartKindWire,
    pub state: RestartStateWire,
    /// Goes up with every change, for compare-and-swap writes.
    pub revision: u64,
    /// The boot that this restart ends.
    #[serde(default)]
    pub ended_boot_id: Option<String>,
    /// The boot that recovers. Absent until the machine is back.
    #[serde(default)]
    pub boot_id: Option<String>,
    /// The machine went down again within
    /// [`super::REPEATED_RESTART_SECONDS`] of a recovery.
    #[serde(default)]
    pub repeated: bool,
    pub created_at: f64,
    pub updated_at: f64,
    /// When the machine came back.
    #[serde(default)]
    pub booted_at: Option<f64>,
    /// The newest moment when a recovery began or launched an agent. A new
    /// record takes it over from the one before.
    #[serde(default)]
    pub last_recovery_at: Option<f64>,
    /// When it was canceled, settled or superseded.
    #[serde(default)]
    pub ended_at: Option<f64>,
    #[serde(default)]
    pub superseded_by: Option<String>,
    /// Why it was canceled.
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub agents: BTreeMap<String, RestartAgentRecordWire>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartBeginRequestWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub restart_id: String,
    #[serde(default)]
    pub host: String,
    /// The boot that is running now.
    pub boot_id: String,
    pub at: f64,
    /// This machine's newest record, active or not.
    #[serde(default)]
    pub previous: Option<RestartRecordWire>,
}

/// Open the record of a planned restart.
///
/// Refused while another restart is active on this machine.
pub fn machine_restart_begin(
    request: &RestartBeginRequestWire,
) -> Result<RestartRecordWire, MachineRestartError> {
    check_schema(request.schema_version)?;
    let boot_id = required(&request.boot_id, "boot_id")?;
    let mut record = new_record(
        &request.restart_id,
        &request.host,
        RestartKindWire::Planned,
        RestartStateWire::Preparing,
        request.at,
    )?;
    record.ended_boot_id = Some(boot_id);
    if let Some(previous) = &request.previous {
        check_schema(previous.schema_version)?;
        if previous.state.is_active() {
            return Err(MachineRestartError::AlreadyActive {
                restart_id: previous.restart_id.clone(),
                state: previous.state.as_str().to_string(),
            });
        }
        record.last_recovery_at = previous.last_recovery_at;
    }
    Ok(record)
}

/// Whether `record` still holds this machine's one active restart.
pub fn machine_restart_is_active(
    record: &RestartRecordWire,
) -> Result<bool, MachineRestartError> {
    check_schema(record.schema_version)?;
    Ok(record.state.is_active())
}

/// The agents that `record` still owes a return or an answer, by key.
///
/// The host asks this about a record that it replaces, and keeps these agents
/// until the new record decides about them.
pub fn machine_restart_outstanding(
    record: &RestartRecordWire,
) -> Result<Vec<String>, MachineRestartError> {
    use RestartAgentStateWire as Agent;

    check_schema(record.schema_version)?;
    let outstanding = |state| match state {
        Agent::Back | Agent::LeftAlone => false,
        // A canceled restart never touched it, so it kept running.
        Agent::Listed => record.state != RestartStateWire::Canceled,
        Agent::Pausing
        | Agent::Paused
        | Agent::Pending
        | Agent::Starting
        | Agent::Held
        | Agent::NeedsYou => true,
    };
    Ok(record
        .agents
        .iter()
        .filter(|(_, agent)| outstanding(agent.state))
        .map(|(key, _)| key.clone())
        .collect())
}

pub(super) fn new_record(
    restart_id: &str,
    host: &str,
    kind: RestartKindWire,
    state: RestartStateWire,
    at: f64,
) -> Result<RestartRecordWire, MachineRestartError> {
    let at = usable_time(at, "at")?;
    Ok(RestartRecordWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        restart_id: required(restart_id, "restart_id")?,
        host: host.trim().to_string(),
        kind,
        state,
        revision: 1,
        ended_boot_id: None,
        boot_id: None,
        repeated: false,
        created_at: at,
        updated_at: at,
        booted_at: None,
        last_recovery_at: None,
        ended_at: None,
        superseded_by: None,
        note: None,
        agents: BTreeMap::new(),
    })
}

impl RestartRecordWire {
    pub(super) fn touch(&mut self, at: f64) -> Result<(), MachineRestartError> {
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or(MachineRestartError::RevisionOverflow)?;
        self.updated_at = at;
        Ok(())
    }
}

pub(super) fn default_schema_version() -> u32 {
    MACHINE_RESTART_WIRE_SCHEMA_VERSION
}

pub(super) fn check_schema(found: u32) -> Result<(), MachineRestartError> {
    if found == MACHINE_RESTART_WIRE_SCHEMA_VERSION {
        return Ok(());
    }
    Err(MachineRestartError::UnsupportedSchema {
        found,
        expected: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
    })
}

pub(super) fn required(
    value: &str,
    field: &'static str,
) -> Result<String, MachineRestartError> {
    let value = value.trim();
    if value.is_empty() {
        return Err(MachineRestartError::MissingField(field));
    }
    Ok(value.to_string())
}

pub(super) fn usable_time(
    value: f64,
    field: &'static str,
) -> Result<f64, MachineRestartError> {
    if value.is_finite() && value > 0.0 {
        return Ok(value);
    }
    Err(MachineRestartError::InvalidTime(field))
}
