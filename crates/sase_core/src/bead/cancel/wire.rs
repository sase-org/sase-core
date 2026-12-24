//! Bead facts, agent facts and verdicts for the cancel rule.

use serde::{Deserialize, Serialize};

use crate::bead::events::BeadEventOriginWire;
use crate::bead::wire::BeadResolutionWire;

pub const BEAD_CANCEL_WIRE_SCHEMA_VERSION: u32 = 1;

/// One bead's place in the tree and the close now in force on it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadCancelBeadWire {
    pub issue_id: String,
    #[serde(default)]
    pub parent_id: Option<String>,
    /// Absent while the bead is not closed.
    #[serde(default)]
    pub close: Option<BeadCancelCloseWire>,
}

/// The event that put a bead in its current closed state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadCancelCloseWire {
    pub event_id: String,
    #[serde(default)]
    pub resolution: Option<BeadResolutionWire>,
    /// The recorded origin. Never inferred: an old event without one is not
    /// proof that a person closed the bead.
    #[serde(default)]
    pub origin: Option<BeadEventOriginWire>,
    #[serde(default)]
    pub keep_agents: bool,
}

/// How one agent turn was launched and where it stands.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadCancelAgentWire {
    /// The caller's exact identity for this turn, normally its artifacts
    /// directory. Agent names are reused, so the rule never sees one.
    pub key: String,
    /// `agent_meta.launch_bead_id`: the bead this turn was launched for.
    #[serde(default)]
    pub launch_bead_id: Option<String>,
    /// `agent_meta.launch_bead_close_event`, from
    /// [`super::bead_launch_close_events`].
    #[serde(default)]
    pub launch_bead_close_event: Option<String>,
    /// `agent_meta.bead_id`. Read only when there is no launch bead.
    #[serde(default)]
    pub bead_id: Option<String>,
    /// `agent_meta.epic_bead_id`. Read only when there is no launch bead.
    #[serde(default)]
    pub epic_bead_id: Option<String>,
    #[serde(default)]
    pub agent_clan: Option<String>,
    #[serde(default)]
    pub agent_clan_generation: Option<String>,
    #[serde(default)]
    pub hijacked: bool,
    /// The turn already ended, so there is nothing to stop.
    #[serde(default)]
    pub settled: bool,
    /// Runner lifecycle phase, as in the hijack eligibility facts.
    #[serde(default)]
    pub turn_phase: Option<String>,
    /// Finalizer phase, as in the hijack eligibility facts.
    #[serde(default)]
    pub finalizer_phase: Option<String>,
}

/// Everything the rule looks at.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadCancelRequestWire {
    /// Beads with every ancestor, as [`super::bead_cancel_facts`] returns.
    #[serde(default)]
    pub beads: Vec<BeadCancelBeadWire>,
    /// Turns to judge. Turns launched before launch beads were recorded are
    /// matched through their clan, so pass such a clan's settled members too.
    #[serde(default)]
    pub agents: Vec<BeadCancelAgentWire>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadCancelVerdictKindWire {
    /// Stop this turn now.
    Stop,
    /// The cancel covers this turn, but the host is finishing its work.
    LetFinish,
    /// The turn's bead is canceled, but `reason` exempts the turn.
    LeaveAlone,
    /// No canceled bead stands above this turn.
    NotCovered,
}

/// Why a turn on a canceled bead is left alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadCancelLeaveReasonWire {
    Hijacked,
    /// The turn already ended.
    Settled,
    /// The person who canceled the bead chose to keep its agents.
    KeepAgents,
    /// The cancel was already in force when the turn was launched.
    LaunchedAfterCancel,
    /// An agent, the host or an unknown writer canceled the bead.
    NotCanceledByPerson,
}

/// The rule's answer for one agent turn.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadCancelVerdictWire {
    pub key: String,
    pub verdict: BeadCancelVerdictKindWire,
    /// Set exactly when `verdict` is `leave_alone`.
    pub reason: Option<BeadCancelLeaveReasonWire>,
    /// The bead the turn works for, when one is known.
    pub bead_id: Option<String>,
    /// The canceled bead behind the verdict: `bead_id` or an ancestor.
    pub canceled_bead_id: Option<String>,
    /// The close event of `canceled_bead_id`.
    pub close_event_id: Option<String>,
}
