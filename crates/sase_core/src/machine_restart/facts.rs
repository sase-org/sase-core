//! What the host knows about one agent, and which facts it could not read.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::agent_hijack::turn_is_finishing;

/// What kind of work an agent holds.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum RestartWorkWire {
    /// A model turn: waiting, queued, working or finishing.
    Agent,
    /// A watched command.
    Command,
    /// A watched plain `sleep`. It keeps its own deadline across a restart.
    Sleep,
    /// An approval or a question. No process is running.
    Question,
    #[default]
    Unknown,
}

/// The host's verdict on the process that owns the work.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum RestartLivenessWire {
    Alive,
    Dead,
    #[default]
    Unknown,
}

/// Who holds the agent on pause, if anyone does.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum RestartPauseWire {
    NotPaused,
    /// A person hijacked it. That is a stop, and only that person ends it.
    Person,
    /// A restart paused it, whichever restart that was.
    Restart,
    #[default]
    Unknown,
}

/// One agent turn or watched command.
///
/// `None` and `unknown` mean that the host could not read the fact. The rules
/// ask only for the facts that matter to the agent at hand, so a host may
/// leave the others out.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartAgentFactsWire {
    /// The caller's exact identity for this turn, normally its artifacts
    /// directory. Names are reused, so the rules never see one.
    pub key: String,
    #[serde(default)]
    pub work: RestartWorkWire,
    /// The agent belongs to another machine.
    #[serde(default)]
    pub remote: Option<bool>,
    #[serde(default)]
    pub liveness: RestartLivenessWire,
    /// The turn ended by itself or its result was saved. A pause does not
    /// count, even though it writes a done marker.
    #[serde(default)]
    pub finished: Option<bool>,
    /// The boot in which its process ran.
    #[serde(default)]
    pub boot_id: Option<String>,
    /// Someone asked for it to stop. A recorded exit without a request is not
    /// a stop, and neither is the request that a pause writes for itself.
    #[serde(default)]
    pub stop_requested: Option<bool>,
    /// A person's cancel of its bead covers it. See
    /// [`crate::bead::cancel::bead_cancel_verdicts`].
    #[serde(default)]
    pub bead_canceled: Option<bool>,
    #[serde(default)]
    pub pause: RestartPauseWire,
    /// An earlier restart put it on hold or listed it for the user, and nobody
    /// continued it since. The host knows this from its own records.
    #[serde(default)]
    pub left_to_user: bool,
    /// For a restart's pause: the user agreed in `sase reboot` that this agent
    /// continues by itself.
    #[serde(default)]
    pub continue_agreed: Option<bool>,
    /// For a restart's pause: its snapshot was read back and matched.
    #[serde(default)]
    pub work_saved: Option<bool>,
    /// The turn reached its model.
    #[serde(default)]
    pub started: Option<bool>,
    /// SASE saved what it needs to start this agent again in place.
    #[serde(default)]
    pub start_saved: Option<bool>,
    /// The agent has a workspace of its own.
    #[serde(default)]
    pub own_workspace: Option<bool>,
    /// Runner lifecycle phase, as in the hijack eligibility facts.
    #[serde(default)]
    pub turn_phase: Option<String>,
    /// Finalizer phase, as in the hijack eligibility facts. Absent is normal.
    #[serde(default)]
    pub finalizer_phase: Option<String>,
    /// The watched command has a follow-up agent.
    #[serde(default)]
    pub follow_up: Option<bool>,
    /// SASE commits by itself when the watched command passes.
    #[serde(default)]
    pub commits_on_success: Option<bool>,
}

/// A fact that a rule needed and the host could not read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartFactWire {
    Work,
    Remote,
    Liveness,
    Finished,
    BootId,
    StopRequested,
    BeadCanceled,
    Pause,
    ContinueAgreed,
    WorkSaved,
    Started,
    StartSaved,
    OwnWorkspace,
    TurnPhase,
    FollowUp,
    CommitsOnSuccess,
}

impl RestartAgentFactsWire {
    /// Whether the host was finishing this turn's work, such as a commit.
    pub(super) fn finishing(&self) -> Result<bool, RestartFactWire> {
        if turn_is_finishing(
            self.turn_phase.as_deref(),
            self.finalizer_phase.as_deref(),
        ) {
            return Ok(true);
        }
        text(&self.turn_phase)
            .map(|_| false)
            .ok_or(RestartFactWire::TurnPhase)
    }
}

/// A fact, or the name of the fact that could not be read.
pub(super) fn known(
    value: Option<bool>,
    fact: RestartFactWire,
) -> Result<bool, RestartFactWire> {
    value.ok_or(fact)
}

pub(super) fn text(value: &Option<String>) -> Option<&str> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// Keys that cannot be judged: blank, or sent more than once.
pub(super) fn ambiguous_keys(
    agents: &[RestartAgentFactsWire],
) -> BTreeSet<&str> {
    let mut seen = BTreeSet::from([""]);
    agents
        .iter()
        .map(|agent| agent.key.trim())
        .filter(|key| !seen.insert(key))
        .collect()
}
