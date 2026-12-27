//! Who put a hijacked turn on hold: a person, or a restart of the machine.
//!
//! A reboot hold can continue by itself and a personal hijack never does, so
//! every reader asks [`agent_hijack_provenance`] instead of comparing the
//! recorded words. A record that contradicts itself, or that a newer SASE
//! wrote, is `uncertain` and belongs to neither kind.

use serde::{Deserialize, Serialize};

use super::eligibility::turn_is_finishing;

pub const HIJACK_ORIGIN_PERSON: &str = "person";
pub const HIJACK_ORIGIN_REBOOT: &str = "reboot";
/// Only a verdict of [`agent_hijack_provenance`], never a recorded origin.
pub const HIJACK_ORIGIN_UNCERTAIN: &str = "uncertain";

pub const HIJACK_SAVE_VERIFIED: &str = "verified";
pub const HIJACK_SAVE_FAILED: &str = "failed";

/// The recorded origin. Records from before this field were all personal.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "Option<String>", into = "String")]
pub enum AgentHijackOriginWire {
    #[default]
    Person,
    Reboot,
    /// Kept as it was written, so that rewriting the record loses nothing.
    Other(String),
}

impl AgentHijackOriginWire {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Person => HIJACK_ORIGIN_PERSON,
            Self::Reboot => HIJACK_ORIGIN_REBOOT,
            Self::Other(origin) => origin,
        }
    }
}

impl From<Option<String>> for AgentHijackOriginWire {
    fn from(value: Option<String>) -> Self {
        match value {
            None => Self::Person,
            Some(origin) if origin == HIJACK_ORIGIN_PERSON => Self::Person,
            Some(origin) if origin == HIJACK_ORIGIN_REBOOT => Self::Reboot,
            Some(origin) => Self::Other(origin),
        }
    }
}

impl From<AgentHijackOriginWire> for String {
    fn from(value: AgentHijackOriginWire) -> Self {
        value.as_str().to_owned()
    }
}

/// The turn that a restart interrupted, as it was before anything stopped it.
///
/// Stopping a turn rewrites its metadata, so the phases are only evidence if
/// they were read first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentHijackInterruptedTurnWire {
    /// The artifacts directory of the turn that was running.
    #[serde(default)]
    pub turn_dir: String,
    /// The turn that the runner was launched for, which can be an earlier one.
    #[serde(default)]
    pub artifacts_dir: String,
    #[serde(default)]
    pub pid: Option<i64>,
    /// The process that was cut off, as `boot_id:start_ticks`.
    #[serde(default)]
    pub process_identity: Option<String>,
    /// The workspace claim, as its row in the project file.
    #[serde(default)]
    pub claim: Option<String>,
    /// Runner lifecycle phase, as in the eligibility facts.
    #[serde(default)]
    pub turn_phase: Option<String>,
    /// Finalizer phase, as in the eligibility facts. Absent is normal.
    #[serde(default)]
    pub finalizer_phase: Option<String>,
}

impl AgentHijackInterruptedTurnWire {
    /// Whether the host was finishing the turn's work, such as a commit.
    pub fn was_finishing(&self) -> bool {
        turn_is_finishing(
            self.turn_phase.as_deref(),
            self.finalizer_phase.as_deref(),
        )
    }
}

/// Whose hold it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentHijackProvenanceWire {
    /// `person`, `reboot` or `uncertain`.
    pub held_by: String,
    /// Set exactly when `held_by` is `reboot`.
    #[serde(default)]
    pub restart_id: Option<String>,
    /// Set exactly when `held_by` is `uncertain`.
    #[serde(default)]
    pub problem: Option<String>,
}

/// Decide whose hold this is from a ledger record, a done marker or a list row.
///
/// An absent origin is personal. Only a `reboot` verdict may lead to anything
/// automatic.
pub fn agent_hijack_provenance(
    origin: Option<&str>,
    restart_id: Option<&str>,
) -> AgentHijackProvenanceWire {
    let restart_id = restart_id.map(str::trim).filter(|id| !id.is_empty());
    let uncertain = |problem: String| AgentHijackProvenanceWire {
        held_by: HIJACK_ORIGIN_UNCERTAIN.to_owned(),
        restart_id: None,
        problem: Some(problem),
    };
    match (origin.unwrap_or(HIJACK_ORIGIN_PERSON), restart_id) {
        (HIJACK_ORIGIN_PERSON, None) => AgentHijackProvenanceWire {
            held_by: HIJACK_ORIGIN_PERSON.to_owned(),
            restart_id: None,
            problem: None,
        },
        (HIJACK_ORIGIN_REBOOT, Some(id)) => AgentHijackProvenanceWire {
            held_by: HIJACK_ORIGIN_REBOOT.to_owned(),
            restart_id: Some(id.to_owned()),
            problem: None,
        },
        (HIJACK_ORIGIN_PERSON, Some(id)) => {
            uncertain(format!("a personal hijack names the restart {id:?}"))
        }
        (HIJACK_ORIGIN_REBOOT, None) => {
            uncertain("a reboot hold does not name its restart".to_owned())
        }
        (other, _) => {
            uncertain(format!("the hijack origin {other:?} is unknown"))
        }
    }
}
