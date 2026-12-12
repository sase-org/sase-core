//! Wire types for escalation incidents, episode keys, and strand
//! eligibility.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::capability_rung::{
    CapabilityFloorsWire, CapabilityModelFactsWire, EscalationTrigger,
};
use crate::stranded_work::StrandedWorkVerdictWire;

/// Wire schema version for escalation-incident request/result types.
pub const ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION: u32 = 1;

/// Return the escalation-incident wire schema version.
pub fn escalation_incident_wire_schema_version() -> u32 {
    ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION
}

/// Shared episode class for question, plan, and voluntary triggers.
pub const TRIGGER_CLASS_SESSION_BOUNDARY: &str = "session_boundary";
/// Episode class for stranded-work recoveries.
pub const TRIGGER_CLASS_STRAND: &str = "strand";

/// Skip: the verdict is not a stranded leaf.
pub const SKIP_NOT_STRANDED_LEAF: &str = "not_stranded_leaf";
/// Skip: never resurrect a stopped episode.
pub const SKIP_STOPPED: &str = "stopped";
/// Skip: last turn ended in a kill.
pub const SKIP_KILLED: &str = "killed";
/// Skip: last turn ended in a hijack.
pub const SKIP_HIJACKED: &str = "hijacked";
/// Skip: stranded cause is not in `strand_causes`.
pub const SKIP_CAUSE_NOT_CONFIGURED: &str = "cause_not_configured";
/// Skip: a live owner still holds the bead.
pub const SKIP_LIVE_OWNER: &str = "live_owner";
/// Skip: a live monitor still owns the bead.
pub const SKIP_MONITOR: &str = "monitor";
/// Skip: a live gate still owns the bead.
pub const SKIP_GATE: &str = "gate";
/// Skip: a staged handoff is still pending.
pub const SKIP_STAGED_HANDOFF: &str = "staged_handoff";
/// Skip: an auto-restart claim is in flight.
pub const SKIP_AUTO_RESTART: &str = "auto_restart";
/// Skip: recovery is already in flight.
pub const SKIP_RECOVERY_IN_FLIGHT: &str = "recovery_in_flight";
/// Skip: the last turn is pinned-exempt.
pub const SKIP_PINNED_EXEMPT: &str = "pinned_exempt";
/// Skip: last-turn rank is at or above the strand floor.
pub const SKIP_AT_OR_ABOVE_FLOOR: &str = "at_or_above_floor";
/// Skip: the episode started at or before the rollout cutoff.
pub const SKIP_BEFORE_ROLLOUT_CUTOFF: &str = "before_rollout_cutoff";
/// Skip: the settle grace has not passed.
pub const SKIP_SETTLE_GRACE: &str = "settle_grace";
/// Skip: this episode key already has an incident.
pub const SKIP_EPISODE_ALREADY_LEDGERED: &str = "episode_already_ledgered";
/// Skip: a strand episode is missing `stranded_since`.
pub const SKIP_MISSING_STRANDED_SINCE: &str = "missing_stranded_since";
/// Skip: a strand episode is missing `bead_id`.
pub const SKIP_MISSING_BEAD_ID: &str = "missing_bead_id";
/// Skip: the strand floor is disabled.
pub const SKIP_FLOOR_DISABLED: &str = "floor_disabled";

/// Durable incident states. Terminal states are `resolved`, `forwarded`,
/// `failed`, `cancelled`, and `fail_open`.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EscalationIncidentState {
    #[default]
    Reserved,
    Launched,
    Resolved,
    Forwarded,
    Failed,
    Cancelled,
    FailOpen,
}

impl EscalationIncidentState {
    /// Snake-case name for errors and tests.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Launched => "launched",
            Self::Resolved => "resolved",
            Self::Forwarded => "forwarded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::FailOpen => "fail_open",
        }
    }

    /// True for states that cannot advance except as a replay.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Resolved
                | Self::Forwarded
                | Self::Failed
                | Self::Cancelled
                | Self::FailOpen
        )
    }
}

/// Terminal outcome recorded on a finished incident. Absent while the
/// incident is `reserved` or `launched`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EscalationIncidentOutcome {
    Resolved,
    Forwarded,
    Failed,
    FailOpen,
    Cancelled,
}

impl EscalationIncidentOutcome {
    /// Snake-case name for errors and tests.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Resolved => "resolved",
            Self::Forwarded => "forwarded",
            Self::Failed => "failed",
            Self::FailOpen => "fail_open",
            Self::Cancelled => "cancelled",
        }
    }
}

/// Transition kinds. Replay of the same kind against a matching identity
/// is a no-op.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EscalationIncidentEventKind {
    Reserve,
    Launch,
    Resolve,
    Forward,
    Fail,
    Cancel,
    FailOpen,
}

impl EscalationIncidentEventKind {
    /// Snake-case name for errors and tests.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reserve => "reserve",
            Self::Launch => "launch",
            Self::Resolve => "resolve",
            Self::Forward => "forward",
            Self::Fail => "fail",
            Self::Cancel => "cancel",
            Self::FailOpen => "fail_open",
        }
    }
}

/// Episode class: questions and plans share one class per session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EscalationTriggerClass {
    SessionBoundary,
    Strand,
}

impl EscalationTriggerClass {
    /// Snake-case name for the class.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SessionBoundary => TRIGGER_CLASS_SESSION_BOUNDARY,
            Self::Strand => TRIGGER_CLASS_STRAND,
        }
    }
}

/// Episode key: `(session_id, trigger_class)` for question/plan/voluntary,
/// or `(project, bead_id, stranded_since)` for strands. Lineage-bearing
/// successors inherit the key, so renames and forks never reset it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum EscalationEpisodeKeyWire {
    SessionBoundary {
        session_id: String,
    },
    Strand {
        project: String,
        bead_id: String,
        stranded_since: f64,
    },
}

impl EscalationEpisodeKeyWire {
    /// True when both keys name the same episode.
    pub fn same_episode(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::SessionBoundary { session_id: left },
                Self::SessionBoundary { session_id: right },
            ) => left.trim() == right.trim(),
            (
                Self::Strand {
                    project: left_project,
                    bead_id: left_bead,
                    stranded_since: left_since,
                },
                Self::Strand {
                    project: right_project,
                    bead_id: right_bead,
                    stranded_since: right_since,
                },
            ) => {
                left_project.trim() == right_project.trim()
                    && left_bead.trim() == right_bead.trim()
                    && left_since.total_cmp(right_since).is_eq()
            }
            _ => false,
        }
    }
}

/// Stored boundary: questions JSON, or a plan path and tier.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationBoundaryPayloadWire {
    #[serde(default)]
    pub questions_json: Option<serde_json::Value>,
    #[serde(default)]
    pub plan_path: Option<String>,
    #[serde(default)]
    pub plan_tier: Option<String>,
    #[serde(default)]
    pub bead_id: Option<String>,
}

/// One durable escalation incident.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationIncidentWire {
    pub schema_version: u32,
    pub incident_id: String,
    pub trigger: EscalationTrigger,
    pub episode_key: EscalationEpisodeKeyWire,
    #[serde(default)]
    pub from_rung: Option<String>,
    #[serde(default)]
    pub to_rung: Option<String>,
    #[serde(default)]
    pub concrete: Option<String>,
    #[serde(default)]
    pub provider_switched: bool,
    #[serde(default)]
    pub policy_digest: String,
    #[serde(default)]
    pub predecessor: Option<String>,
    #[serde(default)]
    pub successor: Option<String>,
    #[serde(default)]
    pub payload: EscalationBoundaryPayloadWire,
    pub state: EscalationIncidentState,
    #[serde(default)]
    pub outcome: Option<EscalationIncidentOutcome>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub staged_identity: Option<String>,
    #[serde(default)]
    pub launch_identity: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub updated_at: Option<String>,
}

/// Event that advances an incident. Replay of a matching identity is a
/// no-op rather than a second writer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationIncidentEventWire {
    pub event: EscalationIncidentEventKind,
    #[serde(default)]
    pub at: Option<String>,
    #[serde(default)]
    pub incident_id: Option<String>,
    #[serde(default)]
    pub trigger: Option<EscalationTrigger>,
    #[serde(default)]
    pub episode_key: Option<EscalationEpisodeKeyWire>,
    #[serde(default)]
    pub from_rung: Option<String>,
    #[serde(default)]
    pub to_rung: Option<String>,
    #[serde(default)]
    pub concrete: Option<String>,
    #[serde(default)]
    pub provider_switched: bool,
    #[serde(default)]
    pub policy_digest: Option<String>,
    #[serde(default)]
    pub predecessor: Option<String>,
    #[serde(default)]
    pub successor: Option<String>,
    #[serde(default)]
    pub payload: Option<EscalationBoundaryPayloadWire>,
    #[serde(default)]
    pub staged_identity: Option<String>,
    #[serde(default)]
    pub launch_identity: Option<String>,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Result of a pure transition, including whether it was a replay no-op.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationIncidentTransitionWire {
    pub schema_version: u32,
    pub incident: EscalationIncidentWire,
    pub replayed: bool,
}

/// Binding request: optional current incident plus the event to apply.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationIncidentTransitionRequestWire {
    pub schema_version: u32,
    #[serde(default)]
    pub current: Option<EscalationIncidentWire>,
    pub event: EscalationIncidentEventWire,
}

/// Request to build an episode key from a trigger and identity fields.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationEpisodeKeyRequestWire {
    pub schema_version: u32,
    pub trigger: EscalationTrigger,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub bead_id: Option<String>,
    #[serde(default)]
    pub stranded_since: Option<f64>,
}

/// One ledgered incident used by the budget and eligibility checks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationLedgerEntryWire {
    pub incident_id: String,
    pub episode_key: EscalationEpisodeKeyWire,
    #[serde(default)]
    pub state: Option<EscalationIncidentState>,
}

/// Caller-supplied view of incidents already in the ledger.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationLedgerViewWire {
    #[serde(default)]
    pub incidents: Vec<EscalationLedgerEntryWire>,
}

/// Request for the one-incident-per-episode budget check.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationEpisodeBudgetRequestWire {
    pub schema_version: u32,
    pub episode_key: EscalationEpisodeKeyWire,
    #[serde(default)]
    pub ledger: EscalationLedgerViewWire,
}

/// Whether this episode key already has an incident.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationEpisodeBudgetWire {
    pub schema_version: u32,
    pub available: bool,
    #[serde(default)]
    pub existing_incident_id: Option<String>,
}

/// Occupancy and last-turn outcome flags for strand eligibility.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrandLastTurnFactsWire {
    #[serde(default)]
    pub model_facts: CapabilityModelFactsWire,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default)]
    pub killed: bool,
    #[serde(default)]
    pub hijacked: bool,
    #[serde(default)]
    pub recovery_in_flight: bool,
    #[serde(default)]
    pub auto_restart_claim: bool,
    #[serde(default)]
    pub staged_handoff: bool,
    #[serde(default)]
    pub live_monitor: bool,
    #[serde(default)]
    pub live_gate: bool,
    #[serde(default)]
    pub live_owner: bool,
}

/// Policy inputs for [`super::eligibility::strand_escalation_eligible`].
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrandEligibilityPolicyWire {
    #[serde(default)]
    pub floors: CapabilityFloorsWire,
    #[serde(default)]
    pub ladder: Vec<String>,
    #[serde(default)]
    pub top_models: Vec<String>,
    #[serde(default)]
    pub respect_pinned_models: bool,
    #[serde(default)]
    pub strand_causes: Vec<String>,
    #[serde(default)]
    pub rollout_cutoff: Option<f64>,
    #[serde(default)]
    pub settle_grace_seconds: f64,
}

/// Request for stranded-episode eligibility.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrandEligibilityRequestWire {
    pub schema_version: u32,
    pub verdict: StrandedWorkVerdictWire,
    #[serde(default)]
    pub last_turn_facts: StrandLastTurnFactsWire,
    #[serde(default)]
    pub policy: StrandEligibilityPolicyWire,
    #[serde(default)]
    pub ledger: EscalationLedgerViewWire,
    #[serde(default)]
    pub now: f64,
    #[serde(default)]
    pub project: String,
    #[serde(default)]
    pub alias_candidates: BTreeMap<String, Vec<String>>,
}

/// `eligible` or `skip { reason }` for a stranded episode.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrandEligibilityResultWire {
    pub schema_version: u32,
    pub eligible: bool,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub episode_key: Option<EscalationEpisodeKeyWire>,
}
