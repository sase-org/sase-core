//! Versioned wire types for the bead takeover rule.
//!
//! Every input and output field is explicit and unknown fields are rejected so
//! wire drift between `sase-core` and Python fails loudly.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::bead::wire::BeadCompletionFailureWire;
use crate::stranded_work::StrandedWorkVerdictWire;

/// Wire schema version for [`BeadTakeoverInputWire`] and
/// [`BeadTakeoverDecisionWire`].
pub const BEAD_TAKEOVER_WIRE_SCHEMA_VERSION: u32 = 1;

/// Default settle grace window in seconds (matches `stranded_work`).
pub const DEFAULT_TAKEOVER_SETTLE_GRACE_SECONDS: f64 = 120.0;

fn default_schema_version() -> u32 {
    BEAD_TAKEOVER_WIRE_SCHEMA_VERSION
}

fn default_settle_grace_seconds() -> f64 {
    DEFAULT_TAKEOVER_SETTLE_GRACE_SECONDS
}

/// Validation errors for [`super::evaluate_bead_takeover`].
#[derive(Debug, Clone, PartialEq, Error)]
pub enum BeadTakeoverError {
    #[error(
        "unsupported bead takeover schema_version {0}; expected {BEAD_TAKEOVER_WIRE_SCHEMA_VERSION}"
    )]
    UnsupportedSchema(u32),
    #[error("bead takeover {field} must be a finite number; got {value}")]
    InvalidTimestamp { field: &'static str, value: f64 },
    #[error(
        "bead takeover settle_grace_seconds must be a finite non-negative number; got {0}"
    )]
    InvalidSettleGrace(f64),
}

/// Outcome of the bead takeover rule.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum BeadTakeoverActionWire {
    /// Earlier agent is proven dead: take over the same bead.
    Takeover,
    /// Nobody worked on the bead, or the claimer already owns it.
    OrdinaryClaim,
    /// Do not claim or take over the bead.
    Refuse,
}

impl BeadTakeoverActionWire {
    /// Stable wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Takeover => "takeover",
            Self::OrdinaryClaim => "ordinary_claim",
            Self::Refuse => "refuse",
        }
    }
}

/// Stable reason code explaining a [`BeadTakeoverDecisionWire`].
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum BeadTakeoverReasonWire {
    /// Step 1: bead is already closed.
    BeadClosed,
    /// Step 1 (fail closed): bead status is blank or unrecognized.
    UnknownStatus,
    /// Step 2: bead is not actively worked on by anyone.
    Unclaimed,
    /// Step 2: claiming agent or session already owns the bead.
    AlreadyOwned,
    /// Step 3: bead or verdict carries an unresolved completion-failure record.
    CompletionFailed,
    /// Step 3: verdict reports stranded cause `close_failed`.
    CloseFailed,
    /// Step 4: an active turn, gate, monitor, handoff, recovery, relaunch, or
    /// parked hijack holds the bead.
    Owned,
    /// Step 4: one or more launched child epics hold the bead.
    Delegated,
    /// Step 4: bead is blocked by stranded descendant(s) while still holding
    /// an active owner, delegate, or settling turn.
    Blocked,
    /// Step 5: earlier turn ended less than `settle_grace_seconds` ago, or its
    /// verdict is still `settling`.
    Settling,
    /// Step 6: earlier agent ran on another machine.
    RemoteOwner,
    /// Step 6: bead is held by another owner, but no verdict was supplied.
    MissingVerdict,
    /// Step 6: stranded-work verdict state is `unknown`.
    VerdictUnknown,
    /// Step 6 (fail closed): verdict state is blank or unrecognized.
    UnknownVerdictState,
    /// Step 6 (fail closed): verdict is `stranded`, but its cause is blank or
    /// unrecognized.
    UnknownStrandedCause,
    /// Step 7: earlier agent is proven dead and settle grace has elapsed.
    Stranded,
}

impl BeadTakeoverReasonWire {
    /// Every reason code, in rule-evaluation order.
    pub const ALL: [Self; 16] = [
        Self::BeadClosed,
        Self::UnknownStatus,
        Self::Unclaimed,
        Self::AlreadyOwned,
        Self::CompletionFailed,
        Self::CloseFailed,
        Self::Owned,
        Self::Delegated,
        Self::Blocked,
        Self::Settling,
        Self::RemoteOwner,
        Self::MissingVerdict,
        Self::VerdictUnknown,
        Self::UnknownVerdictState,
        Self::UnknownStrandedCause,
        Self::Stranded,
    ];

    /// Stable wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BeadClosed => "bead_closed",
            Self::UnknownStatus => "unknown_status",
            Self::Unclaimed => "unclaimed",
            Self::AlreadyOwned => "already_owned",
            Self::CompletionFailed => "completion_failed",
            Self::CloseFailed => "close_failed",
            Self::Owned => "owned",
            Self::Delegated => "delegated",
            Self::Blocked => "blocked",
            Self::Settling => "settling",
            Self::RemoteOwner => "remote_owner",
            Self::MissingVerdict => "missing_verdict",
            Self::VerdictUnknown => "verdict_unknown",
            Self::UnknownVerdictState => "unknown_verdict_state",
            Self::UnknownStrandedCause => "unknown_stranded_cause",
            Self::Stranded => "stranded",
        }
    }
}

/// Pure input to the bead takeover rule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeadTakeoverInputWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    /// Bead status (`open`, `ready`, `snoozed`, `claimed`, `in_progress`,
    /// `closed`).
    #[serde(default)]
    pub status: String,
    /// Current bead assignee, if any.
    #[serde(default)]
    pub assignee: Option<String>,
    /// Unresolved completion-failure record stored on the bead, if any.
    #[serde(default)]
    pub completion_failure: Option<BeadCompletionFailureWire>,
    /// Stranded-work verdict for this bead, if available.
    #[serde(default)]
    pub verdict: Option<StrandedWorkVerdictWire>,
    /// Claiming agent name, if already allocated.
    #[serde(default)]
    pub claiming_agent: Option<String>,
    /// Claiming agent session name, when joining or running inside a session.
    #[serde(default)]
    pub claiming_session: Option<String>,
    /// Current Unix timestamp in seconds.
    #[serde(default)]
    pub now: f64,
    /// Settle grace duration in seconds (defaults to 120.0).
    #[serde(default = "default_settle_grace_seconds")]
    pub settle_grace_seconds: f64,
    /// True when host evidence shows the earlier owner ran on another machine.
    #[serde(default)]
    pub owner_remote: bool,
    /// Optional source machine name when the earlier owner ran remotely.
    #[serde(default)]
    pub owner_machine: Option<String>,
}

impl Default for BeadTakeoverInputWire {
    fn default() -> Self {
        Self {
            schema_version: default_schema_version(),
            status: String::new(),
            assignee: None,
            completion_failure: None,
            verdict: None,
            claiming_agent: None,
            claiming_session: None,
            now: 0.0,
            settle_grace_seconds: default_settle_grace_seconds(),
            owner_remote: false,
            owner_machine: None,
        }
    }
}

/// Pure output of the bead takeover rule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeadTakeoverDecisionWire {
    pub schema_version: u32,
    pub action: BeadTakeoverActionWire,
    pub reason: BeadTakeoverReasonWire,
    /// Earlier owner of the bead (bead assignee, or failure/verdict fallback).
    pub earlier_owner: Option<String>,
    /// Who or what currently holds the bead when refused.
    pub holder: Option<String>,
    /// Kind of holder (e.g. `running`, `gate`, `monitor`, `handoff`,
    /// `recovery`, `relaunch`, `finalizing`, `asking`, `waiting`, `queued`,
    /// `delegated`, `blocked`, `settling`, `completion_failure`,
    /// `close_failed`, `remote`, `unknown`).
    pub holder_kind: Option<String>,
    /// Launched child epics holding the bead (`delegated` or `blocked`).
    pub delegates: Vec<String>,
    /// Stranded descendant bead IDs blocking this bead (`blocked`).
    pub blocked_by: Vec<String>,
    /// Underlying verdict reason/cause or failure code for presentation.
    pub verdict_reason: Option<String>,
    /// Seconds remaining before settle grace ends (`settling` only).
    pub settle_remaining_seconds: Option<f64>,
}
