//! Wire contract for the commit-expectation projection.
//!
//! The host stamps commit-expected launches, gathers the session-span facts
//! below, and persists the returned status record. Every frontend (TUI chip,
//! receipt, notification, bead note, CLI status) renders that one record.

use serde::{Deserialize, Serialize};

pub const COMMIT_EXPECTATION_WIRE_SCHEMA_VERSION: u64 = 1;

/// Commit methods whose host-owned stitch can satisfy a commit expectation.
///
/// `sdd_commit` rows record bead bookkeeping and never qualify.
pub const QUALIFYING_COMMIT_METHODS: [&str; 3] =
    ["create_commit", "create_proposal", "create_pull_request"];

/// Minimum length, in characters, of a `NO_COMMIT_REASON` detail.
pub const NO_COMMIT_REASON_MIN_DETAIL_CHARS: usize = 16;

/// Maximum length, in characters, of a `NO_COMMIT_REASON` detail.
pub const NO_COMMIT_REASON_MAX_DETAIL_CHARS: usize = 500;

/// Maximum number of entries in any fact list.
pub const COMMIT_EXPECTATION_LIST_MAX_LEN: usize = 1024;

/// How strongly a launch expects a qualifying commit.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CommitExpectationModeWire {
    /// The launch must commit or explain why it did not.
    Required,
    /// A plan opted the unit out; no commit is fine and never asks for a
    /// reason.
    Optional,
    /// The launch carries no commit-expectation stamp.
    #[default]
    Absent,
}

/// The typed kind half of `NO_COMMIT_REASON=<kind>: <detail>`.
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
pub enum NoCommitReasonKindWire {
    AlreadyDone,
    NoChangeNeeded,
    NonRepositoryWork,
    Delegated,
    Blocked,
    Incomplete,
}

impl NoCommitReasonKindWire {
    pub const ALL: [Self; 6] = [
        Self::AlreadyDone,
        Self::NoChangeNeeded,
        Self::NonRepositoryWork,
        Self::Delegated,
        Self::Blocked,
        Self::Incomplete,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::AlreadyDone => "already_done",
            Self::NoChangeNeeded => "no_change_needed",
            Self::NonRepositoryWork => "non_repository_work",
            Self::Delegated => "delegated",
            Self::Blocked => "blocked",
            Self::Incomplete => "incomplete",
        }
    }

    /// Parse a canonical kind name (`already_done`, ...).
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == name)
    }

    /// Whether a session explained by this kind still needs attention.
    pub fn is_loud(self) -> bool {
        matches!(self, Self::Blocked | Self::Incomplete)
    }
}

/// A validated `NO_COMMIT_REASON` value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoCommitReasonWire {
    pub kind: NoCommitReasonKindWire,
    /// Trimmed detail with internal whitespace runs collapsed to one space.
    pub detail: String,
}

/// Result of checking one raw `NO_COMMIT_REASON` value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NoCommitReasonCheckWire {
    pub valid: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<NoCommitReasonKindWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    /// Stable error code (`empty`, `missing_separator`, `unknown_kind`,
    /// `placeholder_detail`, `short_detail`, `long_detail`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// One host-normalized `commit_results.json` row from the assignment span.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitMarkerFactWire {
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
    /// The marker's `result` (commit SHA, proposal diff, or PR URL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pushed: Option<bool>,
    #[serde(default)]
    pub settled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<String>,
    /// The host identified the marker's repository as the beads sidecar.
    #[serde(default)]
    pub beads_sidecar: bool,
}

/// One upheld typed commit deferral from the assignment span.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitDeferralFactWire {
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
}

/// Normalized state of the session's assigned bead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AssignedBeadStateWire {
    /// Any not-closed status (`open`, `in_progress`, ...).
    Open,
    Closed,
}

/// The session's assigned bead, when it has one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitExpectationBeadFactWire {
    pub id: String,
    pub state: AssignedBeadStateWire,
    /// A turn of this assignment closed the bead itself.
    #[serde(default)]
    pub closed_by_session: bool,
}

/// How the assignment's latest turn ended.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CommitExpectationTerminalWire {
    /// The assignment's work settled normally; judge it now.
    #[default]
    Settled,
    /// A staged successor inherits the stamp and owns the verdict.
    HandoffPending,
    /// The chain died with no successor (stopped monitor, crash, rejected
    /// gate, ...). `terminal_cause` names how.
    DeadChain,
}

/// Host-normalized facts for one stamped assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitExpectationFactsWire {
    pub schema_version: u64,
    #[serde(default)]
    pub mode: CommitExpectationModeWire,
    /// Commit markers across every turn of the assignment, linked repos
    /// included.
    #[serde(default)]
    pub markers: Vec<CommitMarkerFactWire>,
    #[serde(default)]
    pub upheld_deferrals: Vec<CommitDeferralFactWire>,
    /// Raw `NO_COMMIT_REASON` output-variable value, if set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_commit_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_bead: Option<CommitExpectationBeadFactWire>,
    #[serde(default)]
    pub terminal: CommitExpectationTerminalWire,
    /// How a dead chain ended, e.g. `--mon stopped`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_cause: Option<String>,
    /// Errors the host hit while reading evidence.
    #[serde(default)]
    pub evidence_errors: Vec<String>,
}

/// The settled commit-expectation outcome kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommitExpectationStatusKindWire {
    /// The session carries no stamp; render nothing.
    NotExpected,
    /// A qualifying commit or an upheld deferral satisfied the expectation.
    Met,
    /// A successor inherits the assignment and owns the verdict.
    Pending,
    /// No commit, explained by a valid typed `NO_COMMIT_REASON`.
    Explained,
    /// An opted-out unit ended without a commit.
    OptionalNone,
    /// No commit and no acceptable explanation.
    Unexplained,
    /// Evidence could not be read; no verdict.
    Unavailable,
}

/// Why an `unexplained` session is unexplained.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnexplainedCauseWire {
    MissingReason,
    InvalidReason,
    ContradictedReason,
    DeadChain,
}

/// The persisted commit-expectation status record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommitExpectationStatusWire {
    pub schema_version: u64,
    pub status: CommitExpectationStatusKindWire,
    pub mode: CommitExpectationModeWire,
    /// Only `blocked`, `incomplete`, and `unexplained` outcomes are loud.
    pub loud: bool,
    #[serde(default)]
    pub commit_count: u64,
    #[serde(default)]
    pub deferral_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_kind: Option<NoCommitReasonKindWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause_code: Option<UnexplainedCauseWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// One display line shared by every surface, e.g.
    /// `NO COMMIT (blocked): ...` or `NO COMMIT (unexplained): ...`.
    pub summary: String,
}
