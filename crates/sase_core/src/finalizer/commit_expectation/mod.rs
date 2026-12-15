//! Commit-expectation policy for commit-expected agent sessions.
//!
//! The host stamps commit-expected launches and gathers normalized session
//! facts; this module classifies qualifying commits, validates the reserved
//! `NO_COMMIT_REASON` output variable, and projects one typed status record.
//! It performs no filesystem, git, or bead I/O.

mod projection;
mod reason;
mod wire;

#[cfg(test)]
mod tests;

pub use projection::{
    classify_qualifying_commit, project_session_commit_status,
};
pub use reason::{
    check_no_commit_reason, parse_no_commit_reason, NoCommitReasonError,
    NO_COMMIT_REASON_PLACEHOLDERS,
};
pub use wire::{
    AssignedBeadStateWire, CommitDeferralFactWire,
    CommitExpectationBeadFactWire, CommitExpectationFactsWire,
    CommitExpectationModeWire, CommitExpectationStatusKindWire,
    CommitExpectationStatusWire, CommitExpectationTerminalWire,
    CommitMarkerFactWire, NoCommitReasonCheckWire, NoCommitReasonKindWire,
    NoCommitReasonWire, UnexplainedCauseWire, COMMIT_EXPECTATION_LIST_MAX_LEN,
    COMMIT_EXPECTATION_WIRE_SCHEMA_VERSION, NO_COMMIT_REASON_MAX_DETAIL_CHARS,
    NO_COMMIT_REASON_MIN_DETAIL_CHARS, QUALIFYING_COMMIT_METHODS,
};
