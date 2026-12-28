//! Agent Hijack ledger, eligibility, status, escalation, continuation,
//! recovery preview, execution validation, and reconciliation policy.
//!
//! Shared semantics every frontend must match: the pure ledger, eligibility,
//! and status policy plus the never-downgrade rung walk, the successor
//! prompt shape, keep-work preview assembly, and abandoned-resolution
//! decisions. Latch transitions and reconciliation also live here; Python
//! owns file I/O, locks, signals, launches, and the CLI/TUI. Mirrors the
//! `agent_auto_restart` split.

pub mod continuation;
mod eligibility;
pub mod escalation;
pub mod execution;
pub mod latch;
mod ledger;
pub mod occupant;
pub mod origin;
pub mod preview;
mod reboot;
pub mod reconcile;
mod status;
pub mod wire;

#[cfg(test)]
mod tests;

pub use continuation::{
    agent_hijack_continuation_prompt, strip_launch_directives,
    AgentHijackContinuationRequestWire, AgentHijackEvidenceWire,
    AGENT_HIJACK_CONTINUATION_WIRE_SCHEMA_VERSION, STRIPPED_LAUNCH_DIRECTIVES,
    STRIPPED_LAUNCH_DIRECTIVE_ALIASES,
};
pub(crate) use eligibility::turn_is_finishing;
pub use eligibility::{
    agent_hijack_decide, agent_hijack_eligibility, AgentHijackDecideError,
    AgentHijackEligibilityError,
};
pub use escalation::{
    agent_hijack_escalation_target, normalize_hijack_rung,
    AgentHijackEscalationRequestWire, AgentHijackEscalationResultWire,
    AgentHijackModelFactsWire, AGENT_HIJACK_ESCALATION_WIRE_SCHEMA_VERSION,
};
pub use execution::{
    hijack_recovery_confirm, hijack_recovery_effective_target,
    hijack_recovery_rollback, hijack_recovery_validate_execution,
    AgentHijackAdmissionDescriptorWire, AgentHijackBootstrapAckWire,
    AgentHijackConfirmationDecisionWire, AgentHijackConfirmationFactsWire,
    AgentHijackEffectiveTargetRequestWire,
    AgentHijackEffectiveTargetResultWire, AgentHijackExecutionDecisionWire,
    AgentHijackExecutionError, AgentHijackExecutionFactsWire,
    AgentHijackRollbackDecisionWire, AgentHijackRollbackFactsWire,
    AGENT_HIJACK_EXECUTION_WIRE_SCHEMA_VERSION, HIJACK_CONFIRM_RETAIN,
    HIJACK_CONFIRM_SETTLE, HIJACK_EXECUTION_MODE_DISPATCH,
    HIJACK_EXECUTION_MODE_PREPARE, HIJACK_EXECUTION_PROCEED,
    HIJACK_EXECUTION_REFUSE, HIJACK_ROLLBACK_RETAIN,
    HIJACK_ROLLBACK_RETURN_TO_HELD,
};
pub use latch::{
    agent_hijack_latch_observe, hijack_latch_force_eligibility,
    hijack_latch_reconcile, AgentHijackLatchError,
    AgentHijackLatchForceDecisionWire, AgentHijackLatchObservationFactsWire,
    AgentHijackLatchObservationWire, AgentHijackLatchOwnerObservationWire,
    AgentHijackLatchReconcileDecisionWire, AgentHijackLatchReconcileFactsWire,
    AgentHijackLatchSuccessorObservationWire,
    AGENT_HIJACK_LATCH_WIRE_SCHEMA_VERSION, HIJACK_LATCH_FORCE_AFTER_SECONDS,
};
pub use ledger::{advance_agent_hijack_record, AgentHijackLedgerError};
pub use occupant::{agent_hijack_select_occupant, AgentHijackOccupantError};
pub use origin::{
    agent_hijack_provenance, AgentHijackInterruptedTurnWire,
    AgentHijackOriginWire, AgentHijackProvenanceWire, HIJACK_ORIGIN_PERSON,
    HIJACK_ORIGIN_REBOOT, HIJACK_ORIGIN_UNCERTAIN, HIJACK_SAVE_FAILED,
    HIJACK_SAVE_VERIFIED,
};
pub use preview::{
    hijack_recovery_preview, AgentHijackPreviewError,
    AgentHijackRecoveryActionWire, AgentHijackRecoveryHeaderWire,
    AgentHijackRecoveryPreviewRequestWire, AgentHijackRecoveryPreviewWire,
    AGENT_HIJACK_RECOVERY_PREVIEW_WIRE_SCHEMA_VERSION,
};
pub use reboot::{
    agent_hijack_reboot_expiry, agent_hijack_reboot_pause,
    RebootExpiryActionWire, RebootExpiryDecisionWire, RebootExpiryRequestWire,
    RebootPauseRequestWire, RebootTurnWire,
};
pub use reconcile::{
    hijack_recovery_reconcile, AgentHijackReconcileDecisionWire,
    AgentHijackReconcileError, AgentHijackReconcileFactsWire,
    AgentHijackResolverObservationWire, AgentHijackSuccessorObservationWire,
    AGENT_HIJACK_RECONCILE_WIRE_SCHEMA_VERSION,
};
pub use status::{
    agent_hijack_status_for_done_marker, CONTINUED_STATUS, ESCALATED_STATUS,
    HIJACKED_STATUS, INTERRUPTED_STATUS, REBOOT_PAUSED_STATUS,
};
pub use wire::*;

/// Return the Agent Hijack wire schema version.
pub fn agent_hijack_wire_schema_version() -> u32 {
    AGENT_HIJACK_WIRE_SCHEMA_VERSION
}

/// Return the Agent Hijack eligibility facts/decision wire schema version.
pub fn agent_hijack_eligibility_wire_schema_version() -> u32 {
    AGENT_HIJACK_ELIGIBILITY_WIRE_SCHEMA_VERSION
}
