//! Shared finalizer protocol wires and deterministic domain rules.
//!
//! The host owns filesystem inspection, subprocess execution, and recovery
//! turns. This module owns the frontend-neutral contract: versioned wire
//! shapes, selector replay, dependency ordering, digest binding, submission
//! coverage, and aggregate outcome classification.

pub mod commit_expectation;
pub mod digest;
pub mod handoff;
pub mod landing;
pub mod outcome;
pub mod provenance;
pub mod remaining;
pub mod run_view;
pub mod selection;
pub mod submission;
pub mod unscanned;
pub mod wire;

pub use digest::{
    canonical_json_bytes, canonical_json_sha256, finalizer_digest_json_value,
    finalizer_digest_serializable,
};
pub use handoff::{
    check_repository_action, dirty_requirement_may_omit_submission,
    validate_finalizer_handoff, FinalizerHandoffKindWire,
    FinalizerHandoffSuccessorWire, FinalizerHandoffWire,
    RepositoryActionCheckRequestWire, RepositoryActionOutcomeWire,
    REPOSITORY_ACTION_CODE_CARRY_NOT_ALLOWED,
    REPOSITORY_ACTION_CODE_CARRY_REQUIRES_HANDOFF,
    REPOSITORY_ACTION_CODE_UNKNOWN_ACTION,
};
pub use landing::{
    assess_repository_landing_proof, LandingAttemptFactWire,
    LandingMarkerFactWire, RepositoryLandingProofRequestWire,
    RepositoryLandingProofWire,
};
pub use outcome::{
    aggregate_finalizer_outcomes, validate_finalizer_instance_results,
};
pub use provenance::finalizer_provenance_id;
pub use remaining::{
    select_remaining_commit_obligations, ExecutedCommitObligationFactWire,
    RemainingCommitObligationFactWire, RemainingCommitWorkOutcomeWire,
    RemainingCommitWorkRequestWire, REPAIR_HANDOFF_CODE_HOST_IDENTITY_MISMATCH,
    REPAIR_HANDOFF_CODE_IDENTITY_MISMATCH,
    REPAIR_HANDOFF_CODE_MISSING_COMPLETED_PROOF,
    REPAIR_HANDOFF_CODE_MISSING_DECISION,
    REPAIR_HANDOFF_CODE_MISSING_HOST_IDENTITY,
    REPAIR_HANDOFF_CODE_STALE_DIGEST,
};
pub use run_view::{
    classify_evidence_kind, project_finalizer_node_view,
    FinalizerNodeViewRequestWire, FinalizerNodeViewWire, RunViewAppearanceWire,
    RunViewDeclarationWire, RunViewDispositionWire, RunViewDriftWire,
    RunViewError, RunViewEvidenceWire, RunViewFileInputWire,
    RunViewInstanceInputWire, RunViewNodeInstanceWire, RunViewRecoveryTurnWire,
    RunViewRunInputWire, RunViewRunInstanceWire, RunViewRunKindWire,
    RunViewRunWire, RunViewTextInputWire, RunViewUnselectedWire,
    RUN_VIEW_MAX_BYTES, RUN_VIEW_TEXT_CAP_CHARS, RUN_VIEW_WIRE_SCHEMA_VERSION,
};
pub use selection::{
    authenticate_finalizer_plan, finalizer_instance_spec_digest,
    finalizer_plan_digest, finalizer_provider_spec_digest,
    resolve_finalizer_plan, validate_finalizer_instance_spec,
    validate_finalizer_plan, validate_finalizer_provider_spec,
};
pub use submission::{
    finalizer_context_digest, validate_finalizer_context,
    validate_finalizer_deferral, validate_finalizer_submission,
};
pub use unscanned::{
    select_unscanned_coverage, suggest_unscanned_repair,
    UnscannedCandidateWire, UnscannedCloneWire, UnscannedCoverageRequestWire,
    UnscannedCoverageResponseWire, UnscannedRepairRecordWire,
    UnscannedRepairRequestWire, UnscannedRepairResponseWire,
    UNSCANNED_WIRE_SCHEMA_VERSION,
};
pub use wire::{
    FinalizerAggregateResultWire, FinalizerAggregateStatusWire,
    FinalizerAssignedBeadWire, FinalizerAttemptWire, FinalizerContextWire,
    FinalizerDeferralReasonWire, FinalizerDeferralWire,
    FinalizerDiagnosticSeverityWire, FinalizerDiagnosticWire,
    FinalizerInstancePolicyWire, FinalizerInstanceResultWire,
    FinalizerInstanceSpecWire, FinalizerInstanceStatusWire,
    FinalizerObligationWire, FinalizerOutcomeEvidenceWire,
    FinalizerPayloadRequirementWire, FinalizerPlanEntryWire,
    FinalizerPlanInputWire, FinalizerPlanWire, FinalizerProviderCapabilityWire,
    FinalizerProviderSpecWire, FinalizerRefusalPolicyWire,
    FinalizerSelectorOpWire, FinalizerSubmissionEnvelopeWire,
    FinalizerSubmissionPayloadWire, FinalizerSubmissionValidationWire,
    FinalizerTriggerKindWire, FINALIZER_WIRE_SCHEMA_VERSION,
};

use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FinalizerError {
    #[error("{0}")]
    Validation(String),
}

impl FinalizerError {
    pub(crate) fn validation(message: impl Into<String>) -> Self {
        Self::Validation(message.into())
    }
}
