//! Deterministic chop contracts and planning transforms.
//!
//! The host owns YAML decoding, filesystem/process IO, project discovery,
//! snapshots, and state persistence.  This module owns the reusable domain
//! rules: result/proposal validation, trigger and guard decisions, checkpoint
//! and once-per transforms, target expansion, and strict axe config
//! validation.

mod batch;
mod bookkeeping;
mod config;
mod decision;
mod diagnostics;
mod standing;
mod targets;
mod validation;
mod wire;

pub use batch::{
    apply_chop_batch_transition, chop_batch_generation_matches,
    reconcile_chop_batch, summarize_chop_batch, validate_chop_batch_manifest,
    ChopBatchBlockedEntryWire, ChopBatchCountsWire, ChopBatchEventKindWire,
    ChopBatchGenerationMatchRequestWire, ChopBatchLaunchRoleWire,
    ChopBatchManifestWire, ChopBatchMemberStatusWire, ChopBatchMemberWire,
    ChopBatchReconcileRequestWire, ChopBatchResumeWire,
    ChopBatchRunContextWire, ChopBatchSpawnObservationKindWire,
    ChopBatchSpawnObservationWire, ChopBatchStatusWire, ChopBatchSummaryWire,
    ChopBatchTransitionRequestWire, ChopBatchTypedBundleRefWire,
    CHOP_BATCH_MAX_MEMBERS, CHOP_BATCH_SCHEMA_VERSION,
};
pub use bookkeeping::{
    apply_checkpoint_update, check_and_record_once_per, release_chop_once_per,
};
pub use config::{
    parse_chop_duration, split_axe_description, validate_axe_config,
};
pub use decision::evaluate_chop_decision;
pub use diagnostics::{
    normalize_chop_subprocess_diagnostic, ChopSubprocessDiagnosticRequestWire,
    ChopSubprocessDiagnosticWire, ChopSubprocessOutputStatusWire,
    CHOP_SUBPROCESS_DIAGNOSTIC_MAX_BYTES, CHOP_SUBPROCESS_DIAGNOSTIC_MAX_LINES,
};
pub(crate) use standing::StandingReplay;
pub use standing::{decide_standing_start, decide_standing_verdict};
pub use targets::expand_chop_targets;
pub use validation::{
    derive_chop_agent_name, parse_chop_result, validate_chop_proposal,
    validate_chop_result, CHOP_REPORT_MAX_BYTES,
};
pub use wire::*;

#[cfg(test)]
mod tests;
