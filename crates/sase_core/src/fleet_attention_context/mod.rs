//! Bead-gate attention context: identity, coverage, and semantic fingerprints.

mod coverage;
mod projection;
mod wire;

pub use coverage::evaluate_local_identity_coverage;
pub use projection::{
    compare_fleet_attention_semantics, project_fleet_attention_context,
};
pub use wire::{
    validate_fleet_attention_context, FleetAttentionBeadActionWire,
    FleetAttentionContextError, FleetAttentionContextFactsWire,
    FleetAttentionContextWire, FleetAttentionIdentityCoverageWire,
    FleetAttentionLocalCoverageDecisionWire,
    FleetAttentionLocalCoverageRequestWire, FleetAttentionSemanticChangeWire,
    FleetAttentionSemanticCompareRequestWire,
    FleetAttentionSemanticRevisionWire, FleetAttentionTargetWire,
    FLEET_ATTENTION_CONTEXT_CODE_INVALID,
    FLEET_ATTENTION_CONTEXT_CODE_UNSUPPORTED,
    FLEET_ATTENTION_CONTEXT_MAX_TARGETS,
    FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
    FLEET_ATTENTION_SEMANTIC_REVISION_SCHEMA_VERSION,
};

#[cfg(test)]
mod tests;
