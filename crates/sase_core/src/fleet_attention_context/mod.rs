//! Bead-gate attention context: identity, coverage, and semantic fingerprints.

mod coverage;
mod inbox;
mod projection;
mod wire;

pub use coverage::evaluate_local_identity_coverage;
pub use inbox::{
    decide_fleet_attention_inbox_activity,
    decide_fleet_attention_inbox_policies,
    FleetAttentionInboxActivityRequestWire,
    FleetAttentionInboxPolicyDecisionWire, FleetAttentionInboxPolicyItemWire,
    FleetAttentionInboxPolicyRequestWire,
    FLEET_ATTENTION_INBOX_PANEL_ATTENTION, FLEET_ATTENTION_INBOX_PANEL_BEADS,
};
pub use projection::{
    compare_fleet_attention_semantics, project_fleet_attention_context,
};
pub use wire::{
    validate_fleet_attention_context,
    validate_fleet_attention_context_read_request,
    validate_fleet_attention_context_read_response,
    FleetAttentionBeadActionWire, FleetAttentionContextError,
    FleetAttentionContextFactsWire, FleetAttentionContextReadItemWire,
    FleetAttentionContextReadOutcomeWire, FleetAttentionContextReadRequestWire,
    FleetAttentionContextReadResponseWire, FleetAttentionContextReadResultWire,
    FleetAttentionContextWire, FleetAttentionIdentityCoverageWire,
    FleetAttentionLocalCoverageDecisionWire,
    FleetAttentionLocalCoverageRequestWire, FleetAttentionSemanticChangeWire,
    FleetAttentionSemanticCompareRequestWire,
    FleetAttentionSemanticRevisionWire, FleetAttentionTargetWire,
    FLEET_ATTENTION_CONTEXT_CAPABILITY_READ,
    FLEET_ATTENTION_CONTEXT_CODE_INVALID,
    FLEET_ATTENTION_CONTEXT_CODE_UNSUPPORTED,
    FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS,
    FLEET_ATTENTION_CONTEXT_MAX_TARGETS,
    FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
    FLEET_ATTENTION_SEMANTIC_REVISION_SCHEMA_VERSION,
};

#[cfg(test)]
mod tests;
