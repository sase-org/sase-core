//! Shared capability-rung policy: ranked size ladders and typed floor decisions.
//!
//! Hijack recovery and escalation floors share this ranking so an
//! above-ladder run (for example `opus@max` or Fable) is never classified as
//! a below-floor run.

pub mod decision;
pub mod rank;
pub mod wire;

pub use decision::{capability_policy_digest, escalation_decision};
pub use rank::{
    capability_rank, capability_rung_index, effort_rank, facts_inputs,
    glob_matches, normalize_capability_rung, split_concrete_effort,
    split_provider_model, RungRankingInputs,
};
pub use wire::{
    capability_rung_wire_schema_version, CapabilityFloorsWire,
    CapabilityModelFactsWire, CapabilityPolicyWire, CapabilityRankRequestWire,
    CapabilityRankResultWire, CrossProviderPolicy,
    EscalationDecisionRequestWire, EscalationDecisionWire, EscalationTrigger,
    EscalationVerdict, CAPABILITY_RUNG_WIRE_SCHEMA_VERSION,
};
