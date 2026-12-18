//! Wire types for the shared capability-rung policy.
//!
//! Plain serde data for ranked size ladders and typed floor decisions. The
//! [`super::decision::escalation_decision`] function owns the policy; the
//! [`super::agent_hijack::escalation`] module reuses the ranking.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Wire schema version for the capability-rung request/result types.
pub const CAPABILITY_RUNG_WIRE_SCHEMA_VERSION: u32 = 1;

/// Return the capability-rung wire schema version.
pub fn capability_rung_wire_schema_version() -> u32 {
    CAPABILITY_RUNG_WIRE_SCHEMA_VERSION
}

/// Boundary kinds subject to a size-floor escalation decision.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EscalationTrigger {
    /// A question that would otherwise gate on a human.
    #[default]
    Question,
    /// A tale plan proposal.
    TalePlan,
    /// An epic plan proposal.
    EpicPlan,
    /// A legend plan proposal.
    LegendPlan,
    /// A stranded work episode.
    Strand,
    /// An explicitly requested voluntary escalation.
    Voluntary,
}

/// Model facts recorded at launch, mirroring `agent_meta.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityModelFactsWire {
    #[serde(default)]
    pub alias: Option<String>,
    #[serde(default)]
    pub alias_trail: Vec<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub effort: Option<String>,
    #[serde(default)]
    pub lineage_to_rung: Option<String>,
    /// Explicit concrete override (`provider/model@effort`). When empty, the
    /// concrete is rebuilt from provider/model/effort.
    #[serde(default)]
    pub stalled_concrete: Option<String>,
}

/// Per-trigger size floors. A `None` floor disables that trigger.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityFloorsWire {
    #[serde(default)]
    pub question: Option<String>,
    #[serde(default)]
    pub tale_plan: Option<String>,
    #[serde(default)]
    pub epic_plan: Option<String>,
    #[serde(default)]
    pub legend_plan: Option<String>,
    #[serde(default)]
    pub strand: Option<String>,
    #[serde(default)]
    pub voluntary: Option<String>,
}

/// How to escalate when the run's provider has no candidate at the floor.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CrossProviderPolicy {
    /// Same provider first, else the first floor-alias candidate in alias
    /// order. Records `provider_switched: true` on the decision.
    #[default]
    FloorAliasFallback,
    /// Fail open with `no <provider> candidate at <floor>`.
    SameProviderOnly,
}

/// Policy inputs for [`super::decision::escalation_decision`]. Caps of zero
/// mean unlimited.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityPolicyWire {
    #[serde(default)]
    pub floors: CapabilityFloorsWire,
    #[serde(default)]
    pub ladder: Vec<String>,
    #[serde(default)]
    pub top_models: Vec<String>,
    #[serde(default)]
    pub respect_pinned_models: bool,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default)]
    pub pipe_depth: u32,
    #[serde(default)]
    pub pipe_chain_cap: u32,
    #[serde(default)]
    pub incidents_used: u32,
    #[serde(default)]
    pub max_incidents_per_session: u32,
    #[serde(default)]
    pub cross_provider: CrossProviderPolicy,
}

/// Request for a pure rung-rank lookup.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityRankRequestWire {
    pub schema_version: u32,
    #[serde(default)]
    pub ladder: Vec<String>,
    #[serde(default)]
    pub model_facts: CapabilityModelFactsWire,
    #[serde(default)]
    pub alias_candidates: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub top_models: Vec<String>,
}

/// Result of a pure rung-rank lookup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityRankResultWire {
    pub schema_version: u32,
    #[serde(default)]
    pub rung: Option<String>,
    #[serde(default)]
    pub index: Option<usize>,
    #[serde(default)]
    pub resolved_concrete: String,
}

/// Request for a typed floor decision.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationDecisionRequestWire {
    pub schema_version: u32,
    pub trigger: EscalationTrigger,
    #[serde(default)]
    pub model_facts: CapabilityModelFactsWire,
    #[serde(default)]
    pub alias_candidates: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub policy: CapabilityPolicyWire,
}

/// The decision kind. `proceed` means no escalation; `escalate` carries the
/// floor target; `fail_open` carries the human-visible reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EscalationVerdict {
    Proceed,
    Escalate,
    FailOpen,
}

/// Typed floor decision. Every decision echoes the requested alias, alias
/// trail, resolved concrete, and policy digest so a qualification survives
/// provider disables and config drift.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EscalationDecisionWire {
    pub schema_version: u32,
    pub verdict: EscalationVerdict,
    #[serde(default)]
    pub from_rung: Option<String>,
    #[serde(default)]
    pub to_rung: Option<String>,
    #[serde(default)]
    pub concrete: Option<String>,
    #[serde(default)]
    pub provider_switched: bool,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub pinned_exempt: bool,
    #[serde(default)]
    pub requested_alias: Option<String>,
    #[serde(default)]
    pub alias_trail: Vec<String>,
    #[serde(default)]
    pub resolved_concrete: String,
    #[serde(default)]
    pub policy_digest: String,
}
