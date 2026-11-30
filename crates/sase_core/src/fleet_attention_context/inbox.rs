//! Receiver inbox policy for remote bead-gate attention.

use serde::{Deserialize, Serialize};

use super::coverage::evaluate_local_identity_coverage;
use super::wire::{
    validate_context_schema, validate_fleet_attention_context,
    FleetAttentionContextError, FleetAttentionContextWire,
    FleetAttentionLocalCoverageDecisionWire,
    FleetAttentionLocalCoverageRequestWire,
    FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS,
    FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
};
use crate::remote_attention_activity::{
    decide_remote_attention_activity, RemoteAttentionActivity,
};

/// Declared panel for unique remote bead rows.
pub const FLEET_ATTENTION_INBOX_PANEL_BEADS: &str = "beads";
/// Declared panel for legacy or non-bead remote attention rows.
pub const FLEET_ATTENTION_INBOX_PANEL_ATTENTION: &str = "attention";

/// One inventory row whose inbox fate is being decided.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionInboxPolicyItemWire {
    pub origin_installation_id: String,
    pub request_id: String,
    pub raw_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<serde_json::Value>,
}

/// Batch coverage snapshot plus the inventory rows to classify.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionInboxPolicyRequestWire {
    pub schema_version: u32,
    pub local_project_ids: Vec<String>,
    pub inventory_complete: bool,
    pub items: Vec<FleetAttentionInboxPolicyItemWire>,
}

/// Per-row suppress/retain decision with panel and semantic provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FleetAttentionInboxPolicyDecisionWire {
    pub suppress: bool,
    pub panel: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coverage: Option<FleetAttentionLocalCoverageDecisionWire>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub semantic_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_action: Option<String>,
}

/// Inputs for the Quiet vs Resurface activity decision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionInboxActivityRequestWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_disk_semantic: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incoming_semantic: Option<String>,
    pub raw_revision_changed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_disk_entry_json: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incoming_entry_json: Option<String>,
}

/// Decide suppress vs retain, panel, and provenance for one inventory batch.
///
/// Covered identity is the only suppression. Mixed, incomplete, unknown, and
/// uncovered bead context stay visible as beads. Missing or invalid context
/// keeps the legacy attention panel and carries no semantic digest.
pub fn decide_fleet_attention_inbox_policies(
    request: &FleetAttentionInboxPolicyRequestWire,
) -> Result<
    Vec<FleetAttentionInboxPolicyDecisionWire>,
    FleetAttentionContextError,
> {
    validate_context_schema(request.schema_version)?;
    if request.items.len() > FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS {
        return Err(FleetAttentionContextError::invalid(
            "items",
            format!("exceeds {FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS} entries"),
        ));
    }
    Ok(request
        .items
        .iter()
        .map(|item| decide_one(request, item))
        .collect())
}

/// Quiet corroboration vs reviewable activity for one inbox refresh.
pub fn decide_fleet_attention_inbox_activity(
    request: &FleetAttentionInboxActivityRequestWire,
) -> RemoteAttentionActivity {
    decide_remote_attention_activity(
        request.on_disk_semantic.as_deref(),
        request.incoming_semantic.as_deref(),
        request.raw_revision_changed,
        request.on_disk_entry_json.as_deref(),
        request.incoming_entry_json.as_deref(),
    )
}

fn decide_one(
    request: &FleetAttentionInboxPolicyRequestWire,
    item: &FleetAttentionInboxPolicyItemWire,
) -> FleetAttentionInboxPolicyDecisionWire {
    let Some(context) = parsed_context(item.context.as_ref()) else {
        return retain_attention();
    };
    let coverage = evaluate_local_identity_coverage(
        &FleetAttentionLocalCoverageRequestWire {
            schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
            context: context.clone(),
            local_project_ids: request.local_project_ids.clone(),
            inventory_complete: request.inventory_complete,
        },
    )
    .unwrap_or(FleetAttentionLocalCoverageDecisionWire::Unknown);
    let suppress = coverage == FleetAttentionLocalCoverageDecisionWire::Covered;
    FleetAttentionInboxPolicyDecisionWire {
        suppress,
        panel: FLEET_ATTENTION_INBOX_PANEL_BEADS.to_string(),
        coverage: Some(coverage),
        semantic_digest: Some(context.semantic_revision.digest.clone()),
        source_action: Some(
            context.source_action.notification_action().to_string(),
        ),
    }
}

fn parsed_context(
    value: Option<&serde_json::Value>,
) -> Option<FleetAttentionContextWire> {
    let value = value?;
    let context: FleetAttentionContextWire =
        serde_json::from_value(value.clone()).ok()?;
    validate_fleet_attention_context(&context).ok()
}

fn retain_attention() -> FleetAttentionInboxPolicyDecisionWire {
    FleetAttentionInboxPolicyDecisionWire {
        suppress: false,
        panel: FLEET_ATTENTION_INBOX_PANEL_ATTENTION.to_string(),
        coverage: None,
        semantic_digest: None,
        source_action: None,
    }
}
