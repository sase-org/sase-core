//! Context contract types for bead-gate attention identity and semantics.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::fleet_attention::FleetAttentionRequestKeyWire;
use crate::fleet_contract::{
    reject_secretish, validate_installation_id, validate_label, MAX_LABEL_BYTES,
};
use crate::project_spec::is_valid_sase_project_name;

/// Independent schema for the additive attention-context contract.
pub const FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION: u32 = 1;
/// Resource capability advertised by gateways that serve context reads.
pub const FLEET_ATTENTION_CONTEXT_CAPABILITY_READ: &str =
    "attention.context.read";
/// Version of the semantic-revision digest domain.
pub const FLEET_ATTENTION_SEMANTIC_REVISION_SCHEMA_VERSION: u32 = 1;

pub const FLEET_ATTENTION_CONTEXT_CODE_INVALID: &str =
    "invalid_attention_context";
pub const FLEET_ATTENTION_CONTEXT_CODE_UNSUPPORTED: &str =
    "unsupported_attention_context";

pub const FLEET_ATTENTION_CONTEXT_MAX_TARGETS: usize = 50;
/// Maximum number of entries in one additive context read request.
pub const FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS: usize = 100;
pub(crate) const FLEET_ATTENTION_CONTEXT_MAX_OPTIONS: usize = 32;
pub(crate) const FLEET_ATTENTION_CONTEXT_MAX_REFS: usize = 32;
pub(crate) const FLEET_ATTENTION_CONTEXT_MAX_TITLE_BYTES: usize = 200;
pub(crate) const FLEET_ATTENTION_CONTEXT_MAX_TEXT_BYTES: usize = 16 * 1024;
pub(crate) const FLEET_ATTENTION_CONTEXT_DIGEST_HEX_LEN: usize = 64;

const READABLE_GATE_ENVELOPE_VERSIONS: [u32; 2] = [2, 3];

/// The four bead-gate actions that participate in bead attention policy.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum FleetAttentionBeadActionWire {
    TaskTriage,
    BeadSnooze,
    FlagTriage,
    BeadStaleCleanup,
}

impl FleetAttentionBeadActionWire {
    pub fn parse(action: &str) -> Option<Self> {
        match action {
            "TaskTriage" | "task_triage" => Some(Self::TaskTriage),
            "BeadSnooze" | "bead_snooze" => Some(Self::BeadSnooze),
            "FlagTriage" | "flag_triage" => Some(Self::FlagTriage),
            "BeadStaleCleanup" | "bead_stale_cleanup" => {
                Some(Self::BeadStaleCleanup)
            }
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::TaskTriage => "task_triage",
            Self::BeadSnooze => "bead_snooze",
            Self::FlagTriage => "flag_triage",
            Self::BeadStaleCleanup => "bead_stale_cleanup",
        }
    }

    pub fn notification_action(self) -> &'static str {
        match self {
            Self::TaskTriage => "TaskTriage",
            Self::BeadSnooze => "BeadSnooze",
            Self::FlagTriage => "FlagTriage",
            Self::BeadStaleCleanup => "BeadStaleCleanup",
        }
    }
}

/// Whether the owner-side context named every represented project/bead.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum FleetAttentionIdentityCoverageWire {
    Complete,
    Incomplete,
    Unknown,
}

/// One canonical project/bead pair represented by a bead gate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionTargetWire {
    pub schema_version: u32,
    pub project_id: String,
    pub bead_id: String,
}

/// Versioned digest of reviewable action content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionSemanticRevisionWire {
    pub schema_version: u32,
    pub digest: String,
}

/// Bounded owner-side bead attention context. Never carries paths, command
/// bodies, arbitrary payload JSON, or credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionContextWire {
    pub schema_version: u32,
    pub request_key: FleetAttentionRequestKeyWire,
    pub raw_revision: u64,
    pub source_action: FleetAttentionBeadActionWire,
    pub identity_coverage: FleetAttentionIdentityCoverageWire,
    pub targets: Vec<FleetAttentionTargetWire>,
    pub omitted_target_count: u32,
    pub semantic_revision: FleetAttentionSemanticRevisionWire,
}

/// One observed fleet entry whose owner-side context is being requested.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionContextReadItemWire {
    pub request_key: FleetAttentionRequestKeyWire,
    pub raw_revision: u64,
}

/// Bounded request for owner-side context, separate from legacy attention
/// inventory and followed-attention wires.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionContextReadRequestWire {
    pub schema_version: u32,
    pub items: Vec<FleetAttentionContextReadItemWire>,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum FleetAttentionContextReadOutcomeWire {
    Available,
    Missing,
    Settled,
    Unsupported,
    Raced,
}

/// Per-request context result. Context is present only for `available` and
/// repeats both the request key and raw revision as a binding check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionContextReadResultWire {
    pub request_key: FleetAttentionRequestKeyWire,
    pub raw_revision: u64,
    pub outcome: FleetAttentionContextReadOutcomeWire,
    pub context: Option<FleetAttentionContextWire>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionContextReadResponseWire {
    pub schema_version: u32,
    pub observed_at_unix: f64,
    pub items: Vec<FleetAttentionContextReadResultWire>,
}

/// Normalized facts for a pure context projection. The host bridge loads and
/// validates the owned request envelope before passing it here.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionContextFactsWire {
    pub schema_version: u32,
    pub request_key: FleetAttentionRequestKeyWire,
    pub raw_revision: u64,
    pub source_action: String,
    pub title: String,
    #[serde(default)]
    pub authored_description: String,
    #[serde(default)]
    pub authored_notes: String,
    pub envelope: serde_json::Value,
}

/// Compare two semantic revisions for announcement activity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionSemanticCompareRequestWire {
    pub schema_version: u32,
    pub left: FleetAttentionSemanticRevisionWire,
    pub right: FleetAttentionSemanticRevisionWire,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum FleetAttentionSemanticChangeWire {
    Unchanged,
    Changed,
}

/// Local project coverage used to decide whether a remote bead gate is an
/// echo of work already covered on this machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetAttentionLocalCoverageRequestWire {
    pub schema_version: u32,
    pub context: FleetAttentionContextWire,
    pub local_project_ids: Vec<String>,
    pub inventory_complete: bool,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum FleetAttentionLocalCoverageDecisionWire {
    Covered,
    Mixed,
    Uncovered,
    Incomplete,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FleetAttentionContextError {
    pub code: String,
    pub field: String,
    pub message: String,
}

impl FleetAttentionContextError {
    pub fn invalid(
        field: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: FLEET_ATTENTION_CONTEXT_CODE_INVALID.to_string(),
            field: field.into(),
            message: message.into(),
        }
    }

    pub fn unsupported(
        field: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: FLEET_ATTENTION_CONTEXT_CODE_UNSUPPORTED.to_string(),
            field: field.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for FleetAttentionContextError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}: {}: {}", self.code, self.field, self.message)
    }
}

impl std::error::Error for FleetAttentionContextError {}

pub fn validate_fleet_attention_context(
    context: &FleetAttentionContextWire,
) -> Result<FleetAttentionContextWire, FleetAttentionContextError> {
    validate_context_schema(context.schema_version)?;
    context.request_key.validate().map_err(|error| {
        FleetAttentionContextError::invalid("request_key", error.to_string())
    })?;
    if context.targets.len() > FLEET_ATTENTION_CONTEXT_MAX_TARGETS {
        return Err(FleetAttentionContextError::invalid(
            "targets",
            format!("exceeds {FLEET_ATTENTION_CONTEXT_MAX_TARGETS} entries"),
        ));
    }
    for (index, target) in context.targets.iter().enumerate() {
        validate_target(target).map_err(|error| {
            FleetAttentionContextError::invalid(
                format!("targets[{index}]"),
                error.message,
            )
        })?;
    }
    validate_semantic_revision(&context.semantic_revision)?;
    match context.identity_coverage {
        FleetAttentionIdentityCoverageWire::Complete => {
            if context.targets.is_empty() {
                return Err(FleetAttentionContextError::invalid(
                    "targets",
                    "complete identity coverage requires at least one target",
                ));
            }
        }
        FleetAttentionIdentityCoverageWire::Incomplete
        | FleetAttentionIdentityCoverageWire::Unknown => {}
    }
    Ok(context.clone())
}

pub fn validate_fleet_attention_context_read_request(
    request: &FleetAttentionContextReadRequestWire,
) -> Result<FleetAttentionContextReadRequestWire, FleetAttentionContextError> {
    validate_context_schema(request.schema_version)?;
    if request.items.len() > FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS {
        return Err(FleetAttentionContextError::invalid(
            "items",
            format!("exceeds {FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS} entries"),
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    for (index, item) in request.items.iter().enumerate() {
        item.request_key.validate().map_err(|error| {
            FleetAttentionContextError::invalid(
                format!("items[{index}].request_key"),
                error.to_string(),
            )
        })?;
        if !seen.insert(item.request_key.canonical()) {
            return Err(FleetAttentionContextError::invalid(
                format!("items[{index}].request_key"),
                "duplicate request key",
            ));
        }
    }
    Ok(request.clone())
}

pub fn validate_fleet_attention_context_read_response(
    response: &FleetAttentionContextReadResponseWire,
) -> Result<FleetAttentionContextReadResponseWire, FleetAttentionContextError> {
    validate_context_schema(response.schema_version)?;
    crate::fleet_contract::validate_timestamp(
        "observed_at_unix",
        response.observed_at_unix,
    )
    .map_err(|error| {
        FleetAttentionContextError::invalid(
            "observed_at_unix",
            error.to_string(),
        )
    })?;
    if response.items.len() > FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS {
        return Err(FleetAttentionContextError::invalid(
            "items",
            format!("exceeds {FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS} entries"),
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    for (index, item) in response.items.iter().enumerate() {
        item.request_key.validate().map_err(|error| {
            FleetAttentionContextError::invalid(
                format!("items[{index}].request_key"),
                error.to_string(),
            )
        })?;
        if !seen.insert(item.request_key.canonical()) {
            return Err(FleetAttentionContextError::invalid(
                format!("items[{index}].request_key"),
                "duplicate request key",
            ));
        }
        match (item.outcome, item.context.as_ref()) {
            (
                FleetAttentionContextReadOutcomeWire::Available,
                Some(context),
            ) => {
                validate_fleet_attention_context(context)?;
                if context.request_key != item.request_key
                    || context.raw_revision != item.raw_revision
                {
                    return Err(FleetAttentionContextError::invalid(
                        format!("items[{index}].context"),
                        "context request key or raw revision does not match result",
                    ));
                }
            }
            (FleetAttentionContextReadOutcomeWire::Available, None) => {
                return Err(FleetAttentionContextError::invalid(
                    format!("items[{index}].context"),
                    "available result requires context",
                ));
            }
            (_, Some(_)) => {
                return Err(FleetAttentionContextError::invalid(
                    format!("items[{index}].context"),
                    "non-available result must not carry context",
                ));
            }
            (_, None) => {}
        }
    }
    Ok(response.clone())
}

pub(crate) fn validate_context_schema(
    version: u32,
) -> Result<(), FleetAttentionContextError> {
    if version != FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION {
        return Err(FleetAttentionContextError::invalid(
            "schema_version",
            format!("unsupported attention context schema_version {version}"),
        ));
    }
    Ok(())
}

pub(crate) fn validate_semantic_revision(
    revision: &FleetAttentionSemanticRevisionWire,
) -> Result<(), FleetAttentionContextError> {
    if revision.schema_version
        != FLEET_ATTENTION_SEMANTIC_REVISION_SCHEMA_VERSION
    {
        return Err(FleetAttentionContextError::invalid(
            "semantic_revision.schema_version",
            format!(
                "unsupported semantic revision schema_version {}",
                revision.schema_version
            ),
        ));
    }
    if revision.digest.len() != FLEET_ATTENTION_CONTEXT_DIGEST_HEX_LEN
        || !revision.digest.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(FleetAttentionContextError::invalid(
            "semantic_revision.digest",
            "digest must be a 64-character lowercase hex SHA-256",
        ));
    }
    if revision
        .digest
        .bytes()
        .any(|byte| byte.is_ascii_uppercase())
    {
        return Err(FleetAttentionContextError::invalid(
            "semantic_revision.digest",
            "digest must be lowercase hex",
        ));
    }
    Ok(())
}

pub(crate) fn validate_target(
    target: &FleetAttentionTargetWire,
) -> Result<(), FleetAttentionContextError> {
    validate_context_schema(target.schema_version)?;
    validate_project_id(&target.project_id)?;
    validate_bead_id(&target.bead_id)?;
    Ok(())
}

pub(crate) fn validate_project_id(
    project_id: &str,
) -> Result<(), FleetAttentionContextError> {
    if !is_valid_sase_project_name(project_id) {
        return Err(FleetAttentionContextError::invalid(
            "project_id",
            "project_id must be a canonical SASE project key",
        ));
    }
    validate_label("project_id", project_id, MAX_LABEL_BYTES).map_err(
        |error| {
            FleetAttentionContextError::invalid("project_id", error.to_string())
        },
    )?;
    reject_secretish("project_id", project_id).map_err(|error| {
        FleetAttentionContextError::invalid("project_id", error.to_string())
    })?;
    Ok(())
}

pub(crate) fn validate_bead_id(
    bead_id: &str,
) -> Result<(), FleetAttentionContextError> {
    let trimmed = bead_id.trim();
    if trimmed.is_empty() || trimmed != bead_id {
        return Err(FleetAttentionContextError::invalid(
            "bead_id",
            "bead_id must be a nonempty trimmed identifier",
        ));
    }
    validate_label("bead_id", bead_id, MAX_LABEL_BYTES).map_err(|error| {
        FleetAttentionContextError::invalid("bead_id", error.to_string())
    })?;
    reject_secretish("bead_id", bead_id).map_err(|error| {
        FleetAttentionContextError::invalid("bead_id", error.to_string())
    })?;
    if bead_id.contains('/') || bead_id.contains('\\') {
        return Err(FleetAttentionContextError::invalid(
            "bead_id",
            "bead_id must not look like a path",
        ));
    }
    Ok(())
}

pub(crate) fn validate_facts(
    facts: &FleetAttentionContextFactsWire,
) -> Result<(), FleetAttentionContextError> {
    validate_context_schema(facts.schema_version)?;
    facts.request_key.validate().map_err(|error| {
        FleetAttentionContextError::invalid("request_key", error.to_string())
    })?;
    validate_installation_id(&facts.request_key.origin_installation_id)
        .map_err(|error| {
            FleetAttentionContextError::invalid(
                "request_key.origin_installation_id",
                error.to_string(),
            )
        })?;
    validate_bounded_text(
        "title",
        &facts.title,
        FLEET_ATTENTION_CONTEXT_MAX_TITLE_BYTES,
    )?;
    validate_bounded_text(
        "authored_description",
        &facts.authored_description,
        FLEET_ATTENTION_CONTEXT_MAX_TEXT_BYTES,
    )?;
    validate_bounded_text(
        "authored_notes",
        &facts.authored_notes,
        FLEET_ATTENTION_CONTEXT_MAX_TEXT_BYTES,
    )?;
    Ok(())
}

pub(crate) fn validate_bounded_text(
    field: &str,
    value: &str,
    max_bytes: usize,
) -> Result<(), FleetAttentionContextError> {
    if value.len() > max_bytes {
        return Err(FleetAttentionContextError::invalid(
            field,
            format!("{field} exceeds {max_bytes} bytes"),
        ));
    }
    reject_secretish(field, value).map_err(|error| {
        FleetAttentionContextError::invalid(field, error.to_string())
    })?;
    Ok(())
}

pub(crate) fn envelope_schema_supported(version: u32) -> bool {
    READABLE_GATE_ENVELOPE_VERSIONS.contains(&version)
}
