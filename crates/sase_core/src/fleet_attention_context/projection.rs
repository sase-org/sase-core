//! Per-kind projection of owner-side gate facts into attention context.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{Map, Value as JsonValue};
use sha2::{Digest, Sha256};

use super::wire::{
    envelope_schema_supported, validate_bead_id, validate_bounded_text,
    validate_context_schema, validate_facts, validate_fleet_attention_context,
    validate_project_id, validate_semantic_revision,
    FleetAttentionBeadActionWire, FleetAttentionContextError,
    FleetAttentionContextFactsWire, FleetAttentionContextWire,
    FleetAttentionIdentityCoverageWire, FleetAttentionSemanticChangeWire,
    FleetAttentionSemanticCompareRequestWire,
    FleetAttentionSemanticRevisionWire, FleetAttentionTargetWire,
    FLEET_ATTENTION_CONTEXT_MAX_OPTIONS, FLEET_ATTENTION_CONTEXT_MAX_REFS,
    FLEET_ATTENTION_CONTEXT_MAX_TARGETS,
    FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
    FLEET_ATTENTION_SEMANTIC_REVISION_SCHEMA_VERSION,
};

const SEMANTIC_DIGEST_DOMAIN: &[u8] = b"sase-fleet-attention-semantic-v1\0";

#[derive(Debug, Clone, Serialize)]
struct SemanticProjection {
    schema_version: u32,
    source_action: FleetAttentionBeadActionWire,
    targets: Vec<SemanticTarget>,
    title: String,
    description: String,
    notes: String,
    size: Option<String>,
    refs: Vec<String>,
    task_type: String,
    task_type_fields: BTreeMap<String, String>,
    reopening: Vec<SemanticReopen>,
    snooze: Option<SemanticSnooze>,
    cleanup_criteria: Option<SemanticCleanupCriteria>,
    flag: Option<SemanticFlag>,
    options: Vec<SemanticOption>,
}

#[derive(Debug, Clone, Serialize)]
struct SemanticTarget {
    project_id: String,
    bead_id: String,
}

#[derive(Debug, Clone, Serialize)]
struct SemanticReopen {
    resolution: Option<String>,
    reopened_via: String,
    close_reason: Option<String>,
    reopened_by: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
struct SemanticSnooze {
    until: String,
    reason: String,
    plus_one_target: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
struct SemanticCleanupCriteria {
    omitted_count: u32,
    min_plus_ones: i64,
    stale_after_days: i64,
    stale_cleanup_min_beads: i64,
    members: Vec<SemanticCleanupMember>,
}

#[derive(Debug, Clone, Serialize)]
struct SemanticCleanupMember {
    project_id: String,
    bead_id: String,
    title: String,
    size: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
struct SemanticFlag {
    key: String,
    kind: String,
    remove_by_date: String,
    remove_by_release: String,
    due_state: String,
    release: String,
    definition_kind: Option<String>,
    definition_description: Option<String>,
    call_sites: Vec<SemanticCallSite>,
}

#[derive(Debug, Clone, Serialize)]
struct SemanticCallSite {
    path: String,
    line: i64,
    text: String,
}

#[derive(Debug, Clone, Serialize)]
struct SemanticOption {
    id: String,
    label: String,
    feedback: String,
    requires_tty: bool,
    inputs: Vec<SemanticOptionInput>,
}

#[derive(Debug, Clone, Serialize)]
struct SemanticOptionInput {
    id: String,
    input_type: String,
    required: bool,
}

struct KindProjection {
    coverage: FleetAttentionIdentityCoverageWire,
    targets: Vec<FleetAttentionTargetWire>,
    omitted_target_count: u32,
    semantic: SemanticProjection,
}

/// Project owner-side notification facts and a loaded gate envelope into a
/// bounded attention context. Does not read the filesystem.
pub fn project_fleet_attention_context(
    facts: &FleetAttentionContextFactsWire,
) -> Result<FleetAttentionContextWire, FleetAttentionContextError> {
    validate_facts(facts)?;
    let action = FleetAttentionBeadActionWire::parse(&facts.source_action)
        .ok_or_else(|| {
            FleetAttentionContextError::unsupported(
                "source_action",
                format!(
                    "attention context policy does not cover {}",
                    facts.source_action
                ),
            )
        })?;
    let envelope = facts.envelope.as_object().ok_or_else(|| {
        FleetAttentionContextError::invalid(
            "envelope",
            "gate request envelope must be an object",
        )
    })?;
    let envelope_version = envelope_u32(envelope, "schema_version")?;
    if !envelope_schema_supported(envelope_version) {
        return Err(FleetAttentionContextError::invalid(
            "envelope.schema_version",
            format!(
                "unsupported gate request schema_version {envelope_version}"
            ),
        ));
    }
    if let Some(kind) = envelope.get("kind").and_then(JsonValue::as_str) {
        if FleetAttentionBeadActionWire::parse(kind) != Some(action) {
            return Err(FleetAttentionContextError::invalid(
                "envelope.kind",
                format!(
                    "envelope kind {kind} does not match source action {}",
                    action.notification_action()
                ),
            ));
        }
    }
    let payload = envelope
        .get("payload")
        .and_then(JsonValue::as_object)
        .ok_or_else(|| {
            FleetAttentionContextError::invalid(
                "envelope.payload",
                "gate payload must be an object",
            )
        })?;
    let options = parse_options(envelope)?;
    let kind = project_kind(action, facts, payload, options)?;
    let digest = semantic_digest(&kind.semantic)?;
    let context = FleetAttentionContextWire {
        schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
        request_key: facts.request_key.clone(),
        raw_revision: facts.raw_revision,
        source_action: action,
        identity_coverage: kind.coverage,
        targets: kind.targets,
        omitted_target_count: kind.omitted_target_count,
        semantic_revision: FleetAttentionSemanticRevisionWire {
            schema_version: FLEET_ATTENTION_SEMANTIC_REVISION_SCHEMA_VERSION,
            digest,
        },
    };
    validate_fleet_attention_context(&context)
}

pub fn compare_fleet_attention_semantics(
    request: &FleetAttentionSemanticCompareRequestWire,
) -> Result<FleetAttentionSemanticChangeWire, FleetAttentionContextError> {
    validate_context_schema(request.schema_version)?;
    validate_semantic_revision(&request.left)?;
    validate_semantic_revision(&request.right)?;
    if request.left == request.right {
        Ok(FleetAttentionSemanticChangeWire::Unchanged)
    } else {
        Ok(FleetAttentionSemanticChangeWire::Changed)
    }
}

fn project_kind(
    action: FleetAttentionBeadActionWire,
    facts: &FleetAttentionContextFactsWire,
    payload: &Map<String, JsonValue>,
    options: Vec<SemanticOption>,
) -> Result<KindProjection, FleetAttentionContextError> {
    match action {
        FleetAttentionBeadActionWire::TaskTriage
        | FleetAttentionBeadActionWire::BeadSnooze => {
            project_task_like(action, facts, payload, options)
        }
        FleetAttentionBeadActionWire::FlagTriage => {
            project_flag(facts, payload, options)
        }
        FleetAttentionBeadActionWire::BeadStaleCleanup => {
            project_cleanup(facts, payload, options)
        }
    }
}

fn project_task_like(
    action: FleetAttentionBeadActionWire,
    facts: &FleetAttentionContextFactsWire,
    payload: &Map<String, JsonValue>,
    options: Vec<SemanticOption>,
) -> Result<KindProjection, FleetAttentionContextError> {
    let (coverage, targets) = single_target(payload);
    let snooze = match action {
        FleetAttentionBeadActionWire::BeadSnooze => {
            Some(parse_snooze(payload)?)
        }
        _ => None,
    };
    let semantic = SemanticProjection {
        schema_version: FLEET_ATTENTION_SEMANTIC_REVISION_SCHEMA_VERSION,
        source_action: action,
        targets: semantic_targets(&targets),
        title: facts.title.clone(),
        description: facts.authored_description.clone(),
        notes: facts.authored_notes.clone(),
        size: optional_string(payload, "size"),
        refs: parse_string_list(payload, "refs")?,
        task_type: string_or_empty(payload, "task_type"),
        task_type_fields: parse_string_map(payload, "task_type_fields")?,
        reopening: parse_reopening(payload)?,
        snooze,
        cleanup_criteria: None,
        flag: None,
        options,
    };
    Ok(KindProjection {
        coverage,
        targets,
        omitted_target_count: 0,
        semantic,
    })
}

fn project_flag(
    facts: &FleetAttentionContextFactsWire,
    payload: &Map<String, JsonValue>,
    options: Vec<SemanticOption>,
) -> Result<KindProjection, FleetAttentionContextError> {
    let (coverage, targets) = single_target(payload);
    let flag_block = payload.get("flag").and_then(JsonValue::as_object);
    let definition = payload.get("definition").and_then(JsonValue::as_object);
    let semantic = SemanticProjection {
        schema_version: FLEET_ATTENTION_SEMANTIC_REVISION_SCHEMA_VERSION,
        source_action: FleetAttentionBeadActionWire::FlagTriage,
        targets: semantic_targets(&targets),
        title: facts.title.clone(),
        description: facts.authored_description.clone(),
        notes: facts.authored_notes.clone(),
        size: optional_string(payload, "size"),
        refs: parse_string_list(payload, "refs")?,
        task_type: string_or_empty(payload, "task_type"),
        task_type_fields: parse_string_map(payload, "task_type_fields")?,
        reopening: Vec::new(),
        snooze: None,
        cleanup_criteria: None,
        flag: Some(SemanticFlag {
            key: flag_block
                .and_then(|block| block.get("key"))
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            kind: flag_block
                .and_then(|block| block.get("kind"))
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            remove_by_date: flag_block
                .and_then(|block| block.get("remove_by_date"))
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            remove_by_release: flag_block
                .and_then(|block| block.get("remove_by_release"))
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            due_state: string_or_empty(payload, "due_state"),
            release: string_or_empty(payload, "release"),
            definition_kind: definition
                .and_then(|block| block.get("kind"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            definition_description: definition
                .and_then(|block| block.get("description"))
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            call_sites: parse_call_sites(payload)?,
        }),
        options,
    };
    Ok(KindProjection {
        coverage,
        targets,
        omitted_target_count: 0,
        semantic,
    })
}

fn project_cleanup(
    facts: &FleetAttentionContextFactsWire,
    payload: &Map<String, JsonValue>,
    options: Vec<SemanticOption>,
) -> Result<KindProjection, FleetAttentionContextError> {
    let omitted_target_count =
        optional_u32(payload, "omitted_count").unwrap_or(0);
    let beads = payload
        .get("beads")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| {
            FleetAttentionContextError::invalid(
                "envelope.payload.beads",
                "cleanup payload beads must be an array",
            )
        })?;
    if beads.len() > FLEET_ATTENTION_CONTEXT_MAX_TARGETS {
        return Err(FleetAttentionContextError::invalid(
            "envelope.payload.beads",
            format!(
                "cleanup roster exceeds {FLEET_ATTENTION_CONTEXT_MAX_TARGETS} entries"
            ),
        ));
    }
    let mut targets = Vec::new();
    let mut members = Vec::new();
    let mut unknown = false;
    let mut seen = std::collections::BTreeSet::new();
    for (index, raw) in beads.iter().enumerate() {
        let Some(bead) = raw.as_object() else {
            return Err(FleetAttentionContextError::invalid(
                format!("envelope.payload.beads[{index}]"),
                "cleanup bead must be an object",
            ));
        };
        let project = bead
            .get("project")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        let bead_id = bead
            .get("bead_id")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        match parse_target(project, bead_id) {
            Some(target) => {
                if !seen
                    .insert((target.project_id.clone(), target.bead_id.clone()))
                {
                    return Err(FleetAttentionContextError::invalid(
                        format!("envelope.payload.beads[{index}]"),
                        "duplicate (project, bead_id)",
                    ));
                }
                members.push(SemanticCleanupMember {
                    project_id: target.project_id.clone(),
                    bead_id: target.bead_id.clone(),
                    title: bead
                        .get("title")
                        .and_then(JsonValue::as_str)
                        .unwrap_or_default()
                        .to_string(),
                    size: bead
                        .get("size")
                        .and_then(JsonValue::as_str)
                        .map(str::to_string),
                });
                targets.push(target);
            }
            None => unknown = true,
        }
    }
    let coverage = if unknown {
        FleetAttentionIdentityCoverageWire::Unknown
    } else if omitted_target_count > 0 {
        FleetAttentionIdentityCoverageWire::Incomplete
    } else if targets.is_empty() {
        FleetAttentionIdentityCoverageWire::Unknown
    } else {
        FleetAttentionIdentityCoverageWire::Complete
    };
    let semantic = SemanticProjection {
        schema_version: FLEET_ATTENTION_SEMANTIC_REVISION_SCHEMA_VERSION,
        source_action: FleetAttentionBeadActionWire::BeadStaleCleanup,
        targets: semantic_targets(&targets),
        title: facts.title.clone(),
        description: facts.authored_description.clone(),
        notes: facts.authored_notes.clone(),
        size: None,
        refs: Vec::new(),
        task_type: String::new(),
        task_type_fields: BTreeMap::new(),
        reopening: Vec::new(),
        snooze: None,
        cleanup_criteria: Some(SemanticCleanupCriteria {
            omitted_count: omitted_target_count,
            min_plus_ones: optional_i64(payload, "min_plus_ones").unwrap_or(0),
            stale_after_days: optional_i64(payload, "stale_after_days")
                .unwrap_or(0),
            stale_cleanup_min_beads: optional_i64(
                payload,
                "stale_cleanup_min_beads",
            )
            .unwrap_or(0),
            members,
        }),
        flag: None,
        options,
    };
    Ok(KindProjection {
        coverage,
        targets,
        omitted_target_count,
        semantic,
    })
}

fn single_target(
    payload: &Map<String, JsonValue>,
) -> (
    FleetAttentionIdentityCoverageWire,
    Vec<FleetAttentionTargetWire>,
) {
    let project = payload
        .get("project")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    let bead_id = payload
        .get("bead_id")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    match parse_target(project, bead_id) {
        Some(target) => {
            (FleetAttentionIdentityCoverageWire::Complete, vec![target])
        }
        None => (FleetAttentionIdentityCoverageWire::Unknown, Vec::new()),
    }
}

fn parse_target(
    project: &str,
    bead_id: &str,
) -> Option<FleetAttentionTargetWire> {
    validate_project_id(project).ok()?;
    validate_bead_id(bead_id).ok()?;
    Some(FleetAttentionTargetWire {
        schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
        project_id: project.to_string(),
        bead_id: bead_id.to_string(),
    })
}

fn semantic_targets(
    targets: &[FleetAttentionTargetWire],
) -> Vec<SemanticTarget> {
    targets
        .iter()
        .map(|target| SemanticTarget {
            project_id: target.project_id.clone(),
            bead_id: target.bead_id.clone(),
        })
        .collect()
}

fn parse_snooze(
    payload: &Map<String, JsonValue>,
) -> Result<SemanticSnooze, FleetAttentionContextError> {
    let snooze = payload
        .get("snooze")
        .and_then(JsonValue::as_object)
        .ok_or_else(|| {
            FleetAttentionContextError::invalid(
                "envelope.payload.snooze",
                "bead snooze payload requires a snooze record",
            )
        })?;
    let until =
        snooze
            .get("until")
            .and_then(JsonValue::as_str)
            .ok_or_else(|| {
                FleetAttentionContextError::invalid(
                    "envelope.payload.snooze.until",
                    "snooze until is required",
                )
            })?;
    let reason = snooze
        .get("reason")
        .and_then(JsonValue::as_str)
        .unwrap_or_default();
    Ok(SemanticSnooze {
        until: until.to_string(),
        reason: reason.to_string(),
        plus_one_target: snooze
            .get("plus_one_target")
            .and_then(JsonValue::as_i64),
    })
}

fn parse_reopening(
    payload: &Map<String, JsonValue>,
) -> Result<Vec<SemanticReopen>, FleetAttentionContextError> {
    let Some(history) = payload.get("close_history") else {
        return Ok(Vec::new());
    };
    let Some(entries) = history.as_array() else {
        return Err(FleetAttentionContextError::invalid(
            "envelope.payload.close_history",
            "close_history must be an array",
        ));
    };
    let mut reopening = Vec::new();
    for (index, raw) in entries.iter().enumerate() {
        let Some(entry) = raw.as_object() else {
            return Err(FleetAttentionContextError::invalid(
                format!("envelope.payload.close_history[{index}]"),
                "close history entry must be an object",
            ));
        };
        reopening.push(SemanticReopen {
            resolution: entry
                .get("resolution")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            reopened_via: entry
                .get("reopened_via")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            close_reason: entry
                .get("close_reason")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            reopened_by: entry
                .get("reopened_by")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
        });
    }
    Ok(reopening)
}

fn parse_call_sites(
    payload: &Map<String, JsonValue>,
) -> Result<Vec<SemanticCallSite>, FleetAttentionContextError> {
    let Some(raw_sites) = payload.get("call_sites") else {
        return Ok(Vec::new());
    };
    let Some(sites) = raw_sites.as_array() else {
        return Err(FleetAttentionContextError::invalid(
            "envelope.payload.call_sites",
            "call_sites must be an array",
        ));
    };
    let mut parsed = Vec::new();
    for (index, raw) in sites.iter().enumerate() {
        let Some(site) = raw.as_object() else {
            return Err(FleetAttentionContextError::invalid(
                format!("envelope.payload.call_sites[{index}]"),
                "call site must be an object",
            ));
        };
        parsed.push(SemanticCallSite {
            path: site
                .get("path")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            line: site.get("line").and_then(JsonValue::as_i64).unwrap_or(0),
            text: site
                .get("text")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
        });
    }
    Ok(parsed)
}

fn parse_options(
    envelope: &Map<String, JsonValue>,
) -> Result<Vec<SemanticOption>, FleetAttentionContextError> {
    let Some(raw_options) = envelope.get("options") else {
        return Ok(Vec::new());
    };
    let Some(options) = raw_options.as_array() else {
        return Err(FleetAttentionContextError::invalid(
            "envelope.options",
            "options must be an array",
        ));
    };
    if options.len() > FLEET_ATTENTION_CONTEXT_MAX_OPTIONS {
        return Err(FleetAttentionContextError::invalid(
            "envelope.options",
            format!(
                "options exceed {FLEET_ATTENTION_CONTEXT_MAX_OPTIONS} entries"
            ),
        ));
    }
    let mut parsed = Vec::new();
    for (index, raw) in options.iter().enumerate() {
        let Some(option) = raw.as_object() else {
            return Err(FleetAttentionContextError::invalid(
                format!("envelope.options[{index}]"),
                "option must be an object",
            ));
        };
        let id =
            option
                .get("id")
                .and_then(JsonValue::as_str)
                .ok_or_else(|| {
                    FleetAttentionContextError::invalid(
                        format!("envelope.options[{index}].id"),
                        "option id is required",
                    )
                })?;
        let label = option
            .get("label")
            .and_then(JsonValue::as_str)
            .unwrap_or_default();
        validate_bounded_text(
            "option.id",
            id,
            crate::fleet_contract::MAX_LABEL_BYTES,
        )?;
        let feedback = match option.get("feedback") {
            Some(JsonValue::String(value)) => value.clone(),
            Some(_) => {
                return Err(FleetAttentionContextError::invalid(
                    format!("envelope.options[{index}].feedback"),
                    "feedback must be a string",
                ))
            }
            None => "optional".to_string(),
        };
        let requires_tty = option
            .get("requires_tty")
            .and_then(JsonValue::as_bool)
            .unwrap_or(false);
        parsed.push(SemanticOption {
            id: id.to_string(),
            label: label.to_string(),
            feedback,
            requires_tty,
            inputs: parse_option_inputs(option, index)?,
        });
    }
    Ok(parsed)
}

fn parse_option_inputs(
    option: &Map<String, JsonValue>,
    option_index: usize,
) -> Result<Vec<SemanticOptionInput>, FleetAttentionContextError> {
    let Some(raw_inputs) = option.get("inputs") else {
        return Ok(Vec::new());
    };
    let Some(inputs) = raw_inputs.as_array() else {
        return Err(FleetAttentionContextError::invalid(
            format!("envelope.options[{option_index}].inputs"),
            "inputs must be an array",
        ));
    };
    let mut parsed = Vec::new();
    for (index, raw) in inputs.iter().enumerate() {
        let Some(input) = raw.as_object() else {
            return Err(FleetAttentionContextError::invalid(
                format!("envelope.options[{option_index}].inputs[{index}]"),
                "input must be an object",
            ));
        };
        parsed.push(SemanticOptionInput {
            id: input
                .get("id")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            input_type: input
                .get("type")
                .and_then(JsonValue::as_str)
                .unwrap_or_default()
                .to_string(),
            required: input
                .get("required")
                .and_then(JsonValue::as_bool)
                .unwrap_or(false),
        });
    }
    Ok(parsed)
}

fn parse_string_list(
    payload: &Map<String, JsonValue>,
    field: &str,
) -> Result<Vec<String>, FleetAttentionContextError> {
    let Some(raw) = payload.get(field) else {
        return Ok(Vec::new());
    };
    let Some(values) = raw.as_array() else {
        return Err(FleetAttentionContextError::invalid(
            format!("envelope.payload.{field}"),
            format!("{field} must be an array"),
        ));
    };
    if values.len() > FLEET_ATTENTION_CONTEXT_MAX_REFS {
        return Err(FleetAttentionContextError::invalid(
            format!("envelope.payload.{field}"),
            format!(
                "{field} exceeds {FLEET_ATTENTION_CONTEXT_MAX_REFS} entries"
            ),
        ));
    }
    let mut parsed = Vec::new();
    for (index, value) in values.iter().enumerate() {
        let Some(text) = value.as_str() else {
            return Err(FleetAttentionContextError::invalid(
                format!("envelope.payload.{field}[{index}]"),
                format!("{field} entries must be strings"),
            ));
        };
        parsed.push(text.to_string());
    }
    Ok(parsed)
}

fn parse_string_map(
    payload: &Map<String, JsonValue>,
    field: &str,
) -> Result<BTreeMap<String, String>, FleetAttentionContextError> {
    let Some(raw) = payload.get(field) else {
        return Ok(BTreeMap::new());
    };
    let Some(object) = raw.as_object() else {
        return Err(FleetAttentionContextError::invalid(
            format!("envelope.payload.{field}"),
            format!("{field} must be an object"),
        ));
    };
    let mut parsed = BTreeMap::new();
    for (key, value) in object {
        let Some(text) = value.as_str() else {
            return Err(FleetAttentionContextError::invalid(
                format!("envelope.payload.{field}.{key}"),
                format!("{field} values must be strings"),
            ));
        };
        parsed.insert(key.clone(), text.to_string());
    }
    Ok(parsed)
}

fn string_or_empty(payload: &Map<String, JsonValue>, field: &str) -> String {
    payload
        .get(field)
        .and_then(JsonValue::as_str)
        .unwrap_or_default()
        .to_string()
}

fn optional_string(
    payload: &Map<String, JsonValue>,
    field: &str,
) -> Option<String> {
    payload
        .get(field)
        .and_then(JsonValue::as_str)
        .map(str::to_string)
}

fn optional_u32(payload: &Map<String, JsonValue>, field: &str) -> Option<u32> {
    payload
        .get(field)
        .and_then(JsonValue::as_u64)
        .and_then(|value| u32::try_from(value).ok())
}

fn optional_i64(payload: &Map<String, JsonValue>, field: &str) -> Option<i64> {
    payload.get(field).and_then(JsonValue::as_i64)
}

fn envelope_u32(
    envelope: &Map<String, JsonValue>,
    field: &str,
) -> Result<u32, FleetAttentionContextError> {
    envelope
        .get(field)
        .and_then(JsonValue::as_u64)
        .and_then(|value| u32::try_from(value).ok())
        .ok_or_else(|| {
            FleetAttentionContextError::invalid(
                format!("envelope.{field}"),
                format!("{field} must be a non-negative integer"),
            )
        })
}

fn semantic_digest(
    projection: &SemanticProjection,
) -> Result<String, FleetAttentionContextError> {
    let value = serde_json::to_value(projection).map_err(|error| {
        FleetAttentionContextError::invalid(
            "semantic_revision",
            format!("failed to serialize semantic projection: {error}"),
        )
    })?;
    let mut hasher = Sha256::new();
    hasher.update(SEMANTIC_DIGEST_DOMAIN);
    canonical_json_into(&value, &mut hasher)?;
    Ok(hex::encode(hasher.finalize()))
}

fn canonical_json_into(
    value: &JsonValue,
    out: &mut Sha256,
) -> Result<(), FleetAttentionContextError> {
    match value {
        JsonValue::Null => out.update(b"null"),
        JsonValue::Bool(true) => out.update(b"true"),
        JsonValue::Bool(false) => out.update(b"false"),
        JsonValue::Number(number) => out.update(number.to_string().as_bytes()),
        JsonValue::String(text) => {
            let encoded = serde_json::to_string(text).map_err(|error| {
                FleetAttentionContextError::invalid(
                    "semantic_revision",
                    format!("failed to encode digest string: {error}"),
                )
            })?;
            out.update(encoded.as_bytes());
        }
        JsonValue::Array(values) => {
            out.update(b"[");
            for (index, item) in values.iter().enumerate() {
                if index > 0 {
                    out.update(b",");
                }
                canonical_json_into(item, out)?;
            }
            out.update(b"]");
        }
        JsonValue::Object(map) => {
            out.update(b"{");
            let mut sorted = BTreeMap::new();
            for (key, item) in map {
                sorted.insert(key, item);
            }
            for (index, (key, item)) in sorted.iter().enumerate() {
                if index > 0 {
                    out.update(b",");
                }
                let encoded_key =
                    serde_json::to_string(key).map_err(|error| {
                        FleetAttentionContextError::invalid(
                            "semantic_revision",
                            format!("failed to encode digest key: {error}"),
                        )
                    })?;
                out.update(encoded_key.as_bytes());
                out.update(b":");
                canonical_json_into(item, out)?;
            }
            out.update(b"}");
        }
    }
    Ok(())
}
