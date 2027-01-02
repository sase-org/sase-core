//! Wire records mirroring `sase_100/src/sase/core/agent_scan_wire.py`.
//!
//! These types are the stable boundary between the Rust agent-artifact
//! scanner and Python's `sase.core.agent_scan_facade`. Field declaration
//! order matches the Python dataclasses so JSON output is identical when
//! serialized with order-preserving serializers (Python's
//! `dataclasses.asdict` is order-preserving).
//!
//! JSON shape rules match `wire.rs`:
//!
//! - `Option<T>::None` serializes as JSON `null` (not omitted).
//! - Empty list fields serialize as `[]` (never `null`).
//! - All field names are lowercase `snake_case` (serde default).
//! - `schema_version` lives on `AgentArtifactScanWire` so a Rust scanner
//!   can refuse to deserialize newer records.

use std::collections::BTreeMap;

use crate::agent_auto_restart::AgentRecoveryWire;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Schema version mirrored from
/// `agent_scan_wire.py::AGENT_SCAN_WIRE_SCHEMA_VERSION`.
pub const AGENT_SCAN_WIRE_SCHEMA_VERSION: u32 = 12;

/// Workflow directory categories the scanner walks.
///
/// Matches `agent_scan_wire.py::DONE_WORKFLOW_DIR_NAMES`.
pub const DONE_WORKFLOW_DIR_NAMES: &[&str] =
    &["ace-run", "run", "fix-hook", "crs", "summarize-hook"];

/// Matches `agent_scan_wire.py::DONE_WORKFLOW_DIR_PREFIXES`.
pub const DONE_WORKFLOW_DIR_PREFIXES: &[&str] = &["mentor-"];

/// Matches `agent_scan_wire.py::WORKFLOW_STATE_DIR_NAMES`.
pub const WORKFLOW_STATE_DIR_NAMES: &[&str] = &["ace-run", "run"];

/// Matches `agent_scan_wire.py::WORKFLOW_STATE_DIR_PREFIXES`.
pub const WORKFLOW_STATE_DIR_PREFIXES: &[&str] = &["workflow-"];

/// Caller-supplied knobs for one snapshot scan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentArtifactScanOptionsWire {
    #[serde(default = "default_true")]
    pub include_prompt_step_markers: bool,
    #[serde(default = "default_true")]
    pub include_raw_prompt_snippets: bool,
    #[serde(default = "default_prompt_snippet_bytes")]
    pub max_prompt_snippet_bytes: u32,
    #[serde(default)]
    pub only_workflow_dirs: Vec<String>,
    #[serde(default)]
    pub max_records: Option<u32>,
    #[serde(default)]
    pub newest_first: bool,
    #[serde(default)]
    pub not_before_timestamp: Option<String>,
    #[serde(default = "default_true")]
    pub include_done_markers: bool,
    #[serde(default = "default_true")]
    pub include_workflow_state: bool,
    #[serde(default = "default_true")]
    pub include_waiting: bool,
    #[serde(default)]
    pub only_projects: Vec<String>,
    #[serde(default)]
    pub include_project_states: Vec<String>,
    /// When true, omit artifact dirs carrying a `done` marker before parsing
    /// their other marker files, and omit stopped marker-less or provably
    /// dead-pid dirs unless another capacity record needs their lineage,
    /// owner key, or explicit clan tribe. Marker files not consumed by the
    /// runner-slot capacity snapshot (`plan_path.json`, `xprompts.json`) are
    /// skipped for returned records.
    #[serde(default)]
    pub capacity_only: bool,
    /// Directory holding per-clan JSON records. When set, recorded clan
    /// attributes are applied over member-derived `clan_context` in
    /// every scan and index query path. Index rebuilds and upserts
    /// ignore this option.
    #[serde(default)]
    pub clan_records_dir: Option<String>,
}

impl Default for AgentArtifactScanOptionsWire {
    fn default() -> Self {
        Self {
            include_prompt_step_markers: true,
            include_raw_prompt_snippets: true,
            max_prompt_snippet_bytes: 200,
            only_workflow_dirs: Vec::new(),
            max_records: None,
            newest_first: false,
            not_before_timestamp: None,
            include_done_markers: true,
            include_workflow_state: true,
            include_waiting: true,
            only_projects: Vec::new(),
            include_project_states: Vec::new(),
            capacity_only: false,
            clan_records_dir: None,
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_prompt_snippet_bytes() -> u32 {
    200
}

/// Diagnostic counters for one snapshot scan.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentArtifactScanStatsWire {
    pub projects_visited: u64,
    pub artifact_dirs_visited: u64,
    pub marker_files_parsed: u64,
    pub json_decode_errors: u64,
    pub os_errors: u64,
    pub prompt_step_markers_parsed: u64,
    /// Marker-signature comparisons against indexed rows.
    #[serde(default)]
    pub marker_signatures_checked: u64,
    /// Indexed rows rewritten from a source rescan.
    #[serde(default)]
    pub rows_repaired: u64,
    /// Previously unindexed source directories upserted during discovery.
    #[serde(default)]
    pub rows_discovered: u64,
    /// Indexed rows deleted because the source directory is gone.
    #[serde(default)]
    pub rows_removed: u64,
    /// `record_json` blobs decoded for this query.
    #[serde(default)]
    pub record_json_decoded: u64,
}

/// Completeness of one artifact-index snapshot relative to the source tree.
///
/// Marker revalidation repairs rows the index already stores. It does not
/// discover previously unindexed directories or drop deleted ones. A
/// snapshot may claim `complete_history` only after a source-directory
/// reconciliation (or a still-valid watermark from one).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentArtifactIndexCompletenessWire {
    pub complete_history: bool,
    pub source_reconciled: bool,
    #[serde(default)]
    pub rows_discovered: u64,
    #[serde(default)]
    pub rows_removed: u64,
    #[serde(default)]
    pub marker_signatures_checked: u64,
    #[serde(default)]
    pub rows_repaired: u64,
    #[serde(default)]
    pub record_json_decoded: u64,
}

/// Metadata for an intentionally bounded artifact-index window.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentArtifactIndexWindowWire {
    #[serde(default)]
    pub requested_limit: Option<u32>,
    #[serde(default)]
    pub selected_candidate_count: u64,
    #[serde(default)]
    pub returned_record_count: u64,
    #[serde(default)]
    pub active_candidate_count: u64,
    #[serde(default)]
    pub completed_candidate_count: u64,
    #[serde(default)]
    pub has_more: bool,
    #[serde(default)]
    pub truncated: bool,
}

/// Compact projection of `done.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DoneMarkerWire {
    #[serde(default)]
    pub outcome: Option<String>,
    #[serde(default)]
    pub finished_at: Option<f64>,
    /// Whether `finished_at` was chosen by stale-artifact terminalization
    /// rather than recorded by the agent process itself.
    #[serde(default)]
    pub finished_at_estimated: bool,
    #[serde(default)]
    pub cl_name: Option<String>,
    #[serde(default)]
    pub project_file: Option<String>,
    #[serde(default)]
    pub workspace_num: Option<i64>,
    #[serde(default)]
    pub workspace_dir: Option<String>,
    #[serde(default)]
    pub pid: Option<i64>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub llm_provider: Option<String>,
    #[serde(default)]
    pub vcs_provider: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub plan_path: Option<String>,
    #[serde(default)]
    pub diff_path: Option<String>,
    #[serde(default)]
    pub markdown_pdf_paths: Vec<String>,
    #[serde(default)]
    pub image_paths: Vec<String>,
    #[serde(default)]
    pub video_paths: Vec<String>,
    #[serde(default)]
    pub response_path: Option<String>,
    #[serde(default)]
    pub output_path: Option<String>,
    #[serde(default)]
    pub step_output: Option<Map<String, Value>>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub traceback: Option<String>,
    #[serde(default)]
    pub retried_as_timestamp: Option<String>,
    #[serde(default)]
    pub retry_chain_root_timestamp: Option<String>,
    #[serde(default)]
    pub retry_error_category: Option<String>,
    #[serde(default)]
    pub approve: bool,
    #[serde(default)]
    pub hidden: bool,
    /// `true` for a repeat-chain slot a predecessor's `STOP` output variable
    /// skipped. The marker keeps `outcome: "completed"` so `%wait` cascades,
    /// while the TUI renders a distinct `STOPPED` status.
    #[serde(default)]
    pub repeat_stopped: bool,
    /// Name of the chain predecessor that set `STOP`, when recorded.
    #[serde(default)]
    pub stopped_by: Option<String>,
    /// Human-readable reason the turn was stopped (for example, bead
    /// cancellation), when recorded on `done.json`.
    #[serde(default)]
    pub stop_reason: Option<String>,
    /// `true` for an automatic strand recovery that ended before it ran
    /// because its bead no longer needed it. The marker keeps `outcome:
    /// "completed"` so waits on the member resolve, but the run has no
    /// transcript and is never a session's last turn.
    #[serde(default)]
    pub strand_stood_down: bool,
    /// Project-scoped import journal key for transaction-gated history.
    #[serde(default)]
    pub imported_transaction_key: Option<String>,
    #[serde(default)]
    pub source_machine: Option<String>,
    #[serde(default)]
    pub imported_source_owner: Option<ImportedSourceOwnerWire>,
    #[serde(default)]
    pub status_label: Option<String>,
    /// Terminal monitor or gate-turn projection, folding the flat
    /// `monitor_*` / `gate_*` fields. `None` when the record is neither.
    /// Emits the canonical `agent_session_turn` key; each alias is a
    /// legacy sase-shell spelling.
    #[serde(default, alias = "agent_session_shell", alias = "family_shell")]
    pub agent_session_turn: Option<AgentSessionTurnWire>,
    #[serde(default)]
    pub monitor_diagnostic_manifest_ref: Option<String>,
    #[serde(default)]
    pub monitor_retained_log_ref: Option<String>,
    #[serde(default)]
    pub continuation_monitor_result_id: Option<String>,
    #[serde(default)]
    pub continuation_monitor_result_ref: Option<String>,
    #[serde(default)]
    pub continuation_node_ref: Option<String>,
    #[serde(default)]
    pub continuation_manifest_ref: Option<String>,
    #[serde(default)]
    pub continuation_budget_decision_path: Option<String>,
    #[serde(default)]
    pub monitor_followup_budget_decision_path: Option<String>,
    /// Auto-restart recovery state (`pending | deferred | launching |
    /// declined | launched`). In-flight states render as restarting.
    #[serde(default)]
    pub recovery: Option<AgentRecoveryWire>,
}

/// Bounded JSON value stored under `agent_meta.json::output_variables`.
///
/// The artifact scanner applies the reliability caps before a value reaches
/// this wire type. Keeping the public alias preserves the established export
/// name while allowing every JSON scalar and container shape.
pub type OutputVariableValue = Value;

/// Schema version for indexed output-variable history queries.
pub const AGENT_OUTPUT_VARIABLE_HISTORY_WIRE_SCHEMA_VERSION: u32 = 1;

fn default_output_variable_key_limit() -> u32 {
    20
}

fn default_output_variable_value_limit() -> u32 {
    5
}

/// Query knobs for grouped output-variable history.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentOutputVariableHistoryQueryWire {
    /// Exact project display names to include. Empty means every project.
    #[serde(default)]
    pub projects: Vec<String>,
    /// Agent-name globs to include. `hood.*` also matches the hood root.
    #[serde(default)]
    pub agents: Vec<String>,
    /// Variable-key globs to include.
    #[serde(default)]
    pub keys: Vec<String>,
    /// Case-insensitive substring matches over scalar text and canonical JSON.
    #[serde(default)]
    pub values: Vec<String>,
    /// Exact typed JSON value matches after canonical serialization.
    #[serde(default)]
    pub value_json: Vec<OutputVariableValue>,
    /// Inclusive lower artifact timestamp bound (`YYYYmmddHHMMSS`).
    #[serde(default)]
    pub since_timestamp: Option<String>,
    /// Inclusive upper artifact timestamp bound (`YYYYmmddHHMMSS`).
    #[serde(default)]
    pub until_timestamp: Option<String>,
    #[serde(default)]
    pub include_hidden: bool,
    /// Maximum keys returned. Zero means unlimited.
    #[serde(default = "default_output_variable_key_limit")]
    pub key_limit: u32,
    /// Maximum distinct values returned per key. Zero means unlimited.
    #[serde(default = "default_output_variable_value_limit")]
    pub value_limit: u32,
    /// Invert the normal recent-first key and value ordering.
    #[serde(default)]
    pub reverse: bool,
}

impl Default for AgentOutputVariableHistoryQueryWire {
    fn default() -> Self {
        Self {
            projects: Vec::new(),
            agents: Vec::new(),
            keys: Vec::new(),
            values: Vec::new(),
            value_json: Vec::new(),
            since_timestamp: None,
            until_timestamp: None,
            include_hidden: false,
            key_limit: default_output_variable_key_limit(),
            value_limit: default_output_variable_value_limit(),
            reverse: false,
        }
    }
}

/// Effective limit and truncation metadata for one history dimension.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentOutputVariableLimitWire {
    pub limit: u32,
    pub total_count: u64,
    pub returned_count: u64,
    pub truncated: bool,
}

/// One indexed output-variable occurrence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentOutputVariableOccurrenceWire {
    pub artifact_dir: String,
    pub project_name: String,
    pub workflow_dir_name: String,
    pub timestamp: String,
    #[serde(default)]
    pub agent_name: Option<String>,
    #[serde(default)]
    pub cl_name: Option<String>,
    pub key: String,
    pub value: OutputVariableValue,
    pub value_json: String,
    pub hidden: bool,
}

/// One distinct typed value for a variable key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentOutputVariableValueGroupWire {
    pub value: OutputVariableValue,
    pub value_json: String,
    pub occurrence_count: u64,
    pub agent_count: u64,
    pub agents: Vec<String>,
    pub projects: Vec<String>,
    pub first_seen_timestamp: String,
    pub last_seen_timestamp: String,
    pub newest: AgentOutputVariableOccurrenceWire,
}

/// Grouped history for one output-variable key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentOutputVariableKeyGroupWire {
    pub key: String,
    pub occurrence_count: u64,
    pub distinct_value_count: u64,
    pub values_limit: AgentOutputVariableLimitWire,
    pub values: Vec<AgentOutputVariableValueGroupWire>,
}

/// Grouped output-variable history returned by the artifact index.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentOutputVariableHistoryWire {
    pub schema_version: u32,
    pub index_path: String,
    pub query: AgentOutputVariableHistoryQueryWire,
    pub keys_limit: AgentOutputVariableLimitWire,
    pub groups: Vec<AgentOutputVariableKeyGroupWire>,
}

/// Schema version for output-variable selector parse and get queries.
pub const AGENT_OUTPUT_VARIABLE_SELECTOR_WIRE_SCHEMA_VERSION: u32 = 1;

fn default_output_variable_selector_limit() -> u32 {
    20
}

/// Scope of one output-variable selector.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OutputVariableSelectorScopeWire {
    Unscoped,
    Global,
    Exact { name: String },
    Hood { name: String },
}

/// One JSON-path step applied after an occurrence is selected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OutputVariableSelectorPathWire {
    Index { index: u64 },
    Key { key: String },
}

/// Parsed `sase var get` selector.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutputVariableSelectorWire {
    pub raw: String,
    pub scope: OutputVariableSelectorScopeWire,
    /// `None` means the key wildcard `*`.
    pub key: Option<String>,
    #[serde(default)]
    pub path: Vec<OutputVariableSelectorPathWire>,
}

/// Query knobs for selector-based output-variable retrieval.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentOutputVariableSelectorQueryWire {
    pub selectors: Vec<OutputVariableSelectorWire>,
    #[serde(default)]
    pub projects: Vec<String>,
    #[serde(default)]
    pub include_hidden: bool,
    /// Maximum matches returned from wildcard expansion. Zero is unlimited.
    #[serde(default = "default_output_variable_selector_limit")]
    pub limit: u32,
}

impl Default for AgentOutputVariableSelectorQueryWire {
    fn default() -> Self {
        Self {
            selectors: Vec::new(),
            projects: Vec::new(),
            include_hidden: false,
            limit: default_output_variable_selector_limit(),
        }
    }
}

/// One attributed selector match.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentOutputVariableSelectorMatchWire {
    pub selector: String,
    pub key: String,
    pub path: Vec<OutputVariableSelectorPathWire>,
    pub value: OutputVariableValue,
    pub value_json: String,
    pub artifact_dir: String,
    pub project_name: String,
    pub workflow_dir_name: String,
    pub timestamp: String,
    #[serde(default)]
    pub agent_name: Option<String>,
    #[serde(default)]
    pub cl_name: Option<String>,
    pub hidden: bool,
}

/// Selector matches returned by the artifact index.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentOutputVariableSelectorResultWire {
    pub schema_version: u32,
    pub index_path: String,
    pub query: AgentOutputVariableSelectorQueryWire,
    pub matches_limit: AgentOutputVariableLimitWire,
    pub matches: Vec<AgentOutputVariableSelectorMatchWire>,
}

/// Provenance of an imported run, copied from `imported_source_owner`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ImportedSourceOwnerWire {
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub machine_name: String,
}

/// Compact projection of `agent_meta.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AgentMetaWire {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub artifact_agent_id: Option<String>,
    #[serde(default)]
    pub artifact_source_dir: Option<String>,
    #[serde(default, alias = "patch_name")]
    pub changespec_name: Option<String>,
    #[serde(default)]
    pub cl_name: Option<String>,
    #[serde(default)]
    pub bead_id: Option<String>,
    #[serde(default)]
    pub plan_path: Option<String>,
    #[serde(default)]
    pub sdd_prompt_path: Option<String>,
    #[serde(default)]
    pub sdd_plan_path: Option<String>,
    #[serde(default)]
    pub epic_plan_ref: Option<String>,
    #[serde(default)]
    pub question_request_path: Option<String>,
    #[serde(default)]
    pub question_response_path: Option<String>,
    #[serde(default)]
    pub question_session_id: Option<String>,
    #[serde(default)]
    pub epic_bead_id: Option<String>,
    #[serde(default)]
    pub phase_bead_id: Option<String>,
    #[serde(default, alias = "commit_patch_name")]
    pub commit_changespec_name: Option<String>,
    #[serde(default)]
    pub commit_entry_id: Option<String>,
    #[serde(default)]
    pub commit_result: Option<String>,
    #[serde(default)]
    pub commit_diff_path: Option<String>,
    #[serde(default)]
    pub parent_agent_timestamp: Option<String>,
    #[serde(default)]
    pub parent_agent_name: Option<String>,
    #[serde(default)]
    pub workflow_name: Option<String>,
    #[serde(default)]
    pub agent_clan: Option<String>,
    #[serde(default)]
    pub agent_clan_generation: Option<String>,
    #[serde(default)]
    pub clan_tribe: Option<String>,
    #[serde(default)]
    pub clan_summary: Option<String>,
    #[serde(default, alias = "agent_family")]
    pub agent_session: Option<String>,
    #[serde(default, alias = "agent_family_role")]
    pub agent_session_role: Option<String>,
    #[serde(default, alias = "agent_family_parallel")]
    pub agent_session_parallel: bool,
    #[serde(default)]
    pub source_machine: Option<String>,
    #[serde(default)]
    pub imported_source_owner: Option<ImportedSourceOwnerWire>,
    #[serde(default)]
    pub plan_chain_root: bool,
    #[serde(default, alias = "tag")]
    pub tribe: Option<String>,
    #[serde(default)]
    pub agent_tab: Option<String>,
    #[serde(default)]
    pub agent_tab_source: Option<String>,
    #[serde(default)]
    pub output_variables: BTreeMap<String, OutputVariableValue>,
    #[serde(default)]
    pub output_path: Option<String>,
    #[serde(default)]
    pub pid: Option<i64>,
    #[serde(default)]
    pub process_identity: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub llm_provider: Option<String>,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub model_alias: Option<String>,
    #[serde(default)]
    pub model_alias_trail: Vec<String>,
    #[serde(default)]
    pub model_alias_origin: Option<String>,
    #[serde(default)]
    pub vcs_provider: Option<String>,
    #[serde(default)]
    pub role_suffix: Option<String>,
    #[serde(default)]
    pub parent_timestamp: Option<String>,
    #[serde(default)]
    pub workspace_num: Option<i64>,
    #[serde(default)]
    pub workspace_dir: Option<String>,
    #[serde(default)]
    pub linked_repos: Vec<Map<String, Value>>,
    #[serde(default)]
    pub approve: bool,
    #[serde(default)]
    pub auto_approve_plan_action: Option<String>,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub plan: bool,
    #[serde(default)]
    pub plan_approved: bool,
    #[serde(default)]
    pub plan_action: Option<String>,
    #[serde(default)]
    pub plan_committed: Option<bool>,
    #[serde(default)]
    pub wait_for: Vec<String>,
    #[serde(default)]
    pub wait_for_beads: Vec<String>,
    #[serde(default)]
    pub wait_for_hoods: Vec<String>,
    #[serde(default)]
    pub wait_duration: Option<f64>,
    #[serde(default)]
    pub wait_until: Option<String>,
    #[serde(default)]
    pub wait_priority: Option<i64>,
    #[serde(default)]
    pub queue_capacity: Option<i64>,
    #[serde(default)]
    pub queue_capacity_explicit: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_capacity_multiplier: Option<f64>,
    #[serde(default, skip_serializing)]
    pub(crate) wait_runners: Option<i64>,
    #[serde(default, skip_serializing)]
    pub(crate) wait_runners_explicit: bool,
    #[serde(default)]
    pub queue_weight: Option<f64>,
    #[serde(default)]
    pub queue_weight_explicit: bool,
    #[serde(default)]
    pub queue_weight_invalid: bool,
    #[serde(default)]
    pub queue_weight_error: Option<String>,
    #[serde(default)]
    pub monitor_queue_weight_overridden: bool,
    #[serde(default)]
    pub runner_claim_owner_key: Option<String>,
    #[serde(default)]
    pub wait_completed_at: Option<String>,
    #[serde(default)]
    pub plan_submitted_at: Vec<String>,
    #[serde(default)]
    pub epic_started_at: Option<String>,
    #[serde(default)]
    pub feedback_submitted_at: Vec<String>,
    #[serde(default)]
    pub questions_submitted_at: Vec<String>,
    #[serde(default)]
    pub retry_started_at: Vec<String>,
    #[serde(default)]
    pub run_started_at: Option<String>,
    #[serde(default)]
    pub stopped_at: Option<String>,
    #[serde(default)]
    pub retry_of_timestamp: Option<String>,
    #[serde(default)]
    pub retry_attempt: Option<i64>,
    #[serde(default)]
    pub retry_chain_root_timestamp: Option<String>,
    #[serde(default)]
    pub retried_as_timestamp: Option<String>,
    #[serde(default)]
    pub retry_terminal: bool,
    #[serde(default)]
    pub retry_error_category: Option<String>,
    /// Terminal monitor or gate-turn projection, folding the flat
    /// `monitor_*` / `gate_*` fields. `None` when the record is neither.
    /// Emits the canonical `agent_session_turn` key; each alias is a
    /// legacy sase-shell spelling.
    #[serde(default, alias = "agent_session_shell", alias = "family_shell")]
    pub agent_session_turn: Option<AgentSessionTurnWire>,
    #[serde(default)]
    pub monitor_diagnostic_manifest_ref: Option<String>,
    #[serde(default)]
    pub monitor_retained_log_ref: Option<String>,
    #[serde(default)]
    pub continuation_monitor_result_id: Option<String>,
    #[serde(default)]
    pub continuation_monitor_result_ref: Option<String>,
    #[serde(default)]
    pub continuation_node_ref: Option<String>,
    #[serde(default)]
    pub continuation_manifest_ref: Option<String>,
    #[serde(default)]
    pub continuation_budget_decision_path: Option<String>,
    #[serde(default)]
    pub monitor_followup_budget_decision_path: Option<String>,
    /// Member kind for this metadata record: `monitor` or `gate`. Emits
    /// the canonical `turn_kind` key; `shell_kind` is a legacy sase-shell
    /// spelling. A legacy `proc` input value is stored as `monitor`.
    #[serde(
        default,
        alias = "shell_kind",
        deserialize_with = "deserialize_turn_kind"
    )]
    pub turn_kind: Option<String>,
    #[serde(default)]
    pub proc_id: Option<String>,
    /// Tolerant finalizer-execution row summary from
    /// `agent_meta.json["finalizer_status"]` (plan §3.3 C5). Skipped when
    /// absent so existing scan payloads stay byte-stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finalizer_status: Option<FinalizerStatusSummaryWire>,
    /// Authoritative epics this run launched, from
    /// `agent_meta.json["created_epics"]` (`%wait for_epic` record phase).
    /// Additive serde-default and omitted when empty, so existing scan
    /// payloads stay byte-stable and no wire schema bump is needed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub created_epics: Vec<CreatedEpicWire>,
    /// Effective positive `%wait(for_epic=)` armed targets (`contract` phase).
    /// Additive serde-default and omitted when empty, so existing scan
    /// payloads stay byte-stable and no wire schema bump is needed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_for_epics_of: Vec<String>,
    /// Persisted epic-follow stages (`release` phase). Additive
    /// serde-default and omitted when empty, so existing scan payloads
    /// stay byte-stable and no wire schema bump is needed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_epic_follows: Vec<WaitEpicFollowEntryWire>,
    /// Raw `%auto` argument retained from directive extraction (live-meta
    /// `auto_approve_argument`). Trailing for the same key-order stability;
    /// additive serde-default and omitted when absent, so existing scan
    /// payloads stay byte-stable and no schema bump is needed. Lets status
    /// derivation tell a parked cross-tier gate (e.g. `%auto:tale` on an
    /// epic plan) apart from a covered bare `%auto`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_approve_argument: Option<String>,
    /// Core-owned autonomy record (`%auto` E1 `core_policy` phase).
    /// Trailing for the same key-order stability; additive serde-default
    /// and omitted when absent, so existing scan payloads stay
    /// byte-stable and no wire schema bump is needed. When present, the
    /// scanner derives the legacy `approve` / `auto_approve_plan_action`
    /// wire fields from it, so fleet facts and the gateway keep working
    /// when Python stops writing legacy keys.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autonomy: Option<crate::autonomy::AutonomyRecordWire>,
    /// Update-skew auto-restart provenance (`agent_meta.auto_restart`,
    /// written on replacement rows by the healer). Trailing for the same
    /// key-order stability; additive serde-default and omitted when
    /// absent, so existing scan payloads stay byte-stable and no schema
    /// bump is needed. Tolerant pass-through object for the Agents-tab
    /// provenance block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_restart: Option<Map<String, Value>>,
    /// Compact projection of bound turn waits (`wait_tui` phase). Filled
    /// from `wait_for_artifacts` and non-`history_only`
    /// `wait_for_fork_sources` records with `target: "turn"`. Additive
    /// serde-default and omitted when empty, so existing scan payloads
    /// stay byte-stable and no schema bump is needed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_turn_bindings: Vec<WaitTurnBindingWire>,
    /// Identity-only wait targets (`wire` phase). Projected from
    /// `wait_for_artifacts` records with a non-empty `artifact_dir`.
    /// Additive serde-default and omitted when empty, so existing scan
    /// payloads stay byte-stable and no schema bump is needed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_identity_targets: Vec<WaitIdentityTargetWire>,
    /// Immutable provenance for a bare `%wait`. When the meta has no
    /// `bare_wait` the scanner synthesizes `previous_prompt` from
    /// `batch_predecessor_context`. Additive serde-default and omitted
    /// when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bare_wait: Option<BareWaitWire>,
    /// Escalation ancestry (`agent_meta.escalation_lineage`). Trailing
    /// additive serde-default and omitted when absent, so existing scan
    /// payloads stay byte-stable and no schema bump is needed. Compact
    /// list projection copies this through so the Agents-tab chip does
    /// not reopen `agent_meta.json`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalation_lineage: Option<Map<String, Value>>,
    /// Who authored the launch prompt (`agent_meta.prompt_origin`:
    /// `typed`, `generated`, or `unknown`). Trailing additive
    /// serde-default and omitted when absent, so existing scan payloads
    /// stay byte-stable and no schema bump is needed. Index rows written
    /// before this field existed simply have no origin.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_origin: Option<String>,
    /// Bead this turn was launched for (`agent_meta.launch_bead_id`), kept
    /// by every later turn of its session. Unlike `bead_id` it never means
    /// the turn is assigned to the bead. Trailing additive serde-default
    /// and omitted when absent, so existing scan payloads stay byte-stable
    /// and no scan schema bump is needed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_bead_id: Option<String>,
    /// Close event already in force on the launch bead at launch
    /// (`agent_meta.launch_bead_close_event`). Additive like
    /// `launch_bead_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_bead_close_event: Option<String>,
    /// Start-time model choice and explanation, preserved as written by
    /// the runner. Older rows omit it, including in the compact projection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_pacing: Option<Map<String, Value>>,
    /// Role whose queue settings this turn runs under
    /// (`agent_meta.agent_role`), such as `worker`. Additive and omitted
    /// when absent, so existing scan payloads stay byte-stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_role: Option<String>,
    /// Role that this turn asked for while it ran, preserved as written
    /// (`agent_meta.role_grant`). Additive like `agent_role`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_grant: Option<Map<String, Value>>,
    /// Queue fields that the prompt gave to each role, preserved as written
    /// (`agent_meta.queue_roles`). Additive like `agent_role`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_roles: Option<Map<String, Value>>,
    /// Urgency level saved for this agent's session
    /// (`agent_meta.urgency_level`). Additive like `agent_role`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency_level: Option<u32>,
    /// Who set that level: `typed` or `job`. Additive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency_source: Option<String>,
    /// Capacity setting this turn took from its role
    /// (`agent_meta.role_capacity`): `role` plus `queue_capacity` or
    /// `queue_capacity_multiplier`. Kept apart from the `queue_capacity*`
    /// keys, which mean that someone typed the limit. Additive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_capacity: Option<Map<String, Value>>,
}

/// One entry of `agent_meta.json`'s `created_epics` record.
///
/// Authoritative run → epic entry written by `sase bead work` when it
/// materializes an epic-tier plan bead on the run's behalf. `via` is
/// `host_launch` or `agent_command`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CreatedEpicWire {
    #[serde(default)]
    pub bead_id: String,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub plan_ref: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub via: Option<String>,
}

/// One persisted `wait_epic_follows` stage entry.
///
/// Written by the epic-follow release phase when an armed
/// `%wait(for_epic=)` target reaches `launching`, `following`, or
/// `blocked`. `added_bead_ids` holds only the epic ids this promotion
/// appended to `wait_for_beads` for that target.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WaitEpicFollowEntryWire {
    #[serde(default)]
    pub target: String,
    #[serde(default)]
    pub state: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub epic_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_bead_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub members: Vec<String>,
    #[serde(default)]
    pub since: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_command: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_epic_ids: Vec<String>,
}

/// One bound turn wait, projected for TUI display (`wait_tui` phase).
///
/// `name` is the authored wait name (`requested`, else `name`).
/// `turn_name` is the pinned member captured at bind time.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WaitTurnBindingWire {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub turn_name: String,
}

/// One identity-only wait target, projected for TUI display (`wire`
/// phase).
///
/// `artifact_dir` is required and non-empty. Optional label fields are
/// omitted when absent. Projected from `wait_for_artifacts` records
/// that have a non-empty `artifact_dir`; `history_only` records are
/// skipped. Additive serde-default so existing scan payloads stay
/// byte-stable and no schema bump is needed.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WaitIdentityTargetWire {
    #[serde(default)]
    pub artifact_dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// Immutable provenance for a bare `%wait` (`previous_prompt` or
/// `latest_named`). Unknown `rule` values are dropped by readers. At
/// least one of `name` / `artifact_dir` is present. Additive
/// serde-default and omitted when absent, so no schema bump is needed.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct BareWaitWire {
    #[serde(default)]
    pub rule: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
}

/// Runner that executed the finalizer phase (plan §3.3 C5).
///
/// Strings and numbers only; every field has a default so partial
/// summaries degrade instead of failing the scan.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FinalizerStatusRunnerWire {
    #[serde(default)]
    pub pid: Option<i64>,
    #[serde(default)]
    pub identity: Option<String>,
}

/// One finalizer instance entry of the row summary (plan §3.3 C5).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FinalizerStatusInstanceWire {
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub attempt: Option<i64>,
    #[serde(default)]
    pub max_attempts: Option<i64>,
    #[serde(default)]
    pub op: Option<String>,
    #[serde(default)]
    pub step: Option<String>,
    #[serde(default)]
    pub started_at: Option<f64>,
    #[serde(default)]
    pub finished_at: Option<f64>,
    #[serde(default)]
    pub headline: Option<String>,
    #[serde(default)]
    pub warnings: Option<i64>,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Row summary of finalizer execution (plan §3.3 C5).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct FinalizerStatusSummaryWire {
    #[serde(default)]
    pub schema_version: Option<i64>,
    #[serde(default)]
    pub phase: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub plan_digest: Option<String>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub started_at: Option<f64>,
    #[serde(default)]
    pub updated_at: Option<f64>,
    #[serde(default)]
    pub runner: Option<FinalizerStatusRunnerWire>,
    #[serde(default)]
    pub instances: Vec<FinalizerStatusInstanceWire>,
    #[serde(default)]
    pub instance_count: Option<i64>,
}

/// Deserialize `turn_kind` / `shell_kind`, storing a legacy `proc` input
/// as the canonical `monitor` value so a round trip emits `monitor`.
fn deserialize_turn_kind<'de, D>(
    deserializer: D,
) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    Ok(value.map(|kind| {
        if kind == "proc" {
            "monitor".to_string()
        } else {
            kind
        }
    }))
}

/// Whether a metadata turn kind denotes a monitor member.
///
/// Stored values use the canonical `monitor`; the legacy `proc` spelling
/// still reads as a monitor.
pub fn turn_kind_is_monitor(kind: Option<&str>) -> bool {
    matches!(kind, Some("proc") | Some("monitor"))
}

impl AgentMetaWire {
    pub fn normalize_queue_capacity_aliases(&mut self) {
        let (capacity, explicit) =
            crate::queue_directive::resolve_queue_capacity(
                self.queue_capacity,
                self.wait_runners.take(),
                self.queue_capacity_explicit,
                self.wait_runners_explicit,
            );
        self.queue_capacity = capacity;
        self.queue_capacity_explicit = explicit;
        self.wait_runners_explicit = false;
    }
}

/// Monitor-only fields of a `agent_session_turn` record.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AgentSessionTurnMonitorWire {
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub cwd: Option<String>,
    #[serde(default)]
    pub exit_code: Option<i64>,
    #[serde(default)]
    pub starter_agent: Option<String>,
    #[serde(default)]
    pub tail_lines: Option<i64>,
    #[serde(default)]
    pub pgid: Option<i64>,
    #[serde(default)]
    pub supervisor_identity: Option<String>,
    #[serde(default)]
    pub settled: bool,
    #[serde(default)]
    pub idle_timeout_seconds: Option<f64>,
}

/// Persisted execution-failure facts for a gate-turn member.
///
/// Mirrors `sase.gate_turn.execution_failure.build_gate_execution_failure`:
/// the current pre-response failure plus recovery commands. `None` on the
/// gate wire means no current failure; terminal members ignore stale data.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GateExecutionFailureWire {
    #[serde(default)]
    pub stage: Option<String>,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub error_record: Option<String>,
    #[serde(default)]
    pub error_report_path: Option<String>,
    #[serde(default)]
    pub acceptance_id: Option<String>,
    #[serde(default)]
    pub attempt_id: Option<String>,
    #[serde(default)]
    pub outcome_id: Option<String>,
    #[serde(default)]
    pub at_unix: Option<f64>,
    #[serde(default)]
    pub resume_command: Option<String>,
    #[serde(default)]
    pub restart_command: Option<String>,
    #[serde(default)]
    pub cancel_command: Option<String>,
    #[serde(default)]
    pub recovery_actions: Option<String>,
    #[serde(default)]
    pub bundle_path: Option<String>,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub request_kind: Option<String>,
    #[serde(default)]
    pub resurfaced: bool,
    #[serde(default)]
    pub resurfaced_at: Option<String>,
}

/// Gate-only fields of a `agent_session_turn` record.
///
/// `kind` here is the gate's own flavor (e.g. `"approval"`), not the
/// `AgentSessionTurnWire::kind` discriminator.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AgentSessionTurnGateWire {
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub accent: Option<String>,
    #[serde(default)]
    pub creator_agent: Option<String>,
    #[serde(default)]
    pub next_fork: Option<String>,
    #[serde(default)]
    pub workspace_policy: Option<String>,
    #[serde(default)]
    pub bundle_path: Option<String>,
    #[serde(default)]
    pub notification_id: Option<String>,
    #[serde(default)]
    pub decision_path: Option<String>,
    #[serde(default)]
    pub claim_holder_pid: Option<i64>,
    /// Current pre-response execution failure, if any. Old records omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<GateExecutionFailureWire>,
}

/// One durable agent-session-turn member: a monitor or a gate, never both.
///
/// `kind` discriminates `"monitor"` / `"gate"`. The fields below `kind` are
/// the ones both turns carry (mirroring the two flat `monitor_*` /
/// `gate_*` prefixes they replace); `monitor` / `gate` hold whichever
/// kind's own fields, with the other left `None`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AgentSessionTurnWire {
    #[serde(default)]
    pub kind: String,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub start_status: Option<String>,
    #[serde(default)]
    pub stop_status: Option<String>,
    #[serde(default)]
    pub timeout_seconds: Option<f64>,
    #[serde(default)]
    pub elapsed_seconds: Option<f64>,
    #[serde(default)]
    pub output_path: Option<String>,
    #[serde(default)]
    pub output_truncated: bool,
    #[serde(default)]
    pub request_fingerprint: Option<String>,
    #[serde(default)]
    pub next_action: Option<String>,
    #[serde(default)]
    pub next_output: Option<String>,
    #[serde(default)]
    pub next_model: Option<String>,
    #[serde(default)]
    pub completion_ref: Option<String>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub policy_digest: Option<String>,
    #[serde(default)]
    pub followup_agent: Option<String>,
    #[serde(default)]
    pub followup_outcome: Option<String>,
    #[serde(default)]
    pub followup_error: Option<String>,
    #[serde(default)]
    pub followup_degraded_reason: Option<String>,
    #[serde(default)]
    pub followup_prompt_path: Option<String>,
    #[serde(default)]
    pub followup_attempt_id: Option<String>,
    #[serde(default)]
    pub followup_attempt_fingerprint: Option<String>,
    #[serde(default)]
    pub followup_attempt_stage: Option<String>,
    #[serde(default)]
    pub followup_error_stage: Option<String>,
    #[serde(default)]
    pub followup_error_type: Option<String>,
    #[serde(default)]
    pub host_completion_status: Option<String>,
    #[serde(default)]
    pub host_completion_message: Option<String>,
    #[serde(default)]
    pub host_completion_reason: Option<String>,
    #[serde(default)]
    pub monitor: Option<AgentSessionTurnMonitorWire>,
    #[serde(default)]
    pub gate: Option<AgentSessionTurnGateWire>,
}

/// Compact projection of `running.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunningMarkerWire {
    #[serde(default)]
    pub pid: Option<i64>,
    #[serde(default)]
    pub process_identity: Option<String>,
    #[serde(default)]
    pub cl_name: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub llm_provider: Option<String>,
    #[serde(default)]
    pub vcs_provider: Option<String>,
    #[serde(default)]
    pub workspace_dir: Option<String>,
}

/// Compact projection of `waiting.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WaitingMarkerWire {
    #[serde(default)]
    pub waiting_for: Vec<String>,
    #[serde(default)]
    pub wait_for_beads: Vec<String>,
    #[serde(default)]
    pub wait_for_hoods: Vec<String>,
    #[serde(default)]
    pub wait_duration: Option<f64>,
    #[serde(default)]
    pub wait_until: Option<String>,
    #[serde(default)]
    pub queue_capacity: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_capacity_multiplier: Option<f64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub queue_capacity_from_role: bool,
    /// The urgency level that this agent follows. Its limit and priority above
    /// are then only the last ones, where the two flags say so.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency_level: Option<u32>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub urgency_capacity: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub urgency_priority: bool,
    #[serde(default)]
    pub wait_priority: Option<i64>,
    #[serde(default)]
    pub queue_weight: Option<f64>,
    #[serde(default)]
    pub queue_weight_explicit: bool,
    #[serde(default)]
    pub queue_weight_invalid: bool,
    #[serde(default)]
    pub queue_weight_error: Option<String>,
    #[serde(default)]
    pub wait_priority_explicit: Option<bool>,
    #[serde(default)]
    pub queue_capacity_explicit: bool,
    #[serde(default, skip_serializing)]
    pub(crate) wait_runners: Option<i64>,
    #[serde(default, skip_serializing)]
    pub(crate) wait_runners_explicit: bool,
    #[serde(default)]
    pub slot_requested_at: Option<String>,
    #[serde(default)]
    pub eligible_since: Option<String>,
    /// Effective positive `%wait(for_epic=)` armed targets (`contract` phase).
    /// Additive serde-default and omitted when empty, so existing scan
    /// payloads stay byte-stable and no wire schema bump is needed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_for_epics_of: Vec<String>,
    /// Persisted epic-follow stages (`release` phase). Trailing for the
    /// same key-order stability; additive serde-default and omitted when
    /// empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_epic_follows: Vec<WaitEpicFollowEntryWire>,
    /// Compact projection of bound turn waits (`wait_tui` phase). Trailing
    /// for the same key-order stability; additive serde-default and
    /// omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_turn_bindings: Vec<WaitTurnBindingWire>,
    /// Identity-only wait targets (`wire` phase). Trailing for the same
    /// key-order stability; additive serde-default and omitted when
    /// empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wait_identity_targets: Vec<WaitIdentityTargetWire>,
}

impl WaitingMarkerWire {
    pub fn normalize_queue_capacity_aliases(&mut self) {
        let (capacity, explicit) =
            crate::queue_directive::resolve_queue_capacity(
                self.queue_capacity,
                self.wait_runners.take(),
                self.queue_capacity_explicit,
                self.wait_runners_explicit,
            );
        self.queue_capacity = capacity;
        self.queue_capacity_explicit = explicit;
        self.wait_runners_explicit = false;
    }
}

/// Compact projection of `pending_question.json`.
///
/// The marker is written by `handle_questions_flow()` immediately before the
/// response-wait poll loop and removed on every loop exit path. Its presence
/// is the authoritative signal that the agent is currently blocked on user
/// input, independent of the corresponding `UserQuestion` notification's
/// dismissed/read state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingQuestionMarkerWire {
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub request_path: Option<String>,
    #[serde(default)]
    pub submitted_at: Option<String>,
}

/// One step entry from `workflow_state.json`'s `steps` array.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowStepStateWire {
    pub name: String,
    pub status: String,
    #[serde(default)]
    pub output: Option<Map<String, Value>>,
    #[serde(default)]
    pub output_types: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub traceback: Option<String>,
}

impl Default for WorkflowStepStateWire {
    fn default() -> Self {
        Self {
            name: String::new(),
            status: "pending".to_string(),
            output: None,
            output_types: None,
            error: None,
            traceback: None,
        }
    }
}

/// Compact projection of `workflow_state.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WorkflowStateWire {
    pub workflow_name: String,
    #[serde(default)]
    pub cl_name: Option<String>,
    pub status: String,
    #[serde(default)]
    pub pid: Option<i64>,
    #[serde(default)]
    pub appears_as_agent: bool,
    #[serde(default)]
    pub is_anonymous: bool,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub current_step_index: i64,
    #[serde(default)]
    pub start_time: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub traceback: Option<String>,
    #[serde(default)]
    pub activity: Option<String>,
    #[serde(default)]
    pub pdf_status: Option<Map<String, Value>>,
    #[serde(default)]
    pub steps: Vec<WorkflowStepStateWire>,
}

impl Default for WorkflowStateWire {
    fn default() -> Self {
        Self {
            workflow_name: "unknown".to_string(),
            cl_name: None,
            status: "running".to_string(),
            pid: None,
            appears_as_agent: false,
            is_anonymous: false,
            hidden: false,
            current_step_index: 0,
            start_time: None,
            error: None,
            traceback: None,
            activity: None,
            pdf_status: None,
            steps: Vec::new(),
        }
    }
}

/// Compact projection of one `prompt_step_*.json` marker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PromptStepMarkerWire {
    pub file_name: String,
    pub workflow_name: String,
    pub step_name: String,
    pub step_type: String,
    #[serde(default)]
    pub step_source: Option<String>,
    #[serde(default)]
    pub step_index: Option<i64>,
    #[serde(default)]
    pub total_steps: Option<i64>,
    #[serde(default)]
    pub parent_step_index: Option<i64>,
    #[serde(default)]
    pub parent_total_steps: Option<i64>,
    pub status: String,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub is_pre_prompt_step: bool,
    #[serde(default)]
    pub embedded_workflow_name: Option<String>,
    #[serde(default)]
    pub artifacts_dir: Option<String>,
    #[serde(default)]
    pub diff_path: Option<String>,
    #[serde(default)]
    pub response_path: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub traceback: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub llm_provider: Option<String>,
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub model_alias: Option<String>,
    #[serde(default)]
    pub model_alias_trail: Vec<String>,
    #[serde(default)]
    pub model_alias_origin: Option<String>,
    #[serde(default)]
    pub output: Option<Map<String, Value>>,
    #[serde(default)]
    pub output_types: Option<BTreeMap<String, String>>,
}

/// Compact projection of `plan_path.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanPathMarkerWire {
    #[serde(default)]
    pub plan_path: Option<String>,
}

/// Compact projection of one launch-boundary `macros.json` entry,
/// deduplicated by name.
///
/// The Rust type is macro-named; stored `record_json` may still carry the
/// legacy `used_xprompts` key (see `AgentArtifactRecordWire`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsedMacroWire {
    pub name: String,
    pub kind: String,
    #[serde(default)]
    pub tags: Vec<String>,
    pub references: u64,
}

/// Payload shape for an indexed artifact record.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum AgentArtifactRecordShapeWire {
    #[default]
    Full,
    List,
}

impl AgentArtifactRecordShapeWire {
    pub fn is_full(&self) -> bool {
        *self == Self::Full
    }
}

/// One artifact directory's parsed markers.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentArtifactRecordWire {
    pub project_name: String,
    pub project_dir: String,
    pub project_file: String,
    pub workflow_dir_name: String,
    pub artifact_dir: String,
    pub timestamp: String,
    #[serde(default)]
    pub agent_meta: Option<AgentMetaWire>,
    #[serde(default)]
    pub done: Option<DoneMarkerWire>,
    #[serde(default)]
    pub running: Option<RunningMarkerWire>,
    #[serde(default)]
    pub waiting: Option<WaitingMarkerWire>,
    #[serde(default)]
    pub pending_question: Option<PendingQuestionMarkerWire>,
    #[serde(default)]
    pub workflow_state: Option<WorkflowStateWire>,
    #[serde(default)]
    pub plan_path: Option<PlanPathMarkerWire>,
    #[serde(default)]
    pub prompt_steps: Vec<PromptStepMarkerWire>,
    #[serde(default)]
    pub raw_prompt_snippet: Option<String>,
    #[serde(default, rename = "used_macros", alias = "used_xprompts")]
    // legacy xprompt spelling
    pub used_macros: Vec<UsedMacroWire>,
    #[serde(default)]
    pub has_done_marker: bool,
    #[serde(
        default,
        skip_serializing_if = "AgentArtifactRecordShapeWire::is_full"
    )]
    pub record_shape: AgentArtifactRecordShapeWire,
}

impl AgentArtifactRecordWire {
    pub fn normalize_queue_capacity_aliases(&mut self) {
        if let Some(meta) = &mut self.agent_meta {
            meta.normalize_queue_capacity_aliases();
        }
        if let Some(waiting) = &mut self.waiting {
            waiting.normalize_queue_capacity_aliases();
        }
    }
}

/// Deserialize a cached scan record, accepting canonical, legacy, and dual
/// capacity spellings without duplicate-field errors.
pub fn decode_agent_artifact_record_json(
    record_json: &str,
) -> Result<AgentArtifactRecordWire, String> {
    let mut value: serde_json::Value =
        serde_json::from_str(record_json).map_err(|err| err.to_string())?;
    crate::queue_directive::merge_queue_capacity_aliases_in_scan_record(
        &mut value,
    );
    let mut record: AgentArtifactRecordWire =
        serde_json::from_value(value).map_err(|err| err.to_string())?;
    record.normalize_queue_capacity_aliases();
    Ok(record)
}

/// Authoritative resolved attributes for one represented clan generation.
///
/// These values are semantic context for visible records, not additional
/// agent rows. Declaration sources may therefore be terminal, hidden, or
/// outside a bounded history window.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentClanContextWire {
    pub agent_clan: String,
    #[serde(default)]
    pub agent_clan_generation: Option<String>,
    #[serde(default)]
    pub clan_tribe: Option<String>,
    #[serde(default)]
    pub clan_summary: Option<String>,
    #[serde(default)]
    pub clan_tribe_source_launch_timestamp: Option<String>,
    #[serde(default)]
    pub clan_tribe_source_identity: Option<String>,
    #[serde(default)]
    pub clan_summary_source_launch_timestamp: Option<String>,
    #[serde(default)]
    pub clan_summary_source_identity: Option<String>,
}

/// Top-level snapshot returned by [`scan_agent_artifacts`].
///
/// [`scan_agent_artifacts`]: super::scan_agent_artifacts
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentArtifactScanWire {
    pub schema_version: u32,
    pub projects_root: String,
    pub options: AgentArtifactScanOptionsWire,
    pub stats: AgentArtifactScanStatsWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_window: Option<AgentArtifactIndexWindowWire>,
    #[serde(default)]
    pub records: Vec<AgentArtifactRecordWire>,
    #[serde(default)]
    pub clan_context: Vec<AgentClanContextWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_completeness: Option<AgentArtifactIndexCompletenessWire>,
}

/// A query snapshot that may omit records already owned by the consumer.
///
/// The generation is opaque and only certifies the exact index path, root,
/// query, options, and validated cached payload that produced it. When
/// `records_reused` is true, `snapshot` still contains current query, repair,
/// status, and clan facts, while `snapshot.records` is empty. Consumers may
/// reuse their own previously decoded records only when the returned
/// generation matches the one they supplied. This type deliberately carries
/// no Python object or shared mutable record handle.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentArtifactIndexReusableSnapshotWire {
    pub snapshot: AgentArtifactScanWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload_generation: Option<u64>,
    #[serde(default)]
    pub records_reused: bool,
}

/// Request for the shared gate-failure resurface eligibility decision.
///
/// Python gathers the facts (dismissal age from `dismissed_at` or legacy
/// first-observation, per-acceptance history, identity match, terminal and
/// visibility state) and calls
/// [`gate_failure_resurface_decision`] for the verdict, so every surface
/// shares one policy.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GateFailureResurfaceRequestWire {
    #[serde(default)]
    pub dismissed_age_seconds: f64,
    #[serde(default)]
    pub already_resurfaced: bool,
    #[serde(default)]
    pub already_visible: bool,
    #[serde(default)]
    pub receipt_matches: bool,
    #[serde(default)]
    pub is_terminal: bool,
}

/// Verdict for [`gate_failure_resurface_decision`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateFailureResurfaceDecisionWire {
    pub eligible: bool,
    pub reason: String,
}

/// Decide whether a dismissed gate-failure notification may resurface.
///
/// Shared policy: once per acceptance, only after a full hour since
/// dismissal, only when the journal receipt still names the same
/// acceptance, never on a terminal member, and never when the row is
/// already visible. A changed write is the only proof of restoration;
/// matching alone is not.
pub fn gate_failure_resurface_decision(
    request: &GateFailureResurfaceRequestWire,
) -> GateFailureResurfaceDecisionWire {
    if request.is_terminal {
        return GateFailureResurfaceDecisionWire {
            eligible: false,
            reason: "terminal".to_string(),
        };
    }
    if !request.receipt_matches {
        return GateFailureResurfaceDecisionWire {
            eligible: false,
            reason: "acceptance_changed".to_string(),
        };
    }
    if request.already_visible {
        return GateFailureResurfaceDecisionWire {
            eligible: false,
            reason: "already_visible".to_string(),
        };
    }
    if request.already_resurfaced {
        return GateFailureResurfaceDecisionWire {
            eligible: false,
            reason: "already_resurfaced".to_string(),
        };
    }
    if request.dismissed_age_seconds < 3600.0 {
        return GateFailureResurfaceDecisionWire {
            eligible: false,
            reason: "too_soon".to_string(),
        };
    }
    GateFailureResurfaceDecisionWire {
        eligible: true,
        reason: "eligible".to_string(),
    }
}

/// Return whether a gate member's persisted failure should project attention.
///
/// Terminal members never solicit recovery, even with stale failure data;
/// non-terminal members do exactly when a failure object is present.
/// `followup_needs_attention` is a separate signal and never implies
/// execution failure.
pub fn gate_failure_projects_attention(
    is_terminal: bool,
    has_failure: bool,
) -> bool {
    has_failure && !is_terminal
}

/// Return true iff `name` is one of the workflow folder names the
/// scanner walks. Matches `_supported_workflow_dir` in the Python facade.
pub fn is_supported_workflow_dir(name: &str) -> bool {
    if DONE_WORKFLOW_DIR_NAMES.contains(&name) {
        return true;
    }
    if WORKFLOW_STATE_DIR_NAMES.contains(&name) {
        return true;
    }
    for prefix in DONE_WORKFLOW_DIR_PREFIXES {
        if name.starts_with(prefix) {
            return true;
        }
    }
    for prefix in WORKFLOW_STATE_DIR_PREFIXES {
        if name.starts_with(prefix) {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agent_meta_wire_round_trips_every_monitor_field() {
        let meta = AgentMetaWire {
            name: Some("acme--mon".to_string()),
            agent_session_turn: Some(AgentSessionTurnWire {
                kind: "monitor".to_string(),
                id: Some("m4kq".to_string()),
                label: Some("just check-full".to_string()),
                reason: Some("Verify the refactor".to_string()),
                start_status: Some("MONITORING".to_string()),
                stop_status: Some("MONITORED".to_string()),
                timeout_seconds: Some(2_700.0),
                elapsed_seconds: None,
                state: Some("running".to_string()),
                output_path: Some("live_reply.md".to_string()),
                output_truncated: true,
                next_action: Some("Reply to the user.".to_string()),
                next_output: Some("tail".to_string()),
                next_model: Some("@small".to_string()),
                completion_ref: Some("cci:test".to_string()),
                profile: Some("verify".to_string()),
                policy_digest: Some("sha256:policy".to_string()),
                followup_agent: Some("acme--1".to_string()),
                request_fingerprint: Some("sha256:deadbeef".to_string()),
                followup_outcome: Some("launched-degraded".to_string()),
                followup_error: Some(
                    "workspace claim transfer failed".to_string(),
                ),
                followup_degraded_reason: Some(
                    "original claim already released".to_string(),
                ),
                followup_prompt_path: Some(
                    "artifacts/followup_prompt.md".to_string(),
                ),
                followup_attempt_id: None,
                followup_attempt_fingerprint: None,
                followup_attempt_stage: None,
                followup_error_stage: None,
                followup_error_type: None,
                host_completion_status: Some("finalizing".to_string()),
                host_completion_message: Some("running finalizers".to_string()),
                host_completion_reason: Some(
                    "verification succeeded".to_string(),
                ),
                monitor: Some(AgentSessionTurnMonitorWire {
                    command: Some("just check-full".to_string()),
                    cwd: Some("/home/bryan/workspaces/acme".to_string()),
                    exit_code: Some(1),
                    starter_agent: Some("acme--0".to_string()),
                    tail_lines: Some(200),
                    pgid: Some(4242),
                    supervisor_identity: Some("boot-abc123:98765".to_string()),
                    settled: true,
                    idle_timeout_seconds: Some(600.0),
                }),
                gate: None,
            }),
            ..Default::default()
        };

        let encoded = serde_json::to_value(&meta).unwrap();
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);
    }

    #[test]
    fn agent_meta_wire_without_monitor_fields_still_parses() {
        let old_record = serde_json::json!({
            "name": "pre-monitor-agent",
            "cl_name": "cl_alpha",
        });

        let decoded: AgentMetaWire =
            serde_json::from_value(old_record).unwrap();

        assert_eq!(decoded.name.as_deref(), Some("pre-monitor-agent"));
        assert_eq!(decoded.agent_session_turn, None);
        assert!(decoded.model_alias_trail.is_empty());
        assert_eq!(decoded.model_alias_origin, None);
    }

    #[test]
    fn agent_meta_wire_round_trips_every_gate_field() {
        let meta = AgentMetaWire {
            name: Some("acme--gate".to_string()),
            agent_session_turn: Some(AgentSessionTurnWire {
                kind: "gate".to_string(),
                id: Some("gate-1".to_string()),
                state: Some("pending".to_string()),
                start_status: Some("WAITING".to_string()),
                stop_status: Some("ANSWERED".to_string()),
                output_path: Some("gate.out".to_string()),
                output_truncated: true,
                next_action: Some("Resume after gate.".to_string()),
                next_output: Some("summary,details".to_string()),
                next_model: Some("@large".to_string()),
                completion_ref: None,
                profile: None,
                policy_digest: None,
                followup_agent: Some("acme--1".to_string()),
                followup_outcome: Some("launched".to_string()),
                followup_error: Some("claim moved late".to_string()),
                followup_degraded_reason: Some(
                    "workspace claim unavailable".to_string(),
                ),
                followup_prompt_path: Some(
                    "artifacts/gate_followup.md".to_string(),
                ),
                followup_attempt_id: None,
                followup_attempt_fingerprint: None,
                followup_attempt_stage: None,
                followup_error_stage: None,
                followup_error_type: None,
                host_completion_status: None,
                host_completion_message: None,
                host_completion_reason: None,
                elapsed_seconds: Some(12.5),
                label: Some("approval/gate-1".to_string()),
                reason: Some("Need owner approval".to_string()),
                timeout_seconds: Some(600.0),
                request_fingerprint: Some("sha256:cafe".to_string()),
                monitor: None,
                gate: Some(AgentSessionTurnGateWire {
                    kind: Some("approval".to_string()),
                    accent: Some("#0BCDEC".to_string()),
                    creator_agent: Some("acme--0".to_string()),
                    next_fork: Some("family".to_string()),
                    workspace_policy: Some("inherit".to_string()),
                    bundle_path: Some("gate_bundle.json".to_string()),
                    notification_id: Some("notif-1".to_string()),
                    decision_path: Some("gate_decision.md".to_string()),
                    claim_holder_pid: None,
                    failure: None,
                }),
            }),
            turn_kind: Some("gate".to_string()),
            proc_id: Some("proc-gate".to_string()),
            ..Default::default()
        };

        let encoded = serde_json::to_value(&meta).unwrap();
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);
    }

    #[test]
    fn agent_meta_wire_without_gate_fields_still_parses() {
        let old_record = serde_json::json!({
            "name": "pre-gate-agent",
            "cl_name": "cl_alpha",
        });

        let decoded: AgentMetaWire =
            serde_json::from_value(old_record).unwrap();

        assert_eq!(decoded.name.as_deref(), Some("pre-gate-agent"));
        assert_eq!(decoded.agent_session_turn, None);
        assert_eq!(decoded.turn_kind, None);
        assert_eq!(decoded.proc_id, None);
    }

    #[test]
    fn agent_meta_wire_accepts_legacy_spellings_but_emits_canonical() {
        let legacy: AgentMetaWire = serde_json::from_value(serde_json::json!({
            "agent_family": "fam",
            "agent_family_role": "monitor",
            "family_shell": {"kind": "monitor"},
        }))
        .unwrap();
        let new: AgentMetaWire = serde_json::from_value(serde_json::json!({
            "agent_session": "fam",
            "agent_session_role": "monitor",
            "agent_session_turn": {"kind": "monitor"},
        }))
        .unwrap();
        assert_eq!(new, legacy);
        assert_eq!(new.agent_session.as_deref(), Some("fam"));
        assert_eq!(new.agent_session_role.as_deref(), Some("monitor"));
        let encoded = serde_json::to_value(&new).unwrap();
        assert_eq!(encoded["agent_session"], "fam");
        assert_eq!(encoded["agent_session_role"], "monitor");
        assert!(encoded.get("agent_family").is_none());
        assert!(encoded.get("agent_family_role").is_none());
        assert_eq!(encoded["agent_session_turn"]["kind"], "monitor");
        assert!(encoded.get("agent_session_shell").is_none());
        assert!(encoded.get("family_shell").is_none());
    }

    #[test]
    fn agent_meta_wire_accepts_all_three_member_keys_but_emits_canonical() {
        let from_turn: AgentMetaWire =
            serde_json::from_value(serde_json::json!({
                "agent_session_turn": {"kind": "gate", "id": "g1"},
            }))
            .unwrap();
        let from_shell: AgentMetaWire =
            serde_json::from_value(serde_json::json!({
                "agent_session_shell": {"kind": "gate", "id": "g1"},
            }))
            .unwrap();
        let from_family: AgentMetaWire =
            serde_json::from_value(serde_json::json!({
                "family_shell": {"kind": "gate", "id": "g1"},
            }))
            .unwrap();
        assert_eq!(from_turn, from_shell);
        assert_eq!(from_turn, from_family);
        let member = from_turn.agent_session_turn.as_ref().unwrap();
        assert_eq!(member.kind, "gate");
        assert_eq!(member.id.as_deref(), Some("g1"));
        let encoded = serde_json::to_value(&from_turn).unwrap();
        assert_eq!(encoded["agent_session_turn"]["kind"], "gate");
        assert_eq!(encoded["agent_session_turn"]["id"], "g1");
        assert!(encoded.get("agent_session_shell").is_none());
        assert!(encoded.get("family_shell").is_none());
    }

    #[test]
    fn done_marker_wire_accepts_all_three_member_keys_but_emits_canonical() {
        let from_turn: DoneMarkerWire =
            serde_json::from_value(serde_json::json!({
                "outcome": "gated",
                "agent_session_turn": {"kind": "gate", "id": "g1"},
            }))
            .unwrap();
        let from_shell: DoneMarkerWire =
            serde_json::from_value(serde_json::json!({
                "outcome": "gated",
                "agent_session_shell": {"kind": "gate", "id": "g1"},
            }))
            .unwrap();
        assert_eq!(from_turn, from_shell);
        let encoded = serde_json::to_value(&from_turn).unwrap();
        assert_eq!(encoded["agent_session_turn"]["kind"], "gate");
        assert!(encoded.get("agent_session_shell").is_none());
    }

    #[test]
    fn agent_meta_wire_maps_legacy_proc_turn_kind_to_monitor() {
        let from_legacy_proc: AgentMetaWire =
            serde_json::from_value(serde_json::json!({
                "shell_kind": "proc",
            }))
            .unwrap();
        let from_new_monitor: AgentMetaWire =
            serde_json::from_value(serde_json::json!({
                "turn_kind": "monitor",
            }))
            .unwrap();
        let from_gate: AgentMetaWire =
            serde_json::from_value(serde_json::json!({
                "turn_kind": "gate",
            }))
            .unwrap();
        assert_eq!(from_legacy_proc.turn_kind.as_deref(), Some("monitor"));
        assert_eq!(from_new_monitor.turn_kind.as_deref(), Some("monitor"));
        assert_eq!(from_new_monitor, from_legacy_proc);
        assert_eq!(from_gate.turn_kind.as_deref(), Some("gate"));
        assert!(turn_kind_is_monitor(from_new_monitor.turn_kind.as_deref()));
        assert!(turn_kind_is_monitor(Some("proc")));
        assert!(turn_kind_is_monitor(Some("monitor")));
        assert!(!turn_kind_is_monitor(from_gate.turn_kind.as_deref()));
        assert!(!turn_kind_is_monitor(None));
        let encoded = serde_json::to_value(&from_new_monitor).unwrap();
        assert_eq!(encoded["turn_kind"], "monitor");
        assert!(encoded.get("shell_kind").is_none());
        let encoded_gate = serde_json::to_value(&from_gate).unwrap();
        assert_eq!(encoded_gate["turn_kind"], "gate");
    }

    #[test]
    fn agent_meta_wire_round_trips_alias_trail_and_origin() {
        let meta = AgentMetaWire {
            name: Some("trail-agent".to_string()),
            model_alias: Some("coder".to_string()),
            model_alias_trail: vec!["coder".to_string(), "large".to_string()],
            model_alias_origin: Some("directive".to_string()),
            ..Default::default()
        };

        let encoded = serde_json::to_value(&meta).unwrap();
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);
        assert_eq!(
            decoded.model_alias_trail,
            vec!["coder".to_string(), "large".to_string()]
        );
        assert_eq!(decoded.model_alias_origin.as_deref(), Some("directive"));
    }

    #[test]
    fn prompt_step_marker_wire_defaults_absent_alias_trail() {
        let old_record = serde_json::json!({
            "file_name": "prompt_step_001_plan.json",
            "workflow_name": "wf",
            "step_name": "plan",
            "step_type": "agent",
            "status": "completed",
            "model_alias": "medium",
        });

        let decoded: PromptStepMarkerWire =
            serde_json::from_value(old_record).unwrap();

        assert_eq!(decoded.model_alias.as_deref(), Some("medium"));
        assert!(decoded.model_alias_trail.is_empty());
        assert_eq!(decoded.model_alias_origin, None);
    }

    #[test]
    fn prompt_step_marker_wire_round_trips_alias_trail_and_origin() {
        let step = PromptStepMarkerWire {
            file_name: "prompt_step_001_plan.json".to_string(),
            workflow_name: "wf".to_string(),
            step_name: "plan".to_string(),
            step_type: "agent".to_string(),
            step_source: None,
            step_index: Some(1),
            total_steps: Some(2),
            parent_step_index: None,
            parent_total_steps: None,
            status: "completed".to_string(),
            hidden: false,
            is_pre_prompt_step: false,
            embedded_workflow_name: None,
            artifacts_dir: None,
            diff_path: None,
            response_path: None,
            error: None,
            traceback: None,
            model: Some("claude-opus".to_string()),
            llm_provider: Some("claude".to_string()),
            reasoning_effort: Some("high".to_string()),
            model_alias: Some("coder".to_string()),
            model_alias_trail: vec!["coder".to_string(), "large".to_string()],
            model_alias_origin: Some("default_model".to_string()),
            output: None,
            output_types: None,
        };

        let encoded = serde_json::to_value(&step).unwrap();
        let decoded: PromptStepMarkerWire =
            serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, step);
    }

    #[test]
    fn done_marker_wire_round_trips_every_monitor_field() {
        let done = DoneMarkerWire {
            outcome: Some("monitored".to_string()),
            status_label: Some("MONITORED".to_string()),
            monitor_diagnostic_manifest_ref: Some("artifact:diag".to_string()),
            monitor_retained_log_ref: Some("artifact:log".to_string()),
            continuation_monitor_result_id: Some("result-1".to_string()),
            continuation_monitor_result_ref: Some(
                "artifact:result".to_string(),
            ),
            continuation_node_ref: Some("node:1".to_string()),
            continuation_manifest_ref: Some("artifact:manifest".to_string()),
            continuation_budget_decision_path: Some(
                "/tmp/budget.json".to_string(),
            ),
            monitor_followup_budget_decision_path: Some(
                "/tmp/followup-budget.json".to_string(),
            ),
            agent_session_turn: Some(AgentSessionTurnWire {
                kind: "monitor".to_string(),
                state: Some("completed".to_string()),
                elapsed_seconds: Some(17.5),
                followup_outcome: Some("not-launchable".to_string()),
                followup_error: Some("no lane to launch into".to_string()),
                followup_degraded_reason: Some(
                    "claim transfer failed".to_string(),
                ),
                followup_prompt_path: Some(
                    "artifacts/monitor_followup.md".to_string(),
                ),
                completion_ref: Some("cci:test".to_string()),
                profile: Some("verify".to_string()),
                policy_digest: Some("sha256:policy".to_string()),
                host_completion_status: Some("completed_by_host".to_string()),
                host_completion_message: Some("done".to_string()),
                host_completion_reason: Some("eligible".to_string()),
                monitor: Some(AgentSessionTurnMonitorWire {
                    exit_code: Some(0),
                    ..Default::default()
                }),
                gate: None,
                ..Default::default()
            }),
            ..Default::default()
        };

        let encoded = serde_json::to_value(&done).unwrap();
        let decoded: DoneMarkerWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, done);
    }

    #[test]
    fn done_marker_wire_round_trips_every_gate_field() {
        let done = DoneMarkerWire {
            outcome: Some("gated".to_string()),
            status_label: Some("ANSWERED".to_string()),
            agent_session_turn: Some(AgentSessionTurnWire {
                kind: "gate".to_string(),
                id: Some("gate-1".to_string()),
                state: Some("answered".to_string()),
                elapsed_seconds: Some(5.25),
                output_path: Some("gate.out".to_string()),
                output_truncated: true,
                followup_outcome: Some("launched-degraded".to_string()),
                followup_error: Some("claim transfer failed".to_string()),
                followup_degraded_reason: Some(
                    "workspace already reclaimed".to_string(),
                ),
                followup_prompt_path: Some(
                    "artifacts/gate_followup.md".to_string(),
                ),
                monitor: None,
                gate: Some(AgentSessionTurnGateWire {
                    kind: Some("approval".to_string()),
                    bundle_path: Some("gate_bundle.json".to_string()),
                    notification_id: Some("notif-1".to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };

        let encoded = serde_json::to_value(&done).unwrap();
        let decoded: DoneMarkerWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, done);
    }

    #[test]
    fn done_marker_wire_without_monitor_fields_still_parses() {
        let old_record = serde_json::json!({
            "outcome": "completed",
            "finished_at": 1_777_900_000.0,
        });

        let decoded: DoneMarkerWire =
            serde_json::from_value(old_record).unwrap();

        assert_eq!(decoded.outcome.as_deref(), Some("completed"));
        assert_eq!(decoded.status_label, None);
        assert_eq!(decoded.stop_reason, None);
        assert_eq!(decoded.agent_session_turn, None);
    }

    #[test]
    fn done_marker_wire_round_trips_stop_reason_and_defaults_old_records() {
        let done = DoneMarkerWire {
            outcome: Some("stopped".to_string()),
            status_label: Some("CANCELED".to_string()),
            stop_reason: Some(
                "bead dev-67 was canceled, so its agent was stopped"
                    .to_string(),
            ),
            ..Default::default()
        };

        let encoded = serde_json::to_value(&done).unwrap();
        assert_eq!(
            encoded["stop_reason"],
            "bead dev-67 was canceled, so its agent was stopped"
        );
        let decoded: DoneMarkerWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, done);

        let old_stopped = serde_json::json!({
            "outcome": "stopped",
            "finished_at": 1_777_900_000.0,
        });
        let decoded_old: DoneMarkerWire =
            serde_json::from_value(old_stopped).unwrap();
        assert_eq!(decoded_old.outcome.as_deref(), Some("stopped"));
        assert_eq!(decoded_old.stop_reason, None);
        assert_eq!(decoded_old.status_label, None);
    }

    #[test]
    fn agent_meta_wire_omits_absent_finalizer_status() {
        let encoded = serde_json::to_value(AgentMetaWire::default()).unwrap();
        assert!(encoded.get("finalizer_status").is_none());
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.finalizer_status, None);
    }

    #[test]
    fn agent_meta_wire_round_trips_finalizer_status_summary() {
        let meta = AgentMetaWire {
            finalizer_status: Some(FinalizerStatusSummaryWire {
                schema_version: Some(1),
                phase: Some("executing".to_string()),
                reason: None,
                status: None,
                plan_digest: Some("84a91c2d".to_string()),
                run_id: Some("run-1".to_string()),
                started_at: Some(1_727_440_000.0),
                updated_at: Some(1_727_440_012.5),
                runner: Some(FinalizerStatusRunnerWire {
                    pid: Some(1234),
                    identity: Some("boot-abc:1234".to_string()),
                }),
                instances: vec![FinalizerStatusInstanceWire {
                    id: "commit".to_string(),
                    status: Some("running".to_string()),
                    attempt: Some(1),
                    max_attempts: Some(1),
                    op: Some("stitch main".to_string()),
                    step: None,
                    started_at: Some(1_727_440_001.0),
                    finished_at: None,
                    headline: None,
                    warnings: Some(0),
                    reason: None,
                }],
                instance_count: Some(1),
            }),
            ..Default::default()
        };

        let encoded = serde_json::to_value(&meta).unwrap();
        assert_eq!(encoded["finalizer_status"]["phase"], "executing");
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);
    }

    #[test]
    fn agent_meta_wire_round_trips_created_epics() {
        let meta = AgentMetaWire {
            created_epics: vec![CreatedEpicWire {
                bead_id: "sase-7k".to_string(),
                project: Some("demo".to_string()),
                plan_ref: Some("202610/epic.md".to_string()),
                created_at: Some("2026-10-06T00:00:00+00:00".to_string()),
                via: Some("host_launch".to_string()),
            }],
            ..Default::default()
        };

        let encoded = serde_json::to_value(&meta).unwrap();
        assert_eq!(encoded["created_epics"][0]["bead_id"], "sase-7k");
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);
    }

    #[test]
    fn agent_meta_wire_defaults_created_epics_empty() {
        let old_record = serde_json::json!({"name": "planner"});
        let decoded: AgentMetaWire =
            serde_json::from_value(old_record).unwrap();
        assert!(decoded.created_epics.is_empty());
    }

    #[test]
    fn agent_meta_wire_round_trips_auto_restart() {
        let mut provenance = serde_json::Map::new();
        provenance.insert(
            "episode_id".to_string(),
            serde_json::json!("sase@9fd8a08"),
        );
        provenance.insert("from_rev".to_string(), serde_json::json!("9c5000f"));
        let meta = AgentMetaWire {
            auto_restart: Some(provenance),
            ..Default::default()
        };
        let encoded = serde_json::to_value(&meta).unwrap();
        assert_eq!(encoded["auto_restart"]["episode_id"], "sase@9fd8a08");
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);
    }

    #[test]
    fn agent_meta_wire_omits_absent_auto_restart() {
        let encoded = serde_json::to_value(AgentMetaWire::default()).unwrap();
        assert!(encoded.get("auto_restart").is_none());
    }

    #[test]
    fn agent_meta_wire_round_trips_escalation_lineage() {
        let mut lineage = serde_json::Map::new();
        lineage.insert("incident_id".to_string(), serde_json::json!("inc-1"));
        lineage.insert("trigger".to_string(), serde_json::json!("question"));
        lineage.insert("from_rung".to_string(), serde_json::json!("@medium"));
        lineage.insert("to_rung".to_string(), serde_json::json!("@xlarge"));
        lineage.insert("predecessor".to_string(), serde_json::json!("demo"));
        let meta = AgentMetaWire {
            escalation_lineage: Some(lineage),
            ..Default::default()
        };
        let encoded = serde_json::to_value(&meta).unwrap();
        assert_eq!(encoded["escalation_lineage"]["to_rung"], "@xlarge");
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);
    }

    #[test]
    fn agent_meta_wire_omits_absent_escalation_lineage() {
        let encoded = serde_json::to_value(AgentMetaWire::default()).unwrap();
        assert!(encoded.get("escalation_lineage").is_none());
    }

    #[test]
    fn agent_meta_wire_round_trips_prompt_origin_and_omits_absence() {
        let meta = AgentMetaWire {
            prompt_origin: Some("generated".to_string()),
            ..Default::default()
        };
        let encoded = serde_json::to_value(&meta).unwrap();
        assert_eq!(encoded["prompt_origin"], "generated");
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);

        let absent = serde_json::to_value(AgentMetaWire::default()).unwrap();
        assert!(absent.get("prompt_origin").is_none());
    }

    #[test]
    fn agent_meta_wire_omits_empty_wait_turn_bindings() {
        let encoded = serde_json::to_value(AgentMetaWire::default()).unwrap();
        assert!(encoded.get("wait_turn_bindings").is_none());
        let waiting =
            serde_json::to_value(WaitingMarkerWire::default()).unwrap();
        assert!(waiting.get("wait_turn_bindings").is_none());
    }

    #[test]
    fn agent_meta_wire_round_trips_wait_turn_bindings() {
        let meta = AgentMetaWire {
            wait_turn_bindings: vec![WaitTurnBindingWire {
                name: "16h".to_string(),
                turn_name: "16h--gate".to_string(),
            }],
            ..Default::default()
        };
        let encoded = serde_json::to_value(&meta).unwrap();
        assert_eq!(encoded["wait_turn_bindings"][0]["name"], "16h");
        assert_eq!(encoded["wait_turn_bindings"][0]["turn_name"], "16h--gate");
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);
    }

    #[test]
    fn agent_meta_wire_omits_empty_wait_identity_targets_and_bare_wait() {
        let encoded = serde_json::to_value(AgentMetaWire::default()).unwrap();
        assert!(encoded.get("wait_identity_targets").is_none());
        assert!(encoded.get("bare_wait").is_none());
        let waiting =
            serde_json::to_value(WaitingMarkerWire::default()).unwrap();
        assert!(waiting.get("wait_identity_targets").is_none());
    }

    #[test]
    fn agent_meta_wire_round_trips_wait_identity_targets_and_bare_wait() {
        let meta = AgentMetaWire {
            wait_identity_targets: vec![WaitIdentityTargetWire {
                artifact_dir: "/tmp/pred".to_string(),
                name: None,
                requested: None,
                target: None,
                project_name: Some("sase".to_string()),
                timestamp: Some("261206_205348".to_string()),
            }],
            bare_wait: Some(BareWaitWire {
                rule: "latest_named".to_string(),
                name: Some("1ks".to_string()),
                artifact_dir: Some("/tmp/pred".to_string()),
                project_name: Some("sase".to_string()),
                timestamp: Some("261206_205348".to_string()),
            }),
            ..Default::default()
        };
        let encoded = serde_json::to_value(&meta).unwrap();
        assert_eq!(
            encoded["wait_identity_targets"][0]["artifact_dir"],
            "/tmp/pred"
        );
        assert!(encoded["wait_identity_targets"][0].get("name").is_none());
        assert_eq!(encoded["bare_wait"]["rule"], "latest_named");
        assert_eq!(encoded["bare_wait"]["name"], "1ks");
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, meta);
    }

    #[test]
    fn gate_wire_round_trips_execution_failure() {
        let gate = AgentSessionTurnGateWire {
            kind: Some("approval".to_string()),
            bundle_path: Some("gate_bundle.json".to_string()),
            failure: Some(GateExecutionFailureWire {
                stage: Some("command".to_string()),
                code: Some("command_failed".to_string()),
                message: Some("option replace failed".to_string()),
                acceptance_id: Some("acc-1".to_string()),
                attempt_id: Some("attempt-1".to_string()),
                outcome_id: Some("out-1".to_string()),
                at_unix: Some(1_000.0),
                resume_command: Some("sase gate answer --resume".to_string()),
                request_id: Some("g1".to_string()),
                request_kind: Some("custom".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let encoded = serde_json::to_value(&gate).unwrap();
        assert_eq!(
            encoded["failure"]["acceptance_id"],
            serde_json::json!("acc-1")
        );
        let decoded: AgentSessionTurnGateWire =
            serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, gate);
    }

    #[test]
    fn gate_wire_without_failure_parses_legacy() {
        let old = serde_json::json!({"kind": "approval"});
        let decoded: AgentSessionTurnGateWire =
            serde_json::from_value(old).unwrap();
        assert!(decoded.failure.is_none());
        assert!(serde_json::to_value(&decoded)
            .unwrap()
            .get("failure")
            .is_none());
    }

    #[test]
    fn gate_resurface_decision_covers_policy() {
        let eligible = GateFailureResurfaceRequestWire {
            dismissed_age_seconds: 3700.0,
            already_resurfaced: false,
            already_visible: false,
            receipt_matches: true,
            is_terminal: false,
        };
        assert!(gate_failure_resurface_decision(&eligible).eligible);
        for (req, reason) in [
            (
                GateFailureResurfaceRequestWire {
                    is_terminal: true,
                    ..Default::default()
                },
                "terminal",
            ),
            (
                GateFailureResurfaceRequestWire {
                    dismissed_age_seconds: 9999.0,
                    ..Default::default()
                },
                "acceptance_changed",
            ),
            (
                GateFailureResurfaceRequestWire {
                    already_visible: true,
                    receipt_matches: true,
                    dismissed_age_seconds: 9999.0,
                    ..Default::default()
                },
                "already_visible",
            ),
            (
                GateFailureResurfaceRequestWire {
                    already_resurfaced: true,
                    receipt_matches: true,
                    dismissed_age_seconds: 9999.0,
                    ..Default::default()
                },
                "already_resurfaced",
            ),
            (
                GateFailureResurfaceRequestWire {
                    receipt_matches: true,
                    dismissed_age_seconds: 60.0,
                    ..Default::default()
                },
                "too_soon",
            ),
        ] {
            let decision = gate_failure_resurface_decision(&req);
            assert!(!decision.eligible, "{reason}");
            assert_eq!(decision.reason, reason);
        }
        assert!(gate_failure_projects_attention(false, true));
        assert!(!gate_failure_projects_attention(true, true));
        assert!(!gate_failure_projects_attention(false, false));
    }
}
