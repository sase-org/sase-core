//! Phase 3B: pure-Rust artifact filesystem snapshot scanner.
//!
//! Mirrors the Phase 3A Python wire contract in
//! `sase_100/src/sase/core/agent_scan_wire.py` and the pure-Python scanner
//! in `sase_100/src/sase/core/agent_scan_facade.py::scan_agent_artifacts_python`.
//! The crate stays free of PyO3 types so later UniFFI/WASM/server work can
//! reuse the same logic; the PyO3 binding lives in `sase_core_py`
//! (Phase 3C).
//!
//! See `sase_100/plans/202604/rust_backend_phase3_agent_scan.md` for the
//! full phase plan and `..._phase3a_handoff.md` for the wire contract
//! Phase 3B reproduces here.

pub(crate) mod capacity;
pub(crate) mod capacity_cache;
pub(crate) mod context;
pub mod host_completion;
pub mod index;
pub mod layout;
pub mod list;
pub mod scanner;
pub mod selector;
pub mod wire;

pub use host_completion::{
    host_completion_verdict, staged_finalizer_settlement_refusal,
    HostCompletionVerdictWire, HostCompletionWire,
};
pub use index::{
    agent_artifact_index_status, changes_since,
    checkpoint_agent_artifact_index_wal_if_oversized,
    checkpoint_agent_artifact_index_wal_if_oversized_with_mode,
    delete_agent_artifact_alias, delete_agent_artifact_index_row,
    delete_agent_artifact_index_row_with_busy_timeout,
    find_gate_turn_by_gate_id, list_agent_artifact_aliases,
    load_agent_artifact_index_projection, load_agent_artifact_records,
    lookup_agent_artifacts, prune_hidden_terminal_agent_artifact_index_rows,
    query_agent_alias_history, query_agent_artifact_index,
    query_agent_artifact_index_reusable, query_agent_output_variable_history,
    query_related_agent_artifact_dirs, read_agent_artifact_index_meta,
    read_agent_artifact_index_schema_version, rebuild_agent_artifact_index,
    reconcile_agent_artifact_index_dismissed_agent_session_members,
    replace_agent_artifact_index_dismissed_agents,
    replace_agent_artifact_index_dismissed_agents_with_force,
    resolve_agent_session_dismissal_lineage, select_agent_artifact_group,
    select_named_agent, terminalize_stale_active_agent_artifact_index_rows,
    update_agent_artifact_index_dismissals, upsert_agent_artifact_alias,
    upsert_agent_artifact_index_row, vacuum_agent_artifact_index,
    write_agent_artifact_index_meta, AgentAliasHistoryGroupWire,
    AgentAliasHistoryLimitWire, AgentAliasHistoryQueryWire,
    AgentAliasHistoryWire, AgentAliasRunWire, AgentArtifactAliasWire,
    AgentArtifactCandidateFieldWire, AgentArtifactCandidateFilterWire,
    AgentArtifactGroupSelectionRequestWire,
    AgentArtifactGroupSelectionResultWire, AgentArtifactIndexChangesSinceWire,
    AgentArtifactIndexDismissalReconcileWire,
    AgentArtifactIndexDismissalRequestWire,
    AgentArtifactIndexDismissalResultWire, AgentArtifactIndexFreshnessWire,
    AgentArtifactIndexProjectionWire, AgentArtifactIndexQueryWire,
    AgentArtifactIndexStatusWire, AgentArtifactIndexUpdateWire,
    AgentArtifactIndexVacuumWire, AgentArtifactIndexWalCheckpointMode,
    AgentArtifactIndexWalCheckpointWire, AgentArtifactLookupAvailabilityWire,
    AgentArtifactLookupHitWire, AgentArtifactLookupQueryWire,
    AgentArtifactLookupResultWire, AgentArtifactLookupTargetWire,
    AgentSessionDismissalLineageCandidateWire,
    AgentSessionDismissalLineageResultWire, NamedAgentObservationWire,
    NamedAgentSelectionHitWire, NamedAgentSelectionRequestWire,
    NamedAgentSelectionResultWire, AGENT_ALIAS_HISTORY_WIRE_SCHEMA_VERSION,
    AGENT_ARTIFACT_INDEX_CHANGES_SINCE_WIRE_SCHEMA_VERSION,
    AGENT_ARTIFACT_INDEX_PROJECTION_BUSY_TIMEOUT,
    AGENT_ARTIFACT_INDEX_SCHEMA_VERSION,
    AGENT_ARTIFACT_INDEX_WAL_SIZE_LIMIT_BYTES,
    AGENT_ARTIFACT_LOOKUP_FALLBACK_BUDGET, DEFAULT_HIDDEN_TERMINAL_HOT_ROWS,
};
pub use layout::{
    canonical_agent_artifact_path, collect_workflow_artifact_candidates,
    is_artifact_timestamp, is_day_sharded_workflow, legacy_agent_artifact_path,
    parse_agent_artifact_path, resolve_agent_artifact_path,
    resolve_agent_artifact_timestamp_path, AgentArtifactPathInfo,
    WorkflowArtifactCandidate, WorkflowArtifactCandidates,
    ACE_RUN_WORKFLOW_DIR, DAY_SHARDED_LAYOUT_VERSION, LEGACY_LAYOUT_VERSION,
};
pub use list::{
    query_agent_artifact_index_list, query_agent_artifact_index_list_reusable,
    scan_agent_artifact_dir_list, scan_agent_artifact_dirs_list,
    scan_agent_artifacts_list, AgentArtifactListRecordWire,
    AgentArtifactListReusableSnapshotWire, AgentArtifactListSnapshotWire,
    AGENT_ARTIFACT_LIST_WIRE_SCHEMA_VERSION,
};
pub use scanner::{
    scan_agent_artifact_dir, scan_agent_artifact_dirs, scan_agent_artifacts,
};
pub use selector::{
    parse_output_variable_selector, query_agent_output_variable_selectors,
    OutputVariableSelectorError,
};
pub use wire::{
    decode_agent_artifact_record_json, gate_failure_projects_attention,
    gate_failure_resurface_decision, is_supported_workflow_dir,
    AgentArtifactIndexCompletenessWire, AgentArtifactIndexReusableSnapshotWire,
    AgentArtifactIndexWindowWire, AgentArtifactRecordShapeWire,
    AgentArtifactRecordWire, AgentArtifactScanOptionsWire,
    AgentArtifactScanStatsWire, AgentArtifactScanWire, AgentClanContextWire,
    AgentMetaWire, AgentOutputVariableHistoryQueryWire,
    AgentOutputVariableHistoryWire, AgentOutputVariableKeyGroupWire,
    AgentOutputVariableLimitWire, AgentOutputVariableOccurrenceWire,
    AgentOutputVariableSelectorMatchWire, AgentOutputVariableSelectorQueryWire,
    AgentOutputVariableSelectorResultWire, AgentOutputVariableValueGroupWire,
    AgentSessionTurnGateWire, AgentSessionTurnMonitorWire,
    AgentSessionTurnWire, CreatedEpicWire, DoneMarkerWire,
    FinalizerStatusInstanceWire, FinalizerStatusRunnerWire,
    FinalizerStatusSummaryWire, GateExecutionFailureWire,
    GateFailureResurfaceDecisionWire, GateFailureResurfaceRequestWire,
    OutputVariableSelectorPathWire, OutputVariableSelectorScopeWire,
    OutputVariableSelectorWire, OutputVariableValue, PlanPathMarkerWire,
    PromptStepMarkerWire, RunningMarkerWire, UsedMacroWire, WaitingMarkerWire,
    WorkflowStateWire, WorkflowStepStateWire,
    AGENT_OUTPUT_VARIABLE_HISTORY_WIRE_SCHEMA_VERSION,
    AGENT_OUTPUT_VARIABLE_SELECTOR_WIRE_SCHEMA_VERSION,
    AGENT_SCAN_WIRE_SCHEMA_VERSION, DONE_WORKFLOW_DIR_NAMES,
    DONE_WORKFLOW_DIR_PREFIXES, WORKFLOW_STATE_DIR_NAMES,
    WORKFLOW_STATE_DIR_PREFIXES,
};
