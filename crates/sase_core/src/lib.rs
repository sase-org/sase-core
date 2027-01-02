//! Pure-Rust core for the sase Patch wire contract.
//!
//! Phase 1A modeled the wire types defined in `sase_100/src/sase/core/wire.py`
//! using owned data only. Phase 1B added a minimal full-file parser for
//! Patch boundaries and scalar fields. Phase 1C adds section parity:
//! structured `COMMITS`, `HOOKS`, `COMMENTS`, `MENTORS`, `TIMESTAMPS`, and
//! `DELTAS` entries that match the Python parser output for the golden
//! corpus. Patch/Stitch is now the canonical Rust contract while the legacy
//! ChangeSpec/Commit wire shape remains a compatibility boundary. The crate
//! is deliberately free of PyO3 types so later
//! UniFFI/WASM/server work can reuse the same logic.

pub mod agent_archive;
pub mod agent_artifact_run_retention;
pub mod agent_artifact_run_trash;
pub mod agent_auto_restart;
pub mod agent_clan_record;
pub mod agent_clan_tribe;
pub mod agent_cleanup;
pub mod agent_group_archive;
pub mod agent_hijack;
pub mod agent_hold;
pub mod agent_hold_deadlock;
pub mod agent_identity;
pub mod agent_launch;
pub mod agent_models;
pub mod agent_name_sources;
pub mod agent_name_template;
pub mod agent_ownership;
pub mod agent_prompt_selection;
pub mod agent_publication_batches;
pub mod agent_publication_protection;
pub mod agent_publication_recovery;
pub mod agent_run_state;
pub mod agent_runtime;
pub mod agent_scan;
pub mod agent_session;
pub mod agent_session_manifest;
pub mod agent_stats;
pub mod agent_tab;
pub mod agent_tribe;
pub mod artifact_consumption;
pub mod artifact_file;
pub mod artifact_link;
pub mod artifact_link_eligibility;
pub mod artifact_object_store;
pub mod artifact_ref;
pub mod audit_query;
pub mod autonomy;
pub mod axe_chop;
pub mod axe_error;
pub mod axe_overrun;
pub mod axe_status;
pub mod bead;
pub mod bead_action;
pub mod bead_takeover;
pub mod capability_rung;
pub mod clan_waves;
pub mod command_line;
pub mod commit_footer;
pub mod commit_sha;
pub mod commit_subject;
pub mod config;
pub mod content_layout;
pub mod continuation;
pub mod dependency_waves;
pub mod disk_cleanup_outcome;
pub mod disk_inventory;
pub mod disk_pressure;
pub mod editor;
pub mod effort;
pub mod effort_override;
pub mod escalation_incident;
pub mod external_pr;
pub mod feature_flag_state;
pub mod fenced_code;
pub mod file_history;
pub mod finalizer;
pub mod fleet_agent_session;
pub mod fleet_attention;
pub mod fleet_attention_context;
pub mod fleet_catalog;
pub mod fleet_contract;
pub mod fleet_follow_promotion;
pub mod fleet_mutation;
pub mod fleet_owner_facts;
pub mod fleet_presentation;
pub mod footprint;
pub(crate) mod fs_sig;
pub mod gate_decision;
pub mod gate_followup;
pub mod git_lock;
pub mod git_object_sharing;
pub mod git_query;
pub mod glossary;
pub mod goal;
pub mod hold_directive;
pub mod host_bridge;
pub mod host_liveness;
pub mod instruction_manifest;
pub mod instruction_readout;
pub mod launch_scratch_liveness;
pub mod machine_hood;
pub mod machine_restart;
pub mod machine_setup;
pub mod macro_catalog;
pub mod macro_input_types;
mod macro_text_block;
pub mod managed_origin;
pub mod managed_tmp;
pub mod managed_tmp_roots;
pub mod markdown_link_refs;
pub mod memory_history;
pub mod memory_target_reads;
pub mod migration;
pub mod mobile_pairing;
pub mod model_completion;
pub mod model_route;
pub mod model_validity;
pub mod native;
pub mod note_attachment;
pub mod notifications;
pub mod parser;
pub mod pending_commit_checkpoint;
pub mod perf_logs;
pub mod plan;
pub mod procs;
pub mod project_onboarding;
pub mod project_spec;
pub mod project_stats;
pub mod project_tag;
pub mod project_tree;
pub mod prompt_archive;
pub mod prompt_artifact;
pub mod prompt_command_substitution;
pub mod prompt_history_filter;
pub mod prompt_literals;
pub mod prompt_prediction;
mod prompt_rewrite;
pub mod prompt_stash;
pub mod prose_diff;
pub mod provider_disable;
pub mod provider_priority;
pub mod provider_usage;
pub mod query;
pub mod question_copy;
pub mod question_round;
pub mod queue_directive;
pub mod queue_roles;
pub mod rebase_gate;
mod reference_path;
pub mod referenced_by;
pub mod release_steward;
pub mod remote_attention_activity;
pub mod repository_resolution;
pub mod retryability;
pub mod runner_capacity;
pub mod runner_limit_override;
pub mod sections;
mod serde_option;
pub mod service;
pub mod sidecar_publication;
pub mod snippet_catalog;
pub mod snippet_session;
pub mod snippet_variables;
pub mod snipstop_bridge;
pub mod source_language;
pub mod staged_handoff;
pub mod status;
mod store_lock;
pub mod stranded_work;
pub mod sudo;
pub mod suffix;
pub mod swarm_shape;
pub mod task_type;
pub mod telemetry;
pub mod text_tail;
pub mod tool_run;
pub mod urgency;
pub mod vcs_log;
pub mod wait_epic_follow;
pub mod wait_target;
pub mod wire;
pub mod workspace_lease;
pub mod workspace_retention;

/// Return launch-inert literal zones as UTF-8 byte ranges.
///
/// The ranges cover fenced code blocks, disabled regions, and inline code
/// using the same composition as agent launch parsing. They may overlap or be
/// unsorted; consumers that require normalized ranges should normalize them
/// locally.
pub fn prompt_literal_zone_ranges(text: &str) -> Vec<(usize, usize)> {
    agent_launch::launch_literal_zone_ranges(text)
}

pub use agent_archive::{
    agent_archive_facet_counts, derive_agent_archive_capabilities,
    mark_agent_archive_bundles_revived, query_agent_archive,
    validate_agent_archive_capabilities, validate_agent_archive_key,
    validate_agent_archive_visibility, verify_agent_archive_index,
    AgentArchiveCapabilitiesWire, AgentArchiveCapabilityFactsWire,
    AgentArchiveCapabilityValidationRequestWire, AgentArchiveFacetCountWire,
    AgentArchiveFacetCountsWire, AgentArchiveFacetRequestWire,
    AgentArchiveKeyWire, AgentArchiveLifecycleFailureWire,
    AgentArchivePurgeReportWire, AgentArchiveQueryPageWire,
    AgentArchiveQueryRequestWire, AgentArchiveReviveMarkReportWire,
    AgentArchiveReviveMarkRequestWire, AgentArchiveScrubReportWire,
    AgentArchiveSummaryWire, AgentArchiveVerifyReportWire,
    AgentArchiveVisibilityWire, AGENT_ARCHIVE_WIRE_SCHEMA_VERSION,
};
pub use agent_auto_restart::{
    advance_auto_restart_ledger, agent_auto_restart_wire_schema_version,
    auto_restart_lineage_root, auto_restart_recovery_is_in_flight,
    claim_auto_restart_ledger, classify_agent_failure, classify_phase,
    derive_auto_restart_episode, fired_witnesses,
    AgentFailureAttributeErrorWire, AgentFailureChainLinkWire,
    AgentFailureFactsWire, AgentFailureFrameWire, AgentFailureImportErrorWire,
    AgentRecoveryWire, AutoRestartContextWire, AutoRestartEpisodeWire,
    AutoRestartFileProofWire, AutoRestartLedgerError,
    AutoRestartLedgerHistoryWire, AutoRestartLedgerRecordWire,
    AutoRestartManagedRootWire, AutoRestartProbeWire,
    AutoRestartRefreshLogLineWire, AutoRestartWitnessesWire,
    RecoveryVerdictWire, AGENT_AUTO_RESTART_WIRE_SCHEMA_VERSION,
    LEDGER_CLAIMED, LEDGER_DECLINED, LEDGER_DEFERRED,
    LEDGER_EVENT_BEGIN_LAUNCH, LEDGER_EVENT_DECLINE, LEDGER_EVENT_DEFER,
    LEDGER_EVENT_LAUNCHED, LEDGER_EVENT_RECLAIM, LEDGER_EVENT_SETTLED_FAILED,
    LEDGER_EVENT_SETTLED_OK, LEDGER_LAUNCHED, LEDGER_LAUNCHING,
    LEDGER_SETTLED_FAILED, LEDGER_SETTLED_OK, MODE_ASK, MODE_DECLINE,
    MODE_DEFER, MODE_NOTIFY_POST_PROVIDER, MODE_RELAUNCH, PHASE_PLAN_HANDOFF,
    PHASE_POST_PROVIDER, PHASE_PRE_PROVIDER, PHASE_UNKNOWN,
    RECOVERY_IN_FLIGHT_STATES, TIER_DATA_FORMAT, TIER_REAL_BUG,
    TIER_RUST_BINDING, TIER_TORN_PYTHON,
};
pub use agent_clan_tribe::{
    resolve_clan_summary, resolve_clan_tribe, ClanSummaryResolutionWire,
    ClanTribeMemberWire, ClanTribeResolutionRequestWire,
    ClanTribeResolutionWire,
};
pub use agent_cleanup::{
    cleanup_plan_from_json_value, cleanup_request_from_json_value,
    decide_force_reuse_stop_barrier, delete_agent_artifact_markers,
    mark_comment_agents_as_killed, mark_hook_agents_as_killed,
    mark_mentor_agents_as_killed, plan_agent_cleanup,
    release_workspace_from_content, save_dismissed_agents_index,
    save_dismissed_bundle_json, update_dismissed_agents_index,
    AgentCleanupArtifactDeleteIntentWire, AgentCleanupArtifactDeleteResultWire,
    AgentCleanupBundleSaveIntentWire, AgentCleanupBundleWriteResultWire,
    AgentCleanupCountsWire, AgentCleanupDismissItemWire,
    AgentCleanupIdentityWire, AgentCleanupKillItemWire,
    AgentCleanupMonitorStopIntentWire,
    AgentCleanupNotificationDismissIntentWire, AgentCleanupPlanWire,
    AgentCleanupRequestWire, AgentCleanupSideEffectsWire,
    AgentCleanupSkippedItemWire, AgentCleanupTargetWire,
    AgentCleanupWorkspaceReleaseIntentWire,
    AgentCleanupWorkspaceReleaseResultWire, ForceReuseStopBarrierDecisionWire,
    ForceReuseStopBarrierRequestWire, ForceReuseStopItemWire,
    ForceReuseStopTargetWire, AGENT_CLEANUP_WIRE_SCHEMA_VERSION,
    CLEANUP_MODE_DISMISS_COMPLETED, CLEANUP_MODE_KILL_AND_DISMISS,
    CLEANUP_MODE_PREVIEW_ONLY, CLEANUP_SCOPE_ALL_PANELS,
    CLEANUP_SCOPE_CUSTOM_SELECTION, CLEANUP_SCOPE_EXPLICIT_IDENTITIES,
    CLEANUP_SCOPE_FOCUSED_GROUP, CLEANUP_SCOPE_FOCUSED_PANEL,
    CLEANUP_SCOPE_TRIBE, CONFIRMATION_SEVERITY_DESTRUCTIVE,
    CONFIRMATION_SEVERITY_DISMISS, CONFIRMATION_SEVERITY_NONE,
    FORCE_REUSE_STOP_BARRIER_WIRE_SCHEMA_VERSION, KILL_KIND_CRS,
    KILL_KIND_HOOK, KILL_KIND_MENTOR, KILL_KIND_MONITOR, KILL_KIND_RUNNING,
    KILL_KIND_WORKFLOW, SKIPPED_DUPLICATE, SKIPPED_NOT_DISMISSABLE,
    SKIPPED_NOT_IN_SCOPE, SKIPPED_NOT_KILLABLE, SKIPPED_RUNNER_LIVE_DETAIL,
    SKIPPED_UNKNOWN_KILL_KIND, SKIPPED_WORKFLOW_CHILD_CASCADE_ONLY,
};
pub use agent_group_archive::{
    list_dismissed_agent_groups, list_recent_dismissed_agent_groups,
    load_dismissed_agent_group, load_recent_dismissed_agent_group,
    mark_dismissed_agent_group_revived,
    mark_recent_dismissed_agent_group_revived,
    record_recent_dismissed_agent_group, save_dismissed_agent_group,
    SavedAgentGroupPageWire, SavedAgentGroupRefWire,
    SavedAgentGroupSummaryWire, SavedAgentGroupWire,
    AGENT_GROUP_ARCHIVE_WIRE_SCHEMA_VERSION,
};
pub use agent_hold::{
    agent_hold_lock_path, agent_hold_prune_path, agent_hold_state_path,
    arm_agent_hold_relative, arm_agent_hold_until, hold_blocks_candidate,
    list_agent_holds, rebind_agent_hold_armer, release_agent_hold,
    summarize_hold_capture, AgentHoldArmerKindWire,
    AgentHoldArmerLivenessFactWire, AgentHoldArmerWire,
    AgentHoldBlockArmerWire, AgentHoldBlockWire, AgentHoldCandidateWire,
    AgentHoldCaptureBucketWire, AgentHoldCaptureIdentityWire,
    AgentHoldCaptureResultWire, AgentHoldCaptureSummaryWire, AgentHoldError,
    AgentHoldLivenessFactsWire, AgentHoldPruneOutcomeWire,
    AgentHoldPruneReasonWire, AgentHoldRecordWire, AgentHoldScopeWire,
    AgentHoldSelectorMatchWire, AgentHoldSelectorsWire, AgentHoldSnapshotWire,
    AGENT_HOLD_LOCK_FILENAME, AGENT_HOLD_PRUNE_FILENAME,
    AGENT_HOLD_STATE_FILENAME, AGENT_HOLD_WIRE_SCHEMA_VERSION,
};
pub use agent_hold_deadlock::{
    hold_deadlock_reaches_candidate, HoldDeadlockCandidateWire,
    HoldDeadlockWaitNodeWire,
};
pub use agent_identity::{
    agent_link_target, agent_local_hood, agent_name_ancestors,
    agent_name_in_hood, globalize_agent_name, normalize_agent_archive_name,
    parse_agent_session_name, rewrite_agent_relationship_batch,
    strip_global_agent_name, validate_agent_name,
    validate_agent_relationship_batch, validate_agent_username,
    AgentContainerKind, AgentIdentityError, AgentLinkTargetWire,
    AgentOwnerIdentity, AgentRelationshipBatchWire, AgentRelationshipError,
    AgentRelationshipKind, AgentRelationshipTargetWire, AgentRelationshipWire,
    AgentRunContainerWire, AgentRunWire, AgentSessionNameWire,
    RewrittenAgentRelationshipBatchWire, RewrittenAgentRelationshipTargetWire,
    RewrittenAgentRelationshipWire, RewrittenAgentRunContainerWire,
    RewrittenAgentRunWire, ValidatedAgentRelationshipSummaryWire,
    AGENT_RELATIONSHIP_SCHEMA_VERSION,
};
pub use agent_launch::{
    admission_unit_results, agent_unit_dispatch_prompt,
    agent_unit_dispatch_prompt_with_flags,
    allocate_and_claim_workspace_from_content, allocate_launch_timestamp_batch,
    bind_batch_predecessor_waits, build_condition_context,
    classify_condition_status, cleanup_proc_private_inputs,
    condition_command_argv, condition_context_digest,
    decide_workspace_occupant_conflict, dispatch_fingerprint,
    evaluate_launch_condition, launch_unit_hold_armer, launch_unit_hold_key,
    list_workspace_claims_from_content, next_admission_actions,
    parse_proc_duration_seconds, plan_claim_workspace_from_content,
    plan_transfer_workspace_claim_from_content, plan_typed_launch_units,
    plan_typed_launch_units_with_flags, prepare_agent_launch,
    prepare_proc_script, proc_script_argv, prompt_has_identity_directive,
    reconcile_admission_journal, resolve_proc_execution_cwd, safe_launch_name,
    sanitize_safe_inputs, sanitized_condition_env, sanitized_proc_env,
    summarize_admission, validate_proc_workspace_intent,
    validate_standalone_named_proc_name, wait_target_key,
    AgentLaunchPreparationError, AgentLaunchPreparedWire,
    AgentLaunchRequestWire, AgentUnitWire, BatchPredecessorContextWire,
    BatchPredecessorWaitBindingWire, ConditionCheckWire, ConditionContextWire,
    ConditionEvalRequestWire, ConditionEvalResultWire,
    ConditionLogicalUnitWire, ConditionWaitedOutcomeWire,
    LaunchAdmissionActionWire, LaunchAdmissionJournalEntryWire,
    LaunchAdmissionSummaryWire, LaunchAdmissionUnitStateWire,
    LaunchAdmissionWaitFactWire, LaunchConditionWire, LaunchFanoutPlanWire,
    LaunchFanoutSlotWire, LaunchOutcomeWire, LaunchPlanDiagnosticWire,
    LaunchPlanWire, LaunchUnitPayloadWire, LaunchUnitPhaseWire,
    LaunchUnitResultWire, LaunchUnitWire, OccupancyCallerWire,
    OccupancyConflictDecisionWire, OccupantRecordWire,
    ProcDispatchPreparedWire, ProcDispatchRequestWire, ProcUnitWire,
    TimestampBatchAllocationError, WaitTargetWire, WaitedOutcomeWire,
    WorkspaceClaimOutcomeWire, WorkspaceClaimPlanWire,
    WorkspaceClaimRequestWire, WorkspaceClaimWire,
    AGENT_LAUNCH_WIRE_SCHEMA_VERSION, BATCH_PREDECESSOR_CONTEXT_SCHEMA_VERSION,
    CONDITION_CONTEXT_SCHEMA_VERSION, CONDITION_DEFAULT_TIMEOUT_SECONDS,
    CONDITION_EVAL_WIRE_SCHEMA_VERSION, CONDITION_MAX_TIMEOUT_SECONDS,
    CONDITION_OUTPUT_CAP_BYTES, LAUNCH_ADMISSION_JOURNAL_SCHEMA_VERSION,
    LAUNCH_PLAN_WIRE_SCHEMA_VERSION, PROC_DISPATCH_WIRE_SCHEMA_VERSION,
    PROC_PHASE_ACQUIRING_WORKSPACE, PROC_PHASE_CHECKING,
    PROC_PHASE_PREPARING_SCRIPT, PROC_PHASE_RUNNING, PROC_PHASE_SETTLING,
    PROC_PHASE_WAITING,
};
pub use agent_name_template::{
    agent_name_template_namespace_template, agent_name_template_tokens_after,
    compare_agent_name_template_tokens, is_agent_name_template,
    is_valid_agent_name_template_token, match_agent_name_template,
    next_agent_name_template_token, parse_agent_name_template,
    render_agent_name_template, validate_agent_name_template_token,
    AgentNameTemplate, AgentNameTemplateError, AGENT_NAME_TEMPLATE_ALPHABET,
    AGENT_NAME_TEMPLATE_MARKER,
};
pub use agent_ownership::{
    agent_ownership_batch_request_from_json_value, plan_agent_ownership_batch,
    AgentCleanupEffectWire, AgentCleanupReservationWire,
    AgentCleanupRootPlanWire, AgentCleanupRootWire,
    AgentExpectedOwnerPredicateWire, AgentExpectedOwnerWire,
    AgentMarkerStateWire, AgentNameRegistryEntryWire,
    AgentNameRegistryMergeWire, AgentNameReservationAcceptedWire,
    AgentNameReservationBlockedWire, AgentNameReservationOperationWire,
    AgentNameReservationRequestWire, AgentOwnershipBatchError,
    AgentOwnershipBatchPlanWire, AgentOwnershipBatchRequestWire,
    AgentOwnershipClosureWire, AgentOwnershipOwnerDecisionWire,
    AgentOwnershipSlotWire, AgentOwnershipSourceKindWire,
    AgentOwnershipSourceRecordWire, AgentProcessIdentityWire,
    AgentSourceSignatureWire, AGENT_OWNERSHIP_BATCH_WIRE_SCHEMA_VERSION,
    CLEANUP_EFFECT_ARTIFACT_DIR, CLEANUP_EFFECT_BUNDLE_PATH,
    CLEANUP_OUTCOME_BLOCKED, CLEANUP_OUTCOME_PRESERVED,
    CLEANUP_OUTCOME_SELECTED, REGISTRY_MERGE_ACTION_NO_OP,
    REGISTRY_MERGE_ACTION_REMOVE, REGISTRY_MERGE_ACTION_UPSERT,
    RESERVATION_KIND_CLEANUP_IN_PROGRESS,
};
pub use agent_publication_batches::{
    plan_agent_publication_batches, AgentPublicationBatchError,
    AgentPublicationBatchPlanWire, AgentPublicationBatchWire,
    AgentPublicationPathRecordWire,
    AGENT_PUBLICATION_BATCH_WIRE_SCHEMA_VERSION,
};
pub use agent_runtime::{
    aggregate_clan_runtime, aggregate_clan_runtime_records,
    ClanRuntimeMemberWire, ClanRuntimeWire,
};
pub use agent_scan::{
    agent_artifact_index_status, canonical_agent_artifact_path,
    collect_workflow_artifact_candidates, decode_agent_artifact_record_json,
    delete_agent_artifact_index_row,
    delete_agent_artifact_index_row_with_busy_timeout,
    gate_failure_projects_attention, gate_failure_resurface_decision,
    is_artifact_timestamp, is_day_sharded_workflow, is_supported_workflow_dir,
    legacy_agent_artifact_path, load_agent_artifact_records,
    parse_agent_artifact_path, parse_output_variable_selector,
    prune_hidden_terminal_agent_artifact_index_rows, query_agent_alias_history,
    query_agent_artifact_index, query_agent_output_variable_history,
    query_agent_output_variable_selectors, query_related_agent_artifact_dirs,
    read_agent_artifact_index_meta, rebuild_agent_artifact_index,
    reconcile_agent_artifact_index_dismissed_agent_session_members,
    replace_agent_artifact_index_dismissed_agents,
    replace_agent_artifact_index_dismissed_agents_with_force,
    resolve_agent_artifact_path, resolve_agent_artifact_timestamp_path,
    resolve_agent_session_dismissal_lineage, scan_agent_artifact_dir,
    scan_agent_artifact_dirs, scan_agent_artifacts,
    terminalize_stale_active_agent_artifact_index_rows,
    upsert_agent_artifact_index_row, vacuum_agent_artifact_index,
    write_agent_artifact_index_meta, AgentAliasHistoryGroupWire,
    AgentAliasHistoryLimitWire, AgentAliasHistoryQueryWire,
    AgentAliasHistoryWire, AgentAliasRunWire, AgentArtifactCandidateFieldWire,
    AgentArtifactCandidateFilterWire, AgentArtifactIndexCompletenessWire,
    AgentArtifactIndexDismissalReconcileWire, AgentArtifactIndexQueryWire,
    AgentArtifactIndexStatusWire, AgentArtifactIndexUpdateWire,
    AgentArtifactIndexVacuumWire, AgentArtifactIndexWindowWire,
    AgentArtifactPathInfo, AgentArtifactRecordShapeWire,
    AgentArtifactRecordWire, AgentArtifactScanOptionsWire,
    AgentArtifactScanStatsWire, AgentArtifactScanWire, AgentClanContextWire,
    AgentMetaWire, AgentOutputVariableHistoryQueryWire,
    AgentOutputVariableHistoryWire, AgentOutputVariableKeyGroupWire,
    AgentOutputVariableLimitWire, AgentOutputVariableOccurrenceWire,
    AgentOutputVariableSelectorMatchWire, AgentOutputVariableSelectorQueryWire,
    AgentOutputVariableSelectorResultWire, AgentOutputVariableValueGroupWire,
    AgentSessionDismissalLineageCandidateWire,
    AgentSessionDismissalLineageResultWire, AgentSessionTurnGateWire,
    AgentSessionTurnMonitorWire, AgentSessionTurnWire, DoneMarkerWire,
    GateExecutionFailureWire, GateFailureResurfaceDecisionWire,
    GateFailureResurfaceRequestWire, OutputVariableSelectorError,
    OutputVariableSelectorPathWire, OutputVariableSelectorScopeWire,
    OutputVariableSelectorWire, OutputVariableValue, PlanPathMarkerWire,
    PromptStepMarkerWire, RunningMarkerWire, WaitingMarkerWire,
    WorkflowArtifactCandidate, WorkflowArtifactCandidates, WorkflowStateWire,
    WorkflowStepStateWire, ACE_RUN_WORKFLOW_DIR,
    AGENT_ALIAS_HISTORY_WIRE_SCHEMA_VERSION,
    AGENT_ARTIFACT_INDEX_SCHEMA_VERSION,
    AGENT_OUTPUT_VARIABLE_HISTORY_WIRE_SCHEMA_VERSION,
    AGENT_OUTPUT_VARIABLE_SELECTOR_WIRE_SCHEMA_VERSION,
    AGENT_SCAN_WIRE_SCHEMA_VERSION, DAY_SHARDED_LAYOUT_VERSION,
    DEFAULT_HIDDEN_TERMINAL_HOT_ROWS, DONE_WORKFLOW_DIR_NAMES,
    DONE_WORKFLOW_DIR_PREFIXES, LEGACY_LAYOUT_VERSION,
    WORKFLOW_STATE_DIR_NAMES, WORKFLOW_STATE_DIR_PREFIXES,
};
pub use agent_session::{
    resolve_agent_session_parent, AgentSessionDismissedIdentityWire,
    AgentSessionParentCandidateWire, AgentSessionParentResolutionRequestWire,
    AgentSessionParentResolutionWire,
    AGENT_SESSION_RESOLUTION_WIRE_SCHEMA_VERSION,
};
pub use agent_session_manifest::{
    canonical_session_manifest_files, classify_session_manifest_files,
    repair_session_manifest_entry, SessionManifestClassifyRequestWire,
    SessionManifestClassifyResponseWire, SessionManifestContainerWire,
    SessionManifestError, SessionManifestRepairResponseWire,
    SessionManifestSnapshotWire, SESSION_MANIFEST_CLASS_CURRENT,
    SESSION_MANIFEST_CLASS_INVALID, SESSION_MANIFEST_CLASS_SLIM,
    SESSION_MANIFEST_CLASS_SUPPORTED_LEGACY, SESSION_MANIFEST_REPAIR_KEEP,
    SESSION_MANIFEST_REPAIR_NORMALIZE_SLIM, SESSION_MANIFEST_REPAIR_SKIP,
    SESSION_MANIFEST_WIRE_SCHEMA_VERSION,
};
/// Legacy Rust alias retained for compatibility with older stats callers.
pub use agent_stats::AgentChangeSpecWorkStatsWire;
pub use agent_stats::{
    query_activity_stats, query_run_stats, AgentActivityCountWire,
    AgentActivityStatsRequestWire, AgentActivityStatsResponseWire,
    AgentCommitDistributionWire, AgentCommitStatsWire, AgentPatchWorkStatsWire,
    AgentPlanActivityStatsWire, AgentPlanStatsWire, AgentProjectWorkStatsWire,
    AgentProviderStatsWire, AgentQuestionActivityStatsWire,
    AgentQuestionStatsWire, AgentRetryStatsWire, AgentRunBucketWire,
    AgentRunStatsRequestWire, AgentRunStatsResponseWire, AgentRunTotalsWire,
    AgentRunnerOccupancyWire, AgentRunnerStatsWire, AgentRunnerTrendSliceWire,
    AgentRuntimeGroupStatsWire, AgentStatsCountWire,
    AgentStatsDistributionWire, AgentStatsRuntimeGroupByWire,
    AgentWorkStatsWire, AgentWorkspaceStatsWire,
    AGENT_STATS_WIRE_SCHEMA_VERSION,
};
pub use agent_tribe::{
    agent_tribe_display_key, canonicalize_agent_tribe_metadata,
    canonicalize_public_tribe_name, is_reserved_tribe_name,
    parse_tribe_reference, public_tribe_name, reserved_tribe_target_reason,
    resolve_agent_tribe_display_config, resolve_agent_tribe_identity,
    validate_tribe_name, AgentTribeDisplayResolutionRequestWire,
    AgentTribeDisplayResolutionWire, AgentTribeError,
    AgentTribeIdentityResolutionRequestWire, AgentTribeIdentityResolutionWire,
    LEGACY_JOB_TRIBE, PUBLIC_JOB_TRIBE, RESERVED_DEFAULT_TRIBE,
};
pub use artifact_consumption::{
    consumed_artifact_file_refs, read_artifact_consumption_log,
    summarize_artifact_consumption, ArtifactConsumptionEventWire,
    ArtifactConsumptionSummaryWire,
    ARTIFACT_CONSUMPTION_LOG_MAX_SCHEMA_VERSION,
    ARTIFACT_CONSUMPTION_LOG_MIN_SCHEMA_VERSION,
    ARTIFACT_CONSUMPTION_WIRE_SCHEMA_VERSION,
};
pub use artifact_file::{
    artifact_file_is_vcs_backed, artifact_file_store_economics,
    list_artifact_file_trash, materialize_vcs_artifact_file,
    plan_artifact_file_retention, purge_artifact_file_trash,
    query_artifact_files, read_artifact_file_index,
    restore_artifact_file_trash, trash_artifact_file,
    ArtifactFileEconomicsGroupWire, ArtifactFileEconomicsOptionsWire,
    ArtifactFileEconomicsWire, ArtifactFileGenerationProjectionWire,
    ArtifactFileProtectedItemWire, ArtifactFileQueryError,
    ArtifactFileQueryFiltersWire, ArtifactFileRetentionCountsWire,
    ArtifactFileRetentionItemWire, ArtifactFileRetentionPlanWire,
    ArtifactFileRetentionPolicyWire, ArtifactFileTrashEntryWire,
    ArtifactFileTrashListWire, ArtifactFileTrashPurgeRequestWire,
    ArtifactFileTrashPurgeWire, ArtifactFileTrashRequestWire,
    ArtifactFileTrashRestoreRequestWire, ArtifactFileTrashRestoreWire,
    ArtifactFileVcsMaterializationRequestWire,
    ArtifactFileVcsMaterializationWire, ArtifactFileWire,
    ARTIFACT_FILE_INDEX_MAX_SCHEMA_VERSION,
    ARTIFACT_FILE_INDEX_MIN_SCHEMA_VERSION,
    ARTIFACT_FILE_LIFECYCLE_WIRE_SCHEMA_VERSION,
    ARTIFACT_FILE_QUERY_WIRE_SCHEMA_VERSION,
};
pub use artifact_link::{
    artifact_link_alias_producer_id, artifact_link_dedup_key,
    artifact_link_derived_producer_id, artifact_link_event_canonical_json,
    artifact_link_event_digest, artifact_link_event_owner_requirements,
    artifact_link_event_path_for_digest, artifact_link_event_validate_bytes,
    artifact_link_event_validate_path, artifact_link_machine_run_id,
    artifact_link_publication_due, artifact_link_publication_mark_attempt,
    artifact_link_publication_receipt, artifact_link_publication_record_key,
    artifact_link_publication_register_pending,
    artifact_link_stable_fact_created_at, artifact_link_stable_operation_id,
    artifact_md_path, artifact_row_index_keys, artifact_row_ref_lookup_keys,
    bead_lineage_root, bead_page_relpath, builtin_artifact_relations,
    canonicalize_artifact_link_alias, canonicalize_artifact_link_event,
    canonicalize_artifact_link_event_json_value,
    canonicalize_artifact_link_ref, companion_md_path,
    lookup_artifact_relation, merge_artifact_link_indexes,
    parse_artifact_link_frontmatter_inlet, parse_artifact_link_ref_parts,
    parse_links_block, parse_managed_table_block, reduce_link_events,
    relation_label_from_perspective, remove_links_block, render_links_block,
    render_managed_table_block, reserved_artifact_relation_slugs,
    resolve_artifact_link_event_aliases, resolve_artifact_row_identity,
    strip_links_block, upsert_artifact_link_row, upsert_links_block,
    upsert_managed_table_block, validate_artifact_link_description,
    validate_artifact_link_row, ArtifactCompanionPathWire,
    ArtifactLinkAggregateWire, ArtifactLinkAliasResolutionWire,
    ArtifactLinkAliasWire, ArtifactLinkDedupKeyWire, ArtifactLinkError,
    ArtifactLinkEventCanonicalWire, ArtifactLinkEventEdgeWire,
    ArtifactLinkEventKindWire, ArtifactLinkEventReductionWire,
    ArtifactLinkEventWire, ArtifactLinkFrontmatterInletKindWire,
    ArtifactLinkFrontmatterInletWire, ArtifactLinkIndexWire,
    ArtifactLinkInletEntryWire, ArtifactLinkOriginWire,
    ArtifactLinkOwnerRefWire, ArtifactLinkOwnerRequirementWire,
    ArtifactLinkPublicationAttemptStatusWire,
    ArtifactLinkPublicationAttemptWire, ArtifactLinkPublicationDueWire,
    ArtifactLinkPublicationEvidenceWire,
    ArtifactLinkPublicationObservationWire, ArtifactLinkPublicationReceiptWire,
    ArtifactLinkPublicationRecordWire, ArtifactLinkReducedEdgeWire,
    ArtifactLinkReducedTombstoneWire, ArtifactLinkReducedVersionWire,
    ArtifactLinkRefPartsWire, ArtifactLinkRowWire, ArtifactLinkUpsertKindWire,
    ArtifactLinkUpsertWire, ArtifactMdPathKindWire, ArtifactMdPathRequestWire,
    ArtifactMdPathWire, ArtifactRelationWire, ArtifactRowIdentityWire,
    ArtifactRowRefQueryWire, BeadLinkDirectionWire, BeadLinkWire,
    ManagedTableAnchorWire, ManagedTableBlock, ManagedTableColumnWire,
    ManagedTableDocumentWire, ManagedTableRowWire, ManagedTableTableWire,
    ARTIFACT_LINK_EVENT_REDUCTION_WIRE_SCHEMA_VERSION,
    ARTIFACT_LINK_EVENT_WIRE_SCHEMA_VERSION,
    ARTIFACT_LINK_INLET_WIRE_SCHEMA_VERSION,
    ARTIFACT_LINK_PUBLICATION_AGING_WARNING_SECONDS,
    ARTIFACT_LINK_PUBLICATION_INITIAL_RETRY_SECONDS,
    ARTIFACT_LINK_PUBLICATION_MAX_BACKOFF_SECONDS,
    ARTIFACT_LINK_PUBLICATION_OWNERSHIP_WIRE_SCHEMA_VERSION,
    ARTIFACT_LINK_PUBLICATION_STATE_WIRE_SCHEMA_VERSION,
    ARTIFACT_LINK_ROW_SCHEMA_VERSION, ARTIFACT_MD_PATH_WIRE_SCHEMA_VERSION,
    ARTIFACT_RELATION_WIRE_SCHEMA_VERSION,
    ARTIFACT_ROW_RESOLUTION_WIRE_SCHEMA_VERSION, LINKS_BLOCK_END_MARKER,
    LINKS_BLOCK_HEADING, LINKS_BLOCK_START_MARKER,
    LINKS_BLOCK_WIRE_SCHEMA_VERSION, MAX_RENDERED_MANAGED_TABLE_ROWS,
    RESERVED_ARTIFACT_RELATION_SLUGS,
};
pub use artifact_link_eligibility::{
    artifact_link_release_evidence, decide_artifact_link_eligibility,
    validate_artifact_link_release_evidence, ArtifactLinkChangeRoleWire,
    ArtifactLinkChangedPathWire, ArtifactLinkEligibilityDecisionWire,
    ArtifactLinkEligibilityError, ArtifactLinkEligibilityRequestWire,
    ArtifactLinkReleaseEvidenceWire, ArtifactLinkRepoEvidenceWire,
    ARTIFACT_LINK_ELIGIBILITY_WIRE_SCHEMA_VERSION,
};
pub use artifact_object_store::{
    artifact_object_prompt_link, artifact_object_relpath,
    ARTIFACT_OBJECT_STORE_DIR,
};
pub use artifact_ref::{
    canonicalize_artifact_ref, filter_artifact_ref_path_payloads,
    fold_artifact_ref_files, normalize_artifact_ref_list, parse_artifact_ref,
    parse_artifact_ref_file_index, parse_artifact_ref_list,
    render_artifact_ref, render_artifact_ref_file_row, resolve_artifact_ref,
    resolve_artifact_ref_list, scan_artifact_refs,
    validate_artifact_ref_context, validate_artifact_ref_file_row,
    ArtifactFileSourceWire, ArtifactRefAgentOwnerWire,
    ArtifactRefAgentRootWire, ArtifactRefBeadStoreWire, ArtifactRefContextWire,
    ArtifactRefDocumentRootWire, ArtifactRefError, ArtifactRefFileRootWire,
    ArtifactRefFileVersionRowWire, ArtifactRefFileVersionWire,
    ArtifactRefFragmentWire, ArtifactRefKindWire, ArtifactRefListEntryWire,
    ArtifactRefListResolutionWire, ArtifactRefLogicalFileWire,
    ArtifactRefPathFilterBatchWire, ArtifactRefPayloadWire,
    ArtifactRefProjectWire, ArtifactRefPromptCandidateWire,
    ArtifactRefRepositoryWire, ArtifactRefResolutionWire, ArtifactRefSpanWire,
    ParsedArtifactRefWire, ARTIFACT_REF_CONTEXT_WIRE_SCHEMA_VERSION,
    ARTIFACT_REF_FILE_INDEX_WIRE_SCHEMA_VERSION,
    ARTIFACT_REF_LIST_RESOLUTION_WIRE_SCHEMA_VERSION,
    ARTIFACT_REF_PARSE_WIRE_SCHEMA_VERSION,
    ARTIFACT_REF_PATH_FILTER_WIRE_SCHEMA_VERSION,
    ARTIFACT_REF_RESOLUTION_WIRE_SCHEMA_VERSION,
};
/// Legacy Rust alias retained for compatibility with older AXE callers.
pub use axe_chop::ChopChangespecSnapshotWire;
pub use axe_chop::{
    apply_checkpoint_update, apply_chop_batch_transition,
    check_and_record_once_per, derive_chop_agent_name, evaluate_chop_decision,
    expand_chop_targets, parse_chop_duration, parse_chop_result,
    reconcile_chop_batch, release_chop_once_per, split_axe_description,
    summarize_chop_batch, validate_axe_config, validate_chop_batch_manifest,
    validate_chop_proposal, validate_chop_result,
    AxeConfigValidationRequestWire, ChopAgentSnapshotWire,
    ChopBatchBlockedEntryWire, ChopBatchCountsWire, ChopBatchEventKindWire,
    ChopBatchLaunchRoleWire, ChopBatchManifestWire, ChopBatchMemberStatusWire,
    ChopBatchMemberWire, ChopBatchReconcileRequestWire, ChopBatchResumeWire,
    ChopBatchRunContextWire, ChopBatchSpawnObservationKindWire,
    ChopBatchSpawnObservationWire, ChopBatchStatusWire, ChopBatchSummaryWire,
    ChopBatchTransitionRequestWire, ChopBatchTypedBundleRefWire,
    ChopCheckpointDocumentWire, ChopCheckpointEntryWire,
    ChopCheckpointEventWire, ChopCheckpointPolicyWire,
    ChopCheckpointUpdateRequestWire, ChopDecisionRequestWire, ChopDecisionWire,
    ChopEngineError, ChopForEachConfigWire, ChopGitSnapshotWire,
    ChopGuardConfigWire, ChopLaunchProposalWire, ChopOncePerConfigWire,
    ChopOncePerDecisionWire, ChopOncePerReleaseRequestWire,
    ChopOncePerReleaseWire, ChopOncePerRequestWire, ChopResultDocumentWire,
    ChopResultStatusWire, ChopSeenEntryWire, ChopSeenStoreDocumentWire,
    ChopTargetExpansionRequestWire, ChopTargetExpansionWire,
    ChopTargetInstanceWire, ChopTargetSourceFiltersWire, ChopTriggerConfigWire,
    ProposalWaitOnWire, CHOP_BATCH_MAX_MEMBERS, CHOP_BATCH_SCHEMA_VERSION,
    CHOP_ENGINE_SCHEMA_VERSION, CHOP_RESULT_SCHEMA_VERSION,
    CHOP_STATE_SCHEMA_VERSION,
};
pub use axe_status::{
    classify_axe_status, project_axe_status_public, AxeDesiredStateValueWire,
    AxeDesiredStateWire, AxeLifecycleEventKindWire, AxeLifecycleEventWire,
    AxeLumberjackObservationWire, AxeLumberjackReportedStateWire,
    AxeLumberjackStateWire, AxeLumberjackStatusWire, AxeMaintenanceWire,
    AxeOrchestratorCoherenceWire, AxeOrchestratorObservationWire,
    AxeOrchestratorStateWire, AxeOrchestratorStatusWire,
    AxeProcessObservationWire, AxeRunnerOccupancyWire,
    AxeStatusCollectionErrorWire, AxeStatusError, AxeStatusHealthWire,
    AxeStatusIssueSeverityWire, AxeStatusIssueWire, AxeStatusRequestWire,
    AxeStatusSnapshotWire, AxeStatusStateWire,
    AXE_PUBLIC_STATUS_SCHEMA_VERSION, AXE_STATUS_SCHEMA_VERSION,
};
pub use bead::{
    add_bead_link, add_bead_references, add_dependency as bead_add_dependency,
    bead_history, blocked_issues as bead_blocked_issues,
    cancel_task_snooze as bead_cancel_task_snooze,
    changespec_metadata_migration_sql,
    claim_for_agent_launch as bead_claim_for_agent_launch,
    close_issues as bead_close_issues,
    close_issues_with_note as bead_close_issues_with_note,
    close_requires_return_error, create_issue as bead_create_issue,
    default_config, doctor as bead_doctor, doctor_report as bead_doctor_report,
    doctor_report_with_contexts as bead_doctor_report_with_contexts,
    doctor_with_contexts as bead_doctor_with_contexts,
    doctor_with_plan_roots as bead_doctor_with_plan_roots,
    drop_flag_type_migration_sql, export_issues_to_jsonl,
    export_jsonl as bead_export_jsonl, external_ref_migration_sql,
    flag_type_migration_sql, get_epic_children as bead_get_epic_children,
    import_issues_from_jsonl, import_issues_to_event_streams,
    init_store as bead_init_store, is_ready_to_work_migration_sql,
    issue_type_migration_sql, list_issues as bead_list_issues, load_config,
    load_config_from_str, mark_ready_to_work as bead_mark_ready_to_work,
    merge_bead_event_streams, merge_bead_event_streams_with_relocation,
    missing_changespec_metadata_columns, model_migration_sql,
    needs_drop_flag_type_migration, needs_external_ref_migration,
    needs_flag_type_migration, needs_is_ready_to_work_migration,
    needs_issue_type_migration, needs_model_migration, needs_refs_migration,
    needs_size_check_relax_migration, needs_size_migration,
    needs_snoozed_status_migration, needs_task_ready_migration,
    needs_task_type_migration, notes_text, open_issue as bead_open_issue,
    parse_issues_jsonl, parse_snooze_timestamp,
    preclaim_epic_work_plan as bead_preclaim_epic_work_plan,
    prune_removed_flag_event_streams,
    read_event_store_issues as bead_read_event_store_issues,
    read_legacy_jsonl_issues as bead_read_legacy_jsonl_issues,
    read_store_issues, ready_issues as bead_ready_issues,
    record_bead_return as bead_record_bead_return, reduce_event_streams,
    reference_diagnostics, refs_migration_sql, remove_bead_link,
    remove_bead_references, remove_issue as bead_remove_issue,
    repair_event_store_manifest, save_config,
    search_issues as bead_search_issues, show_issue as bead_show_issue,
    show_issue_detail as bead_show_issue_detail,
    show_issue_detail_with_options as bead_show_issue_detail_with_options,
    size_check_relax_migration_sql, size_migration_sql,
    snooze_task as bead_snooze_task, snoozed_status_migration_sql,
    stats as bead_stats, sync_is_clean as bead_sync_is_clean,
    task_ready_migration_sql, task_type_migration_sql,
    unmark_ready_to_work as bead_unmark_ready_to_work,
    update_issue as bead_update_issue, update_issues as bead_update_issues,
    validate_bead_return_ref, BeadCloseRecordWire, BeadConfigWire,
    BeadCreateRequestWire, BeadDoctorReportWire, BeadError,
    BeadEventManifestRepairOutcomeWire, BeadEventManifestRepairStatusWire,
    BeadEventOperationWire, BeadEventPayloadWire, BeadEventRecordWire,
    BeadEventStoreManifestWire, BeadEventStreamMergeWire, BeadEventStreamWire,
    BeadHistoryChangeWire, BeadHistoryEntryWire, BeadHistoryWire,
    BeadIdRelocationKindWire, BeadIdRelocationWire, BeadIssueDetailWire,
    BeadIssueUpdateEventFieldsWire, BeadMutationOutcomeWire, BeadNoteWire,
    BeadPreclaimAssignmentWire, BeadPreclaimRollbackWire,
    BeadProjectionDriftWire, BeadRecordReturnRequestWire, BeadReopenCauseWire,
    BeadResolutionWire, BeadReturnOutcomeWire, BeadReturnWire,
    BeadSearchMatchWire, BeadSnoozeWakeCauseWire, BeadSnoozeWire, BeadTierWire,
    BeadUpdateFieldsWire, DependencyWire, IssueTypeWire, IssueWire,
    JsonlLoadOutcome, PhaseSizeWire, RemovedFlagStreamPruneOutcomeWire,
    StatusWire, BEAD_CLOSE_REQUIRES_RETURN_CODE, BEAD_EVENT_SCHEMA_VERSION,
    BEAD_HISTORY_WIRE_SCHEMA_VERSION, BEAD_READ_WIRE_SCHEMA_VERSION,
    BEAD_RETURN_EVIDENCE_MAX_REFS, BEAD_RETURN_EVIDENCE_REF_MAX_CHARS,
    BEAD_RETURN_NO_EVIDENCE_MAX_CHARS, BEAD_RETURN_SUMMARY_MAX_CHARS,
    BEAD_RETURN_VERIFY_MAX_CHARS, BEAD_RETURN_WIRE_SCHEMA_VERSION,
    BEAD_SEARCH_FIELD_NAMES, BEAD_SQLITE_SCHEMA,
};
pub use bead_action::{
    decide_bead_action, decide_bead_action_from_json, parse_bead_action_field,
    parse_bead_action_value, validate_finalizer_assigned_bead_binding,
    validate_finalizer_bead_decision,
    validate_finalizer_bead_decision_from_json, BeadActionDecisionWire,
    BeadActionDispositionWire, BeadActionError, BeadActionRequestWire,
    BeadActionStatusFactWire, BeadActionWire, BeadCommitMethodWire,
    BeadRepositoryScopeWire, FinalizerBeadDecisionWire, BEAD_ACTION_USAGE,
    BEAD_ACTION_WIRE_SCHEMA_VERSION,
};
pub use commit_footer::{
    parse_commit_footer, update_commit_footer, CommitFooterReferenceWire,
    CommitFooterTagWire, CommitFooterUpdateWire, CommitFooterWire,
    COMMIT_FOOTER_WIRE_SCHEMA_VERSION,
};
pub use commit_sha::commit_shas_equivalent;
pub use commit_subject::{
    default_commit_subject_types, parse_commit_subject, CommitSubjectWire,
    COMMIT_SUBJECT_WIRE_SCHEMA_VERSION,
};
pub use config::{
    canonical_json_for_projection, compose_axe_config, config_field_model,
    config_inventory, config_plan_edit, config_validate,
    decide_local_command_trust, digest_canonical_json,
    digest_local_command_projection, filter_trusted_local_layer,
    plan_axe_entry_mutation, project_local_commands,
    AxeConfigComposeRequestWire, AxeConfigCompositionWire,
    AxeEntryMutationPlanWire, AxeEntryMutationRequestWire, AxeEntryPreviewWire,
    AxeEntrySelectorWire, AxeFieldOperationWire, AxeFieldProvenanceWire,
    AxeInventoryEntryWire, AxeRawContributionWire, ConfigConstraintsWire,
    ConfigContributionWire, ConfigDiagnosticWire, ConfigEditOpWire,
    ConfigEditPlanWire, ConfigEditRequestWire, ConfigEffectivePreviewWire,
    ConfigError, ConfigFieldModelWire, ConfigFieldStateWire, ConfigFieldWire,
    ConfigInventoryRequestWire, ConfigInventoryWire, ConfigLayerInputWire,
    ConfigSourceWire, ConfigValidateRequestWire, ConfigWritePlanWire,
    ListStrategy as ConfigListStrategy, LocalCommandDigestRequestWire,
    LocalCommandDigestWire, LocalCommandProjectionRequestWire,
    LocalCommandProjectionWire, LocalTrustDecisionRequestWire,
    LocalTrustDecisionWire, LocalTrustFilterRequestWire, LocalTrustFilterWire,
    CONFIG_WIRE_SCHEMA_VERSION, LOCAL_COMMAND_DIGEST_DOMAIN,
    LOCAL_COMMAND_TRUST_POLICY_VERSION,
    LOCAL_COMMAND_TRUST_WIRE_SCHEMA_VERSION,
};
pub use content_layout::{
    is_invokable_memory_stem, is_reserved_memory_reference, memory_note_issue,
    memory_reference_name, memory_reference_stem,
    reserved_memory_namespace_issue, resolve_layout_candidates,
    sase_content_layout, skill_placement_issue, skill_reference_name,
    split_skill_reference_name, ChezmoiContentLayoutWire,
    CompatibleLayoutPathWire, HomeContentLayoutWire,
    LayoutCandidateResolutionWire, LayoutCollisionPolicyWire,
    LayoutPathRoleWire, LayoutPathWire, LayoutTrackingWire, MemorySourceWire,
    MemoryTierWire, ProjectContentLayoutWire, SaseContentLayoutWire,
    SkillPlacementIssueWire, SkillPlacementRuleWire, SkillSourceWire,
    CONTENT_LAYOUT_SCHEMA_VERSION, MEMORY_NAMESPACE_SEGMENT,
    MEMORY_README_FILENAME, REF_DIRECTORY_SEGMENT, SKILL_DIRECTORY_SEGMENT,
    SKILL_NAMESPACE_SEGMENT,
};
pub use continuation::{
    freeze_continuation_policy, new_continuation_delivery_record,
    plan_continuation_budget, plan_continuation_replay,
    resolve_continuation_policy, select_continuation_evidence,
    transition_continuation_delivery, validate_agent_delta,
    validate_continuation_delivery_record, validate_continuation_graph,
    validate_continuation_intent, validate_continuation_node,
    validate_continuation_node_value, validate_continuation_policy,
    validate_diagnostic_manifest, validate_monitor_result,
    AgentDeltaStatusWire, ContinuationActionWire, ContinuationAttributionWire,
    ContinuationBranchAttributionWire, ContinuationBudgetDecisionKindWire,
    ContinuationBudgetDecisionWire, ContinuationBudgetReductionCandidateWire,
    ContinuationBudgetReductionKindWire, ContinuationBudgetRequestWire,
    ContinuationBudgetReserveWire, ContinuationByteRangeWire,
    ContinuationCheckpointCoverageWire, ContinuationDeliveryAttemptWire,
    ContinuationDeliveryDispositionWire, ContinuationDeliveryKeyWire,
    ContinuationDeliveryNewRequestWire, ContinuationDeliveryRecordWire,
    ContinuationDeliveryTransitionRequestWire, ContinuationError,
    ContinuationEvidenceContextKindWire, ContinuationEvidenceLimitsWire,
    ContinuationEvidencePolicyWire, ContinuationEvidenceSelectionRequestWire,
    ContinuationEvidenceSelectionWire, ContinuationExecutionIdentityWire,
    ContinuationFrozenBranchesWire, ContinuationFrozenPolicyWire,
    ContinuationGraphValidationWire, ContinuationIntentWire,
    ContinuationModelRouteWire, ContinuationNodeKindWire, ContinuationNodeWire,
    ContinuationOmissionWire, ContinuationOutcomePolicyWire,
    ContinuationParentEdgeWire, ContinuationPolicyBranchWire,
    ContinuationPolicyDecisionWire, ContinuationPolicyFreezeRequestWire,
    ContinuationPolicyResolutionRequestWire,
    ContinuationPromptSegmentProvenanceWire, ContinuationPromptSegmentWire,
    ContinuationRenderedComponentSizesWire, ContinuationRenderedComponentWire,
    ContinuationReplayBlockWire, ContinuationReplayManifestWire,
    ContinuationReplayPlanRequestWire, DiagnosticManifestWire,
    DiagnosticStageStatusWire, DiagnosticStageWire, MonitorOutcomeWire,
    MonitorResultWire, MonitorTimeoutKindWire, RetainedLogMetadataWire,
    CONTINUATION_WIRE_SCHEMA_VERSION,
};
pub use disk_cleanup_outcome::{
    normalize_disk_cleanup_outcome, DiskCleanupOutcomeError,
    DiskCleanupOutcomeProblemWire, DiskCleanupOutcomeRequestWire,
    DiskCleanupOutcomeResultWire, DiskCleanupOwnerOutcomeWire,
    DiskCleanupOwnerResultWire, CLEANUP_OUTCOME_STATUS_BLOCKED,
    CLEANUP_OUTCOME_STATUS_FAILED, CLEANUP_OUTCOME_STATUS_INCOMPLETE,
    CLEANUP_OUTCOME_STATUS_SUCCESS, DISK_CLEANUP_OUTCOME_WIRE_SCHEMA_VERSION,
};
pub use disk_inventory::{
    classify_disk_inventory, DiskInventoryError, DiskInventoryInputRowWire,
    DiskInventoryRequestWire, DiskInventoryResultWire, DiskInventoryRowWire,
    DISK_INVENTORY_COVERAGE_COMPLETE, DISK_INVENTORY_COVERAGE_PARTIAL,
    DISK_INVENTORY_COVERAGE_UNRESOLVED, DISK_INVENTORY_WIRE_SCHEMA_VERSION,
};
pub use disk_pressure::{
    classify_disk_pressure, DiskPressureError,
    DiskPressureObservationResultWire, DiskPressureObservationWire,
    DiskPressureOwnerRowWire, DiskPressureRequestWire, DiskPressureResultWire,
    DISK_PRESSURE_WIRE_SCHEMA_VERSION, PRESSURE_STATUS_ERROR,
    PRESSURE_STATUS_OK, PRESSURE_STATUS_WARN,
};
pub use editor::{
    analyze_artifact_refs as editor_analyze_artifact_refs,
    analyze_document as editor_analyze_document,
    analyze_document_with_snapshot as editor_analyze_document_with_snapshot,
    apply_vcs_ref_selection as editor_apply_vcs_ref_selection,
    apply_vcs_repo_selection as editor_apply_vcs_repo_selection,
    argument_diagnostics_with_snapshot as editor_argument_diagnostics_with_snapshot,
    assist_entries_from_catalog as editor_assist_entries_from_catalog,
    build_agent_completion_candidates as editor_build_agent_completion_candidates,
    build_artifact_ref_kind_completion_candidates as editor_build_artifact_ref_kind_completion_candidates,
    build_artifact_ref_payload_completion_candidates as editor_build_artifact_ref_payload_completion_candidates,
    build_artifact_ref_payload_inventory as editor_build_artifact_ref_payload_inventory,
    build_at_reference_menu as editor_build_at_reference_menu,
    build_at_reference_menu_with_options as editor_build_at_reference_menu_with_options,
    build_at_reference_menu_with_payload_index as editor_build_at_reference_menu_with_payload_index,
    build_bead_completion_candidates as editor_build_bead_completion_candidates,
    build_directive_clause_candidates as editor_build_directive_clause_candidates,
    build_directive_completion_candidates as editor_build_directive_completion_candidates,
    build_directive_completion_candidates_with_flags as editor_build_directive_completion_candidates_with_flags,
    build_directive_keyword_candidates as editor_build_directive_keyword_candidates,
    build_file_completion_candidates as editor_build_file_completion_candidates,
    build_file_completion_candidates_with_base as editor_build_file_completion_candidates_with_base,
    build_file_history_completion_candidates as editor_build_file_history_completion_candidates,
    build_identity_target_candidates as editor_build_identity_target_candidates,
    build_placeholder_completion_candidates as editor_build_placeholder_completion_candidates,
    build_snippet_completion_candidates as editor_build_snippet_completion_candidates,
    build_vcs_project_completion_candidates_with_targets as editor_build_vcs_project_completion_candidates_with_targets,
    build_vcs_ref_completion_candidates as editor_build_vcs_ref_completion_candidates,
    build_vcs_repo_completion_candidates as editor_build_vcs_repo_completion_candidates,
    build_wait_completion_candidates as editor_build_wait_completion_candidates,
    build_wait_completion_candidates_for_form as editor_build_wait_completion_candidates_for_form,
    canonical_directive_name as editor_canonical_directive_name,
    classify_completion_context as editor_classify_completion_context,
    classify_completion_context_with_artifacts_and_workflows as editor_classify_completion_context_with_artifacts_and_workflows,
    classify_completion_context_with_workflows as editor_classify_completion_context_with_workflows,
    colon_args_skeleton as editor_colon_args_skeleton,
    compare_fuzzy as editor_compare_fuzzy,
    definition_at_position as editor_definition_at_position,
    detect_artifact_ref_context_at_position as editor_detect_artifact_ref_context_at_position,
    detect_at_reference_context as editor_detect_at_reference_context,
    detect_directive_context_at_position as editor_detect_directive_context_at_position,
    detect_model_alias_shortcut_context as editor_detect_model_alias_shortcut_context,
    detect_placeholder_context_at_position as editor_detect_placeholder_context_at_position,
    detect_vcs_ref_context_at_position as editor_detect_vcs_ref_context_at_position,
    detect_vcs_repo_context_at_position as editor_detect_vcs_repo_context_at_position,
    directive_allows_keywords as editor_directive_allows_keywords,
    directive_argument_candidates as editor_directive_argument_candidates,
    directive_contract as editor_directive_contract,
    directive_contract_with_flags as editor_directive_contract_with_flags,
    directive_is_hidden_from_name_completion as editor_directive_is_hidden_from_name_completion,
    directive_is_hidden_from_name_completion_with_flags as editor_directive_is_hidden_from_name_completion_with_flags,
    directive_metadata as editor_directive_metadata,
    directive_metadata_with_flags as editor_directive_metadata_with_flags,
    directive_snippet_recipes as editor_directive_snippet_recipes,
    directive_snippet_recipes_with_flags as editor_directive_snippet_recipes_with_flags,
    extract_placeholder_spans as editor_extract_placeholder_spans,
    extract_token_at_position as editor_extract_token_at_position,
    filter_explicit_model_shortcut_entries as editor_filter_explicit_model_shortcut_entries,
    filter_model_alias_shortcut_entries as editor_filter_model_alias_shortcut_entries,
    frontmatter_field_schema as editor_frontmatter_field_schema,
    frontmatter_input_type_schema as editor_frontmatter_input_type_schema,
    fuzzy_match as editor_fuzzy_match,
    hover_at_position as editor_hover_at_position,
    hover_at_position_with_flags as editor_hover_at_position_with_flags,
    hover_at_position_with_snapshot as editor_hover_at_position_with_snapshot,
    is_path_like_token as editor_is_path_like_token,
    is_slash_skill_like_token as editor_is_slash_skill_like_token,
    is_snippet_trigger_token as editor_is_snippet_trigger_token,
    is_vcs_project_trigger_token as editor_is_vcs_project_trigger_token,
    map_normalized_byte_offset_to_actual as editor_map_normalized_byte_offset_to_actual,
    map_normalized_range_to_actual as editor_map_normalized_range_to_actual,
    model_shortcut_context as editor_model_shortcut_context,
    model_shortcut_edit as editor_model_shortcut_edit,
    named_args_skeleton as editor_named_args_skeleton,
    normalize_macro_spacer_transition as editor_normalize_macro_spacer_transition,
    placeholder_input_names as editor_placeholder_input_names,
    plan_argument_colon_to_parentheses_edit as editor_plan_argument_colon_to_parentheses_edit,
    plan_argument_double_colon_to_parentheses_edit as editor_plan_argument_double_colon_to_parentheses_edit,
    plan_macro_completion_spacer_to_parentheses_edit as editor_plan_macro_completion_spacer_to_parentheses_edit,
    plan_model_alias_shortcut_edit as editor_plan_model_alias_shortcut_edit,
    queue_directive_diagnostics as editor_queue_directive_diagnostics,
    rank_and_filter_bead_entries as editor_rank_and_filter_bead_entries,
    raw_placeholder_fields as editor_raw_placeholder_fields,
    substitute_raw_placeholders as editor_substitute_raw_placeholders,
    typed_launch_directive_diagnostics as editor_typed_launch_directive_diagnostics,
    validate_frontmatter as editor_validate_frontmatter,
    validate_frontmatter_field as editor_validate_frontmatter_field,
    vcs_project_trigger_token as editor_vcs_project_trigger_token,
    AgentCatalogRequest, AgentCatalogResponse, AgentCompletionEntry,
    ArtifactRefCompletionMode, ArtifactRefCompletionTrigger,
    AtReferenceContextWire, AtReferenceGroup, AtReferenceInventoryWire,
    AtReferenceKindRowWire, AtReferenceMenuOptionsWire, AtReferenceMenuWire,
    AtReferencePathQueryWire, AtReferencePathRowWire, AtReferencePayloadIndex,
    AtReferencePayloadRowWire, AtReferenceRowWire, AtReferenceStage,
    BeadCompletionEntry, CompletionCandidate, CompletionContext,
    CompletionContextKind, CompletionList, DefinitionTarget,
    DiagnosticSeverity, DirectiveBodyKind, DirectiveClauseContext,
    DirectiveClauseKind, DirectiveCompletionInventories,
    DirectiveContractEntry, DirectiveFinalizerEntry, DirectiveMachineEntry,
    DirectiveMetadata, DirectiveModelAliasKey, DirectiveModelEntry,
    DirectiveSnippetRecipeContract, DirectiveSyntaxForm, DirectiveValueRole,
    DocumentSnapshot, EditorDiagnostic, EditorDiagnosticData,
    EditorDiagnosticSuggestion, EditorPosition, EditorRange, EditorTextEdit,
    FinalizerCatalogRequest, FinalizerCatalogResponse, FrontmatterFieldKind,
    FrontmatterFieldSchema, FrontmatterInputType, FuzzyMatch, HoverPayload,
    MacroCompletionSpacerWire, ModelAliasShortcutContextWire,
    ModelAliasShortcutEditWire, ModelShortcutContextWire,
    ModelShortcutEditWire, ModelShortcutKind, PlaceholderCandidate,
    PlaceholderCandidateSource, PlaceholderCompletion, PlaceholderContext,
    PlaceholderSpan, RawPlaceholderField, TokenInfo, VcsNamespaceEntry,
    VcsProjectEntry, VcsRefTrigger, VcsRepoCatalogRequest,
    VcsRepoCatalogResponse, VcsRepoEntry, VcsRepoTrigger,
    AGENT_CATALOG_SCHEMA_VERSION, AT_REFERENCE_MAX_GROUP_ROWS,
    BEAD_COMPLETION_LIMIT, DIRECTIVES as EDITOR_DIRECTIVES,
    EDITOR_WIRE_SCHEMA_VERSION, FINALIZER_CATALOG_SCHEMA_VERSION,
    MODEL_ALIAS_SHORTCUT_WIRE_SCHEMA_VERSION,
    MODEL_SHORTCUT_WIRE_SCHEMA_VERSION, PLACEHOLDER_MAX_INNER_CHARS,
    VCS_REPO_CATALOG_SCHEMA_VERSION,
};
pub use effort::{
    effort_level_description, is_valid_effort, resolve_effective_effort,
    split_model_effort, EffectiveEffortResolutionWire, EffectiveEffortSource,
    EFFORT_LEVELS_ORDERED, EFFORT_LEVELS_WITH_DESCRIPTIONS,
};
pub use effort_override::{
    clear_effort_override, effort_override_state_path, get_effort_override,
    set_effort_override_relative, set_effort_override_until,
    EffortOverrideError, EffortOverrideWire, EFFORT_OVERRIDE_STATE_FILENAME,
    EFFORT_OVERRIDE_WIRE_SCHEMA_VERSION,
};
pub use external_pr::{
    canonical_pull_request_url, plan_external_pr_import,
    CanonicalPullRequestUrl, ExternalPrImportPlanWire,
    ExternalPrImportRequestWire, LocalPatchWire, RemotePullRequestWire,
    EXTERNAL_PR_WIRE_SCHEMA_VERSION,
};
pub use feature_flag_state::{
    feature_flag_state_get, feature_flag_state_path,
    feature_flag_state_reconcile, feature_flag_state_set,
    FeatureFlagStateDiagnosticWire, FeatureFlagStateError,
    FeatureFlagStateReconcileOutcomeWire, FeatureFlagStateSetOutcomeWire,
    FeatureFlagStateSnapshotWire, FEATURE_FLAG_STATE_FILENAME,
    FEATURE_FLAG_STATE_MAX_BYTES, FEATURE_FLAG_STATE_WIRE_SCHEMA_VERSION,
};
pub use fenced_code::{
    fenced_block_details, fenced_block_details_wire, fenced_block_ranges,
    language_from_info_string, scan_directive_owned_fences,
    CodeDirectiveDiagnosticWire, CodeDirectiveScanWire, CodeDirectiveSpanWire,
    CodeLanguage, CodeValue, CodeValueWire, FencedBlock, FencedBlockWire,
    CODE_VALUE_WIRE_SCHEMA_VERSION,
};
pub use finalizer::{
    aggregate_finalizer_outcomes, authenticate_finalizer_plan,
    canonical_json_bytes, canonical_json_sha256, finalizer_context_digest,
    finalizer_digest_json_value, finalizer_digest_serializable,
    finalizer_instance_spec_digest, finalizer_plan_digest,
    finalizer_provider_spec_digest, project_finalizer_node_view,
    resolve_finalizer_plan, select_unscanned_coverage,
    suggest_unscanned_repair, validate_finalizer_context,
    validate_finalizer_deferral, validate_finalizer_instance_results,
    validate_finalizer_instance_spec, validate_finalizer_plan,
    validate_finalizer_provider_spec, validate_finalizer_submission,
    FinalizerAggregateResultWire, FinalizerAggregateStatusWire,
    FinalizerAssignedBeadWire, FinalizerAttemptWire, FinalizerContextWire,
    FinalizerDeferralReasonWire, FinalizerDeferralWire,
    FinalizerDiagnosticSeverityWire, FinalizerDiagnosticWire, FinalizerError,
    FinalizerInstancePolicyWire, FinalizerInstanceResultWire,
    FinalizerInstanceSpecWire, FinalizerInstanceStatusWire,
    FinalizerNodeViewRequestWire, FinalizerNodeViewWire,
    FinalizerObligationWire, FinalizerOutcomeEvidenceWire,
    FinalizerPayloadRequirementWire, FinalizerPlanEntryWire,
    FinalizerPlanInputWire, FinalizerPlanWire, FinalizerProviderCapabilityWire,
    FinalizerProviderSpecWire, FinalizerRefusalPolicyWire,
    FinalizerSelectorOpWire, FinalizerSubmissionEnvelopeWire,
    FinalizerSubmissionPayloadWire, FinalizerSubmissionValidationWire,
    FinalizerTriggerKindWire, RunViewAppearanceWire, RunViewDeclarationWire,
    RunViewDispositionWire, RunViewDriftWire, RunViewError,
    RunViewEvidenceWire, RunViewFileInputWire, RunViewInstanceInputWire,
    RunViewNodeInstanceWire, RunViewRecoveryTurnWire, RunViewRunInputWire,
    RunViewRunInstanceWire, RunViewRunKindWire, RunViewRunWire,
    RunViewTextInputWire, RunViewUnselectedWire, UnscannedCandidateWire,
    UnscannedCloneWire, UnscannedCoverageRequestWire,
    UnscannedCoverageResponseWire, UnscannedRepairRecordWire,
    UnscannedRepairRequestWire, UnscannedRepairResponseWire,
    FINALIZER_WIRE_SCHEMA_VERSION, RUN_VIEW_MAX_BYTES, RUN_VIEW_TEXT_CAP_CHARS,
    RUN_VIEW_WIRE_SCHEMA_VERSION, UNSCANNED_WIRE_SCHEMA_VERSION,
};
pub use fleet_agent_session::{
    agent_session_id_for_record, agent_session_key_for_record,
    agent_session_turn, concrete_agent_session_turn_kind,
    record_is_concrete_agent_session_turn, tracked_parent_timestamp,
    ConcreteAgentSessionTurnKind,
};
pub use fleet_attention::{
    decide_attention_notices, decide_fleet_attention_replay,
    evaluate_attention_precondition, fleet_attention_payload_fingerprint,
    project_fleet_attention, project_fleet_attention_inventory,
    validate_fleet_attention_intent,
    validate_fleet_attention_inventory_request,
    validate_fleet_attention_inventory_response,
    validate_fleet_attention_request, DurableFleetAttentionRecordWire,
    FleetAttentionDecisionRequestWire, FleetAttentionDecisionWire,
    FleetAttentionEntryWire, FleetAttentionIntentWire,
    FleetAttentionInventoryPageWire, FleetAttentionInventoryRequestWire,
    FleetAttentionInventoryResponseWire, FleetAttentionKindWire,
    FleetAttentionLogicalIdentityWire, FleetAttentionNoticeDecisionWire,
    FleetAttentionNoticeLedgerEntryWire, FleetAttentionNotificationRowWire,
    FleetAttentionOptionWire, FleetAttentionOutcomeWire,
    FleetAttentionPreconditionDecisionWire,
    FleetAttentionPreconditionReasonWire, FleetAttentionQuestionFormWire,
    FleetAttentionReceiptWire, FleetAttentionRequestKeyWire,
    FleetAttentionRequestWire, FleetAttentionResponseWire,
    FleetAttentionSnapshotWire, FleetAttentionStateWire,
    FLEET_ATTENTION_CAPABILITY_ANSWER_QUESTION,
    FLEET_ATTENTION_CAPABILITY_APPROVE_GATE, FLEET_ATTENTION_DEFAULT_PAGE_ROWS,
    FLEET_ATTENTION_MAX_PAGE_ROWS,
};
pub use fleet_catalog::{
    assemble_fleet_catalog, row_kind_for_record, select_fleet_presentation,
    AssembleFleetCatalogRequestWire, AssembleFleetCatalogResponseWire,
    FleetPresentationSelection, PresentationContext, PresentationRecordFacts,
};
pub use fleet_contract::{
    accumulate_fleet_catalog_page, classify_cursor_replay,
    count_focus_and_fleet, count_focus_and_fleet_from_federation,
    count_logical_agents, cursor_replay_reason_to_resync_reason,
    decide_fleet_launch_replay, decide_operation_replay,
    ensure_installation_identity, fleet_catalog_snapshot_id,
    fleet_content_read_limit, fleet_contract_schema_version,
    fleet_count_revision, fleet_launch_payload_fingerprint,
    fleet_project_eligibility_limit, instance_locator_key,
    load_installation_identity, logical_locator_key,
    migrate_installation_identity, normalize_fleet_federation_response,
    operation_payload_fingerprint, project_resolved_agent_detail,
    project_resolved_agent_summary, reconcile_follow_records,
    rotate_installation_identity, select_fleet_catalog_page,
    select_fleet_logical_batch, validate_connection_plan,
    validate_content_handle, validate_fleet_authoritative_snapshot,
    validate_fleet_catalog_cursor, validate_fleet_catalog_query,
    validate_fleet_catalog_snapshot_id, validate_fleet_content_read_request,
    validate_fleet_detail_request, validate_fleet_invalidation_event,
    validate_fleet_launch_intent, validate_fleet_launch_request,
    validate_fleet_logical_agent_counts, validate_fleet_logical_batch_request,
    validate_fleet_project_eligibility_request, validate_fleet_replay_capacity,
    validate_fleet_snapshot_freshness, validate_resolved_agent_summary,
    validate_store_cursor, AgentInstanceLocatorWire, CacheFreshnessRequestWire,
    CacheFreshnessWire, CapabilitySetWire, ConnectionHealthWire,
    ConnectionPlanWire, ContentHandleKindWire, ContentHandleWire,
    ContentMetadataWire, CursorReplayClassificationWire,
    CursorReplayDecisionWire, CursorReplayReasonWire, CursorReplayRequestWire,
    DurableFleetLaunchRecordWire, DurableOperationRecordWire,
    FleetAuthoritativeSnapshotWire, FleetCatalogAccumulationActionWire,
    FleetCatalogAccumulationDecisionWire, FleetCatalogAccumulationRequestWire,
    FleetCatalogAccumulationStateWire, FleetCatalogContinuationStateWire,
    FleetCatalogContinuationWire, FleetCatalogPageSelectionWire,
    FleetCatalogPageWire, FleetCatalogQueryWire, FleetCatalogResetReasonWire,
    FleetCatalogScopeWire, FleetConnectionKindWire,
    FleetContentReadRequestWire, FleetContentReadResponseWire,
    FleetContractError, FleetCountBasisWire, FleetDetailRequestWire,
    FleetDetailResponseWire, FleetEnvelopeDiagnosticWire,
    FleetEventStreamItemWire, FleetFederationNormalizeRequestWire,
    FleetHostCountInputWire, FleetHostCountWire, FleetInvalidationEventWire,
    FleetInvalidationKindWire, FleetLaunchDecisionRequestWire,
    FleetLaunchDecisionWire, FleetLaunchIntentWire,
    FleetLaunchProjectContextWire, FleetLaunchReceiptWire,
    FleetLaunchReferenceKindWire, FleetLaunchReferenceWire,
    FleetLaunchRequestWire, FleetLaunchResponseWire,
    FleetLogicalAgentCountsRequestWire, FleetLogicalAgentCountsWire,
    FleetLogicalBatchEntryWire, FleetLogicalBatchRequestWire,
    FleetLogicalBatchResponseWire, FleetNormalizedHostWire,
    FleetNormalizedReadResponseWire, FleetProjectEligibilityRequestWire,
    FleetProjectEligibilityResponseWire, FleetProjectEligibilityWire,
    FleetResyncReasonWire, FleetResyncRequiredWire, FleetRowKindWire,
    FleetScopeCountsWire, FleetSnapshotFreshnessWire, FleetStatusBucketWire,
    FleetSummaryResponseWire, FocusFleetCountsRequestWire,
    FocusFleetCountsWire, FocusFleetFederationCountsRequestWire,
    FollowActivationWire, FollowAgentSessionPromotionWire, FollowCreatedByWire,
    FollowDiagnosticSeverityWire, FollowDiagnosticWire,
    FollowReconciliationRequestWire, FollowReconciliationWire,
    FollowRecordWire, FollowStateWire, FollowTombstoneWire,
    HumanDisplayLabelsWire, InstallationIdentityEnsureOutcomeWire,
    InstallationIdentityLoadOutcomeWire,
    InstallationIdentityMigrateOutcomeWire,
    InstallationIdentityMigrateRequestWire, InstallationIdentityRecordWire,
    InstallationIdentityRotateOutcomeWire,
    InstallationIdentityRotateRequestWire, LogicalAgentLocatorWire,
    ObservationFreshnessWire, OperationDecisionKindWire,
    OperationDecisionReasonWire, OperationDecisionRequestWire,
    OperationDecisionWire, OperationReceiptStateWire, OperationReceiptWire,
    OriginLocatorWire, OwnerDisplayNameRequestWire, OwnerDisplayNameWire,
    OwnerLivenessWire, OwnerResolutionFactsWire, PayloadFingerprintRequestWire,
    PayloadFingerprintWire, ProjectLocatorWire, ResolvedAgentDetailWire,
    ResolvedAgentProjectionRequestWire, ResolvedAgentSummaryWire,
    ResourceRevisionWire, RuntimeDurationRequestWire, RuntimeDurationStateWire,
    RuntimeDurationWire, ScopedOperationKeyWire, StoreCursorWire,
    TlsTrustModeWire, TlsTrustSettingsWire, FLEET_CONTRACT_SCHEMA_VERSION,
    FLEET_INITIAL_CURSOR_GENERATION, FLEET_INSTALLATION_IDENTITY_FILENAME,
    FLEET_INSTALLATION_IDENTITY_MAX_BYTES,
    FLEET_INSTALLATION_IDENTITY_SCHEMA_VERSION, FLEET_INSTALLATION_ID_PREFIX,
    FLEET_PROTOCOL_VERSION, FLEET_READ_DEFAULT_CONTENT_BYTES,
    FLEET_READ_DEFAULT_PAGE_ROWS, FLEET_READ_DEFAULT_REPLAY_EVENTS,
    FLEET_READ_MAX_BATCH_IDS, FLEET_READ_MAX_CONTENT_BYTES,
    FLEET_READ_MAX_FILTER_BYTES, FLEET_READ_MAX_PAGE_ROWS,
    FLEET_READ_MAX_PROJECT_IDS, FLEET_READ_MAX_QUERY_BYTES,
    FLEET_READ_MAX_REPLAY_EVENTS,
};
pub use fleet_follow_promotion::{
    followed_batch_agent_session_promotions,
    FollowedBatchAgentSessionPromotionRequestWire,
    FollowedBatchAgentSessionPromotionResultWire,
};
pub use fleet_mutation::{
    decide_fleet_mutation_replay, evaluate_mutation_precondition,
    fleet_mutation_payload_fingerprint, partition_bulk_targets,
    validate_fleet_mutation_intent, validate_fleet_mutation_request,
    DurableFleetMutationRecordWire, FleetBulkOriginGroupWire,
    FleetBulkPartitionWire, FleetBulkTargetWire,
    FleetMutationDecisionRequestWire, FleetMutationDecisionWire,
    FleetMutationIntentWire, FleetMutationKindWire, FleetMutationOutcomeWire,
    FleetMutationPreconditionDecisionWire, FleetMutationPreconditionReasonWire,
    FleetMutationReceiptWire, FleetMutationRequestWire,
    FleetMutationResponseWire, FLEET_MUTATION_CAPABILITY_FORK,
    FLEET_MUTATION_CAPABILITY_RETRY, FLEET_MUTATION_CAPABILITY_STOP,
};
pub use fleet_presentation::{
    decide_fleet_presentation, FleetPresentationCandidateWire,
    FleetPresentationDecisionWire, FleetPresentationRequestWire,
    FLEET_PRESENTATION_RECENT_TERMINAL_MAX_ROWS,
    FLEET_PRESENTATION_RECENT_TERMINAL_WINDOW_SECONDS,
};
pub use gate_followup::{
    decide_gate_followup, gate_followup_attempt_id,
    gate_followup_decision_request_from_json_value, GateFollowupAttemptWire,
    GateFollowupDecisionRequestWire, GateFollowupDecisionWire,
    GateFollowupError, GateFollowupSuccessorEvidenceWire, ATTEMPT_STAGE_FAILED,
    ATTEMPT_STAGE_LAUNCHED, ATTEMPT_STAGE_LAUNCHING, ATTEMPT_STAGE_PENDING,
    ATTEMPT_STAGE_PREPARING, ATTEMPT_STAGE_RECORDING, DISPOSITION_AMBIGUOUS,
    DISPOSITION_FAILED, DISPOSITION_INTENTIONAL_NONE, DISPOSITION_INTERRUPTED,
    DISPOSITION_IN_PROGRESS, DISPOSITION_LAUNCHED,
    DISPOSITION_LAUNCHED_DEGRADED, DISPOSITION_NOT_LAUNCHABLE,
    DISPOSITION_SUPPRESSED, GATE_FOLLOWUP_WIRE_SCHEMA_VERSION, MODE_DIAGNOSE,
    MODE_RESUME, MODE_SETTLE, OUTCOME_FAILED, OUTCOME_LAUNCHED,
    OUTCOME_LAUNCHED_DEGRADED, OUTCOME_NOT_LAUNCHABLE, OUTCOME_SUPPRESSED,
    RECOVERY_ADOPT, RECOVERY_NOOP, RECOVERY_REPORT_AMBIGUOUS, RECOVERY_RESUME,
    RECOVERY_WAIT,
};
pub use git_object_sharing::{
    plan_git_object_sharing, GitObjectSharingError,
    GitObjectSharingPlanRequestWire, GitObjectSharingPlanWire,
    GIT_OBJECT_SHARING_ACTION_DELETE, GIT_OBJECT_SHARING_ACTION_FAIL,
    GIT_OBJECT_SHARING_ACTION_NONE, GIT_OBJECT_SHARING_ACTION_WRITE,
    GIT_OBJECT_SHARING_CONTEXT_EXISTING_REUSE,
    GIT_OBJECT_SHARING_CONTEXT_MAINTENANCE_COMPACT,
    GIT_OBJECT_SHARING_CONTEXT_MAINTENANCE_DISSOCIATE,
    GIT_OBJECT_SHARING_CONTEXT_MAINTENANCE_REPAIR,
    GIT_OBJECT_SHARING_CONTEXT_NEW_CHECKOUT,
    GIT_OBJECT_SHARING_WIRE_SCHEMA_VERSION,
};
pub use git_query::{
    derive_git_workspace_name, parse_git_branch_name,
    parse_git_conflicted_files, parse_git_local_changes,
    parse_git_name_status_z, GitNameStatusEntryWire,
    GIT_QUERY_WIRE_SCHEMA_VERSION,
};
pub use glossary::{
    build_glossary_catalog, compile_glossary_catalog,
    validate_glossary_entries, CompiledGlossaryCatalog, GlossaryCatalogWire,
    GlossaryDiagnosticWire, GlossaryEntryWire, GlossaryError,
    GlossaryInputEntryWire, GlossarySegmentWire, GlossarySourceWire,
    GlossarySpanWire, GLOSSARY_WIRE_SCHEMA_VERSION,
};
pub use hold_directive::{
    collect_hold_fields, collect_hold_fields_with_flags, format_hold_directive,
    hold_fields_to_selectors, hold_fields_to_selectors_with_identity,
    HoldArgWire, HoldCollectResultWire, HoldFieldsWire, HoldOccurrenceWire,
    HoldParseErrorWire, HoldScopeWire, HoldSelectorIdentityWire,
};
pub use host_bridge::{
    split_command_words, CommandHelperHostBridge, DynHelperHostBridge,
    EditorMacroCatalogEntryWire, EditorMacroCatalogRequestWire,
    EditorMacroCatalogResponseWire, EditorMacroCatalogStatsWire,
    EditorSnippetCatalogRequestWire, EditorSnippetCatalogResponseWire,
    EditorSnippetCatalogStatsWire, EditorSnippetEntryWire, HelperHostBridge,
    HostBridgeError, MobileBeadDetailWire, MobileBeadListRequestWire,
    MobileBeadListResponseWire, MobileBeadShowRequestWire,
    MobileBeadShowResponseWire, MobileBeadSummaryWire,
    MobileChangeSpecTagEntryWire, MobileChangeSpecTagListRequestWire,
    MobileChangeSpecTagListResponseWire, MobileHelperProjectContextWire,
    MobileHelperProjectScopeWire, MobileHelperResultWire,
    MobileHelperSkippedWire, MobileHelperStatusWire, MobileInputChoiceWire,
    MobileMacroCatalogAttachmentWire, MobileMacroCatalogEntryWire,
    MobileMacroCatalogRequestWire, MobileMacroCatalogResponseWire,
    MobileMacroCatalogStatsWire, MobileMacroInputWire, MobilePatchTagEntryWire,
    MobilePatchTagListRequestWire, MobilePatchTagListResponseWire,
    MobileUpdateJobStatusWire, MobileUpdateJobWire,
    MobileUpdateStartRequestWire, MobileUpdateStartResponseWire,
    MobileUpdateStatusRequestWire, MobileUpdateStatusResponseWire,
    StaticHelperHostBridge, UnavailableHelperHostBridge,
    EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
};
pub use host_liveness::{
    command_looks_like_agent, match_home_marker, match_project_claims,
    observe_owner_process, owner_process_pid, status_is_zombie,
    verified_owner_is_live, FilesystemRecordIdentityProbe,
    HostOwnerLivenessObserver, HostProcessObservation, HostProcessProbe,
    OwnerLivenessObserver, OwnerProcessObservation, ProcHostProcessProbe,
    RecordIdentityMatch, RecordIdentityProbe,
};
pub use machine_hood::{
    machine_hood_of, qualify_machine_agent_name, strip_machine_agent_name,
    validate_machine_name, MachineNameError,
};
pub use machine_setup::{
    assess_machine_init_review, classify_tailnet_discovery,
    classify_tailnet_health, merge_machine_init_review,
    reconcile_machine_enrollments, DiscoveryCandidateWire, EnrolledMachineWire,
    MachineInitReviewAssessmentRequestWire,
    MachineInitReviewAssessmentResultWire, MachineInitReviewEntryWire,
    MachineInitReviewMergeRequestWire, MachineInitReviewStateWire,
    MachineReconcileRequestWire, MachineReconcileResultWire,
    MachineSetupDiagnosticWire, MachineSetupError, ReconciledCandidateWire,
    TailnetDiscoveryRequestWire, TailnetDiscoveryResultWire,
    TailnetHealthObservationWire, TailnetHealthRequestWire,
    TailnetHealthResultWire, TailnetPeerWire, COMPATIBILITY_COMPATIBLE,
    COMPATIBILITY_INCOMPATIBLE, COMPATIBILITY_UNKNOWN, ENDPOINT_SOURCE_DNS,
    ENDPOINT_SOURCE_OVERRIDE, MACHINE_SETUP_WIRE_SCHEMA_VERSION,
    RECONCILE_STATUS_ENROLLED, RECONCILE_STATUS_NEW, RECONCILE_STATUS_REPAIR,
    SASE_GATEWAY_HEALTH_SERVICE, TAILNET_PROVIDER_REF,
};
pub use macro_catalog::load_editor_snippet_catalog;
pub use managed_origin::{
    decide_managed_origin_reconciliation, ManagedOriginPushUrlRewriteWire,
    ManagedOriginReconciliationDecisionWire,
    ManagedOriginReconciliationRequestWire, MANAGED_ORIGIN_ACTION_FAIL,
    MANAGED_ORIGIN_ACTION_NONE, MANAGED_ORIGIN_ACTION_REWRITE,
    MANAGED_ORIGIN_RECONCILIATION_WIRE_SCHEMA_VERSION,
};
pub use managed_tmp::{
    reap_managed_tmpdir, ManagedTmpReapError, ManagedTmpReapRequestWire,
    ManagedTmpReapResultWire, MANAGED_TMP_REAP_WIRE_SCHEMA_VERSION,
};
pub use markdown_link_refs::{
    allocate_markdown_reference_label, append_markdown_reference_definitions,
    scan_markdown_reference_links, MarkdownReferenceDefinitionWire,
    MarkdownReferenceScanWire, MARKDOWN_LINK_REFS_WIRE_SCHEMA_VERSION,
};
pub use migration::{
    acquire_bounded_lock as acquire_migration_bounded_lock, classify,
    classify_many, convert_gate_bundles_apply, convert_gate_bundles_plan,
    convert_gate_bundles_verify, convert_patch_records_apply,
    convert_patch_records_plan, convert_patch_records_verify,
    fingerprint as migration_fingerprint, gate_bundle_request_sha256,
    plan_next_step, reconcile_plan as reconcile_migration_procs,
    tree_digest as migration_tree_digest, GateBundleConvertApplyWire,
    GateBundleConvertFactsWire, GateBundleConvertPlanWire,
    GateBundleConvertVerifyWire, MigrationBackupRecord,
    MigrationCanonicalProcRefWire, MigrationConflictRecord,
    MigrationDigestError, MigrationDigestMismatchWire,
    MigrationFingerprintWire, MigrationHeldLock, MigrationJournalRecord,
    MigrationJournalStateWire, MigrationLegacyProcRowWire, MigrationLockError,
    MigrationManifest, MigrationOperationEntry, MigrationProcConflictWire,
    MigrationProcMatchWire, MigrationProcReconcilePlanWire,
    MigrationRefusalWire, MigrationResidueClassificationWire,
    MigrationResidueDecisionWire, MigrationResidueEntryWire,
    MigrationResidueFactsWire, MigrationResumePlanWire,
    MigrationTreeDigestEntryWire, MigrationTreeDigestWire,
    PatchRecordsConversionCountsWire, PatchRecordsConvertApplyWire,
    PatchRecordsConvertFactsWire, PatchRecordsConvertPlanWire,
    PatchRecordsConvertVerifyWire, MIGRATION_FINGERPRINT_ALGORITHM,
    MIGRATION_TREE_DIGEST_ALGORITHM, MIGRATION_WIRE_SCHEMA_VERSION,
};
pub use model_completion::{
    filter_model_completion_candidates, filter_model_completion_entries,
    ModelCompletionCandidateWire, ModelCompletionEntryWire,
    MODEL_COMPLETION_ENTRY_WIRE_FIELDS,
};
pub use model_route::{
    public_size_alias, select_epic_land_model, size_model_route,
    size_model_route_from_name, EpicLandModelRouteWire, EpicLandModelSource,
    ModelRouteError, SizeModelRouteWire, PUBLIC_SIZE_ALIASES,
    PUBLIC_SIZE_ALIAS_NAMES,
};
pub use model_validity::{
    classify_model_value, ClassifyModelValueRequestWire,
    ClassifyModelValueResultWire, ModelValidityError, ModelValiditySnapshot,
};
pub use notifications::{
    append_notification, append_notification_counts,
    apply_notification_state_update, apply_notification_state_update_counts,
    cleanup_stale_pending_actions, current_unix_time,
    legacy_telegram_pending_actions_path, mark_pending_action_handled,
    merge_pending_action_transport, mobile_action_detail_from_notification,
    mobile_attachment_manifest_from_path, mobile_notification_card_from_wire,
    notification_activity_at, notification_activity_cursor,
    pending_action_from_notification, pending_action_identity,
    pending_action_state_for_notification, pending_action_state_from_store,
    pending_action_store_path, pending_action_transport,
    plan_question_action_response, plan_question_action_response_from_bytes,
    read_current_notifications_snapshot, read_notifications_snapshot,
    read_notifications_snapshot_with_options, read_pending_action_store,
    register_pending_action, remove_pending_action,
    resolve_notification_prefix, resolve_pending_action_prefix,
    rewrite_notifications, rewrite_notifications_counts, ActionResultWire,
    GateActionRequestWire, GateBranchWire, GateFeedbackModeWire,
    GateOptionWire, GateSubmitWire, MobileActionDetailWire,
    MobileActionKindWire, MobileActionPlanErrorCodeWire,
    MobileActionPlanErrorWire, MobileActionStateWire, MobileActionSummaryWire,
    MobileAttachmentKindWire, MobileAttachmentManifestWire,
    MobileGateInputFieldWire, MobileNotificationCardWire,
    MobileNotificationDetailResponseWire, MobileNotificationListRequestWire,
    MobileNotificationListResponseWire, NotificationAgentKeyWire,
    NotificationCountsWire, NotificationStateUpdateWire,
    NotificationStoreSnapshotWire, NotificationStoreStatsWire,
    NotificationUpdateOutcomeWire, NotificationWire, PendingActionIdentityWire,
    PendingActionPrefixResolutionWire, PendingActionStoreWire,
    PendingActionTransportRequestWire, PendingActionTransportWire,
    PendingActionWire, QuestionActionChoiceWire, QuestionActionRequestWire,
    DEFAULT_PENDING_ACTION_PREFIX_LEN, DEFAULT_PENDING_ACTION_STALE_SECONDS,
    MOBILE_NOTIFICATION_WIRE_SCHEMA_VERSION,
    NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
    PENDING_ACTION_STORE_WIRE_SCHEMA_VERSION,
};
pub use parser::{parse_patch_project_bytes, parse_project_bytes};
pub use pending_commit_checkpoint::{
    decide_pending_commit_checkpoint_recovery,
    PendingCommitCheckpointDecisionWire, PendingCommitCheckpointRequestWire,
    PENDING_COMMIT_CHECKPOINT_ACTION_FAIL,
    PENDING_COMMIT_CHECKPOINT_ACTION_NONE,
    PENDING_COMMIT_CHECKPOINT_ACTION_RESUME,
    PENDING_COMMIT_CHECKPOINT_WIRE_SCHEMA_VERSION,
};
pub use perf_logs::{
    perf_logs_query, PerfAgentLoadStageWire, PerfAgentLoadsSnapshotWire,
    PerfCountWire, PerfExternalToolWaitsSnapshotWire, PerfGitOpsSnapshotWire,
    PerfLaunchStageWire, PerfLaunchesSnapshotWire, PerfLogCoverageWire,
    PerfLogSourceIdWire, PerfLogSourceWire, PerfLogsQueryWire,
    PerfLogsSnapshotWire, PerfNumericSummaryWire, PerfStageSummaryWire,
    PerfStallEventStatsWire, PerfStallsSnapshotWire,
    PerfStartupSeriesPointWire, PerfStartupSessionWire,
    PerfStartupSnapshotWire, PERF_LOGS_WIRE_SCHEMA_VERSION,
};
pub use plan::{
    canonicalize_plan_reference, parse_plan_reference, parse_sdd_artifact_link,
    plan_frontmatter_schema, plan_validate, plan_validate_with_mode,
    read_plans, render_plan_reference, render_sdd_artifact_link,
    resolve_plan_reference, sdd_plan_header_block_span, search_plans,
    upsert_sdd_artifact_link, ParsedPlanReference, PlanDiagnosticWire,
    PlanError, PlanFrontmatterFieldSpecWire, PlanPhaseWire,
    PlanReferenceResolutionWire, PlanSearchMatchWire, PlanValidationMode,
    PlanValidationResultWire, PlanWire, SddArtifactDocumentWire,
    SddArtifactLinkKindWire, SddArtifactLinkTypeWire,
    SddLegacyArtifactLinkWire, ValidatedPlanWire,
    PLAN_READ_WIRE_SCHEMA_VERSION,
    PLAN_REFERENCE_RESOLUTION_WIRE_SCHEMA_VERSION, PLAN_SEARCH_FIELD_NAMES,
    PLAN_SEARCH_WIRE_SCHEMA_VERSION, PLAN_WIRE_SCHEMA_VERSION,
};
pub use procs::{
    append_proc, begin_proc_settlement, claim_proc_supervisor, finish_proc,
    prune_procs, read_procs_snapshot, request_proc_stop, reserve_proc,
    select_settlement_outcome, update_proc, ProcAppendOutcomeWire,
    ProcFinishWire, ProcObservedSettlementOutcomeWire, ProcPruneOutcomeWire,
    ProcReserveOutcomeWire, ProcReserveWire, ProcServiceWire,
    ProcSettlementWire, ProcStopRequestWire, ProcStoreError,
    ProcStoreSnapshotWire, ProcStoreStatsWire, ProcSupervisorClaimWire,
    ProcUpdateOutcomeWire, ProcUpdateWire, ProcWire, PROC_WIRE_SCHEMA_VERSION,
    SUPPORTED_PROC_WIRE_SCHEMA_VERSIONS,
};
pub use project_spec::{
    active_project_spec_filename, apply_project_aliases_update,
    apply_project_lifecycle_update, archive_project_spec_filename,
    is_archive_project_spec, legacy_active_project_spec_filename,
    legacy_archive_project_spec_filename, list_project_records,
    preferred_project_spec_path, project_spec_basename,
    read_project_lifecycle_from_content, to_active_project_spec_path,
    to_archive_project_spec_path, ProjectLifecycleError, ProjectLifecycleState,
    ProjectLifecycleWire, ProjectRecordWire, LEGACY_PROJECT_SPEC_EXTENSION,
    PROJECT_LIFECYCLE_WIRE_SCHEMA_VERSION, PROJECT_SPEC_ARCHIVE_SUFFIX,
    PROJECT_SPEC_EXTENSION,
};
pub use prompt_archive::{
    prompt_archive_inventory, PromptArchiveDocumentWire,
    PromptArchiveInventoryRequestWire, PromptArchiveInventoryWire,
    PROMPT_ARCHIVE_INVENTORY_WIRE_SCHEMA_VERSION,
};
pub use prompt_history_filter::{
    build_prompt_history_seed, compile_prompt_history_query,
    encode_prompt_history_literal, match_prompt_history_rows,
    CompiledPromptHistoryQueryWire, PromptHistoryMatchResultWire,
    PromptHistoryProjectIdentityWire, PromptHistoryRowFactsWire,
    PromptHistorySeedRequestWire, PromptHistorySeedWire,
    PROMPT_HISTORY_FILTER_WIRE_SCHEMA_VERSION,
};
pub use prompt_literals::inline_code_ranges;
pub use prompt_stash::{
    append_prompt_stash, pop_prompt_stash, read_prompt_stash_snapshot,
    rewrite_prompt_stash, set_prompt_stash_pinned, PromptStashCursorWire,
    PromptStashEntryWire, PromptStashPopOutcomeWire, PromptStashSnapshotWire,
    PromptStashStoreError, PromptStashStoreStatsWire,
    PROMPT_STASH_WIRE_SCHEMA_VERSION,
};
pub use provider_disable::{
    clear_provider_disable, get_provider_disables, provider_disable_state_path,
    set_provider_disable_relative, set_provider_disable_until,
    try_set_provider_disable_relative, try_set_provider_disable_until,
    ProviderDisableError, ProviderDisableMode, ProviderDisableSnapshotWire,
    ProviderDisableWire, ProviderDisableWriteOutcomeWire,
    PROVIDER_DISABLE_STATE_FILENAME, PROVIDER_DISABLE_WIRE_SCHEMA_VERSION,
};
pub use provider_priority::{
    classify_provider_availability, classify_provider_availability_many,
    clear_provider_priority, decode_provider_priority_bytes,
    get_provider_priority, get_provider_routing_context,
    peek_provider_priority, pool_eligibility_mask, pool_reservation_eligible,
    provider_priority_state_path, provider_routing_context_from_parts,
    set_provider_priority_relative, set_provider_priority_until,
    ProviderAvailabilityFactsWire, ProviderAvailabilityProvenance,
    ProviderAvailabilityWire, ProviderEffectiveAvailability,
    ProviderPriorityDecodeWire, ProviderPriorityError,
    ProviderPriorityTargetFactsWire, ProviderPriorityWire,
    ProviderPriorityWriteOutcomeWire, ProviderPriorityWriteStatus,
    ProviderRoutingContextWire, PROVIDER_AVAILABILITY_WIRE_SCHEMA_VERSION,
    PROVIDER_PRIORITY_STATE_FILENAME, PROVIDER_PRIORITY_WIRE_SCHEMA_VERSION,
    PROVIDER_ROUTING_CONTEXT_WIRE_SCHEMA_VERSION,
};
pub use provider_usage::{
    admit_provider_usage_refresh, classify_freshness,
    evaluate_provider_usage_refresh_due, evaluate_refresh_due,
    exceeded_by_percent, format_remaining_text, load_provider_usage_store,
    mark_provider_usage_refresh_due, normalize_agy_usage,
    normalize_grok_billing, normalize_muse_usage,
    prepare_provider_usage_account_context, project_usage_snapshot,
    provider_usage_state_path, record_provider_usage_observation,
    record_provider_usage_refresh_attempt, refresh_backoff_seconds,
    release_provider_usage_refresh, remaining_percent,
    reserve_provider_usage_refresh, reset_has_passed, summarize_usage_windows,
    usage_known_constraints, usage_window_applies, validate_usage_cadence,
    validate_usage_observation, validate_usage_thresholds,
    ProviderUsageAccountContextWire, ProviderUsageError,
    ProviderUsageNormalizeAgyUsageRequestWire,
    ProviderUsageNormalizeGrokBillingRequestWire,
    ProviderUsageNormalizeMuseUsageRequestWire, ProviderUsageObservationWire,
    ProviderUsageRefreshAdmissionStatus, ProviderUsageRefreshAdmitOutcomeWire,
    ProviderUsageRefreshAdmitRequestWire, ProviderUsageRefreshAttemptWire,
    ProviderUsageRefreshDueOutcomeWire, ProviderUsageRefreshDueRequestWire,
    ProviderUsageRefreshMarkDueOutcomeWire,
    ProviderUsageRefreshMarkDueRequestWire,
    ProviderUsageRefreshReservationOutcomeWire,
    ProviderUsageRefreshReservationRequestWire,
    ProviderUsageRefreshReservationStatus, ProviderUsageRefreshReservationWire,
    ProviderUsageRefreshScheduleWire, ProviderUsageStoreDiagnosticWire,
    ProviderUsageStoreError, ProviderUsageStoreReadWire,
    ProviderUsageStoreWriteOutcomeWire, ProviderUsageStoreWriteStatus,
    RefreshDueDecision, UsageApplicabilityMatch, UsageApplicabilityWire,
    UsageAttentionKind, UsageAttentionWire, UsageCollectionHealth,
    UsageCollectionOutcome, UsageCollectorHealthState,
    UsageCollectorHealthWire, UsageCompleteness, UsageFreshness,
    UsageKnownConstraintWire, UsagePublicProviderWire, UsagePublicSnapshotWire,
    UsagePublicWindowWire, UsageReasonCode, UsageScopedSummaryWire,
    UsageSource, UsageVendorState, UsageWindowObservationWire,
    DEFAULT_USAGE_CADENCE_SECONDS, DEFAULT_USAGE_CRITICAL_PERCENT,
    DEFAULT_USAGE_WARN_PERCENT, MAX_USAGE_REFRESH_BACKOFF_SECONDS,
    MIN_USAGE_CADENCE_SECONDS, PROVIDER_USAGE_OBSERVATION_SCHEMA_VERSION,
    PROVIDER_USAGE_PUBLIC_SCHEMA_VERSION, PROVIDER_USAGE_STATE_FILENAME,
    PROVIDER_USAGE_STORE_SCHEMA_VERSION, USAGE_COLLECTOR_FAILING_THRESHOLD,
    USAGE_REFRESH_EXPLICIT_COOLDOWN_SECONDS,
};
pub use query::{
    canonicalize_query, canonicalize_query_with_profile, compile_query,
    compile_query_with_profile, effective_project_name, evaluate_query_many,
    evaluate_query_many_in_corpus, evaluate_query_one, get_base_status,
    get_searchable_text, has_any_status_suffix, parse_query,
    parse_query_with_profile, patch_query_profile, patch_rows_from_specs,
    project_dir_name, strip_reverted_suffix, tokenize_query,
    tokenize_query_with_profile, try_evaluate_query_many_in_corpus,
    CompiledQueryProfile, FieldValueKind, QueryCorpus, QueryErrorWire,
    QueryEvaluationContext, QueryExprWire, QueryFieldSpec, QueryFieldValues,
    QueryPredicateFacts, QueryProgram, QueryProgramWire, QueryRow,
    QueryShorthandSpec, QuerySigilSpec, QueryTokenKind, QueryTokenWire,
};
pub use queue_directive::{
    collect_queue_fields, collect_queue_fields_with_flags,
    format_queue_directive, merge_queue_capacity_aliases,
    merge_queue_capacity_aliases_in_capacity_request,
    merge_queue_capacity_aliases_in_scan_record,
    normalize_persisted_queue_capacity, parse_queue_capacity,
    parse_queue_capacity_with_flags, queue_capacity_as_u32,
    queue_capacity_budget_enabled, queue_capacity_from_map,
    queue_directive_disabled_message, queue_directive_enabled,
    queue_directive_flag_key, resolve_queue_capacity,
    PersistedQueueCapacityNormWire, QueueArgWire, QueueCollectResultWire,
    QueueFieldsWire, QueueOccurrenceWire, QueueParseErrorWire,
    QUEUE_CAPACITY_BUDGET_FLAG, QUEUE_DIRECTIVE_FLAG,
};
pub use referenced_by::{
    parse_referenced_by_block, remove_referenced_by_block,
    render_referenced_by_block, strip_referenced_by_block,
    upsert_referenced_by_block, ReferencedByColumnWire,
    ReferencedByDocumentWire, ReferencedByRowWire, ReferencedByTableWire,
    MAX_RENDERED_REFERENCED_BY_ROWS, REFERENCED_BY_BLOCK_WIRE_SCHEMA_VERSION,
};
pub use repository_resolution::{
    canonical_repository_identity, repository_resolution_wire_schema_version,
    resolve_repository_reference, RepositoryRemoteIdentityWire,
    RepositoryResolutionCandidateWire, RepositoryResolutionDiagnosticWire,
    RepositoryResolutionRequestWire, RepositoryResolutionStatus,
    RepositoryResolutionWire, REPOSITORY_RESOLUTION_WIRE_SCHEMA_VERSION,
};
pub use retryability::{
    classify_failure_retryability, retryability_wire_schema_version,
    FailureObservationWire, RetryabilityVerdictWire,
    RETRYABILITY_VERDICT_AFTER_DELAY,
    RETRYABILITY_VERDICT_CREDENTIAL_UNCONFIRMED,
    RETRYABILITY_VERDICT_PERMANENT, RETRYABILITY_VERDICT_TRANSIENT,
    RETRYABILITY_WIRE_SCHEMA_VERSION, RETRY_OPERATION_GH, RETRY_OPERATION_GIT,
    RETRY_OPERATION_GIT_CLONE,
};
pub use runner_capacity::{
    runner_capacity_policy_schema_version, runner_capacity_snapshot,
    RunnerCapacityAccountingWire, RunnerCapacityBlockerWire,
    RunnerCapacityCandidateDecisionWire, RunnerCapacityClaimWire,
    RunnerCapacityDiagnosticWire, RunnerCapacityRecordWire,
    RunnerCapacityRequestWire, RunnerCapacitySnapshotWire,
    RunnerCapacityWaiterWire, RUNNER_CAPACITY_POLICY_SCHEMA_VERSION,
};
pub use runner_limit_override::{
    clear_runner_limit_override, get_runner_limit_override,
    runner_limit_override_state_path, set_runner_limit_override_relative,
    set_runner_limit_override_until, RunnerLimitOverrideError,
    RunnerLimitOverrideWire, RUNNER_LIMIT_OVERRIDE_STATE_FILENAME,
    RUNNER_LIMIT_OVERRIDE_WIRE_SCHEMA_VERSION,
};
pub use service::config::{
    compose_service_config, ServiceConfigComposeRequestWire,
    ServiceConfigCompositionWire, ServiceEnablementSourceWire,
    ServiceFieldProvenanceWire, ServiceLauncherWire, ServiceProcConfigWire,
    SERVICE_CONFIG_WIRE_SCHEMA_VERSION,
};
pub use service::restart::{
    decide_service_restart, ServiceExitWire, ServiceRestartDecisionWire,
    ServiceRestartError, ServiceRestartHistoryWire, ServiceRestartPolicyWire,
    ServiceRestartRequestWire, ServiceRestartTuningWire,
    SERVICE_RESTART_CRASH_LOOP_THRESHOLD,
    SERVICE_RESTART_CRASH_LOOP_WINDOW_SECONDS,
    SERVICE_RESTART_DECISION_WIRE_SCHEMA_VERSION,
    SERVICE_RESTART_HEALTHY_RUN_SECONDS,
    SERVICE_RESTART_INITIAL_BACKOFF_SECONDS,
    SERVICE_RESTART_MAX_BACKOFF_SECONDS,
};
pub use service::state::{
    mutate_service_state, read_service_state, service_state_path,
    ServiceEnablementOverrideWire, ServiceHostRecordWire, ServiceMarkerWire,
    ServiceStateError, ServiceStateMutationOutcomeWire,
    ServiceStateMutationWire, ServiceStateSnapshotWire, ServiceStateWire,
    ServiceStopWire, SERVICE_STATE_LOCK_TIMEOUT_ENV,
    SERVICE_STATE_WIRE_SCHEMA_VERSION,
};
pub use service::status::{
    build_service_status, read_service_status_snapshot,
    resolve_service_enablement, resolve_service_enablement_for_entry,
    write_service_status_snapshot, ServiceEnablementWire,
    ServiceProcLastExitWire, ServiceProcObservationWire,
    ServiceProcReportedStatusWire, ServiceStatusError,
    ServiceStatusHostRequestWire, ServiceStatusHostWire, ServiceStatusProcWire,
    ServiceStatusRequestWire, ServiceStatusSnapshotWire,
    SERVICE_STATUS_WIRE_SCHEMA_VERSION,
};
pub use service::{
    is_service_proc_mode, is_service_proc_source, validate_service_proc_name,
    RESERVED_BUILTIN_SERVICE_PROCS, SERVICE_PROC_MODES,
    SERVICE_PROC_MODE_DAEMON, SERVICE_PROC_MODE_ONESHOT, SERVICE_PROC_SOURCES,
    SERVICE_PROC_SOURCE_BUILTIN, SERVICE_PROC_SOURCE_PLUGIN,
    SERVICE_PROC_SOURCE_TRANSIENT, SERVICE_PROC_SOURCE_USER,
};
pub use sidecar_publication::{
    decide_sidecar_publication_after_push, SidecarPublicationDecisionWire,
    SIDECAR_PUBLICATION_ACTION_INTEGRATE_AND_RETRY,
    SIDECAR_PUBLICATION_ACTION_STOP, SIDECAR_PUBLICATION_ACTION_SUCCESS,
    SIDECAR_PUBLICATION_CLASS_FETCH_FIRST,
    SIDECAR_PUBLICATION_CLASS_NON_FAST_FORWARD,
    SIDECAR_PUBLICATION_CLASS_SUCCESS,
    SIDECAR_PUBLICATION_CLASS_UNKNOWN_FAILURE,
    SIDECAR_PUBLICATION_MAX_PUSH_ATTEMPTS,
    SIDECAR_PUBLICATION_WIRE_SCHEMA_VERSION,
};
pub use snippet_catalog::{
    compose_snippet_catalog, is_valid_snippet_trigger,
    validate_snippet_trigger, ComposedSnippetCatalog, SnippetCall,
    SnippetCallStatus, SnippetDiagnostic, SnippetSourceSpan,
    SnippetTriggerValidation,
};
pub use source_language::{
    logical_filename_from_hints, resolve_source_language,
    source_filename_hints_from_json_value,
    source_language_request_from_json_value, SourceCategory,
    SourceFilenameHintsWire, SourceLanguageRequestWire,
    SourceLanguageResultWire, SOURCE_LANGUAGE_PREFIX_BUDGET_BYTES,
    SOURCE_LANGUAGE_WIRE_SCHEMA_VERSION,
};
/// Legacy Rust alias retained for compatibility with older status callers.
pub use status::has_suffix as has_changespec_suffix;
pub use status::{
    apply_status_update as apply_status_update_lines, get_next_suffix_number,
    has_suffix as has_patch_suffix, is_valid_transition,
    plan_status_transition, read_status_from_lines, remove_workspace_suffix,
    status_plan_from_json_value, status_request_from_json_value,
    valid_transitions_from, ChangespecChildWire, StatusFieldReadWire,
    StatusFieldUpdateWire, StatusTransitionPlanWire,
    StatusTransitionRequestWire, ARCHIVE_ACTION_FROM_ARCHIVE,
    ARCHIVE_ACTION_NONE, ARCHIVE_ACTION_TO_ARCHIVE, ARCHIVE_STATUSES,
    MENTOR_ACTION_CLEAR, MENTOR_ACTION_NONE, MENTOR_ACTION_SET,
    STATUS_WIRE_SCHEMA_VERSION, SUFFIX_ACTION_APPEND, SUFFIX_ACTION_NONE,
    SUFFIX_ACTION_STRIP, VALID_STATUSES,
};
pub use sudo::{
    authorize_sudo_settlement_json_value, classify_sudo_executor_liveness,
    derive_sudo_risk_badges, fit_sudo_ledger_output,
    sudo_attempt_from_json_value, sudo_exec_started_from_json_value,
    sudo_fit_ledger_json_value, sudo_ledger_from_json_value,
    sudo_manifest_canonical_json_bytes, sudo_manifest_from_json_slice,
    sudo_manifest_from_json_value, sudo_manifest_json_sha256,
    sudo_manifest_sha256, sudo_validate_exec_started_json_value,
    sudo_validate_ledger_json_value, truncate_sudo_output_tail,
    validate_sudo_attempt, validate_sudo_exec_started, validate_sudo_ledger,
    validate_sudo_manifest, SudoAttemptStartupStateWire,
    SudoAttemptTargetKindWire, SudoAttemptWire, SudoCommandWire,
    SudoErrorCodeWire, SudoErrorWire, SudoExecStartedWire,
    SudoExecutorFactsWire, SudoExecutorLivenessDecisionWire,
    SudoExecutorLivenessWire, SudoLedgerEntryStatusWire, SudoLedgerEntryWire,
    SudoLedgerOutcomeWire, SudoLedgerWire, SudoManifestWire,
    SudoOutputPolicyWire, SudoRemoteHandoffWire, SudoRiskAssessmentWire,
    SudoRiskBadgeKindWire, SudoSettlementAuthorizationWire, SudoWireError,
    SUDO_ATTEMPT_MAX_BYTES, SUDO_ATTEMPT_WIRE_SCHEMA_VERSION,
    SUDO_EXEC_STARTED_KIND, SUDO_EXEC_STARTED_MAX_BYTES,
    SUDO_EXEC_STARTED_WIRE_SCHEMA_VERSION, SUDO_LEDGER_MAX_BYTES,
    SUDO_LEDGER_WIRE_SCHEMA_VERSION, SUDO_MANIFEST_MAX_BYTES,
    SUDO_MANIFEST_WIRE_SCHEMA_VERSION, SUDO_MAX_COMMANDS,
    SUDO_MAX_DIAGNOSTIC_BYTES, SUDO_MAX_OUTPUT_TAIL_BYTES,
    SUDO_MAX_TIMEOUT_SECONDS, SUDO_RISK_WIRE_SCHEMA_VERSION,
    SUDO_SETTLEMENT_AUTHORIZATION_MAX_BYTES,
    SUDO_SETTLEMENT_AUTHORIZATION_WIRE_SCHEMA_VERSION,
};
pub use suffix::{is_entry_ref_suffix, parse_suffix_prefix, ParsedSuffix};
pub use task_type::{
    parse_task_type_snapshot, render_task_type_body, render_task_type_sections,
    serialize_task_type_snapshot, task_type_spec_digest,
    validate_task_type_field_values, validate_task_type_spec,
    TaskTypeCloseWire, TaskTypeError, TaskTypeFieldSpecWire,
    TaskTypeFieldValueError, TaskTypeSectionWire, TaskTypeSnapshotEntryWire,
    TaskTypeSnapshotWire, TaskTypeSourceWire, TaskTypeSpecWire,
    TaskTypeTriageWire, RESERVED_TASK_TYPE_SLUGS, TASK_TYPE_FIELD_ROLES,
    TASK_TYPE_FIELD_TYPES, TASK_TYPE_SPEC_WIRE_SCHEMA_VERSION,
};
pub use telemetry::{
    cleanup_matching_labels as telemetry_cleanup_matching_labels,
    prune as telemetry_prune, query_instant as telemetry_query_instant,
    query_range as telemetry_query_range,
    record_batch as telemetry_record_batch,
    store_stats as telemetry_store_stats, TelemetryCleanupReportWire,
    TelemetryCleanupRequestWire, TelemetryHistogramBucketWire,
    TelemetryInstantQueryResultWire, TelemetryInstantQueryWire,
    TelemetryInstantValueWire, TelemetryMetricKindWire, TelemetryPointWire,
    TelemetryPruneReportWire, TelemetryPruneRequestWire,
    TelemetryRangeQueryResultWire, TelemetryRangeQueryWire,
    TelemetryRecordBatchResultWire, TelemetryRecordBatchWire,
    TelemetryRetentionWire, TelemetrySampleWire, TelemetrySeriesWire,
    TelemetryStoreStatsWire, TELEMETRY_MAX_BUSY_TIMEOUT,
    TELEMETRY_WIRE_SCHEMA_VERSION,
};
pub use text_tail::{tail_text_by_lines_and_chars, TextTailWire};
pub use tool_run::{
    append_event as tool_run_append_event, begin as tool_run_begin,
    canonicalize_tool_fingerprint, finish as tool_run_finish,
    list_runs as tool_run_list, normalize_tool_definition,
    observe as tool_run_observe, reconcile as tool_run_reconcile,
    retention_apply as tool_run_retention_apply,
    retention_preview as tool_run_retention_preview, show_run as tool_run_show,
    store_stats as tool_run_store_stats, summarize as tool_run_summary,
    unknown_evidence as tool_run_unknown_evidence, ToolArgsPolicyWire,
    ToolAttemptWire, ToolDefinitionNormalizeResultWire, ToolDefinitionWire,
    ToolDirtyPathWire, ToolEvidenceCompletenessWire,
    ToolFingerprintCanonicalizeResultWire, ToolFingerprintSpecWire,
    ToolFingerprintWire, ToolInputFingerprintWire, ToolInputMatchWire,
    ToolLivenessObservationWire, ToolLoadSampleWire, ToolRepoFingerprintWire,
    ToolRunAppendRequestWire, ToolRunAppendResultWire, ToolRunBeginRequestWire,
    ToolRunBeginResultWire, ToolRunDeletionCandidateWire, ToolRunError,
    ToolRunEventKindWire, ToolRunEventWire, ToolRunExecutorWire,
    ToolRunFinishRequestWire, ToolRunFinishResultWire, ToolRunListRequestWire,
    ToolRunListResultWire, ToolRunLivenessFactWire, ToolRunLogMetadataWire,
    ToolRunObserveRequestWire, ToolRunObserveResultWire,
    ToolRunReapCandidateWire, ToolRunReconcileRequestWire,
    ToolRunReconcileResultWire, ToolRunRetentionPolicyWire,
    ToolRunRetentionRequestWire, ToolRunRetentionResultWire,
    ToolRunShowRequestWire, ToolRunShowResultWire, ToolRunSourceWire,
    ToolRunStateWire, ToolRunStoreStatsWire, ToolRunSummaryRequestWire,
    ToolRunSummaryResultWire, ToolRunWire, ToolStageWire, ToolStagesWire,
    ToolToolchainProbeWire, TOOL_RUN_DEFAULT_BUSY_TIMEOUT,
    TOOL_RUN_LOST_REASON_RUNNER_EXITED, TOOL_RUN_MAX_BUSY_TIMEOUT,
    TOOL_RUN_WIRE_SCHEMA_VERSION,
};
pub use vcs_log::{
    aggregate_commit_log, classify_commit_origin, classify_commit_types,
    classify_commit_types_for_commit, parse_git_log, AggregatedCommitWire,
    CommitOriginWire, VcsCommitWire, VCS_LOG_WIRE_SCHEMA_VERSION,
};
pub use wire::{
    ChangeSpecWire, CommentWire, CommitWire, DeltaWire, HookStatusLineWire,
    HookWire, MentorStatusLineWire, MentorWire, ParseErrorWire,
    PatchHookStatusLineWire, PatchHookWire, PatchMentorWire, PatchWire,
    SourceSpanWire, StitchWire, TimestampWire, CHANGESPEC_WIRE_SCHEMA_VERSION,
    PATCH_WIRE_SCHEMA_VERSION,
};
pub use workspace_lease::{
    authorize_operational_lease_workspace, is_operational_lease_policy_kind,
    is_operational_lease_workspace, normalize_workspace_num,
    operational_lease_failure_message, operational_lease_pool_bounds,
    validate_operational_lease_policy, OperationalLeaseError,
    OperationalLeaseFailureKind, OperationalLeasePolicyWire,
    LEGACY_PRIMARY_WORKSPACE_NUM, MACHINE_OWNED_MIN_WORKSPACE,
    OPERATIONAL_LEASE_POLICY_KIND, PRIMARY_WORKSPACE_NUM,
    UNIFIED_MAX_WORKSPACE,
};
