//! Pure-Rust bead storage contract.
//!
//! This module mirrors the Python `sase.bead` model and portable storage
//! codecs without exposing command handlers yet. Later phases build read and
//! mutation engines on top of these wire records.

pub mod approved_launch;
pub mod artifact_refs;
pub mod attachments;
pub mod board;
pub mod cancel;
pub mod change_ledger;
pub mod changes;
pub mod cli;
pub mod config;
pub mod contribution;
pub mod contribution_cause;
pub mod epic_rearm;
pub mod epic_symbols;
pub mod events;
pub mod fingerprint;
pub mod history;
pub mod jsonl;
pub mod mutation;
pub mod read;
pub mod read_model;
pub mod recovery;
pub mod reviewed_verdict;
pub mod routing;
pub mod schema;
pub mod seal_watch;
pub mod search;
pub mod standing;
pub mod standing_log;
pub mod target_probe;
pub mod touch_index;
pub mod touch_member_query;
pub mod triage_owners;
pub mod wire;
pub mod work;
pub mod works_on;
pub mod zombie_plan;

pub use crate::artifact_link::BeadLinkWire;
pub use approved_launch::{
    approved_launch_dry_run, approved_launch_grant,
    approved_launch_mark_launched, approved_launch_mark_submitted,
    approved_launch_mark_submitting, approved_launch_pause,
    approved_launch_release, approved_launch_report_source,
    approved_launch_reserve, approved_launch_resume, approved_launch_retire,
    approved_launch_revoke, approved_launch_status,
    approved_launch_wire_schema_version, evaluate_admission,
    AdmissionConfigWire, AdmissionDecisionWire, AdmissionEvaluationInputWire,
    AdmissionProjectBeadsWire, AdmissionReasonCodeWire, AdmissionVerdictWire,
    ApprovedLaunchError, ApprovedLaunchStatusWire, DailyAdmissionCountWire,
    LaunchGrantStateWire, LaunchGrantWire, LaunchProofWire, LaunchRefusalWire,
    ReservationStateWire, ReservationWire, SourceIntakeWire, SourceReportWire,
    SubmitPhaseWire, APPROVED_LAUNCH_WIRE_SCHEMA_VERSION,
};
pub use artifact_refs::{
    bead_referenced_artifact_ids, referenced_artifact_ids_in_issues,
    referenced_artifact_ids_in_projection_text,
    BEAD_REFERENCED_ARTIFACT_IDS_WIRE_SCHEMA_VERSION,
};
pub use attachments::{bead_attachment_references, bead_attachment_roster};
pub use board::{
    board_snapshot, BeadBoardSnapshotWire,
    BEAD_BOARD_SNAPSHOT_WIRE_SCHEMA_VERSION,
};
pub use cli::{
    execute_bead_cli, BeadCliMutationSummaryWire, BeadCliOutcomeWire,
    BeadCliStatusTransitionWire,
};
pub use config::{
    default_config, load_config, load_config_from_str, save_config,
    BeadConfigWire,
};
pub use contribution::{
    BeadContributionOutcomeWire, BeadContributionWire,
    BEAD_CONTRIBUTION_MAX_REFS, BEAD_CONTRIBUTION_SUMMARY_MAX_CHARS,
    BEAD_CONTRIBUTION_WIRE_SCHEMA_VERSION,
};
pub use epic_symbols::{
    assess_epic_symbol_freshness, parse_epic_symbol_entries,
    EpicSymbolFreshnessAssessmentWire, EpicSymbolFreshnessKindWire,
    EpicSymbolFreshnessRequestWire, EpicSymbolRowWire,
};
pub use events::{
    import_issues_to_event_streams, merge_bead_event_streams,
    merge_bead_event_streams_with_relocation, reduce_event_streams,
    BeadEventOperationWire, BeadEventOriginWire, BeadEventPayloadWire,
    BeadEventRecordWire, BeadEventStoreManifestWire, BeadEventStreamMergeWire,
    BeadEventStreamWire, BeadIdRelocationKindWire, BeadIdRelocationWire,
    BeadIssueUpdateEventFieldsWire, BeadSnoozeWakeCauseWire,
    BEAD_EVENT_SCHEMA_VERSION,
};
pub use fingerprint::{
    bead_store_fingerprint, BeadStoreFingerprintWire,
    BEAD_STORE_FINGERPRINT_LAYOUT_EVENTS, BEAD_STORE_FINGERPRINT_LAYOUT_LEGACY,
    BEAD_STORE_FINGERPRINT_WIRE_SCHEMA_VERSION,
};
pub use history::{
    bead_history, bead_lost_notes, BeadHistoryChangeWire, BeadHistoryEntryWire,
    BeadHistoryWire, BeadLostNoteRevisionWire, BeadLostNotesWire,
    BEAD_HISTORY_WIRE_SCHEMA_VERSION,
};
pub use jsonl::{
    export_issues_to_jsonl, import_issues_from_jsonl, parse_issues_jsonl,
    prune_removed_flag_event_streams, repair_event_store_manifest,
    BeadEventManifestRepairOutcomeWire, BeadEventManifestRepairStatusWire,
    JsonlLoadOutcome, RemovedFlagStreamPruneOutcomeWire,
};
pub use mutation::{
    add_bead_link, add_bead_references, add_dependency, add_task_plus_one,
    append_issue_note, bead_create_supports_initial_attachments,
    bead_create_supports_works_on, cancel_task_snooze, claim_for_agent_launch,
    claim_for_agent_wait, close_issues, close_issues_with_note,
    close_issues_with_note_and_provenance, closed_bead_launch_note,
    create_issue, edit_issue_note, export_jsonl, init_store,
    mark_ready_to_work, open_issue, open_issue_with_actor,
    preclaim_epic_work_plan, record_bead_contribution, record_bead_return,
    recover_failed_closes, release_agent_claim, remove_bead_link,
    remove_bead_references, remove_dependencies, remove_issue,
    remove_issue_note, remove_issues, set_bead_link_projection,
    set_bead_link_projections, snooze_task, sync_is_clean,
    unmark_ready_to_work, update_issue, update_issues, with_mutation_origin,
    BeadCreateRequestWire, BeadFailedCloseRecoveryEntryWire,
    BeadFailedCloseRecoveryRequestWire, BeadFailedCloseRecoveryResultWire,
    BeadLaunchClaimContextWire, BeadLinkProjectionMissingHolderWire,
    BeadLinkProjectionMissingKindWire, BeadLinkProjectionOutcomeWire,
    BeadLinkProjectionRequestWire, BeadLinkProjectionStatusWire,
    BeadMutationOutcomeWire, BeadPreclaimAssignmentWire,
    BeadPreclaimRollbackWire, BeadRecordContributionRequestWire,
    BeadRecordReturnRequestWire, BeadUpdateFieldsWire,
    BEAD_CREATE_WIRE_SCHEMA_VERSION, CLOSED_BEAD_LAUNCH_NOTE_PREFIX,
};
pub use read::{
    active_blocker_ids, active_blocker_ids_for_store, blocked_issues,
    closed_ids, doctor, doctor_report, doctor_report_with_contexts,
    doctor_with_contexts, doctor_with_plan_roots, get_epic_children,
    list_issue_page, list_issues, read_event_store_issues,
    read_legacy_jsonl_issues, read_store_issues, ready_issues,
    reference_diagnostics, resolve_issue_id, resolve_issue_id_in_issues,
    resolve_issue_ids, show_issue, show_issue_detail,
    show_issue_detail_with_options, stats, statuses_for_ids, stranded_snapshot,
    zombie_plan_tree_snapshot, BeadDoctorReportWire, BeadIssueDetailWire,
    BeadProjectionDriftWire, StrandedBeadWire, StrandedSnapshotWire,
    BEAD_READ_WIRE_SCHEMA_VERSION,
};
pub use read_model::{
    cached_store_snapshot, read_model_cache_path_for_store, read_model_status,
    read_model_verify_cache, BeadReadModelStatusWire, BeadReadModelVerifyWire,
    CachedStoreSnapshot, BEAD_READ_MODEL_STATUS_WIRE_SCHEMA_VERSION,
    BEAD_READ_MODEL_VERIFY_WIRE_SCHEMA_VERSION, READ_MODEL_REDUCER_VERSION,
    READ_MODEL_SCHEMA_VERSION, READ_MODEL_SWEEP_INTERVAL_SECS,
};
pub use recovery::{
    arm_recovery_activation, create_recovery_claim,
    inspect_recovery_activation, inspect_recovery_claim,
    inspect_recovery_store, recovery_claim_key, rekey_recovery_project,
    RecoveryActivationInspectWire, RecoveryActivationWire,
    RecoveryArmRequestWire, RecoveryArmResultWire,
    RecoveryClaimCreateRequestWire, RecoveryClaimCreateResultWire,
    RecoveryClaimInspectWire, RecoveryClaimLookupWire, RecoveryClaimWire,
    RecoveryRekeyRequestWire, RecoveryRekeyResultWire,
    RecoveryStoreInspectWire, RECOVERY_WIRE_SCHEMA_VERSION,
};
pub use routing::{
    route_bead_targets, BeadTargetRouteErrorWire, BeadTargetRouteWire,
    BeadTargetRoutingOutcomeWire, BeadTargetRoutingRequestWire,
    BeadTargetStoreDescriptorWire, BeadTargetStoreRouteWire,
    BEAD_TARGET_ROUTING_WIRE_SCHEMA_VERSION,
};
pub use schema::{
    changespec_metadata_migration_sql, drop_flag_type_migration_sql,
    external_ref_migration_sql, flag_type_migration_sql,
    is_ready_to_work_migration_sql, issue_type_migration_sql,
    missing_changespec_metadata_columns, model_migration_sql,
    needs_drop_flag_type_migration, needs_external_ref_migration,
    needs_flag_type_migration, needs_is_ready_to_work_migration,
    needs_issue_type_migration, needs_model_migration,
    needs_plus_one_evidence_migration, needs_refs_migration,
    needs_resolution_migration, needs_size_check_relax_migration,
    needs_size_migration, needs_snoozed_status_migration,
    needs_task_ready_migration, needs_task_type_migration,
    plus_one_evidence_migration_sql, refs_migration_sql,
    resolution_migration_sql, size_check_relax_migration_sql,
    size_migration_sql, snoozed_status_migration_sql, task_ready_migration_sql,
    task_type_migration_sql, BEAD_SQLITE_SCHEMA,
};
pub use seal_watch::{
    bead_seal_watch_triggers, classify_seal_watch_triggers,
    BeadSealWatchTriggerWire, BeadSealWatchWire,
    BEAD_SEAL_WATCH_WIRE_SCHEMA_VERSION, SEAL_WATCH_HOT_STREAM_FILES_WARN,
    SEAL_WATCH_SWEEP_MS_WARN, SEAL_WATCH_TREE_BYTES_WARN,
};
pub use search::{search_issues, BEAD_SEARCH_FIELD_NAMES};
pub use target_probe::{
    probe_bead_target_owner, BeadTargetProbeOutcomeWire,
    BeadTargetProbeStatusWire,
};
pub use touch_index::{
    bead_touch_index_status, query_bead_touches, reduce_stream_touches,
    refresh_bead_touch_index, verb_for_operation, BeadNotePreviewWire,
    BeadStreamSignatureWire, BeadTouchIndexStateWire, BeadTouchIndexStatusWire,
    BeadTouchIndexWire, BeadTouchQueryWire, BeadTouchRefreshWire,
    BeadTouchWire, BEAD_TOUCH_INDEX_WIRE_SCHEMA_VERSION,
    CREATION_REASON_PREVIEW_LIMIT, NOTE_PREVIEW_TEXT_LIMIT,
};
pub use touch_member_query::{
    query_bead_touches_for_members, query_bead_views_for_members,
    BeadTouchMatchWire, BeadTouchMemberQueryResultWire,
    BeadTouchMemberQueryWire, BeadViewMemberQueryResultWire, TouchMemberWire,
    TouchOwnerWire, BEAD_VIEW_LOG_SCHEMA_VERSION,
    TOUCH_MEMBER_QUERY_WIRE_SCHEMA_VERSION,
};
pub use triage_owners::{
    triage_owner_candidates, BeadTriageOwnerCandidateWire,
    BeadTriageOwnerCandidatesWire, BeadTriageOwnerStatusWire,
    BEAD_TRIAGE_OWNER_CANDIDATES_WIRE_SCHEMA_VERSION,
    TRIAGE_OWNER_CLOSED_LOOKBACK_SECS, TRIAGE_OWNER_TASK_TYPES,
};
pub use wire::{
    close_requires_answer_error, close_requires_return_error,
    flag_thresholds_due, normalize_creation_reason, notes_text,
    parse_snooze_timestamp, validate_bead_return_ref, validate_model_value,
    BeadCloseProvenanceWire, BeadCloseRecordWire, BeadCompletionFailureWire,
    BeadError, BeadNoteWire, BeadReopenCauseWire, BeadResolutionWire,
    BeadReturnOutcomeWire, BeadReturnWire, BeadSearchMatchWire, BeadSnoozeWire,
    BeadTierWire, DependencyWire, IssueTypeWire, IssueWire, PhaseSizeWire,
    StatusWire, TaskPlusOneEvidenceWire, BEAD_CLOSE_REQUIRES_ANSWER_CODE,
    BEAD_CLOSE_REQUIRES_RETURN_CODE, BEAD_RETURN_EVIDENCE_MAX_REFS,
    BEAD_RETURN_EVIDENCE_REF_MAX_CHARS, BEAD_RETURN_NO_EVIDENCE_MAX_CHARS,
    BEAD_RETURN_SUMMARY_MAX_CHARS, BEAD_RETURN_VERIFY_MAX_CHARS,
    BEAD_RETURN_WIRE_SCHEMA_VERSION, CREATION_REASON_MAX_LEN,
};
pub use work::{
    build_epic_work_plan, build_epic_work_plan_from_issues, EpicWorkPlanWire,
    PhaseAssignmentWire,
};
pub use works_on::{
    bead_delivered_by, BeadWorksOnWire, BEAD_WORKS_ON_CLOSE_NEVER,
    BEAD_WORKS_ON_CLOSE_WHEN_DONE,
};
pub use zombie_plan::{
    evaluate_zombie_plans, ZombiePlanBeadWire, ZombiePlanEvaluationInputWire,
    ZombiePlanEvaluationReportWire, ZombiePlanOwnerFactsWire,
    ZombiePlanTreeSnapshotWire, ZombiePlanVerdictWire,
    ZOMBIE_PLAN_WIRE_SCHEMA_VERSION,
};
