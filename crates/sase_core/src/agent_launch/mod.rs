//! Wire records and deterministic helpers for agent launch.

mod admission;
mod auto_directive;
mod condition;
mod conditional;
mod directive_scan;
mod fanout;
mod identity;
mod launch_hold;
mod launch_prep;
mod plan_resolution;
mod proc_runtime;
mod prompt_steps;
mod typed_units;
mod wires;
mod workspace_claims;

#[cfg(test)]
mod tests;

pub use admission::{
    admission_unit_results, agent_unit_dispatch_prompt,
    agent_unit_dispatch_prompt_with_flags, dispatch_fingerprint,
    next_admission_actions, next_admission_actions_with_holds,
    next_admission_actions_with_settlement, reconcile_admission_journal,
    summarize_admission, wait_target_key, LaunchAdmissionActionWire,
    LaunchAdmissionHoldBlockWire, LaunchAdmissionJournalEntryWire,
    LaunchAdmissionSummaryWire, LaunchAdmissionUnitStateWire,
    LaunchAdmissionWaitFactWire, LaunchUnitPhaseWire, WaitedOutcomeWire,
    LAUNCH_ADMISSION_JOURNAL_SCHEMA_VERSION,
};
pub use auto_directive::{
    auto_directive_vocabulary, classify_auto_directive,
    classify_auto_directive_request, AutoDirectiveClassification,
    AutoDirectiveClassificationWire, AutoDirectiveClassifyRequestWire,
    AutoDirectiveDiagnostic, AutoDirectiveForm, AutoDirectiveVocabularyWire,
    AUTO_APPROVAL_MODES, AUTO_MANUAL_VALUES, INVALID_AUTO_CODE,
};
pub use condition::{
    build_condition_context, classify_condition_status, condition_command_argv,
    condition_context_digest, evaluate_launch_condition, sanitize_safe_inputs,
    sanitized_condition_env, ConditionCheckWire, ConditionContextWire,
    ConditionEvalRequestWire, ConditionEvalResultWire,
    ConditionLogicalUnitWire, ConditionWaitedOutcomeWire,
    CONDITION_CONTEXT_SCHEMA_VERSION, CONDITION_DEFAULT_TIMEOUT_SECONDS,
    CONDITION_EVAL_WIRE_SCHEMA_VERSION, CONDITION_MAX_TIMEOUT_SECONDS,
    CONDITION_OUTPUT_CAP_BYTES,
};
pub use conditional::{
    filter_conditional_launch_segments, ConditionalLaunchSegmentFilterWire,
    ConditionalLaunchSegmentWire,
    CONDITIONAL_LAUNCH_SEGMENT_FILTER_SCHEMA_VERSION,
};
pub(crate) use directive_scan::{
    alt_directive_starts, directive_occurrences, disabled_region_ranges,
    find_matching_delimiter, launch_directive_ignored_ranges,
    launch_inline_literal_ranges, launch_literal_zone_ranges,
    split_named_directive_arg, split_top_level_arg_ranges, top_level_eq_offset,
    AltDelimiter, DirectiveOccurrence,
};
pub use fanout::{bind_batch_predecessor_waits, plan_agent_launch_fanout};
pub(crate) use identity::{
    clan_double_colon_payload_start, is_prompt_item_start,
};
pub use launch_hold::{launch_unit_hold_armer, launch_unit_hold_key};
pub use launch_prep::{prepare_agent_launch, safe_launch_name};
pub use plan_resolution::prompt_has_identity_directive;
pub use proc_runtime::{
    cleanup_proc_private_inputs, parse_proc_duration_seconds,
    prepare_proc_script, proc_script_argv, resolve_proc_execution_cwd,
    sanitized_proc_env, validate_proc_workspace_intent,
    validate_standalone_named_proc_name, ProcDispatchPreparedWire,
    ProcDispatchRequestWire, LEGACY_XPROMPT_PROC_ORIGIN,
    PROC_DISPATCH_WIRE_SCHEMA_VERSION, PROC_PHASE_ACQUIRING_WORKSPACE,
    PROC_PHASE_CHECKING, PROC_PHASE_PREPARING_SCRIPT, PROC_PHASE_RUNNING,
    PROC_PHASE_SETTLING, PROC_PHASE_WAITING, PROMPT_PROC_ORIGIN,
};
pub(crate) use prompt_steps::{split_prompt_steps, PromptSteps};
pub use typed_units::{
    plan_typed_launch_units, plan_typed_launch_units_with_flags,
};
pub use wires::{
    allocate_launch_timestamp_batch, AgentLaunchFanoutPlanError,
    AgentLaunchPreparationError, AgentLaunchPreparedWire,
    AgentLaunchRequestWire, AgentUnitWire, BatchPredecessorContextWire,
    BatchPredecessorWaitBindingWire, LaunchConditionWire, LaunchFanoutPlanWire,
    LaunchFanoutSlotWire, LaunchOutcomeWire, LaunchPlanDiagnosticWire,
    LaunchPlanWire, LaunchUnitPayloadWire, LaunchUnitResultWire,
    LaunchUnitWire, OccupancyCallerWire, OccupancyConflictDecisionWire,
    OccupantRecordWire, ProcUnitWire, TimestampBatchAllocationError,
    WaitTargetWire, WorkspaceClaimOutcomeWire, WorkspaceClaimOwnerWire,
    WorkspaceClaimPlanWire, WorkspaceClaimRequestWire, WorkspaceClaimWire,
    AGENT_LAUNCH_WIRE_SCHEMA_VERSION, BATCH_PREDECESSOR_CONTEXT_SCHEMA_VERSION,
    LAUNCH_PLAN_WIRE_SCHEMA_VERSION,
};
pub(crate) use workspace_claims::parse_workspace_claim;
pub use workspace_claims::{
    allocate_and_claim_workspace_from_content,
    decide_workspace_occupant_conflict, list_workspace_claims_from_content,
    plan_checked_release_workspace_claim_from_content,
    plan_claim_workspace_from_content, plan_pin_workspace_claim_from_content,
    plan_transfer_workspace_claim_from_content,
};
