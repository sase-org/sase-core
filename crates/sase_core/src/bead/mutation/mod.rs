//! Bead store mutations backed by JSONL persistence.

mod claims;
mod close_gate;
mod close_remove;
mod completion_recovery;
mod contribution;
mod create;
mod dependencies;
mod links;
mod mutation_wire;
mod notes_update;
mod origin;
mod plus_one_snooze;
mod return_record;
mod reviewed_verdict;
pub(crate) mod runner;
pub(crate) mod shared;
mod standing;
mod store;
// Shared cached/replay lookup layer for warm mutations.
pub(crate) mod publish;
pub(crate) mod view;

#[cfg(test)]
mod tests;

pub use claims::{
    claim_for_agent_launch, claim_for_agent_wait, closed_bead_launch_note,
    preclaim_epic_work_plan, release_agent_claim,
    CLOSED_BEAD_LAUNCH_NOTE_PREFIX,
};
pub use close_remove::{
    close_issues, close_issues_with_note,
    close_issues_with_note_and_provenance, open_issue, open_issue_with_actor,
    remove_issue, remove_issues,
};
pub use completion_recovery::{
    recover_failed_closes, BeadFailedCloseRecoveryEntryWire,
    BeadFailedCloseRecoveryRequestWire, BeadFailedCloseRecoveryResultWire,
};
pub use contribution::record_bead_contribution;
pub use create::{create_issue, init_store};
pub use dependencies::{
    add_bead_references, add_dependency, remove_bead_references,
    remove_dependencies,
};
pub use links::{
    add_bead_link, remove_bead_link, set_bead_link_projection,
    set_bead_link_projections,
};
pub use mutation_wire::{
    bead_create_supports_initial_attachments, bead_create_supports_works_on,
    BeadCreateRequestWire, BeadLaunchClaimContextWire,
    BeadLinkProjectionMissingHolderWire, BeadLinkProjectionMissingKindWire,
    BeadLinkProjectionOutcomeWire, BeadLinkProjectionRequestWire,
    BeadLinkProjectionStatusWire, BeadMutationOutcomeWire,
    BeadPreclaimAssignmentWire, BeadPreclaimRollbackWire,
    BeadRecordContributionRequestWire, BeadRecordReturnRequestWire,
    BeadUpdateFieldsWire, BEAD_CREATE_WIRE_SCHEMA_VERSION,
};
pub use notes_update::{
    append_issue_note, edit_issue_note, remove_issue_note, update_issue,
    update_issues,
};
pub use origin::with_mutation_origin;
pub use plus_one_snooze::{add_task_plus_one, cancel_task_snooze, snooze_task};
pub use return_record::record_bead_return;
pub use reviewed_verdict::store_reviewed_verdict;
pub use standing::{
    hold_standing_run, pause_standing_task, resume_standing_task,
    settle_standing_run, start_standing_run,
};
#[cfg(test)]
pub(crate) use store::store_io_stats;
pub use store::{
    export_jsonl, mark_ready_to_work, sync_is_clean, unmark_ready_to_work,
};
pub(crate) use store::{with_bead_mutation_lock, MutationLockWait};
