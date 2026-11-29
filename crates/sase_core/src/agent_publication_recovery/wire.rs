//! Wire records for publication recovery, failure accounting, and drain selection.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const PUBLICATION_RECOVERY_WIRE_SCHEMA_VERSION: u32 = 2;

pub const PUBLICATION_KIND_RUN: &str = "run";
pub const PUBLICATION_KIND_SESSION: &str = "session";

pub const PUBLICATION_SCOPE_REVISION: &str = "revision";
pub const PUBLICATION_SCOPE_LINKED: &str = "linked";

pub const PROMPT_STATUS_RESTORED: &str = "restored";
pub const PROMPT_STATUS_ALREADY_ARCHIVED: &str = "already_archived";
pub const PROMPT_STATUS_NOT_APPLICABLE: &str = "not_applicable";
pub const PROMPT_STATUS_UNAVAILABLE: &str = "unavailable";
pub const PROMPT_STATUS_FAILED: &str = "failed";
pub const PROMPT_STATUS_UNRECOVERABLE: &str = "unrecoverable";

pub const PUBLICATION_LIFECYCLE_ACTIVE: &str = "active";
pub const PUBLICATION_LIFECYCLE_QUARANTINED: &str = "quarantined";
pub const PUBLICATION_LIFECYCLE_RETIRED: &str = "retired";

pub const PUBLICATION_FAILURE_SCOPE_REPOSITORY: &str = "repository";
pub const PUBLICATION_FAILURE_SCOPE_HOOD: &str = "hood";
pub const PUBLICATION_FAILURE_SCOPE_UNKNOWN: &str = "unknown";

pub const PUBLICATION_ERROR_TIMEOUT: &str = "timeout";
pub const PUBLICATION_ERROR_LOCK_BUSY: &str = "lock_busy";
pub const PUBLICATION_ERROR_INDEX_LOCK: &str = "index_lock";
pub const PUBLICATION_ERROR_UNSTAGED_CHANGES: &str = "unstaged_changes";
pub const PUBLICATION_ERROR_REBASE_CONFLICT: &str = "rebase_conflict";
pub const PUBLICATION_ERROR_MANIFEST_MISMATCH: &str = "manifest_mismatch";
pub const PUBLICATION_ERROR_UNKNOWN: &str = "unknown";
pub const PUBLICATION_ERROR_OTHER: &str = "other";

pub const PUBLICATION_ERROR_CLASSES: &[&str] = &[
    PUBLICATION_ERROR_TIMEOUT,
    PUBLICATION_ERROR_LOCK_BUSY,
    PUBLICATION_ERROR_INDEX_LOCK,
    PUBLICATION_ERROR_UNSTAGED_CHANGES,
    PUBLICATION_ERROR_REBASE_CONFLICT,
    PUBLICATION_ERROR_MANIFEST_MISMATCH,
    PUBLICATION_ERROR_UNKNOWN,
    PUBLICATION_ERROR_OTHER,
];

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PublicationRecoveryError {
    #[error("unsupported publication recovery wire schema_version {0}")]
    UnsupportedSchema(u32),
    #[error("invalid publication recovery request: {0}")]
    InvalidRequest(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationLogicalKeyWire {
    pub global_agent: String,
    pub primary_revision: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicationRetryRowWire {
    pub global_agent: String,
    pub primary_revision: String,
    pub terminal: bool,
    pub quarantined: bool,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub terminal_reason: Option<String>,
    #[serde(default)]
    pub created_at: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicationRetrySelectionRequestWire {
    pub schema_version: u32,
    pub retry_retired: bool,
    pub retry_quarantined: bool,
    #[serde(default)]
    pub rows: Vec<PublicationRetryRowWire>,
    #[serde(default)]
    pub limit: Option<u32>,
    #[serde(default)]
    pub error_classes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationRetrySelectedWire {
    pub global_agent: String,
    pub primary_revision: String,
    pub prior_class: String,
    pub prior_failure: String,
    pub error_class: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationRetrySelectionResponseWire {
    pub schema_version: u32,
    pub selected: Vec<PublicationRetrySelectedWire>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicationDrainSelectionRequestWire {
    pub schema_version: u32,
    pub limit: u32,
    #[serde(default)]
    pub retry_retired: bool,
    #[serde(default)]
    pub retry_quarantined: bool,
    #[serde(default)]
    pub rows: Vec<PublicationRetryRowWire>,
    #[serde(default)]
    pub error_classes: Vec<String>,
    #[serde(default)]
    pub preferred_key: Option<PublicationLogicalKeyWire>,
    /// Exact logical-key constraint. When supplied, selection contains only
    /// this key when it is eligible and is otherwise empty: unused capacity
    /// is never filled with another row. Absence preserves historical
    /// default selection.
    #[serde(default)]
    pub exact_key: Option<PublicationLogicalKeyWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationDrainSelectionResponseWire {
    pub schema_version: u32,
    pub active: Vec<PublicationRetrySelectedWire>,
    pub revive: Vec<PublicationRetrySelectedWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationErrorClassifyRequestWire {
    pub schema_version: u32,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationErrorClassifyResponseWire {
    pub schema_version: u32,
    pub error_class: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationFailureRowWire {
    pub global_agent: String,
    pub primary_revision: String,
    #[serde(default)]
    pub attempts: u32,
    #[serde(default)]
    pub last_error: Option<String>,
    #[serde(default)]
    pub terminal: bool,
    #[serde(default)]
    pub quarantined: bool,
    #[serde(default)]
    pub terminal_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationFailureAccountingRequestWire {
    pub schema_version: u32,
    #[serde(default)]
    pub scope: Option<String>,
    pub error: String,
    #[serde(default)]
    pub format_error: bool,
    #[serde(default)]
    pub attempted_keys: Vec<PublicationLogicalKeyWire>,
    #[serde(default)]
    pub rows: Vec<PublicationFailureRowWire>,
    #[serde(default)]
    pub quarantine_threshold: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationFailureChargeWire {
    pub global_agent: String,
    pub primary_revision: String,
    pub attempts: u32,
    pub increment_attempts: bool,
    pub quarantine: bool,
    pub retire: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationFailureAccountingResponseWire {
    pub schema_version: u32,
    pub scope: String,
    pub charge: bool,
    pub error_class: String,
    pub charges: Vec<PublicationFailureChargeWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationRequestIdentityWire {
    pub global_agent: String,
    pub local_agent: String,
    pub primary_revision: String,
    /// Fulfillment scope. Empty or `"revision"` keeps today's exact SHA match.
    /// `"linked"` fulfills when the required page exists, with no revision
    /// association: linked-repo commits never appear in run `commit_shas`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationPageObservationWire {
    pub path: String,
    pub exists: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationRunObservationWire {
    pub global_name: String,
    pub local_name: String,
    #[serde(default)]
    pub commit_shas: Vec<String>,
    #[serde(default)]
    pub has_prompt_file: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationContainerObservationWire {
    pub kind: String,
    pub global_name: String,
    #[serde(default)]
    pub member_global_names: Vec<String>,
    #[serde(default)]
    pub commit_shas: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationCompletionRequestWire {
    pub schema_version: u32,
    pub request: PublicationRequestIdentityWire,
    #[serde(default)]
    pub pages: Vec<PublicationPageObservationWire>,
    #[serde(default)]
    pub runs: Vec<PublicationRunObservationWire>,
    #[serde(default)]
    pub containers: Vec<PublicationContainerObservationWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationCompletionResponseWire {
    pub schema_version: u32,
    pub kind: String,
    pub required_page: String,
    pub fulfilled: bool,
    pub reason: String,
}

pub const STALE_REPAIR_ACTION_UNCHANGED: &str = "unchanged";
pub const STALE_REPAIR_ACTION_LINKED: &str = "linked";
pub const STALE_REPAIR_ACTION_REPAIRED: &str = "repaired";
pub const STALE_REPAIR_ACTION_UNRESOLVED: &str = "unresolved";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StalePublicationRepairRequestWire {
    pub schema_version: u32,
    pub requested_revision: String,
    /// Fulfillment scope of the row under repair. Empty or `"revision"` keeps
    /// revision-bound matching; `"linked"` already fulfills without revision
    /// association, so the row classifies as unchanged.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scope: String,
    /// Recorded run commit SHAs for the row's agent, earliest first.
    #[serde(default)]
    pub run_commit_shas: Vec<String>,
    /// Subset of `run_commit_shas` the requested revision is an ancestor of.
    /// Gathered by the host with `git merge-base --is-ancestor`; the core
    /// only matches entries exactly so ordering stays the host's decision.
    #[serde(default)]
    pub ancestor_commit_shas: Vec<String>,
    /// Whether the requested revision resolves to a linked-repo commit.
    #[serde(default)]
    pub linked_revision: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StalePublicationRepairResponseWire {
    pub schema_version: u32,
    pub action: String,
    /// Present only for `repaired`: the earliest recorded run commit that
    /// descends from the requested revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fulfilling_revision: Option<String>,
    /// Present only for `repaired`: the descendant commit that proves the
    /// ancestry claim. Today it always equals `fulfilling_revision`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_commit: Option<String>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeferredPromptClassifyRequestWire {
    pub schema_version: u32,
    pub restore_wrote: bool,
    #[serde(default)]
    pub restore_error: Option<String>,
    pub local_source_present: bool,
    pub archive_present: bool,
    #[serde(default)]
    pub prompt_file_in_snapshot: Option<bool>,
    /// Whether the row is past the deferred-prompt grace period.
    #[serde(default)]
    pub past_grace_period: bool,
    /// Whether the row exhausted its attempts or is quarantined.
    #[serde(default)]
    pub attempts_exhausted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeferredPromptClassifyResponseWire {
    pub schema_version: u32,
    pub status: String,
    pub blocks_acknowledgment: bool,
    pub reason: String,
}

pub const REPLAY_PATH_BROWSING: &str = "browsing";
pub const REPLAY_PATH_OWNER_CONTENT: &str = "owner_content";
pub const REPLAY_PATH_ARCHIVE_OBJECT: &str = "archive_object";
pub const REPLAY_PATH_UNKNOWN: &str = "unknown";

pub const REPLAY_BYTES_KEEP_CURRENT: &str = "keep_current";
pub const REPLAY_BYTES_KEEP_PREVIOUS: &str = "keep_previous";
pub const REPLAY_BYTES_REFUSE: &str = "refuse";

pub const REPLAY_APPLY_ACTION_REPORT: &str = "report";
pub const REPLAY_APPLY_ACTION_APPLY: &str = "apply";
pub const REPLAY_APPLY_ACTION_REFUSE: &str = "refuse";
pub const REPLAY_APPLY_ACTION_ALREADY_COMPLETE: &str = "already_complete";

pub const REPLAY_HOOD_ACTION_MERGE: &str = "merge";
pub const REPLAY_HOOD_ACTION_REFUSE: &str = "refuse";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayPathClassifyRequestWire {
    pub schema_version: u32,
    #[serde(default)]
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayPathClassWire {
    pub path: String,
    pub class: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayPathClassifyResponseWire {
    pub schema_version: u32,
    pub entries: Vec<ReplayPathClassWire>,
    pub browsing: Vec<String>,
    pub owner_content: Vec<String>,
    pub archive_object: Vec<String>,
    pub unknown: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayByteDivergenceRequestWire {
    pub schema_version: u32,
    pub current_hex: String,
    pub previous_hex: String,
    #[serde(default)]
    pub base_hex: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayByteDivergenceResponseWire {
    pub schema_version: u32,
    pub action: String,
    pub retained: bool,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayHoodMergeRequestWire {
    pub schema_version: u32,
    pub local_owner_username: String,
    pub local_owner_machine: String,
    pub local_hood: String,
    pub upstream_owner_username: String,
    pub upstream_owner_machine: String,
    pub upstream_hood: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayHoodMergeResponseWire {
    pub schema_version: u32,
    pub action: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayApplyDecisionRequestWire {
    pub schema_version: u32,
    pub apply: bool,
    pub observed_head: String,
    pub expected_head: String,
    pub backup_complete: bool,
    pub backup_verified: bool,
    pub unreconcilable: bool,
    pub already_complete: bool,
    pub mutation_started: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayApplyDecisionResponseWire {
    pub schema_version: u32,
    pub action: String,
    pub reason: String,
}

pub const PUBLICATION_REBASE_ACTION_RESOLVE_UPSTREAM: &str = "resolve_upstream";
pub const PUBLICATION_REBASE_ACTION_ESCALATE: &str = "escalate";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationRebaseConflictRequestWire {
    pub schema_version: u32,
    #[serde(default)]
    pub paths: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationRebaseConflictResponseWire {
    pub schema_version: u32,
    pub action: String,
    pub paths: Vec<String>,
    #[serde(default)]
    pub reasons: Vec<String>,
}

pub const PUBLICATION_STANDING_TRANSITION_OPENED: &str = "opened";
pub const PUBLICATION_STANDING_TRANSITION_CHANGED: &str = "changed";
pub const PUBLICATION_STANDING_TRANSITION_ESCALATED: &str = "escalated";
pub const PUBLICATION_STANDING_TRANSITION_CLEARED: &str = "cleared";
pub const PUBLICATION_STANDING_TRANSITION_NONE: &str = "none";

pub const PUBLICATION_STANDING_KIND_SELECTION_ERROR: &str = "selection_error";
pub const PUBLICATION_STANDING_KIND_TARGET_UNAVAILABLE: &str =
    "target_unavailable";
pub const PUBLICATION_STANDING_KIND_DRAIN_ERROR: &str = "drain_error";
pub const PUBLICATION_STANDING_KIND_DRAIN_TIMEOUT: &str = "drain_timeout";
pub const PUBLICATION_STANDING_KIND_LOCK_BUSY: &str = "lock_busy";
pub const PUBLICATION_STANDING_KIND_CHARGED_ITEM: &str = "charged_item_error";
pub const PUBLICATION_STANDING_KIND_ARTIFACT_LINK: &str = "artifact_link_error";
pub const PUBLICATION_STANDING_KIND_REFERENCED_BY: &str = "referenced_by_error";
pub const PUBLICATION_STANDING_KIND_HEARTBEAT_WRITE: &str = "heartbeat_write";

pub const PUBLICATION_STANDING_KINDS: &[&str] = &[
    PUBLICATION_STANDING_KIND_SELECTION_ERROR,
    PUBLICATION_STANDING_KIND_TARGET_UNAVAILABLE,
    PUBLICATION_STANDING_KIND_DRAIN_ERROR,
    PUBLICATION_STANDING_KIND_DRAIN_TIMEOUT,
    PUBLICATION_STANDING_KIND_LOCK_BUSY,
    PUBLICATION_STANDING_KIND_CHARGED_ITEM,
    PUBLICATION_STANDING_KIND_ARTIFACT_LINK,
    PUBLICATION_STANDING_KIND_REFERENCED_BY,
    PUBLICATION_STANDING_KIND_HEARTBEAT_WRITE,
];

/// Row-scoped failures are already governed by attempt counts, quarantine,
/// and parking, so they never take on the project backoff below.
pub const PUBLICATION_STANDING_ROW_SCOPED_KINDS: &[&str] =
    &[PUBLICATION_STANDING_KIND_CHARGED_ITEM];

pub const PUBLICATION_STANDING_BACKOFF_INITIAL_SECONDS: f64 = 60.0;
pub const PUBLICATION_STANDING_BACKOFF_MAX_SECONDS: f64 = 1800.0;
pub const PUBLICATION_STANDING_ESCALATE_AFTER_SECONDS: f64 = 86400.0;
pub const PUBLICATION_STANDING_OPEN_GRACE_SECONDS: f64 = 900.0;
pub const PUBLICATION_STANDING_OPEN_AFTER_ATTEMPTS: u32 = 3;

fn default_publication_standing_opened() -> bool {
    // Existing persisted standing rows already represent announced alerts.
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicationStandingObservationWire {
    pub project: String,
    pub signature: String,
    pub failure_kind: String,
    #[serde(default)]
    pub error_class: String,
    #[serde(default)]
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicationStandingAlertWire {
    pub project: String,
    pub signature: String,
    pub failure_kind: String,
    #[serde(default)]
    pub error_class: String,
    #[serde(default)]
    pub detail: String,
    pub attempts: u32,
    pub first_seen: f64,
    pub last_seen: f64,
    pub last_reported: f64,
    #[serde(default)]
    pub escalated: bool,
    pub next_attempt_at: f64,
    pub project_scoped: bool,
    #[serde(default = "default_publication_standing_opened")]
    pub opened: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicationStandingDecideRequestWire {
    pub schema_version: u32,
    #[serde(default)]
    pub previous: Option<PublicationStandingAlertWire>,
    #[serde(default)]
    pub observation: Option<PublicationStandingObservationWire>,
    pub now: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublicationStandingDecideResponseWire {
    pub schema_version: u32,
    pub transition: String,
    #[serde(default)]
    pub alert: Option<PublicationStandingAlertWire>,
    pub project_scoped: bool,
}
