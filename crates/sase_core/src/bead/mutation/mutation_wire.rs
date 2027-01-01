use crate::artifact_link::ArtifactLinkOriginWire;
use crate::artifact_link::BeadLinkDirectionWire;
use crate::bead::wire::deserialize_option_non_empty_string;
use crate::bead::wire::deserialize_option_phase_size;
use crate::bead::wire::BeadResolutionWire;
use crate::bead::wire::BeadTierWire;
use crate::bead::wire::DependencyWire;
use crate::bead::wire::IssueTypeWire;
use crate::bead::wire::IssueWire;
use crate::bead::wire::PhaseSizeWire;
use crate::bead::wire::StatusWire;
use crate::bead::works_on::BeadWorksOnWire;
use crate::serde_option::deserialize_present_option;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;

/// Wire schema version for [`BeadCreateRequestWire`].
///
/// Version 1 is the first versioned create wire: it adds the optional
/// initial-note attachment manifest. Unversioned (pre-feature) clients omit
/// the field entirely and keep the legacy empty-manifest behavior.
pub const BEAD_CREATE_WIRE_SCHEMA_VERSION: u64 = 1;

/// True when this core understands the initial-note attachment manifest on
/// [`BeadCreateRequestWire`].
///
/// Python must check this before any write: older create bindings silently
/// ignore an unknown `initial_attachments` field, which would drop
/// attachments without an error.
pub fn bead_create_supports_initial_attachments() -> bool {
    true
}

/// True when this core stores `works_on` from [`BeadCreateRequestWire`].
///
/// Callers must check this before any write: an older core drops the unknown
/// key and creates a bead that works on nothing.
pub fn bead_create_supports_works_on() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BeadCreateRequestWire {
    pub title: String,
    pub issue_type: IssueTypeWire,
    #[serde(default)]
    pub tier: Option<BeadTierWire>,
    #[serde(default)]
    pub parent_id: Option<String>,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub notes: String,
    /// Optional initial-note attachment manifest, carried through the create
    /// `NoteAppended` event and the returned note in one commit. `None`
    /// (every released client) keeps the legacy empty-manifest behavior;
    /// `Some` validates against `notes` before anything is persisted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_attachments:
        Option<Vec<crate::note_attachment::BeadNoteAttachmentWire>>,
    #[serde(default)]
    pub design: String,
    #[serde(default)]
    pub refs: Vec<String>,
    #[serde(default)]
    pub model: String,
    #[serde(default, deserialize_with = "deserialize_option_phase_size")]
    pub size: Option<PhaseSizeWire>,
    /// Commit expectation for a new phase. `None` (every released client)
    /// and `Some(true)` keep the default; only `Some(false)` on a phase
    /// opts out, and any other issue type rejects it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect_commit: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_option_non_empty_string")]
    pub task_type: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub task_type_fields: BTreeMap<String, String>,
    /// Close-policy stamp. `None` (every released client) and `Some(false)`
    /// keep the default; only `Some(true)` stamps the bead. Immutable after
    /// create; no update path carries it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_requires_return: Option<bool>,
    /// Creator's opt-in for a `done` close that needs an answer receipt.
    /// `None` (every released client) and `Some(false)` keep the default.
    /// Immutable after create; no update path carries it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_requires_answer: Option<bool>,
    /// Create-time opt-in for delegated plan children to close this task.
    /// No update request carries this stamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_on_delegated_child: Option<bool>,
    /// The task bead this new task works on. Accepts shorthand, stores the
    /// full ID, and also stamps `close_requires_return`. Immutable after
    /// create; no update path carries it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub works_on: Option<BeadWorksOnWire>,
    #[serde(default)]
    pub assignee: String,
    #[serde(default)]
    pub created_by: Option<String>,
    #[serde(default)]
    pub changespec_name: String,
    #[serde(default)]
    pub changespec_bug_id: String,
    #[serde(default)]
    pub external_ref: String,
    /// Why this bead is filed. `None` is the historical empty-reason state
    /// kept for released clients whose wire predates the field; an explicit
    /// blank or overlong reason is rejected, never stored.
    #[serde(default)]
    pub creation_reason: Option<String>,
    #[serde(default)]
    pub now: Option<String>,
}

/// Request to record (or replace) a bead return on an open bead.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BeadRecordReturnRequestWire {
    pub outcome: crate::bead::wire::BeadReturnOutcomeWire,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub verify: String,
    #[serde(default)]
    pub evidence: Vec<String>,
    #[serde(default)]
    pub no_evidence: Option<String>,
    /// Answer receipt, a `sha256:` digest. `None` keeps the receipt of the
    /// return this one replaces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_digest: Option<String>,
    /// Acting recorder. `None` falls back to the store owner, exactly as
    /// close does. Blank values are rejected, never stored.
    #[serde(default)]
    pub recorded_by: Option<String>,
    /// Stable host run identity. Absent on human records.
    #[serde(default)]
    pub run: Option<String>,
    #[serde(default)]
    pub now: Option<String>,
}

/// Request to save what one follower of a bead did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadRecordContributionRequestWire {
    pub agent: String,
    pub outcome: crate::bead::contribution::BeadContributionOutcomeWire,
    #[serde(default)]
    pub summary: Option<String>,
    /// Why it did not end as done. Full paths in its text are shortened.
    #[serde(default)]
    pub cause:
        Option<crate::bead::contribution_cause::BeadContributionCauseWire>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub started_at: Option<String>,
    #[serde(default)]
    pub finished_at: Option<String>,
    #[serde(default = "crate::bead::contribution::default_contribution_tries")]
    pub tries: u64,
    /// Every ref, best first. Those past the limit are counted, not stored.
    #[serde(default)]
    pub refs: Vec<String>,
    /// Refs the caller already left out, added to the ones cut here.
    #[serde(default)]
    pub more_refs: u64,
    #[serde(default)]
    pub unread: Vec<String>,
    /// Who saves it. `None` means the agent itself.
    #[serde(default)]
    pub recorded_by: Option<String>,
    #[serde(default)]
    pub now: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BeadUpdateFieldsWire {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub assignee: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub notes: Option<String>,
    #[serde(default)]
    pub design: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default, deserialize_with = "deserialize_option_phase_size")]
    pub size: Option<PhaseSizeWire>,
    #[serde(default)]
    pub closed_at: Option<Option<String>>,
    #[serde(default)]
    pub close_reason: Option<Option<String>>,
    #[serde(
        default,
        deserialize_with = "deserialize_present_option",
        skip_serializing_if = "Option::is_none"
    )]
    pub resolution: Option<Option<BeadResolutionWire>>,
    #[serde(default)]
    pub changespec_name: Option<String>,
    #[serde(default)]
    pub changespec_bug_id: Option<String>,
    #[serde(default)]
    pub external_ref: Option<String>,
    #[serde(default)]
    pub tier: Option<BeadTierWire>,
    #[serde(default)]
    pub is_ready_to_work: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_type_fields: Option<BTreeMap<String, String>>,
    /// Who is making the edit. Absent (every released client) records the
    /// bead's creator, as updates always have; a caller that stamps an
    /// origin gets the store owner instead, exactly as close and open do.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    #[serde(default)]
    pub now: Option<String>,
}

/// One bead-link projection to apply inside a bulk mutation.
///
/// Field semantics match [`set_bead_link_projection`]: `target_ref` names the
/// other endpoint, `direction` says whether `issue_id` is the row's source
/// (`out`) or target (`in`), and `present` selects `LinkAdded` versus
/// `LinkRemoved`. `uses` of `0` is treated as `1` when `present` is true.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadLinkProjectionRequestWire {
    pub issue_id: String,
    pub target_ref: String,
    pub relation: String,
    pub direction: BeadLinkDirectionWire,
    pub present: bool,
    pub operation_id: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub origin: Option<ArtifactLinkOriginWire>,
    #[serde(default)]
    pub uses: u64,
    #[serde(default)]
    pub now: Option<String>,
    /// Missing holders abort the batch by default; skip mode records a
    /// per-request `missing` outcome while applying the other requests.
    #[serde(default)]
    pub missing_holder: BeadLinkProjectionMissingHolderWire,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum BeadLinkProjectionMissingHolderWire {
    #[default]
    Abort,
    Skip,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadLinkProjectionStatusWire {
    Applied,
    Unchanged,
    Missing,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadLinkProjectionMissingKindWire {
    Absent,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadLinkProjectionOutcomeWire {
    pub index: usize,
    pub status: BeadLinkProjectionStatusWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub missing_kind: Option<BeadLinkProjectionMissingKindWire>,
}

impl Default for BeadLinkProjectionRequestWire {
    fn default() -> Self {
        Self {
            issue_id: String::new(),
            target_ref: String::new(),
            relation: String::new(),
            direction: BeadLinkDirectionWire::Out,
            present: false,
            operation_id: String::new(),
            description: None,
            origin: None,
            uses: 1,
            now: None,
            missing_holder: BeadLinkProjectionMissingHolderWire::Abort,
        }
    }
}

/// Launch provenance for `claim_for_agent_launch`'s closed-bead attach.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadLaunchClaimContextWire {
    /// RFC 3339 time the launch was submitted; absent keeps the legacy closed error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_at: Option<String>,
    /// Run identifier quoted in the audit note (the run's artifacts timestamp).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadPreclaimAssignmentWire {
    pub bead_id: String,
    pub agent_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadPreclaimRollbackWire {
    pub bead_id: String,
    pub status: StatusWire,
    pub assignee: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadMutationOutcomeWire {
    pub operation: String,
    pub changed: bool,
    #[serde(default)]
    pub lock_wait_ms: u64,
    #[serde(default)]
    pub issue_ids: Vec<String>,
    #[serde(default)]
    pub closed_ids: Vec<String>,
    #[serde(default)]
    pub already_closed_ids: Vec<String>,
    #[serde(default)]
    pub noted_ids: Vec<String>,
    #[serde(default)]
    pub cascade_closed_ids: Vec<String>,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub issue: Option<IssueWire>,
    #[serde(default)]
    pub issues: Vec<IssueWire>,
    #[serde(default)]
    pub dependency: Option<DependencyWire>,
    #[serde(default)]
    pub dependencies: Vec<DependencyWire>,
    #[serde(default)]
    pub references: Vec<String>,
    #[serde(default)]
    pub next_counter: Option<u64>,
    #[serde(default)]
    pub rollback_preclaims: Vec<BeadPreclaimRollbackWire>,
    #[serde(default)]
    pub requested_issue_ids: Vec<String>,
    #[serde(default)]
    pub reopened_ancestor_ids: Vec<String>,
    #[serde(default)]
    pub reopened_ancestors: Vec<IssueWire>,
    #[serde(default)]
    pub old_issues: Vec<IssueWire>,
    #[serde(default)]
    pub active_blocker_ids: Vec<String>,
    #[serde(default)]
    pub unchanged_ids: Vec<String>,
    #[serde(default)]
    pub reopen_withheld: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reopen_withheld_closed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub link_projection_outcomes: Vec<BeadLinkProjectionOutcomeWire>,
}
