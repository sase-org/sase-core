//! Standing tasks, the runs that work on them, and their durable field names.
//! Policy applies to new mutations only. Old rows and events remain readable.

use super::events::BeadEventOriginWire as Origin;
use super::read::{read_store_issues, resolve_issue_id_in_issues};
use super::wire::{
    BeadError, BeadResolutionWire, BeadReturnOutcomeWire, IssueTypeWire,
    IssueWire, PhaseSizeWire,
};
use serde::{Deserialize, Serialize};
use std::path::Path;

pub const STANDING_TASK_TYPE: &str = "standing";
pub const RUN_TASK_TYPE: &str = "run";
pub const STANDING_REF_PREFIX: &str = "standing:";
pub const JOB_RUN_REF_PREFIX: &str = "job-run:";
pub const PAUSED_AT: &str = "paused_at";
pub const PAUSED_REASON: &str = "paused_reason";
pub const RESUMED_AT: &str = "resumed_at";
pub const ITEM: &str = "item";
pub const EVIDENCE: &str = "evidence";
pub const VERDICT: &str = "verdict";
pub const MISSED_ITEMS: &str = "missed_items";

impl IssueWire {
    pub fn is_standing_task(&self) -> bool {
        self.issue_type == IssueTypeWire::Task
            && self.task_type.as_deref() == Some(STANDING_TASK_TYPE)
    }

    pub fn is_run_task(&self) -> bool {
        self.issue_type == IssueTypeWire::Task
            && self.task_type.as_deref() == Some(RUN_TASK_TYPE)
    }

    pub fn is_standing_paused(&self) -> bool {
        self.is_standing_task()
            && self
                .task_type_fields
                .get(PAUSED_AT)
                .is_some_and(|at| !at.trim().is_empty())
    }

    pub(crate) fn works_on_id(&self) -> Option<&str> {
        self.works_on.as_ref().map(|link| link.bead_id.as_str())
    }

    pub(crate) fn require_ordinary_task_lifecycle(
        &self,
    ) -> Result<(), BeadError> {
        if self.is_standing_task() || self.is_run_task() {
            return Err(BeadError::validation(format!(
                "{} is managed by sase standing; use `sase standing start {}`",
                self.id,
                self.works_on_id().unwrap_or(&self.id)
            )));
        }
        Ok(())
    }

    pub(crate) fn check_close_origin(
        &self,
        origin: Option<Origin>,
    ) -> Result<(), BeadError> {
        if self.is_standing_task() {
            require_person(origin, "close", &self.id)?;
        }
        if self.is_run_task() && origin == Some(Origin::Agent) {
            return Err(BeadError::validation(format!(
                "an agent cannot close run {}",
                self.id
            )));
        }
        Ok(())
    }
}

pub(crate) fn require_person(
    origin: Option<Origin>,
    action: &str,
    id: &str,
) -> Result<(), BeadError> {
    if !matches!(origin, Some(Origin::Human | Origin::Bridge)) {
        return Err(BeadError::validation(format!(
            "only a person or bridge can {action} standing task {id}"
        )));
    }
    Ok(())
}

/// A request uses the same stable job-run reference when approved, or
/// `request_id` identifies the ready bead to bind to a fresh job-run ID.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BeadStartRunRequestWire {
    pub standing_id: String,
    pub external_ref: String,
    pub title: String,
    pub size: PhaseSizeWire,
    #[serde(default)]
    pub item: String,
    #[serde(default)]
    pub evidence: String,
    #[serde(default)]
    pub ready: bool,
    pub request_id: Option<String>,
    pub creation_reason: Option<String>,
    pub created_by: Option<String>,
    pub now: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadRunVerdictWire {
    Fixed,
    Missed,
    Interrupted,
    AlreadyTrue,
}

impl BeadRunVerdictWire {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Missed => "missed",
            Self::Interrupted => "interrupted",
            Self::AlreadyTrue => "already_true",
        }
    }

    pub(crate) fn from_name(name: &str) -> Option<Self> {
        [
            Self::Fixed,
            Self::Missed,
            Self::Interrupted,
            Self::AlreadyTrue,
        ]
        .into_iter()
        .find(|verdict| verdict.as_str() == name)
    }

    pub(crate) fn result(self) -> (BeadReturnOutcomeWire, BeadResolutionWire) {
        use BeadResolutionWire as Resolution;
        use BeadReturnOutcomeWire as Return;
        match self {
            Self::Fixed => (Return::Done, Resolution::Done),
            Self::Missed => (Return::Partial, Resolution::Done),
            Self::Interrupted | Self::AlreadyTrue => {
                (Return::Declined, Resolution::Canceled)
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BeadSettleRunRequestWire {
    pub verdict: BeadRunVerdictWire,
    pub summary: String,
    pub verify: String,
    #[serde(default)]
    pub evidence: Vec<String>,
    pub no_evidence: Option<String>,
    /// The items that are still false after a `missed` run. Leave it empty when
    /// all of them are. A part of them is kept on the run, so that the items
    /// it did fix don't count as missed later.
    #[serde(default)]
    pub missed_items: Vec<String>,
    pub recorded_by: Option<String>,
    pub pause_reason: Option<String>,
    pub now: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadRunsWire {
    pub total: usize,
    pub runs: Vec<IssueWire>,
}

/// Include ended runs and requests even when they have no dependency.
pub fn bead_runs(
    beads_dir: &Path,
    issue_id: &str,
    limit: usize,
) -> Result<BeadRunsWire, BeadError> {
    if let Some(page) =
        super::read_model::queries::cached_runs(beads_dir, issue_id, limit)?
    {
        return page;
    }
    let mut runs = read_store_issues(beads_dir)?;
    let id = resolve_issue_id_in_issues(&runs, issue_id)?;
    runs.retain(|run| run.works_on_id() == Some(&id));
    runs.sort_by(|a, b| {
        b.created_at
            .cmp(&a.created_at)
            .then_with(|| b.id.cmp(&a.id))
    });
    let total = runs.len();
    runs.truncate(limit);
    Ok(BeadRunsWire { total, runs })
}
