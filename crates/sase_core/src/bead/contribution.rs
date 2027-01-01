//! What each follower of a bead did, one record per agent.
//!
//! A bead has one owner, who returns it, and any number of followers. When a
//! follower ends, the host saves one contribution for it. A contribution is
//! a fact about a run, not a change to the bead: it may arrive after the
//! bead closed, and it never touches the status, the return, the resolution
//! or `updated_at`.

use std::collections::BTreeSet;

use chrono::DateTime;
use serde::{Deserialize, Serialize};

use super::contribution_cause::BeadContributionCauseWire;
use super::wire::{validate_evidence_ref, BeadError};

/// Schema version for [`BeadContributionWire`].
pub const BEAD_CONTRIBUTION_WIRE_SCHEMA_VERSION: u64 = 1;

/// Longest summary, in Unicode scalar values (`char`s).
pub const BEAD_CONTRIBUTION_SUMMARY_MAX_CHARS: usize = 160;
/// Most refs one contribution stores. `more_refs` counts the rest.
pub const BEAD_CONTRIBUTION_MAX_REFS: usize = 12;

pub(crate) const BEAD_CONTRIBUTION_REF_LABEL: &str = "bead contribution";

fn default_schema_version() -> u64 {
    BEAD_CONTRIBUTION_WIRE_SCHEMA_VERSION
}

pub(crate) fn default_contribution_tries() -> u64 {
    1
}

pub(crate) fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// How a follower's run ended.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum BeadContributionOutcomeWire {
    #[default]
    Done,
    Failed,
    Stopped,
}

/// One follower's contribution to a bead.
///
/// `agent` is the key: a later event for the same agent replaces the whole
/// record, so a retried agent stays one row with a higher `tries`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadContributionWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u64,
    /// Full name of the agent's session.
    pub agent: String,
    pub outcome: BeadContributionOutcomeWire,
    /// One line in the agent's own words. Absent when it left none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// Why it did not end as done. Optional and additive: a reader that does
    /// not know it ignores it, so the schema version stays at 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<BeadContributionCauseWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Absent when the agent was stopped before it started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    #[serde(default = "default_contribution_tries")]
    pub tries: u64,
    /// Commits, diffs and reports, in the same forms as return evidence.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refs: Vec<String>,
    /// How many refs were left out of `refs`.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub more_refs: u64,
    /// Event IDs of the changes it was told about and never read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unread: Vec<String>,
}

impl BeadContributionWire {
    pub fn validate(&self) -> Result<(), BeadError> {
        if self.schema_version != BEAD_CONTRIBUTION_WIRE_SCHEMA_VERSION {
            return Err(BeadError::validation(format!(
                "unsupported bead contribution schema_version {}; expected {}",
                self.schema_version, BEAD_CONTRIBUTION_WIRE_SCHEMA_VERSION
            )));
        }
        if self.agent.is_empty() || self.agent.trim() != self.agent {
            return Err(BeadError::validation(format!(
                "bead contribution agent must not be empty or padded with whitespace: {:?}",
                self.agent
            )));
        }
        if let Some(summary) = &self.summary {
            validate_summary(summary)?;
        }
        if let Some(cause) = &self.cause {
            cause.validate()?;
        }
        if self
            .model
            .as_deref()
            .is_some_and(|value| value.trim().is_empty())
        {
            return Err(BeadError::validation(
                "bead contribution model cannot be empty or blank",
            ));
        }
        validate_timestamp("started_at", self.started_at.as_deref())?;
        validate_timestamp("finished_at", self.finished_at.as_deref())?;
        if self.tries == 0 {
            return Err(BeadError::validation(
                "bead contribution tries must be at least 1",
            ));
        }
        if self.refs.len() > BEAD_CONTRIBUTION_MAX_REFS {
            return Err(BeadError::validation(format!(
                "bead contribution must hold at most {BEAD_CONTRIBUTION_MAX_REFS} refs: got {}",
                self.refs.len()
            )));
        }
        for reference in &self.refs {
            validate_evidence_ref(BEAD_CONTRIBUTION_REF_LABEL, reference)?;
        }
        if self.unread.iter().any(|id| id.trim().is_empty()) {
            return Err(BeadError::validation(
                "bead contribution unread cannot hold an empty or blank event ID",
            ));
        }
        Ok(())
    }
}

fn validate_summary(summary: &str) -> Result<(), BeadError> {
    if summary.trim().is_empty() {
        return Err(BeadError::validation(
            "bead contribution summary cannot be empty or blank",
        ));
    }
    if summary.contains(['\n', '\r']) {
        return Err(BeadError::validation(
            "bead contribution summary must be one line",
        ));
    }
    let len = summary.chars().count();
    if len > BEAD_CONTRIBUTION_SUMMARY_MAX_CHARS {
        return Err(BeadError::validation(format!(
            "bead contribution summary must be at most {BEAD_CONTRIBUTION_SUMMARY_MAX_CHARS} characters: got {len}"
        )));
    }
    Ok(())
}

fn validate_timestamp(
    field: &str,
    value: Option<&str>,
) -> Result<(), BeadError> {
    let Some(value) = value else {
        return Ok(());
    };
    DateTime::parse_from_rfc3339(value).map_err(|error| {
        BeadError::validation(format!(
            "bead contribution {field} must be an RFC-3339 timestamp: {value:?} ({error})"
        ))
    })?;
    Ok(())
}

/// Validate a bead's contributions: each one, and one per agent.
pub(crate) fn validate_contributions(
    contributions: &[BeadContributionWire],
) -> Result<(), BeadError> {
    let mut agents = BTreeSet::new();
    for contribution in contributions {
        contribution.validate()?;
        if !agents.insert(contribution.agent.as_str()) {
            return Err(BeadError::validation(format!(
                "duplicate bead contribution agent: {}",
                contribution.agent
            )));
        }
    }
    Ok(())
}

/// Save one contribution, replacing the agent's earlier one in place.
///
/// The writer and the event reducer both call this, so a warm row and a
/// replayed one always agree.
pub(crate) fn upsert_contribution(
    contributions: &mut Vec<BeadContributionWire>,
    contribution: BeadContributionWire,
) {
    match contributions
        .iter_mut()
        .find(|existing| existing.agent == contribution.agent)
    {
        Some(existing) => *existing = contribution,
        None => contributions.push(contribution),
    }
}
