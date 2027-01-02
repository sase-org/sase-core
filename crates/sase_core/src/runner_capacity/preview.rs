//! Show which waiting agents another urgency profile would start.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::snapshot::runner_capacity_snapshot;
use super::wire::{RunnerCapacityRequestWire, RunnerCapacityWaiterWire};

/// Input to [`preview_urgency_profile`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyPreviewRequestWire {
    /// The machine as admission sees it, with its urgency table. Its
    /// `candidate` is ignored.
    pub capacity: RunnerCapacityRequestWire,
    /// The profile to try.
    pub profile: String,
}

/// What would happen to the queue under one profile.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyPreviewWire {
    pub profile: String,
    /// Agents that would start now, in the order in which they start.
    pub starts: Vec<RunnerCapacityWaiterWire>,
    /// Agents that would still wait after those starts. Each one's `blockers`
    /// say why.
    pub waits: Vec<RunnerCapacityWaiterWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum UrgencyPreviewError {
    #[error(
        "No urgency levels are configured. Add them under urgency.levels."
    )]
    NoLevels,
    #[error("There is no urgency profile {0}.")]
    UnknownProfile(String),
}

/// Run the real queue check under another profile, one agent at a time. Each
/// start takes its room before the next agent is judged, so no two agents
/// claim the same units.
pub fn preview_urgency_profile(
    request: &UrgencyPreviewRequestWire,
) -> Result<UrgencyPreviewWire, UrgencyPreviewError> {
    let mut capacity = request.capacity.clone();
    capacity.candidate = None;
    let urgency = capacity
        .urgency
        .as_mut()
        .ok_or(UrgencyPreviewError::NoLevels)?;
    if urgency.table.profile(&request.profile).is_none() {
        return Err(UrgencyPreviewError::UnknownProfile(
            request.profile.clone(),
        ));
    }
    urgency.profile = Some(request.profile.clone());
    let started_at = capacity
        .now
        .clone()
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_string());

    let mut starts = Vec::new();
    loop {
        let snapshot = runner_capacity_snapshot(&capacity);
        let Some(next) = snapshot.waiters.iter().find(|w| w.eligible) else {
            return Ok(UrgencyPreviewWire {
                profile: request.profile.clone(),
                starts,
                waits: snapshot.waiters,
            });
        };
        // Losing its place in the queue also ends the loop: every round has
        // one waiter less.
        for record in capacity
            .records
            .iter_mut()
            .filter(|record| record.artifact_dir == next.artifact_dir)
        {
            record.slot_requested_at = None;
            record.run_started_at = Some(started_at.clone());
            record.pid.get_or_insert(0);
        }
        starts.push(next.clone());
    }
}
