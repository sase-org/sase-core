//! The urgency level of an agent, as other machines see it.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::agent_scan::{AgentArtifactRecordWire, AgentMetaWire};
use crate::runner_capacity::typed_level_covers_role;

const JOB_SOURCE: &str = "job";

/// The level that an agent saved, or that its queued turn follows.
///
/// The limit that the level gives is the summary's `queue_capacity` or
/// `queue_capacity_multiplier`, as the owner's last queue check worked it out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetUrgencyWire {
    pub level: u32,
    /// Someone typed or picked it. Otherwise a job started the session, or it
    /// is the owner's default level.
    pub typed: bool,
    /// The level supplied the limit of the turn that waits in the queue.
    pub sets_limit: bool,
    /// The level is for later turns, such as a planner's coder. This turn's own
    /// role is not covered.
    pub later_turns: bool,
}

pub(crate) fn fleet_urgency(
    record: &AgentArtifactRecordWire,
) -> Option<FleetUrgencyWire> {
    let meta = record.agent_meta.as_ref();
    let waiting = record.waiting.as_ref().filter(|waiting| {
        waiting.urgency_level.is_some()
            && (waiting.urgency_capacity || waiting.urgency_priority)
    });
    let saved = meta.and_then(|meta| meta.urgency_level);
    let typed = saved.is_some()
        && meta.and_then(|meta| meta.urgency_source.as_deref())
            != Some(JOB_SOURCE);
    Some(FleetUrgencyWire {
        level: waiting
            .and_then(|waiting| waiting.urgency_level)
            .or(saved)?,
        typed,
        sets_limit: waiting.is_some_and(|waiting| waiting.urgency_capacity),
        later_turns: typed
            && waiting.is_none()
            && !typed_level_covers_role(meta.and_then(own_role)),
    })
}

/// The turn's role, without one that it only borrows.
fn own_role(meta: &AgentMetaWire) -> Option<&str> {
    let borrowed = meta.role_grant.as_ref().filter(|grant| {
        grant.get("how").and_then(Value::as_str) != Some("handed_on")
            && grant.get("ended_at").is_none_or(Value::is_null)
    });
    match borrowed {
        Some(grant) => grant.get("base_role").and_then(Value::as_str),
        None => meta.agent_role.as_deref(),
    }
}
