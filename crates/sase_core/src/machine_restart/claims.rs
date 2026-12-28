//! Say who decides about the claims of an agent whose process is gone.
//!
//! Its workspace, its bead and its place in an epic outlive the process. A
//! cleanup asks here before it frees or replaces any of them.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::after::RestartHowWire;
use super::error::MachineRestartError;
use super::facts::text;
use super::record::{
    check_schema, default_schema_version, RestartAgentRecordWire,
    RestartAgentStateWire as Agent,
};

/// Who decides about an agent's claims.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartClaimOwnerWire {
    /// It comes back by itself, or nobody has looked at it yet. Neither a
    /// cleanup nor a person's relaunch may take its place.
    Restart,
    /// It can still come back, but only if the user says so. A cleanup leaves
    /// it alone, and the user may replace it.
    User,
    /// No restart brings it back, so the ordinary cleanup rules apply.
    Nobody,
}

/// One turn that holds claims and whose process is gone.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartClaimFactsWire {
    /// The boot in which its process ran. Absent if the turn does not say.
    #[serde(default)]
    pub boot_id: Option<String>,
    /// What the newest restart that knows the turn says about it.
    #[serde(default)]
    pub agent: Option<RestartAgentRecordWire>,
    /// `agent` is about this very process, not about one that the turn had
    /// before.
    #[serde(default)]
    pub same_process: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartClaimsRequestWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub current_boot_id: String,
    /// The ended boots whose agents are still being looked for.
    #[serde(default)]
    pub unhandled_boot_ids: Vec<String>,
    #[serde(default)]
    pub turns: Vec<RestartClaimFactsWire>,
}

/// Return who decides about each turn's claims, in request order.
pub fn machine_restart_claims(
    request: &RestartClaimsRequestWire,
) -> Result<Vec<RestartClaimOwnerWire>, MachineRestartError> {
    check_schema(request.schema_version)?;
    let current_boot = request.current_boot_id.trim();
    if current_boot.is_empty() {
        return Err(MachineRestartError::MissingField("current_boot_id"));
    }
    let unhandled = request
        .unhandled_boot_ids
        .iter()
        .map(|boot| boot.trim())
        .collect();
    Ok(request
        .turns
        .iter()
        .map(|turn| owner(turn, current_boot, &unhandled))
        .collect())
}

fn owner(
    turn: &RestartClaimFactsWire,
    current_boot: &str,
    unhandled: &BTreeSet<&str>,
) -> RestartClaimOwnerWire {
    use RestartClaimOwnerWire::*;

    let state = turn.agent.as_ref().map(|agent| agent.state);
    if let Some(
        Agent::Pausing | Agent::Paused | Agent::Pending | Agent::Starting,
    ) = state
    {
        // The launch may have given the turn a new process already.
        return Restart;
    }
    // Old scans could settle a working row before a hijack held it. The
    // restart must keep protecting that turn until the transfer is durable.
    if turn.agent.as_ref().is_some_and(|agent| {
        agent.state == Agent::Held
            && agent.how == Some(RestartHowWire::Continue)
            && agent.hold.is_none()
    }) {
        return Restart;
    }
    let boot = text(&turn.boot_id);
    if boot == Some(current_boot) {
        // It ended after the restart.
        return Nobody;
    }
    if let Some(agent) = turn.agent.as_ref().filter(|_| turn.same_process) {
        return match agent.state {
            Agent::Held if agent.how == Some(RestartHowWire::Start) => User,
            // Nobody could tell whether its launch happened.
            Agent::NeedsYou if agent.launches > 0 => User,
            Agent::Held | Agent::NeedsYou | Agent::Back | Agent::LeftAlone => {
                Nobody
            }
            Agent::Listed
            | Agent::Pausing
            | Agent::Paused
            | Agent::Pending
            | Agent::Starting => Restart,
        };
    }
    let is_unknown = match boot {
        Some(boot) => unhandled.contains(boot),
        None => !unhandled.is_empty(),
    };
    if is_unknown {
        Restart
    } else {
        Nobody
    }
}
