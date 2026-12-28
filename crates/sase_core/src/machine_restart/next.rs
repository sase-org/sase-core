//! The next step of a planned restart. The caller owns the monotonic clock,
//! observations, and effects. Only a checkpoint can settle a failed save.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::hold::planned_hold;
use super::record::{check_schema, default_schema_version};
use super::{
    MachineRestartError, RestartAgentStateWire as Agent,
    RestartBeforeVerdictWire, RestartBeforeWire as Before,
    RestartHoldRequestWire, RestartHoldWire, RestartKindWire,
    RestartRecordWire, RestartStateWire as State,
};

const FINISH_SECONDS: f64 = 180.0;

/// Match the whole Turn, including the original launch and any claim. Unlike
/// a hold, an observed finisher or exception need not have a workspace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartLiveTurnWire {
    pub turn_dir: String,
    pub artifacts_dir: String,
    pub project_file: String,
    pub pid: Option<i64>,
    pub process_identity: String,
    pub claim: Option<String>,
    pub bead_id: Option<String>,
    pub epic_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartCandidateWire {
    pub turn: RestartLiveTurnWire,
    pub verdict: RestartBeforeVerdictWire,
    /// Time since this exact turn began finishing or got another interval.
    #[serde(default)]
    pub finishing_seconds: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartNextRequestWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub agents: Vec<RestartCandidateWire>,
    /// Risks accepted in the preview or later, and timed-out finishers
    /// explicitly left for review. Never applies to a failed pause.
    #[serde(default)]
    pub confirmed: Vec<RestartCandidateWire>,
    /// Fresh observations for all transfers, including completed pauses.
    #[serde(default)]
    pub observations: Vec<RestartHoldRequestWire>,
    #[serde(default)]
    pub worker_wait_seconds: f64,
    #[serde(default)]
    pub worker_elapsed_seconds: f64,
    pub canceled: bool,
    pub interactive: bool,
    /// Inventory taken since entering pausing and since the last pause batch.
    pub rescanned: bool,
    #[serde(default)]
    pub churn_limit_reached: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum RestartNextWire {
    Cancel,
    Wait {
        seconds: f64,
    },
    AskFinishers {
        keys: Vec<String>,
    },
    AskRisks {
        keys: Vec<String>,
    },
    AskFailures {
        holds: Vec<RestartHoldWire>,
    },
    AskRetry,
    /// Enter pausing even with no targets, then rescan.
    Pause {
        keys: Vec<String>,
    },
    Rescan,
    ReadyToOrder,
}

fn seconds(
    value: f64,
    field: &'static str,
) -> Result<f64, MachineRestartError> {
    if value.is_finite() && value >= 0.0 {
        Ok(value)
    } else {
        Err(MachineRestartError::InvalidTime(field))
    }
}

pub fn machine_restart_next(
    record: &RestartRecordWire,
    request: &RestartNextRequestWire,
) -> Result<RestartNextWire, MachineRestartError> {
    use RestartNextWire::*;

    check_schema(record.schema_version)?;
    check_schema(request.schema_version)?;
    if request.canceled
        || record.kind != RestartKindWire::Planned
        || !matches!(record.state, State::Preparing | State::Pausing)
    {
        return Ok(Cancel);
    }
    let ask = |action| if request.interactive { action } else { Cancel };
    let mut observations = BTreeMap::new();
    for observation in &request.observations {
        if observations
            .insert(&observation.agent.key, observation)
            .is_some()
        {
            return Ok(Cancel);
        }
    }
    let mut failures = Vec::new();
    for (key, row) in &record.agents {
        if row.state == Agent::Listed {
            continue;
        }
        let Some(observed) = observations.remove(key) else {
            // A failed stop needs a fresh look, never a waiver.
            return Ok(if request.rescanned { Cancel } else { Rescan });
        };
        let Some(hold) = planned_hold(record, observed)? else {
            return Ok(Cancel);
        };
        match row.state {
            Agent::Pausing if !hold.work_saved => failures.push(hold),
            Agent::Paused
                if row.hold.as_ref() == Some(&hold)
                    && row.continue_agreed == hold.work_saved => {}
            _ => return Ok(Cancel),
        }
    }
    if !observations.is_empty() {
        return Ok(Cancel);
    }
    if !failures.is_empty() {
        return Ok(ask(AskFailures { holds: failures }));
    }
    if record.state == State::Pausing && !request.rescanned {
        return Ok(Rescan);
    }

    let worker_left =
        seconds(request.worker_wait_seconds, "worker_wait_seconds")?
            - seconds(
                request.worker_elapsed_seconds,
                "worker_elapsed_seconds",
            )?;
    let mut seen = BTreeSet::new();
    let mut workers = Vec::new();
    let mut expired = Vec::new();
    let mut risks = Vec::new();
    let mut wait = f64::INFINITY;
    for candidate in &request.agents {
        let key = &candidate.verdict.key;
        if key.trim().is_empty()
            || *key != candidate.turn.turn_dir
            || !seen.insert(key)
        {
            return Ok(Cancel);
        }
        let confirmed = || {
            request.confirmed.iter().any(|old| {
                old.turn == candidate.turn
                    && old.verdict == candidate.verdict
                    && (old.verdict.verdict != Before::FinishFirst
                        || old.finishing_seconds >= FINISH_SECONDS)
            })
        };
        match candidate.verdict.verdict {
            Before::FinishFirst => {
                let left = FINISH_SECONDS
                    - seconds(
                        candidate.finishing_seconds,
                        "finishing_seconds",
                    )?;
                if left > 0.0 {
                    wait = wait.min(left);
                } else if !confirmed() {
                    expired.push(key.clone());
                }
            }
            Before::NeedsUser if !confirmed() => risks.push(key.clone()),
            Before::Pause => {
                if record
                    .agents
                    .get(key)
                    .is_some_and(|row| row.state != Agent::Listed)
                {
                    return Ok(Cancel);
                }
                workers.push(key.clone());
            }
            _ => {}
        }
    }
    if !expired.is_empty() {
        return Ok(ask(AskFinishers { keys: expired }));
    }
    if !risks.is_empty() {
        return Ok(ask(AskRisks { keys: risks }));
    }
    if !workers.is_empty() && worker_left > 0.0 {
        wait = wait.min(worker_left);
    }
    if wait.is_finite() {
        return Ok(Wait { seconds: wait });
    }
    if !workers.is_empty() && request.churn_limit_reached {
        return Ok(ask(AskRetry));
    }
    if record.state == State::Preparing || !workers.is_empty() {
        return Ok(Pause { keys: workers });
    }
    Ok(ReadyToOrder)
}
