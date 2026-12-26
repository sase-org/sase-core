//! Say what a planned restart will do to each agent.

use serde::{Deserialize, Serialize};

use super::error::MachineRestartError;
use super::facts::{
    ambiguous_keys, known, RestartAgentFactsWire, RestartFactWire as Fact,
    RestartLivenessWire, RestartPauseWire, RestartWorkWire,
};
use super::reason::{
    missing_fact_text, RestartReasonWire as Reason, AMBIGUOUS_KEY_TEXT,
};
use super::record::{check_schema, default_schema_version};
use RestartBeforeWire::*;

/// What will happen to one agent. The preview groups by this.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartBeforeWire {
    /// It is working: pause it now and continue it afterwards.
    Pause,
    /// It is waiting or queued. Leave it alone; recovery starts it again.
    KeepPlace,
    /// Its work is being finished. Let that end before restarting.
    FinishFirst,
    /// Its command will be cut off and its follow-up agent takes over.
    HandOver,
    /// It will not come back by itself.
    NeedsUser,
    /// Someone stopped it, or its bead was canceled.
    StayStopped,
    /// The restart does not touch it.
    Unchanged,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartBeforeRequestWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub agents: Vec<RestartAgentFactsWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartBeforeVerdictWire {
    pub key: String,
    pub verdict: RestartBeforeWire,
    pub reason: Reason,
    /// Set exactly when `reason` is `missing_fact`.
    #[serde(default)]
    pub missing_fact: Option<Fact>,
    /// The reason in plain words. It reads on from the agent's name.
    pub text: String,
}

/// Return one verdict per agent, in request order.
pub fn machine_restart_before(
    request: &RestartBeforeRequestWire,
) -> Result<Vec<RestartBeforeVerdictWire>, MachineRestartError> {
    check_schema(request.schema_version)?;
    let ambiguous = ambiguous_keys(&request.agents);
    Ok(request
        .agents
        .iter()
        .map(|agent| {
            let judged = if ambiguous.contains(agent.key.trim()) {
                Ok(NeedsUser.because(Reason::AmbiguousKey, AMBIGUOUS_KEY_TEXT))
            } else {
                judge(agent)
            };
            let missing_fact = judged.as_ref().err().copied();
            let answer = judged.unwrap_or_else(|fact| {
                NeedsUser.because(Reason::MissingFact, missing_fact_text(fact))
            });
            RestartBeforeVerdictWire {
                key: agent.key.clone(),
                verdict: answer.verdict,
                reason: answer.reason,
                missing_fact,
                text: answer.text.to_string(),
            }
        })
        .collect())
}

struct Answer {
    verdict: RestartBeforeWire,
    reason: Reason,
    text: &'static str,
}

impl RestartBeforeWire {
    fn because(self, reason: Reason, text: &'static str) -> Answer {
        Answer {
            verdict: self,
            reason,
            text,
        }
    }
}

/// Judge one agent, or name the fact that is missing. First match wins.
fn judge(agent: &RestartAgentFactsWire) -> Result<Answer, Fact> {
    if known(agent.remote, Fact::Remote)? {
        return Ok(Unchanged.because(Reason::Remote, "runs on another machine"));
    }
    match agent.work {
        RestartWorkWire::Question => {
            return Ok(Unchanged.because(
                Reason::WaitingForAnswer,
                "waits for your answer and stays open",
            ))
        }
        RestartWorkWire::Unknown => return Err(Fact::Work),
        RestartWorkWire::Agent
        | RestartWorkWire::Command
        | RestartWorkWire::Sleep => {}
    }
    if known(agent.finished, Fact::Finished)? {
        return Ok(Unchanged.because(Reason::Finished, "already finished"));
    }
    if known(agent.stop_requested, Fact::StopRequested)? {
        return Ok(StayStopped
            .because(Reason::StopRequested, "was stopped by someone"));
    }
    match agent.pause {
        RestartPauseWire::Person => {
            return Ok(StayStopped
                .because(Reason::PausedByPerson, "was hijacked by someone"))
        }
        RestartPauseWire::Restart => {
            return Ok(Unchanged.because(
                Reason::AlreadyPaused,
                "is still paused from an earlier restart",
            ))
        }
        RestartPauseWire::Unknown => return Err(Fact::Pause),
        RestartPauseWire::NotPaused => {}
    }
    match agent.liveness {
        RestartLivenessWire::Alive => {}
        RestartLivenessWire::Dead => {
            return Ok(Unchanged.because(Reason::NotRunning, "is not running"))
        }
        RestartLivenessWire::Unknown => return Err(Fact::Liveness),
    }

    let started = agent.work == RestartWorkWire::Agent
        && known(agent.started, Fact::Started)?;
    // This comes before the canceled bead: a cancel lets a turn that is
    // already finishing finish, and so must a restart.
    if started && agent.finishing()? {
        return Ok(
            FinishFirst.because(Reason::Finishing, "is finishing its work")
        );
    }
    if known(agent.bead_canceled, Fact::BeadCanceled)? {
        return Ok(StayStopped
            .because(Reason::BeadCanceled, "belongs to a canceled bead"));
    }
    match agent.work {
        RestartWorkWire::Sleep => Ok(Unchanged.because(
            Reason::PlainSleep,
            "is a plain wait and keeps its end time",
        )),
        RestartWorkWire::Command => judge_command(agent),
        _ if started => judge_working(agent),
        _ => judge_waiting(agent),
    }
}

fn judge_command(agent: &RestartAgentFactsWire) -> Result<Answer, Fact> {
    if known(agent.commits_on_success, Fact::CommitsOnSuccess)? {
        return Ok(NeedsUser.because(
            Reason::CommitsOnSuccess,
            "watches a check that commits when it passes",
        ));
    }
    Ok(if known(agent.follow_up, Fact::FollowUp)? {
        HandOver.because(
            Reason::CommandCutOff,
            "watches a command, and its follow-up agent takes over",
        )
    } else {
        NeedsUser.because(
            Reason::NoFollowUp,
            "watches a command and has no follow-up agent",
        )
    })
}

fn judge_working(agent: &RestartAgentFactsWire) -> Result<Answer, Fact> {
    Ok(if known(agent.own_workspace, Fact::OwnWorkspace)? {
        Pause.because(Reason::Working, "is working in its own workspace")
    } else {
        NeedsUser.because(Reason::NoWorkspace, "has no workspace to keep")
    })
}

fn judge_waiting(agent: &RestartAgentFactsWire) -> Result<Answer, Fact> {
    Ok(if known(agent.start_saved, Fact::StartSaved)? {
        KeepPlace.because(Reason::NotStarted, "has not started work yet")
    } else {
        NeedsUser.because(
            Reason::NoSavedStart,
            "was launched before SASE saved how to start it again",
        )
    })
}
