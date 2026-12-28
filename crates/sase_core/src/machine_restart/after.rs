//! Say what to do with each agent once the machine is back.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::error::MachineRestartError;
use super::facts::{
    ambiguous_keys, known, text, RestartAgentFactsWire,
    RestartFactWire as Fact, RestartLivenessWire, RestartPauseWire,
    RestartWorkWire,
};
use super::hold::{RestartConsentWire, RestartHoldWire};
use super::reason::{
    missing_fact_text, RestartReasonWire as Reason, AMBIGUOUS_KEY_TEXT,
};
use super::record::{check_schema, default_schema_version};
use RestartAfterWire::*;

/// What to do with one agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartAfterWire {
    /// Someone stopped it, or its bead was canceled. Nothing restarts it.
    StayStopped,
    /// It had not started work: start it again under the same name, in place.
    Start,
    /// It was working: continue it from its pause, as a new turn. An agent
    /// that is not paused yet has to be paused first.
    Continue,
    /// Keep it paused with its work until the user continues it.
    Hold,
    /// Start the follow-up agent of its lost command and say that the result
    /// is unknown.
    HandOver,
    /// SASE cannot bring it back by itself.
    NeedsUser,
    /// The restart did not touch it.
    Unchanged,
}

/// How an agent comes back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartHowWire {
    Start,
    Continue,
    HandOver,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartAfterRequestWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub current_boot_id: String,
    /// The earlier boots being recovered. An agent from any other earlier boot
    /// is an old casualty and stays down.
    pub ended_boot_ids: Vec<String>,
    /// The restart record's `repeated`: hold everything and ask.
    pub repeated: bool,
    /// The user switched off that agents come back by themselves.
    #[serde(default)]
    pub recovery_off: bool,
    /// The `reboot.continue_after_unplanned` setting. It never covers an agent
    /// that was finishing.
    #[serde(default)]
    pub continue_after_unplanned: bool,
    #[serde(default)]
    pub agents: Vec<RestartAgentFactsWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartAfterVerdictWire {
    pub key: String,
    pub verdict: RestartAfterWire,
    /// How the agent comes back: now for `start`, `continue` and `hand_over`,
    /// or when the user continues a `hold`. Absent for the other verdicts.
    #[serde(default)]
    pub how: Option<RestartHowWire>,
    pub reason: Reason,
    /// Set exactly when `reason` is `missing_fact`.
    #[serde(default)]
    pub missing_fact: Option<Fact>,
    /// The reason in plain words. It reads on from the agent's name.
    pub text: String,
    /// A preliminary verdict. Acquire custody and judge the live hold first.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub needs_pause: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold: Option<RestartHoldWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consent: Option<RestartConsentWire>,
}

/// Return one verdict per agent, in request order.
///
/// The same rule continues agents in place after a canceled restart: a paused
/// agent does not depend on which boot is running.
pub fn machine_restart_after(
    request: &RestartAfterRequestWire,
) -> Result<Vec<RestartAfterVerdictWire>, MachineRestartError> {
    check_schema(request.schema_version)?;
    let current_boot = request.current_boot_id.trim();
    if current_boot.is_empty() {
        return Err(MachineRestartError::MissingField("current_boot_id"));
    }
    let ended_boots = request
        .ended_boot_ids
        .iter()
        .map(|boot| boot.trim())
        .collect();
    let context = Context {
        current_boot,
        ended_boots,
        continue_after_unplanned: request.continue_after_unplanned,
    };
    let ambiguous = ambiguous_keys(&request.agents);
    Ok(request
        .agents
        .iter()
        .map(|agent| {
            let judged = if ambiguous.contains(agent.key.trim()) {
                Ok(NeedsUser.because(Reason::AmbiguousKey, AMBIGUOUS_KEY_TEXT))
            } else {
                judge(&context, agent)
            };
            let missing_fact = judged.as_ref().err().copied();
            let mut answer = judged.unwrap_or_else(|fact| {
                NeedsUser.because(Reason::MissingFact, missing_fact_text(fact))
            });
            if let Some(how) = answer.verdict.how() {
                if let Some(kept_back) = keep_back(request, agent, how) {
                    answer = kept_back;
                }
            }
            RestartAfterVerdictWire {
                key: agent.key.clone(),
                verdict: answer.verdict,
                how: answer.how,
                reason: answer.reason,
                missing_fact,
                text: answer.text.to_string(),
                needs_pause: answer.how == Some(RestartHowWire::Continue)
                    && agent.pause == RestartPauseWire::NotPaused,
                hold: None,
                consent: None,
            }
        })
        .collect())
}

struct Context<'a> {
    current_boot: &'a str,
    ended_boots: BTreeSet<&'a str>,
    continue_after_unplanned: bool,
}

struct Answer {
    verdict: RestartAfterWire,
    how: Option<RestartHowWire>,
    reason: Reason,
    text: &'static str,
}

impl RestartAfterWire {
    /// How this verdict brings the agent back without asking, if it does.
    pub(super) fn how(self) -> Option<RestartHowWire> {
        match self {
            Start => Some(RestartHowWire::Start),
            Continue => Some(RestartHowWire::Continue),
            HandOver => Some(RestartHowWire::HandOver),
            StayStopped | Hold | NeedsUser | Unchanged => None,
        }
    }

    fn because(self, reason: Reason, text: &'static str) -> Answer {
        Answer {
            verdict: self,
            how: self.how(),
            reason,
            text,
        }
    }
}

/// Why an agent that could come back by itself does not, if there is a reason.
fn keep_back(
    request: &RestartAfterRequestWire,
    agent: &RestartAgentFactsWire,
    how: RestartHowWire,
) -> Option<Answer> {
    let held = |reason, text| Answer {
        how: Some(how),
        ..Hold.because(reason, text)
    };
    if agent.left_to_user {
        return Some(held(
            Reason::LeftToUser,
            "still waits for you since an earlier restart",
        ));
    }
    if request.recovery_off {
        const TEXT: &str = "was not started again, because bringing agents \
                            back is switched off";
        return Some(if how == RestartHowWire::Start {
            // It has no work to keep, so its claims are free again.
            StayStopped.because(Reason::RecoveryOff, TEXT)
        } else {
            held(Reason::RecoveryOff, TEXT)
        });
    }
    request.repeated.then(|| {
        held(
            Reason::RepeatedRestart,
            "is on hold because the machine restarted again so soon",
        )
    })
}

/// Keep an agent that had started work until the user continues it.
fn hold(reason: Reason, text: &'static str) -> Answer {
    Answer {
        how: Some(RestartHowWire::Continue),
        ..Hold.because(reason, text)
    }
}

/// Judge one agent, or name the fact that is missing. First match wins.
fn judge(
    context: &Context<'_>,
    agent: &RestartAgentFactsWire,
) -> Result<Answer, Fact> {
    if known(agent.remote, Fact::Remote)? {
        return Ok(Unchanged.because(Reason::Remote, "runs on another machine"));
    }
    match agent.work {
        RestartWorkWire::Question => {
            return Ok(Unchanged
                .because(Reason::WaitingForAnswer, "waits for your answer"))
        }
        RestartWorkWire::Unknown => return Err(Fact::Work),
        RestartWorkWire::Agent
        | RestartWorkWire::Command
        | RestartWorkWire::Sleep => {}
    }
    match agent.liveness {
        RestartLivenessWire::Alive => {
            return Ok(Unchanged.because(Reason::StillRunning, "is running"))
        }
        RestartLivenessWire::Unknown => return Err(Fact::Liveness),
        RestartLivenessWire::Dead => {}
    }
    if known(agent.finished, Fact::Finished)? {
        return Ok(Unchanged.because(Reason::Finished, "finished"));
    }
    match agent.pause {
        RestartPauseWire::Person => {
            return Ok(StayStopped
                .because(Reason::PausedByPerson, "was hijacked by someone"))
        }
        RestartPauseWire::Unknown => return Err(Fact::Pause),
        // A paused agent waits for this answer in any boot.
        RestartPauseWire::Restart => {}
        RestartPauseWire::NotPaused => {
            let boot = text(&agent.boot_id).ok_or(Fact::BootId)?;
            if boot == context.current_boot {
                return Ok(Unchanged.because(
                    Reason::EndedThisBoot,
                    "ended after the restart",
                ));
            }
            if !context.ended_boots.contains(boot) {
                return Ok(StayStopped.because(
                    Reason::EarlierRestart,
                    "was lost in an earlier restart",
                ));
            }
        }
    }
    if known(agent.stop_requested, Fact::StopRequested)? {
        return Ok(StayStopped
            .because(Reason::StopRequested, "was stopped by someone"));
    }
    if known(agent.bead_canceled, Fact::BeadCanceled)? {
        return Ok(StayStopped
            .because(Reason::BeadCanceled, "belongs to a canceled bead"));
    }
    if agent.pause == RestartPauseWire::Restart {
        return judge_paused(context, agent);
    }
    match agent.work {
        RestartWorkWire::Sleep => Ok(Unchanged.because(
            Reason::PlainSleep,
            "is a plain wait and keeps its end time",
        )),
        RestartWorkWire::Command => judge_command(agent),
        _ if known(agent.started, Fact::Started)? => {
            judge_cut_off(context, agent)
        }
        _ => judge_waiting(agent),
    }
}

fn judge_command(agent: &RestartAgentFactsWire) -> Result<Answer, Fact> {
    if known(agent.commits_on_success, Fact::CommitsOnSuccess)? {
        return Ok(NeedsUser.because(
            Reason::CommitsOnSuccess,
            "watched a check that commits when it passes, \
             and its result is unknown",
        ));
    }
    Ok(if known(agent.follow_up, Fact::FollowUp)? {
        HandOver.because(
            Reason::CommandCutOff,
            "watched a command that was cut off",
        )
    } else {
        NeedsUser.because(
            Reason::NoFollowUp,
            "watched a command that was cut off, and has no follow-up agent",
        )
    })
}

pub(super) const WORK_NOT_SAVED: &str =
    "is paused in its workspace, but its snapshot failed";

/// An agent that a restart paused, with its snapshot already taken.
fn judge_paused(
    context: &Context<'_>,
    agent: &RestartAgentFactsWire,
) -> Result<Answer, Fact> {
    let agreed = known(agent.continue_agreed, Fact::ContinueAgreed)?;
    if agent.finishing()? {
        return Ok(finishing());
    }
    if !known(agent.work_saved, Fact::WorkSaved)? {
        return Ok(hold(Reason::WorkNotSaved, WORK_NOT_SAVED));
    }
    Ok(working(agreed || context.continue_after_unplanned))
}

/// An agent that the restart cut off while its turn was running.
fn judge_cut_off(
    context: &Context<'_>,
    agent: &RestartAgentFactsWire,
) -> Result<Answer, Fact> {
    if !known(agent.own_workspace, Fact::OwnWorkspace)? {
        return Ok(NeedsUser.because(
            Reason::NoWorkspace,
            "was working without a workspace to keep",
        ));
    }
    Ok(if agent.finishing()? {
        finishing()
    } else {
        working(context.continue_after_unplanned)
    })
}

fn judge_waiting(agent: &RestartAgentFactsWire) -> Result<Answer, Fact> {
    Ok(if known(agent.start_saved, Fact::StartSaved)? {
        Start.because(Reason::NotStarted, "had not started work")
    } else {
        NeedsUser.because(
            Reason::NoSavedStart,
            "was launched before SASE saved how to start it again",
        )
    })
}

fn working(continues: bool) -> Answer {
    if continues {
        Continue.because(Reason::Working, "was working")
    } else {
        hold(Reason::Working, "was cut off while working")
    }
}

fn finishing() -> Answer {
    hold(
        Reason::Finishing,
        "was cut off while finishing, so a commit may be half done",
    )
}
