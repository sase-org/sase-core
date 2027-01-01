//! Why a run was not fixed, from how its agents ended.

use super::evidence::{fix_landed, NO_AGENT_STARTED};
use super::runs::Run;
use super::wire::{
    StandingLogAgentStateWire as AgentState, StandingLogAgentWire,
    StandingLogCauseWire, StandingLogRunStateWire as State,
};
use crate::bead::contribution::{
    BeadContributionOutcomeWire as Outcome, BeadContributionWire,
};
use crate::bead::wire::BeadResolutionWire;

pub(super) const CRASHED_BEFORE_REPLY: &str = "crashed_before_reply";
pub(super) const CHECK_STILL_FAILED: &str = "check_still_failed";
const FIX_LANDED: &str = "fix_landed";
const NO_AGENT: &str = "no_agent";
const FAILED_BEFORE_REPLY: &str = "failed_before_reply";
const FAILED: &str = "failed";
const VANISHED: &str = "vanished";
const STOPPED: &str = "stopped";
const NEVER_STARTED: &str = "never_started";
const CANCELED: &str = "canceled";

/// With several agents, the first of these says the most about the run.
const MOST_TELLING: [&str; 6] = [
    CRASHED_BEFORE_REPLY,
    FAILED_BEFORE_REPLY,
    FAILED,
    VANISHED,
    STOPPED,
    NEVER_STARTED,
];

fn cause(kind: &str, detail: Option<&str>) -> StandingLogCauseWire {
    let text = match kind {
        CRASHED_BEFORE_REPLY => "SASE crashed before the agent replied".into(),
        FAILED_BEFORE_REPLY => "The agent failed before it replied".into(),
        NEVER_STARTED => "Dismissed while still in the queue".into(),
        STOPPED => "Stopped by a person".into(),
        VANISHED => "The agent vanished".into(),
        FAILED => match detail {
            Some(detail) => format!("The agent failed: {detail}"),
            None => "The agent failed".into(),
        },
        CHECK_STILL_FAILED => {
            "The agent said done, but the check still failed".into()
        }
        FIX_LANDED => {
            "The fix landed, but its agent was dismissed before the check"
                .into()
        }
        NO_AGENT => "No agent started".into(),
        CANCELED => detail.unwrap_or("Canceled").to_string(),
        // A kind from a later version.
        _ => detail
            .map_or_else(|| kind.replace('_', " "), |text| text.to_string()),
    };
    StandingLogCauseWire {
        kind: kind.to_string(),
        text,
        detail: detail.map(str::to_string),
    }
}

/// Why one agent did not end as done. Older records have no cause.
pub(super) fn cause_of_agent(
    ended: &BeadContributionWire,
) -> Option<StandingLogCauseWire> {
    if let Some(saved) = &ended.cause {
        return Some(cause(&saved.kind, saved.text.as_deref()));
    }
    match ended.outcome {
        Outcome::Done => None,
        Outcome::Failed => Some(cause(FAILED, None)),
        Outcome::Stopped if ended.started_at.is_none() => {
            Some(cause(NEVER_STARTED, None))
        }
        Outcome::Stopped => Some(cause(STOPPED, None)),
    }
}

pub(super) fn cause_of_run(
    run: &Run<'_>,
    agents: &[StandingLogAgentWire],
) -> Option<StandingLogCauseWire> {
    let bead = run.bead;
    match run.state {
        State::Canceled => {
            let why = bead.close_reason.as_deref().unwrap_or_default();
            let line = why.lines().map(str::trim).find(|line| !line.is_empty());
            return Some(cause(CANCELED, line));
        }
        State::Missed | State::Interrupted => {}
        _ => return None,
    }
    if run.state == State::Interrupted {
        if fix_landed(run) {
            return Some(cause(FIX_LANDED, None));
        }
        let summary = bead.return_record.as_ref().map(|r| r.summary.as_str());
        if let Some(why) =
            summary.and_then(|text| text.strip_prefix(NO_AGENT_STARTED))
        {
            let why = why.trim_start_matches(':').trim();
            return Some(cause(NO_AGENT, (!why.is_empty()).then_some(why)));
        }
    }
    // A reviewed run has one worker. Agents that only followed don't matter.
    let owner = agents
        .iter()
        .filter(|agent| run.reviewed && run.is_owner(&agent.agent))
        .collect::<Vec<_>>();
    let workers = if owner.is_empty() {
        agents.iter().collect()
    } else {
        owner
    };
    let rank = |kind: &str| {
        MOST_TELLING
            .iter()
            .position(|known| *known == kind)
            .unwrap_or(MOST_TELLING.len())
    };
    if let Some(worst) = workers
        .iter()
        .filter(|agent| agent.state != AgentState::Done)
        .filter_map(|agent| agent.cause.as_ref())
        .min_by_key(|cause| rank(&cause.kind))
    {
        return Some(worst.clone());
    }
    let said_done = if workers.is_empty() {
        // The plugin closes such a bead as done only when its agent said so.
        run.reviewed && bead.resolution == Some(BeadResolutionWire::Done)
    } else {
        workers.iter().all(|agent| agent.state == AgentState::Done)
    };
    (run.state == State::Missed && said_done)
        .then(|| cause(CHECK_STILL_FAILED, None))
}
