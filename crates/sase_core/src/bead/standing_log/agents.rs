//! The agents of one run: those that ended, from the run's bead, and those
//! that still work, from the host.

use super::cause::cause_of_agent;
use super::runs::Run;
use super::task::{parse_time, time_text, Clock};
use super::wire::{
    StandingLogAgentStateWire as AgentState, StandingLogAgentWire,
    StandingLogLiveAgentWire, StandingLogOpenRunWire,
};
use crate::bead::contribution::{
    BeadContributionOutcomeWire as Outcome, BeadContributionWire,
};

pub(super) fn agents_of(
    run: &Run<'_>,
    host: Option<&StandingLogOpenRunWire>,
    clock: &Clock,
) -> Vec<StandingLogAgentWire> {
    let live = host.map(|host| host.agents.as_slice()).unwrap_or_default();
    let mut agents: Vec<_> = run
        .bead
        .contributions
        .iter()
        // An agent that works again has a record from before.
        .filter(|ended| !live.iter().any(|agent| agent.agent == ended.agent))
        .map(|ended| ended_agent(ended, clock))
        .chain(live.iter().map(|agent| live_agent(agent, clock)))
        .collect();
    // Those that never started come last.
    agents.sort_by(|a, b| {
        (a.started_at.is_none(), &a.started_at, &a.agent).cmp(&(
            b.started_at.is_none(),
            &b.started_at,
            &b.agent,
        ))
    });
    agents
}

fn ended_agent(
    ended: &BeadContributionWire,
    clock: &Clock,
) -> StandingLogAgentWire {
    let time = |text: &Option<String>| {
        text.as_deref()
            .and_then(|text| parse_time(text, clock.zone))
    };
    let (started, finished) =
        (time(&ended.started_at), time(&ended.finished_at));
    StandingLogAgentWire {
        agent: ended.agent.clone(),
        state: match ended.outcome {
            Outcome::Done => AgentState::Done,
            Outcome::Failed => AgentState::Failed,
            Outcome::Stopped => AgentState::Stopped,
        },
        model: ended.model.clone(),
        started_at: started.map(time_text),
        finished_at: finished.map(time_text),
        seconds: started
            .zip(finished)
            .map(|(from, to)| (to - from).num_seconds().max(0)),
        tries: ended.tries,
        summary: ended.summary.clone(),
        refs: ended.refs.clone(),
        more_refs: ended.more_refs,
        cause: cause_of_agent(ended),
    }
}

fn live_agent(
    agent: &StandingLogLiveAgentWire,
    clock: &Clock,
) -> StandingLogAgentWire {
    let started = agent
        .started_at
        .as_deref()
        .and_then(|text| parse_time(text, clock.zone));
    StandingLogAgentWire {
        agent: agent.agent.clone(),
        state: if started.is_some() {
            AgentState::Working
        } else {
            AgentState::Queued
        },
        model: agent.model.clone(),
        started_at: started.map(time_text),
        finished_at: None,
        seconds: started.map(|from| (clock.now - from).num_seconds().max(0)),
        tries: 1,
        summary: None,
        refs: Vec::new(),
        more_refs: 0,
        cause: None,
    }
}
