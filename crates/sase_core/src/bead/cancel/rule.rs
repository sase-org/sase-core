//! Decide which agent turns a person's cancel stops.

use std::collections::{BTreeMap, BTreeSet};

use super::facts::lineage;
use super::wire::{
    BeadCancelAgentWire, BeadCancelBeadWire, BeadCancelCloseWire,
    BeadCancelLeaveReasonWire as Reason, BeadCancelRequestWire,
    BeadCancelVerdictKindWire as Verdict, BeadCancelVerdictWire,
};
use crate::agent_hijack::turn_is_finishing;
use crate::bead::events::BeadEventOriginWire;
use crate::bead::wire::BeadResolutionWire;

/// Return one verdict per agent, in request order.
///
/// A cancel covers an agent when the agent's bead, or an ancestor of it, is
/// closed as `canceled` by a person, the close does not keep the agents, and
/// the agent's launch did not already know about it. Beads are compared by
/// ID and closes by event ID, never by name or clock.
pub fn bead_cancel_verdicts(
    request: &BeadCancelRequestWire,
) -> Vec<BeadCancelVerdictWire> {
    let beads: BTreeMap<String, BeadCancelBeadWire> = request
        .beads
        .iter()
        .map(|bead| (bead.issue_id.clone(), bead.clone()))
        .collect();
    let clan_beads = clan_beads(&request.agents);
    request
        .agents
        .iter()
        .map(|agent| {
            let bead_id = agent_bead(agent, &clan_beads);
            let chain = bead_id
                .map(|bead_id| lineage(&beads, bead_id))
                .unwrap_or_default();
            judge(agent, bead_id, &chain)
        })
        .collect()
}

fn judge(
    agent: &BeadCancelAgentWire,
    bead_id: Option<&str>,
    chain: &[&BeadCancelBeadWire],
) -> BeadCancelVerdictWire {
    // The launch recorded the outermost close it could see, and every bead
    // below that one was closed by then too.
    let first_new = clean(&agent.launch_bead_close_event)
        .and_then(|known| {
            chain.iter().position(|bead| {
                bead.close
                    .as_ref()
                    .is_some_and(|close| close.event_id == known)
            })
        })
        .map_or(0, |known| known + 1);

    let mut exemption: Option<(Reason, &BeadCancelBeadWire)> = None;
    for (depth, bead) in chain.iter().enumerate() {
        let Some(close) = bead.close.as_ref().filter(|close| is_cancel(close))
        else {
            continue;
        };
        let reason = if !by_person(close) {
            Reason::NotCanceledByPerson
        } else if close.keep_agents {
            Reason::KeepAgents
        } else if depth < first_new {
            Reason::LaunchedAfterCancel
        } else {
            let (verdict, reason) = covered(agent);
            return answer(agent, verdict, reason, bead_id, Some(bead));
        };
        // A person's cancel explains more than another writer's does.
        if exemption.is_none_or(|(kept, _)| kept == Reason::NotCanceledByPerson)
        {
            exemption = Some((reason, bead));
        }
    }
    match exemption {
        Some((reason, bead)) => answer(
            agent,
            Verdict::LeaveAlone,
            Some(reason),
            bead_id,
            Some(bead),
        ),
        None => answer(agent, Verdict::NotCovered, None, bead_id, None),
    }
}

/// The verdict for a turn that a person's cancel covers.
fn covered(agent: &BeadCancelAgentWire) -> (Verdict, Option<Reason>) {
    if agent.hijacked {
        (Verdict::LeaveAlone, Some(Reason::Hijacked))
    } else if agent.settled {
        (Verdict::LeaveAlone, Some(Reason::Settled))
    } else if turn_is_finishing(
        agent.turn_phase.as_deref(),
        agent.finalizer_phase.as_deref(),
    ) {
        (Verdict::LetFinish, None)
    } else {
        (Verdict::Stop, None)
    }
}

fn answer(
    agent: &BeadCancelAgentWire,
    verdict: Verdict,
    reason: Option<Reason>,
    bead_id: Option<&str>,
    canceled: Option<&BeadCancelBeadWire>,
) -> BeadCancelVerdictWire {
    BeadCancelVerdictWire {
        key: agent.key.clone(),
        verdict,
        reason,
        bead_id: bead_id.map(str::to_string),
        canceled_bead_id: canceled.map(|bead| bead.issue_id.clone()),
        close_event_id: canceled
            .and_then(|bead| bead.close.as_ref())
            .map(|close| close.event_id.clone()),
    }
}

fn is_cancel(close: &BeadCancelCloseWire) -> bool {
    close.resolution == Some(BeadResolutionWire::Canceled)
}

fn by_person(close: &BeadCancelCloseWire) -> bool {
    matches!(
        close.origin,
        Some(BeadEventOriginWire::Human | BeadEventOriginWire::Bridge)
    )
}

type ClanKey<'a> = (&'a str, &'a str);

/// The bead a turn works for.
///
/// Turns launched before launch beads were recorded fall back to their
/// assigned bead, then to the bead of their clan.
fn agent_bead<'a>(
    agent: &'a BeadCancelAgentWire,
    clan_beads: &BTreeMap<ClanKey<'a>, &'a str>,
) -> Option<&'a str> {
    clean(&agent.launch_bead_id)
        .or_else(|| clean(&agent.bead_id))
        .or_else(|| clan_beads.get(&clan_key(agent)?).copied())
}

/// The bead each older clan generation was launched for.
///
/// Members launched together all record a launch bead or none do. So a member
/// that has one vouches for nobody: the turn beside it that lacks one was
/// launched for something else. An epic's members each hold their own phase
/// bead, so the epic names the clan. A clan whose members disagree belongs to
/// no single bead.
fn clan_beads(agents: &[BeadCancelAgentWire]) -> BTreeMap<ClanKey<'_>, &str> {
    let mut named: BTreeMap<ClanKey<'_>, BTreeSet<&str>> = BTreeMap::new();
    for agent in agents {
        if clean(&agent.launch_bead_id).is_some() {
            continue;
        }
        let Some(assigned) = clean(&agent.bead_id) else {
            continue;
        };
        if let Some(key) = clan_key(agent) {
            named
                .entry(key)
                .or_default()
                .insert(clean(&agent.epic_bead_id).unwrap_or(assigned));
        }
    }
    named
        .into_iter()
        .filter(|(_, beads)| beads.len() == 1)
        .filter_map(|(key, beads)| Some((key, beads.into_iter().next()?)))
        .collect()
}

/// A clan name is reused, so it means nothing without its generation.
fn clan_key(agent: &BeadCancelAgentWire) -> Option<ClanKey<'_>> {
    Some((
        clean(&agent.agent_clan)?,
        clean(&agent.agent_clan_generation)?,
    ))
}

fn clean(value: &Option<String>) -> Option<&str> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
}
