//! Every run of one task with its state, from the store and the host.

use super::evidence::fix_landed;
use super::task::parse_time;
use super::wire::{
    StandingLogOpenRunWire, StandingLogPhaseWire as Phase,
    StandingLogRunStateWire as State,
};
use crate::axe_chop::StandingVerdictWire;
use crate::bead::standing::{BeadRunVerdictWire, ITEM, MISSED_ITEMS, VERDICT};
use crate::bead::wire::{BeadResolutionWire, IssueWire, StatusWire};
use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use std::collections::HashMap;

pub(super) struct Run<'a> {
    pub bead: &'a IssueWire,
    pub state: State,
    pub started: DateTime<Utc>,
    pub ended: Option<DateTime<Utc>>,
    /// Its bead belongs to a review plugin.
    pub reviewed: bool,
    /// As the scheduler names them. The project's key stands in for the item
    /// of a job that names none.
    pub items: Vec<String>,
    pub missed_items: Vec<String>,
    pub attempt: Option<usize>,
}

impl Run<'_> {
    /// Newest first: compare these in reverse. Pages are cut by it, so it must
    /// not depend on anything that can still change.
    pub(super) fn order(&self) -> (DateTime<Utc>, &str) {
        (self.started, &self.bead.id)
    }

    pub(super) fn verdict(&self) -> Option<StandingVerdictWire> {
        match self.state {
            State::Fixed => Some(StandingVerdictWire::Fixed),
            State::Missed => Some(StandingVerdictWire::Missed),
            State::Interrupted => Some(StandingVerdictWire::Interrupted),
            State::AlreadyTrue => Some(StandingVerdictWire::AlreadyTrue),
            _ => None,
        }
    }

    /// Whether `agent`, a full session name, is the one that the bead is
    /// assigned to.
    pub(super) fn is_owner(&self, agent: &str) -> bool {
        is_assignee(self.bead, agent)
    }
}

fn is_assignee(bead: &IssueWire, agent: &str) -> bool {
    let owner = bead.assignee.as_str();
    !owner.is_empty()
        && agent
            .strip_suffix(owner)
            .is_some_and(|rest| rest.is_empty() || rest.ends_with('.'))
}

/// Read `beads`, all runs of one task, into newest-first order.
pub(super) fn read_runs<'a>(
    beads: &'a [IssueWire],
    project_key: &str,
    host: Option<&StandingLogOpenRunWire>,
    resumed_at: Option<DateTime<Utc>>,
    zone: Tz,
) -> Vec<Run<'a>> {
    let mut runs: Vec<_> = beads
        .iter()
        .map(|bead| {
            let host = host.filter(|host| host.run_id == bead.id);
            read_run(bead, project_key, host, zone)
        })
        .collect();
    runs.sort_by(|a, b| b.order().cmp(&a.order()));
    // SASE still owes a verdict on the newest reviewed run, and starts no other
    // run before it. A resume goes on without it.
    if let Some(newest) = runs.iter_mut().find(|r| r.state != State::Requested)
    {
        if newest.reviewed
            && newest.state == State::Unjudged
            && resumed_at.is_none_or(|at| newest.ended >= Some(at))
        {
            newest.state = State::Checking;
        }
    }
    count_attempts(&mut runs);
    runs
}

fn read_run<'a>(
    bead: &'a IssueWire,
    project_key: &str,
    host: Option<&StandingLogOpenRunWire>,
    zone: Tz,
) -> Run<'a> {
    let reviewed = !bead.is_run_task();
    let field = |key: &str| {
        bead.task_type_fields
            .get(key)
            .map(|text| unique_lines(text.lines()))
            .unwrap_or_default()
    };
    let (mut items, mut missed_items) = if reviewed {
        (Vec::new(), Vec::new())
    } else {
        (field(ITEM), field(MISSED_ITEMS))
    };
    let mut verdict = bead
        .task_type_fields
        .get(VERDICT)
        .filter(|_| !reviewed)
        .and_then(|name| BeadRunVerdictWire::from_name(name));
    if let Some(stored) = bead.reviewed_verdict() {
        verdict = Some(stored.verdict);
        items = stored.items;
        missed_items = stored.missed_items;
    }
    if items.is_empty() {
        if let Some(host) = host {
            items = unique_lines(host.items.iter().map(String::as_str));
        }
    }
    if items.is_empty() && (!reviewed || verdict.is_some()) {
        items.push(project_key.to_string());
    }
    let ended = bead
        .closed_at
        .as_deref()
        .filter(|_| bead.status == StatusWire::Closed)
        .and_then(|at| parse_time(at, zone));
    Run {
        bead,
        state: match &bead.status {
            StatusWire::Closed => closed_state(bead, verdict),
            _ => open_state(bead, reviewed, host),
        },
        // One unreadable time must not hide the whole log.
        started: parse_time(&bead.created_at, zone)
            .or(ended)
            .unwrap_or(DateTime::UNIX_EPOCH),
        ended,
        reviewed,
        items,
        missed_items,
        attempt: None,
    }
}

fn unique_lines<'a>(lines: impl Iterator<Item = &'a str>) -> Vec<String> {
    let mut unique: Vec<String> = Vec::new();
    for line in lines.filter(|line| !line.trim().is_empty()) {
        if !unique.iter().any(|known| known == line) {
            unique.push(line.to_string());
        }
    }
    unique
}

fn closed_state(
    bead: &IssueWire,
    verdict: Option<BeadRunVerdictWire>,
) -> State {
    match verdict {
        Some(BeadRunVerdictWire::Fixed) => State::Fixed,
        Some(BeadRunVerdictWire::Missed) => State::Missed,
        Some(BeadRunVerdictWire::Interrupted) => State::Interrupted,
        Some(BeadRunVerdictWire::AlreadyTrue) => State::AlreadyTrue,
        None => match bead.resolution {
            Some(
                BeadResolutionWire::Canceled | BeadResolutionWire::Superseded,
            ) => State::Canceled,
            _ => State::Unjudged,
        },
    }
}

fn open_state(
    bead: &IssueWire,
    reviewed: bool,
    host: Option<&StandingLogOpenRunWire>,
) -> State {
    if bead.status == StatusWire::Ready {
        return State::Requested;
    }
    match host.and_then(|host| host.phase) {
        Some(Phase::Waiting) => return State::Waiting,
        Some(Phase::Running) => return State::Running,
        Some(Phase::Checking) => return State::Checking,
        Some(Phase::InReview) => return State::InReview,
        None => {}
    }
    if !reviewed {
        // Only the host can tell whether its agents started or ended.
        return State::Running;
    }
    if bead.status != StatusWire::InProgress {
        return State::Waiting;
    }
    let mut ended = bead.contributions.iter().map(|ended| &ended.agent);
    let owner_ended = ended.any(|agent| is_assignee(bead, agent))
        && host.is_none_or(|host| host.agents.is_empty());
    if owner_ended {
        State::InReview
    } else {
        State::Running
    }
}

/// Number the tries on each item since it was last gone.
fn count_attempts(newest_first: &mut [Run<'_>]) {
    let mut tries: HashMap<String, usize> = HashMap::new();
    for run in newest_first.iter_mut().rev() {
        match run.state {
            State::Requested | State::Canceled => continue,
            State::AlreadyTrue => {
                for item in &run.items {
                    tries.remove(item);
                }
                continue;
            }
            _ => {}
        }
        let mut attempt = 1;
        for item in &run.items {
            let count = tries.entry(item.clone()).or_default();
            *count += 1;
            attempt = attempt.max(*count);
        }
        run.attempt = Some(attempt);
        let landed = fix_landed(run);
        for item in &run.items {
            let partly = run.state == State::Missed
                && !run.missed_items.is_empty()
                && !run.missed_items.contains(item);
            if run.state == State::Fixed || partly || landed {
                tries.remove(item);
            }
        }
    }
}
