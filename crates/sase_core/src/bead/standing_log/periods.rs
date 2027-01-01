//! The log itself: what is open, what is unsolved, and the rest by recency.

use super::evidence::fix_landed;
use super::runs::Run;
use super::task::{month_of, Clock, Event, TaskLog};
use super::wire::{
    StandingLogCountsWire, StandingLogDetailWire as Detail,
    StandingLogEntryWire, StandingLogModeWire as Mode,
    StandingLogPeriodKindWire as Kind, StandingLogPeriodWire,
    StandingLogRunStateWire as State, StandingLogRunWire,
};
use chrono::{DateTime, Months, NaiveDate, TimeDelta, Utc};
use std::collections::HashSet;

/// The newest runs get the full detail at any age, so that the log of a
/// quarterly job isn't empty.
const ALWAYS_FULL: usize = 3;
const YESTERDAY: i64 = 1;
/// The five days before yesterday.
const THIS_WEEK: i64 = 6;

pub(super) struct Sections {
    pub now: Vec<StandingLogRunWire>,
    pub unsolved: Vec<StandingLogRunWire>,
    pub periods: Vec<StandingLogPeriodWire>,
    pub cursor: Option<String>,
}

/// A run with the task it belongs to.
#[derive(Clone, Copy)]
struct Row<'a> {
    log: &'a TaskLog<'a>,
    run: &'a Run<'a>,
    /// Among the newest ended runs of a log of one task.
    is_newest: bool,
}

impl Row<'_> {
    fn wire(&self, detail: Detail) -> StandingLogRunWire {
        self.log.run_wire(self.run, detail)
    }

    fn id(&self) -> &str {
        &self.run.bead.id
    }
}

/// What a page shows: `limit` runs older than `before`.
pub(super) struct Page<'a> {
    pub mode: Mode,
    pub limit: usize,
    pub before: Option<&'a Run<'a>>,
}

pub(super) fn sections(
    logs: &[TaskLog<'_>],
    page: &Page<'_>,
    clock: &Clock,
) -> Sections {
    let first_page = page.before.is_none();
    let all = page.mode == Mode::All;
    let (mut open, mut ended) = (Vec::new(), Vec::new());
    for log in logs {
        let mut rank = 0;
        for run in &log.runs {
            let is_open = run.state.is_open();
            let is_newest = !all && !is_open && rank < ALWAYS_FULL;
            let row = Row {
                log,
                run,
                is_newest,
            };
            if is_open {
                open.push(row);
            } else {
                rank += 1;
                ended.push(row);
            }
        }
    }
    let newest_first =
        |a: &Row<'_>, b: &Row<'_>| b.run.order().cmp(&a.run.order());
    // Stable, so requests keep their order.
    open.sort_by(|a, b| {
        let waits = |row: &Row<'_>| row.run.state == State::Requested;
        waits(b).cmp(&waits(a)).then_with(|| newest_first(a, b))
    });
    ended.sort_by(newest_first);
    if let Some(before) = page.before {
        ended.retain(|row| row.run.order() < before.order());
    }

    let is_recent = |row: &Row<'_>| {
        page.mode != Mode::Page && clock.days_ago(row.run.started) <= YESTERDAY
    };
    let is_full = |row: &Row<'_>| {
        page.mode == Mode::Page || row.is_newest || is_recent(row)
    };
    let pinned: HashSet<&str> = if first_page && page.mode != Mode::Page {
        let unsolved = logs.iter().flat_map(unsolved_runs);
        let folds: HashSet<&str> = ended
            .iter()
            .filter(|row| !is_full(row))
            .map(|row| row.id())
            .collect();
        unsolved.filter(|id| folds.contains(id)).collect()
    } else {
        HashSet::new()
    };
    let can_list = |row: &Row<'_>| match page.mode {
        Mode::All => is_recent(row),
        Mode::Page => true,
        _ => {
            !first_page
                || is_full(row)
                || clock.days_ago(row.run.started) <= THIS_WEEK
        }
    };
    // What can be listed comes before what can't, so these have no gap.
    let listed: HashSet<&str> = ended
        .iter()
        .filter(|row| !pinned.contains(row.id()) && can_list(row))
        .take(page.limit)
        .map(|row| row.id())
        .collect();
    let first_hidden = ended
        .iter()
        .position(|row| {
            !listed.contains(row.id()) && !pinned.contains(row.id())
        })
        .filter(|_| !all);
    let last_shown = first_hidden
        .and_then(|index| ended.get(index.checked_sub(1)?))
        .map(|row| row.run);

    let mut periods = Periods {
        clock,
        mode: page.mode,
        listed: Vec::new(),
    };
    for row in &ended {
        let at = row.run.started;
        if all && !is_recent(row) {
            continue;
        }
        let is_listed = listed.contains(row.id());
        let period = periods.at(at, is_listed);
        period.counts.add_run(row.run.state);
        if is_listed {
            let detail = if is_full(row) {
                Detail::Full
            } else {
                Detail::Line
            };
            let entry = StandingLogEntryWire::Run(Box::new(row.wire(detail)));
            period.entries.push((at, entry));
        } else if !pinned.contains(row.id()) {
            period.left_out += 1;
        }
    }
    // A page has the events between its first run and its last one.
    let newest = page.before.map(|run| run.started);
    let oldest = last_shown.map(|run| run.started);
    for Event { at, entry } in logs.iter().flat_map(|log| &log.events) {
        if newest.is_some_and(|newest| *at >= newest)
            || (all && clock.days_ago(*at) > YESTERDAY)
        {
            continue;
        }
        let is_listed = oldest.is_none_or(|oldest| *at >= oldest);
        let period = periods.at(*at, is_listed);
        period.counts.add_event(entry);
        if is_listed {
            period.entries.push((*at, entry.clone()));
        }
    }

    Sections {
        now: open
            .iter()
            .filter(|_| first_page)
            .map(|row| row.wire(Detail::Full))
            .collect(),
        unsolved: ended
            .iter()
            .filter(|row| pinned.contains(row.id()))
            .map(|row| row.wire(Detail::Full))
            .collect(),
        periods: periods.finish(),
        cursor: last_shown.map(|run| run.bead.id.clone()),
    }
}

/// The newest run on each item that the last check still finds, if it failed.
/// An item that a later run works on or fixed has a newer story.
fn unsolved_runs<'a>(log: &'a TaskLog<'a>) -> Vec<&'a str> {
    let mut found: HashSet<&str> =
        log.found_items().iter().map(String::as_str).collect();
    let mut unsolved = Vec::new();
    for run in &log.runs {
        if found.is_empty() {
            break;
        }
        if matches!(run.state, State::Requested | State::Canceled) {
            continue;
        }
        let mut is_left = false;
        for item in &run.items {
            let fixed = !run.missed_items.is_empty()
                && !run.missed_items.contains(item);
            is_left |= found.remove(item.as_str()) && !fixed;
        }
        let failed = run.state == State::Missed
            || (run.state == State::Interrupted && !fix_landed(run));
        if is_left && failed {
            unsolved.push(run.bead.id.as_str());
        }
    }
    unsolved
}

pub(super) fn count_runs<'a>(
    runs: impl Iterator<Item = &'a Run<'a>>,
) -> StandingLogCountsWire {
    let mut counts = StandingLogCountsWire::default();
    for run in runs {
        counts.add_run(run.state);
    }
    counts
}

impl StandingLogCountsWire {
    fn add_run(&mut self, state: State) {
        self.runs += 1;
        match state {
            State::Fixed => self.fixed += 1,
            State::Missed => self.missed += 1,
            State::Interrupted => self.interrupted += 1,
            State::AlreadyTrue => self.already_true += 1,
            State::Canceled => self.canceled += 1,
            // Only ended runs are counted.
            _ => self.unjudged += 1,
        }
    }
}

struct Period {
    /// Newest first: the kinds in the order of the log, and months by date.
    from: Option<NaiveDate>,
    to: Option<NaiveDate>,
    kind: Kind,
    counts: StandingLogCountsWire,
    entries: Vec<(DateTime<Utc>, StandingLogEntryWire)>,
    left_out: usize,
}

struct Periods<'a> {
    clock: &'a Clock,
    mode: Mode,
    listed: Vec<Period>,
}

impl Periods<'_> {
    /// The period that `at` belongs to. A saved page has no days: what it
    /// lists is `newest`, and the rest is in months.
    fn at(&mut self, at: DateTime<Utc>, is_listed: bool) -> &mut Period {
        let (kind, from, to) = self.bounds(at, is_listed);
        let index = self
            .listed
            .iter()
            .position(|period| period.kind == kind && period.from == from)
            .unwrap_or_else(|| {
                self.listed.push(Period {
                    from,
                    to,
                    kind,
                    counts: StandingLogCountsWire::default(),
                    entries: Vec::new(),
                    left_out: 0,
                });
                self.listed.len() - 1
            });
        &mut self.listed[index]
    }

    fn bounds(
        &self,
        at: DateTime<Utc>,
        is_listed: bool,
    ) -> (Kind, Option<NaiveDate>, Option<NaiveDate>) {
        let is_page = self.mode == Mode::Page;
        if is_page && is_listed {
            return (Kind::Newest, None, None);
        }
        let today = self.clock.day(self.clock.now);
        let ago = |days: i64| Some(today - TimeDelta::days(days));
        let days_ago = self.clock.days_ago(at);
        if !is_page {
            match days_ago {
                0 => return (Kind::Today, ago(0), ago(0)),
                YESTERDAY => return (Kind::Yesterday, ago(1), ago(1)),
                2..=THIS_WEEK => {
                    return (Kind::EarlierThisWeek, ago(THIS_WEEK), ago(2))
                }
                _ => {}
            }
        }
        let from = month_of(self.clock.day(at));
        let end = from
            .checked_add_months(Months::new(1))
            .map_or(from, |next| next - TimeDelta::days(1));
        // The days of this month that an earlier period covers don't count.
        let to = match ago(THIS_WEEK + 1) {
            Some(last) if !is_page => end.min(last),
            _ => end,
        };
        (Kind::Month, Some(from), Some(to))
    }

    fn finish(mut self) -> Vec<StandingLogPeriodWire> {
        self.listed.sort_by_key(|period| {
            let newest = period.kind == Kind::Newest;
            std::cmp::Reverse((newest, period.from))
        });
        self.listed
            .into_iter()
            .map(|mut period| {
                // Stable, so what ended first in a second stays last.
                period.entries.sort_by_key(|(at, _)| std::cmp::Reverse(*at));
                StandingLogPeriodWire {
                    kind: period.kind,
                    from: period.from.map(|day| day.to_string()),
                    to: period.to.map(|day| day.to_string()),
                    counts: period.counts,
                    entries: period
                        .entries
                        .into_iter()
                        .map(|(_, entry)| entry)
                        .collect(),
                    left_out: period.left_out,
                }
            })
            .collect()
    }
}

/// How many of `logs` have nothing in `sections`.
pub(super) fn quiet_tasks(logs: &[TaskLog<'_>], sections: &Sections) -> usize {
    let runs = sections.now.iter().chain(&sections.unsolved);
    let entries = sections.periods.iter().flat_map(|p| &p.entries);
    let seen: HashSet<&str> = runs
        .map(|run| run.task_id.as_str())
        .chain(entries.map(StandingLogEntryWire::task_id))
        .collect();
    logs.iter()
        .filter(|log| !seen.contains(log.task.id.as_str()))
        .count()
}

impl StandingLogEntryWire {
    pub fn task_id(&self) -> &str {
        match self {
            Self::Run(run) => &run.task_id,
            Self::Pause { task_id, .. }
            | Self::Resume { task_id, .. }
            | Self::SetAside { task_id, .. } => task_id,
        }
    }
}
