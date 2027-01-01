//! One standing task as the log needs it: its runs, and what else happened.

use super::agents::agents_of;
use super::cause::cause_of_run;
use super::evidence::items_of;
use super::pauses::{pause_events, PauseChange, PauseEvent};
use super::runs::{read_runs, Run};
use super::wire::{
    StandingLogDetailWire, StandingLogEntryWire, StandingLogOpenRunWire,
    StandingLogRunStateWire as State, StandingLogRunWire,
    StandingLogSourceWire,
};
use crate::axe_chop::{StandingReplay, StandingVerdictWire};
use crate::bead::read::show_issue;
use crate::bead::standing::bead_runs;
use crate::bead::wire::{BeadError, IssueWire};
use chrono::{
    DateTime, Datelike, NaiveDate, NaiveDateTime, SecondsFormat, TimeZone, Utc,
};
use chrono_tz::Tz;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

/// The request's time and zone, and what they mean for the days.
pub(super) struct Clock {
    pub now: DateTime<Utc>,
    pub zone: Tz,
    /// A page must not change with the clock, so it leaves out a lot.
    pub is_page: bool,
}

impl Clock {
    pub(super) fn day(&self, at: DateTime<Utc>) -> NaiveDate {
        at.with_timezone(&self.zone).date_naive()
    }

    /// How many calendar days ago `at` was. Days, not hours, so a day of 23 or
    /// 25 hours counts as one. A clock that runs ahead counts as today.
    pub(super) fn days_ago(&self, at: DateTime<Utc>) -> i64 {
        (self.day(self.now) - self.day(at)).num_days().max(0)
    }
}

/// Read a time of the store. One without an offset is local.
pub(super) fn parse_time(text: &str, zone: Tz) -> Option<DateTime<Utc>> {
    if let Ok(at) = DateTime::parse_from_rfc3339(text) {
        return Some(at.to_utc());
    }
    let local = ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"]
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(text, format).ok())?;
    zone.from_local_datetime(&local)
        .earliest()
        .map(|at| at.to_utc())
}

pub(super) fn time_text(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

pub(super) fn month_of(day: NaiveDate) -> NaiveDate {
    day.with_day(1).unwrap_or(day)
}

/// What the store says about one task.
pub(super) struct StoredTask {
    pub task: IssueWire,
    beads: Vec<IssueWire>,
    pauses: Vec<PauseEvent>,
}

pub(super) fn load_task(
    source: &StandingLogSourceWire,
    zone: Tz,
) -> Result<StoredTask, BeadError> {
    let beads_dir = Path::new(&source.beads_dir);
    let task = show_issue(beads_dir, &source.task_id)?;
    if !task.is_standing_task() {
        return Err(BeadError::validation(format!(
            "{} is not a standing task",
            task.id
        )));
    }
    let beads = bead_runs(beads_dir, &task.id, usize::MAX)?.runs;
    let pauses = pause_events(beads_dir, &task, zone)?;
    Ok(StoredTask {
        task,
        beads,
        pauses,
    })
}

/// Anything in the log that is not a run.
pub(super) struct Event {
    pub at: DateTime<Utc>,
    pub entry: StandingLogEntryWire,
}

/// The second miss on an item, which set it aside.
#[derive(Clone)]
pub(super) struct SetAside {
    pub until: DateTime<Utc>,
    /// Indexes into [`TaskLog::runs`].
    pub run: usize,
    pub first_miss: Option<usize>,
}

pub(super) struct TaskLog<'a> {
    pub source: &'a StandingLogSourceWire,
    pub task: &'a IssueWire,
    /// Newest first.
    pub runs: Vec<Run<'a>>,
    pub events: Vec<Event>,
    /// What is set aside now, by item. Empty on a page.
    pub set_aside: BTreeMap<String, SetAside>,
    pub clock: &'a Clock,
}

impl<'a> TaskLog<'a> {
    pub(super) fn new(
        source: &'a StandingLogSourceWire,
        stored: &'a StoredTask,
        clock: &'a Clock,
    ) -> Self {
        let resumes = stored
            .pauses
            .iter()
            .filter(|e| matches!(e.change, PauseChange::Resumed { .. }))
            .map(|event| event.at)
            .collect::<Vec<_>>();
        let mut log = Self {
            source,
            task: &stored.task,
            runs: Vec::new(),
            events: Vec::new(),
            set_aside: BTreeMap::new(),
            clock,
        };
        log.runs = read_runs(
            &stored.beads,
            &source.project_key,
            log.host(),
            resumes.last().copied(),
            clock.zone,
        );
        for event in &stored.pauses {
            log.events.push(log.pause_entry(event));
        }
        log.replay_verdicts(&resumes);
        log.events.sort_by_key(|event| std::cmp::Reverse(event.at));
        log
    }

    /// What the host knows about the open run. A page can't use it.
    fn host(&self) -> Option<&'a StandingLogOpenRunWire> {
        self.source
            .open_run
            .as_ref()
            .filter(|_| !self.clock.is_page)
    }

    pub(super) fn host_of(
        &self,
        run: &Run<'_>,
    ) -> Option<&'a StandingLogOpenRunWire> {
        self.host()
            .filter(|host| host.run_id == run.bead.id && run.state.is_open())
    }

    fn pause_entry(&self, event: &PauseEvent) -> Event {
        let (task_id, at) = (self.task.id.clone(), time_text(event.at));
        let entry = match &event.change {
            PauseChange::Paused { reason, automatic } => {
                StandingLogEntryWire::Pause {
                    task_id,
                    at,
                    reason: reason.clone(),
                    automatic: *automatic,
                }
            }
            PauseChange::Resumed { was_paused } => {
                StandingLogEntryWire::Resume {
                    task_id,
                    at,
                    was_paused: *was_paused,
                }
            }
        };
        Event {
            at: event.at,
            entry,
        }
    }

    /// Find out what was set aside, and when, as the scheduler decided it.
    fn replay_verdicts(&mut self, resumes: &[DateTime<Utc>]) {
        let mut judged: Vec<_> = self
            .runs
            .iter()
            .enumerate()
            .filter_map(|(index, run)| {
                Some((run.ended?, run.started, index, run.verdict()?))
            })
            .collect();
        judged.sort_by_key(|(ended, started, ..)| (*ended, *started));
        let mut resumes = resumes.iter().copied().peekable();
        let mut replay = StandingReplay::default();
        let mut first_misses: HashMap<String, usize> = HashMap::new();
        let mut newest: BTreeMap<String, SetAside> = BTreeMap::new();
        for (ended, _, index, verdict) in judged {
            while resumes.next_if(|at| *at <= ended).is_some() {
                replay.resume();
                first_misses.clear();
            }
            let run = &self.runs[index];
            let missed = Some(run.missed_items.as_slice())
                .filter(|items| !items.is_empty());
            let aside = replay.record(ended, verdict, &run.items, missed);
            let until = replay.set_aside_until(ended);
            for item in &run.items {
                let is_miss = verdict == StandingVerdictWire::Missed
                    && missed.is_none_or(|items| items.contains(item));
                if aside.contains(item) {
                    let first_miss = first_misses.remove(item);
                    newest.insert(
                        item.clone(),
                        SetAside {
                            until: until.get(item).copied().unwrap_or(ended),
                            run: index,
                            first_miss,
                        },
                    );
                } else if is_miss {
                    first_misses.insert(item.clone(), index);
                } else if verdict != StandingVerdictWire::Interrupted {
                    first_misses.remove(item);
                }
            }
            if let Some(until) = aside.first().and_then(|item| until.get(item))
            {
                self.events.push(Event {
                    at: ended,
                    entry: StandingLogEntryWire::SetAside {
                        task_id: self.task.id.clone(),
                        at: time_text(ended),
                        run_id: run.bead.id.clone(),
                        items: aside.iter().map(|i| self.show(i)).collect(),
                        until: time_text(*until),
                    },
                });
            }
        }
        for _ in resumes {
            replay.resume();
        }
        if !self.clock.is_page {
            let still = replay.set_aside_until(self.clock.now);
            newest.retain(|item, _| still.contains_key(item));
            self.set_aside = newest;
        }
    }

    /// Show the project by its name where its directory key stands.
    pub(super) fn show(&self, text: &str) -> String {
        let (key, name) = (&self.source.project_key, &self.source.project_name);
        if key.is_empty() || name.is_empty() {
            return text.to_string();
        }
        text.split_inclusive(char::is_whitespace)
            .map(|word| {
                let bare = word.trim_end();
                if bare == key {
                    format!("{name}{}", &word[bare.len()..])
                } else {
                    word.to_string()
                }
            })
            .collect()
    }

    pub(super) fn run_wire(
        &self,
        run: &Run<'_>,
        detail: StandingLogDetailWire,
    ) -> StandingLogRunWire {
        let bead = run.bead;
        let host = self.host_of(run);
        let agents = agents_of(run, host, self.clock);
        let evidence = host.and_then(|host| host.evidence.as_deref());
        let cause = cause_of_run(run, &agents);
        let waits_for = match run.state {
            State::Requested if !bead.creation_reason.is_empty() => {
                vec![bead.creation_reason.clone()]
            }
            State::Waiting => {
                host.map(|host| host.waits_for.clone()).unwrap_or_default()
            }
            State::Checking => host
                .and_then(|host| host.question.clone())
                .into_iter()
                .collect(),
            _ => Vec::new(),
        };
        let record = bead.return_record.as_ref();
        StandingLogRunWire {
            run_id: bead.id.clone(),
            task_id: self.task.id.clone(),
            title: self.show(&bead.title),
            state: run.state,
            detail,
            started_at: time_text(run.started),
            ended_at: run.ended.map(time_text),
            items: items_of(run, evidence, |item| self.show(item)),
            agents_finished_only: matches!(
                run.items.as_slice(),
                [item] if *item == self.source.project_key
            ),
            attempt: run.attempt,
            reviewed: run.reviewed,
            summary: record.map(|record| record.summary.clone()),
            evidence: record
                .map(|record| record.evidence.clone())
                .unwrap_or_default(),
            agents,
            cause,
            waits_for,
        }
    }
}
