//! The state of one standing task, and what it needs from a person.

use super::cause::{cause_of_run, CHECK_STILL_FAILED, CRASHED_BEFORE_REPLY};
use super::periods::count_runs;
use super::runs::Run;
use super::task::{parse_time, time_text, TaskLog};
use super::wire::{
    StandingLogAnswerWire as Answer, StandingLogCheckWire,
    StandingLogCheckedWire, StandingLogEntryWire,
    StandingLogNeedKindWire as NeedKind, StandingLogNeedWire,
    StandingLogResultWire, StandingLogRunStateWire as RunState,
    StandingLogSetAsideWire, StandingLogStateWire as State,
    StandingLogTaskWire, StandingLogTodayWire, STANDING_LOG_RESULTS,
};
use crate::bead::standing::{PAUSED_AT, PAUSED_REASON, STANDING_REF_PREFIX};
use crate::bead::wire::StatusWire;

const NO_VERDICT_YET: &str = "Its agents are done, and the verdict is not in";
const NO_AGENT_YET: &str = "No agent has started yet";

impl TaskLog<'_> {
    fn last_check(&self) -> Option<&StandingLogCheckWire> {
        self.source
            .last_check
            .as_ref()
            .filter(|_| !self.clock.is_page)
    }

    /// The items that the last check still finds.
    pub(super) fn found_items(&self) -> &[String] {
        match self.last_check() {
            Some(check) if check.answer == Answer::False => &check.items,
            _ => &[],
        }
    }

    fn open_run(&self) -> Option<&Run<'_>> {
        self.runs
            .iter()
            .find(|run| run.state.is_open() && run.state != RunState::Requested)
    }

    fn state(&self) -> State {
        let found = self.found_items();
        let answer = self.last_check().map(|check| check.answer);
        if self.task.status == StatusWire::Closed {
            return State::Closed;
        }
        if self.task.is_standing_paused() {
            return State::Paused;
        }
        if answer == Some(Answer::Error) {
            return State::Error;
        }
        match self.open_run().map(|run| run.state) {
            Some(RunState::InReview) => return State::InReview,
            Some(RunState::Checking) => return State::Checking,
            Some(RunState::Waiting) => return State::Waiting,
            Some(_) => return State::Running,
            None => {}
        }
        if !found.is_empty()
            && found.iter().all(|item| self.set_aside.contains_key(item))
        {
            return State::SetAside;
        }
        match answer {
            Some(Answer::True) => State::True,
            _ => State::Open,
        }
    }

    pub(super) fn summary(&self) -> StandingLogTaskWire {
        let state = self.state();
        let fields = &self.task.task_type_fields;
        let open_run = match state {
            State::InReview
            | State::Checking
            | State::Waiting
            | State::Running => self.open_run(),
            _ => None,
        };
        let since = match (state, open_run) {
            (State::Paused, _) => fields
                .get(PAUSED_AT)
                .and_then(|at| parse_time(at, self.clock.zone)),
            (_, Some(run)) => Some(run.started),
            _ => None,
        };
        let until = self
            .found_items()
            .iter()
            .filter(|_| state == State::SetAside)
            .filter_map(|item| Some(self.set_aside.get(item)?.until))
            .min();
        let mut results: Vec<_> = self
            .runs
            .iter()
            .filter(|run| run.state != RunState::Requested)
            .take(STANDING_LOG_RESULTS)
            .map(|run| StandingLogResultWire {
                run_id: run.bead.id.clone(),
                state: run.state,
            })
            .collect();
        results.reverse();
        let ended = self.runs.iter().filter(|run| !run.state.is_open());
        let mut totals = count_runs(ended);
        for event in &self.events {
            totals.add_event(&event.entry);
        }
        StandingLogTaskWire {
            task_id: self.task.id.clone(),
            title: self.show(&self.task.title),
            project: self.source.project_name.clone(),
            key: self
                .task
                .external_ref
                .strip_prefix(STANDING_REF_PREFIX)
                .unwrap_or(&self.task.external_ref)
                .to_string(),
            state,
            reason: self.reason(state, open_run),
            since: since.map(time_text),
            until: until.map(time_text),
            run_id: open_run.map(|run| run.bead.id.clone()),
            checked: self.last_check().map(|check| StandingLogCheckedWire {
                at: parse_time(&check.at, self.clock.zone)
                    .map_or_else(|| check.at.clone(), time_text),
                machine: check.machine.clone(),
                answer: check.answer,
                items: check.items.iter().map(|i| self.show(i)).collect(),
                reason: self.check_reason(),
            }),
            set_aside: self
                .set_aside
                .iter()
                .map(|(item, aside)| StandingLogSetAsideWire {
                    item: self.show(item),
                    until: time_text(aside.until),
                    run_id: self.runs[aside.run].bead.id.clone(),
                })
                .collect(),
            results,
            totals,
            today: self.today(),
            needs_you: self.needs_you(state),
        }
    }

    fn check_reason(&self) -> Option<String> {
        let reason = self.last_check()?.reason.as_deref()?.trim();
        (!reason.is_empty()).then(|| self.show(reason))
    }

    fn reason(&self, state: State, open: Option<&Run<'_>>) -> Option<String> {
        match state {
            State::Paused => self
                .task
                .task_type_fields
                .get(PAUSED_REASON)
                .filter(|reason| !reason.trim().is_empty())
                .cloned(),
            State::Error | State::Open => self.check_reason(),
            State::Checking | State::Waiting => {
                open.map(|run| self.delay_reason(run))
            }
            State::InReview => open.map(|run| {
                format!("Waits for your review: {}", run.bead.title)
            }),
            State::SetAside => Some(self.set_aside_reason()),
            State::Closed | State::Running | State::True => None,
        }
    }

    fn delay_reason(&self, run: &Run<'_>) -> String {
        let host = self.host_of(run);
        if run.state == RunState::Waiting {
            return host
                .map(|host| host.waits_for.join(" · "))
                .filter(|waits| !waits.is_empty())
                .unwrap_or_else(|| NO_AGENT_YET.into());
        }
        host.and_then(|host| host.question.clone())
            .filter(|question| !question.trim().is_empty())
            .unwrap_or_else(|| NO_VERDICT_YET.into())
    }

    /// Say why the items that the check found are set aside.
    fn set_aside_reason(&self) -> String {
        let found = self.found_items();
        let [item] = found else {
            return format!("All {} items were missed twice", found.len());
        };
        let Some(aside) = self.set_aside.get(item) else {
            return String::new();
        };
        let cause = |index: usize| {
            let run = self.runs.get(index)?;
            let agents = super::agents::agents_of(run, None, self.clock);
            cause_of_run(run, &agents)
        };
        let second = cause(aside.run);
        let first = aside.first_miss.and_then(cause);
        let Some(second) = second else {
            return "Missed twice".into();
        };
        if first.is_some_and(|first| first.kind == second.kind) {
            match second.kind.as_str() {
                CRASHED_BEFORE_REPLY => {
                    return "SASE crashed in both tries".into()
                }
                CHECK_STILL_FAILED => {
                    return "The check still failed after both tries".into()
                }
                _ => {}
            }
        }
        format!("Missed twice. Last time: {}", second.text)
    }

    /// Count as `decide_standing_start` does for the daily limit.
    fn today(&self) -> Option<StandingLogTodayWire> {
        if self.clock.is_page {
            return None;
        }
        let today = self.clock.day(self.clock.now);
        let started = self
            .runs
            .iter()
            .filter(|run| {
                !matches!(
                    run.state,
                    RunState::Requested | RunState::AlreadyTrue
                ) && self.clock.day(run.started) == today
            })
            .count();
        Some(StandingLogTodayWire {
            started: started as u64,
            per_day: self.source.per_day,
        })
    }

    fn needs_you(&self, state: State) -> Vec<StandingLogNeedWire> {
        let id = &self.task.id;
        let resume = format!("sase standing resume {id}");
        let mut needs = Vec::new();
        if self.clock.is_page || state == State::Closed {
            return needs;
        }
        let mut need = |kind, reason: String, command, run: Option<&Run>| {
            needs.push(StandingLogNeedWire {
                kind,
                reason,
                command,
                run_id: run.map(|run| run.bead.id.clone()),
            })
        };
        let reason = |fallback: &str| {
            self.reason(state, None).unwrap_or_else(|| fallback.into())
        };
        match state {
            State::Paused => {
                need(NeedKind::Paused, reason("Paused"), resume.clone(), None)
            }
            State::Error => need(
                NeedKind::Error,
                reason("The last check failed"),
                format!("sase standing check {id}"),
                None,
            ),
            _ => {}
        }
        if let Some(run) = self.open_run() {
            let run_id = &run.bead.id;
            if run.state == RunState::InReview {
                need(
                    NeedKind::Review,
                    format!("Waits for your review: {}", run.bead.title),
                    format!("sase bead show {run_id}"),
                    Some(run),
                );
            } else if self.is_overdue(run) {
                let command = if run.reviewed {
                    resume.clone()
                } else if run.state == RunState::Waiting {
                    format!(
                        "sase bead close {run_id} -R canceled -r \"Not needed\""
                    )
                } else {
                    format!(
                        "sase bead close {run_id} -R canceled -r \"Could not be checked\""
                    )
                };
                need(
                    NeedKind::Overdue,
                    self.delay_reason(run),
                    command,
                    Some(run),
                );
            }
        }
        for run in &self.runs {
            if run.state == RunState::Requested {
                need(
                    NeedKind::Request,
                    format!(
                        "A run waits for your approval: {}",
                        self.show(&run.bead.title)
                    ),
                    format!("sase bead work {}", run.bead.id),
                    Some(run),
                );
            }
        }
        if state == State::SetAside {
            need(NeedKind::SetAside, self.set_aside_reason(), resume, None);
        }
        needs
    }

    /// Whether SASE has told a person about the delay by now.
    fn is_overdue(&self, run: &Run<'_>) -> bool {
        matches!(run.state, RunState::Waiting | RunState::Checking)
            && self
                .host_of(run)
                .and_then(|host| host.notice_at.as_deref())
                .and_then(|at| parse_time(at, self.clock.zone))
                .is_some_and(|at| at <= self.clock.now)
    }
}

impl super::wire::StandingLogCountsWire {
    pub(super) fn add_event(&mut self, entry: &StandingLogEntryWire) {
        match entry {
            StandingLogEntryWire::Run(_) => {}
            StandingLogEntryWire::Pause { .. } => self.pauses += 1,
            StandingLogEntryWire::Resume { .. } => self.resumes += 1,
            StandingLogEntryWire::SetAside { .. } => self.set_asides += 1,
        }
    }
}
