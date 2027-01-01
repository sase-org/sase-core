//! The 13 finished runs that the log was designed on, without their text.

use super::support::*;
use crate::bead::standing_log::{
    standing_log, StandingLogAnswerWire as Answer,
    StandingLogDetailWire as Detail, StandingLogLiveAgentWire,
    StandingLogOpenRunWire, StandingLogPeriodKindWire as Kind,
    StandingLogPhaseWire as Phase, StandingLogRunStateWire as State,
    StandingLogStateWire as TaskState,
};
use serde_json::Value;
use std::collections::BTreeMap;

/// 14:52 in New York.
const NOW: &str = "2027-01-01T19:52:00Z";
const GONE: &str = "no longer found, was 800 lines";

/// A job that splits files: 9 finished runs and an open one.
fn file_runs() -> Vec<Value> {
    let fixed = |id: &str, from: &str, item: &str, to: &str| {
        run(id, from, item, "800 lines")
            .settle("fixed", to, GONE)
            .agent(id, "done", None)
    };
    vec![
        task(),
        run("r-29r", "2026-12-31T02:23:44Z", "host.py", "813 lines").settle(
            "interrupted",
            "2026-12-31T02:24:01Z",
            "No agent started: admission completed with no launches",
        ),
        fixed(
            "r-29s",
            "2026-12-31T02:33:44Z",
            "delta.py",
            "2026-12-31T12:08:50Z",
        ),
        run("r-29u", "2026-12-31T12:19:16Z", "work.py", "888 lines")
            .settle("interrupted", "2026-12-31T14:20:36Z", "still 888 lines")
            .agent("r-29u", "stopped", Some("never_started")),
        run("r-29x", "2026-12-31T14:21:41Z", "work.py", "888 lines")
            .settle("missed", "2026-12-31T19:06:18Z", "888 → 892 lines")
            .agent("r-29x", "failed", Some("crashed_before_reply")),
        fixed(
            "r-2a9",
            "2026-12-31T19:12:57Z",
            "work.py",
            "2027-01-01T09:51:25Z",
        ),
        run("r-2al", "2027-01-01T09:54:45Z", "queue.py", "1029 lines")
            .settle("interrupted", "2027-01-01T12:37:41Z", GONE)
            .agent("r-2al", "stopped", Some("vanished")),
        fixed(
            "r-2ar",
            "2027-01-01T12:48:15Z",
            "modal.py",
            "2027-01-01T14:06:55Z",
        ),
        fixed(
            "r-2au",
            "2027-01-01T14:16:32Z",
            "chain.py",
            "2027-01-01T16:00:41Z",
        ),
        fixed(
            "r-2aw",
            "2027-01-01T16:08:04Z",
            "beads.py",
            "2027-01-01T19:25:56Z",
        ),
        run("r-2b4", "2027-01-01T19:27:09Z", "audit.py", "708 lines"),
    ]
}

/// A job that names no items. SASE crashed in both runs.
fn docs_runs() -> Vec<Value> {
    let crashed = |id: &str, from: &str, to: &str| {
        run(id, from, KEY, "targets=1")
            .settle("missed", to, "the check still fails")
            .agent("docs-a", "failed", Some("crashed_before_reply"))
            .agent("docs-b", "failed", Some("crashed_before_reply"))
    };
    vec![
        task(),
        crashed("r-1bb", "2026-12-31T01:24:30Z", "2026-12-31T14:20:17Z"),
        crashed("r-1bk", "2026-12-31T14:20:25Z", "2027-01-01T12:36:42Z"),
    ]
}

/// A job whose runs a person reviews.
fn release_runs() -> Vec<Value> {
    let item = "release after v1";
    vec![
        task(),
        reviewed("r-1bj", "2026-12-31T12:43:01Z")
            .close("done", "2026-12-31T15:11:04Z", "")
            .judge("missed", item)
            .agent("r-1bj", "done", None),
        reviewed("r-1bs", "2026-12-31T18:43:41Z")
            .close("done", "2026-12-31T19:35:47Z", "")
            .judge("fixed", item)
            .agent("r-1bs", "done", None),
    ]
}

#[test]
fn every_finished_run_has_its_right_cause() {
    for cached in [false, true] {
        let mut causes: BTreeMap<String, usize> = BTreeMap::new();
        for beads in [file_runs(), docs_runs(), release_runs()] {
            let store = Store::new(&beads, cached);
            let log = standing_log(&store.request(NOW)).unwrap();
            for run in all_runs(&log) {
                if run.state.is_open() {
                    continue;
                }
                let kind = match &run.cause {
                    Some(cause) => cause.kind.clone(),
                    None => format!("{:?}", run.state),
                };
                *causes.entry(kind).or_default() += 1;
            }
        }
        let expected = [
            ("Fixed", 6),
            ("check_still_failed", 1),
            ("crashed_before_reply", 3),
            // Recorded as interrupted, so 7 runs were fixed in fact.
            ("fix_landed", 1),
            ("never_started", 1),
            ("no_agent", 1),
        ];
        let expected = expected
            .map(|(kind, count)| (kind.to_string(), count))
            .into();
        assert_eq!(causes, expected);
    }
}

#[test]
fn the_log_of_the_file_job_fades_with_age() {
    on_both_backings(&file_runs(), |store| {
        let mut request = store.request(NOW);
        request.sources[0].last_check =
            check(Answer::False, &["audit.py", "other.py"]);
        request.sources[0].open_run = Some(StandingLogOpenRunWire {
            run_id: "r-2b4".into(),
            phase: Some(Phase::Running),
            agents: vec![StandingLogLiveAgentWire {
                agent: "me.athena.split-eq".into(),
                model: Some("opus".into()),
                started_at: Some("2027-01-01T19:27:00Z".into()),
            }],
            ..Default::default()
        });
        let log = standing_log(&request).unwrap();

        let task = &log.tasks[0];
        assert_eq!(task.state, TaskState::Running);
        assert_eq!(task.run_id.as_deref(), Some("r-2b4"));
        assert_eq!(task.since.as_deref(), Some("2027-01-01T19:27:09Z"));
        let today = task.today.as_ref().unwrap();
        assert_eq!((today.started, today.per_day), (5, Some(12)));
        assert_eq!(task.checked.as_ref().unwrap().items.len(), 2);
        let results: Vec<_> = task.results.iter().map(|r| r.state).collect();
        use State::*;
        assert_eq!(
            results,
            [
                Interrupted,
                Fixed,
                Interrupted,
                Missed,
                Fixed,
                Interrupted,
                Fixed,
                Fixed,
                Fixed,
                Running
            ]
        );
        assert!(task.needs_you.is_empty());

        assert_eq!(log.now.len(), 1);
        assert_eq!(log.now[0].agents[0].seconds, Some(25 * 60));
        // `host.py` failed once, but the check no longer finds it.
        assert!(log.unsolved.is_empty());
        let periods: Vec<_> = log
            .periods
            .iter()
            .map(|p| {
                let c = &p.counts;
                (p.kind, c.runs, c.fixed, c.missed, c.interrupted, p.left_out)
            })
            .collect();
        assert_eq!(
            periods,
            [
                (Kind::Today, 4, 3, 0, 1, 0),
                (Kind::Yesterday, 3, 1, 1, 1, 0),
                (Kind::EarlierThisWeek, 2, 1, 0, 1, 0),
            ]
        );
        assert_eq!(run_ids(&log.periods[2]), ["r-29s", "r-29r"]);
        let week = &log.periods[2];
        assert_eq!(week.from.as_deref(), Some("2026-12-26"));
        assert_eq!(week.to.as_deref(), Some("2026-12-30"));
        assert!(runs_in(week).iter().all(|r| r.detail == Detail::Line));
        assert_eq!(log.cursor, None);
    });
}

#[test]
fn a_run_says_which_try_it_was_and_what_it_changed() {
    let store = Store::new(&file_runs(), true);
    let log = standing_log(&store.request(NOW)).unwrap();
    let runs = all_runs(&log);
    let of = |id: &str| *runs.iter().find(|run| run.run_id == id).unwrap();

    let tries = ["r-29u", "r-29x", "r-2a9", "r-2aw"].map(|id| of(id).attempt);
    assert_eq!(tries, [Some(1), Some(2), Some(3), Some(1)]);

    let missed = of("r-29x");
    assert_eq!(missed.items[0].before.as_deref(), Some("888 lines"));
    assert_eq!(missed.items[0].after.as_deref(), Some("892 lines"));
    assert_eq!(missed.items[0].gone, Some(false));
    assert_eq!(
        missed.cause.as_ref().unwrap().text,
        "SASE crashed before the agent replied"
    );
    assert_eq!(missed.agents[0].seconds, Some(4 * 3600 + 44 * 60 + 37));

    let landed = of("r-2al");
    assert_eq!(landed.state, State::Interrupted);
    assert_eq!(landed.items[0].gone, Some(true));
    assert_eq!(landed.items[0].after, None);
    assert_eq!(
        landed.cause.as_ref().unwrap().text,
        "The fix landed, but its agent was dismissed before the check"
    );
    assert!(!landed.agents_finished_only);
}

#[test]
fn docs_that_crashed_twice_are_set_aside_for_a_week() {
    on_both_backings(&docs_runs(), |store| {
        let mut request = store.request(NOW);
        request.sources[0].last_check = check(Answer::False, &[KEY]);
        let log = standing_log(&request).unwrap();
        let task = &log.tasks[0];
        assert_eq!(task.state, TaskState::SetAside);
        assert_eq!(task.until.as_deref(), Some("2027-01-08T12:36:42Z"));
        assert_eq!(task.reason.as_deref(), Some("SASE crashed in both tries"));
        assert_eq!(task.set_aside[0].item, "docs");
        assert_eq!(task.set_aside[0].run_id, "r-1bk");
        assert_eq!(task.needs_you.len(), 1);
        assert_eq!(
            task.needs_you[0].command,
            format!("sase standing resume {TASK}")
        );
        assert_eq!(log.periods[0].counts.set_asides, 1);
        let runs = all_runs(&log);
        assert!(runs.iter().all(|run| run.agents_finished_only));
        // The directory key is for the machine only.
        let text = serde_json::to_string(&log).unwrap();
        assert!(!text.contains(KEY), "{text}");

        // The scheduler agrees on when the item comes back.
        request.now = "2027-01-08T12:36:42Z".into();
        let later = standing_log(&request).unwrap();
        assert_eq!(later.tasks[0].state, TaskState::Open);
        assert!(later.tasks[0].set_aside.is_empty());
    });
}

#[test]
fn a_reviewed_run_keeps_its_verdict_and_its_agents_own_words() {
    on_both_backings(&release_runs(), |store| {
        let mut request = store.request(NOW);
        request.sources[0].last_check = check(Answer::True, &[]);
        let log = standing_log(&request).unwrap();
        assert_eq!(log.tasks[0].state, TaskState::True);
        let runs = runs_in(&log.periods[0]);
        assert!(runs.iter().all(|run| run.reviewed));
        assert_eq!((runs[0].state, runs[0].attempt), (State::Fixed, Some(2)));
        assert_eq!((runs[1].state, runs[1].attempt), (State::Missed, Some(1)));
        assert_eq!(
            runs[1].cause.as_ref().unwrap().text,
            "The agent said done, but the check still failed"
        );
        assert_eq!(runs[1].items[0].gone, Some(false));
    });
}
