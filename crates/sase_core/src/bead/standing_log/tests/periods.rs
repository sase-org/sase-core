//! Days, months, pages and logs across tasks.

use super::support::*;
use crate::bead::events::BeadEventOriginWire as Origin;
use crate::bead::standing_log::{
    standing_log, StandingLogAnswerWire as Answer,
    StandingLogDetailWire as Detail, StandingLogEntryWire as Entry,
    StandingLogModeWire as Mode, StandingLogOpenRunWire,
    StandingLogPeriodKindWire as Kind, StandingLogPhaseWire as Phase,
};
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::Value;
use std::collections::BTreeSet;

fn fixed(id: &str, started: &str, item: &str) -> Value {
    let ended = started
        .parse::<DateTime<Utc>>()
        .map(|at| at + TimeDelta::minutes(20))
        .unwrap();
    run(id, started, item, "9 lines").settle(
        "fixed",
        &ended.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        "no longer found, was 9 lines",
    )
}

fn kinds(beads: &[Value], now: &str) -> Vec<(Kind, Vec<String>)> {
    let store = Store::new(beads, true);
    let log = standing_log(&store.request(now)).unwrap();
    log.periods
        .iter()
        .map(|period| {
            let ids = run_ids(period).into_iter().map(str::to_string);
            (period.kind, ids.collect())
        })
        .collect()
}

#[test]
fn a_quarterly_job_shows_its_one_old_run_in_full() {
    on_both_backings(
        &[task(), fixed("r-1", "2026-09-03T10:00:00Z", "a.rs")],
        |store| {
            let log =
                standing_log(&store.request("2027-01-01T12:00:00Z")).unwrap();
            assert_eq!(log.periods.len(), 1);
            let month = &log.periods[0];
            assert_eq!(month.kind, Kind::Month);
            assert_eq!(month.from.as_deref(), Some("2026-09-01"));
            assert_eq!(month.to.as_deref(), Some("2026-09-30"));
            assert_eq!(runs_in(month)[0].detail, Detail::Full);
            assert_eq!((month.left_out, &log.cursor), (0, &None));
        },
    );
}

#[test]
fn a_run_belongs_to_the_local_day_it_started() {
    let beads = [
        task(),
        // 23:59:59 on December 31, and it ended on January 1.
        fixed("r-1", "2027-01-01T04:59:59Z", "a.rs"),
        // Midnight.
        fixed("r-2", "2027-01-01T05:00:00Z", "b.rs"),
    ];
    assert_eq!(
        kinds(&beads, "2027-01-01T05:30:00Z"),
        [
            (Kind::Today, vec!["r-2".to_string()]),
            (Kind::Yesterday, vec!["r-1".to_string()]),
        ]
    );
    // One second before the next midnight, nothing has moved.
    assert_eq!(kinds(&beads, "2027-01-02T04:59:59Z")[0].0, Kind::Today);
    assert_eq!(kinds(&beads, "2027-01-02T05:00:00Z")[0].0, Kind::Yesterday);
}

#[test]
fn days_of_23_and_25_hours_count_as_one_day() {
    // Clocks go forward on March 14. It is 00:30 on March 15.
    let spring = [
        task(),
        fixed("r-1", "2027-03-14T04:50:00Z", "a.rs"), // 23:50 on March 13
        fixed("r-2", "2027-03-14T05:10:00Z", "b.rs"), // 00:10 on March 14
    ];
    assert_eq!(
        kinds(&spring, "2027-03-15T04:30:00Z"),
        [
            (Kind::Yesterday, vec!["r-2".to_string()]),
            (Kind::EarlierThisWeek, vec!["r-1".to_string()]),
        ]
    );
    // They go back on November 7. It is 00:30 on November 8.
    let fall = [
        task(),
        fixed("r-1", "2027-11-07T03:50:00Z", "a.rs"), // 23:50 on November 6
        fixed("r-2", "2027-11-07T04:10:00Z", "b.rs"), // 00:10 on November 7
    ];
    assert_eq!(
        kinds(&fall, "2027-11-08T05:30:00Z"),
        [
            (Kind::Yesterday, vec!["r-2".to_string()]),
            (Kind::EarlierThisWeek, vec!["r-1".to_string()]),
        ]
    );
}

/// 90 runs, one every 19 hours back from the last day of 2026, so that they
/// cover three months. The last two start in the same second.
fn many_runs() -> Vec<Value> {
    let last: DateTime<Utc> = "2026-12-31T20:00:00Z".parse().unwrap();
    let mut beads = vec![task()];
    beads.extend((0..90).map(|n| {
        let started = last - TimeDelta::hours(19 * i64::from(n.max(1)));
        let started =
            started.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        fixed(&format!("r-{n:03}"), &started, &format!("{n}.rs"))
    }));
    beads
}

#[test]
fn paging_reaches_the_oldest_run_without_a_gap_or_a_repeat() {
    on_both_backings(&many_runs(), |store| {
        store.pause("Wait", "2026-11-20T10:00:00Z", Origin::Human);
        store.resume("2026-11-21T10:00:00Z");
        for limit in [1, 7, 40, 200] {
            let mut request = store.request("2027-01-01T12:00:00Z");
            request.limit = Some(limit);
            let (mut runs, mut events, mut pages) = (Vec::new(), 0, 0);
            loop {
                let log = standing_log(&request).unwrap();
                let listed: usize =
                    log.periods.iter().map(|p| runs_in(p).len()).sum();
                let entries: usize =
                    log.periods.iter().map(|p| p.entries.len()).sum();
                let left: usize = log.periods.iter().map(|p| p.left_out).sum();
                assert!((1..=limit).contains(&listed));
                runs.extend(
                    log.periods
                        .iter()
                        .flat_map(run_ids)
                        .map(|id| id.to_string()),
                );
                events += entries - listed;
                pages += 1;
                // What is counted but not listed is exactly what is to come.
                assert_eq!(runs.len() + left, 90);
                assert_eq!(log.cursor.is_some(), left > 0);
                match log.cursor {
                    Some(cursor) => request.before = Some(cursor),
                    None => break,
                }
            }
            let unique: BTreeSet<_> = runs.iter().collect();
            assert_eq!((runs.len(), unique.len()), (90, 90));
            assert_eq!(events, 2, "limit {limit}");
            assert!(pages > 1);
        }
    });
}

#[test]
fn older_months_fold_to_counts_that_add_up() {
    let store = Store::new(&many_runs(), true);
    let log = standing_log(&store.request("2027-01-01T12:00:00Z")).unwrap();
    let months: Vec<_> = log
        .periods
        .iter()
        .filter(|period| period.kind == Kind::Month)
        .map(|p| (p.from.as_deref().unwrap(), p.to.as_deref().unwrap()))
        .collect();
    assert_eq!(
        months,
        [
            ("2026-12-01", "2026-12-25"),
            ("2026-11-01", "2026-11-30"),
            ("2026-10-01", "2026-10-31"),
        ]
    );
    let total: usize = log.periods.iter().map(|p| p.counts.fixed).sum();
    assert_eq!(total, 90);
    assert_eq!(log.tasks[0].totals.fixed, 90);
    assert_eq!(log.tasks[0].results.len(), 10);
}

/// Two old failures, one of them fixed later, and newer runs on other files.
fn unsolved_runs() -> Vec<Value> {
    let missed = |id: &str, at: &str, item: &str| {
        run(id, at, item, "9 lines").settle("missed", at, "still 9 lines")
    };
    vec![
        task(),
        missed("r-1", "2026-11-01T10:00:00Z", "stuck.rs"),
        missed("r-2", "2026-11-02T10:00:00Z", "later.rs"),
        fixed("r-3", "2026-11-03T10:00:00Z", "later.rs"),
        missed("r-4", "2026-11-04T10:00:00Z", "gone.rs"),
        fixed("r-5", "2026-12-29T10:00:00Z", "a.rs"),
        fixed("r-6", "2026-12-30T10:00:00Z", "b.rs"),
        fixed("r-7", "2026-12-31T10:00:00Z", "c.rs"),
    ]
}

#[test]
fn an_unsolved_problem_never_folds() {
    on_both_backings(&unsolved_runs(), |store| {
        let mut request = store.request("2027-01-01T12:00:00Z");
        // A second machine has no check, so it can't tell.
        assert!(standing_log(&request).unwrap().unsolved.is_empty());

        request.sources[0].last_check =
            check(Answer::False, &["stuck.rs", "later.rs", "new.rs"]);
        let log = standing_log(&request).unwrap();
        let ids: Vec<_> = log.unsolved.iter().map(|r| &r.run_id).collect();
        assert_eq!(ids, ["r-1"]);
        assert_eq!(log.unsolved[0].detail, Detail::Full);
        let november = log.periods.last().unwrap();
        assert_eq!((november.counts.runs, november.left_out), (4, 3));

        // The pages list every run in its place, this one too.
        request.before = log.cursor;
        let older = standing_log(&request).unwrap();
        assert!(older.now.is_empty() && older.unsolved.is_empty());
        assert_eq!(run_ids(&older.periods[0]), ["r-4", "r-3", "r-2", "r-1"]);
    });
}

#[test]
fn one_log_across_tasks_covers_today_and_yesterday() {
    let now = "2027-01-01T12:00:00Z";
    let first = Store::new(&unsolved_runs(), true);
    let second = Store::new(
        &[
            task(),
            fixed("s-1", "2027-01-01T11:00:00Z", "x.rs"),
            run("s-2", "2027-01-01T11:30:00Z", "y.rs", "9 lines"),
        ],
        true,
    );
    let quiet = Store::new(&[task()], true);
    let mut missing = quiet.source();
    missing.task_id = "acme-404".into();
    let mut sources =
        vec![first.source(), second.source(), quiet.source(), missing];
    sources[0].last_check = check(Answer::False, &["stuck.rs"]);
    let mut request = request(now, sources);
    request.mode = Mode::All;
    let log = standing_log(&request).unwrap();

    assert_eq!(log.tasks.len(), 3);
    assert_eq!(log.unavailable.len(), 1);
    assert_eq!(log.unavailable[0].task_id, "acme-404");
    assert_eq!(log.now[0].run_id, "s-2");
    assert_eq!(log.unsolved[0].run_id, "r-1");
    let listed: Vec<_> =
        log.periods.iter().map(|p| (p.kind, run_ids(p))).collect();
    assert_eq!(
        listed,
        [(Kind::Today, vec!["s-1"]), (Kind::Yesterday, vec!["r-7"])]
    );
    assert_eq!(log.cursor, None);

    request.mode = Mode::Summary;
    let summary = standing_log(&request).unwrap();
    assert_eq!(summary.tasks, log.tasks);
    assert!(summary.now.is_empty() && summary.periods.is_empty());
}

#[test]
fn a_page_changes_only_with_the_store() {
    let mut beads = many_runs();
    beads.push(run("r-open", "2027-01-01T01:00:00Z", "z.rs", "9 lines"));
    on_both_backings(&beads, |store| {
        let mut request = store.request("2027-01-01T12:00:00Z");
        request.mode = Mode::Page;
        let page = standing_log(&request).unwrap();

        request.now = "2027-06-01T12:00:00Z".into();
        request.timezone = "Asia/Tokyo".into();
        request.sources[0].per_day = None;
        request.sources[0].last_check = check(Answer::False, &["3.rs"]);
        request.sources[0].open_run = Some(StandingLogOpenRunWire {
            run_id: "r-open".into(),
            phase: Some(Phase::Checking),
            question: Some("The checkout is old".into()),
            ..Default::default()
        });
        assert_eq!(standing_log(&request).unwrap(), page);

        assert_eq!(page.now.len(), 1);
        assert_eq!(page.periods[0].kind, Kind::Newest);
        assert_eq!(run_ids(&page.periods[0]).len(), 20);
        let months = &page.periods[1..];
        assert!(months.iter().all(|month| month.entries.is_empty()));
        let folded: usize = months.iter().map(|month| month.left_out).sum();
        assert_eq!(folded, 70);
        let task = &page.tasks[0];
        assert!(task.checked.is_none() && task.today.is_none());
    });
}

#[test]
fn pauses_and_resumes_are_entries() {
    on_both_backings(&[task()], |store| {
        store.resume("2026-12-31T10:00:00Z");
        store.pause("3 misses in a row", "2026-12-31T11:00:00Z", Origin::Host);
        store.resume("2026-12-31T12:00:00Z");
        store.pause("Release week", "2027-01-01T11:00:00Z", Origin::Human);
        let log = standing_log(&store.request("2027-01-01T12:00:00Z")).unwrap();
        let entries: Vec<_> = log
            .periods
            .iter()
            .flat_map(|period| &period.entries)
            .map(|entry| match entry {
                Entry::Pause {
                    reason, automatic, ..
                } => format!("{reason} {automatic}"),
                Entry::Resume { was_paused, .. } => format!("on {was_paused}"),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(
            entries,
            [
                "Release week false",
                "on true",
                "3 misses in a row true",
                "on false"
            ]
        );
        let task = &log.tasks[0];
        assert_eq!(task.reason.as_deref(), Some("Release week"));
        assert_eq!(task.since.as_deref(), Some("2027-01-01T11:00:00Z"));
    });
}

#[test]
fn a_request_that_makes_no_sense_is_refused() {
    let store = Store::new(&many_runs(), true);
    let good = store.request("2027-01-01T12:00:00Z");
    assert!(standing_log(&good).is_ok());
    let refused = |change: &dyn Fn(&mut _), why: &str| {
        let mut request = good.clone();
        change(&mut request);
        let error = standing_log(&request).unwrap_err();
        assert!(error.message.contains(why), "{}", error.message);
    };
    use crate::bead::standing_log::StandingLogRequestWire as Request;
    refused(&|r: &mut Request| r.limit = Some(0), "limit");
    refused(&|r: &mut Request| r.now = "today".into(), "now");
    refused(&|r: &mut Request| r.timezone = "Mars".into(), "Mars");
    refused(&|r: &mut Request| r.sources.clear(), "1 source");
    refused(&|r: &mut Request| r.before = Some("x-1".into()), "x-1");
    refused(
        &|r: &mut Request| r.sources[0].task_id = "r-001".into(),
        "not a standing task",
    );
    refused(
        &|r: &mut Request| {
            r.mode = Mode::All;
            r.before = Some("r-001".into());
        },
        "older pages",
    );
}
