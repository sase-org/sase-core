use std::path::Path;

use rusqlite::Connection;
use tempfile::{tempdir, TempDir};

use super::burn_tests::{
    assert_close, only_window, query, rate, reading, record, WEEKLY,
};
use super::query_tests::{base_request, make_window};
use super::retraction::drop_retracted;
use super::{
    provider_usage_history_path, prune_provider_usage_history,
    query_provider_usage_stats, UsageStatsWindowWire,
};
use crate::provider_usage::{UsageSource, UsageVendorState};

const NOW: f64 = 1_800_000_000.0;
const MINUTE: f64 = 60.0;
const HOUR: f64 = 3_600.0;
const DAY: f64 = 86_400.0;
/// The weekly reset the provider keeps returning to.
const RESET: f64 = NOW + 2.0 * DAY;

/// `(minutes before NOW, used percent, reset time)`.
type Reading = (f64, f64, f64);

/// A weekly allowance that was never touched since `minutes` before NOW.
fn fresh(minutes: f64) -> Reading {
    (minutes, 0.0, NOW - minutes * MINUTE + 7.0 * DAY)
}

/// The reading that agy reported and took back on 2026-12-21.
const BEFORE: [Reading; 3] = [
    (300.0, 80.0, RESET),
    (240.0, 87.0, RESET),
    (182.0, 87.4, RESET),
];
const AFTER: [Reading; 4] = [
    (175.0, 88.0, RESET),
    (120.0, 88.5, RESET),
    (60.0, 90.0, RESET),
    (2.0, 91.0, RESET),
];

fn with_run(run: &[Reading]) -> Vec<Reading> {
    [&BEFORE[..], run, &AFTER[..]].concat()
}

fn store(readings: &[Reading]) -> TempDir {
    let dir = tempdir().unwrap();
    for &(minutes, used, resets_at) in readings {
        let at = NOW - minutes * MINUTE;
        let window = make_window(
            WEEKLY,
            used,
            at,
            Some(resets_at - 7.0 * DAY),
            Some(resets_at),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        );
        record(dir.path(), 1, at, window);
    }
    dir
}

fn window_between(home: &Path, from: f64, to: f64) -> UsageStatsWindowWire {
    only_window(query(home, NOW - from * MINUTE, NOW - to * MINUTE, NOW))
}

fn event_kinds(window: &UsageStatsWindowWire) -> Vec<&str> {
    window.events.iter().map(|e| e.kind.as_str()).collect()
}

/// Every stored row of a table, without the ids that count false events.
fn rows(home: &Path, table: &str, columns: &str) -> Vec<String> {
    let conn = Connection::open(provider_usage_history_path(home)).unwrap();
    let mut stmt = conn
        .prepare(&format!(
            "SELECT json_array({columns}) FROM {table} ORDER BY 1"
        ))
        .unwrap();
    let rows = stmt.query_map([], |row| row.get(0)).unwrap();
    rows.collect::<Result<_, _>>().unwrap()
}

/// The false readings must leave no trace in any of these ranges.
fn assert_reads_like(actual: &Path, expected: &Path, ranges: &[(f64, f64)]) {
    for &(from, to) in ranges {
        let (start, end) = (NOW - from * MINUTE, NOW - to * MINUTE);
        let actual = query(actual, start, end, NOW);
        let expected = query(expected, start, end, NOW);
        assert_eq!(actual.providers, expected.providers, "{from}m..{to}m");
    }
}

fn kept(readings: &[Reading]) -> Vec<f64> {
    let samples = readings
        .iter()
        .map(|&(minutes, used, resets_at)| {
            reading(NOW - minutes * MINUTE, used, Some(resets_at))
        })
        .collect();
    let (standing, _) = drop_retracted(samples);
    standing.iter().map(|s| s.used_percent).collect()
}

#[test]
fn a_run_is_retracted_only_when_its_reset_time_returns() {
    let later = NOW + 6.0 * DAY;
    let before = (50.0, 54.0, RESET);
    let after = (30.0, 55.0, RESET);

    assert_eq!(kept(&[before, (40.0, 0.0, later), after]), [54.0, 55.0]);
    // The reset time may keep moving, and the level need not be zero.
    let run = [(45.0, 9.0, later), fresh(40.0), (35.0, 9.0, later)];
    assert_eq!(
        kept(&[&[before], &run[..], &[after]].concat()),
        [54.0, 55.0]
    );
    // Every take-back is judged alone.
    let twice = [before, fresh(40.0), after, fresh(20.0), (9.0, 56.0, RESET)];
    assert_eq!(kept(&twice), [54.0, 55.0, 56.0]);

    // The new reset time stays, or no reading has contradicted it yet.
    let stays = [before, (40.0, 0.0, later), (30.0, 1.0, later)];
    assert_eq!(kept(&stays), [54.0, 0.0, 1.0]);
    assert_eq!(kept(&stays[..2]), [54.0, 0.0]);
    // The old reset time never moved.
    let same_reset = [before, (40.0, 0.0, RESET), (30.0, 1.0, RESET)];
    assert_eq!(kept(&same_reset), [54.0, 0.0, 1.0]);
    // Usage did not drop, so nothing looks reset.
    assert_eq!(kept(&[before, (40.0, 54.0, later), after]).len(), 3);
    // The reset time returned too late, or only after it had passed.
    let edge = [(200.0, 54.0, RESET), fresh(100.0), (40.0, 55.0, RESET)];
    assert_eq!(kept(&edge).len(), 2);
    let late = [(200.0, 54.0, RESET), fresh(100.5), (40.0, 55.0, RESET)];
    assert_eq!(kept(&late).len(), 3);
    let passed = NOW - 35.0 * MINUTE;
    let stale = [(50.0, 54.0, passed), fresh(40.0), (30.0, 55.0, passed)];
    assert_eq!(kept(&stale).len(), 3);
}

#[test]
fn one_retracted_reading_is_neither_a_reset_nor_burn() {
    let home = store(&with_run(&[fresh(180.0)]));
    let window = window_between(home.path(), 301.0, 0.0);

    assert_close(Some(window.range_stats.burned_pp), 11.0);
    assert_eq!(window.range_stats.reset_count, 0);
    assert_eq!(window.range_stats.anomaly_count, 0);
    assert_eq!(window.range_stats.sample_count, 7);
    assert!(window.bins.iter().all(|bin| bin.reset_count == 0));
    assert!(window.events.is_empty(), "{:?}", window.events);
    let burn = window.burn.as_ref().unwrap();
    assert_close(rate(burn, 5.0 * HOUR).burned_percent, 11.0);

    let [cycle] = &window.cycles[..] else {
        panic!("one cycle, not {:?}", window.cycles);
    };
    assert_eq!(cycle.reset_kind, "active");
    assert_eq!(cycle.cycle_start_ts, RESET - 7.0 * DAY);
    assert_eq!(cycle.expected_reset_ts, Some(RESET));
    assert_eq!(cycle.actual_reset_ts, None);
    assert_eq!(cycle.first_observed_ts, NOW - 300.0 * MINUTE);
    assert_eq!(cycle.last_observed_ts, NOW - 2.0 * MINUTE);
    assert_eq!(cycle.sample_count, 7);
    assert_eq!(cycle.start_used_percent, 80.0);
    assert_eq!(cycle.end_used_percent, 91.0);
    assert_close(Some(cycle.burned_pp), 11.0);
    assert_close(Some(cycle.max_jump_pp), 7.0);
    assert_eq!(window.pace.cycle_start_ts, Some(RESET - 7.0 * DAY));
}

#[test]
fn retracted_runs_leave_no_trace_in_any_range() {
    // Around the run at 182m > run > 175m: whole, and cut at every edge.
    let ranges = [
        (1440.0, 0.0),
        (301.0, 0.0),
        (181.0, 0.0),
        (179.5, 0.0),
        (176.0, 0.0),
        (100.0, 0.0),
        (301.0, 175.0),
        (301.0, 176.0),
        (301.0, 179.5),
        (301.0, 181.0),
        (179.5, 176.0),
        (301.0, 100.0),
    ];
    let clean = store(&with_run(&[]));
    let moving = |minutes, used, days| (minutes, used, NOW + days * DAY);
    for run in [
        vec![fresh(180.0)],
        vec![fresh(180.0), fresh(178.0), fresh(177.0)],
        // Reset times that keep jumping split a cycle at each reading.
        vec![moving(181.5, 9.0, 4.0), moving(180.0, 2.0, 5.0)],
        vec![
            moving(181.5, 9.0, 4.0),
            moving(180.0, 2.0, 5.0),
            moving(178.0, 40.0, 6.0),
        ],
    ] {
        let home = store(&with_run(&run));
        assert_reads_like(home.path(), clean.path(), &ranges);
    }

    // Two take-backs in one period, the second as the newest cycle.
    let mut twice = with_run(&[fresh(180.0)]);
    twice.insert(twice.len() - 1, fresh(30.0));
    let home = store(&twice);
    assert_reads_like(home.path(), clean.path(), &ranges);
}

#[test]
fn a_return_keeps_the_events_it_would_have_caused_anyway() {
    let ranges = [(301.0, 0.0), (179.0, 0.0), (301.0, 179.0)];
    for (before, after, kinds) in [
        // The drop to zero must not record the same exhaustion twice.
        (100.0, 100.0, vec!["exhausted"]),
        (90.0, 100.0, vec!["exhausted"]),
        (40.0, 70.0, vec!["spike_anomaly"]),
        (40.0, 60.0, vec![]),
    ] {
        let clean = [(182.0, before, RESET), (175.0, after, RESET)];
        let false_run = [clean[0], fresh(180.0), clean[1]];
        let (clean, home) = (store(&clean), store(&false_run));
        assert_reads_like(home.path(), clean.path(), &ranges);
        let window = window_between(home.path(), 301.0, 0.0);
        assert_eq!(event_kinds(&window), kinds, "{before} -> {after}");
    }
}

#[test]
fn a_cycle_that_really_ends_later_is_rejoined_too() {
    let next = NOW - 20.0 * MINUTE + 7.0 * DAY;
    let reset = NOW - 25.0 * MINUTE;
    let build = |run: &[Reading]| {
        let mut readings = vec![(300.0, 80.0, reset), (182.0, 87.0, reset)];
        readings.extend_from_slice(run);
        readings.extend([
            (175.0, 88.0, reset),
            (30.0, 95.0, reset),
            (20.0, 1.0, next),
            (5.0, 3.0, next),
        ]);
        store(&readings)
    };
    let (home, clean) = (build(&[fresh(180.0)]), build(&[]));
    let ranges = [(301.0, 0.0), (179.0, 0.0), (60.0, 0.0), (301.0, 100.0)];
    assert_reads_like(home.path(), clean.path(), &ranges);

    let window = window_between(home.path(), 301.0, 0.0);
    assert_eq!(window.range_stats.reset_count, 1);
    assert_close(Some(window.range_stats.burned_pp), 15.0 + 3.0);
    assert_eq!(event_kinds(&window), ["reset_scheduled"]);
    let kinds: Vec<_> = window.cycles.iter().map(|c| &c.reset_kind).collect();
    assert_eq!(kinds, ["active", "scheduled"]);
}

#[test]
fn an_early_reset_that_stays_still_counts() {
    // Codex granted a reset: 54% to 0%, and the new reset time held.
    let next = NOW - 120.0 * MINUTE + 7.0 * DAY;
    let home = store(&[
        (300.0, 50.0, RESET),
        (125.0, 54.0, RESET),
        (120.0, 0.0, next),
        (60.0, 2.0, next),
        (2.0, 5.0, next),
    ]);
    let window = window_between(home.path(), 301.0, 0.0);
    assert_close(Some(window.range_stats.burned_pp), 9.0);
    assert_eq!(window.range_stats.reset_count, 1);
    assert_eq!(event_kinds(&window), ["reset_scheduled"]);
    let burn = window.burn.as_ref().unwrap();
    assert_close(rate(burn, HOUR).burned_percent, 3.0);
    assert_close(rate(burn, 5.0 * HOUR).burned_percent, 9.0);
    let starts: Vec<_> =
        window.cycles.iter().map(|c| c.start_used_percent).collect();
    assert_eq!(starts, [0.0, 50.0]);
    assert_eq!(window.cycles[1].reset_kind, "scheduled");
    assert_eq!(window.cycles[1].end_used_percent, 54.0);
}

#[test]
fn an_early_reset_that_keeps_its_reset_time_still_counts() {
    let dir = tempdir().unwrap();
    for (minutes, used) in [(300.0, 50.0), (125.0, 54.0), (120.0, 0.0)]
        .into_iter()
        .chain([(60.0, 2.0), (2.0, 5.0)])
    {
        let at = NOW - minutes * MINUTE;
        // Without a period start, the writer gives the new cycle its own row.
        let window = make_window(
            WEEKLY,
            used,
            at,
            None,
            Some(RESET),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        );
        record(dir.path(), 1, at, window);
    }
    let window = window_between(dir.path(), 301.0, 0.0);
    assert_close(Some(window.range_stats.burned_pp), 9.0);
    assert_eq!(window.range_stats.reset_count, 1);
    assert_eq!(event_kinds(&window), ["reset_early"]);
    let burn = window.burn.as_ref().unwrap();
    assert_close(rate(burn, 5.0 * HOUR).burned_percent, 9.0);
    let kinds: Vec<_> = window.cycles.iter().map(|c| &c.reset_kind).collect();
    assert_eq!(kinds, ["active", "early_reset"]);
}

#[test]
fn sliding_resets_of_an_idle_window_are_left_alone() {
    let home = store(&[100.0, 80.0, 60.0, 40.0, 20.0, 2.0].map(fresh));
    let window = window_between(home.path(), 101.0, 0.0);
    assert_eq!(window.range_stats.burned_pp, 0.0);
    assert_eq!(window.range_stats.reset_count, 5);
    assert_eq!(window.range_stats.sample_count, 6);
    assert_eq!(window.cycles.len(), 6);
    assert_eq!(event_kinds(&window), ["reset_scheduled"; 5]);
    let burn = window.burn.as_ref().unwrap();
    assert_close(rate(burn, HOUR).burned_percent, 0.0);
}

#[test]
fn a_reset_time_that_returns_too_late_stays_one_consistent_reset() {
    let next = NOW - 200.0 * MINUTE + 7.0 * DAY;
    let home = store(&[
        (300.0, 50.0, RESET),
        (200.0, 0.0, next),
        (130.0, 1.0, next),
        (120.0, 51.0, RESET),
        (2.0, 52.0, RESET),
    ]);
    // Burn, resets, events, and cycles must tell the same story.
    let window = window_between(home.path(), 301.0, 0.0);
    assert_close(Some(window.range_stats.burned_pp), 52.0);
    assert_eq!(window.range_stats.reset_count, 1);
    assert_eq!(window.cycles.len(), 2);
    assert_eq!(event_kinds(&window), ["reset_scheduled", "spike_anomaly"]);
}

#[test]
fn provider_events_are_cleaned_for_unselected_windows() {
    let home = store(&with_run(&[fresh(180.0)]));
    let mut request = base_request(NOW - DAY, NOW, NOW);
    request.windows = Some(vec!["another_window".to_string()]);
    let response = query_provider_usage_stats(home.path(), request).unwrap();
    assert!(response.providers[0].windows.is_empty());
    assert!(response.providers[0].events.is_empty());
}

#[test]
fn compaction_forgets_retracted_runs_wherever_the_cutoff_falls() {
    let run = [fresh(180.0), fresh(178.0)];
    // The cutoff falls after the run, then on each side of its readings.
    for cutoff in [0.0, 100.0, 176.0, 179.0, 181.0, 250.0] {
        let (home, clean) = (store(&with_run(&run)), store(&with_run(&[])));
        let compacted_at = NOW + DAY - cutoff * MINUTE;
        for home in [home.path(), clean.path()] {
            prune_provider_usage_history(home, 1, compacted_at).unwrap();
        }
        let same = |table: &str, columns: &str| {
            assert_eq!(
                rows(home.path(), table, columns),
                rows(clean.path(), table, columns),
                "{table} at {cutoff}m"
            );
        };
        same(
            "usage_rollup_1h",
            "bucket_ts, sample_count, used_min, used_max, used_first,
             used_last, resets_at_last, reset_count, exhausted_count,
             rejected_count",
        );
        // A run after the cutoff keeps its evidence, so it stays stored.
        if cutoff < 182.0 {
            same("usage_samples", "observed_at, used_percent, resets_at");
            same("usage_events", "ts, kind, window_key");
        }

        for (from, to) in [(1440.0, 0.0), (301.0, 100.0)] {
            let actual = window_between(home.path(), from, to);
            let expected = window_between(clean.path(), from, to);
            assert_eq!(actual.range_stats, expected.range_stats);
            assert_eq!(actual.burn, expected.burn);
            assert_eq!(actual.bins, expected.bins);
            assert_eq!(actual.events, expected.events);
            assert_eq!(actual.cycles.len(), expected.cycles.len());
            for (a, b) in actual.cycles.iter().zip(&expected.cycles) {
                assert_eq!(a.cycle_start_ts, b.cycle_start_ts);
                assert_eq!(a.expected_reset_ts, b.expected_reset_ts);
                assert_eq!(a.actual_reset_ts, b.actual_reset_ts);
                assert_eq!(a.end_used_percent, b.end_used_percent);
                assert_eq!(a.burned_pp, b.burned_pp);
                assert_eq!(a.reset_kind, b.reset_kind);
            }
        }
    }
}
