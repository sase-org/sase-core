use std::path::Path;

use rusqlite::Connection;
use tempfile::tempdir;

use super::burn::{
    cumulative_burn, period_ladder, rollup_rises, BurnClock, BurnPoint,
};
use super::query_tests::{base_request, make_window};
use super::reduce::{RollupRow, SampleRow};
use super::{
    provider_usage_history_path, prune_provider_usage_history,
    query_provider_usage_stats, ProviderUsageStatsQueryResponseWire,
    UsageStatsBurnRateWire, UsageStatsBurnState, UsageStatsBurnWire,
    UsageStatsWindowWire,
};
use crate::provider_usage::{
    record_provider_usage_observation_with_history,
    ProviderUsageObservationWire, UsageCollectionOutcome, UsageCompleteness,
    UsageSource, UsageVendorState, UsageWindowObservationWire,
    DEFAULT_USAGE_HISTORY_DAYS, PROVIDER_USAGE_OBSERVATION_SCHEMA_VERSION,
};

const NOW: f64 = 1_800_000_000.0;
const MINUTE: f64 = 60.0;
const HOUR: f64 = 3_600.0;
const DAY: f64 = 86_400.0;
pub(super) const WEEKLY: &str = "included_weekly";

pub(super) fn reading(at: f64, used: f64, resets_at: Option<f64>) -> SampleRow {
    SampleRow {
        series_id: 1,
        observed_at: at,
        used_percent: used,
        resets_at,
        period_start: None,
        duration_seconds: None,
        vendor_state: UsageVendorState::Allowed,
        source: UsageSource::Probe,
    }
}

fn total(points: &[BurnPoint]) -> f64 {
    points.last().map_or(0.0, |point| point.burned)
}

fn burn_of(samples: &[SampleRow]) -> f64 {
    total(&cumulative_burn(None, samples))
}

/// Burn over readings one hour apart that share one distant reset.
fn steady_burn(used: &[f64]) -> f64 {
    let samples: Vec<SampleRow> = used
        .iter()
        .enumerate()
        .map(|(idx, &used)| {
            reading(NOW + idx as f64 * HOUR, used, Some(NOW + 30.0 * DAY))
        })
        .collect();
    burn_of(&samples)
}

pub(super) fn record(
    home: &Path,
    generation: u64,
    at: f64,
    window: UsageWindowObservationWire,
) {
    let observation = ProviderUsageObservationWire {
        schema_version: PROVIDER_USAGE_OBSERVATION_SCHEMA_VERSION,
        provider: "grok".to_string(),
        context_id: "ctx-grok".to_string(),
        account_generation: generation,
        ordering_token: at,
        received_at: at,
        source: UsageSource::Probe,
        outcome: UsageCollectionOutcome::Ok,
        reason_code: None,
        retry_after_seconds: None,
        diagnostic: None,
        completeness: UsageCompleteness::Complete,
        authoritative_empty: false,
        account_mode: None,
        plan: None,
        windows: vec![window],
    };
    record_provider_usage_observation_with_history(
        home,
        observation,
        at,
        Some(DEFAULT_USAGE_HISTORY_DAYS),
    )
    .expect("record observation with history");
}

fn weekly(
    used: f64,
    at: f64,
    resets_at: Option<f64>,
) -> UsageWindowObservationWire {
    make_window(
        WEEKLY,
        used,
        at,
        None,
        resets_at,
        UsageSource::Probe,
        UsageVendorState::Allowed,
    )
}

/// Record `(seconds before NOW, used percent)` readings of a weekly window.
fn record_weekly(home: &Path, resets_at: Option<f64>, readings: &[(f64, f64)]) {
    for &(ago, used) in readings {
        record(home, 1, NOW - ago, weekly(used, NOW - ago, resets_at));
    }
}

pub(super) fn query(
    home: &Path,
    start_ts: f64,
    end_ts: f64,
    now: f64,
) -> ProviderUsageStatsQueryResponseWire {
    query_provider_usage_stats(home, base_request(start_ts, end_ts, now))
        .expect("usage stats query")
}

pub(super) fn only_window(
    response: ProviderUsageStatsQueryResponseWire,
) -> UsageStatsWindowWire {
    let mut windows = response.providers.into_iter().next().unwrap().windows;
    assert_eq!(windows.len(), 1);
    windows.remove(0)
}

fn window_for(home: &Path, range: f64) -> UsageStatsWindowWire {
    only_window(query(home, NOW - range, NOW, NOW))
}

fn burn_for(home: &Path, range: f64) -> UsageStatsBurnWire {
    window_for(home, range)
        .burn
        .expect("burn is always reported")
}

pub(super) fn rate(
    burn: &UsageStatsBurnWire,
    period: f64,
) -> &UsageStatsBurnRateWire {
    burn.rates
        .iter()
        .find(|rate| (rate.period_seconds - period).abs() < 1e-6)
        .unwrap_or_else(|| panic!("no {period}s rate in {:?}", burn.rates))
}

fn periods(burn: &UsageStatsBurnWire) -> Vec<f64> {
    burn.rates.iter().map(|rate| rate.period_seconds).collect()
}

pub(super) fn assert_close(actual: Option<f64>, expected: f64) {
    let actual = actual.expect("a measured value");
    assert!((actual - expected).abs() < 1e-6, "{actual} != {expected}");
}

fn state(burn: &UsageStatsBurnWire) -> UsageStatsBurnState {
    burn.outlook.as_ref().expect("live outlook").state
}

fn stored_cycle_burn(conn: &Connection) -> f64 {
    conn.query_row("SELECT burned_pp FROM usage_cycles", [], |row| row.get(0))
        .expect("one stored cycle")
}

#[test]
fn only_a_rise_above_the_running_peak_burns() {
    assert_eq!(steady_burn(&[35.0, 36.0, 35.0, 36.0, 35.0, 36.0]), 1.0);
    assert_eq!(steady_burn(&[20.0, 45.0, 44.0, 50.0]), 30.0);
    assert_eq!(steady_burn(&[90.0]), 0.0);
    assert_eq!(steady_burn(&[]), 0.0);
}

#[test]
fn rounding_noise_in_a_percentage_is_not_burn() {
    // Fractions scaled to percent, as the Claude collector stores them.
    let (exact, noisy) = (14.0, 14.000000000000002);
    assert!(noisy > exact);
    assert_eq!(steady_burn(&[exact, noisy, exact, noisy]), 0.0);
    assert_close(Some(steady_burn(&[exact, noisy, 15.0])), 1.0);
    let hours = [
        rollup(0.0, exact, noisy, exact),
        rollup(1.0, exact, noisy, noisy),
    ];
    let (rises, _) = rollup_rises(1, &hours);
    assert!(rises.iter().all(|rise| rise.burned == 0.0), "{rises:?}");
}

#[test]
fn unscheduled_drops_count_a_low_landing_but_not_a_correction() {
    // An early reset lands low, so what was used since then is new burn.
    assert_eq!(steady_burn(&[80.0, 14.0, 20.0]), 20.0);
    // A provider correction lands high and only re-bases the peak.
    assert_eq!(steady_burn(&[80.0, 40.0, 45.0]), 5.0);
    assert_eq!(steady_burn(&[80.0, 15.0, 20.0]), 5.0);
    // A smaller drop is flicker: the peak stays at 80.
    assert_eq!(steady_burn(&[80.0, 66.0, 80.0, 81.0]), 1.0);
}

#[test]
fn crossing_the_old_reset_counts_the_reading_even_without_a_drop() {
    let reset = NOW + HOUR;
    let after = NOW + 2.0 * HOUR;
    let next_reset = Some(reset + 7.0 * DAY);
    let before = reading(NOW, 20.0, Some(reset));
    // The sampling gap hides the drop to zero.
    let hidden = [before.clone(), reading(after, 25.0, next_reset)];
    assert_eq!(burn_of(&hidden), 25.0);
    let visible = [before.clone(), reading(after, 5.0, next_reset)];
    assert_eq!(burn_of(&visible), 5.0);
    // The reset instant itself belongs to the new period.
    let at_reset = [before.clone(), reading(reset, 25.0, next_reset)];
    assert_eq!(burn_of(&at_reset), 25.0);
    // Before the old reset, a new reset time alone is just a revision.
    let revised = [before, reading(reset - 1.0, 25.0, next_reset)];
    assert_eq!(burn_of(&revised), 5.0);
}

#[test]
fn a_moved_period_refills_only_when_usage_also_drops() {
    let reset = Some(NOW + 3.0 * DAY);
    let moved = Some(NOW + 7.0 * DAY);
    let dropped = [
        reading(NOW, 54.0, reset),
        reading(NOW + HOUR, 50.0, moved),
        reading(NOW + 2.0 * HOUR, 51.0, moved),
    ];
    assert_eq!(burn_of(&dropped), 51.0);
    let steady = [
        reading(NOW, 36.0, reset),
        reading(NOW + HOUR, 35.0, reset),
        reading(NOW + 2.0 * HOUR, 35.0, moved),
        reading(NOW + 3.0 * HOUR, 36.0, moved),
    ];
    assert_eq!(burn_of(&steady), 0.0);

    let mut restarted = [
        reading(NOW, 12.0, None),
        reading(NOW + HOUR, 4.0, None),
        reading(NOW + 2.0 * HOUR, 6.0, None),
    ];
    assert_eq!(burn_of(&restarted), 0.0);
    restarted[0].period_start = Some(NOW - DAY);
    restarted[1].period_start = Some(NOW);
    restarted[2].period_start = Some(NOW);
    assert_eq!(burn_of(&restarted), 6.0);
}

fn rollup(hour: f64, first: f64, max: f64, last: f64) -> RollupRow {
    RollupRow {
        bucket_ts: NOW + hour * HOUR,
        sample_count: 4,
        used_min: first.min(last),
        used_max: max,
        used_first: first,
        used_last: last,
        resets_at_last: Some(NOW + 30.0 * DAY),
        reset_count: 0,
        exhausted_count: 0,
        rejected_count: 0,
    }
}

#[test]
fn the_peak_carries_across_rollups_and_into_raw_samples() {
    let hourly = |rollups: &[RollupRow]| {
        let (rises, seed) = rollup_rises(1, rollups);
        assert!(rises
            .iter()
            .map(|r| r.at)
            .eq(rollups.iter().map(|r| r.bucket_ts)));
        let burned: Vec<f64> = rises.iter().map(|r| r.burned).collect();
        (burned, seed)
    };
    let rollups = [
        rollup(0.0, 30.0, 36.0, 35.0),
        rollup(1.0, 36.0, 36.0, 35.0),
        rollup(2.0, 35.0, 38.0, 37.0),
    ];
    let (burned, seed) = hourly(&rollups);
    assert_eq!(burned, [6.0, 0.0, 2.0]);
    let raw = [
        reading(NOW + 3.0 * HOUR, 38.0, Some(NOW + 30.0 * DAY)),
        reading(NOW + 4.0 * HOUR, 40.0, Some(NOW + 30.0 * DAY)),
    ];
    assert_eq!(total(&cumulative_burn(seed.as_ref(), &raw)), 2.0);

    // An hour with a reset keeps its estimate and resumes from its last value.
    let mut with_reset = rollup(1.0, 40.0, 60.0, 5.0);
    with_reset.reset_count = 1;
    let (burned, seed) = hourly(&[
        rollup(0.0, 30.0, 40.0, 40.0),
        with_reset,
        rollup(2.0, 6.0, 9.0, 9.0),
    ]);
    assert_eq!(burned, [10.0, 25.0, 4.0]);
    assert_eq!(seed.unwrap().peak, 9.0);
}

#[test]
fn period_ladder_follows_the_range() {
    let ladder = |span| {
        period_ladder(span, true)
            .into_iter()
            .map(|period| period / HOUR)
            .collect::<Vec<_>>()
    };
    let d = 24.0;
    for (range, expected) in [
        (1.0, vec![1.0]),
        (12.0, vec![1.0, 6.0, 12.0]),
        (d, vec![1.0, 6.0, d]),
        (3.0 * d, vec![1.0, 6.0, d, 3.0 * d]),
        (7.0 * d, vec![1.0, 6.0, d, 7.0 * d]),
        (8.0 * d, vec![1.0, 6.0, d, 8.0 * d]),
        (14.0 * d, vec![6.0, d, 7.0 * d, 14.0 * d]),
        (30.0 * d, vec![6.0, d, 7.0 * d, 30.0 * d]),
        (90.0 * d, vec![d, 7.0 * d, 30.0 * d, 90.0 * d]),
        // Exactly two thirds still counts; a second less does not.
        (9.0, vec![1.0, 6.0, 9.0]),
        (1.5, vec![1.0, 1.5]),
        (0.5, vec![0.5]),
    ] {
        assert_eq!(ladder(range * HOUR), expected, "range={range}h");
    }
    assert_eq!(period_ladder(9.0 * HOUR - 1.0, true).len(), 2);
    assert!(period_ladder(30.0 * MINUTE - 1.0, true).is_empty());
    assert_eq!(period_ladder(30.0 * DAY, false), vec![30.0 * DAY]);
}

#[test]
fn a_live_range_survives_rounding_and_loader_delay() {
    let start = NOW - 9.0 * HOUR;
    // The clock reads before the rounded-up end, or a little after it.
    for now in [NOW - 0.4, NOW, NOW + 0.4, NOW + 5.0] {
        let clock = BurnClock::new(start, NOW, now);
        assert!(clock.live, "now={now}");
        assert_eq!(clock.end_ts, NOW, "now={now}");
    }
    assert!(!BurnClock::new(start, NOW, NOW + HOUR).live);
    // A genuinely future end is capped at now.
    let future = BurnClock::new(start, NOW + DAY, NOW);
    assert!(future.live);
    assert_eq!(future.end_ts, NOW);

    let dir = tempdir().unwrap();
    record_weekly(
        dir.path(),
        Some(NOW + 3.0 * DAY),
        &[
            (20.0 * HOUR, 10.0),
            (9.0 * HOUR, 15.0),
            (6.0 * HOUR, 20.0),
            (MINUTE, 26.0),
        ],
    );
    for now in [NOW - 0.4, NOW + 0.4] {
        let burn = only_window(query(dir.path(), start, NOW, now)).burn;
        let burn = burn.unwrap();
        assert_eq!(periods(&burn), vec![HOUR, 6.0 * HOUR, 9.0 * HOUR]);
        assert_close(rate(&burn, 6.0 * HOUR).burned_percent, 6.0);
        assert_eq!(state(&burn), UsageStatsBurnState::RunsOut);
    }
}

#[test]
fn flicker_burns_once_everywhere_it_is_reported() {
    let dir = tempdir().unwrap();
    // 30%, then two sources that disagree by one point, then a last rise.
    let mut readings = vec![(24.0 * HOUR + 5.0 * MINUTE, 30.0)];
    for hour in (1..24).rev() {
        let used = if hour % 2 == 0 { 35.0 } else { 36.0 };
        readings.push((hour as f64 * HOUR + 5.0 * MINUTE, used));
    }
    readings.push((5.0 * MINUTE, 38.0));
    record_weekly(dir.path(), Some(NOW + 3.0 * DAY), &readings);

    let conn =
        Connection::open(provider_usage_history_path(dir.path())).unwrap();
    assert_eq!(stored_cycle_burn(&conn), 8.0);
    let max_jump: f64 = conn
        .query_row("SELECT max_jump_pp FROM usage_cycles", [], |row| row.get(0))
        .unwrap();
    assert_eq!(max_jump, 6.0);

    // Rows written by an older core counted every flicker.
    conn.execute("UPDATE usage_cycles SET burned_pp = 109", [])
        .unwrap();
    let window = window_for(dir.path(), DAY);
    assert_eq!(window.range_stats.burned_pp, 8.0);
    assert_eq!(window.cycles[0].burned_pp, 8.0);
    assert_eq!(window.pace.cycle_burned_pp, 8.0);
    let burn = window.burn.unwrap();
    assert_close(rate(&burn, HOUR).burned_percent, 2.0);
    assert_close(rate(&burn, 6.0 * HOUR).burned_percent, 2.0);
    assert_close(rate(&burn, DAY).burned_percent, 8.0);
    assert_close(rate(&burn, DAY).percent_per_day, 8.0);

    // A range that ends before the last rise rebuilds the cycle from samples.
    let end = NOW - HOUR;
    let past = only_window(query(dir.path(), NOW - DAY, end, NOW));
    assert_eq!(past.range_stats.burned_pp, 6.0);
    assert_eq!(past.cycles[0].burned_pp, 6.0);
    assert_eq!(past.pace.cycle_burned_pp, 6.0);
}

#[test]
fn a_reused_cycle_row_stores_growth_since_its_first_sample() {
    let dir = tempdir().unwrap();
    // An early reset that keeps its period start lands on the closed row.
    let (start, reset) = (NOW - DAY, NOW + 6.0 * DAY);
    for (ago, used) in [(5.0, 20.0), (4.0, 50.0), (3.0, 10.0), (2.0, 60.0)] {
        let at = NOW - ago * HOUR;
        let window = make_window(
            WEEKLY,
            used,
            at,
            Some(start),
            Some(reset),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        );
        record(dir.path(), 1, at, window);
    }
    let conn =
        Connection::open(provider_usage_history_path(dir.path())).unwrap();
    assert_eq!(stored_cycle_burn(&conn), 40.0);
    let window = window_for(dir.path(), DAY);
    assert_eq!(window.cycles[0].burned_pp, 40.0);
    // Range burn also counts what was used after the reset.
    assert_eq!(window.range_stats.burned_pp, 30.0 + 60.0);
}

#[test]
fn the_peak_before_the_range_seeds_every_period() {
    let reset = NOW + 3.0 * DAY;
    let record_edge = |home: &Path| {
        record_weekly(
            home,
            Some(reset),
            &[(75.0 * MINUTE, 36.0), (70.0 * MINUTE, 35.0)],
        );
        // A revised reset time starts a new stored cycle but not a new peak.
        record_weekly(
            home,
            Some(reset + HOUR),
            &[
                (65.0 * MINUTE, 35.0),
                (57.0 * MINUTE, 35.0),
                (30.0 * MINUTE, 36.0),
                (3.0 * MINUTE, 39.0),
            ],
        );
    };
    let assert_hour = |burn: &UsageStatsBurnWire| {
        let hour = rate(burn, HOUR);
        assert_close(hour.burned_percent, 3.0);
        assert_close(hour.observed_seconds, 54.0 * MINUTE);
        assert_close(hour.percent_per_day, 80.0);
    };

    let short = tempdir().unwrap();
    record_edge(short.path());
    let window = window_for(short.path(), HOUR);
    assert_eq!(window.range_stats.burned_pp, 3.0);
    assert_hour(window.burn.as_ref().unwrap());

    let long = tempdir().unwrap();
    record_weekly(long.path(), Some(reset), &[(13.0 * HOUR, 30.0)]);
    record_edge(long.path());
    let window = window_for(long.path(), 12.0 * HOUR);
    assert_eq!(window.range_stats.burned_pp, 9.0);
    assert_hour(window.burn.as_ref().unwrap());
}

#[test]
fn a_reset_before_the_range_adds_no_burn_inside_it() {
    let dir = tempdir().unwrap();
    let reset = NOW - 2.0 * HOUR;
    record_weekly(dir.path(), Some(reset), &[(3.0 * HOUR, 80.0)]);
    record_weekly(
        dir.path(),
        Some(reset + 7.0 * DAY),
        &[(50.0 * MINUTE, 4.0), (5.0 * MINUTE, 10.0)],
    );
    let window = window_for(dir.path(), HOUR);
    assert_eq!(window.range_stats.burned_pp, 6.0);
    assert_eq!(window.range_stats.reset_count, 0);
    assert_close(rate(&window.burn.unwrap(), HOUR).burned_percent, 6.0);
    assert_eq!(
        window_for(dir.path(), 4.0 * HOUR).range_stats.burned_pp,
        10.0
    );
}

#[test]
fn rates_need_a_reading_near_both_period_endpoints() {
    // A quarter of the six-hour period is 90 minutes.
    let six_hour_rate = |baseline_ago: f64, last_ago: f64| {
        let dir = tempdir().unwrap();
        record_weekly(
            dir.path(),
            Some(NOW + 3.0 * DAY),
            &[(12.0 * HOUR, 5.0), (baseline_ago, 10.0), (last_ago, 20.0)],
        );
        rate(&burn_for(dir.path(), 12.0 * HOUR), 6.0 * HOUR).clone()
    };
    let quarter = 1.5 * HOUR;
    for baseline_ago in [6.0 * HOUR + quarter, 6.0 * HOUR - quarter] {
        let covered = six_hour_rate(baseline_ago, quarter);
        assert_close(covered.burned_percent, 10.0);
        assert_close(covered.observed_seconds, baseline_ago - quarter);
    }
    for (baseline_ago, last_ago) in [
        (6.0 * HOUR + quarter + 1.0, quarter),
        (6.0 * HOUR - quarter - 1.0, quarter),
        (6.0 * HOUR, quarter + 1.0),
    ] {
        let missing = six_hour_rate(baseline_ago, last_ago);
        assert_eq!(missing.percent_per_day, None, "{baseline_ago}/{last_ago}");
        assert_eq!(missing.burned_percent, None);
        assert_eq!(missing.observed_seconds, None);
        assert_eq!(missing.budget_ratio, None);
        assert!(!missing.coarse);
    }
}

#[test]
fn small_burn_is_coarse_and_measured_zero_is_not() {
    let hour_rate = |last_used: f64| {
        let dir = tempdir().unwrap();
        record_weekly(
            dir.path(),
            Some(NOW + 3.0 * DAY),
            &[(HOUR, 10.0), (MINUTE, last_used)],
        );
        rate(&burn_for(dir.path(), HOUR), HOUR).clone()
    };
    assert!(hour_rate(11.0).coarse);
    assert!(hour_rate(11.9).coarse);
    assert!(!hour_rate(12.0).coarse);
    let flat = hour_rate(10.0);
    assert_eq!(flat.percent_per_day, Some(0.0));
    assert_eq!(flat.budget_ratio, Some(0.0));
    assert!(!flat.coarse);
}

#[test]
fn retained_history_shortens_the_range() {
    let dir = tempdir().unwrap();
    record_weekly(
        dir.path(),
        Some(NOW + 3.0 * DAY),
        &[(4.0 * DAY, 0.0), (DAY, 20.0), (HOUR, 30.0), (MINUTE, 36.0)],
    );
    let burn = burn_for(dir.path(), 7.0 * DAY);
    assert_eq!(periods(&burn), vec![HOUR, 6.0 * HOUR, DAY, 4.0 * DAY]);
    let all = burn_for(dir.path(), NOW);
    assert_eq!(periods(&all), periods(&burn));

    // Missing samples at the end never move the endpoint.
    let stale = tempdir().unwrap();
    record_weekly(
        stale.path(),
        Some(NOW + 3.0 * DAY),
        &[(4.0 * DAY, 0.0), (2.0 * DAY, 20.0)],
    );
    let burn = burn_for(stale.path(), 7.0 * DAY);
    assert_eq!(periods(&burn), vec![HOUR, 6.0 * HOUR, DAY, 4.0 * DAY]);
    assert!(burn.rates.iter().all(|rate| rate.percent_per_day.is_none()));
    assert_eq!(state(&burn), UsageStatsBurnState::Unknown);

    let young = tempdir().unwrap();
    record_weekly(
        young.path(),
        Some(NOW + 3.0 * DAY),
        &[(30.0 * MINUTE - 1.0, 5.0), (MINUTE, 9.0)],
    );
    let burn = burn_for(young.path(), DAY);
    assert!(burn.rates.is_empty());
    assert_eq!(state(&burn), UsageStatsBurnState::Unknown);
}

#[test]
fn rollups_feed_range_totals_but_never_rates() {
    let dir = tempdir().unwrap();
    let old = 30.0 * HOUR;
    let reset = Some(NOW + 3.0 * DAY);
    record_weekly(
        dir.path(),
        reset,
        &[
            (old, 30.0),
            (old - MINUTE, 36.0),
            (old - 2.0 * MINUTE, 35.0),
        ],
    );
    prune_provider_usage_history(dir.path(), 1, NOW).unwrap();
    let end = NOW - 24.0 * HOUR;
    let past = only_window(query(dir.path(), NOW - 2.0 * DAY, end, NOW));
    assert_eq!(past.range_stats.burned_pp, 6.0);
    assert!(past.burn.unwrap().rates.is_empty());

    record_weekly(
        dir.path(),
        reset,
        &[(3.0 * HOUR, 36.0), (HOUR, 35.0), (MINUTE, 37.0)],
    );
    let window = window_for(dir.path(), 2.0 * DAY);
    assert_eq!(window.range_stats.burned_pp, 7.0);
    let burn = window.burn.unwrap();
    assert_eq!(periods(&burn), vec![HOUR, 3.0 * HOUR]);
    assert_close(rate(&burn, 3.0 * HOUR).burned_percent, 1.0);
}

const CLIMB: [(f64, f64); 4] = [
    (24.0 * HOUR, 40.0),
    (6.0 * HOUR, 52.0),
    (HOUR, 60.0),
    (MINUTE, 64.0),
];

#[test]
fn the_day_rate_projects_whether_the_allowance_lasts() {
    let observed_days = (DAY - MINUTE) / DAY;
    let per_day = 24.0 / observed_days;
    let empty_ts = NOW + 36.0 / per_day * DAY;

    let short = tempdir().unwrap();
    record_weekly(short.path(), Some(NOW + 3.0 * DAY), &CLIMB);
    let burn = burn_for(short.path(), 7.0 * DAY);
    let outlook = burn.outlook.clone().unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::RunsOut);
    assert_eq!(outlook.basis_period_seconds, Some(DAY));
    assert_eq!(outlook.reset_ts, Some(NOW + 3.0 * DAY));
    assert_eq!(outlook.idle_seconds, None);
    assert_close(outlook.projected_exhaustion_ts, empty_ts);
    assert_close(outlook.projected_used_at_reset, 100.0);
    assert_close(burn.sustainable_percent_per_day, 12.0);
    assert_close(rate(&burn, DAY).budget_ratio, per_day / 12.0);

    let lasting = tempdir().unwrap();
    record_weekly(lasting.path(), Some(NOW + DAY), &CLIMB);
    let outlook = burn_for(lasting.path(), 7.0 * DAY).outlook.unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::Lasts);
    assert_eq!(outlook.projected_exhaustion_ts, None);
    assert_close(outlook.projected_used_at_reset, 64.0 + per_day);

    // Emptying exactly at the reset still lasts.
    let exact = tempdir().unwrap();
    record_weekly(exact.path(), Some(empty_ts), &CLIMB);
    let burn = burn_for(exact.path(), 7.0 * DAY);
    assert_eq!(state(&burn), UsageStatsBurnState::Lasts);
    assert_close(rate(&burn, DAY).budget_ratio, 1.0);

    // Without a reset time a positive rate still empties the window.
    let open = tempdir().unwrap();
    record_weekly(open.path(), None, &CLIMB);
    let burn = burn_for(open.path(), 7.0 * DAY);
    let outlook = burn.outlook.clone().unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::RunsOut);
    assert_close(outlook.projected_exhaustion_ts, empty_ts);
    assert_eq!(outlook.projected_used_at_reset, None);
    assert_eq!(burn.sustainable_percent_per_day, None);
    assert!(burn.rates.iter().all(|rate| rate.budget_ratio.is_none()));
}

#[test]
fn a_zero_rate_lasts_only_until_a_known_reset() {
    // Two readings a day apart cover 24h but not the six-hour idle check.
    let flat = [(24.0 * HOUR, 40.0), (MINUTE, 40.0)];
    for (reset, expected) in [
        (Some(NOW + DAY), UsageStatsBurnState::Lasts),
        (None, UsageStatsBurnState::Unknown),
    ] {
        let dir = tempdir().unwrap();
        record_weekly(dir.path(), reset, &flat);
        let burn = burn_for(dir.path(), DAY);
        assert_eq!(rate(&burn, DAY).percent_per_day, Some(0.0));
        assert_eq!(state(&burn), expected);
        assert_eq!(burn.outlook.unwrap().projected_exhaustion_ts, None);
    }
}

#[test]
fn an_unknown_basis_projects_nothing() {
    let dir = tempdir().unwrap();
    record_weekly(
        dir.path(),
        Some(NOW + 3.0 * DAY),
        &[(7.0 * DAY, 1.0), (HOUR, 20.0), (MINUTE, 22.0)],
    );
    let burn = burn_for(dir.path(), 7.0 * DAY);
    assert_eq!(rate(&burn, DAY).percent_per_day, None);
    assert!(rate(&burn, HOUR).percent_per_day.is_some());
    let outlook = burn.outlook.unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::Unknown);
    assert_eq!(outlook.basis_period_seconds, None);
    assert_eq!(outlook.projected_exhaustion_ts, None);
    assert_eq!(outlook.projected_used_at_reset, None);
}

const STOPPED: [(f64, f64); 5] = [
    (24.0 * HOUR, 10.0),
    (9.0 * HOUR, 40.0),
    (6.0 * HOUR, 40.0),
    (HOUR, 39.0),
    (MINUTE, 40.0),
];

#[test]
fn idle_keeps_the_projection_it_outranks() {
    let dir = tempdir().unwrap();
    record_weekly(dir.path(), Some(NOW + 5.0 * DAY), &STOPPED);
    let per_day = 30.0 * DAY / (DAY - MINUTE);
    let outlook = burn_for(dir.path(), 7.0 * DAY).outlook.unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::Idle);
    assert_close(outlook.idle_seconds, 9.0 * HOUR - MINUTE);
    assert_eq!(outlook.basis_period_seconds, Some(DAY));
    assert_close(outlook.projected_exhaustion_ts, NOW + 60.0 / per_day * DAY);

    // A range shorter than six hours is its own threshold, and idle time still
    // reaches back to the last rise before it.
    let outlook = burn_for(dir.path(), HOUR).outlook.unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::Idle);
    assert_close(outlook.idle_seconds, 9.0 * HOUR - MINUTE);
    assert_eq!(outlook.projected_exhaustion_ts, None);
    assert_close(outlook.projected_used_at_reset, 40.0);

    // Silence alone is not idleness.
    let silent = tempdir().unwrap();
    record_weekly(silent.path(), Some(NOW + 5.0 * DAY), &STOPPED[..2]);
    let burn = burn_for(silent.path(), 7.0 * DAY);
    assert_eq!(state(&burn), UsageStatsBurnState::Unknown);
}

#[test]
fn used_up_outranks_idle_until_the_reset_passes() {
    let reset = NOW + HOUR;
    let full = [(24.0 * HOUR, 100.0), (6.0 * HOUR, 100.0), (MINUTE, 100.0)];
    let dir = tempdir().unwrap();
    record_weekly(dir.path(), Some(reset), &full);
    let burn = burn_for(dir.path(), DAY);
    let outlook = burn.outlook.clone().unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::UsedUp);
    assert_eq!(outlook.reset_ts, Some(reset));
    assert_eq!(outlook.idle_seconds, None);
    assert_eq!(outlook.projected_exhaustion_ts, None);
    // Nothing is left, so there is no budget to compare with.
    assert_eq!(burn.sustainable_percent_per_day, Some(0.0));
    assert!(burn.rates.iter().all(|rate| rate.budget_ratio.is_none()));

    let rejected = tempdir().unwrap();
    let mut window = weekly(80.0, NOW - MINUTE, Some(reset));
    window.vendor_state = UsageVendorState::Rejected;
    record(rejected.path(), 1, NOW - MINUTE, window);
    let burn = burn_for(rejected.path(), DAY);
    assert_eq!(state(&burn), UsageStatsBurnState::UsedUp);

    // Past its reset, that reading says nothing about the new allowance.
    let later = reset + 10.0 * MINUTE;
    for home in [dir.path(), rejected.path()] {
        let window = only_window(query(home, later - HOUR, later, later));
        let burn = window.burn.unwrap();
        let outlook = burn.outlook.clone().unwrap();
        assert_eq!(outlook.state, UsageStatsBurnState::Unknown);
        assert_eq!(outlook.reset_ts, None);
        assert_eq!(burn.sustainable_percent_per_day, None);
    }
}

#[test]
fn an_expired_reset_suppresses_projections_and_budgets() {
    let dir = tempdir().unwrap();
    record_weekly(dir.path(), Some(NOW - 1.0), &CLIMB);
    let burn = burn_for(dir.path(), DAY);
    assert!(rate(&burn, DAY).percent_per_day.is_some());
    assert!(burn.rates.iter().all(|rate| rate.budget_ratio.is_none()));
    let outlook = burn.outlook.unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::Unknown);
    assert_eq!(outlook.basis_period_seconds, None);
    assert_eq!(outlook.projected_exhaustion_ts, None);
    assert_eq!(outlook.projected_used_at_reset, None);
}

#[test]
fn a_session_window_projects_from_its_shortest_period() {
    let session = |readings: &[(f64, f64)]| {
        let dir = tempdir().unwrap();
        for &(ago, used) in readings {
            let at = NOW - ago;
            let window = make_window(
                "session",
                used,
                at,
                Some(NOW - 2.0 * HOUR),
                Some(NOW + 3.0 * HOUR),
                UsageSource::Probe,
                UsageVendorState::Allowed,
            );
            record(dir.path(), 1, at, window);
        }
        burn_for(dir.path(), DAY)
    };
    let busy = session(&[(2.0 * HOUR, 0.0), (HOUR, 10.0), (MINUTE, 20.0)]);
    assert_eq!(periods(&busy), vec![HOUR, 2.0 * HOUR]);
    let outlook = busy.outlook.unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::Lasts);
    assert_eq!(outlook.basis_period_seconds, Some(HOUR));
    let per_hour = 10.0 * HOUR / (HOUR - MINUTE);
    assert_close(outlook.projected_used_at_reset, 20.0 + 3.0 * per_hour);

    // One quiet hour is enough to call a five-hour window idle.
    let quiet = session(&[(2.0 * HOUR, 0.0), (HOUR, 10.0), (MINUTE, 10.0)]);
    let outlook = quiet.outlook.unwrap();
    assert_eq!(outlook.state, UsageStatsBurnState::Idle);
    assert_close(outlook.idle_seconds, HOUR - MINUTE);
}

#[test]
fn a_past_range_reports_its_own_account_and_no_outlook() {
    let dir = tempdir().unwrap();
    let reset = Some(NOW + 3.0 * DAY);
    for (ago, used) in [(10.0, 0.0), (9.0, 10.0), (8.0, 30.0)] {
        let at = NOW - ago * DAY;
        record(dir.path(), 1, at, weekly(used, at, Some(NOW - 7.0 * DAY)));
    }
    // A later account overlaps the range's window key and is used up today.
    for (ago, used) in [(5.0, 50.0), (0.01, 100.0)] {
        let at = NOW - ago * DAY;
        record(dir.path(), 2, at, weekly(used, at, reset));
    }
    let end = NOW - 8.0 * DAY + 1.0;
    let past = only_window(query(dir.path(), NOW - 10.0 * DAY, end, NOW));
    let burn = past.burn.unwrap();
    assert_eq!(periods(&burn), vec![2.0 * DAY + 1.0]);
    assert_close(burn.rates[0].burned_percent, 30.0);
    assert_close(burn.rates[0].percent_per_day, 15.0);
    assert_eq!(burn.rates[0].budget_ratio, None);
    assert_eq!(burn.sustainable_percent_per_day, None);
    assert_eq!(burn.outlook, None);

    // Range totals still add the independent accounts together.
    let all = window_for(dir.path(), 11.0 * DAY);
    assert_eq!(all.range_stats.burned_pp, 30.0 + 50.0);
    assert_eq!(state(&all.burn.unwrap()), UsageStatsBurnState::UsedUp);
}

#[test]
fn a_cold_start_reports_only_what_the_live_reading_supports() {
    let dir = tempdir().unwrap();
    record_weekly(dir.path(), Some(NOW + 2.0 * DAY), &[(MINUTE, 40.0)]);
    std::fs::remove_file(provider_usage_history_path(dir.path())).unwrap();
    let response = query(dir.path(), NOW - DAY, NOW, NOW);
    assert!(!response.coverage.store_exists);
    let burn = only_window(response).burn.unwrap();
    assert!(burn.rates.is_empty());
    assert_close(burn.sustainable_percent_per_day, 30.0);
    assert_eq!(state(&burn), UsageStatsBurnState::Unknown);
}

#[test]
fn responses_without_burn_still_deserialize() {
    let dir = tempdir().unwrap();
    record_weekly(dir.path(), Some(NOW + 3.0 * DAY), &CLIMB);
    let response = query(dir.path(), NOW - DAY, NOW, NOW);
    let mut value = serde_json::to_value(&response).unwrap();
    let window = value["providers"][0]["windows"][0].as_object_mut().unwrap();
    assert!(window["burn"]["outlook"]["state"].is_string());
    window.remove("burn").unwrap();
    for bin in window["bins"].as_array_mut().unwrap() {
        bin.as_object_mut()
            .unwrap()
            .remove("burned_percent")
            .unwrap();
    }
    let old: ProviderUsageStatsQueryResponseWire =
        serde_json::from_value(value).unwrap();
    let old = only_window(old);
    assert_eq!(old.burn, None);
    assert!(old.bins.iter().all(|bin| bin.burned_percent == 0.0));
}
