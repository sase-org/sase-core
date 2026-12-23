use std::path::Path;

use tempfile::tempdir;

use super::burn_tests::{assert_close, only_window, query, record, WEEKLY};
use super::query_tests::make_window;
use super::{prune_provider_usage_history, UsageStatsWindowWire};
use crate::provider_usage::{UsageSource, UsageVendorState};

const NOW: f64 = 1_800_000_000.0;
const MINUTE: f64 = 60.0;
const HOUR: f64 = 60.0;
const DAY: f64 = 24.0 * HOUR;
/// A weekly reset that no reading here reaches.
const RESET: f64 = NOW + 3.0 * DAY * MINUTE;

/// Record `(minutes before NOW, used percent, reset time)` readings.
fn record_readings(home: &Path, generation: u64, readings: &[(f64, f64, f64)]) {
    for &(minutes, used, resets_at) in readings {
        let at = NOW - minutes * MINUTE;
        let window = make_window(
            WEEKLY,
            used,
            at,
            None,
            Some(resets_at),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        );
        record(home, generation, at, window);
    }
}

/// The window from `from` to `to` minutes before NOW, whose grids must each
/// add up to the range total.
fn window_between(home: &Path, from: f64, to: f64) -> UsageStatsWindowWire {
    let (start, end) = (NOW - from * MINUTE, NOW - to * MINUTE);
    let window = only_window(query(home, start, end, NOW));
    let variants = window.bin_variants.values().map(|variant| &variant.bins);
    for bins in variants.chain([&window.bins]) {
        let sum = bins.iter().map(|bin| bin.burned_percent).sum();
        assert_close(Some(sum), window.range_stats.burned_pp);
        assert!(bins.iter().all(|bin| bin.burned_percent >= 0.0));
    }
    window
}

/// `(minutes from the range start, burn)` of each canonical bin that burned.
fn burned_bins(window: &UsageStatsWindowWire) -> Vec<(f64, f64)> {
    let start = window.bins[0].start_ts;
    window
        .bins
        .iter()
        .filter(|bin| bin.burned_percent != 0.0)
        .map(|bin| ((bin.start_ts - start) / MINUTE, bin.burned_percent))
        .collect()
}

#[test]
fn a_rise_lands_in_the_bin_of_its_later_reading() {
    let dir = tempdir().unwrap();
    record_readings(
        dir.path(),
        1,
        &[
            (25.0 * HOUR, 30.0, RESET),
            (20.0 * HOUR, 36.0, RESET),
            // Flicker below the running peak burns nothing.
            (19.0 * HOUR, 35.0, RESET),
            (10.0 * HOUR, 36.0, RESET),
            (10.0 * HOUR - 10.0, 40.0, RESET),
            (1.0, 45.0, RESET),
        ],
    );
    let window = window_between(dir.path(), DAY, 0.0);
    assert_eq!(window.bins.len(), 96);
    let burned = [(240.0, 6.0), (840.0, 4.0), (1425.0, 5.0)];
    assert_eq!(burned_bins(&window), burned);

    // The 15-cell grid groups seven bins, so its last cell holds only five.
    let coarse = &window.bin_variants["15"].bins;
    let burned: Vec<f64> = coarse.iter().map(|b| b.burned_percent).collect();
    assert_eq!(coarse.len(), 14);
    assert_eq!((burned[2], burned[8], burned[13]), (6.0, 4.0, 5.0));
}

#[test]
fn rollups_burn_in_their_own_hour_and_seed_the_raw_readings() {
    let dir = tempdir().unwrap();
    let home = dir.path();
    record_readings(
        home,
        1,
        &[
            (30.0 * HOUR, 30.0, RESET),
            (30.0 * HOUR - 20.0, 36.0, RESET),
            (29.0 * HOUR, 35.0, RESET),
            (28.0 * HOUR, 41.0, RESET),
        ],
    );
    prune_provider_usage_history(home, 1, NOW).unwrap();
    let rollups_only = window_between(home, 2.0 * DAY, DAY);
    assert_eq!(rollups_only.range_stats.sample_count, 4);
    assert_eq!(rollups_only.range_stats.probe_sample_count, 0);
    assert_eq!(burned_bins(&rollups_only), [(1080.0, 6.0), (1200.0, 5.0)]);

    record_readings(
        home,
        1,
        &[(3.0 * HOUR, 43.0, RESET), (2.0 * HOUR, 44.0, RESET)],
    );
    let mixed = window_between(home, 2.0 * DAY, 0.0);
    assert_eq!(
        burned_bins(&mixed),
        [(1080.0, 6.0), (1200.0, 5.0), (2700.0, 2.0), (2760.0, 1.0)]
    );

    // Wherever the range cuts the history, and however its bins divide it.
    for from in [2.5 * HOUR, 7.3 * HOUR, 28.5 * HOUR, 29.7 * HOUR, 90.0 * DAY] {
        window_between(home, from, 0.0);
        window_between(home, from, 2.2 * HOUR);
    }
    let all_time = window_between(home, NOW / MINUTE, 0.0);
    assert_close(Some(all_time.range_stats.burned_pp), 14.0);
}

#[test]
fn an_hour_with_a_reset_keeps_its_whole_estimate_in_one_bin() {
    let dir = tempdir().unwrap();
    let reset = NOW - 29.5 * HOUR * MINUTE;
    let next = reset + 7.0 * DAY * MINUTE;
    record_readings(
        dir.path(),
        1,
        &[
            (30.0 * HOUR, 60.0, reset),
            (30.0 * HOUR - 20.0, 70.0, reset),
            (29.0 * HOUR + 10.0, 5.0, next),
            (28.0 * HOUR, 9.0, next),
        ],
    );
    prune_provider_usage_history(dir.path(), 1, NOW).unwrap();
    let window = window_between(dir.path(), 2.0 * DAY, DAY);
    assert_eq!(window.range_stats.reset_count, 1);
    assert_eq!(burned_bins(&window), [(1080.0, 15.0), (1200.0, 4.0)]);
}

#[test]
fn accounts_that_share_a_window_add_up_in_one_bin() {
    let dir = tempdir().unwrap();
    record_readings(
        dir.path(),
        1,
        &[(10.0 * HOUR, 10.0, RESET), (8.0 * HOUR, 20.0, RESET)],
    );
    record_readings(
        dir.path(),
        2,
        &[
            (8.0 * HOUR - 5.0, 50.0, RESET),
            (8.0 * HOUR - 10.0, 55.0, RESET),
            (HOUR, 57.0, RESET),
        ],
    );
    let window = window_between(dir.path(), DAY, 0.0);
    assert_eq!(burned_bins(&window), [(960.0, 15.0), (1380.0, 2.0)]);
}

#[test]
fn a_reset_on_a_bin_edge_burns_in_the_bin_it_opens() {
    let dir = tempdir().unwrap();
    let reset = NOW - 12.0 * HOUR * MINUTE;
    let next = reset + 7.0 * DAY * MINUTE;
    record_readings(
        dir.path(),
        1,
        &[
            (13.0 * HOUR, 80.0, reset),
            (12.0 * HOUR + 1.0, 85.0, reset),
            (12.0 * HOUR, 3.0, next),
            (11.0 * HOUR, 7.0, next),
        ],
    );
    let window = window_between(dir.path(), DAY, 0.0);
    let burned = [(705.0, 5.0), (720.0, 3.0), (780.0, 4.0)];
    assert_eq!(burned_bins(&window), burned);
    let resets: Vec<f64> = window
        .bins
        .iter()
        .filter(|bin| bin.reset_count > 0)
        .map(|bin| bin.start_ts)
        .collect();
    assert_eq!(resets, [reset]);
}

#[test]
fn a_refill_before_the_range_burns_in_none_of_its_bins() {
    let dir = tempdir().unwrap();
    let reset = NOW - 2.0 * HOUR * MINUTE;
    let next = reset + 7.0 * DAY * MINUTE;
    record_readings(
        dir.path(),
        1,
        &[
            (3.0 * HOUR, 80.0, reset),
            (50.0, 4.0, next),
            (5.0, 10.0, next),
        ],
    );
    let after = window_between(dir.path(), HOUR, 0.0);
    assert_eq!(burned_bins(&after), [(55.0, 6.0)]);
    // A range that contains the refill counts what was used since it.
    let around = window_between(dir.path(), 4.0 * HOUR, 0.0);
    assert_eq!(burned_bins(&around), [(190.0, 4.0), (235.0, 6.0)]);
}

#[test]
fn a_retracted_reading_burns_in_no_bin() {
    let dir = tempdir().unwrap();
    let false_reset = NOW + 6.0 * DAY * MINUTE;
    record_readings(
        dir.path(),
        1,
        &[
            (182.0, 87.0, RESET),
            (180.0, 0.0, false_reset),
            (175.0, 88.0, RESET),
        ],
    );
    let window = window_between(dir.path(), 5.0 * HOUR, 0.0);
    assert_eq!(burned_bins(&window), [(125.0, 1.0)]);
    window_between(dir.path(), 5.0 * HOUR, 178.0);
    window_between(dir.path(), 178.0, 0.0);
}

#[test]
fn a_window_without_history_burns_nothing() {
    let dir = tempdir().unwrap();
    record_readings(dir.path(), 1, &[(1.0, 40.0, RESET)]);
    std::fs::remove_file(super::provider_usage_history_path(dir.path()))
        .unwrap();
    let window = window_between(dir.path(), DAY, 0.0);
    assert_eq!(window.bins.len(), 96);
    assert_eq!(burned_bins(&window), []);
}
