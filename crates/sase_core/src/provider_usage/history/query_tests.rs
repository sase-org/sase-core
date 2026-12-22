use std::fs;
use std::path::Path;

use tempfile::tempdir;

use super::schema::open_history_store;
use super::{
    provider_usage_history_path, prune_provider_usage_history,
    query_provider_usage_stats, ProviderUsageStatsError,
    ProviderUsageStatsQueryRequestWire, ProviderUsageStatsQueryResponseWire,
    UsageStatsPaceState, UsageStatsProviderWire, UsageStatsWindowWire,
    PROVIDER_USAGE_HISTORY_SCHEMA_VERSION,
    PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION,
};
use crate::provider_usage::{
    record_provider_usage_observation_with_history,
    ProviderUsageObservationWire, UsageApplicabilityWire,
    UsageCollectionOutcome, UsageCompleteness, UsageSource, UsageVendorState,
    UsageWindowObservationWire, DEFAULT_USAGE_CADENCE_SECONDS,
    DEFAULT_USAGE_CRITICAL_PERCENT, DEFAULT_USAGE_HISTORY_DAYS,
    DEFAULT_USAGE_WARN_PERCENT, PROVIDER_USAGE_OBSERVATION_SCHEMA_VERSION,
};

const NOW: f64 = 1_800_000_000.0;
const HOUR: f64 = 3_600.0;
const DAY: f64 = 86_400.0;

pub(super) fn base_request(
    start_ts: f64,
    end_ts: f64,
    now: f64,
) -> ProviderUsageStatsQueryRequestWire {
    ProviderUsageStatsQueryRequestWire {
        schema_version: PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION,
        start_ts,
        end_ts,
        now: Some(now),
        cadence_seconds: DEFAULT_USAGE_CADENCE_SECONDS,
        warn_percent: DEFAULT_USAGE_WARN_PERCENT,
        critical_percent: DEFAULT_USAGE_CRITICAL_PERCENT,
        provider_min_intervals: None,
        history_days: DEFAULT_USAGE_HISTORY_DAYS,
        providers: None,
        windows: None,
    }
}

pub(super) fn make_window(
    key: &str,
    used_percent: f64,
    observed_at: f64,
    period_start: Option<f64>,
    resets_at: Option<f64>,
    source: UsageSource,
    vendor_state: UsageVendorState,
) -> UsageWindowObservationWire {
    UsageWindowObservationWire {
        key: key.to_string(),
        label: format!("{key} limit"),
        used_percent,
        resets_at,
        duration_seconds: match (period_start, resets_at) {
            (Some(start), Some(end)) => Some(end - start),
            _ => None,
        },
        period_start,
        applicability: UsageApplicabilityWire::Account,
        observed_at,
        source,
        vendor_state,
    }
}

fn record_obs(
    home: &Path,
    provider: &str,
    now: f64,
    windows: Vec<UsageWindowObservationWire>,
) {
    let obs = ProviderUsageObservationWire {
        schema_version: PROVIDER_USAGE_OBSERVATION_SCHEMA_VERSION,
        provider: provider.to_string(),
        context_id: format!("ctx-{provider}"),
        account_generation: 1,
        ordering_token: now,
        received_at: now + 1.0,
        source: UsageSource::Probe,
        outcome: UsageCollectionOutcome::Ok,
        reason_code: None,
        retry_after_seconds: None,
        diagnostic: None,
        completeness: UsageCompleteness::Complete,
        authoritative_empty: false,
        account_mode: Some("subscription".to_string()),
        plan: Some("max".to_string()),
        windows,
    };
    record_provider_usage_observation_with_history(
        home,
        obs,
        now,
        Some(DEFAULT_USAGE_HISTORY_DAYS),
    )
    .expect("record observation with history");
}

fn find_provider<'a>(
    resp: &'a ProviderUsageStatsQueryResponseWire,
    provider: &str,
) -> &'a UsageStatsProviderWire {
    resp.providers
        .iter()
        .find(|item| item.provider == provider)
        .expect("provider present")
}

fn find_window<'a>(
    provider: &'a UsageStatsProviderWire,
    key: &str,
) -> &'a UsageStatsWindowWire {
    provider
        .windows
        .iter()
        .find(|item| item.key == key)
        .expect("window present")
}

#[test]
fn cold_start_missing_home_creates_zero_files() {
    let dir = tempdir().unwrap();
    let missing_home = dir.path().join("nonexistent-sase-home");
    let resp = query_provider_usage_stats(
        &missing_home,
        base_request(NOW - 7.0 * DAY, NOW, NOW),
    )
    .expect("cold start query succeeds");

    assert!(!missing_home.exists());
    assert!(!resp.coverage.store_exists);
    assert!(resp.providers.is_empty());
    assert!(!resp.range.all_time);
    assert!(resp.range.total_bins > 0 && resp.range.total_bins <= 120);
}

#[test]
fn cold_start_all_time_and_invalid_schema_version() {
    let dir = tempdir().unwrap();
    let empty_resp =
        query_provider_usage_stats(dir.path(), base_request(0.0, NOW, NOW))
            .expect("all-time cold start succeeds");
    assert!(empty_resp.range.all_time);
    assert_eq!(empty_resp.range.total_bins, 0);
    assert!(!empty_resp.coverage.store_exists);

    let mut bad_req = base_request(NOW - DAY, NOW, NOW);
    bad_req.schema_version = PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION + 1;
    let err = query_provider_usage_stats(dir.path(), bad_req).unwrap_err();
    assert!(matches!(err, ProviderUsageStatsError::Validation(_)));
}

#[test]
fn read_only_query_rejects_corrupt_and_future_schema_without_mutation() {
    let dir = tempdir().unwrap();
    let db_path = provider_usage_history_path(dir.path());
    fs::create_dir_all(db_path.parent().unwrap()).unwrap();
    fs::write(&db_path, b"").unwrap();
    let err = query_provider_usage_stats(
        dir.path(),
        base_request(NOW - DAY, NOW, NOW),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        ProviderUsageStatsError::Sqlite(_)
            | ProviderUsageStatsError::UnsupportedHistorySchema { .. }
    ));
    assert_eq!(fs::read(&db_path).unwrap().len(), 0);
    assert!(!Path::new(&format!("{}-wal", db_path.display())).exists());
    assert!(!Path::new(&format!("{}-shm", db_path.display())).exists());

    fs::remove_file(&db_path).unwrap();
    let conn = open_history_store(dir.path()).unwrap();
    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value) VALUES ('schema_version', ?1)",
        rusqlite::params![(PROVIDER_USAGE_HISTORY_SCHEMA_VERSION + 1).to_string()],
    )
    .unwrap();
    drop(conn);

    let err = query_provider_usage_stats(
        dir.path(),
        base_request(NOW - DAY, NOW, NOW),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        ProviderUsageStatsError::UnsupportedHistorySchema { actual, supported }
            if actual == PROVIDER_USAGE_HISTORY_SCHEMA_VERSION + 1
                && supported == PROVIDER_USAGE_HISTORY_SCHEMA_VERSION
    ));
}

#[test]
fn bin_grids_and_coarsened_variants_preserve_peaks_across_all_horizons() {
    let dir = tempdir().unwrap();
    let t0 = NOW - 4.0 * HOUR;
    record_obs(
        dir.path(),
        "claude",
        t0,
        vec![make_window(
            "five_hour",
            12.0,
            t0,
            Some(t0 - HOUR),
            Some(t0 + 4.0 * HOUR),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        )],
    );
    record_obs(
        dir.path(),
        "claude",
        t0 + HOUR,
        vec![make_window(
            "five_hour",
            88.0,
            t0 + HOUR,
            Some(t0 - HOUR),
            Some(t0 + 4.0 * HOUR),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        )],
    );
    record_obs(
        dir.path(),
        "claude",
        NOW - 300.0,
        vec![make_window(
            "five_hour",
            35.0,
            NOW - 300.0,
            Some(t0 - HOUR),
            Some(t0 + 4.0 * HOUR),
            UsageSource::StreamEvent,
            UsageVendorState::Allowed,
        )],
    );

    for span in [DAY, 7.0 * DAY, 30.0 * DAY, 90.0 * DAY, 4_000.0 * DAY] {
        let resp = query_provider_usage_stats(
            dir.path(),
            base_request(NOW - span, NOW, NOW),
        )
        .expect("range query");
        assert!(resp.range.total_bins <= 120, "span={span}");
        let win = find_window(find_provider(&resp, "claude"), "five_hour");
        assert!(win.bins.len() <= 120);
        assert_eq!(win.bins.len(), resp.range.total_bins as usize);
        for (label, max_cells) in
            [("120", 120), ("60", 60), ("30", 30), ("15", 15)]
        {
            let variant = &win.bin_variants[label];
            assert!(variant.bins.len() <= max_cells, "variant={label}");
            let peak = variant
                .bins
                .iter()
                .filter_map(|b| b.peak_used_percent)
                .fold(0.0_f64, f64::max);
            assert!(
                (peak - 88.0).abs() < 1e-6,
                "variant {label} lost peak: {peak}"
            );
        }
    }
}

#[test]
fn all_time_anchors_earliest_sample_and_separates_pre_history_from_mid_gaps() {
    let dir = tempdir().unwrap();
    let t_first = NOW - 10.0 * HOUR;
    let t_last = NOW - 1.0 * HOUR;
    record_obs(
        dir.path(),
        "claude",
        t_first,
        vec![make_window(
            "seven_day",
            10.0,
            t_first,
            Some(t_first - DAY),
            Some(t_first + 6.0 * DAY),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        )],
    );
    record_obs(
        dir.path(),
        "claude",
        t_last,
        vec![make_window(
            "seven_day",
            40.0,
            t_last,
            Some(t_first - DAY),
            Some(t_first + 6.0 * DAY),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        )],
    );

    let all_resp =
        query_provider_usage_stats(dir.path(), base_request(0.0, NOW, NOW))
            .expect("all-time query");
    assert!(all_resp.range.all_time);
    assert_eq!(all_resp.coverage.selected_earliest_sample_ts, Some(t_first));
    assert!(all_resp.range.effective_start_ts <= t_first);
    let all_win = find_window(find_provider(&all_resp, "claude"), "seven_day");
    assert!(all_win.bins.iter().all(|b| !b.pre_history));
    let mid_gap_bins = all_win
        .bins
        .iter()
        .filter(|b| b.sample_count == 0 && !b.pre_history)
        .count();
    assert!(mid_gap_bins > 0);

    let bounded_resp = query_provider_usage_stats(
        dir.path(),
        base_request(NOW - 24.0 * HOUR, NOW, NOW),
    )
    .expect("bounded query");
    let bounded_win =
        find_window(find_provider(&bounded_resp, "claude"), "seven_day");
    assert!(bounded_win.bins.iter().any(|b| b.pre_history));
}

#[test]
fn jitter_resets_burned_pp_silences_and_low_neighbours() {
    let dir = tempdir().unwrap();
    let t0 = NOW - 10.0 * HOUR;
    let p0_start = t0;
    let r0 = t0 + 5.0 * HOUR;
    // Sample 1: 20%
    record_obs(
        dir.path(),
        "claude",
        t0,
        vec![make_window(
            "five_hour",
            20.0,
            t0,
            Some(p0_start),
            Some(r0),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        )],
    );
    // Sample 2: 45% with +120s period/resets_at jitter (<= 300s -> NOT a reset)
    record_obs(
        dir.path(),
        "claude",
        t0 + 0.5 * HOUR,
        vec![make_window(
            "five_hour",
            45.0,
            t0 + 0.5 * HOUR,
            Some(p0_start + 120.0),
            Some(r0 + 120.0),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        )],
    );
    // Sample 3: 100% exhausted (4h silence after sample 2, still before r0)
    record_obs(
        dir.path(),
        "claude",
        t0 + 4.5 * HOUR,
        vec![make_window(
            "five_hour",
            100.0,
            t0 + 4.5 * HOUR,
            Some(p0_start + 120.0),
            Some(r0 + 120.0),
            UsageSource::Probe,
            UsageVendorState::Rejected,
        )],
    );
    // Sample 4: resets_at jumped +5h (reset #1: 5% after reset)
    let r1 = r0 + 5.0 * HOUR;
    record_obs(
        dir.path(),
        "claude",
        t0 + 6.0 * HOUR,
        vec![make_window(
            "five_hour",
            5.0,
            t0 + 6.0 * HOUR,
            Some(r0),
            Some(r1),
            UsageSource::StreamEvent,
            UsageVendorState::Allowed,
        )],
    );
    // Sample 5: climbs to 30%
    record_obs(
        dir.path(),
        "claude",
        t0 + 7.0 * HOUR,
        vec![make_window(
            "five_hour",
            30.0,
            t0 + 7.0 * HOUR,
            Some(r0),
            Some(r1),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        )],
    );
    // Sample 6: early_reset (-20pp drop without resets_at jump)
    record_obs(
        dir.path(),
        "claude",
        t0 + 8.0 * HOUR,
        vec![make_window(
            "five_hour",
            10.0,
            t0 + 8.0 * HOUR,
            Some(r0),
            Some(r1),
            UsageSource::Probe,
            UsageVendorState::Allowed,
        )],
    );

    let resp = query_provider_usage_stats(
        dir.path(),
        base_request(NOW - 12.0 * HOUR, NOW, NOW),
    )
    .expect("query");
    let win = find_window(find_provider(&resp, "claude"), "five_hour");
    let stats = &win.range_stats;
    assert_eq!(stats.sample_count, 6);
    assert_eq!(stats.probe_sample_count, 5);
    assert_eq!(stats.stream_sample_count, 1);
    assert_eq!(stats.reset_count, 2);
    assert_eq!(stats.cap_hit_count, 1);
    assert!((stats.peak_used_percent.unwrap() - 100.0).abs() < 1e-6);
    assert!((stats.low_remaining_percent.unwrap() - 0.0).abs() < 1e-6);
    // Burned: (45-20) + (100-45) + 5 + (30-5) + 10 = 120 pp -> 1.20 window equivalents
    assert!((stats.burned_pp - 120.0).abs() < 1e-6);
    assert!((stats.window_equivalents - 1.20).abs() < 1e-6);
    // Longest silence: 4h between t0+0.5h and t0+4.5h (all samples inside range)
    assert!((stats.longest_silence_seconds - 4.0 * HOUR).abs() < 1e-6);

    // low_neighbours contains preceding (45% at t0+0.5h), low (100% at t0+4.5h), recovery (5% at t0+6h), latest (10% at t0+8h)
    let roles: Vec<&str> =
        win.low_neighbours.iter().map(|p| p.role.as_str()).collect();
    assert_eq!(roles, vec!["preceding", "low", "recovery", "latest"]);
}

fn make_claude_weekly_no_duration(
    used_percent: f64,
    observed_at: f64,
    resets_at: Option<f64>,
) -> UsageWindowObservationWire {
    UsageWindowObservationWire {
        key: "weekly".to_string(),
        label: "Weekly limit".to_string(),
        used_percent,
        resets_at,
        duration_seconds: None,
        period_start: None,
        applicability: UsageApplicabilityWire::Product {
            product: "claude".to_string(),
            model_ids: Vec::new(),
        },
        observed_at,
        source: UsageSource::Probe,
        vendor_state: UsageVendorState::Allowed,
    }
}

#[test]
fn pace_guards_single_cycle_projection_and_nominal_fallback() {
    // Guard 1: < 30 minutes elapsed -> Insufficient
    let dir_short = tempdir().unwrap();
    let t0 = NOW - 10.0 * 60.0;
    record_obs(
        dir_short.path(),
        "claude",
        t0,
        vec![make_claude_weekly_no_duration(
            10.0,
            t0,
            Some(NOW + 6.0 * DAY),
        )],
    );
    record_obs(
        dir_short.path(),
        "claude",
        NOW - 60.0,
        vec![make_claude_weekly_no_duration(
            25.0,
            NOW - 60.0,
            Some(NOW + 6.0 * DAY),
        )],
    );
    let resp_short = query_provider_usage_stats(
        dir_short.path(),
        base_request(NOW - DAY, NOW, NOW),
    )
    .unwrap();
    let win_short = find_window(find_provider(&resp_short, "claude"), "weekly");
    assert_eq!(win_short.pace.state, UsageStatsPaceState::Insufficient);
    assert!(win_short.nominal_duration);
    assert_eq!(win_short.duration_seconds, Some(7.0 * DAY));

    // Depleting single-cycle pace over 1 day: 10% -> 35% (25 pp/day, 7d nominal)
    let dir_pace = tempdir().unwrap();
    let cycle_start = NOW - 2.0 * DAY;
    let resets_at = cycle_start + 7.0 * DAY;
    record_obs(
        dir_pace.path(),
        "claude",
        cycle_start,
        vec![make_claude_weekly_no_duration(
            10.0,
            cycle_start,
            Some(resets_at),
        )],
    );
    record_obs(
        dir_pace.path(),
        "claude",
        cycle_start + DAY,
        vec![make_claude_weekly_no_duration(
            35.0,
            cycle_start + DAY,
            Some(resets_at),
        )],
    );
    let resp_pace = query_provider_usage_stats(
        dir_pace.path(),
        base_request(NOW - 7.0 * DAY, NOW, NOW),
    )
    .unwrap();
    let win_pace = find_window(find_provider(&resp_pace, "claude"), "weekly");
    assert_eq!(win_pace.pace.state, UsageStatsPaceState::Depleting);
    assert!(win_pace.pace.nominal_duration);
    assert!((win_pace.pace.pp_per_day.unwrap() - 25.0).abs() < 1e-6);
    // Nominal benchmark for 7d = 100/7 pp/day => pace_ratio = 25 / (100/7) = 1.75
    assert!((win_pace.pace.pace_ratio.unwrap() - 1.75).abs() < 1e-6);
    assert!(win_pace.pace.projected_exhaustion_ts.is_some());
    assert!(
        (win_pace.pace.projected_used_at_reset.unwrap() - 100.0).abs() < 1e-6
    );
}

#[test]
fn rollup_range_closed_cycles_multi_window_independence_and_filters() {
    let dir = tempdir().unwrap();
    // Insert samples older than 1-day retention so compaction turns them into rollups,
    // plus one recent sample across two independent windows (`five_hour` and `seven_day`).
    let t_old = NOW - 10.0 * DAY;
    record_obs(
        dir.path(),
        "claude",
        t_old,
        vec![
            make_window(
                "five_hour",
                15.0,
                t_old,
                Some(t_old - HOUR),
                Some(t_old + 4.0 * HOUR),
                UsageSource::Probe,
                UsageVendorState::Allowed,
            ),
            make_window(
                "seven_day",
                22.0,
                t_old,
                Some(t_old - DAY),
                Some(t_old + 6.0 * DAY),
                UsageSource::Probe,
                UsageVendorState::Allowed,
            ),
        ],
    );
    record_obs(
        dir.path(),
        "claude",
        t_old + 30.0 * 60.0,
        vec![
            make_window(
                "five_hour",
                70.0,
                t_old + 30.0 * 60.0,
                Some(t_old - HOUR),
                Some(t_old + 4.0 * HOUR),
                UsageSource::Probe,
                UsageVendorState::Allowed,
            ),
            make_window(
                "seven_day",
                40.0,
                t_old + 30.0 * 60.0,
                Some(t_old - DAY),
                Some(t_old + 6.0 * DAY),
                UsageSource::Probe,
                UsageVendorState::Allowed,
            ),
        ],
    );

    prune_provider_usage_history(dir.path(), 1, NOW).unwrap();

    // Recent observation in current day
    record_obs(
        dir.path(),
        "claude",
        NOW - 2.0 * HOUR,
        vec![
            make_window(
                "five_hour",
                5.0,
                NOW - 2.0 * HOUR,
                Some(NOW - 3.0 * HOUR),
                Some(NOW + 2.0 * HOUR),
                UsageSource::Probe,
                UsageVendorState::Allowed,
            ),
            make_window(
                "seven_day",
                10.0,
                NOW - 2.0 * HOUR,
                Some(NOW - 2.0 * DAY),
                Some(NOW + 5.0 * DAY),
                UsageSource::Probe,
                UsageVendorState::Allowed,
            ),
        ],
    );

    // Closed historical range covering t_old only: rollup samples + reconstructed cycles
    let hist_resp = query_provider_usage_stats(
        dir.path(),
        base_request(t_old - HOUR, t_old + 2.0 * HOUR, NOW),
    )
    .expect("historical rollup query");
    let claude_hist = find_provider(&hist_resp, "claude");
    assert_eq!(
        claude_hist.headline_window_key.as_deref(),
        Some("seven_day")
    );
    assert_eq!(claude_hist.windows.len(), 2);

    let win_5h = find_window(claude_hist, "five_hour");
    let win_7d = find_window(claude_hist, "seven_day");
    assert!(
        (win_5h.range_stats.peak_used_percent.unwrap() - 70.0).abs() < 1e-6
    );
    assert!(
        (win_7d.range_stats.peak_used_percent.unwrap() - 40.0).abs() < 1e-6
    );
    assert!(!win_5h.cycles.is_empty());

    // Provider and window filters, plus rollup+raw longest_silence continuity check
    let mut filtered_req = base_request(0.0, NOW, NOW);
    filtered_req.providers = Some(vec!["claude".to_string()]);
    filtered_req.windows = Some(vec!["seven_day".to_string()]);
    let filtered_resp =
        query_provider_usage_stats(dir.path(), filtered_req).unwrap();
    let claude_filtered = find_provider(&filtered_resp, "claude");
    assert_eq!(claude_filtered.windows.len(), 1);
    let full_7d = &claude_filtered.windows[0];
    assert_eq!(full_7d.key, "seven_day");
    // Rollup bucket starts at the hour boundary <= t_old; merging rollups + raw samples
    // keeps silence anchored at rollup timestamps rather than jumping across the compacted prefix.
    assert!(full_7d.range_stats.longest_silence_seconds <= 10.0 * DAY);
}
