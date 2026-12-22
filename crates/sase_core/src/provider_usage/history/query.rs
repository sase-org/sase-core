use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OpenFlags, OptionalExtension};

use super::super::store::{
    load_provider_usage_store_with_floors, provider_usage_state_path,
    validate_floor_map, PROVIDER_USAGE_STORE_SCHEMA_VERSION,
};
use super::super::{
    validate_ident, validate_now, validate_usage_cadence,
    validate_usage_thresholds, ProviderUsageStoreReadWire,
    UsageCollectionHealth, UsagePublicProviderWire, UsagePublicSnapshotWire,
    UsagePublicWindowWire, UsageSource, UsageVendorState, MAX_KEY_LEN,
    MAX_PROVIDER_LEN, PROVIDER_USAGE_PUBLIC_SCHEMA_VERSION,
};
use super::burn::{burn_peak_restarts, cycle_burn, BurnClock};
use super::reduce::{
    build_bin_grid, detect_reset, reduce_window, select_headline_window_key,
    sort_windows, RollupRow, SampleRow, SeriesMeta, SeriesRangeInput,
    WindowReduceInput,
};
use super::schema::{
    provider_usage_history_path, read_meta_f64, read_meta_u32, BUSY_TIMEOUT,
    PROVIDER_USAGE_HISTORY_SCHEMA_VERSION,
};
use super::wire::{
    ProviderUsageStatsError, ProviderUsageStatsQueryRequestWire,
    ProviderUsageStatsQueryResponseWire, UsageStatsCoverageWire,
    UsageStatsCycleWire, UsageStatsEventWire, UsageStatsProviderWire,
    UsageStatsRangeWire, UsageStatsWindowWire,
    PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION,
};

pub fn query_provider_usage_stats(
    sase_home: &Path,
    request: ProviderUsageStatsQueryRequestWire,
) -> Result<ProviderUsageStatsQueryResponseWire, ProviderUsageStatsError> {
    if request.schema_version != PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION {
        return Err(ProviderUsageStatsError::Validation(format!(
            "unsupported provider-usage stats schema version: {}",
            request.schema_version
        )));
    }
    let now = resolve_now(request.now)?;
    validate_now(now)?;
    if !request.start_ts.is_finite() {
        return Err(ProviderUsageStatsError::Validation(
            "start_ts must be finite".to_string(),
        ));
    }
    if !request.end_ts.is_finite() || request.end_ts <= 0.0 {
        return Err(ProviderUsageStatsError::Validation(
            "end_ts must be a finite positive timestamp".to_string(),
        ));
    }
    let all_time = request.start_ts <= 0.0;
    let effective_end_ts = request.end_ts.min(now);
    if !all_time && request.end_ts <= request.start_ts {
        return Err(ProviderUsageStatsError::Validation(
            "query range end_ts must be greater than start_ts".to_string(),
        ));
    }
    if !all_time && effective_end_ts <= request.start_ts {
        return Err(ProviderUsageStatsError::Validation(
            "query range start_ts cannot be at or after current clock"
                .to_string(),
        ));
    }
    let cadence_seconds = validate_usage_cadence(request.cadence_seconds)?;
    let (warn_percent, critical_percent) = validate_usage_thresholds(
        request.warn_percent,
        request.critical_percent,
    )?;
    let provider_min_intervals = match request.provider_min_intervals {
        Some(intervals) => Some(validate_floor_map(intervals)?),
        None => None,
    };
    let provider_filter =
        validate_filter_set(request.providers, "provider", MAX_PROVIDER_LEN)?;
    let window_filter =
        validate_filter_set(request.windows, "window key", MAX_KEY_LEN)?;

    let live_read = if provider_usage_state_path(sase_home).exists() {
        load_provider_usage_store_with_floors(
            sase_home,
            now,
            cadence_seconds,
            warn_percent,
            critical_percent,
            provider_min_intervals,
        )?
    } else {
        empty_store_read(now)
    };

    let raw_cutoff_ts = now - f64::from(request.history_days) * 86_400.0;
    let history_path = provider_usage_history_path(sase_home);
    if !history_path.exists() {
        let effective_start_ts = if all_time {
            effective_end_ts
        } else {
            request.start_ts
        };
        let (step_seconds, bin_edges) =
            build_bin_grid(effective_start_ts, effective_end_ts);
        let providers = build_cold_start_providers(
            &live_read.snapshot.providers,
            provider_filter.as_ref(),
            window_filter.as_ref(),
            effective_end_ts,
            step_seconds,
            &bin_edges,
            BurnClock::new(effective_start_ts, request.end_ts, now),
        );
        return Ok(ProviderUsageStatsQueryResponseWire {
            schema_version: PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION,
            generated_at: now,
            range: UsageStatsRangeWire {
                requested_start_ts: request.start_ts,
                requested_end_ts: request.end_ts,
                effective_start_ts,
                effective_end_ts,
                all_time,
                step_seconds,
                total_bins: bin_edges.len() as u32,
            },
            coverage: UsageStatsCoverageWire {
                store_exists: false,
                history_days: request.history_days,
                history_started_ts: None,
                selected_earliest_sample_ts: None,
                truncated_before_ts: None,
                raw_cutoff_ts,
                last_compacted_ts: None,
                storage_epoch: None,
                step_seconds,
                diagnostics: live_read.diagnostics,
            },
            snapshot_collection_health: live_read.snapshot.collection_health,
            providers,
        });
    }

    let conn = Connection::open_with_flags(
        &history_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    conn.busy_timeout(BUSY_TIMEOUT)
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;

    let schema_version = read_schema_version(&conn)?;
    if schema_version > PROVIDER_USAGE_HISTORY_SCHEMA_VERSION {
        return Err(ProviderUsageStatsError::UnsupportedHistorySchema {
            actual: schema_version,
            supported: PROVIDER_USAGE_HISTORY_SCHEMA_VERSION,
        });
    }

    let storage_epoch = read_meta_u32(&conn, "storage_epoch")
        .map_err(ProviderUsageStatsError::Sqlite)?;
    let last_compacted_ts = read_meta_f64(&conn, "last_compacted_ts")
        .map_err(ProviderUsageStatsError::Sqlite)?;
    let truncated_before_ts = read_meta_f64(&conn, "truncated_before_ts")
        .map_err(ProviderUsageStatsError::Sqlite)?;
    let meta_earliest_ts = read_meta_f64(&conn, "earliest_sample_ts")
        .map_err(ProviderUsageStatsError::Sqlite)?;

    let all_series = load_series_rows(&conn)?;
    let global_history_started_ts =
        load_global_earliest_ts(&conn)?.or(meta_earliest_ts);

    let filtered_series: Vec<SeriesMeta> = all_series
        .into_iter()
        .filter(|series| {
            provider_filter
                .as_ref()
                .is_none_or(|set| set.contains(&series.provider))
                && window_filter
                    .as_ref()
                    .is_none_or(|set| set.contains(&series.window_key))
        })
        .collect();

    let mut window_earliest_map: BTreeMap<(String, String), f64> =
        BTreeMap::new();
    let mut selected_earliest_sample_ts: Option<f64> = None;
    for series in &filtered_series {
        let series_earliest = load_series_earliest_ts(&conn, series.series_id)?;
        if let Some(ts) = series_earliest {
            selected_earliest_sample_ts = Some(
                selected_earliest_sample_ts.map_or(ts, |prev| prev.min(ts)),
            );
            let key = (series.provider.clone(), series.window_key.clone());
            window_earliest_map
                .entry(key)
                .and_modify(|prev| *prev = prev.min(ts))
                .or_insert(ts);
        }
    }

    let effective_start_ts = if all_time {
        selected_earliest_sample_ts
            .filter(|&ts| ts < effective_end_ts)
            .unwrap_or(effective_end_ts)
    } else {
        request.start_ts
    };
    let (step_seconds, bin_edges) =
        build_bin_grid(effective_start_ts, effective_end_ts);
    let burn_clock = BurnClock::new(effective_start_ts, request.end_ts, now);

    let mut live_by_provider: BTreeMap<String, &UsagePublicProviderWire> =
        BTreeMap::new();
    for provider in &live_read.snapshot.providers {
        if provider_filter
            .as_ref()
            .is_none_or(|set| set.contains(&provider.provider))
        {
            live_by_provider.insert(provider.provider.clone(), provider);
        }
    }

    let mut series_by_provider_window: BTreeMap<
        String,
        BTreeMap<String, Vec<(SeriesMeta, SeriesRangeInput)>>,
    > = BTreeMap::new();
    for series in filtered_series {
        let range_input = load_series_range_input(
            &conn,
            series.series_id,
            effective_start_ts,
            effective_end_ts,
        )?;
        let provider = series.provider.clone();
        let window_key = series.window_key.clone();
        series_by_provider_window
            .entry(provider)
            .or_default()
            .entry(window_key)
            .or_default()
            .push((series, range_input));
    }

    let mut candidate_providers: BTreeSet<String> = BTreeSet::new();
    candidate_providers.extend(live_by_provider.keys().cloned());
    candidate_providers.extend(series_by_provider_window.keys().cloned());
    if let Some(filter) = provider_filter.as_ref() {
        for provider_name in filter {
            if provider_has_events_in_range(
                &conn,
                provider_name,
                effective_start_ts,
                effective_end_ts,
            )? {
                candidate_providers.insert(provider_name.clone());
            }
        }
    } else {
        for provider_name in load_providers_with_events(
            &conn,
            effective_start_ts,
            effective_end_ts,
        )? {
            candidate_providers.insert(provider_name);
        }
    }

    let mut providers = Vec::new();
    for provider_name in candidate_providers {
        let live_provider = live_by_provider.get(&provider_name).copied();
        let events = load_provider_events(
            &conn,
            &provider_name,
            effective_start_ts,
            effective_end_ts,
        )?;
        let mut live_windows_map: BTreeMap<String, &UsagePublicWindowWire> =
            BTreeMap::new();
        if let Some(live) = live_provider {
            for window in &live.windows {
                if window_filter
                    .as_ref()
                    .is_none_or(|set| set.contains(&window.key))
                {
                    live_windows_map.insert(window.key.clone(), window);
                }
            }
        }

        let mut window_series_map = series_by_provider_window
            .remove(&provider_name)
            .unwrap_or_default();

        let mut all_window_keys: BTreeSet<String> = BTreeSet::new();
        all_window_keys.extend(live_windows_map.keys().cloned());
        let mut cycles_by_window: BTreeMap<String, Vec<UsageStatsCycleWire>> =
            BTreeMap::new();
        let mut has_any_window_history = false;
        for (window_key, series_list) in &window_series_map {
            let has_in_range_data = series_list.iter().any(|(_, data)| {
                !data.samples.is_empty() || !data.rollups.is_empty()
            });
            let has_in_range_events = events
                .iter()
                .any(|event| event.window_key.as_deref() == Some(window_key));
            let cycles = load_window_cycles(
                &conn,
                series_list,
                effective_start_ts,
                effective_end_ts,
            )?;
            let has_in_range_cycles = !cycles.is_empty();
            if has_in_range_data || has_in_range_events || has_in_range_cycles {
                has_any_window_history = true;
                all_window_keys.insert(window_key.clone());
                cycles_by_window.insert(window_key.clone(), cycles);
            }
        }

        let has_any_provider_history =
            has_any_window_history || !events.is_empty();

        if live_provider.is_none() && !has_any_provider_history {
            continue;
        }

        let mut windows = Vec::with_capacity(all_window_keys.len());
        for window_key in all_window_keys {
            let live_window = live_windows_map.get(&window_key).copied();
            let series_list =
                window_series_map.remove(&window_key).unwrap_or_default();
            let cycles =
                cycles_by_window.remove(&window_key).unwrap_or_default();
            let window_events: Vec<UsageStatsEventWire> = events
                .iter()
                .filter(|event| {
                    event.window_key.as_deref() == Some(&window_key)
                })
                .cloned()
                .collect();
            let window_earliest_ts = window_earliest_map
                .get(&(provider_name.clone(), window_key.clone()))
                .copied();
            windows.push(reduce_window(WindowReduceInput {
                provider: &provider_name,
                key: &window_key,
                live: live_window,
                series_list: &series_list,
                window_earliest_ts,
                global_history_started_ts,
                truncated_before_ts,
                cycles,
                events: window_events,
                effective_start_ts,
                effective_end_ts,
                step_seconds,
                bin_edges: &bin_edges,
                burn_clock,
            }));
        }

        sort_windows(&mut windows);
        let headline_window_key = select_headline_window_key(&windows);
        let has_history = !events.is_empty()
            || windows.iter().any(|w| {
                w.range_stats.sample_count > 0 || !w.cycles.is_empty()
            });

        providers.push(build_provider_wire(
            provider_name,
            live_provider,
            has_history,
            headline_window_key,
            windows,
            events,
        ));
    }

    Ok(ProviderUsageStatsQueryResponseWire {
        schema_version: PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION,
        generated_at: now,
        range: UsageStatsRangeWire {
            requested_start_ts: request.start_ts,
            requested_end_ts: request.end_ts,
            effective_start_ts,
            effective_end_ts,
            all_time,
            step_seconds,
            total_bins: bin_edges.len() as u32,
        },
        coverage: UsageStatsCoverageWire {
            store_exists: true,
            history_days: request.history_days,
            history_started_ts: global_history_started_ts,
            selected_earliest_sample_ts,
            truncated_before_ts,
            raw_cutoff_ts,
            last_compacted_ts,
            storage_epoch,
            step_seconds,
            diagnostics: live_read.diagnostics,
        },
        snapshot_collection_health: live_read.snapshot.collection_health,
        providers,
    })
}

fn resolve_now(now: Option<f64>) -> Result<f64, ProviderUsageStatsError> {
    if let Some(value) = now {
        return Ok(value);
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .map_err(|error| {
            ProviderUsageStatsError::Validation(format!(
                "could not read current Unix timestamp: {error}"
            ))
        })
}

fn validate_filter_set(
    items: Option<Vec<String>>,
    label: &str,
    max_len: usize,
) -> Result<Option<BTreeSet<String>>, ProviderUsageStatsError> {
    let Some(items) = items else {
        return Ok(None);
    };
    let mut set = BTreeSet::new();
    for item in items {
        let valid = validate_ident(label, &item, max_len)?;
        set.insert(valid);
    }
    Ok(Some(set))
}

fn empty_store_read(now: f64) -> ProviderUsageStoreReadWire {
    ProviderUsageStoreReadWire {
        version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
        snapshot: UsagePublicSnapshotWire {
            schema_version: PROVIDER_USAGE_PUBLIC_SCHEMA_VERSION,
            generated_at: now,
            collection_health: UsageCollectionHealth::Empty,
            providers: Vec::new(),
            attention: None,
        },
        diagnostics: Vec::new(),
    }
}

fn build_cold_start_providers(
    live_providers: &[UsagePublicProviderWire],
    provider_filter: Option<&BTreeSet<String>>,
    window_filter: Option<&BTreeSet<String>>,
    effective_end_ts: f64,
    step_seconds: f64,
    bin_edges: &[(f64, f64)],
    burn_clock: BurnClock,
) -> Vec<UsageStatsProviderWire> {
    let mut providers = Vec::new();
    for live in live_providers {
        if provider_filter.is_some_and(|set| !set.contains(&live.provider)) {
            continue;
        }
        let mut windows = Vec::new();
        for window in &live.windows {
            if window_filter.is_some_and(|set| !set.contains(&window.key)) {
                continue;
            }
            windows.push(reduce_window(WindowReduceInput {
                provider: &live.provider,
                key: &window.key,
                live: Some(window),
                series_list: &[],
                window_earliest_ts: None,
                global_history_started_ts: None,
                truncated_before_ts: None,
                cycles: Vec::new(),
                events: Vec::new(),
                effective_start_ts: burn_clock.start_ts,
                effective_end_ts,
                step_seconds,
                bin_edges,
                burn_clock,
            }));
        }
        sort_windows(&mut windows);
        let headline_window_key = select_headline_window_key(&windows);
        providers.push(build_provider_wire(
            live.provider.clone(),
            Some(live),
            false,
            headline_window_key,
            windows,
            Vec::new(),
        ));
    }
    providers
}

fn build_provider_wire(
    provider: String,
    live: Option<&UsagePublicProviderWire>,
    has_history: bool,
    headline_window_key: Option<String>,
    windows: Vec<UsageStatsWindowWire>,
    events: Vec<UsageStatsEventWire>,
) -> UsageStatsProviderWire {
    match live {
        Some(live) => UsageStatsProviderWire {
            provider,
            has_live_snapshot: true,
            has_history,
            context_ref: Some(live.context_ref.clone()),
            account_generation: Some(live.account_generation),
            collection_status: Some(live.collection_status),
            collection_reason: live.collection_reason,
            collector_health: live.collector_health.clone(),
            completeness: Some(live.completeness),
            last_attempt_at: Some(live.last_attempt_at),
            last_full_observation_at: live.last_full_observation_at,
            diagnostic: live.diagnostic.clone(),
            account_mode: live.account_mode.clone(),
            plan: live.plan.clone(),
            attention: Some(live.attention.clone()),
            headline_window_key,
            windows,
            events,
        },
        None => UsageStatsProviderWire {
            provider,
            has_live_snapshot: false,
            has_history,
            context_ref: None,
            account_generation: None,
            collection_status: None,
            collection_reason: None,
            collector_health: None,
            completeness: None,
            last_attempt_at: None,
            last_full_observation_at: None,
            diagnostic: None,
            account_mode: None,
            plan: None,
            attention: None,
            headline_window_key,
            windows,
            events,
        },
    }
}

fn read_schema_version(
    conn: &Connection,
) -> Result<u32, ProviderUsageStatsError> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'schema_version'",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    let Some(raw) = raw else {
        return Err(ProviderUsageStatsError::Sqlite(
            "usage history meta.schema_version is missing".to_string(),
        ));
    };
    raw.parse::<u32>().map_err(|_| {
        ProviderUsageStatsError::Sqlite(format!(
            "invalid usage history schema_version {raw:?}"
        ))
    })
}

fn load_series_rows(
    conn: &Connection,
) -> Result<Vec<SeriesMeta>, ProviderUsageStatsError> {
    let mut stmt = conn
        .prepare(
            "SELECT series_id, provider, window_key, window_label,
                    period_kind, scope_kind, scope_label, weekly_all,
                    last_observed_ts
             FROM usage_series
             ORDER BY provider, window_key, series_id",
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    let rows = stmt
        .query_map([], |row| {
            Ok(SeriesMeta {
                series_id: row.get(0)?,
                provider: row.get(1)?,
                window_key: row.get(2)?,
                window_label: row.get(3)?,
                period_kind: row.get(4)?,
                scope_kind: row.get(5)?,
                scope_label: row.get(6)?,
                weekly_all: row.get::<_, i64>(7)? != 0,
                last_observed_ts: row.get(8)?,
            })
        })
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))
}

fn load_global_earliest_ts(
    conn: &Connection,
) -> Result<Option<f64>, ProviderUsageStatsError> {
    conn.query_row(
        "SELECT MIN(ts) FROM (
            SELECT MIN(observed_at) AS ts FROM usage_samples
            UNION ALL
            SELECT MIN(bucket_ts) AS ts FROM usage_rollup_1h
        )",
        [],
        |row| row.get(0),
    )
    .optional()
    .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))
    .map(Option::flatten)
}

fn load_series_earliest_ts(
    conn: &Connection,
    series_id: i64,
) -> Result<Option<f64>, ProviderUsageStatsError> {
    conn.query_row(
        "SELECT MIN(ts) FROM (
            SELECT MIN(observed_at) AS ts
            FROM usage_samples WHERE series_id = ?1
            UNION ALL
            SELECT MIN(bucket_ts) AS ts
            FROM usage_rollup_1h WHERE series_id = ?1
        )",
        [series_id],
        |row| row.get(0),
    )
    .optional()
    .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))
    .map(Option::flatten)
}

fn load_series_range_input(
    conn: &Connection,
    series_id: i64,
    effective_start_ts: f64,
    effective_end_ts: f64,
) -> Result<SeriesRangeInput, ProviderUsageStatsError> {
    let prior = load_prior_samples(conn, series_id, effective_start_ts)?;
    let raw_started_ts = conn
        .query_row(
            "SELECT MIN(observed_at) FROM usage_samples WHERE series_id = ?1",
            [series_id],
            |row| row.get(0),
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;

    let mut sample_stmt = conn
        .prepare(
            "SELECT series_id, observed_at, used_percent, resets_at,
                    period_start, duration_seconds, vendor_state, source
             FROM usage_samples
             WHERE series_id = ?1
               AND observed_at >= ?2
               AND observed_at < ?3
             ORDER BY observed_at ASC",
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    let samples = sample_stmt
        .query_map(
            params![series_id, effective_start_ts, effective_end_ts],
            decode_sample_row,
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;

    let mut rollup_stmt = conn
        .prepare(
            "SELECT bucket_ts, sample_count, used_min, used_max, used_first,
                    used_last, resets_at_last, reset_count, exhausted_count,
                    rejected_count
             FROM usage_rollup_1h
             WHERE series_id = ?1
               AND bucket_ts >= ?2
               AND bucket_ts < ?3
             ORDER BY bucket_ts ASC",
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    let rollups = rollup_stmt
        .query_map(
            params![series_id, effective_start_ts, effective_end_ts],
            |row| {
                Ok(RollupRow {
                    bucket_ts: row.get(0)?,
                    sample_count: (row.get::<_, i64>(1)?).max(0) as u64,
                    used_min: row.get(2)?,
                    used_max: row.get(3)?,
                    used_first: row.get(4)?,
                    used_last: row.get(5)?,
                    resets_at_last: row.get(6)?,
                    reset_count: (row.get::<_, i64>(7)?).max(0) as u64,
                    exhausted_count: (row.get::<_, i64>(8)?).max(0) as u64,
                    rejected_count: (row.get::<_, i64>(9)?).max(0) as u64,
                })
            },
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;

    let (active_cycle, active_cycle_last_sample) =
        load_active_cycle_at_end(conn, series_id, effective_end_ts, &samples)?;

    Ok(SeriesRangeInput {
        prior,
        raw_started_ts,
        samples,
        rollups,
        active_cycle,
        active_cycle_last_sample,
    })
}

/// Load raw samples before the range, back to where the running peak began.
///
/// Stored cycle boundaries can be mere reset-time revisions, so a per-cycle
/// maximum could miss the peak; only the samples themselves say where it began.
fn load_prior_samples(
    conn: &Connection,
    series_id: i64,
    effective_start_ts: f64,
) -> Result<Vec<SampleRow>, ProviderUsageStatsError> {
    let mut stmt = conn
        .prepare(
            "SELECT series_id, observed_at, used_percent, resets_at,
                    period_start, duration_seconds, vendor_state, source
             FROM usage_samples
             WHERE series_id = ?1 AND observed_at < ?2
             ORDER BY observed_at DESC",
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    let rows = stmt
        .query_map(params![series_id, effective_start_ts], decode_sample_row)
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    let mut samples: Vec<SampleRow> = Vec::new();
    for row in rows {
        let older = row.map_err(|error| {
            ProviderUsageStatsError::Sqlite(error.to_string())
        })?;
        if samples
            .last()
            .is_some_and(|newer| burn_peak_restarts(&older, newer))
        {
            break;
        }
        samples.push(older);
    }
    samples.reverse();
    Ok(samples)
}

fn load_active_cycle_at_end(
    conn: &Connection,
    series_id: i64,
    effective_end_ts: f64,
    in_range_samples: &[SampleRow],
) -> Result<
    (Option<UsageStatsCycleWire>, Option<SampleRow>),
    ProviderUsageStatsError,
> {
    let latest_cycle = conn
        .query_row(
            "SELECT cycle_start_ts, expected_reset_ts, actual_reset_ts,
                    first_observed_ts, last_observed_ts, sample_count,
                    start_used_percent, peak_used_percent, end_used_percent,
                    burned_pp, first_exhausted_ts, max_jump_pp, reset_kind
             FROM usage_cycles
             WHERE series_id = ?1 AND first_observed_ts < ?2
             ORDER BY cycle_start_ts DESC
             LIMIT 1",
            params![series_id, effective_end_ts],
            decode_cycle_row,
        )
        .optional()
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;

    let Some(cycle) = latest_cycle else {
        return Ok((None, None));
    };

    if cycle.last_observed_ts < effective_end_ts {
        let last_sample = in_range_samples.last().cloned().or_else(|| {
            conn.query_row(
                "SELECT series_id, observed_at, used_percent, resets_at,
                            period_start, duration_seconds, vendor_state, source
                     FROM usage_samples
                     WHERE series_id = ?1 AND observed_at < ?2
                     ORDER BY observed_at DESC
                     LIMIT 1",
                params![series_id, effective_end_ts],
                decode_sample_row,
            )
            .optional()
            .ok()
            .flatten()
        });
        return Ok((Some(cycle), last_sample));
    }

    reconstruct_cycle_up_to(conn, series_id, &cycle, effective_end_ts)
}

fn reconstruct_cycle_up_to(
    conn: &Connection,
    series_id: i64,
    base_cycle: &UsageStatsCycleWire,
    effective_end_ts: f64,
) -> Result<
    (Option<UsageStatsCycleWire>, Option<SampleRow>),
    ProviderUsageStatsError,
> {
    let mut stmt = conn
        .prepare(
            "SELECT series_id, observed_at, used_percent, resets_at,
                    period_start, duration_seconds, vendor_state, source
             FROM usage_samples
             WHERE series_id = ?1
               AND observed_at >= ?2
               AND observed_at < ?3
             ORDER BY observed_at ASC",
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    let rows = stmt
        .query_map(
            params![series_id, base_cycle.first_observed_ts, effective_end_ts],
            decode_sample_row,
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;

    let Some(first) = rows.first() else {
        return Ok((None, None));
    };
    let mut peak = first.used_percent;
    let mut max_jump_pp = 0.0_f64;
    let mut first_exhausted_ts =
        (first.used_percent >= 100.0).then_some(first.observed_at);
    let mut sample_count = 1_u64;
    let mut prev = first;
    for sample in rows.iter().skip(1) {
        if detect_reset(prev, sample).is_some() {
            break;
        }
        sample_count += 1;
        let jump = (sample.used_percent - prev.used_percent).max(0.0);
        max_jump_pp = max_jump_pp.max(jump);
        peak = peak.max(sample.used_percent);
        if first_exhausted_ts.is_none() && sample.used_percent >= 100.0 {
            first_exhausted_ts = Some(sample.observed_at);
        }
        prev = sample;
    }
    let last = prev.clone();
    let cycle = UsageStatsCycleWire {
        cycle_start_ts: base_cycle.cycle_start_ts,
        expected_reset_ts: last.resets_at,
        actual_reset_ts: None,
        first_observed_ts: first.observed_at,
        last_observed_ts: last.observed_at,
        sample_count,
        start_used_percent: first.used_percent,
        peak_used_percent: peak,
        end_used_percent: last.used_percent,
        burned_pp: cycle_burn(first.used_percent, peak),
        first_exhausted_ts,
        max_jump_pp,
        reset_kind: "active".to_string(),
    };
    Ok((Some(cycle), Some(last)))
}

fn load_window_cycles(
    conn: &Connection,
    series_list: &[(SeriesMeta, SeriesRangeInput)],
    effective_start_ts: f64,
    effective_end_ts: f64,
) -> Result<Vec<UsageStatsCycleWire>, ProviderUsageStatsError> {
    let mut cycles = Vec::new();
    for (series, data) in series_list {
        let mut stmt = conn
            .prepare(
                "SELECT cycle_start_ts, expected_reset_ts, actual_reset_ts,
                        first_observed_ts, last_observed_ts, sample_count,
                        start_used_percent, peak_used_percent, end_used_percent,
                        burned_pp, first_exhausted_ts, max_jump_pp, reset_kind
                 FROM usage_cycles
                 WHERE series_id = ?1
                   AND first_observed_ts < ?2
                   AND COALESCE(actual_reset_ts, last_observed_ts) >= ?3
                 ORDER BY cycle_start_ts DESC",
            )
            .map_err(|error| {
                ProviderUsageStatsError::Sqlite(error.to_string())
            })?;
        let rows = stmt
            .query_map(
                params![series.series_id, effective_end_ts, effective_start_ts],
                decode_cycle_row,
            )
            .map_err(|error| {
                ProviderUsageStatsError::Sqlite(error.to_string())
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                ProviderUsageStatsError::Sqlite(error.to_string())
            })?;
        for cycle in rows {
            if cycle.last_observed_ts >= effective_end_ts {
                if let Some(reconstructed) = data
                    .active_cycle
                    .as_ref()
                    .filter(|active| {
                        (active.cycle_start_ts - cycle.cycle_start_ts).abs()
                            < 1e-6
                    })
                    .cloned()
                {
                    cycles.push(reconstructed);
                } else if let (Some(reconstructed), _) =
                    reconstruct_cycle_up_to(
                        conn,
                        series.series_id,
                        &cycle,
                        effective_end_ts,
                    )?
                {
                    cycles.push(reconstructed);
                }
            } else {
                cycles.push(cycle);
            }
        }
    }
    cycles.sort_by(|a, b| {
        b.cycle_start_ts
            .total_cmp(&a.cycle_start_ts)
            .then_with(|| b.first_observed_ts.total_cmp(&a.first_observed_ts))
    });
    Ok(cycles)
}

fn load_provider_events(
    conn: &Connection,
    provider: &str,
    effective_start_ts: f64,
    effective_end_ts: f64,
) -> Result<Vec<UsageStatsEventWire>, ProviderUsageStatsError> {
    let mut stmt = conn
        .prepare(
            "SELECT ts, kind, window_key, detail
             FROM usage_events
             WHERE provider = ?1 AND ts >= ?2 AND ts < ?3
             ORDER BY ts ASC, event_id ASC",
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    let rows = stmt
        .query_map(
            params![provider, effective_start_ts, effective_end_ts],
            |row| {
                Ok(UsageStatsEventWire {
                    ts: row.get(0)?,
                    kind: row.get(1)?,
                    window_key: row.get(2)?,
                    detail: row.get(3)?,
                })
            },
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))
}

fn load_providers_with_events(
    conn: &Connection,
    effective_start_ts: f64,
    effective_end_ts: f64,
) -> Result<Vec<String>, ProviderUsageStatsError> {
    let mut stmt = conn
        .prepare(
            "SELECT DISTINCT provider
             FROM usage_events
             WHERE ts >= ?1 AND ts < ?2
             ORDER BY provider",
        )
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    let rows = stmt
        .query_map(params![effective_start_ts, effective_end_ts], |row| {
            row.get(0)
        })
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))
}

fn provider_has_events_in_range(
    conn: &Connection,
    provider: &str,
    effective_start_ts: f64,
    effective_end_ts: f64,
) -> Result<bool, ProviderUsageStatsError> {
    let found: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM usage_events
             WHERE provider = ?1 AND ts >= ?2 AND ts < ?3
             LIMIT 1",
            params![provider, effective_start_ts, effective_end_ts],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| ProviderUsageStatsError::Sqlite(error.to_string()))?;
    Ok(found.is_some())
}

fn decode_sample_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<SampleRow> {
    Ok(SampleRow {
        series_id: row.get(0)?,
        observed_at: row.get(1)?,
        used_percent: row.get(2)?,
        resets_at: row.get(3)?,
        period_start: row.get(4)?,
        duration_seconds: row.get(5)?,
        vendor_state: vendor_state_from_i64(row.get(6)?),
        source: source_from_i64(row.get(7)?),
    })
}

fn decode_cycle_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<UsageStatsCycleWire> {
    let start_used_percent = row.get(6)?;
    let peak_used_percent = row.get(7)?;
    Ok(UsageStatsCycleWire {
        cycle_start_ts: row.get(0)?,
        expected_reset_ts: row.get(1)?,
        actual_reset_ts: row.get(2)?,
        first_observed_ts: row.get(3)?,
        last_observed_ts: row.get(4)?,
        sample_count: (row.get::<_, i64>(5)?).max(0) as u64,
        start_used_percent,
        peak_used_percent,
        end_used_percent: row.get(8)?,
        // Rows written before burn followed the peak counted every flicker.
        burned_pp: cycle_burn(start_used_percent, peak_used_percent),
        first_exhausted_ts: row.get(10)?,
        max_jump_pp: row.get(11)?,
        reset_kind: row.get(12)?,
    })
}

fn vendor_state_from_i64(raw: i64) -> UsageVendorState {
    match raw {
        0 => UsageVendorState::Allowed,
        1 => UsageVendorState::Warning,
        2 => UsageVendorState::Rejected,
        _ => UsageVendorState::Unknown,
    }
}

fn source_from_i64(raw: i64) -> UsageSource {
    match raw {
        1 => UsageSource::StreamEvent,
        _ => UsageSource::Probe,
    }
}
