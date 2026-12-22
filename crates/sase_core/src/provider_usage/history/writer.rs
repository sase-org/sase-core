use super::super::{
    sanitize_diagnostic, UsageSource, UsageVendorState,
    UsageWindowObservationWire,
};
use super::classify::classify_window;
use super::compaction::compact_open_store;
use super::schema::{
    open_history_store, provider_usage_history_path, read_meta, read_meta_u32,
    write_meta, MAX_USAGE_HISTORY_BYTES,
};
use rusqlite::TransactionBehavior;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use std::path::Path;

const RESET_TOLERANCE_SECONDS: f64 = 300.0;
const EARLY_RESET_PP: f64 = 15.0;
const SPIKE_PP: f64 = 25.0;
const SPIKE_WINDOW_SECONDS: f64 = 15.0 * 60.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HistoryEventKind {
    Exhausted,
    ResetScheduled,
    ResetEarly,
    SpikeAnomaly,
    CollectorErrorStart,
    CollectorRecovered,
    InventoryRemoved,
    AccountGenerationChanged,
}

impl HistoryEventKind {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Exhausted => "exhausted",
            Self::ResetScheduled => "reset_scheduled",
            Self::ResetEarly => "reset_early",
            Self::SpikeAnomaly => "spike_anomaly",
            Self::CollectorErrorStart => "collector_error_start",
            Self::CollectorRecovered => "collector_recovered",
            Self::InventoryRemoved => "inventory_removed",
            Self::AccountGenerationChanged => "account_generation_changed",
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct HistorySample {
    pub provider: String,
    pub context_id: String,
    pub account_generation: u64,
    pub window: UsageWindowObservationWire,
    pub ordering_token: f64,
    pub received_at: f64,
}

#[derive(Debug, Clone)]
pub(super) struct HistoryEvent {
    pub provider: String,
    pub ts: f64,
    pub kind: HistoryEventKind,
    pub window_key: Option<String>,
    pub detail: Option<String>,
}

#[derive(Debug, Default)]
pub(crate) struct HistoryCollector {
    pub json_store_existed: bool,
    samples: Vec<HistorySample>,
    events: Vec<HistoryEvent>,
}

impl HistoryCollector {
    pub(crate) fn is_empty(&self) -> bool {
        self.samples.is_empty() && self.events.is_empty()
    }

    pub(crate) fn record_sample(
        &mut self,
        provider: String,
        context_id: String,
        account_generation: u64,
        window: UsageWindowObservationWire,
        ordering_token: f64,
        received_at: f64,
    ) {
        self.samples.push(HistorySample {
            provider,
            context_id,
            account_generation,
            window,
            ordering_token,
            received_at,
        });
    }

    pub(crate) fn record_event(
        &mut self,
        provider: String,
        ts: f64,
        kind: HistoryEventKind,
        window_key: Option<String>,
        detail: Option<String>,
    ) {
        self.events.push(HistoryEvent {
            provider,
            ts,
            kind,
            window_key,
            detail,
        });
    }
}

#[derive(Debug, Clone)]
struct StoredSample {
    observed_at: f64,
    used_percent: f64,
    resets_at: Option<f64>,
    period_start: Option<f64>,
}

pub(crate) fn persist_history_fail_open(
    sase_home: &Path,
    collector: &HistoryCollector,
    now: f64,
    retention_days: u32,
) -> Option<String> {
    if collector.is_empty() {
        return None;
    }
    match persist_history(sase_home, collector, now, retention_days) {
        Ok(()) => None,
        Err(error) => sanitize_diagnostic(&error)
            .or_else(|| Some("usage history write failed".to_string())),
    }
}

fn persist_history(
    sase_home: &Path,
    collector: &HistoryCollector,
    now: f64,
    retention_days: u32,
) -> Result<(), String> {
    let mut conn = open_history_store(sase_home)?;
    maybe_bump_storage_epoch(&conn, collector)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|error| error.to_string())?;
    for sample in &collector.samples {
        persist_sample(&tx, sample)?;
    }
    for event in &collector.events {
        insert_event(
            &tx,
            &event.provider,
            event.ts,
            event.kind,
            None,
            event.window_key.as_deref(),
            event.detail.as_deref(),
        )?;
    }
    refresh_earliest_sample_ts(&tx)?;
    tx.commit().map_err(|error| error.to_string())?;
    let path = provider_usage_history_path(sase_home);
    let _ = compact_open_store(
        &mut conn,
        &path,
        now,
        retention_days,
        MAX_USAGE_HISTORY_BYTES,
        false,
    );
    Ok(())
}

fn maybe_bump_storage_epoch(
    conn: &Connection,
    collector: &HistoryCollector,
) -> Result<(), String> {
    if collector.json_store_existed {
        return Ok(());
    }
    let series_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM usage_series", [], |row| row.get(0))
        .map_err(|error| error.to_string())?;
    if series_count <= 0 {
        return Ok(());
    }
    let epoch = read_meta_u32(conn, "storage_epoch")?
        .unwrap_or(1)
        .saturating_add(1);
    write_meta(conn, "storage_epoch", &epoch.to_string())?;
    Ok(())
}

fn persist_sample(
    tx: &Transaction<'_>,
    sample: &HistorySample,
) -> Result<(), String> {
    let series_id = upsert_series(tx, sample)?;
    let vendor_state = vendor_state_to_i64(sample.window.vendor_state);
    let source = source_to_i64(sample.window.source);
    tx.execute(
        "INSERT INTO usage_samples (
            series_id, observed_at, used_percent, resets_at, period_start,
            duration_seconds, vendor_state, source, ordering_token, received_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
        ON CONFLICT(series_id, observed_at) DO UPDATE SET
            used_percent = excluded.used_percent,
            resets_at = excluded.resets_at,
            period_start = excluded.period_start,
            duration_seconds = excluded.duration_seconds,
            vendor_state = excluded.vendor_state,
            source = excluded.source,
            ordering_token = excluded.ordering_token,
            received_at = excluded.received_at
        WHERE excluded.ordering_token > usage_samples.ordering_token
           OR (excluded.ordering_token = usage_samples.ordering_token
               AND excluded.received_at > usage_samples.received_at)",
        params![
            series_id,
            sample.window.observed_at,
            sample.window.used_percent,
            sample.window.resets_at,
            sample.window.period_start,
            sample.window.duration_seconds,
            vendor_state,
            source,
            sample.ordering_token,
            sample.received_at,
        ],
    )
    .map_err(|error| error.to_string())?;
    if tx.changes() == 0 {
        return Ok(());
    }
    let previous =
        load_previous_sample(tx, series_id, sample.window.observed_at)?;
    maintain_cycle_and_sample_events(
        tx,
        series_id,
        &sample.provider,
        &sample.window.key,
        previous.as_ref(),
        sample,
    )?;
    Ok(())
}

fn upsert_series(
    tx: &Transaction<'_>,
    sample: &HistorySample,
) -> Result<i64, String> {
    let classified = classify_window(&sample.provider, &sample.window);
    let epoch: i64 = read_meta(tx, "storage_epoch")?
        .and_then(|raw| raw.parse().ok())
        .unwrap_or(1);
    tx.execute(
        "INSERT INTO usage_series (
            provider, context_id, account_generation, storage_epoch,
            window_key, window_label, period_kind, scope_kind, scope_label,
            weekly_all, first_observed_ts, last_observed_ts
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11)
        ON CONFLICT(
            provider, context_id, account_generation, storage_epoch,
            window_key, period_kind, scope_kind, scope_label
        ) DO UPDATE SET
            window_label = excluded.window_label,
            first_observed_ts = MIN(
                usage_series.first_observed_ts,
                excluded.first_observed_ts
            ),
            last_observed_ts = MAX(
                usage_series.last_observed_ts,
                excluded.last_observed_ts
            )",
        params![
            sample.provider,
            sample.context_id,
            sample.account_generation as i64,
            epoch,
            sample.window.key,
            sample.window.label,
            classified.period_kind,
            classified.scope_kind,
            classified.scope_label,
            classified.weekly_all,
            sample.window.observed_at,
        ],
    )
    .map_err(|error| error.to_string())?;
    tx.query_row(
        "SELECT series_id FROM usage_series
         WHERE provider = ?1
           AND context_id = ?2
           AND account_generation = ?3
           AND storage_epoch = ?4
           AND window_key = ?5
           AND period_kind = ?6
           AND scope_kind = ?7
           AND scope_label = ?8",
        params![
            sample.provider,
            sample.context_id,
            sample.account_generation as i64,
            epoch,
            sample.window.key,
            classified.period_kind,
            classified.scope_kind,
            classified.scope_label,
        ],
        |row| row.get(0),
    )
    .map_err(|error| error.to_string())
}

fn load_previous_sample(
    tx: &Transaction<'_>,
    series_id: i64,
    observed_at: f64,
) -> Result<Option<StoredSample>, String> {
    tx.query_row(
        "SELECT observed_at, used_percent, resets_at, period_start
         FROM usage_samples
         WHERE series_id = ?1 AND observed_at < ?2
         ORDER BY observed_at DESC
         LIMIT 1",
        params![series_id, observed_at],
        |row| {
            Ok(StoredSample {
                observed_at: row.get(0)?,
                used_percent: row.get(1)?,
                resets_at: row.get(2)?,
                period_start: row.get(3)?,
            })
        },
    )
    .optional()
    .map_err(|error| error.to_string())
}

fn maintain_cycle_and_sample_events(
    tx: &Transaction<'_>,
    series_id: i64,
    provider: &str,
    window_key: &str,
    previous: Option<&StoredSample>,
    sample: &HistorySample,
) -> Result<(), String> {
    let current = StoredSample {
        observed_at: sample.window.observed_at,
        used_percent: sample.window.used_percent,
        resets_at: sample.window.resets_at,
        period_start: sample.window.period_start,
    };
    match previous {
        Some(previous) => {
            if let Some(kind) = detect_reset(previous, &current) {
                close_active_cycle(tx, series_id, previous, &current, kind)?;
                insert_active_cycle(tx, series_id, &current)?;
                let event_kind = match kind {
                    CycleResetKind::EarlyReset => HistoryEventKind::ResetEarly,
                    CycleResetKind::Scheduled
                    | CycleResetKind::InferredDrop => {
                        HistoryEventKind::ResetScheduled
                    }
                };
                insert_event(
                    tx,
                    provider,
                    current.observed_at,
                    event_kind,
                    Some(series_id),
                    Some(window_key),
                    None,
                )?;
            } else {
                update_active_cycle(tx, series_id, previous, &current)?;
            }
            let delta = current.used_percent - previous.used_percent;
            let dt = current.observed_at - previous.observed_at;
            if delta >= SPIKE_PP && dt <= SPIKE_WINDOW_SECONDS {
                insert_event(
                    tx,
                    provider,
                    current.observed_at,
                    HistoryEventKind::SpikeAnomaly,
                    Some(series_id),
                    Some(window_key),
                    None,
                )?;
            }
            if current.used_percent >= 100.0 && previous.used_percent < 100.0 {
                insert_event(
                    tx,
                    provider,
                    current.observed_at,
                    HistoryEventKind::Exhausted,
                    Some(series_id),
                    Some(window_key),
                    None,
                )?;
            }
        }
        None => {
            insert_active_cycle(tx, series_id, &current)?;
            if current.used_percent >= 100.0 {
                insert_event(
                    tx,
                    provider,
                    current.observed_at,
                    HistoryEventKind::Exhausted,
                    Some(series_id),
                    Some(window_key),
                    None,
                )?;
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
enum CycleResetKind {
    Scheduled,
    EarlyReset,
    InferredDrop,
}

impl CycleResetKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::EarlyReset => "early_reset",
            Self::InferredDrop => "inferred_drop",
        }
    }
}

fn detect_reset(
    previous: &StoredSample,
    current: &StoredSample,
) -> Option<CycleResetKind> {
    let resets_jump = match (previous.resets_at, current.resets_at) {
        (Some(prev), Some(curr)) => curr - prev > RESET_TOLERANCE_SECONDS,
        _ => false,
    };
    let period_jump = match (previous.period_start, current.period_start) {
        (Some(prev), Some(curr)) => curr - prev > RESET_TOLERANCE_SECONDS,
        _ => false,
    };
    let crossed = match previous.resets_at {
        Some(reset) => {
            previous.observed_at < reset
                && reset <= current.observed_at
                && current.used_percent < previous.used_percent
        }
        None => false,
    };
    let early = current.used_percent <= previous.used_percent - EARLY_RESET_PP
        && !crossed;
    if crossed || resets_jump {
        Some(CycleResetKind::Scheduled)
    } else if early {
        Some(CycleResetKind::EarlyReset)
    } else if period_jump {
        Some(CycleResetKind::InferredDrop)
    } else {
        None
    }
}

fn close_active_cycle(
    tx: &Transaction<'_>,
    series_id: i64,
    previous: &StoredSample,
    current: &StoredSample,
    kind: CycleResetKind,
) -> Result<(), String> {
    let updated = tx
        .execute(
            "UPDATE usage_cycles SET
                actual_reset_ts = ?1,
                last_observed_ts = ?2,
                end_used_percent = ?3,
                reset_kind = ?4
             WHERE series_id = ?5 AND reset_kind = 'active'",
            params![
                current.observed_at,
                previous.observed_at,
                previous.used_percent,
                kind.as_str(),
                series_id,
            ],
        )
        .map_err(|error| error.to_string())?;
    if updated == 0 {
        tx.execute(
            "INSERT INTO usage_cycles (
                series_id, cycle_start_ts, expected_reset_ts, actual_reset_ts,
                first_observed_ts, last_observed_ts, sample_count,
                start_used_percent, peak_used_percent, end_used_percent,
                burned_pp, first_exhausted_ts, max_jump_pp, reset_kind
            ) VALUES (?1, ?2, ?3, ?4, ?2, ?5, 1, ?6, ?6, ?6, 0, NULL, 0, ?7)",
            params![
                series_id,
                previous.observed_at,
                previous.resets_at,
                current.observed_at,
                previous.observed_at,
                previous.used_percent,
                kind.as_str(),
            ],
        )
        .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn insert_active_cycle(
    tx: &Transaction<'_>,
    series_id: i64,
    current: &StoredSample,
) -> Result<(), String> {
    let first_exhausted = if current.used_percent >= 100.0 {
        Some(current.observed_at)
    } else {
        None
    };
    let cycle_start = current.period_start.unwrap_or(current.observed_at);
    tx.execute(
        "INSERT INTO usage_cycles (
            series_id, cycle_start_ts, expected_reset_ts, actual_reset_ts,
            first_observed_ts, last_observed_ts, sample_count,
            start_used_percent, peak_used_percent, end_used_percent,
            burned_pp, first_exhausted_ts, max_jump_pp, reset_kind
        ) VALUES (?1, ?2, ?3, NULL, ?4, ?4, 1, ?5, ?5, ?5, 0, ?6, 0, 'active')
        ON CONFLICT(series_id, cycle_start_ts) DO UPDATE SET
            last_observed_ts = excluded.last_observed_ts,
            sample_count = usage_cycles.sample_count + 1,
            peak_used_percent = MAX(
                usage_cycles.peak_used_percent,
                excluded.peak_used_percent
            ),
            end_used_percent = excluded.end_used_percent,
            burned_pp = MAX(
                0,
                usage_cycles.peak_used_percent
                    - usage_cycles.start_used_percent,
                excluded.peak_used_percent - usage_cycles.start_used_percent
            ),
            expected_reset_ts = excluded.expected_reset_ts,
            first_exhausted_ts = COALESCE(
                usage_cycles.first_exhausted_ts,
                excluded.first_exhausted_ts
            )",
        params![
            series_id,
            cycle_start,
            current.resets_at,
            current.observed_at,
            current.used_percent,
            first_exhausted,
        ],
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

fn update_active_cycle(
    tx: &Transaction<'_>,
    series_id: i64,
    previous: &StoredSample,
    current: &StoredSample,
) -> Result<(), String> {
    let jump = (current.used_percent - previous.used_percent).max(0.0);
    let exhausted = if current.used_percent >= 100.0 {
        Some(current.observed_at)
    } else {
        None
    };
    let updated = tx
        .execute(
            "UPDATE usage_cycles SET
                last_observed_ts = ?1,
                sample_count = sample_count + 1,
                peak_used_percent = MAX(peak_used_percent, ?2),
                end_used_percent = ?2,
                burned_pp = MAX(
                    0,
                    MAX(peak_used_percent, ?2) - start_used_percent
                ),
                max_jump_pp = MAX(max_jump_pp, ?3),
                expected_reset_ts = ?4,
                first_exhausted_ts = COALESCE(first_exhausted_ts, ?5)
             WHERE series_id = ?6 AND reset_kind = 'active'",
            params![
                current.observed_at,
                current.used_percent,
                jump,
                current.resets_at,
                exhausted,
                series_id,
            ],
        )
        .map_err(|error| error.to_string())?;
    if updated == 0 {
        insert_active_cycle(tx, series_id, current)?;
    }
    Ok(())
}

fn insert_event(
    tx: &Transaction<'_>,
    provider: &str,
    ts: f64,
    kind: HistoryEventKind,
    series_id: Option<i64>,
    window_key: Option<&str>,
    detail: Option<&str>,
) -> Result<(), String> {
    tx.execute(
        "INSERT INTO usage_events (
            provider, ts, kind, series_id, window_key, detail
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![provider, ts, kind.as_str(), series_id, window_key, detail,],
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

fn refresh_earliest_sample_ts(tx: &Transaction<'_>) -> Result<(), String> {
    let earliest: Option<f64> = tx
        .query_row("SELECT MIN(observed_at) FROM usage_samples", [], |row| {
            row.get(0)
        })
        .optional()
        .map_err(|error| error.to_string())?
        .flatten();
    if let Some(earliest) = earliest {
        write_meta(tx, "earliest_sample_ts", &earliest.to_string())?;
    }
    Ok(())
}

fn vendor_state_to_i64(state: UsageVendorState) -> i64 {
    match state {
        UsageVendorState::Allowed => 0,
        UsageVendorState::Warning => 1,
        UsageVendorState::Rejected => 2,
        UsageVendorState::Unknown => 3,
    }
}

fn source_to_i64(source: UsageSource) -> i64 {
    match source {
        UsageSource::Probe => 0,
        UsageSource::StreamEvent => 1,
    }
}
