use super::super::UsageVendorState;
use super::query::decode_sample_row;
use super::reduce::{detect_reset, SampleRow};
use super::retraction::{drop_retracted, Retraction, RETRACTION_SECONDS};
use super::schema::{
    open_history_store, provider_usage_history_path, read_meta_f64,
    store_bytes, write_meta, COMPACT_MIN_INTERVAL_SECONDS,
    EVENT_RETENTION_DAYS, EVICT_BATCH_SIZE, HOUR_SECONDS, MAX_EVICT_BATCHES,
    MAX_USAGE_HISTORY_BYTES, ROLLUP_RETENTION_DAYS,
};
use rusqlite::TransactionBehavior;
use rusqlite::{params, Connection, OptionalExtension, Transaction};
use std::collections::BTreeMap;
use std::path::Path;

pub fn prune_provider_usage_history(
    sase_home: &Path,
    retention_days: u32,
    now: f64,
) -> Result<(), String> {
    if !now.is_finite() || now <= 0.0 {
        return Err("current timestamp must be finite and positive".to_string());
    }
    let path = provider_usage_history_path(sase_home);
    if !path.exists() {
        return Ok(());
    }
    compact_history_store(
        sase_home,
        now,
        retention_days,
        MAX_USAGE_HISTORY_BYTES,
        true,
    )
}

pub(crate) fn compact_history_store(
    sase_home: &Path,
    now: f64,
    retention_days: u32,
    max_bytes: u64,
    force: bool,
) -> Result<(), String> {
    let path = provider_usage_history_path(sase_home);
    if !path.exists() {
        return Ok(());
    }
    let mut conn = open_history_store(sase_home)?;
    compact_open_store(&mut conn, &path, now, retention_days, max_bytes, force)
}

pub(super) fn compact_open_store(
    conn: &mut Connection,
    path: &Path,
    now: f64,
    retention_days: u32,
    max_bytes: u64,
    force: bool,
) -> Result<(), String> {
    if !force {
        if let Some(last) = read_meta_f64(conn, "last_compacted_ts")? {
            if now - last < COMPACT_MIN_INTERVAL_SECONDS {
                return Ok(());
            }
        }
    }
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|error| error.to_string())?;
    fold_raw_samples(&tx, now, retention_days)?;
    prune_expired(&tx, now)?;
    write_meta(&tx, "last_compacted_ts", &now.to_string())?;
    tx.commit().map_err(|error| error.to_string())?;
    enforce_size_cap(conn, path, max_bytes)?;
    Ok(())
}

#[derive(Debug, Clone)]
struct RollupAcc {
    sample_count: i64,
    used_min: f64,
    used_max: f64,
    used_first: f64,
    used_last: f64,
    resets_at_last: Option<f64>,
    reset_count: i64,
    exhausted_count: i64,
    rejected_count: i64,
}

fn fold_raw_samples(
    tx: &Transaction<'_>,
    now: f64,
    retention_days: u32,
) -> Result<(), String> {
    let cutoff = now - f64::from(retention_days) * 86_400.0;
    let mut grouped: BTreeMap<(i64, i64), RollupAcc> = BTreeMap::new();
    for series_id in load_series_before(tx, cutoff)? {
        let (standing, retractions) =
            drop_retracted(load_samples_to_fold(tx, series_id, cutoff)?);
        // This pass discards the reading that exposes these runs, so nothing
        // could recognize what is left of them later.
        for retraction in &retractions {
            if retraction.previous.observed_at < cutoff {
                forget_retraction(tx, retraction)?;
            }
        }
        let expired = standing.partition_point(|s| s.observed_at < cutoff);
        fold_series(&standing[..expired], &mut grouped);
    }
    for ((series_id, bucket), acc) in grouped {
        upsert_rollup(tx, series_id, bucket as f64, &acc)?;
    }
    tx.execute("DELETE FROM usage_samples WHERE observed_at < ?1", [cutoff])
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn load_series_before(
    tx: &Transaction<'_>,
    cutoff: f64,
) -> Result<Vec<i64>, String> {
    let mut stmt = tx
        .prepare(
            "SELECT DISTINCT series_id FROM usage_samples
             WHERE observed_at < ?1",
        )
        .map_err(|error| error.to_string())?;
    let rows = stmt
        .query_map([cutoff], |row| row.get(0))
        .map_err(|error| error.to_string())?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())
}

/// Load one series' expired samples in time order, plus the newer ones that
/// show whether a run beginning at the cutoff was taken back.
fn load_samples_to_fold(
    tx: &Transaction<'_>,
    series_id: i64,
    cutoff: f64,
) -> Result<Vec<SampleRow>, String> {
    let mut stmt = tx
        .prepare(
            "SELECT series_id, observed_at, used_percent, resets_at,
                    period_start, duration_seconds, vendor_state, source
             FROM usage_samples
             WHERE series_id = ?1
               AND observed_at <= ?3 + COALESCE(
                   (SELECT MIN(observed_at) FROM usage_samples
                    WHERE series_id = ?1 AND observed_at >= ?2),
                   ?2
               )
             ORDER BY observed_at ASC",
        )
        .map_err(|error| error.to_string())?;
    let rows = stmt
        .query_map(
            params![series_id, cutoff, RETRACTION_SECONDS],
            decode_sample_row,
        )
        .map_err(|error| error.to_string())?;
    rows.collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())
}

/// Delete a retracted run and the events the writer derived from it.
fn forget_retraction(
    tx: &Transaction<'_>,
    retraction: &Retraction,
) -> Result<(), String> {
    let series_id = retraction.previous.series_id;
    let after = retraction.previous.observed_at;
    let returned = retraction.returned.observed_at;
    tx.execute(
        "DELETE FROM usage_samples
         WHERE series_id = ?1 AND observed_at > ?2 AND observed_at < ?3",
        params![series_id, after, returned],
    )
    .map_err(|error| error.to_string())?;
    let mut stmt = tx
        .prepare(
            "SELECT event_id, ts, kind FROM usage_events
             WHERE series_id = ?1 AND ts > ?2 AND ts <= ?3",
        )
        .map_err(|error| error.to_string())?;
    let events = stmt
        .query_map(params![series_id, after, returned], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<(i64, f64, String)>, _>>()
        .map_err(|error| error.to_string())?;
    for (event_id, ts, kind) in events {
        if retraction.explains_event(series_id, ts, &kind) {
            tx.execute(
                "DELETE FROM usage_events WHERE event_id = ?1",
                [event_id],
            )
            .map_err(|error| error.to_string())?;
        }
    }
    Ok(())
}

/// Fold one series' samples, in time order, into its hourly rollups.
fn fold_series(
    samples: &[SampleRow],
    grouped: &mut BTreeMap<(i64, i64), RollupAcc>,
) {
    let mut previous: Option<&SampleRow> = None;
    for sample in samples {
        let bucket = hour_bucket(sample.observed_at);
        let reset =
            previous.is_some_and(|prev| detect_reset(prev, sample).is_some());
        let entry =
            grouped
                .entry((sample.series_id, bucket))
                .or_insert(RollupAcc {
                    sample_count: 0,
                    used_min: sample.used_percent,
                    used_max: sample.used_percent,
                    used_first: sample.used_percent,
                    used_last: sample.used_percent,
                    resets_at_last: sample.resets_at,
                    reset_count: 0,
                    exhausted_count: 0,
                    rejected_count: 0,
                });
        if entry.sample_count == 0 {
            entry.used_first = sample.used_percent;
            entry.used_min = sample.used_percent;
            entry.used_max = sample.used_percent;
        }
        entry.sample_count += 1;
        entry.used_min = entry.used_min.min(sample.used_percent);
        entry.used_max = entry.used_max.max(sample.used_percent);
        entry.used_last = sample.used_percent;
        entry.resets_at_last = sample.resets_at;
        if reset {
            entry.reset_count += 1;
        }
        if sample.used_percent >= 100.0 {
            entry.exhausted_count += 1;
        }
        if sample.vendor_state == UsageVendorState::Rejected {
            entry.rejected_count += 1;
        }
        previous = Some(sample);
    }
}

fn upsert_rollup(
    tx: &Transaction<'_>,
    series_id: i64,
    bucket_ts: f64,
    acc: &RollupAcc,
) -> Result<(), String> {
    tx.execute(
        "INSERT INTO usage_rollup_1h (
            series_id, bucket_ts, sample_count, used_min, used_max,
            used_first, used_last, resets_at_last, reset_count,
            exhausted_count, rejected_count
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
        ON CONFLICT(series_id, bucket_ts) DO UPDATE SET
            sample_count = usage_rollup_1h.sample_count + excluded.sample_count,
            used_min = MIN(usage_rollup_1h.used_min, excluded.used_min),
            used_max = MAX(usage_rollup_1h.used_max, excluded.used_max),
            used_last = excluded.used_last,
            resets_at_last = excluded.resets_at_last,
            reset_count = usage_rollup_1h.reset_count + excluded.reset_count,
            exhausted_count =
                usage_rollup_1h.exhausted_count + excluded.exhausted_count,
            rejected_count =
                usage_rollup_1h.rejected_count + excluded.rejected_count",
        params![
            series_id,
            bucket_ts,
            acc.sample_count,
            acc.used_min,
            acc.used_max,
            acc.used_first,
            acc.used_last,
            acc.resets_at_last,
            acc.reset_count,
            acc.exhausted_count,
            acc.rejected_count,
        ],
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

fn prune_expired(tx: &Transaction<'_>, now: f64) -> Result<(), String> {
    let rollup_cutoff = now - f64::from(ROLLUP_RETENTION_DAYS) * 86_400.0;
    let event_cutoff = now - f64::from(EVENT_RETENTION_DAYS) * 86_400.0;
    tx.execute(
        "DELETE FROM usage_rollup_1h WHERE bucket_ts < ?1",
        [rollup_cutoff],
    )
    .map_err(|error| error.to_string())?;
    tx.execute(
        "DELETE FROM usage_cycles WHERE last_observed_ts < ?1",
        [rollup_cutoff],
    )
    .map_err(|error| error.to_string())?;
    tx.execute("DELETE FROM usage_events WHERE ts < ?1", [event_cutoff])
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn enforce_size_cap(
    conn: &mut Connection,
    path: &Path,
    max_bytes: u64,
) -> Result<(), String> {
    for _ in 0..MAX_EVICT_BATCHES {
        if store_bytes(path) <= max_bytes {
            return Ok(());
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|error| error.to_string())?;
        let (deleted, cutoff) = evict_oldest_batch(&tx)?;
        if let Some(cutoff) = cutoff {
            let previous =
                read_meta_f64(&tx, "truncated_before_ts")?.unwrap_or(0.0);
            if cutoff > previous {
                write_meta(&tx, "truncated_before_ts", &cutoff.to_string())?;
            }
        }
        tx.commit().map_err(|error| error.to_string())?;
        let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        if deleted == 0 {
            let _ = conn.execute_batch("VACUUM;");
            break;
        }
    }
    Ok(())
}

fn evict_oldest_batch(
    tx: &Transaction<'_>,
) -> Result<(u64, Option<f64>), String> {
    let cutoff: Option<f64> = tx
        .query_row(
            "SELECT MAX(observed_at) FROM (
                SELECT observed_at FROM usage_samples
                ORDER BY observed_at ASC
                LIMIT ?1
            )",
            [EVICT_BATCH_SIZE],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| error.to_string())?
        .flatten();
    if let Some(cutoff) = cutoff {
        let deleted = tx
            .execute(
                "DELETE FROM usage_samples WHERE observed_at IN (
                    SELECT observed_at FROM usage_samples
                    ORDER BY observed_at ASC
                    LIMIT ?1
                )",
                [EVICT_BATCH_SIZE],
            )
            .map_err(|error| error.to_string())? as u64;
        if deleted > 0 {
            return Ok((deleted, Some(cutoff)));
        }
    }
    let rollup_cutoff: Option<f64> = tx
        .query_row(
            "SELECT MAX(bucket_ts) FROM (
                SELECT bucket_ts FROM usage_rollup_1h
                ORDER BY bucket_ts ASC
                LIMIT ?1
            )",
            [EVICT_BATCH_SIZE],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| error.to_string())?
        .flatten();
    if let Some(cutoff) = rollup_cutoff {
        let deleted = tx
            .execute(
                "DELETE FROM usage_rollup_1h WHERE bucket_ts IN (
                    SELECT bucket_ts FROM usage_rollup_1h
                    ORDER BY bucket_ts ASC
                    LIMIT ?1
                )",
                [EVICT_BATCH_SIZE],
            )
            .map_err(|error| error.to_string())? as u64;
        if deleted > 0 {
            return Ok((deleted, Some(cutoff)));
        }
    }
    let cycle_deleted = tx
        .execute(
            "DELETE FROM usage_cycles WHERE (series_id, cycle_start_ts) IN (
                SELECT series_id, cycle_start_ts FROM usage_cycles
                ORDER BY first_observed_ts ASC
                LIMIT ?1
            )",
            [EVICT_BATCH_SIZE],
        )
        .map_err(|error| error.to_string())? as u64;
    if cycle_deleted > 0 {
        return Ok((cycle_deleted, None));
    }
    let event_deleted = tx
        .execute(
            "DELETE FROM usage_events WHERE event_id IN (
                SELECT event_id FROM usage_events
                ORDER BY ts ASC
                LIMIT ?1
            )",
            [EVICT_BATCH_SIZE],
        )
        .map_err(|error| error.to_string())? as u64;
    Ok((event_deleted, None))
}

fn hour_bucket(observed_at: f64) -> i64 {
    let seconds = observed_at.floor() as i64;
    seconds - seconds.rem_euclid(HOUR_SECONDS as i64)
}
