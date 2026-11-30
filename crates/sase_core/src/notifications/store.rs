use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Duration as ChronoDuration, SecondsFormat, Utc};
use fs2::FileExt;

use super::generation::{
    bump_generation, generation_for_missing_store, read_generation,
};
use super::payloads::{self, BLOB_GC_GRACE};
use super::tabs::{tab_key_for, tabs_and_counts_for};
use super::wire::{
    notification_activity_at, NotificationAgentKeyWire,
    NotificationAppendRequestWire, NotificationCompactionOutcomeWire,
    NotificationCompactionRequestWire, NotificationCountsWire,
    NotificationPlusOneActionWire, NotificationPlusOneOutcomeWire,
    NotificationPlusOneRequestWire, NotificationPlusOneWire,
    NotificationReconcileOutcomeWire, NotificationReconcileRequestWire,
    NotificationStateUpdateWire, NotificationStoreSnapshotWire,
    NotificationStoreStatsWire, NotificationUpdateOutcomeWire,
    NotificationUpsertActionWire, NotificationUpsertOutcomeWire,
    NotificationUpsertRequestWire, NotificationWire,
    NOTIFICATION_PLUS_ONE_COALESCE_WINDOW_SECONDS,
    NOTIFICATION_PLUS_ONE_MAX_ENTRIES, NOTIFICATION_PLUS_ONE_NOTE_MAX_CHARS,
    NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
    NOTIFICATION_WAIT_CHECKS_PLUS_ONE_MAX_ENTRIES,
    NOTIFICATION_WAIT_CHECKS_SENDER,
};

const STALE_TEMP_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);
const NOTIFICATION_COMPACTION_RETENTION_DAYS: i64 = 3;
const NOTIFICATION_COMPACTION_DISMISSED_ROW_THRESHOLD: usize = 1_000;
const NOTIFICATION_COMPACTION_FILE_SIZE_THRESHOLD_BYTES: u64 = 4 * 1024 * 1024;

pub fn read_notifications_snapshot(
    path: &Path,
    include_dismissed: bool,
) -> Result<NotificationStoreSnapshotWire, String> {
    read_notifications_snapshot_with_options(path, include_dismissed, false)
}

/// Read the user-facing current notification state, atomically reconciling
/// every due or malformed legacy snooze before returning the snapshot.
pub fn read_current_notifications_snapshot(
    path: &Path,
    include_dismissed: bool,
) -> Result<NotificationStoreSnapshotWire, String> {
    read_notifications_snapshot_expiring_snoozes(
        path,
        include_dismissed,
        DateTime::<Utc>::from(SystemTime::now()),
    )
}

/// Resolve payload values, returning `None` when a referenced sidecar is missing.
pub fn resolve_notification_payloads(
    path: &Path,
    values: &[String],
) -> Result<Vec<Option<String>>, String> {
    payloads::resolve_payloads(path, values)
}

/// Run an explicit compaction pass, optional payload externalization, and sidecar GC.
pub fn compact_notification_store(
    path: &Path,
    request: &NotificationCompactionRequestWire,
) -> Result<NotificationCompactionOutcomeWire, String> {
    let lock = open_lock_file(path)?;
    lock.lock_exclusive().map_err(|error| error.to_string())?;
    let result = (|| {
        let (rows, _) = read_rows_unlocked(path, true)?;
        let compaction = maybe_compact_notifications_unlocked(
            path,
            rows,
            DateTime::<Utc>::from(SystemTime::now()),
            request.externalize_limit_bytes,
            true,
        )?;
        let rewritten = compaction.rewritten();
        if rewritten {
            write_notifications_atomic(path, &compaction.rows)?;
        }
        let sidecars_deleted = payloads::delete_unreferenced(
            path,
            &compaction.rows,
            SystemTime::now(),
            BLOB_GC_GRACE,
        )?;
        Ok(NotificationCompactionOutcomeWire {
            schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
            archived_count: compaction.archived_count,
            externalized_count: compaction.externalized_count,
            broken_files_dropped: compaction.broken_files_dropped,
            sidecars_deleted,
            rewritten,
        })
    })();
    unlock(lock)?;
    result
}

pub fn read_notifications_snapshot_with_options(
    path: &Path,
    include_dismissed: bool,
    expire_due_snoozes: bool,
) -> Result<NotificationStoreSnapshotWire, String> {
    if expire_due_snoozes {
        return read_current_notifications_snapshot(path, include_dismissed);
    }
    let Some(parent) = path.parent() else {
        return Err(format!(
            "notification path has no parent: {}",
            path.display()
        ));
    };
    if !path.exists() {
        return Ok(snapshot_from_rows(
            Vec::new(),
            NotificationStoreStatsWire::default(),
            generation_for_missing_store(path),
        ));
    }

    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let lock = open_lock_file(path)?;
    if notification_file_size(path)
        >= NOTIFICATION_COMPACTION_FILE_SIZE_THRESHOLD_BYTES
    {
        lock.lock_exclusive().map_err(|e| e.to_string())?;
        let result = read_notifications_snapshot_rewriting_if_needed(
            path,
            include_dismissed,
            DateTime::<Utc>::from(SystemTime::now()),
            false,
        );
        unlock(lock)?;
        return result;
    }

    FileExt::lock_shared(&lock).map_err(|e| e.to_string())?;
    let result = read_rows(path, include_dismissed).and_then(
        |(notifications, stats)| {
            read_generation(path)
                .map(|generation| (notifications, stats, generation))
        },
    );
    unlock(lock)?;
    let (notifications, stats, generation) = result?;
    if should_recheck_for_notification_compaction(
        path,
        &notifications,
        &stats,
        include_dismissed,
    ) {
        return read_notifications_snapshot_with_exclusive_compaction(
            path,
            include_dismissed,
            DateTime::<Utc>::from(SystemTime::now()),
        );
    }
    Ok(snapshot_from_rows(notifications, stats, generation))
}

fn read_notifications_snapshot_expiring_snoozes(
    path: &Path,
    include_dismissed: bool,
    now: DateTime<Utc>,
) -> Result<NotificationStoreSnapshotWire, String> {
    let lock = open_lock_file(path)?;
    lock.lock_exclusive().map_err(|e| e.to_string())?;

    let result = read_notifications_snapshot_rewriting_if_needed(
        path,
        include_dismissed,
        now,
        true,
    );

    unlock(lock)?;
    result
}

fn read_notifications_snapshot_with_exclusive_compaction(
    path: &Path,
    include_dismissed: bool,
    now: DateTime<Utc>,
) -> Result<NotificationStoreSnapshotWire, String> {
    let lock = open_lock_file(path)?;
    lock.lock_exclusive().map_err(|e| e.to_string())?;
    let result = read_notifications_snapshot_rewriting_if_needed(
        path,
        include_dismissed,
        now,
        false,
    );
    unlock(lock)?;
    result
}

fn read_notifications_snapshot_rewriting_if_needed(
    path: &Path,
    include_dismissed: bool,
    now: DateTime<Utc>,
    expire_due_snoozes: bool,
) -> Result<NotificationStoreSnapshotWire, String> {
    let (mut rows, _) = read_rows_unlocked(path, true)?;
    let expired_ids = if expire_due_snoozes {
        expire_snoozes_in_rows(&mut rows, now)
    } else {
        Vec::new()
    };
    let compaction =
        maybe_compact_notifications_unlocked(path, rows, now, None, false)?;
    if !expired_ids.is_empty() || compaction.rewritten() {
        write_notifications_atomic(path, &compaction.rows)?;
        if compaction.should_gc {
            let _ = payloads::delete_unreferenced(
                path,
                &compaction.rows,
                SystemTime::now(),
                BLOB_GC_GRACE,
            )?;
        }
    }
    let (notifications, stats) = read_rows_unlocked(path, include_dismissed)?;
    // Sampled under the same exclusive lock after any write above, so
    // this is the post-compaction, post-expiry generation.
    let generation = read_generation(path)?;
    let mut snapshot = snapshot_from_rows(notifications, stats, generation);
    snapshot.expired_ids = expired_ids;
    Ok(snapshot)
}

/// Read every live row for the lean unread index, compacting exactly when
/// the snapshot reader would, and return the post-compaction rows.
///
/// The caller samples the generation after this returns, still under the
/// same lock, so the generation describes these rows.
pub(crate) fn compact_notifications_for_index_unlocked(
    path: &Path,
) -> Result<Vec<NotificationWire>, String> {
    let (rows, _) = read_rows_unlocked(path, true)?;
    let compaction = maybe_compact_notifications_unlocked(
        path,
        rows,
        DateTime::<Utc>::from(SystemTime::now()),
        None,
        false,
    )?;
    if compaction.rewritten() {
        write_notifications_atomic(path, &compaction.rows)?;
        if compaction.should_gc {
            let _ = payloads::delete_unreferenced(
                path,
                &compaction.rows,
                SystemTime::now(),
                BLOB_GC_GRACE,
            )?;
        }
        let (rows, _) = read_rows_unlocked(path, true)?;
        return Ok(rows);
    }
    Ok(compaction.rows)
}

pub fn append_notification(
    path: &Path,
    notification: &NotificationWire,
) -> Result<NotificationUpdateOutcomeWire, String> {
    append_notification_with_externalize_limit(path, notification, None, true)
}

/// Append one notification, optionally storing oversized values in sidecars.
pub fn append_notification_with_options(
    path: &Path,
    request: &NotificationAppendRequestWire,
) -> Result<NotificationUpdateOutcomeWire, String> {
    append_notification_with_externalize_limit(
        path,
        &request.notification,
        request.externalize_limit_bytes,
        true,
    )
}

pub fn append_notification_counts(
    path: &Path,
    notification: &NotificationWire,
) -> Result<NotificationUpdateOutcomeWire, String> {
    append_notification_with_externalize_limit(path, notification, None, false)
}

/// Append one notification with optional sidecars, returning mutation counts only.
pub fn append_notification_counts_with_options(
    path: &Path,
    request: &NotificationAppendRequestWire,
) -> Result<NotificationUpdateOutcomeWire, String> {
    append_notification_with_externalize_limit(
        path,
        &request.notification,
        request.externalize_limit_bytes,
        false,
    )
}

fn append_notification_with_externalize_limit(
    path: &Path,
    notification: &NotificationWire,
    externalize_limit_bytes: Option<u64>,
    include_notifications: bool,
) -> Result<NotificationUpdateOutcomeWire, String> {
    let lock = open_lock_file(path)?;
    lock.lock_exclusive().map_err(|e| e.to_string())?;

    let append_result = (|| {
        let mut stored = notification.clone();
        if let Some(limit) = externalize_limit_bytes {
            payloads::externalize_notification(path, &mut stored, limit)?;
        }
        append_notification_unlocked(path, &stored)
    })();

    let result = match append_result {
        Ok(()) => {
            if !include_notifications {
                Ok(outcome_without_rows(0, 0, 1, false, Vec::new()))
            } else {
                let (notifications, stats) = read_rows_unlocked(path, true)?;
                Ok(outcome_from_rows(
                    notifications,
                    stats,
                    0,
                    0,
                    1,
                    false,
                    Vec::new(),
                ))
            }
        }
        Err(e) => Err(e),
    };
    unlock(lock)?;
    result
}

fn append_notification_unlocked(
    path: &Path,
    notification: &NotificationWire,
) -> Result<(), String> {
    let parent = ensure_parent(path)?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| e.to_string())?;
    serde_json::to_writer(&mut file, notification)
        .map_err(|e| format!("failed to serialize notification: {e}"))?;
    file.write_all(b"\n").map_err(|e| e.to_string())?;
    file.flush().map_err(|e| e.to_string())?;
    // The append succeeded: bump inside the caller's exclusive lock. This
    // is the only bump for the append path.
    bump_generation(path)?;
    Ok(())
}

pub fn rewrite_notifications(
    path: &Path,
    notifications: &[NotificationWire],
) -> Result<NotificationUpdateOutcomeWire, String> {
    rewrite_notifications_with_options(path, notifications, true)
}

pub fn rewrite_notifications_counts(
    path: &Path,
    notifications: &[NotificationWire],
) -> Result<NotificationUpdateOutcomeWire, String> {
    rewrite_notifications_with_options(path, notifications, false)
}

fn rewrite_notifications_with_options(
    path: &Path,
    notifications: &[NotificationWire],
    include_notifications: bool,
) -> Result<NotificationUpdateOutcomeWire, String> {
    let lock = open_lock_file(path)?;
    lock.lock_exclusive().map_err(|e| e.to_string())?;
    let result = merge_and_rewrite_notifications_unlocked(path, notifications)
        .and_then(|()| {
            if !include_notifications {
                return Ok(outcome_without_rows(
                    notifications.len() as u64,
                    notifications.len() as u64,
                    0,
                    true,
                    Vec::new(),
                ));
            }
            let (rows, stats) = read_rows_unlocked(path, true)?;
            Ok(outcome_from_rows(
                rows,
                stats,
                notifications.len() as u64,
                notifications.len() as u64,
                0,
                true,
                Vec::new(),
            ))
        });
    unlock(lock)?;
    result
}

pub fn apply_notification_state_update(
    path: &Path,
    update: &NotificationStateUpdateWire,
) -> Result<NotificationUpdateOutcomeWire, String> {
    apply_notification_state_update_with_options(path, update, true)
}

pub fn apply_notification_state_update_counts(
    path: &Path,
    update: &NotificationStateUpdateWire,
) -> Result<NotificationUpdateOutcomeWire, String> {
    apply_notification_state_update_with_options(path, update, false)
}

fn apply_notification_state_update_with_options(
    path: &Path,
    update: &NotificationStateUpdateWire,
    include_notifications: bool,
) -> Result<NotificationUpdateOutcomeWire, String> {
    let lock = open_lock_file(path)?;
    lock.lock_exclusive().map_err(|e| e.to_string())?;

    let result = (|| {
        if let NotificationStateUpdateWire::RewriteAll { notifications } =
            update
        {
            merge_and_rewrite_notifications_unlocked(path, notifications)?;
            if !include_notifications {
                return Ok(outcome_without_rows(
                    notifications.len() as u64,
                    notifications.len() as u64,
                    0,
                    true,
                    Vec::new(),
                ));
            }
            let (rows, stats) = read_rows_unlocked(path, true)?;
            return Ok(outcome_from_rows(
                rows,
                stats,
                notifications.len() as u64,
                notifications.len() as u64,
                0,
                true,
                Vec::new(),
            ));
        }

        let (mut rows, stats_before) = read_rows_unlocked(path, true)?;
        let mut matched_count = 0_u64;
        let mut changed_count = 0_u64;
        let mut expired_ids = Vec::new();

        match update {
            NotificationStateUpdateWire::MarkRead { id } => {
                for n in &mut rows {
                    if n.id == *id {
                        matched_count += 1;
                        if !n.read {
                            n.read = true;
                            changed_count += 1;
                        }
                        break;
                    }
                }
            }
            NotificationStateUpdateWire::MarkAllRead => {
                for n in &mut rows {
                    if !n.read {
                        matched_count += 1;
                        n.read = true;
                        changed_count += 1;
                    }
                }
            }
            NotificationStateUpdateWire::MarkTabRead { tab_key } => {
                for n in &mut rows {
                    if n.read {
                        continue;
                    }
                    if tab_key_for(n).0 == *tab_key {
                        matched_count += 1;
                        n.read = true;
                        changed_count += 1;
                    }
                }
            }
            NotificationStateUpdateWire::MarkDismissed { id } => {
                let dismissed_at =
                    format_utc_python_iso(DateTime::<Utc>::from(SystemTime::now()));
                for n in &mut rows {
                    if n.id == *id {
                        matched_count += 1;
                        if !n.dismissed || n.snooze_until.is_some() {
                            n.dismissed = true;
                            n.snooze_until = None;
                            n.dismissed_at = Some(dismissed_at.clone());
                            changed_count += 1;
                        } else if n.dismissed_at.is_none() {
                            // Backfill the timestamp on an already-dismissed
                            // legacy row so resurface waits a full hour from
                            // a known instant instead of inferring it.
                            n.dismissed_at = Some(dismissed_at.clone());
                            changed_count += 1;
                        }
                        break;
                    }
                }
            }
            NotificationStateUpdateWire::MarkManyDismissed { ids } => {
                let ids: BTreeSet<&str> =
                    ids.iter().map(String::as_str).collect();
                let dismissed_at =
                    format_utc_python_iso(DateTime::<Utc>::from(SystemTime::now()));
                for n in &mut rows {
                    if ids.contains(n.id.as_str()) {
                        matched_count += 1;
                        if !n.dismissed || n.snooze_until.is_some() {
                            n.dismissed = true;
                            n.snooze_until = None;
                            n.dismissed_at = Some(dismissed_at.clone());
                            changed_count += 1;
                        } else if n.dismissed_at.is_none() {
                            n.dismissed_at = Some(dismissed_at.clone());
                            changed_count += 1;
                        }
                    }
                }
            }
            NotificationStateUpdateWire::MarkUndismissed { id } => {
                for n in &mut rows {
                    if n.id == *id {
                        matched_count += 1;
                        if n.dismissed {
                            n.dismissed = false;
                            n.dismissed_at = None;
                            changed_count += 1;
                        }
                        break;
                    }
                }
            }
            NotificationStateUpdateWire::MarkManyUndismissed { ids } => {
                let ids: BTreeSet<&str> =
                    ids.iter().map(String::as_str).collect();
                for n in &mut rows {
                    if ids.contains(n.id.as_str()) {
                        matched_count += 1;
                        if n.dismissed {
                            n.dismissed = false;
                            n.dismissed_at = None;
                            changed_count += 1;
                        }
                    }
                }
            }
            NotificationStateUpdateWire::MarkMuted { id, muted } => {
                for n in &mut rows {
                    if n.id == *id {
                        matched_count += 1;
                        if n.muted != *muted
                            || (!*muted && n.snooze_until.is_some())
                        {
                            n.muted = *muted;
                            if !*muted {
                                n.snooze_until = None;
                            }
                            changed_count += 1;
                        }
                        break;
                    }
                }
            }
            NotificationStateUpdateWire::MarkManyMuted { ids, muted } => {
                let ids: BTreeSet<&str> =
                    ids.iter().map(String::as_str).collect();
                for n in &mut rows {
                    if ids.contains(n.id.as_str()) {
                        matched_count += 1;
                        if n.muted != *muted
                            || (!*muted && n.snooze_until.is_some())
                        {
                            n.muted = *muted;
                            if !*muted {
                                n.snooze_until = None;
                            }
                            changed_count += 1;
                        }
                    }
                }
            }
            NotificationStateUpdateWire::MarkSnoozed { id, until } => {
                let until = validated_snooze_deadline(until)?;
                for n in &mut rows {
                    if n.id == *id {
                        if n.dismissed {
                            break;
                        }
                        matched_count += 1;
                        if !n.muted
                            || n.snooze_until.as_deref() != Some(until.as_str())
                        {
                            n.muted = true;
                            n.snooze_until = Some(until.clone());
                            changed_count += 1;
                        }
                        break;
                    }
                }
            }
            NotificationStateUpdateWire::MarkManySnoozed { ids, until } => {
                let until = validated_snooze_deadline(until)?;
                let ids: BTreeSet<&str> =
                    ids.iter().map(String::as_str).collect();
                for n in &mut rows {
                    if ids.contains(n.id.as_str()) && !n.dismissed {
                        matched_count += 1;
                        if !n.muted
                            || n.snooze_until.as_deref() != Some(until.as_str())
                        {
                            n.muted = true;
                            n.snooze_until = Some(until.clone());
                            changed_count += 1;
                        }
                    }
                }
            }
            NotificationStateUpdateWire::ExpireSnoozes { now } => {
                let now = parse_aware_utc(now, "expiry instant")?;
                expired_ids = expire_snoozes_in_rows(&mut rows, now);
                matched_count = expired_ids.len() as u64;
                changed_count = matched_count;
            }
            NotificationStateUpdateWire::DismissMatchingAgents { agents } => {
                let dismissed_at =
                    format_utc_python_iso(DateTime::<Utc>::from(SystemTime::now()));
                for n in &mut rows {
                    if n.dismissed {
                        continue;
                    }
                    if matches_agent_notification(n, agents) {
                        matched_count += 1;
                        n.dismissed = true;
                        n.snooze_until = None;
                        n.dismissed_at = Some(dismissed_at.clone());
                        changed_count += 1;
                    }
                }
            }
            NotificationStateUpdateWire::DismissAgentCompletionsMatchingAgents {
                agents,
            } => {
                let dismissed_at =
                    format_utc_python_iso(DateTime::<Utc>::from(SystemTime::now()));
                for n in &mut rows {
                    if n.dismissed {
                        continue;
                    }
                    if matches_agent_completion_notification_for_agents(n, agents)
                        || matches_agent_settlement_notification_for_agents(
                            n, agents,
                        )
                    {
                        matched_count += 1;
                        n.dismissed = true;
                        n.snooze_until = None;
                        n.dismissed_at = Some(dismissed_at.clone());
                        changed_count += 1;
                    }
                }
            }
            NotificationStateUpdateWire::DismissAgentCompletions => {
                let dismissed_at =
                    format_utc_python_iso(DateTime::<Utc>::from(SystemTime::now()));
                for n in &mut rows {
                    if n.dismissed {
                        continue;
                    }
                    if matches_agent_completion_notification(n) {
                        matched_count += 1;
                        n.dismissed = true;
                        n.snooze_until = None;
                        n.dismissed_at = Some(dismissed_at.clone());
                        changed_count += 1;
                    }
                }
            }
            NotificationStateUpdateWire::RewriteAll { .. } => unreachable!(),
        }

        if changed_count > 0 {
            merge_and_rewrite_notifications_unlocked(path, &rows)?;
            if !include_notifications {
                return Ok(outcome_without_rows(
                    matched_count,
                    changed_count,
                    0,
                    true,
                    expired_ids,
                ));
            }
            let (rows, stats) = read_rows_unlocked(path, true)?;
            Ok(outcome_from_rows(
                rows,
                stats,
                matched_count,
                changed_count,
                0,
                true,
                expired_ids,
            ))
        } else if !include_notifications {
            Ok(outcome_without_rows(
                matched_count,
                changed_count,
                0,
                false,
                expired_ids,
            ))
        } else {
            Ok(outcome_from_rows(
                rows,
                stats_before,
                matched_count,
                changed_count,
                0,
                false,
                expired_ids,
            ))
        }
    })();

    unlock(lock)?;
    result
}

/// Append one plus-one entry, addressed by exact id or `(sender, dedup_key)`.
///
/// A +1 never mutates `timestamp`, `resurfaced_at`, or any state flag. Missing
/// targets return `action: no_match` without writing. Invalid notes, senders,
/// or timestamps are errors.
pub fn append_notification_plus_one(
    path: &Path,
    request: &NotificationPlusOneRequestWire,
) -> Result<NotificationPlusOneOutcomeWire, String> {
    validate_plus_one_target(request)?;
    let prepared = PreparedPlusOne::from_parts(
        &request.timestamp,
        &request.sender,
        &request.note,
    )?;
    let lock = open_lock_file(path)?;
    lock.lock_exclusive().map_err(|e| e.to_string())?;

    let result = (|| {
        let (mut rows, _) = read_rows_unlocked(path, true)?;
        let Some(index) = find_plus_one_target(&rows, request) else {
            return Ok(NotificationPlusOneOutcomeWire {
                schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
                action: NotificationPlusOneActionWire::NoMatch,
                id: None,
                plus_one_count: 0,
                plus_ones_dropped: 0,
                notification: None,
            });
        };
        if let Some(action) = plus_one_no_op_action(
            &rows[index],
            &prepared,
            request.plus_one_dismissed,
            request.coalesce_window_seconds,
        ) {
            return Ok(plus_one_no_op_outcome(rows[index].clone(), action));
        }
        apply_prepared_plus_one(&mut rows[index], &prepared);
        let notification = rows[index].clone();
        merge_and_rewrite_notifications_unlocked(path, &rows)?;
        Ok(applied_plus_one_outcome(notification))
    })();

    unlock(lock)?;
    result
}

/// Create a minted row, or +1 the newest matching `(sender, dedup_key)` row.
///
/// No `dedup_key` is today's append. A matching key appends a +1 instead of
/// creating. `supersedes` retires matching rows only on the create branch.
pub fn upsert_notification(
    path: &Path,
    request: &NotificationUpsertRequestWire,
) -> Result<NotificationUpsertOutcomeWire, String> {
    let notification = &request.notification;
    let dedup_key = notification
        .dedup_key
        .as_deref()
        .filter(|key| !key.is_empty());
    let Some(dedup_key) = dedup_key else {
        return append_as_created(
            path,
            notification,
            request.externalize_limit_bytes,
        );
    };

    let plus_one_note = request
        .plus_one_note
        .as_deref()
        .ok_or_else(|| "dedup_key requires plus_one_note".to_string())?;
    let plus_one_timestamp = request
        .plus_one_timestamp
        .as_deref()
        .filter(|value| !value.is_empty())
        .unwrap_or(notification.timestamp.as_str());
    let prepared = PreparedPlusOne::from_parts(
        plus_one_timestamp,
        &notification.sender,
        plus_one_note,
    )?;
    let retirement = request
        .supersedes
        .as_deref()
        .filter(|key| !key.is_empty())
        .map(|old_key| {
            PreparedPlusOne::from_parts(
                plus_one_timestamp,
                &notification.sender,
                &supersede_note(notification),
            )
            .map(|prepared| (old_key.to_string(), prepared))
        })
        .transpose()?;

    let lock = open_lock_file(path)?;
    lock.lock_exclusive().map_err(|e| e.to_string())?;

    let result = (|| {
        let (mut rows, _) = read_rows_unlocked(path, true)?;
        if let Some(index) = find_newest_matching_index(&rows, |row| {
            row.sender == notification.sender
                && row.dedup_key.as_deref() == Some(dedup_key)
        }) {
            if let Some(action) = plus_one_no_op_action(
                &rows[index],
                &prepared,
                request.plus_one_dismissed,
                request.coalesce_window_seconds,
            ) {
                return Ok(upsert_no_op_outcome(rows[index].clone(), action));
            }
            apply_prepared_plus_one(&mut rows[index], &prepared);
            let updated = rows[index].clone();
            merge_and_rewrite_notifications_unlocked(path, &rows)?;
            return Ok(plus_oned_upsert_outcome(updated));
        }

        let mut superseded_ids = Vec::new();
        if let Some((old_key, retirement)) = retirement.as_ref() {
            for row in &mut rows {
                if row.sender == notification.sender
                    && row.dedup_key.as_deref() == Some(old_key.as_str())
                {
                    apply_prepared_plus_one(row, retirement);
                    row.dismissed = true;
                    superseded_ids.push(row.id.clone());
                }
            }
        }

        let mut stored = notification.clone();
        if let Some(limit) = request.externalize_limit_bytes {
            payloads::externalize_notification(path, &mut stored, limit)?;
        }
        rows.push(stored.clone());
        merge_and_rewrite_notifications_unlocked(path, &rows)?;
        Ok(created_upsert_outcome(stored, superseded_ids))
    })();

    unlock(lock)?;
    result
}

#[derive(Debug, Clone)]
struct PreparedPlusOne {
    timestamp: String,
    sender: String,
    note: String,
}

impl PreparedPlusOne {
    fn from_parts(
        timestamp: &str,
        sender: &str,
        note: &str,
    ) -> Result<Self, String> {
        let sender = sender.trim();
        if sender.is_empty() {
            return Err("plus-one sender cannot be empty or blank".to_string());
        }
        parse_aware_utc(timestamp, "plus-one timestamp")?;
        Ok(Self {
            timestamp: timestamp.to_string(),
            sender: sender.to_string(),
            note: normalize_plus_one_note(note)?,
        })
    }
}

fn normalize_plus_one_note(note: &str) -> Result<String, String> {
    let collapsed = note.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return Err("plus-one note cannot be empty or blank".to_string());
    }
    Ok(collapsed
        .chars()
        .take(NOTIFICATION_PLUS_ONE_NOTE_MAX_CHARS)
        .collect())
}

fn plus_one_no_op_action(
    row: &NotificationWire,
    prepared: &PreparedPlusOne,
    plus_one_dismissed: bool,
    coalesce_window_seconds: Option<u64>,
) -> Option<NotificationPlusOneActionWire> {
    if row.dismissed && !plus_one_dismissed {
        return Some(NotificationPlusOneActionWire::SkippedDismissed);
    }
    identical_plus_one_within_window(row, prepared, coalesce_window_seconds)
        .then_some(NotificationPlusOneActionWire::Coalesced)
}

fn identical_plus_one_within_window(
    row: &NotificationWire,
    prepared: &PreparedPlusOne,
    coalesce_window_seconds: Option<u64>,
) -> bool {
    let window = coalesce_window_seconds
        .unwrap_or(NOTIFICATION_PLUS_ONE_COALESCE_WINDOW_SECONDS);
    if window == 0 {
        return false;
    }
    let Some(last) = row.plus_ones.last() else {
        return false;
    };
    if last.sender.trim() != prepared.sender
        || normalize_plus_one_note(&last.note).ok().as_deref()
            != Some(prepared.note.as_str())
    {
        return false;
    }
    let Ok(previous_at) =
        parse_aware_utc(&last.timestamp, "plus-one timestamp")
    else {
        return false;
    };
    let Ok(current_at) =
        parse_aware_utc(&prepared.timestamp, "plus-one timestamp")
    else {
        return false;
    };
    let Ok(elapsed) = current_at.signed_duration_since(previous_at).to_std()
    else {
        return false;
    };
    elapsed <= Duration::from_secs(window)
}

fn validate_plus_one_target(
    request: &NotificationPlusOneRequestWire,
) -> Result<(), String> {
    let has_id = request
        .id
        .as_deref()
        .map(str::trim)
        .is_some_and(|id| !id.is_empty());
    let has_key = request
        .dedup_key
        .as_deref()
        .is_some_and(|key| !key.is_empty());
    if has_id || has_key {
        Ok(())
    } else {
        Err("plus-one request requires id or dedup_key".to_string())
    }
}

fn find_plus_one_target(
    rows: &[NotificationWire],
    request: &NotificationPlusOneRequestWire,
) -> Option<usize> {
    let id = request
        .id
        .as_deref()
        .map(str::trim)
        .filter(|id| !id.is_empty());
    if let Some(id) = id {
        return find_newest_matching_index(rows, |row| row.id == id);
    }
    let key = request.dedup_key.as_deref().filter(|key| !key.is_empty())?;
    let sender = request.sender.trim();
    if sender.is_empty() {
        return None;
    }
    find_newest_matching_index(rows, |row| {
        row.sender == sender && row.dedup_key.as_deref() == Some(key)
    })
}

fn find_newest_matching_index(
    rows: &[NotificationWire],
    predicate: impl Fn(&NotificationWire) -> bool,
) -> Option<usize> {
    let mut best: Option<(usize, DateTime<Utc>)> = None;
    for (index, row) in rows.iter().enumerate() {
        if !predicate(row) {
            continue;
        }
        let timestamp = DateTime::parse_from_rfc3339(&row.timestamp)
            .map(|value| value.with_timezone(&Utc))
            .unwrap_or_else(|_| DateTime::<Utc>::from(UNIX_EPOCH));
        match best {
            None => best = Some((index, timestamp)),
            Some((_, best_timestamp)) if timestamp >= best_timestamp => {
                best = Some((index, timestamp));
            }
            _ => {}
        }
    }
    best.map(|(index, _)| index)
}

fn plus_one_cap_for(sender: &str) -> usize {
    if sender == NOTIFICATION_WAIT_CHECKS_SENDER {
        NOTIFICATION_WAIT_CHECKS_PLUS_ONE_MAX_ENTRIES
    } else {
        NOTIFICATION_PLUS_ONE_MAX_ENTRIES
    }
}

fn trim_plus_one_caps(rows: &mut [NotificationWire]) -> u64 {
    let mut normalized_count = 0_u64;
    for row in rows.iter_mut() {
        let cap = plus_one_cap_for(row.sender.as_str());
        if row.plus_ones.len() > cap {
            let removed = row.plus_ones.len() - cap;
            row.plus_ones.drain(0..removed);
            row.plus_ones_dropped =
                row.plus_ones_dropped.saturating_add(removed as u32);
            normalized_count += 1;
        }
    }
    normalized_count
}

fn apply_prepared_plus_one(
    row: &mut NotificationWire,
    plus_one: &PreparedPlusOne,
) {
    row.plus_ones.push(NotificationPlusOneWire {
        timestamp: plus_one.timestamp.clone(),
        sender: plus_one.sender.clone(),
        note: plus_one.note.clone(),
    });
    let cap = plus_one_cap_for(row.sender.as_str());
    while row.plus_ones.len() > cap {
        row.plus_ones.remove(0);
        row.plus_ones_dropped = row.plus_ones_dropped.saturating_add(1);
    }
}

fn supersede_note(notification: &NotificationWire) -> String {
    let summary = notification
        .notes
        .first()
        .map(String::as_str)
        .map(str::trim)
        .filter(|note| !note.is_empty())
        .unwrap_or(notification.id.as_str());
    format!("superseded by: {summary}")
}

fn append_as_created(
    path: &Path,
    notification: &NotificationWire,
    externalize_limit_bytes: Option<u64>,
) -> Result<NotificationUpsertOutcomeWire, String> {
    let outcome = if let Some(externalize_limit_bytes) = externalize_limit_bytes
    {
        append_notification_with_options(
            path,
            &NotificationAppendRequestWire {
                notification: notification.clone(),
                externalize_limit_bytes: Some(externalize_limit_bytes),
            },
        )?
    } else {
        append_notification(path, notification)?
    };
    let stored = outcome
        .notifications
        .into_iter()
        .find(|row| row.id == notification.id)
        .unwrap_or_else(|| notification.clone());
    Ok(created_upsert_outcome(stored, Vec::new()))
}

fn applied_plus_one_outcome(
    notification: NotificationWire,
) -> NotificationPlusOneOutcomeWire {
    plus_one_outcome(notification, NotificationPlusOneActionWire::Applied)
}

fn plus_one_no_op_outcome(
    notification: NotificationWire,
    action: NotificationPlusOneActionWire,
) -> NotificationPlusOneOutcomeWire {
    plus_one_outcome(notification, action)
}

fn plus_one_outcome(
    notification: NotificationWire,
    action: NotificationPlusOneActionWire,
) -> NotificationPlusOneOutcomeWire {
    NotificationPlusOneOutcomeWire {
        schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
        action,
        id: Some(notification.id.clone()),
        plus_one_count: notification.plus_one_count(),
        plus_ones_dropped: notification.plus_ones_dropped,
        notification: Some(notification),
    }
}

fn plus_oned_upsert_outcome(
    notification: NotificationWire,
) -> NotificationUpsertOutcomeWire {
    NotificationUpsertOutcomeWire {
        schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
        action: NotificationUpsertActionWire::PlusOned,
        id: Some(notification.id.clone()),
        plus_one_count: notification.plus_one_count(),
        plus_ones_dropped: notification.plus_ones_dropped,
        superseded_ids: Vec::new(),
        notification: Some(notification),
    }
}

fn upsert_no_op_outcome(
    notification: NotificationWire,
    action: NotificationPlusOneActionWire,
) -> NotificationUpsertOutcomeWire {
    NotificationUpsertOutcomeWire {
        schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
        action: match action {
            NotificationPlusOneActionWire::Coalesced => {
                NotificationUpsertActionWire::Coalesced
            }
            NotificationPlusOneActionWire::SkippedDismissed => {
                NotificationUpsertActionWire::SkippedDismissed
            }
            NotificationPlusOneActionWire::Applied
            | NotificationPlusOneActionWire::NoMatch => unreachable!(),
        },
        id: Some(notification.id.clone()),
        plus_one_count: notification.plus_one_count(),
        plus_ones_dropped: notification.plus_ones_dropped,
        superseded_ids: Vec::new(),
        notification: Some(notification),
    }
}

fn created_upsert_outcome(
    notification: NotificationWire,
    superseded_ids: Vec<String>,
) -> NotificationUpsertOutcomeWire {
    NotificationUpsertOutcomeWire {
        schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
        action: NotificationUpsertActionWire::Created,
        id: Some(notification.id.clone()),
        plus_one_count: notification.plus_one_count(),
        plus_ones_dropped: notification.plus_ones_dropped,
        superseded_ids,
        notification: Some(notification),
    }
}

fn read_rows(
    path: &Path,
    include_dismissed: bool,
) -> Result<(Vec<NotificationWire>, NotificationStoreStatsWire), String> {
    read_rows_unlocked(path, include_dismissed)
}

pub(crate) fn read_rows_unlocked(
    path: &Path,
    include_dismissed: bool,
) -> Result<(Vec<NotificationWire>, NotificationStoreStatsWire), String> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok((Vec::new(), NotificationStoreStatsWire::default()));
        }
        Err(e) => return Err(e.to_string()),
    };

    let reader = BufReader::new(file);
    let mut rows = Vec::new();
    let mut stats = NotificationStoreStatsWire::default();
    for line in reader.lines() {
        let line = line.map_err(|e| e.to_string())?;
        stats.total_lines += 1;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            stats.blank_lines += 1;
            continue;
        }
        let value: serde_json::Value = match serde_json::from_str(trimmed) {
            Ok(value) => value,
            Err(_) => {
                stats.invalid_json_lines += 1;
                continue;
            }
        };
        let notification: NotificationWire =
            match serde_json::from_value::<NotificationWire>(value) {
                Ok(notification)
                    if !notification.id.is_empty()
                        && !notification.timestamp.is_empty()
                        && !notification.sender.is_empty() =>
                {
                    notification
                }
                _ => {
                    stats.invalid_record_lines += 1;
                    continue;
                }
            };
        stats.loaded_rows += 1;
        if !include_dismissed && notification.dismissed {
            stats.dismissed_filtered += 1;
            continue;
        }
        rows.push(notification);
    }
    Ok((rows, stats))
}

#[derive(Debug)]
struct NotificationCompaction {
    rows: Vec<NotificationWire>,
    archived_count: u64,
    normalized_count: u64,
    externalized_count: u64,
    broken_files_dropped: u64,
    should_gc: bool,
}

impl NotificationCompaction {
    fn rewritten(&self) -> bool {
        self.archived_count > 0
            || self.normalized_count > 0
            || self.externalized_count > 0
            || self.broken_files_dropped > 0
    }
}

fn should_recheck_for_notification_compaction(
    path: &Path,
    notifications: &[NotificationWire],
    stats: &NotificationStoreStatsWire,
    include_dismissed: bool,
) -> bool {
    if notification_file_size(path)
        >= NOTIFICATION_COMPACTION_FILE_SIZE_THRESHOLD_BYTES
    {
        return true;
    }
    let dismissed_count = if include_dismissed {
        notification_compaction_candidate_count(notifications)
    } else {
        stats.dismissed_filtered as usize
    };
    dismissed_count >= NOTIFICATION_COMPACTION_DISMISSED_ROW_THRESHOLD
}

fn notification_compaction_candidate_count(
    notifications: &[NotificationWire],
) -> usize {
    notifications
        .iter()
        .filter(|notification| {
            notification.dismissed && notification.snooze_until.is_none()
        })
        .count()
}

fn notification_file_size(path: &Path) -> u64 {
    path.metadata().map(|metadata| metadata.len()).unwrap_or(0)
}

fn maybe_compact_notifications_unlocked(
    path: &Path,
    rows: Vec<NotificationWire>,
    now: DateTime<Utc>,
    externalize_limit_bytes: Option<u64>,
    force: bool,
) -> Result<NotificationCompaction, String> {
    let mut rows = rows;
    let normalized_count = trim_plus_one_caps(&mut rows);
    let mut externalized_count = 0;
    if let Some(limit) = externalize_limit_bytes {
        for row in &mut rows {
            externalized_count +=
                payloads::externalize_notification(path, row, limit)?;
        }
    }
    let archive_due = notification_file_size(path)
        >= NOTIFICATION_COMPACTION_FILE_SIZE_THRESHOLD_BYTES
        || notification_compaction_candidate_count(&rows)
            >= NOTIFICATION_COMPACTION_DISMISSED_ROW_THRESHOLD;
    if !force
        && !archive_due
        && normalized_count == 0
        && externalized_count == 0
    {
        return Ok(NotificationCompaction {
            rows,
            archived_count: 0,
            normalized_count,
            externalized_count,
            broken_files_dropped: 0,
            should_gc: false,
        });
    }

    let broken_files_dropped = payloads::prune_broken_files(&mut rows);
    if !archive_due {
        return Ok(NotificationCompaction {
            rows,
            archived_count: 0,
            normalized_count,
            externalized_count,
            broken_files_dropped,
            should_gc: force
                || normalized_count > 0
                || externalized_count > 0
                || broken_files_dropped > 0,
        });
    }

    let cutoff =
        now - ChronoDuration::days(NOTIFICATION_COMPACTION_RETENTION_DAYS);
    let mut kept = Vec::with_capacity(rows.len());
    let mut archived = Vec::new();
    for row in rows {
        if notification_should_archive(&row, cutoff) {
            archived.push(row);
        } else {
            kept.push(row);
        }
    }

    if archived.is_empty() {
        return Ok(NotificationCompaction {
            rows: kept,
            archived_count: 0,
            normalized_count,
            externalized_count,
            broken_files_dropped,
            should_gc: force
                || normalized_count > 0
                || externalized_count > 0
                || broken_files_dropped > 0,
        });
    }

    append_notifications_to_archive(path, &archived)?;
    Ok(NotificationCompaction {
        rows: kept,
        archived_count: archived.len() as u64,
        normalized_count,
        externalized_count,
        broken_files_dropped,
        should_gc: true,
    })
}

fn notification_should_archive(
    notification: &NotificationWire,
    cutoff: DateTime<Utc>,
) -> bool {
    if !notification.dismissed || notification.snooze_until.is_some() {
        return false;
    }
    DateTime::parse_from_rfc3339(notification_activity_at(notification))
        .map(|value| value.with_timezone(&Utc) < cutoff)
        .unwrap_or(false)
}

/// Apply one inventory owner's reconcile write without clobbering anyone
/// else's rows.
///
/// The request carries only the rows this call created, refreshed, or
/// auto-dismissed — never a full-store snapshot. Under the exclusive store
/// lock the file is re-read and, per input row:
/// - absent on disk → appended as-is (created);
/// - present → the on-disk row is kept and only the closed owned set
///   (`icon`, `color`, `notes`, `tags`, `action`, `action_data`, `silent`)
///   is copied from the input, mirroring `_refresh_existing_notification`
///   in sase's `attention_inbox.py`. `read`/`dismissed` stay on disk,
///   except: (a) resurface when the on-disk row is dismissed carrying the
///   reversible marker while the input row is not dismissed → `read=false`,
///   `dismissed=false`; (b) auto-dismiss when the input row is dismissed
///   carrying the marker while the on-disk row is not dismissed →
///   `dismissed=true` with the marker. An on-disk dismissal without the
///   marker is a user dismissal: it stays dismissed and the marker is never
///   added.
/// - revision change: when `resurface_on_change_key` is set and the input
///   row's `action_data` value for it differs from the on-disk value (a
///   missing key counts as a value), the row takes the input's `read`,
///   `dismissed` and `resurfaced_at` before any marker rule applies. A user
///   dismissal therefore sticks only for the revision it was made on.
///   `semantic_change_key` (optional) keeps on-disk browsing when the
///   semantic digest is unchanged, even if the raw revision moved.
/// - `id`, `timestamp`, `sender`, `files`, `muted`, `snooze_until`,
///   `plus_ones`, `plus_ones_dropped` and `dedup_key` always come from disk,
///   and so does `resurfaced_at` unless the revision changed.
///
/// Rows absent from the input are untouched, so a dismissal committed by
/// another writer between the caller's snapshot read and this write
/// survives. The file is not rewritten (and the store generation does not
/// move) when nothing changed. Each input row lands in at most one outcome
/// bucket (created, resurfaced, dismissed, updated, in that priority); a
/// revision change that undismisses a dismissed row counts as resurfaced.
/// Input rows with an empty id are skipped.
pub fn reconcile_notification_rows(
    path: &Path,
    request: &NotificationReconcileRequestWire,
) -> Result<NotificationReconcileOutcomeWire, String> {
    let lock = open_lock_file(path)?;
    lock.lock_exclusive().map_err(|e| e.to_string())?;
    let result = reconcile_notification_rows_unlocked(path, request);
    unlock(lock)?;
    result
}

fn reconcile_notification_rows_unlocked(
    path: &Path,
    request: &NotificationReconcileRequestWire,
) -> Result<NotificationReconcileOutcomeWire, String> {
    let marker = request
        .reversible_dismiss_marker_key
        .as_deref()
        .filter(|key| !key.is_empty());
    let change_key = request
        .resurface_on_change_key
        .as_deref()
        .filter(|key| !key.is_empty());
    let (mut rows, _) = read_rows_unlocked(path, true)?;
    let mut outcome = NotificationReconcileOutcomeWire {
        schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
        ..NotificationReconcileOutcomeWire::default()
    };
    for input in &request.notifications {
        if input.id.is_empty() {
            continue;
        }
        let mut stored_input = input.clone();
        if let Some(limit) = request.externalize_limit_bytes {
            payloads::externalize_notification(path, &mut stored_input, limit)?;
        }
        let input = &stored_input;
        let Some(index) = rows.iter().position(|row| row.id == input.id) else {
            rows.push(input.clone());
            outcome.created += 1;
            continue;
        };
        let on_disk = rows[index].clone();
        let mut merged = on_disk.clone();
        merged.icon.clone_from(&input.icon);
        merged.color.clone_from(&input.color);
        merged.notes.clone_from(&input.notes);
        merged.tags.clone_from(&input.tags);
        merged.action.clone_from(&input.action);
        merged.action_data.clone_from(&input.action_data);
        merged.silent = input.silent;
        if request.refresh_files {
            merged.files.clone_from(&input.files);
        }
        let disk_has_marker = marker.is_some_and(|key| {
            on_disk.action_data.get(key) == Some(&"true".to_string())
        });
        let input_has_marker = marker.is_some_and(|key| {
            input.action_data.get(key) == Some(&"true".to_string())
        });
        let revision_changed = change_key.is_some_and(|key| {
            on_disk.action_data.get(key) != input.action_data.get(key)
        });
        let resurface = super::reconcile_activity::input_browsing_wins(
            request,
            &on_disk,
            input,
            revision_changed,
        );
        let mut transition: Option<&str> = None;
        if resurface {
            // A new revision needs renewed review: the input decides the
            // browsing state, whatever dismissal the old revision carried.
            merged.read = input.read;
            merged.dismissed = input.dismissed;
            merged.resurfaced_at.clone_from(&input.resurfaced_at);
            merged.dismissed_at.clone_from(&input.dismissed_at);
            if on_disk.dismissed && !merged.dismissed {
                merged.dismissed_at = None;
                transition = Some("resurfaced");
            } else if !on_disk.dismissed && merged.dismissed {
                if merged.dismissed_at.is_none() {
                    merged.dismissed_at = Some(format_utc_python_iso(
                        DateTime::<Utc>::from(SystemTime::now()),
                    ));
                }
                transition = Some("dismissed");
            }
        } else if on_disk.dismissed && !disk_has_marker {
            // User dismissal: stays dismissed and the marker is never added.
            merged.dismissed = true;
            if let Some(key) = marker {
                merged.action_data.remove(key);
            }
        } else if on_disk.dismissed && disk_has_marker && !input.dismissed {
            merged.dismissed = false;
            merged.read = false;
            merged.dismissed_at = None;
            transition = Some("resurfaced");
        } else if !on_disk.dismissed && input.dismissed && input_has_marker {
            merged.dismissed = true;
            merged.dismissed_at = Some(format_utc_python_iso(
                DateTime::<Utc>::from(SystemTime::now()),
            ));
            transition = Some("dismissed");
        }
        if merged == on_disk {
            continue;
        }
        rows[index] = merged;
        match transition {
            Some("resurfaced") => outcome.resurfaced += 1,
            Some("dismissed") => outcome.dismissed += 1,
            _ => outcome.updated += 1,
        }
    }
    if outcome.created == 0
        && outcome.updated == 0
        && outcome.dismissed == 0
        && outcome.resurfaced == 0
    {
        return Ok(outcome);
    }
    write_notifications_atomic(path, &rows)?;
    Ok(outcome)
}

// Rewrite is a _merge_: caller's rows win on id collision; rows present on
// disk but absent from the input are preserved (they may be concurrent appends
// from another thread). Callers cannot use this to delete rows by passing a
// shorter list — if replacement semantics are ever needed, add a separate API.
pub(crate) fn merge_and_rewrite_notifications_unlocked(
    path: &Path,
    input: &[NotificationWire],
) -> Result<(), String> {
    let (existing, _) = read_rows_unlocked(path, true)?;
    let input_ids: BTreeSet<&str> =
        input.iter().map(|n| n.id.as_str()).collect();
    let mut merged: Vec<NotificationWire> = input.to_vec();
    for row in existing {
        if !input_ids.contains(row.id.as_str()) {
            merged.push(row);
        }
    }
    let compaction = maybe_compact_notifications_unlocked(
        path,
        merged,
        DateTime::<Utc>::from(SystemTime::now()),
        None,
        false,
    )?;
    write_notifications_atomic(path, &compaction.rows)?;
    if compaction.should_gc {
        let _ = payloads::delete_unreferenced(
            path,
            &compaction.rows,
            SystemTime::now(),
            BLOB_GC_GRACE,
        )?;
    }
    Ok(())
}

fn append_notifications_to_archive(
    path: &Path,
    notifications: &[NotificationWire],
) -> Result<(), String> {
    if notifications.is_empty() {
        return Ok(());
    }
    let parent = ensure_parent(path)?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    let archive_path = archive_path_for(path);
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&archive_path)
        .map_err(|e| e.to_string())?;
    for notification in notifications {
        serde_json::to_writer(&mut file, notification).map_err(|e| {
            format!("failed to serialize archived notification: {e}")
        })?;
        file.write_all(b"\n").map_err(|e| e.to_string())?;
    }
    file.flush().map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())?;
    if let Ok(dir) = File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

fn archive_path_for(path: &Path) -> PathBuf {
    let filename = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("notifications.jsonl");
    let archive_name =
        if let Some((stem, extension)) = filename.rsplit_once('.') {
            format!("{stem}-archive.{extension}")
        } else {
            format!("{filename}-archive")
        };
    path.with_file_name(archive_name)
}

pub(crate) fn write_notifications_atomic(
    path: &Path,
    notifications: &[NotificationWire],
) -> Result<(), String> {
    let parent = ensure_parent(path)?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    reap_stale_temp_siblings(path, SystemTime::now());
    let tmp_path = temp_path_for(path);
    let write_result = (|| {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&tmp_path)
            .map_err(|e| e.to_string())?;
        let mut writer = BufWriter::new(file);
        for notification in notifications {
            serde_json::to_writer(&mut writer, notification).map_err(|e| {
                format!("failed to serialize notification: {e}")
            })?;
            writer.write_all(b"\n").map_err(|e| e.to_string())?;
        }
        writer.flush().map_err(|e| e.to_string())?;
        writer.get_ref().sync_all().map_err(|e| e.to_string())?;
        fs::rename(&tmp_path, path).map_err(|e| e.to_string())?;
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
        Ok(())
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&tmp_path);
        return write_result;
    }
    // The rewrite succeeded: bump inside the caller's exclusive lock. This
    // is the only bump for every rewrite path (reconcile, state updates,
    // upsert, compaction, snooze-expiry rewrite).
    bump_generation(path)?;
    Ok(())
}

fn reap_stale_temp_siblings(path: &Path, now: SystemTime) {
    let Some(parent) = path.parent() else {
        return;
    };
    let filename = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("notifications.jsonl");
    let prefix = format!(".{filename}.");
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.starts_with(&prefix)
            || !name.ends_with(".tmp")
            || name.len() <= prefix.len() + ".tmp".len()
        {
            continue;
        }
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_file() {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let Ok(age) = now.duration_since(modified) else {
            continue;
        };
        if age <= STALE_TEMP_MAX_AGE {
            continue;
        }
        let _ = fs::remove_file(entry.path());
    }
}

fn snapshot_from_rows(
    notifications: Vec<NotificationWire>,
    stats: NotificationStoreStatsWire,
    generation: u64,
) -> NotificationStoreSnapshotWire {
    let next_snooze_deadline = next_snooze_deadline_for(&notifications);
    let (tabs, counts) = tabs_and_counts_for(&notifications);
    NotificationStoreSnapshotWire {
        schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
        counts,
        tabs,
        notifications,
        expired_ids: Vec::new(),
        next_snooze_deadline,
        stats,
        generation,
    }
}

fn outcome_from_rows(
    notifications: Vec<NotificationWire>,
    stats: NotificationStoreStatsWire,
    matched_count: u64,
    changed_count: u64,
    appended_count: u64,
    rewritten: bool,
    expired_ids: Vec<String>,
) -> NotificationUpdateOutcomeWire {
    let next_snooze_deadline = next_snooze_deadline_for(&notifications);
    NotificationUpdateOutcomeWire {
        schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
        counts: counts_for(&notifications),
        notifications,
        stats,
        matched_count,
        changed_count,
        appended_count,
        rewritten,
        expired_ids,
        next_snooze_deadline,
    }
}

fn outcome_without_rows(
    matched_count: u64,
    changed_count: u64,
    appended_count: u64,
    rewritten: bool,
    expired_ids: Vec<String>,
) -> NotificationUpdateOutcomeWire {
    NotificationUpdateOutcomeWire {
        schema_version: NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
        matched_count,
        changed_count,
        appended_count,
        rewritten,
        notifications: Vec::new(),
        counts: NotificationCountsWire::default(),
        expired_ids,
        next_snooze_deadline: None,
        stats: NotificationStoreStatsWire::default(),
    }
}

/// Count unread rows the same way the tab pass does, discarding the tabs.
fn counts_for(notifications: &[NotificationWire]) -> NotificationCountsWire {
    tabs_and_counts_for(notifications).1
}

fn matches_agent_notification(
    notification: &NotificationWire,
    agents: &[NotificationAgentKeyWire],
) -> bool {
    if agents.is_empty() {
        return false;
    }
    match notification.action.as_deref() {
        Some("JumpToAgent") => {
            let cl_name = notification.action_data.get("cl_name");
            let raw_suffix = notification
                .action_data
                .get("raw_suffix")
                .filter(|suffix| !suffix.is_empty());
            match raw_suffix {
                None => {
                    agents.iter().any(|agent| Some(&agent.cl_name) == cl_name)
                }
                Some(raw_suffix) => agents.iter().any(|agent| {
                    Some(&agent.cl_name) == cl_name
                        && agent.raw_suffix.as_deref()
                            == Some(raw_suffix.as_str())
                }),
            }
        }
        Some("ViewErrorReport") if notification.sender == "user-agent" => {
            let cl_name = notification.action_data.get("cl_name");
            if cl_name.is_none() {
                return false;
            }
            let raw_suffix = notification
                .action_data
                .get("raw_suffix")
                .filter(|suffix| !suffix.is_empty());
            match raw_suffix {
                None => {
                    agents.iter().any(|agent| Some(&agent.cl_name) == cl_name)
                }
                Some(raw_suffix) => agents.iter().any(|agent| {
                    Some(&agent.cl_name) == cl_name
                        && agent.raw_suffix.as_deref()
                            == Some(raw_suffix.as_str())
                }),
            }
        }
        Some(action)
            if super::mobile::MobileActionKindWire::from_notification_action(
                Some(action),
            )
            .is_agent_dismissable_gate() =>
        {
            let cl_name = notification.action_data.get("agent_cl_name");
            let agent_timestamp = notification
                .action_data
                .get("agent_timestamp")
                .and_then(|value| normalize_to_14_digit(value));
            let agent_root_timestamp = notification
                .action_data
                .get("agent_root_timestamp")
                .and_then(|value| normalize_to_14_digit(value));
            if agent_timestamp.is_none() && agent_root_timestamp.is_none() {
                agents.iter().any(|agent| Some(&agent.cl_name) == cl_name)
            } else {
                agents.iter().any(|agent| {
                    Some(&agent.cl_name) == cl_name
                        && agent.raw_suffix.as_deref().is_some_and(
                            |raw_suffix| {
                                agent_timestamp.as_deref() == Some(raw_suffix)
                                    || agent_root_timestamp.as_deref()
                                        == Some(raw_suffix)
                            },
                        )
                })
            }
        }
        _ => false,
    }
}

pub(crate) fn matches_agent_completion_notification(
    notification: &NotificationWire,
) -> bool {
    if notification.sender != "user-agent" {
        return false;
    }
    match notification.action.as_deref() {
        Some("JumpToAgent") | Some("ViewErrorReport") => notification
            .action_data
            .get("cl_name")
            .map(|value| !value.is_empty())
            .unwrap_or(false),
        _ => false,
    }
}

pub(crate) fn matches_agent_completion_notification_for_agents(
    notification: &NotificationWire,
    agents: &[NotificationAgentKeyWire],
) -> bool {
    if agents.is_empty() || !matches_agent_completion_notification(notification)
    {
        return false;
    }
    let cl_name = notification.action_data.get("cl_name");
    // An empty `raw_suffix` matches exactly like a missing key (on `cl_name`
    // alone), the way Python's `agent_completion_notification_matches_agent`
    // already does with `or None`.
    let raw_suffix = notification
        .action_data
        .get("raw_suffix")
        .filter(|suffix| !suffix.is_empty());
    match raw_suffix {
        None => agents.iter().any(|agent| Some(&agent.cl_name) == cl_name),
        Some(raw_suffix) => agents.iter().any(|agent| {
            Some(&agent.cl_name) == cl_name
                && agent.raw_suffix.as_deref() == Some(raw_suffix.as_str())
        }),
    }
}

/// Host-owned settlement senders whose rows belong to exactly one agent row.
const AGENT_SETTLEMENT_SENDERS: [&str; 2] =
    ["epic-launch", "monitor-settlement"];

pub(crate) fn matches_agent_settlement_notification(
    notification: &NotificationWire,
) -> bool {
    if !AGENT_SETTLEMENT_SENDERS.contains(&notification.sender.as_str()) {
        return false;
    }
    ["cl_name", "raw_suffix"].iter().all(|key| {
        notification
            .action_data
            .get(*key)
            .is_some_and(|value| !value.is_empty())
    })
}

pub(crate) fn matches_agent_settlement_notification_for_agents(
    notification: &NotificationWire,
    agents: &[NotificationAgentKeyWire],
) -> bool {
    if agents.is_empty() || !matches_agent_settlement_notification(notification)
    {
        return false;
    }
    let cl_name = notification.action_data.get("cl_name");
    let raw_suffix = notification.action_data.get("raw_suffix");
    // Exact (cl_name, raw_suffix) only, with no cl_name-only fallback like the
    // completion matcher has: `cl_name` on these rows is the patch name shared
    // by every agent in the project, so a fallback would let acknowledging one
    // agent dismiss every project-wide settlement row.
    agents.iter().any(|agent| {
        Some(&agent.cl_name) == cl_name
            && agent.raw_suffix.as_deref() == raw_suffix.map(String::as_str)
    })
}

fn normalize_to_14_digit(ts: &str) -> Option<String> {
    if ts.len() == 14 && ts.bytes().all(|b| b.is_ascii_digit()) {
        return Some(ts.to_string());
    }
    if ts.len() == 13
        && ts.as_bytes().get(6) == Some(&b'_')
        && ts[..6].bytes().all(|b| b.is_ascii_digit())
        && ts[7..].bytes().all(|b| b.is_ascii_digit())
    {
        return Some(format!("20{}{}", &ts[..6], &ts[7..]));
    }
    None
}

pub(crate) fn parse_aware_utc(
    value: &str,
    field: &str,
) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(value)
        .map(|value| value.with_timezone(&Utc))
        .map_err(|_| {
            format!("{field} must be a timezone-aware RFC-3339 timestamp")
        })
}

fn validated_snooze_deadline(value: &str) -> Result<String, String> {
    let deadline = parse_aware_utc(value, "snooze deadline")?;
    if deadline <= DateTime::<Utc>::from(SystemTime::now()) {
        return Err("snooze deadline must be in the future".to_string());
    }
    Ok(format_utc_python_iso(deadline))
}

fn expire_snoozes_in_rows(
    rows: &mut [NotificationWire],
    now: DateTime<Utc>,
) -> Vec<String> {
    let resurfaced_at = format_utc_python_iso(now);
    let mut expired_ids = Vec::new();
    for notification in rows {
        if notification.dismissed {
            continue;
        }
        let Some(deadline) = notification.snooze_until.as_deref() else {
            continue;
        };
        let is_due_or_invalid = DateTime::parse_from_rfc3339(deadline)
            .map(|deadline| deadline.with_timezone(&Utc) <= now)
            .unwrap_or(true);
        if !is_due_or_invalid {
            continue;
        }
        notification.muted = false;
        notification.snooze_until = None;
        notification.read = false;
        notification.resurfaced_at = Some(resurfaced_at.clone());
        expired_ids.push(notification.id.clone());
    }
    expired_ids
}

fn next_snooze_deadline_for(
    notifications: &[NotificationWire],
) -> Option<String> {
    notifications
        .iter()
        .filter(|notification| !notification.dismissed)
        .filter_map(|notification| notification.snooze_until.as_deref())
        .filter_map(|deadline| DateTime::parse_from_rfc3339(deadline).ok())
        .map(|deadline| deadline.with_timezone(&Utc))
        .min()
        .map(format_utc_python_iso)
}

fn format_utc_python_iso(value: DateTime<Utc>) -> String {
    let nanos = value.timestamp_subsec_nanos();
    if nanos == 0 {
        return value.to_rfc3339_opts(SecondsFormat::Secs, false);
    }
    if nanos.is_multiple_of(1_000) {
        return value.to_rfc3339_opts(SecondsFormat::Micros, false);
    }
    value.to_rfc3339_opts(SecondsFormat::Nanos, false)
}

pub(crate) fn open_lock_file(path: &Path) -> Result<File, String> {
    let parent = ensure_parent(path)?;
    fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lock_path_for(path))
        .map_err(|e| e.to_string())
}

fn lock_path_for(path: &Path) -> PathBuf {
    let filename = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("notifications.jsonl");
    path.with_file_name(format!("{filename}.lock"))
}

fn temp_path_for(path: &Path) -> PathBuf {
    let filename = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("notifications.jsonl");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    path.with_file_name(format!(".{filename}.{}.{}.tmp", process::id(), nanos))
}

fn ensure_parent(path: &Path) -> Result<&Path, String> {
    path.parent().ok_or_else(|| {
        format!("notification path has no parent: {}", path.display())
    })
}

pub(crate) fn unlock(lock: File) -> Result<(), String> {
    lock.unlock().map_err(|e| e.to_string())
}
