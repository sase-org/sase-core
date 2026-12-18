use super::compaction::compact_history_store;
use super::schema::open_history_store;
use super::{
    provider_usage_history_path, PROVIDER_USAGE_HISTORY_SCHEMA_VERSION,
};
use crate::provider_usage::{
    load_provider_usage_store, prune_provider_usage_history,
    record_provider_usage_observation,
    record_provider_usage_observation_with_history,
    ProviderUsageObservationWire, ProviderUsageStoreWriteStatus,
    UsageCollectionOutcome, UsageCompleteness, UsageSource, UsageVendorState,
    UsageWindowObservationWire, DEFAULT_USAGE_CADENCE_SECONDS,
    DEFAULT_USAGE_CRITICAL_PERCENT, DEFAULT_USAGE_WARN_PERCENT,
    PROVIDER_USAGE_OBSERVATION_SCHEMA_VERSION,
};
use rusqlite::Connection;
use std::fs;
use std::path::Path;
use std::thread;
use std::time::Duration;
use tempfile::tempdir;

const NOW: f64 = 1_800_000_000.0;
const DAY: f64 = 86_400.0;

fn named_window(
    key: &str,
    used_percent: f64,
    observed_at: f64,
) -> UsageWindowObservationWire {
    UsageWindowObservationWire {
        key: key.to_string(),
        label: format!("{key} allowance"),
        used_percent,
        resets_at: Some(NOW + 3_600.0),
        duration_seconds: None,
        period_start: None,
        applicability: crate::provider_usage::UsageApplicabilityWire::Account,
        observed_at,
        source: UsageSource::Probe,
        vendor_state: UsageVendorState::Allowed,
    }
}

fn window_with_span(
    key: &str,
    used_percent: f64,
    observed_at: f64,
    period_start: Option<f64>,
    resets_at: Option<f64>,
) -> UsageWindowObservationWire {
    UsageWindowObservationWire {
        key: key.to_string(),
        label: format!("{key} allowance"),
        used_percent,
        resets_at,
        duration_seconds: match (period_start, resets_at) {
            (Some(start), Some(end)) => Some(end - start),
            _ => None,
        },
        period_start,
        applicability: crate::provider_usage::UsageApplicabilityWire::Account,
        observed_at,
        source: UsageSource::Probe,
        vendor_state: UsageVendorState::Allowed,
    }
}

fn observation(
    provider: &str,
    ordering_token: f64,
    completeness: UsageCompleteness,
    windows: Vec<UsageWindowObservationWire>,
) -> ProviderUsageObservationWire {
    ProviderUsageObservationWire {
        schema_version: PROVIDER_USAGE_OBSERVATION_SCHEMA_VERSION,
        provider: provider.to_string(),
        context_id: format!("ctx-{provider}"),
        account_generation: 1,
        ordering_token,
        received_at: ordering_token + 1.0,
        source: UsageSource::Probe,
        outcome: UsageCollectionOutcome::Ok,
        reason_code: None,
        retry_after_seconds: None,
        diagnostic: None,
        completeness,
        authoritative_empty: false,
        account_mode: Some("subscription".to_string()),
        plan: None,
        windows,
    }
}

fn error_observation(
    provider: &str,
    ordering_token: f64,
) -> ProviderUsageObservationWire {
    ProviderUsageObservationWire {
        outcome: UsageCollectionOutcome::Error,
        completeness: UsageCompleteness::Partial,
        windows: vec![],
        diagnostic: Some("probe failed".to_string()),
        reason_code: Some(crate::provider_usage::UsageReasonCode::ProbeFailed),
        ..observation(
            provider,
            ordering_token,
            UsageCompleteness::Partial,
            vec![],
        )
    }
}

fn record(
    home: &Path,
    observation: ProviderUsageObservationWire,
) -> ProviderUsageStoreWriteStatus {
    record_provider_usage_observation(home, observation, NOW)
        .unwrap()
        .status
}

fn record_with_retention(
    home: &Path,
    observation: ProviderUsageObservationWire,
    retention: Option<u32>,
) -> ProviderUsageStoreWriteStatus {
    record_provider_usage_observation_with_history(
        home,
        observation,
        NOW,
        retention,
    )
    .unwrap()
    .status
}

fn json_used(home: &Path, key: &str) -> Option<f64> {
    let snapshot = load_provider_usage_store(
        home,
        NOW,
        DEFAULT_USAGE_CADENCE_SECONDS,
        DEFAULT_USAGE_WARN_PERCENT,
        DEFAULT_USAGE_CRITICAL_PERCENT,
    )
    .unwrap()
    .snapshot;
    snapshot.providers.first().and_then(|provider| {
        provider
            .windows
            .iter()
            .find(|window| window.key == key)
            .map(|window| window.used_percent)
    })
}

fn open_history(home: &Path) -> Connection {
    Connection::open(provider_usage_history_path(home)).unwrap()
}

fn sample_rows(home: &Path) -> Vec<(String, f64, f64)> {
    if !provider_usage_history_path(home).exists() {
        return Vec::new();
    }
    let conn = open_history(home);
    let mut stmt = conn
        .prepare(
            "SELECT window_key, observed_at, used_percent
             FROM usage_samples
             JOIN usage_series USING (series_id)
             ORDER BY observed_at, window_key",
        )
        .unwrap();
    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .map(|row| row.unwrap())
        .collect()
}

fn event_kinds(home: &Path) -> Vec<String> {
    if !provider_usage_history_path(home).exists() {
        return Vec::new();
    }
    let conn = open_history(home);
    let mut stmt = conn
        .prepare("SELECT kind FROM usage_events ORDER BY ts, event_id")
        .unwrap();
    stmt.query_map([], |row| row.get(0))
        .unwrap()
        .map(|row| row.unwrap())
        .collect()
}

fn meta(home: &Path, key: &str) -> Option<String> {
    let conn = open_history(home);
    conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |row| {
        row.get(0)
    })
    .ok()
}

#[test]
fn partial_claude_stream_updates_persist_only_winners() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 100.0,
            UsageCompleteness::Complete,
            vec![
                named_window("session", 20.0, NOW - 100.0),
                named_window("weekly", 30.0, NOW - 100.0),
            ],
        ),
    );
    record(
        home,
        observation(
            "claude",
            NOW - 50.0,
            UsageCompleteness::Partial,
            vec![named_window("weekly", 95.0, NOW - 50.0)],
        ),
    );
    let rows = sample_rows(home);
    assert_eq!(
        rows.iter()
            .map(|(key, _, used)| (key.as_str(), *used))
            .collect::<Vec<_>>(),
        vec![("session", 20.0), ("weekly", 30.0), ("weekly", 95.0),]
    );
}

#[test]
fn late_out_of_order_batch_keeps_window_b_and_drops_window_a() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 100.0,
            UsageCompleteness::Complete,
            vec![
                named_window("session", 20.0, NOW - 100.0),
                named_window("weekly", 30.0, NOW - 100.0),
            ],
        ),
    );
    record(
        home,
        observation(
            "claude",
            NOW - 20.0,
            UsageCompleteness::Partial,
            vec![named_window("weekly", 95.0, NOW - 20.0)],
        ),
    );
    let status = record(
        home,
        observation(
            "claude",
            NOW - 40.0,
            UsageCompleteness::Complete,
            vec![
                named_window("session", 55.0, NOW - 40.0),
                named_window("weekly", 1.0, NOW - 40.0),
            ],
        ),
    );
    assert_eq!(status, ProviderUsageStoreWriteStatus::Recorded);
    let weekly: Vec<f64> = sample_rows(home)
        .into_iter()
        .filter(|(key, _, _)| key == "weekly")
        .map(|(_, _, used)| used)
        .collect();
    assert_eq!(weekly, vec![30.0, 95.0]);
    let session: Vec<f64> = sample_rows(home)
        .into_iter()
        .filter(|(key, _, _)| key == "session")
        .map(|(_, _, used)| used)
        .collect();
    assert_eq!(session, vec![20.0, 55.0]);
    assert_eq!(json_used(home, "weekly"), Some(95.0));
    assert_eq!(json_used(home, "session"), Some(55.0));
}

#[test]
fn unchanged_replay_does_not_duplicate_samples() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    let first = observation(
        "claude",
        NOW - 10.0,
        UsageCompleteness::Complete,
        vec![named_window("weekly", 40.0, NOW - 10.0)],
    );
    record(home, first.clone());
    let status = record(home, first);
    assert_eq!(status, ProviderUsageStoreWriteStatus::Unchanged);
    assert_eq!(sample_rows(home).len(), 1);
}

#[test]
fn error_probe_emits_collector_events_without_zero_samples() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 40.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 40.0, NOW - 40.0)],
        ),
    );
    record(home, error_observation("claude", NOW - 20.0));
    record(
        home,
        observation(
            "claude",
            NOW - 5.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 41.0, NOW - 5.0)],
        ),
    );
    let used: Vec<f64> = sample_rows(home)
        .into_iter()
        .map(|(_, _, used)| used)
        .collect();
    assert_eq!(used, vec![40.0, 41.0]);
    assert!(!used.contains(&0.0));
    assert_eq!(
        event_kinds(home)
            .into_iter()
            .filter(|kind| kind.starts_with("collector_"))
            .collect::<Vec<_>>(),
        vec!["collector_error_start", "collector_recovered"]
    );
}

#[test]
fn authoritative_empty_emits_inventory_removed_without_zero_samples() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 40.0,
            UsageCompleteness::Complete,
            vec![
                named_window("session", 20.0, NOW - 40.0),
                named_window("weekly", 30.0, NOW - 40.0),
            ],
        ),
    );
    let mut empty =
        observation("claude", NOW - 10.0, UsageCompleteness::Complete, vec![]);
    empty.authoritative_empty = true;
    record(home, empty);
    assert_eq!(json_used(home, "weekly"), None);
    let used: Vec<f64> = sample_rows(home)
        .into_iter()
        .map(|(_, _, used)| used)
        .collect();
    assert_eq!(used, vec![20.0, 30.0]);
    let removed: Vec<_> = event_kinds(home)
        .into_iter()
        .filter(|kind| kind == "inventory_removed")
        .collect();
    assert_eq!(removed.len(), 2);
}

#[test]
fn expired_and_pre_period_start_windows_are_not_sampled() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    let expired = window_with_span(
        "session",
        88.0,
        NOW - 10.0,
        Some(NOW - 20_000.0),
        Some(NOW - 11.0),
    );
    let early = window_with_span(
        "weekly",
        12.0,
        NOW - 50.0,
        Some(NOW - 10.0),
        Some(NOW + 3_600.0),
    );
    let live = window_with_span(
        "monthly",
        33.0,
        NOW - 5.0,
        Some(NOW - 100.0),
        Some(NOW + 3_600.0),
    );
    record(
        home,
        observation(
            "claude",
            NOW - 5.0,
            UsageCompleteness::Complete,
            vec![expired, early, live],
        ),
    );
    let keys: Vec<String> = sample_rows(home)
        .into_iter()
        .map(|(key, _, _)| key)
        .collect();
    assert_eq!(keys, vec!["monthly".to_string()]);
}

#[test]
fn retention_zero_skips_history_file() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    let status = record_with_retention(
        home,
        observation(
            "claude",
            NOW - 10.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 40.0, NOW - 10.0)],
        ),
        Some(0),
    );
    assert_eq!(status, ProviderUsageStoreWriteStatus::Recorded);
    assert_eq!(json_used(home, "weekly"), Some(40.0));
    assert!(!provider_usage_history_path(home).exists());
}

#[test]
fn corrupt_history_is_fail_open() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 20.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 10.0, NOW - 20.0)],
        ),
    );
    fs::write(provider_usage_history_path(home), b"not a sqlite database")
        .unwrap();
    let status = record(
        home,
        observation(
            "claude",
            NOW - 5.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 22.0, NOW - 5.0)],
        ),
    );
    assert_eq!(status, ProviderUsageStoreWriteStatus::Recorded);
    assert_eq!(json_used(home, "weekly"), Some(22.0));
}

#[test]
fn newer_schema_version_is_fail_open() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 20.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 10.0, NOW - 20.0)],
        ),
    );
    {
        let conn = open_history(home);
        conn.execute(
            "UPDATE meta SET value = '99' WHERE key = 'schema_version'",
            [],
        )
        .unwrap();
    }
    let status = record(
        home,
        observation(
            "claude",
            NOW - 5.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 22.0, NOW - 5.0)],
        ),
    );
    assert_eq!(status, ProviderUsageStoreWriteStatus::Recorded);
    assert_eq!(json_used(home, "weekly"), Some(22.0));
    assert_eq!(sample_rows(home).len(), 1);
    assert_eq!(meta(home, "schema_version").as_deref(), Some("99"));
    let _ = PROVIDER_USAGE_HISTORY_SCHEMA_VERSION;
}

#[test]
fn sqlite_lock_timeout_is_fail_open() {
    let temp = tempdir().unwrap();
    let home = temp.path().to_path_buf();
    record(
        &home,
        observation(
            "claude",
            NOW - 20.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 10.0, NOW - 20.0)],
        ),
    );
    let path = provider_usage_history_path(&home);
    let blocker = thread::spawn({
        let path = path.clone();
        move || {
            let conn = Connection::open(&path).unwrap();
            conn.busy_timeout(Duration::from_secs(30)).unwrap();
            conn.execute_batch("BEGIN EXCLUSIVE;").unwrap();
            thread::sleep(Duration::from_millis(800));
            conn.execute_batch("COMMIT;").unwrap();
        }
    });
    thread::sleep(Duration::from_millis(50));
    let status = record(
        &home,
        observation(
            "claude",
            NOW - 5.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 22.0, NOW - 5.0)],
        ),
    );
    assert_eq!(status, ProviderUsageStoreWriteStatus::Recorded);
    assert_eq!(json_used(&home, "weekly"), Some(22.0));
    blocker.join().unwrap();
}

#[cfg(unix)]
#[test]
fn read_only_history_file_is_fail_open() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 20.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 10.0, NOW - 20.0)],
        ),
    );
    let path = provider_usage_history_path(home);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o444)).unwrap();
    let wal = path.with_file_name("provider_usage_history.sqlite-wal");
    if wal.exists() {
        fs::set_permissions(&wal, fs::Permissions::from_mode(0o444)).unwrap();
    }
    let status = record(
        home,
        observation(
            "claude",
            NOW - 5.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 22.0, NOW - 5.0)],
        ),
    );
    let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
    assert_eq!(status, ProviderUsageStoreWriteStatus::Recorded);
    assert_eq!(json_used(home, "weekly"), Some(22.0));
}

#[test]
fn compaction_preserves_peak_before_reset() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    let old = NOW - 91.0 * DAY;
    let peak = window_with_span(
        "weekly",
        100.0,
        old,
        Some(old - 1_000.0),
        Some(old + 200.0),
    );
    let recovered = window_with_span(
        "weekly",
        5.0,
        old + 400.0,
        Some(old + 200.0),
        Some(old + 604_800.0),
    );
    record_provider_usage_observation_with_history(
        home,
        observation("claude", old, UsageCompleteness::Complete, vec![peak]),
        NOW,
        Some(90),
    )
    .unwrap();
    record_provider_usage_observation_with_history(
        home,
        observation(
            "claude",
            old + 400.0,
            UsageCompleteness::Complete,
            vec![recovered],
        ),
        NOW,
        Some(90),
    )
    .unwrap();
    prune_provider_usage_history(home, 90, NOW).unwrap();
    assert!(sample_rows(home).is_empty());
    let conn = open_history(home);
    let used_max: f64 = conn
        .query_row("SELECT used_max FROM usage_rollup_1h", [], |row| row.get(0))
        .unwrap();
    assert_eq!(used_max, 100.0);
}

#[test]
fn size_cap_evicts_oldest_samples() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    for index in 0..40 {
        let ts = NOW - 1_000.0 + f64::from(index);
        record(
            home,
            observation(
                "claude",
                ts,
                UsageCompleteness::Complete,
                vec![named_window("weekly", f64::from(index), ts)],
            ),
        );
    }
    compact_history_store(home, NOW, 90, 1, true).unwrap();
    assert!(sample_rows(home).len() < 40);
    assert!(meta(home, "truncated_before_ts").is_some());
}

#[test]
fn wal_mode_and_schema_version_are_initialized() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 10.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 40.0, NOW - 10.0)],
        ),
    );
    let conn = open_history_store(home).unwrap();
    let mode: String = conn
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap();
    assert_eq!(mode.to_ascii_lowercase(), "wal");
    assert_eq!(meta(home, "schema_version").as_deref(), Some("1"));
    assert_eq!(PROVIDER_USAGE_HISTORY_SCHEMA_VERSION, 1);
}

#[test]
fn deleting_json_store_advances_storage_epoch() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 20.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 10.0, NOW - 20.0)],
        ),
    );
    fs::remove_file(crate::provider_usage::provider_usage_state_path(home))
        .unwrap();
    record(
        home,
        observation(
            "claude",
            NOW - 5.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 11.0, NOW - 5.0)],
        ),
    );
    let conn = open_history(home);
    let epochs: i64 = conn
        .query_row(
            "SELECT COUNT(DISTINCT storage_epoch) FROM usage_series",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(epochs, 2);
}

#[cfg(unix)]
#[test]
fn history_file_mode_is_0600() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempdir().unwrap();
    let home = temp.path();
    record(
        home,
        observation(
            "claude",
            NOW - 10.0,
            UsageCompleteness::Complete,
            vec![named_window("weekly", 40.0, NOW - 10.0)],
        ),
    );
    let mode = fs::metadata(provider_usage_history_path(home))
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);
}
