use rusqlite::{Connection, ErrorCode, OptionalExtension};
use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

pub const PROVIDER_USAGE_HISTORY_FILENAME: &str =
    "provider_usage_history.sqlite";
pub const PROVIDER_USAGE_HISTORY_SCHEMA_VERSION: u32 = 1;
pub const DEFAULT_USAGE_HISTORY_DAYS: u32 = 90;
pub const MAX_USAGE_HISTORY_BYTES: u64 = 128 * 1024 * 1024;

pub(super) const BUSY_TIMEOUT: Duration = Duration::from_millis(250);
pub(super) const HOUR_SECONDS: f64 = 3_600.0;
pub(super) const ROLLUP_RETENTION_DAYS: u32 = 730;
pub(super) const EVENT_RETENTION_DAYS: u32 = 365;
pub(super) const COMPACT_MIN_INTERVAL_SECONDS: f64 = 3_600.0;
pub(super) const EVICT_BATCH_SIZE: i64 = 256;
pub(super) const MAX_EVICT_BATCHES: u32 = 64;

const SCHEMA_SQL: &str = r#"
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS usage_series (
    series_id INTEGER PRIMARY KEY,
    provider TEXT NOT NULL,
    context_id TEXT NOT NULL,
    account_generation INTEGER NOT NULL,
    storage_epoch INTEGER NOT NULL,
    window_key TEXT NOT NULL,
    window_label TEXT NOT NULL,
    period_kind TEXT NOT NULL,
    scope_kind TEXT NOT NULL,
    scope_label TEXT NOT NULL,
    weekly_all INTEGER NOT NULL,
    first_observed_ts REAL NOT NULL,
    last_observed_ts REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_usage_series_identity
ON usage_series(
    provider,
    context_id,
    account_generation,
    storage_epoch,
    window_key,
    period_kind,
    scope_kind,
    scope_label
);
CREATE TABLE IF NOT EXISTS usage_samples (
    series_id INTEGER NOT NULL,
    observed_at REAL NOT NULL,
    used_percent REAL NOT NULL,
    resets_at REAL,
    period_start REAL,
    duration_seconds REAL,
    vendor_state INTEGER NOT NULL,
    source INTEGER NOT NULL,
    ordering_token REAL NOT NULL,
    received_at REAL NOT NULL,
    PRIMARY KEY (series_id, observed_at)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS usage_rollup_1h (
    series_id INTEGER NOT NULL,
    bucket_ts REAL NOT NULL,
    sample_count INTEGER NOT NULL,
    used_min REAL NOT NULL,
    used_max REAL NOT NULL,
    used_first REAL NOT NULL,
    used_last REAL NOT NULL,
    resets_at_last REAL,
    reset_count INTEGER NOT NULL,
    exhausted_count INTEGER NOT NULL,
    rejected_count INTEGER NOT NULL,
    PRIMARY KEY (series_id, bucket_ts)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS usage_cycles (
    series_id INTEGER NOT NULL,
    cycle_start_ts REAL NOT NULL,
    expected_reset_ts REAL,
    actual_reset_ts REAL,
    first_observed_ts REAL NOT NULL,
    last_observed_ts REAL NOT NULL,
    sample_count INTEGER NOT NULL,
    start_used_percent REAL NOT NULL,
    peak_used_percent REAL NOT NULL,
    end_used_percent REAL NOT NULL,
    burned_pp REAL NOT NULL,
    first_exhausted_ts REAL,
    max_jump_pp REAL NOT NULL,
    reset_kind TEXT NOT NULL,
    PRIMARY KEY (series_id, cycle_start_ts)
);
CREATE TABLE IF NOT EXISTS usage_events (
    event_id INTEGER PRIMARY KEY,
    provider TEXT NOT NULL,
    ts REAL NOT NULL,
    kind TEXT NOT NULL,
    series_id INTEGER,
    window_key TEXT,
    detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_usage_events_provider_ts
ON usage_events(provider, ts);
"#;

pub fn provider_usage_history_path(sase_home: &Path) -> PathBuf {
    sase_home.join(PROVIDER_USAGE_HISTORY_FILENAME)
}

pub(crate) fn open_history_store(
    sase_home: &Path,
) -> Result<Connection, String> {
    let path = provider_usage_history_path(sase_home);
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|error| error.to_string())?;
            restrict_dir(parent)?;
        }
    }
    let existed = path.exists();
    let conn = Connection::open(&path).map_err(|error| error.to_string())?;
    if !existed {
        restrict_file(&path)?;
    }
    conn.busy_timeout(BUSY_TIMEOUT)
        .map_err(|error| error.to_string())?;
    enable_wal_mode(&conn, BUSY_TIMEOUT)?;
    conn.execute_batch("PRAGMA synchronous = NORMAL;")
        .map_err(|error| error.to_string())?;
    init_schema(&conn)?;
    Ok(conn)
}

pub(super) fn init_schema(conn: &Connection) -> Result<(), String> {
    conn.execute_batch(SCHEMA_SQL)
        .map_err(|error| error.to_string())?;
    let prior_version = read_meta_u32(conn, "schema_version")?;
    if prior_version
        .is_some_and(|version| version > PROVIDER_USAGE_HISTORY_SCHEMA_VERSION)
    {
        return Err(format!(
            "usage history schema version {} is newer than supported version {}",
            prior_version.unwrap_or_default(),
            PROVIDER_USAGE_HISTORY_SCHEMA_VERSION
        ));
    }
    if prior_version.is_none() {
        write_meta(
            conn,
            "schema_version",
            &PROVIDER_USAGE_HISTORY_SCHEMA_VERSION.to_string(),
        )?;
    }
    if read_meta(conn, "storage_epoch")?.is_none() {
        write_meta(conn, "storage_epoch", "1")?;
    }
    Ok(())
}

pub(super) fn read_meta(
    conn: &Connection,
    key: &str,
) -> Result<Option<String>, String> {
    conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |row| {
        row.get(0)
    })
    .optional()
    .map_err(|error| error.to_string())
}

pub(super) fn read_meta_u32(
    conn: &Connection,
    key: &str,
) -> Result<Option<u32>, String> {
    Ok(read_meta(conn, key)?.and_then(|raw| raw.parse().ok()))
}

pub(super) fn read_meta_f64(
    conn: &Connection,
    key: &str,
) -> Result<Option<f64>, String> {
    Ok(read_meta(conn, key)?.and_then(|raw| raw.parse().ok()))
}

pub(super) fn write_meta(
    conn: &Connection,
    key: &str,
    value: &str,
) -> Result<(), String> {
    conn.execute(
        "INSERT OR REPLACE INTO meta(key, value) VALUES (?1, ?2)",
        [key, value],
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) fn store_bytes(path: &Path) -> u64 {
    let main = fs::metadata(path).map(|meta| meta.len()).unwrap_or(0);
    main + sidecar_bytes(path, "-wal") + sidecar_bytes(path, "-shm")
}

fn sidecar_bytes(path: &Path, suffix: &str) -> u64 {
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return 0;
    };
    let sidecar = path.with_file_name(format!("{name}{suffix}"));
    fs::metadata(sidecar).map(|meta| meta.len()).unwrap_or(0)
}

fn enable_wal_mode(
    conn: &Connection,
    busy_timeout: Duration,
) -> Result<(), String> {
    let started = Instant::now();
    let result = loop {
        let remaining = busy_timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            break Err(
                "timed out waiting to enable WAL journal mode".to_string()
            );
        }
        conn.busy_timeout(remaining)
            .map_err(|error| error.to_string())?;
        match conn.query_row("PRAGMA journal_mode = WAL", [], |row| {
            row.get::<_, String>(0)
        }) {
            Ok(mode) if mode.eq_ignore_ascii_case("wal") => break Ok(()),
            Ok(mode) => {
                break Err(format!(
                    "failed to enable WAL journal mode: SQLite returned {mode:?}"
                ));
            }
            Err(error)
                if matches!(
                    error.sqlite_error_code(),
                    Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
                ) =>
            {
                let remaining = busy_timeout.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    break Err(error.to_string());
                }
                thread::sleep(Duration::from_millis(5).min(remaining));
            }
            Err(error) => break Err(error.to_string()),
        }
    };
    conn.busy_timeout(busy_timeout)
        .map_err(|error| error.to_string())?;
    result
}

fn restrict_dir(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
            .map_err(|error| error.to_string())?;
    }
    let _ = path;
    Ok(())
}

fn restrict_file(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .map_err(|error| error.to_string())?;
    }
    let _ = path;
    Ok(())
}
