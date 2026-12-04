//! Bounded-WAL maintenance for the ToolRun SQLite store.
//!
//! With persist-WAL and no-checkpoint-on-close, sequential open-write-close
//! cycles never restart the WAL: each opener recovers the whole log, writes
//! one transaction, and backfills it, so the file only grows. These tests pin
//! the best-effort post-commit `wal_checkpoint(TRUNCATE)` above a small
//! injectable limit plus `journal_size_limit`, using only the barrier and
//! channel patterns from `contention.rs` (no wall-clock sleeps).

use super::{begin_named, store};
use crate::tool_run::store::connection::with_write_store_inner;
use crate::tool_run::store::show_run;
use crate::tool_run::wire::{
    ToolRunShowRequestWire, TOOL_RUN_WIRE_SCHEMA_VERSION,
};
use crate::tool_run::ToolRunError;
use rusqlite::config::DbConfig;
use rusqlite::{Connection, TransactionBehavior};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

/// Small limit so the truncation path runs fast. Production uses 16 MiB.
const TEST_WAL_LIMIT: u64 = 32 * 1024;

/// Slack for one operation's frames after truncation. One WAL frame is
/// `page_size + 24` bytes (about 4 KiB on default pages), so 128 KiB covers
/// a small write's frames on any supported page size.
const WAL_SLACK: u64 = 128 * 1024;

/// Budget whose oracle is eventual success once contention clears. Mirrors
/// `contention.rs`: the releasing thread can outlast short budgets on a
/// loaded run queue, so success-path schedules use this, never a tight
/// timeout.
const RELEASE_BUDGET: Duration = Duration::from_secs(10);

fn wal_path(store_path: &Path) -> PathBuf {
    let mut raw = store_path.as_os_str().to_os_string();
    raw.push("-wal");
    PathBuf::from(raw)
}

fn wal_len(store_path: &Path) -> u64 {
    std::fs::metadata(wal_path(store_path))
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}

fn show_req(run_id: &str) -> ToolRunShowRequestWire {
    ToolRunShowRequestWire {
        schema_version: TOOL_RUN_WIRE_SCHEMA_VERSION,
        run_id: run_id.to_string(),
    }
}

fn no_quarantine(store_path: &Path) {
    let parent = store_path.parent().unwrap();
    let corrupt: Vec<_> = std::fs::read_dir(parent)
        .unwrap()
        .filter_map(|entry| {
            let name = entry.ok()?.file_name();
            let name = name.to_string_lossy();
            name.contains(".corrupt-").then(|| name.into_owned())
        })
        .collect();
    assert!(
        corrupt.is_empty(),
        "busy must not quarantine a healthy store: {corrupt:?}"
    );
}

/// One small committed write through the injectable boundary, mirroring
/// production's Immediate-transaction lifecycle writes.
fn small_write(
    store_path: &Path,
    busy_timeout: Duration,
    wal_limit: u64,
) -> Result<(), ToolRunError> {
    with_write_store_inner(store_path, busy_timeout, wal_limit, |conn| {
        let tx =
            conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO meta(key, value) VALUES ('wal_probe', ?1)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            [format!("{}", wal_len(store_path))],
        )?;
        tx.commit()?;
        Ok(())
    })
}

/// Sequential open-write-close cycles keep the WAL bounded.
#[test]
fn sequential_writes_keep_wal_bounded() {
    let (_temp, path) = store();
    begin_named(&path, 1);
    for _ in 0..100 {
        small_write(&path, Duration::from_secs(5), TEST_WAL_LIMIT)
            .expect("sequential write must succeed");
        let size = wal_len(&path);
        assert!(
            size <= TEST_WAL_LIMIT + WAL_SLACK,
            "WAL must stay bounded: {size} > {}",
            TEST_WAL_LIMIT + WAL_SLACK
        );
    }
    no_quarantine(&path);
}

/// A reader holding its snapshot blocks TRUNCATE. The write still succeeds
/// quickly and leaves the WAL untruncated; the next write after the reader
/// ends truncates it.
#[test]
fn truncation_blocked_by_reader_does_not_fail_write() {
    let (_temp, path) = store();
    let started = begin_named(&path, 1);
    // Grow the WAL past the small test limit with default-limit writes,
    // which never truncate at this size. Raw `begin` uses the 16 MiB
    // production limit, so a few hundred kilobytes stay untruncated.
    for _ in 0..50 {
        small_write(&path, Duration::from_secs(5), 16 * 1024 * 1024)
            .expect("setup write must succeed");
    }
    let grown = wal_len(&path);
    assert!(
        grown > TEST_WAL_LIMIT,
        "setup must grow WAL past the test limit: {grown}"
    );

    // Hold a read transaction open. A deferred BEGIN acquires no snapshot
    // until the first SELECT, so select before writing.
    let reader = Connection::open(&path).unwrap();
    reader.pragma_update(None, "journal_mode", "WAL").unwrap();
    reader.execute_batch("BEGIN").unwrap();
    let _: i64 = reader
        .query_row("SELECT count(*) FROM runs", [], |row| row.get(0))
        .unwrap();

    let started_write = Instant::now();
    small_write(&path, Duration::from_secs(5), TEST_WAL_LIMIT)
        .expect("write blocked by a reader must still succeed");
    let elapsed = started_write.elapsed();
    drop(started);
    // The checkpoint allowance is 25 ms on top of the operation budget; a
    // generous bound keeps this deterministic on loaded hosts while still
    // rejecting an unbounded checkpoint wait.
    assert!(
        elapsed < Duration::from_secs(10),
        "blocked truncation must not stall the write: {elapsed:?}"
    );
    assert!(
        wal_len(&path) > TEST_WAL_LIMIT,
        "blocked TRUNCATE must leave the WAL above the limit"
    );

    reader.execute_batch("ROLLBACK").unwrap();
    drop(reader);

    small_write(&path, Duration::from_secs(5), TEST_WAL_LIMIT)
        .expect("write after the reader ends must succeed");
    let truncated = wal_len(&path);
    assert!(
        truncated <= TEST_WAL_LIMIT + WAL_SLACK,
        "next write must truncate: {truncated} > {}",
        TEST_WAL_LIMIT + WAL_SLACK
    );
    no_quarantine(&path);
}

/// Build a WAL far above the limit with auto-checkpoint disabled, then one
/// store write leaves it at or below the limit.
#[test]
fn oversized_wal_truncated_by_next_write() {
    let (_temp, path) = store();
    begin_named(&path, 1);
    {
        let raw = Connection::open(&path).unwrap();
        raw.pragma_update(None, "journal_mode", "WAL").unwrap();
        raw.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
            .unwrap();
        raw.execute_batch("PRAGMA wal_autocheckpoint = 0;").unwrap();
        raw.execute_batch("CREATE TABLE IF NOT EXISTS wal_grow(payload TEXT);")
            .unwrap();
        let big = "x".repeat(4000);
        for _ in 0..200 {
            raw.execute("INSERT INTO wal_grow(payload) VALUES (?1)", [&big])
                .unwrap();
        }
    }
    let grown = wal_len(&path);
    assert!(
        grown > TEST_WAL_LIMIT + WAL_SLACK,
        "setup must build an oversized WAL: {grown}"
    );

    small_write(&path, Duration::from_secs(10), TEST_WAL_LIMIT)
        .expect("write on an oversized WAL must succeed");
    let truncated = wal_len(&path);
    assert!(
        truncated <= TEST_WAL_LIMIT + WAL_SLACK,
        "oversized WAL must truncate: {truncated} > {}",
        TEST_WAL_LIMIT + WAL_SLACK
    );
    no_quarantine(&path);
}

/// A read-only show that runs concurrently with a truncating write still
/// succeeds within its budget. Barrier-ordered like `contention.rs`: the
/// channels are the oracle, not timing.
#[test]
fn concurrent_read_during_truncation_succeeds() {
    let (_temp, path) = store();
    let started = begin_named(&path, 1);
    let run_id = started.run.run_id.clone();
    {
        let raw = Connection::open(&path).unwrap();
        raw.pragma_update(None, "journal_mode", "WAL").unwrap();
        raw.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true)
            .unwrap();
        raw.execute_batch("PRAGMA wal_autocheckpoint = 0;").unwrap();
        raw.execute_batch("CREATE TABLE IF NOT EXISTS wal_grow(payload TEXT);")
            .unwrap();
        let big = "x".repeat(4000);
        for _ in 0..200 {
            raw.execute("INSERT INTO wal_grow(payload) VALUES (?1)", [&big])
                .unwrap();
        }
    }
    assert!(
        wal_len(&path) > TEST_WAL_LIMIT,
        "setup must leave an oversized WAL for the concurrent write"
    );

    let barrier = Arc::new(Barrier::new(2));
    let barrier_reader = barrier.clone();
    let path_reader = path.clone();
    let run_id_reader = run_id.clone();
    let reader = thread::spawn(move || {
        barrier_reader.wait();
        show_run(&path_reader, show_req(&run_id_reader), RELEASE_BUDGET)
    });
    barrier.wait();
    let writer = small_write(&path, RELEASE_BUDGET, TEST_WAL_LIMIT);
    let read = reader.join().unwrap();
    writer.expect("truncating write must succeed");
    read.expect("concurrent show must succeed within its budget");
    no_quarantine(&path);
}
