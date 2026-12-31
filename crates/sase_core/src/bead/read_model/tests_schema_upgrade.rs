//! Schema upgrades: a cache written under an older table layout must rebuild
//! itself in place on its next use, and a cache from a newer core must be
//! left alone.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::Duration;

use super::location::read_model_cache_path_for_store;
use super::queries::with_fresh_cache_at;
use super::store::{
    cached_store_snapshot_at, crate_version, drop_cache_file,
    ensure_cache_ready_at, ensure_cache_ready_for_mutation_at,
    heal_schema_in_place, open_read_only, read_model_status_at,
    rebuild_read_model_at, CacheMeta, READ_MODEL_REDUCER_VERSION,
    READ_MODEL_SCHEMA_VERSION,
};
use super::tests_version::{
    assert_cache_matches_replay, committed_meta, seed_event_store, set_meta,
    test_store_path,
};
use crate::bead::mutation::{append_issue_note, record_bead_contribution};

/// The version 3 tables exactly as released: `issues` has no `works_on`.
/// Frozen on purpose; do not update it with the live schema.
const V3_SCHEMA_DDL: &str = "
    CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS streams (
        stream_id TEXT PRIMARY KEY,
        size INTEGER NOT NULL,
        mtime_ns INTEGER NOT NULL,
        inode INTEGER NOT NULL,
        byte_len INTEGER NOT NULL,
        content_hash TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS issues (
        id TEXT PRIMARY KEY,
        position INTEGER NOT NULL,
        row TEXT NOT NULL,
        status TEXT NOT NULL,
        issue_type TEXT NOT NULL,
        tier TEXT NOT NULL DEFAULT '',
        parent TEXT NOT NULL DEFAULT '',
        stream TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL DEFAULT '',
        external_ref TEXT NOT NULL DEFAULT '',
        task_type TEXT NOT NULL DEFAULT '',
        plus_one INTEGER NOT NULL DEFAULT 0,
        is_flag INTEGER NOT NULL DEFAULT 0
    );
    CREATE INDEX IF NOT EXISTS issues_status ON issues(status);
    CREATE INDEX IF NOT EXISTS issues_type ON issues(issue_type);
    CREATE INDEX IF NOT EXISTS issues_tier ON issues(tier);
    CREATE INDEX IF NOT EXISTS issues_parent ON issues(parent);
    CREATE INDEX IF NOT EXISTS issues_stream ON issues(stream);
    CREATE INDEX IF NOT EXISTS issues_created_at ON issues(created_at);
    CREATE INDEX IF NOT EXISTS issues_external_ref ON issues(external_ref);
    CREATE INDEX IF NOT EXISTS issues_task_type ON issues(task_type);
    CREATE INDEX IF NOT EXISTS issues_is_flag ON issues(is_flag);
    CREATE TABLE IF NOT EXISTS edges (
        src TEXT NOT NULL,
        dst TEXT NOT NULL,
        kind TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS edges_src ON edges(src);
    CREATE INDEX IF NOT EXISTS edges_dst ON edges(dst);
    CREATE TABLE IF NOT EXISTS link_provenance (
        target_ref TEXT NOT NULL,
        source_issue_id TEXT NOT NULL,
        relation TEXT NOT NULL,
        description TEXT NOT NULL,
        origin TEXT NOT NULL,
        direction TEXT NOT NULL,
        uses INTEGER NOT NULL,
        actor TEXT NOT NULL,
        timestamp TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS link_provenance_target ON link_provenance(target_ref);
    CREATE TABLE IF NOT EXISTS suffix_catalog (
        suffix TEXT NOT NULL,
        issue_id TEXT NOT NULL
    );
    CREATE INDEX IF NOT EXISTS suffix_catalog_suffix ON suffix_catalog(suffix);
    CREATE TABLE IF NOT EXISTS alloc_top (
        prefix TEXT PRIMARY KEY,
        max_counter INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS alloc_child (
        parent_id TEXT PRIMARY KEY,
        max_suffix INTEGER NOT NULL
    );
";

const STALE_TITLE: &str = "Stale version 3 row";

/// Replace the cache with a version 3 file that is otherwise fresh: same
/// crate version, token, sweep time and stream signatures, so only the
/// schema version can tell a reader to rebuild. The rows carry a wrong
/// title, so a test fails if any of them survives.
fn seed_v3_cache(beads_dir: &Path, cache_path: &Path) -> CacheMeta {
    let built = cache_path.with_file_name("built-for-v3.sqlite");
    rebuild_read_model_at(beads_dir, &built).unwrap().unwrap();
    let connection = rusqlite::Connection::open(cache_path).unwrap();
    connection
        .execute_batch("PRAGMA journal_mode = WAL;")
        .unwrap();
    connection.execute_batch(V3_SCHEMA_DDL).unwrap();
    connection
        .execute("ATTACH ?1 AS built", [built.to_str().unwrap()])
        .unwrap();
    connection
        .execute_batch(
            "INSERT INTO main.issues SELECT id, position, row, status, issue_type, tier, parent, stream, created_at, external_ref, task_type, plus_one, is_flag FROM built.issues;",
        )
        .unwrap();
    for table in [
        "meta",
        "streams",
        "edges",
        "link_provenance",
        "suffix_catalog",
        "alloc_top",
        "alloc_child",
    ] {
        connection
            .execute_batch(&format!(
                "INSERT INTO main.{table} SELECT * FROM built.{table};"
            ))
            .unwrap();
    }
    connection
        .execute(
            "UPDATE main.issues SET row = json_set(row, '$.title', ?1)",
            [STALE_TITLE],
        )
        .unwrap();
    connection.execute_batch("DETACH built;").unwrap();
    drop(connection);
    fs::remove_file(&built).unwrap();
    set_meta(cache_path, "schema_version", "3");
    set_meta(cache_path, "reducer_version", "4");

    assert!(!has_works_on(cache_path));
    assert_eq!(issue_rows(cache_path), 2);
    let meta = committed_meta(cache_path);
    assert_eq!(meta.schema_version, 3);
    assert_eq!(meta.crate_version, crate_version());
    assert!(meta.streams_known);
    meta
}

fn v3_store(temp: &tempfile::TempDir) -> (PathBuf, PathBuf, CacheMeta) {
    let (beads_dir, cache_path) = test_store_path(temp);
    seed_event_store(&beads_dir);
    fs::create_dir_all(cache_path.parent().unwrap()).unwrap();
    let meta = seed_v3_cache(&beads_dir, &cache_path);
    (beads_dir, cache_path, meta)
}

fn has_works_on(cache_path: &Path) -> bool {
    open_read_only(cache_path, Duration::from_secs(5))
        .unwrap()
        .prepare("SELECT works_on FROM issues")
        .is_ok()
}

fn issue_rows(cache_path: &Path) -> i64 {
    open_read_only(cache_path, Duration::from_secs(5))
        .unwrap()
        .query_row("SELECT COUNT(*) FROM issues", [], |row| row.get(0))
        .unwrap()
}

/// The file holds the running schema and the rows a full replay gives, and
/// the next read is a cache hit.
fn assert_upgraded_and_served(beads_dir: &Path, cache_path: &Path) {
    let upgraded = committed_meta(cache_path);
    assert_eq!(upgraded.schema_version, READ_MODEL_SCHEMA_VERSION);
    assert_eq!(upgraded.reducer_version, READ_MODEL_REDUCER_VERSION);
    assert!(has_works_on(cache_path));
    assert_cache_matches_replay(beads_dir, cache_path);

    cached_store_snapshot_at(beads_dir, cache_path)
        .unwrap()
        .expect("the read after an upgrade must be served from the cache");
    let served = committed_meta(cache_path);
    assert_eq!(served.outcome_serve, upgraded.outcome_serve + 1);
    assert_eq!(served.outcome_rebuild, upgraded.outcome_rebuild);
    assert_eq!(served.generation, upgraded.generation);
}

#[test]
fn snapshot_read_upgrades_a_v3_cache() {
    let temp = tempfile::tempdir().unwrap();
    let (beads_dir, cache_path, before) = v3_store(&temp);

    let snapshot = cached_store_snapshot_at(&beads_dir, &cache_path)
        .unwrap()
        .expect("the first read must rebuild, not fall back to replay");
    assert_eq!(snapshot.issues.len(), 2);
    assert!(snapshot.issues.iter().all(|row| row.title != STALE_TITLE));
    assert!(committed_meta(&cache_path).generation > before.generation);
    assert_upgraded_and_served(&beads_dir, &cache_path);
}

#[test]
fn indexed_read_upgrades_a_v3_cache() {
    let temp = tempfile::tempdir().unwrap();
    let (beads_dir, cache_path, _) = v3_store(&temp);

    let runs = with_fresh_cache_at(&beads_dir, &cache_path, |connection| {
        connection
            .query_row(
                "SELECT COUNT(*) FROM issues WHERE works_on = ''",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map_err(|error| error.to_string())
    })
    .unwrap()
    .expect("the first indexed read must use the upgraded cache");
    assert_eq!(runs, 2);
    assert_upgraded_and_served(&beads_dir, &cache_path);
}

#[test]
fn mutation_upgrades_a_v3_cache() {
    let temp = tempfile::tempdir().unwrap();
    fs::create_dir_all(temp.path().join(".git")).unwrap();
    let beads_dir = temp.path().join("beads");
    seed_event_store(&beads_dir);
    let cache_path = read_model_cache_path_for_store(&beads_dir).unwrap();
    fs::create_dir_all(cache_path.parent().unwrap()).unwrap();
    seed_v3_cache(&beads_dir, &cache_path);

    append_issue_note(
        &beads_dir,
        "beads-1.1",
        "A note appended through a version 3 cache.",
        Some("read-model-schema-test".to_string()),
        Some("2026-01-02T00:00:00Z".to_string()),
        None,
    )
    .unwrap();
    // Checked before any read: the mutation itself did the upgrade.
    assert_upgraded_and_served(&beads_dir, &cache_path);
}

#[test]
fn mutation_admission_upgrades_a_v3_cache() {
    let temp = tempfile::tempdir().unwrap();
    let (beads_dir, cache_path, _) = v3_store(&temp);

    assert!(
        ensure_cache_ready_for_mutation_at(&beads_dir, &cache_path).unwrap()
    );
    assert_upgraded_and_served(&beads_dir, &cache_path);
}

#[test]
fn invalidation_upgrades_a_v3_cache_under_a_held_connection() {
    let temp = tempfile::tempdir().unwrap();
    let (beads_dir, cache_path, before) = v3_store(&temp);
    let held = open_read_only(&cache_path, Duration::from_secs(5)).unwrap();
    let count = |held: &rusqlite::Connection| -> i64 {
        held.query_row("SELECT COUNT(*) FROM issues", [], |row| row.get(0))
            .unwrap()
    };
    assert_eq!(count(&held), 2);

    drop_cache_file(&cache_path).unwrap();
    let after = committed_meta(&cache_path);
    assert_eq!(after.schema_version, READ_MODEL_SCHEMA_VERSION);
    assert_eq!(after.generation, before.generation + 1);
    assert!(after.token.is_empty());
    assert!(!after.streams_known);
    assert_eq!(count(&held), 0, "the live file is changed, not replaced");

    assert!(ensure_cache_ready_at(&beads_dir, &cache_path).unwrap());
    assert_eq!(count(&held), 2);
    assert_upgraded_and_served(&beads_dir, &cache_path);
}

#[test]
fn racing_readers_upgrade_a_v3_cache_once() {
    const READERS: usize = 6;
    for _ in 0..5 {
        let temp = tempfile::tempdir().unwrap();
        let (beads_dir, cache_path, before) = v3_store(&temp);
        let barrier = Arc::new(Barrier::new(READERS));
        let handles: Vec<_> = (0..READERS)
            .map(|reader| {
                let beads_dir = beads_dir.clone();
                let cache_path = cache_path.clone();
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    barrier.wait();
                    if reader % 2 == 0 {
                        // `None` is a replay fallback, never stale rows.
                        if let Some(snapshot) =
                            cached_store_snapshot_at(&beads_dir, &cache_path)
                                .unwrap()
                        {
                            assert_eq!(snapshot.issues.len(), 2);
                            assert!(snapshot
                                .issues
                                .iter()
                                .all(|row| row.title != STALE_TITLE));
                        }
                    } else {
                        ensure_cache_ready_at(&beads_dir, &cache_path).unwrap();
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().expect("reader thread must not panic");
        }

        // One recreation and one rebuild: a loser that recreated the tables
        // again, or wrote its own rows over the winner's, would add to this.
        assert_eq!(
            committed_meta(&cache_path).generation,
            before.generation + 2
        );
        assert_upgraded_and_served(&beads_dir, &cache_path);
    }
}

#[test]
fn newer_schema_or_reducer_version_is_left_untouched() {
    for (key, newer) in [
        ("schema_version", READ_MODEL_SCHEMA_VERSION + 1),
        ("reducer_version", READ_MODEL_REDUCER_VERSION + 1),
    ] {
        let temp = tempfile::tempdir().unwrap();
        fs::create_dir_all(temp.path().join(".git")).unwrap();
        let beads_dir = temp.path().join("beads");
        seed_event_store(&beads_dir);
        let cache_path = read_model_cache_path_for_store(&beads_dir).unwrap();
        rebuild_read_model_at(&beads_dir, &cache_path).unwrap();
        set_meta(&cache_path, key, &newer.to_string());
        assert_eq!(committed_meta(&cache_path).crate_version, crate_version());
        let before = fs::read(&cache_path).unwrap();
        let expected =
            crate::bead::read::read_event_store_issues(&beads_dir).unwrap();

        assert!(cached_store_snapshot_at(&beads_dir, &cache_path)
            .unwrap()
            .is_none());
        assert!(!ensure_cache_ready_at(&beads_dir, &cache_path).unwrap());
        assert!(!ensure_cache_ready_for_mutation_at(&beads_dir, &cache_path)
            .unwrap());
        assert!(rebuild_read_model_at(&beads_dir, &cache_path)
            .unwrap()
            .is_none());
        drop_cache_file(&cache_path).unwrap();
        // The check under the write lock holds without the one before it, as
        // when a newer process upgrades the file between the two.
        assert!(heal_schema_in_place(&cache_path).is_err());
        assert_eq!(
            crate::bead::read::read_store_issues(&beads_dir).unwrap(),
            expected
        );
        assert_eq!(fs::read(&cache_path).unwrap(), before, "{key}");
        let status = read_model_status_at(&beads_dir, &cache_path);
        assert!(status.reason.contains("is newer than"), "{}", status.reason);
    }
}

#[test]
fn a_cache_from_before_contributions_gains_them_on_the_next_read() {
    let temp = tempfile::tempdir().unwrap();
    let (beads_dir, cache_path) = test_store_path(&temp);
    seed_event_store(&beads_dir);
    record_bead_contribution(
        &beads_dir,
        "beads-1.1",
        serde_json::from_value(serde_json::json!({
            "agent": "demo.cdx", "outcome": "done",
        }))
        .unwrap(),
    )
    .unwrap();
    rebuild_read_model_at(&beads_dir, &cache_path).unwrap();
    // Reducer 5 rows are otherwise fresh, so only the version tells.
    rusqlite::Connection::open(&cache_path)
        .unwrap()
        .execute(
            "UPDATE issues SET row = json_remove(row, '$.contributions')",
            [],
        )
        .unwrap();
    set_meta(&cache_path, "reducer_version", "5");

    let snapshot = cached_store_snapshot_at(&beads_dir, &cache_path)
        .unwrap()
        .expect("the first read must rebuild, not fall back to replay");
    let phase = snapshot
        .issues
        .iter()
        .find(|issue| issue.id == "beads-1.1")
        .unwrap();
    assert_eq!(phase.contributions[0].agent, "demo.cdx");
    assert_upgraded_and_served(&beads_dir, &cache_path);
}

#[test]
fn cache_without_a_version_is_healed_without_a_rebuild() {
    let temp = tempfile::tempdir().unwrap();
    let (beads_dir, cache_path) = test_store_path(&temp);
    seed_event_store(&beads_dir);
    rebuild_read_model_at(&beads_dir, &cache_path).unwrap();
    let before = committed_meta(&cache_path);
    rusqlite::Connection::open(&cache_path)
        .unwrap()
        .execute("DELETE FROM meta WHERE key = 'schema_version'", [])
        .unwrap();

    assert!(ensure_cache_ready_at(&beads_dir, &cache_path).unwrap());
    let after = committed_meta(&cache_path);
    assert_eq!(after.schema_version, READ_MODEL_SCHEMA_VERSION);
    assert_eq!(after.generation, before.generation);
    assert_eq!(after.outcome_rebuild, before.outcome_rebuild);
    assert_cache_matches_replay(&beads_dir, &cache_path);
}
