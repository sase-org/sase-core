use super::super::changes::read_meta;
use super::super::maintenance::upsert_record;
use super::super::storage::open_index;
use super::super::*;
use super::support::{artifact, write_json};
use crate::agent_cleanup::AgentCleanupIdentityWire;
use crate::agent_scan::scanner::scan_agent_artifact_dir;
use crate::agent_scan::wire::AgentArtifactRecordWire;
use crate::agent_scan::wire::AgentArtifactScanOptionsWire;
use serde_json::json;
use std::path::{Path, PathBuf};
use tempfile::tempdir;

fn setup_one() -> (tempfile::TempDir, PathBuf, PathBuf, PathBuf) {
    let tmp = tempdir().unwrap();
    let projects = tmp.path().join("projects");
    let artifact_dir = artifact(&projects, "20261221090000");
    write_json(
        &artifact_dir.join("agent_meta.json"),
        json!({"name": "cursor-agent", "pid": 54321}),
    );
    let index = tmp.path().join("agent_artifact_index.sqlite");
    rebuild_agent_artifact_index(
        &index,
        &projects,
        AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    (tmp, projects, artifact_dir, index)
}

fn cursor(index: &Path) -> (String, u64) {
    let conn = open_index(index).unwrap();
    let epoch = read_meta(&conn, "index_epoch").unwrap();
    let head = read_meta(&conn, "change_head").unwrap().parse().unwrap();
    (epoch, head)
}

fn scan_record(
    projects: &Path,
    artifact_dir: &Path,
) -> AgentArtifactRecordWire {
    scan_agent_artifact_dir(
        projects,
        artifact_dir,
        &AgentArtifactScanOptionsWire::default(),
    )
    .unwrap()
}

#[test]
fn cursor_is_monotonic_and_ignores_indexed_at_only_upserts() {
    let (_tmp, projects, artifact_dir, index) = setup_one();
    let (epoch, initial_head) = cursor(&index);
    assert_eq!(initial_head, 1);

    let first = changes_since(&index, &epoch, 0, 257).unwrap();
    assert!(!first.overflow);
    assert_eq!(first.head, initial_head);
    assert_eq!(
        first.artifact_dirs,
        vec![artifact_dir.to_string_lossy().into_owned()]
    );

    let mut conn = open_index(&index).unwrap();
    conn.execute(
        "UPDATE agent_artifacts SET indexed_at = 'before-cursor-touch' \
         WHERE artifact_dir = ?1",
        [artifact_dir.to_string_lossy().as_ref()],
    )
    .unwrap();
    let tx = conn.transaction().unwrap();
    upsert_record(&tx, &projects, &scan_record(&projects, &artifact_dir))
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(cursor(&index).1, initial_head);

    write_json(
        &artifact_dir.join("agent_meta.json"),
        json!({"name": "cursor-agent-updated", "pid": 54321}),
    );
    upsert_agent_artifact_index_row(
        &index,
        &projects,
        &artifact_dir,
        AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    let next = changes_since(&index, &epoch, initial_head, 257).unwrap();
    assert_eq!(next.head, initial_head + 1);
    assert_eq!(
        next.artifact_dirs,
        vec![artifact_dir.to_string_lossy().into_owned()]
    );
    assert!(next.deleted_dirs.is_empty());
}

#[test]
fn upsert_bumps_for_each_consumed_content_class() {
    let (_tmp, projects, artifact_dir, index) = setup_one();
    let mut conn = open_index(&index).unwrap();
    let mut expected_head = cursor(&index).1;
    let artifact_dir_text = artifact_dir.to_string_lossy().into_owned();

    let mutations = [
        "UPDATE agent_artifacts SET agent_meta_sig = 'stale' WHERE artifact_dir = ?1",
        "UPDATE agent_artifacts SET status = 'stale' WHERE artifact_dir = ?1",
        "UPDATE agent_artifacts SET hidden = 1 - hidden WHERE artifact_dir = ?1",
        "UPDATE agent_artifacts SET record_json = '{}' WHERE artifact_dir = ?1",
    ];
    for mutation in mutations {
        conn.execute(mutation, [artifact_dir_text.as_str()])
            .unwrap();
        let tx = conn.transaction().unwrap();
        upsert_record(&tx, &projects, &scan_record(&projects, &artifact_dir))
            .unwrap();
        tx.commit().unwrap();
        expected_head += 1;
        assert_eq!(cursor(&index).1, expected_head, "mutation: {mutation}");
    }
}

#[test]
fn delete_and_dismissal_changes_are_reported() {
    let (_tmp, _projects, artifact_dir, index) = setup_one();
    let (epoch, start) = cursor(&index);

    delete_agent_artifact_index_row(&index, &artifact_dir).unwrap();
    let deleted = changes_since(&index, &epoch, start, 257).unwrap();
    assert_eq!(
        deleted.deleted_dirs,
        vec![artifact_dir.to_string_lossy().into_owned()]
    );
    assert!(deleted.artifact_dirs.is_empty());
    assert_eq!(deleted.head, start + 1);

    let identity = AgentCleanupIdentityWire {
        agent_type: "run".to_string(),
        cl_name: "cursor-agent".to_string(),
        raw_suffix: Some("20261221090000".to_string()),
    };
    replace_agent_artifact_index_dismissed_agents(
        &index,
        std::slice::from_ref(&identity),
    )
    .unwrap();
    let dismissed = changes_since(&index, &epoch, deleted.head, 257).unwrap();
    assert!(dismissed.dismissed_changed);
    assert_eq!(dismissed.head, deleted.head + 1);

    replace_agent_artifact_index_dismissed_agents(&index, &[identity]).unwrap();
    assert_eq!(cursor(&index).1, dismissed.head);
}

#[test]
fn rebuild_rotates_the_epoch_and_old_cursors_overflow() {
    let (_tmp, projects, _artifact_dir, index) = setup_one();
    let (old_epoch, _) = cursor(&index);
    rebuild_agent_artifact_index(
        &index,
        &projects,
        AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    let (new_epoch, head) = cursor(&index);
    assert_ne!(old_epoch, new_epoch);
    let old = changes_since(&index, &old_epoch, 0, 257).unwrap();
    assert!(old.overflow);
    assert_eq!(old.epoch, new_epoch);
    assert_eq!(old.head, head);
}

#[test]
fn cursor_overflows_on_epoch_floor_and_bounded_batch_mismatch() {
    let (_tmp, projects, artifact_dir, index) = setup_one();
    let (epoch, start) = cursor(&index);
    assert!(
        changes_since(&index, "other-epoch", start, 257)
            .unwrap()
            .overflow
    );

    // Model a cursor older than the retained tombstone floor.
    let conn = open_index(&index).unwrap();
    conn.execute(
        "UPDATE meta SET value = '10002' WHERE key = 'change_head'",
        [],
    )
    .unwrap();
    conn.execute("DELETE FROM agent_artifact_changes", [])
        .unwrap();
    conn.execute(
        "INSERT INTO agent_artifact_changes \
         (change_seq, artifact_dir, is_deleted) VALUES (3, ?1, 0)",
        [artifact_dir.to_string_lossy().as_ref()],
    )
    .unwrap();
    assert!(changes_since(&index, &epoch, 0, 257).unwrap().overflow);

    // A batch over the caller limit is an overflow; no partial dirs escape.
    conn.execute(
        "UPDATE meta SET value = ?1 WHERE key = 'change_head'",
        [start.to_string()],
    )
    .unwrap();
    conn.execute("DELETE FROM agent_artifact_changes", [])
        .unwrap();
    write_json(
        &artifact_dir.join("agent_meta.json"),
        json!({"name": "cursor-agent-1", "pid": 54321}),
    );
    upsert_agent_artifact_index_row(
        &index,
        &projects,
        &artifact_dir,
        AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    write_json(
        &artifact_dir.join("agent_meta.json"),
        json!({"name": "cursor-agent-2", "pid": 54321}),
    );
    upsert_agent_artifact_index_row(
        &index,
        &projects,
        &artifact_dir,
        AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    let overflow = changes_since(&index, &epoch, start, 1).unwrap();
    assert!(overflow.overflow);
    assert!(overflow.artifact_dirs.is_empty());
    assert!(overflow.deleted_dirs.is_empty());
}

#[test]
fn content_sequence_is_visible_only_after_writer_transaction_commits() {
    let (_tmp, projects, artifact_dir, index) = setup_one();
    let (epoch, start) = cursor(&index);
    let mut conn = open_index(&index).unwrap();
    let tx = conn.transaction().unwrap();
    let mut record = scan_record(&projects, &artifact_dir);
    record.agent_meta.as_mut().unwrap().name =
        Some("pending-change".to_string());
    upsert_record(&tx, &projects, &record).unwrap();

    let uncommitted = changes_since(&index, &epoch, start, 257).unwrap();
    assert_eq!(uncommitted.head, start);
    assert!(uncommitted.artifact_dirs.is_empty());

    tx.commit().unwrap();
    let committed = changes_since(&index, &epoch, start, 257).unwrap();
    assert_eq!(committed.head, start + 1);
    assert_eq!(
        committed.artifact_dirs,
        vec![artifact_dir.to_string_lossy().into_owned()]
    );
}

#[test]
fn changes_since_wire_has_its_own_schema_version() {
    let wire = AgentArtifactIndexChangesSinceWire::default();
    assert_eq!(wire.schema_version, 0);
    assert_eq!(AGENT_ARTIFACT_INDEX_CHANGES_SINCE_WIRE_SCHEMA_VERSION, 1);
}
