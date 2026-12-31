//! Content-change cursor for the persistent agent artifact index.

use super::index_wire::{
    AgentArtifactIndexChangesSinceWire,
    AGENT_ARTIFACT_INDEX_CHANGES_SINCE_WIRE_SCHEMA_VERSION,
};
use super::storage::{
    open_index_read_only_no_migrate, read_index_schema_version,
};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

const CHANGE_HEAD_KEY: &str = "change_head";
const INDEX_EPOCH_KEY: &str = "index_epoch";
const TOMBSTONE_RETENTION: i64 = 10_000;
const MAX_CHANGES_PER_QUERY: u32 = 257;

/// Read exact agent-index changes after `seq` for the supplied epoch.
pub fn changes_since(
    index_path: &Path,
    epoch: &str,
    seq: u64,
    limit: u32,
) -> Result<AgentArtifactIndexChangesSinceWire, String> {
    let mut conn =
        open_index_read_only_no_migrate(index_path, Duration::from_secs(5))
            .map_err(|error| {
                format!("failed to open agent artifact index: {error}")
            })?;
    let tx = conn.transaction().map_err(|error| error.to_string())?;
    if read_index_schema_version(&tx)?
        != super::index_wire::AGENT_ARTIFACT_INDEX_SCHEMA_VERSION
    {
        return Err(
            "agent artifact index is not at the current schema version"
                .to_string(),
        );
    }

    let current_epoch = read_meta(&tx, INDEX_EPOCH_KEY)?;
    let head =
        read_meta(&tx, CHANGE_HEAD_KEY)?
            .parse::<u64>()
            .map_err(|error| {
                format!("invalid agent artifact index change head: {error}")
            })?;
    let mut result = AgentArtifactIndexChangesSinceWire {
        schema_version: AGENT_ARTIFACT_INDEX_CHANGES_SINCE_WIRE_SCHEMA_VERSION,
        epoch: current_epoch.clone(),
        head,
        artifact_dirs: Vec::new(),
        deleted_dirs: Vec::new(),
        dismissed_changed: false,
        overflow: false,
    };

    if current_epoch != epoch || seq > head {
        result.overflow = true;
        return Ok(result);
    }

    let floor = tx
        .query_row(
            "SELECT MIN(change_seq) FROM agent_artifact_changes",
            [],
            |row| row.get::<_, Option<i64>>(0),
        )
        .map_err(|error| error.to_string())?
        .map(|value| value as u64);
    if floor.is_some_and(|floor| seq.saturating_add(1) < floor)
        || (floor.is_none() && seq < head)
    {
        result.overflow = true;
        return Ok(result);
    }

    let bounded_limit = limit.min(MAX_CHANGES_PER_QUERY);
    let query_limit = i64::from(bounded_limit) + 1;
    let mut stmt = tx
        .prepare(
            "SELECT change_seq, artifact_dir, is_deleted, dismissed_changed \
             FROM agent_artifact_changes \
             WHERE change_seq > ?1 ORDER BY change_seq LIMIT ?2",
        )
        .map_err(|error| error.to_string())?;
    let mut rows = stmt
        .query(params![seq as i64, query_limit])
        .map_err(|error| error.to_string())?;
    let mut changes = Vec::new();
    while let Some(row) = rows.next().map_err(|error| error.to_string())? {
        changes.push((
            row.get::<_, i64>(0).map_err(|error| error.to_string())?,
            row.get::<_, Option<String>>(1)
                .map_err(|error| error.to_string())?,
            row.get::<_, i64>(2).map_err(|error| error.to_string())? != 0,
            row.get::<_, i64>(3).map_err(|error| error.to_string())? != 0,
        ));
    }
    drop(rows);
    drop(stmt);
    if changes.len() > bounded_limit as usize {
        result.overflow = true;
        return Ok(result);
    }

    // Keep only the final disposition for a path in this batch. A row that
    // was changed and then deleted is a deletion; a deleted and re-created
    // row is an artifact delta.
    let mut latest_by_dir = BTreeMap::<String, (i64, bool)>::new();
    for (change_seq, artifact_dir, deleted, dismissed_changed) in changes {
        result.dismissed_changed |= dismissed_changed;
        if let Some(artifact_dir) = artifact_dir {
            latest_by_dir.insert(artifact_dir, (change_seq, deleted));
        }
    }
    for (artifact_dir, (_, deleted)) in latest_by_dir {
        if deleted {
            result.deleted_dirs.push(artifact_dir);
        } else {
            result.artifact_dirs.push(artifact_dir);
        }
    }
    tx.commit().map_err(|error| error.to_string())?;
    Ok(result)
}

pub(super) fn next_change_seq(conn: &Connection) -> Result<i64, String> {
    let current =
        read_meta(conn, CHANGE_HEAD_KEY)?
            .parse::<i64>()
            .map_err(|error| {
                format!("invalid agent artifact index change head: {error}")
            })?;
    let next = current.checked_add(1).ok_or_else(|| {
        "agent artifact index change head overflowed".to_string()
    })?;
    conn.execute(
        "UPDATE meta SET value = ?1 WHERE key = ?2",
        params![next.to_string(), CHANGE_HEAD_KEY],
    )
    .map_err(|error| error.to_string())?;
    Ok(next)
}

pub(super) fn record_artifact_change(
    conn: &Connection,
    seq: i64,
    artifact_dir: &str,
    deleted: bool,
) -> Result<(), String> {
    record_change(conn, seq, Some(artifact_dir), deleted, false)
}

pub(super) fn record_dismissal_change(
    conn: &Connection,
    seq: i64,
) -> Result<(), String> {
    record_change(conn, seq, None, false, true)
}

fn record_change(
    conn: &Connection,
    seq: i64,
    artifact_dir: Option<&str>,
    deleted: bool,
    dismissed_changed: bool,
) -> Result<(), String> {
    conn.execute(
        "INSERT INTO agent_artifact_changes \
         (change_seq, artifact_dir, is_deleted, dismissed_changed) \
         VALUES (?1, ?2, ?3, ?4)",
        params![seq, artifact_dir, deleted as i64, dismissed_changed as i64],
    )
    .map_err(|error| error.to_string())?;
    conn.execute(
        "DELETE FROM agent_artifact_changes \
         WHERE change_seq <= (SELECT CAST(value AS INTEGER) - ?1 FROM meta WHERE key = ?2)",
        params![TOMBSTONE_RETENTION, CHANGE_HEAD_KEY],
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

/// Start a new cursor epoch after a full rebuild or a detected metadata loss.
pub(super) fn reset_agent_artifact_index_cursor(
    conn: &Connection,
) -> Result<(), String> {
    let epoch: String = conn
        .query_row(
            "SELECT lower(hex(randomblob(4))) || '-' || \
                    lower(hex(randomblob(2))) || '-4' || \
                    substr(lower(hex(randomblob(2))), 2) || '-' || \
                    substr('89ab', abs(random()) % 4 + 1, 1) || \
                    substr(lower(hex(randomblob(2))), 2) || '-' || \
                    lower(hex(randomblob(6)))",
            [],
            |row| row.get(0),
        )
        .map_err(|error| error.to_string())?;
    // Rebuilding the artifact tree can change the entire session graph.
    // Rotate the dismissal guard and require fresh proof of its backfill.
    conn.execute(
        "DELETE FROM meta WHERE key IN ('dismissal_generation', 'dismissal_baseline', 'dismissed_projection')",
        [],
    ).map_err(|error| error.to_string())?;
    conn.execute("DELETE FROM agent_artifact_changes", [])
        .map_err(|error| error.to_string())?;
    conn.execute("UPDATE agent_artifacts SET change_seq = NULL", [])
        .map_err(|error| error.to_string())?;
    conn.execute(
        "INSERT OR REPLACE INTO meta(key, value) VALUES (?1, ?2), (?3, '0')",
        params![INDEX_EPOCH_KEY, epoch, CHANGE_HEAD_KEY],
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) fn ensure_agent_artifact_index_cursor(
    conn: &Connection,
    prior_version: Option<u32>,
) -> Result<(), String> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS agent_artifact_changes (\
             change_seq INTEGER PRIMARY KEY,\
             artifact_dir TEXT,\
             is_deleted INTEGER NOT NULL DEFAULT 0,\
             dismissed_changed INTEGER NOT NULL DEFAULT 0\
         )",
    )
    .map_err(|error| error.to_string())?;
    if prior_version.is_none_or(|version| version < 40) {
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_agent_artifacts_change_seq \
             ON agent_artifacts(change_seq)",
        )
        .map_err(|error| error.to_string())?;
        return reset_agent_artifact_index_cursor(conn);
    }

    let epoch = conn
        .query_row(
            "SELECT value FROM meta WHERE key = ?1",
            [INDEX_EPOCH_KEY],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(|error| error.to_string())?;
    let head = conn
        .query_row(
            "SELECT value FROM meta WHERE key = ?1",
            [CHANGE_HEAD_KEY],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(|error| error.to_string())?;
    if epoch.is_none()
        || head
            .as_deref()
            .and_then(|value| value.parse::<u64>().ok())
            .is_none()
    {
        return reset_agent_artifact_index_cursor(conn);
    }
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_agent_artifacts_change_seq \
         ON agent_artifacts(change_seq)",
    )
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) fn read_meta(
    conn: &Connection,
    key: &str,
) -> Result<String, String> {
    conn.query_row("SELECT value FROM meta WHERE key = ?1", [key], |row| {
        row.get(0)
    })
    .optional()
    .map_err(|error| error.to_string())?
    .ok_or_else(|| format!("agent artifact index is missing {key}"))
}
