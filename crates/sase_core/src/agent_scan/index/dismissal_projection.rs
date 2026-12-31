//! Guard the dismissal projection independently of unrelated artifact
//! changes. File reads and signature checks belong between State and Sync.

use super::changes::{next_change_seq, record_dismissal_change};
use super::dismissal::{
    insert_dismissed_identities, load_dismissed_identity_set,
    reconcile_snapshot, select_dismissal_reconcile_snapshot,
    write_dismissed_difference, AgentArtifactIndexDismissalReconcileWire,
    Backfills, DismissedIndex,
};
use super::dismissal_scope::{prepare_scope, scoped_identities};
use super::observation::begin_index_write;
use super::storage::{open_index, open_index_read_only};
use crate::agent_cleanup::AgentCleanupIdentityWire;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;

/// One atomic operation on the dismissed-identity projection.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentArtifactIndexDismissalRequestWire {
    /// Capture a generation before reading the source files.
    State,
    /// Replace direct identities, backfill, then publish the supplied
    /// dismissed_projection metadata if the generation still matches.
    Sync {
        expected_generation: String,
        identities: BTreeSet<AgentCleanupIdentityWire>,
        /// True only for JSON plus all hidden bundle identities. A
        /// JSON-only replacement cannot establish an incremental baseline.
        complete: bool,
        projection: Option<String>,
        #[serde(default)]
        force: bool,
    },
    /// Merge additions and confirmed removals from the union of direct
    /// sources. If either source might still contain an identity, verify
    /// it before supplying a removal or use Sync instead.
    Update {
        #[serde(default)]
        added: BTreeSet<AgentCleanupIdentityWire>,
        #[serde(default)]
        removed: BTreeSet<AgentCleanupIdentityWire>,
        expected_generation: Option<String>,
    },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AgentArtifactIndexDismissalResultWire {
    /// Opaque token. Even a no-op removal can invalidate an in-flight scan.
    pub generation: String,
    /// A verified baseline remains usable after a small update even though
    /// the source signature proof is no longer current.
    pub baseline_ready: bool,
    pub projection: Option<String>,
    /// Re-read sources before retrying. Nothing was written.
    pub conflict: bool,
    /// The update could not safely be applied. Run a complete Sync.
    pub needs_full_sync: bool,
    /// The visible identity set changed, advancing the change cursor.
    pub changed: bool,
    pub reconcile: Option<AgentArtifactIndexDismissalReconcileWire>,
}

fn state(
    conn: &Connection,
) -> Result<AgentArtifactIndexDismissalResultWire, String> {
    conn.query_row(
        "SELECT COALESCE((SELECT value FROM meta WHERE key = 'dismissal_generation'),
                         (SELECT value FROM meta WHERE key = 'index_epoch')),
                EXISTS (SELECT 1 FROM meta WHERE key = 'dismissal_baseline'),
                (SELECT value FROM meta WHERE key = 'dismissed_projection')",
        [],
        |row| Ok(AgentArtifactIndexDismissalResultWire {
            generation: row.get(0)?,
            baseline_ready: row.get(1)?,
            projection: row.get(2)?,
            ..Default::default()
        }),
    ).map_err(|e| e.to_string())
}

/// Apply a full or targeted sync under a single IMMEDIATE transaction.
/// The full and targeted paths use the same one-pass reconciliation over
/// direct evidence, and notify readers only about the final set difference.
pub fn update_agent_artifact_index_dismissals(
    index_path: &Path,
    request: AgentArtifactIndexDismissalRequestWire,
) -> Result<AgentArtifactIndexDismissalResultWire, String> {
    use AgentArtifactIndexDismissalRequestWire::{State, Sync, Update};

    if matches!(request, State) {
        return state(&open_index_read_only(index_path)?);
    }
    let conn = open_index(index_path)?;
    let tx = begin_index_write(&conn)?;
    let before = state(&tx)?;
    let expected = match &request {
        Sync {
            expected_generation,
            ..
        } => Some(expected_generation),
        Update {
            expected_generation,
            ..
        } => expected_generation.as_ref(),
        State => unreachable!(),
    };
    if expected.is_some_and(|value| *value != before.generation) {
        return Ok(AgentArtifactIndexDismissalResultWire {
            conflict: true,
            ..before
        });
    }

    let scoped = matches!(request, Update { .. });
    let (current, direct, complete, projection, force) = match request {
        Sync {
            identities,
            complete,
            projection,
            force,
            ..
        } => (
            load_dismissed_identity_set(&tx)?,
            identities,
            complete,
            projection,
            force,
        ),
        Update { added, removed, .. } => {
            if !before.baseline_ready
                || !added.is_disjoint(&removed)
                || !prepare_scope(&tx, &added, &removed)
                    .map_err(|e| e.to_string())?
            {
                invalidate_dismissal_baseline(&tx, false)?;
                let result = state(&tx)?;
                tx.commit().map_err(|e| e.to_string())?;
                return Ok(AgentArtifactIndexDismissalResultWire {
                    needs_full_sync: true,
                    ..result
                });
            }
            let (current, direct) = scoped_identities(&tx, &added, &removed)
                .map_err(|e| e.to_string())?;
            (current, direct, true, None, false)
        }
        State => unreachable!(),
    };
    write_dismissed_difference(&tx, &current, &direct, force)?;
    let snapshot = select_dismissal_reconcile_snapshot(&tx, scoped)?;
    let dismissed = DismissedIndex::from_identities(direct.clone());
    let (report, backfills) =
        reconcile_snapshot(index_path, false, snapshot, &dismissed);
    insert_dismissed_identities(&tx, backfills.keys())?;
    store_backfills(&tx, scoped, &backfills).map_err(|e| e.to_string())?;
    let changed = current.len() != direct.len() + backfills.len()
        || !direct.is_subset(&current)
        || backfills.keys().any(|key| !current.contains(key));

    publish(&tx, changed, complete, projection.as_deref())?;
    let result = state(&tx)?;
    tx.commit().map_err(|e| e.to_string())?;
    Ok(AgentArtifactIndexDismissalResultWire {
        changed,
        reconcile: Some(report),
        ..result
    })
}

fn store_backfills(
    conn: &Connection,
    scoped: bool,
    backfills: &Backfills,
) -> rusqlite::Result<()> {
    conn.execute(if scoped {
        "DELETE FROM dismissed_agent_backfills WHERE raw_suffix IN (SELECT suffix FROM dismissal_scope)"
    } else {
        "DELETE FROM dismissed_agent_backfills"
    }, [])?;
    let mut stmt = conn.prepare(
        "INSERT INTO dismissed_agent_backfills (agent_type, cl_name, raw_suffix, source_suffix)
         VALUES (?1, ?2, ?3, ?4)",
    )?;
    for (id, source) in backfills {
        stmt.execute(params![
            id.agent_type,
            id.cl_name,
            id.raw_suffix,
            source
        ])?;
    }
    Ok(())
}

pub(super) fn invalidate_dismissal_baseline(
    conn: &Connection,
    changed: bool,
) -> Result<(), String> {
    publish(conn, changed, false, None)
}

fn publish(
    conn: &Connection,
    changed: bool,
    complete: bool,
    projection: Option<&str>,
) -> Result<(), String> {
    if changed {
        record_dismissal_change(conn, next_change_seq(conn)?)?;
    }
    conn.execute(
        "DELETE FROM meta WHERE key IN ('dismissed_projection', 'dismissal_baseline')",
        [],
    ).map_err(|e| e.to_string())?;
    conn.execute(
        "INSERT OR REPLACE INTO meta(key, value) VALUES ('dismissal_generation', lower(hex(randomblob(16))))",
        [],
    ).map_err(|e| e.to_string())?;
    if complete {
        conn.execute(
            "INSERT INTO meta(key, value) VALUES ('dismissal_baseline', '1')",
            [],
        )
        .map_err(|e| e.to_string())?;
    }
    if let Some(proof) = projection {
        conn.execute(
            "INSERT INTO meta(key, value) VALUES ('dismissed_projection', ?1)",
            [proof],
        )
        .map_err(|e| e.to_string())?;
    }
    Ok(())
}
