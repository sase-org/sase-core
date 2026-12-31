//! Find the connected portion of the index needed by a dismissal update.
//! Suffix visibility is global, while a session name is local to its
//! project/workflow. Actual ancestry is decided by the full reconciler.

use crate::agent_cleanup::AgentCleanupIdentityWire;
use rusqlite::{params, Connection};
use std::collections::BTreeSet;

// Unusually wide components go through full verification. Never reconcile
// a truncated lineage or interpret one as proof that a member is visible.
const MAX_SCOPE: usize = 4096;

/// Build a connection-local set of suffixes for all subsequent reads.
/// The recursive UNION visits each suffix and each session only once.
/// Follow both ends of each timestamp edge, including dangling references
/// and a previous backfill's witness when the root has since disappeared.
pub(super) fn prepare_scope(
    conn: &Connection,
    added: &BTreeSet<AgentCleanupIdentityWire>,
    removed: &BTreeSet<AgentCleanupIdentityWire>,
) -> rusqlite::Result<bool> {
    conn.execute_batch(
        "CREATE TEMP TABLE dismissal_scope(suffix TEXT PRIMARY KEY) WITHOUT ROWID",
    )?;
    let seeds: BTreeSet<_> = added
        .iter()
        .chain(removed)
        .filter_map(|identity| identity.raw_suffix.as_deref())
        .collect();
    if seeds.len() > MAX_SCOPE {
        return Ok(false);
    }
    let count = conn.execute(
        r#"
        WITH RECURSIVE related(suffix, session, project, workflow) AS (
            SELECT value, NULL, NULL, NULL FROM json_each(?1)
            UNION
            SELECT b.raw_suffix, NULL, NULL, NULL
            FROM related r JOIN dismissed_agent_backfills b ON b.source_suffix = r.suffix
            UNION
            SELECT a.timestamp, NULL, NULL, NULL
            FROM related r JOIN agent_artifacts a
              ON a.parent_timestamp = r.suffix OR a.retry_of_timestamp = r.suffix
              OR a.retried_as_timestamp = r.suffix OR a.retry_chain_root_timestamp = r.suffix
            UNION
            SELECT a.parent_timestamp, NULL, NULL, NULL
            FROM related r JOIN agent_artifacts a ON a.timestamp = r.suffix
            WHERE a.parent_timestamp IS NOT NULL
            UNION
            SELECT a.retry_of_timestamp, NULL, NULL, NULL
            FROM related r JOIN agent_artifacts a ON a.timestamp = r.suffix
            WHERE a.retry_of_timestamp IS NOT NULL
            UNION
            SELECT a.retried_as_timestamp, NULL, NULL, NULL
            FROM related r JOIN agent_artifacts a ON a.timestamp = r.suffix
            WHERE a.retried_as_timestamp IS NOT NULL
            UNION
            SELECT a.retry_chain_root_timestamp, NULL, NULL, NULL
            FROM related r JOIN agent_artifacts a ON a.timestamp = r.suffix
            WHERE a.retry_chain_root_timestamp IS NOT NULL
            UNION
            SELECT NULL, a.agent_session, a.project_name, a.workflow_dir_name
            FROM related r JOIN agent_artifacts a ON a.timestamp = r.suffix
            WHERE a.agent_session <> ''
            UNION
            SELECT a.timestamp, NULL, NULL, NULL
            FROM related r JOIN agent_artifacts a
              ON a.agent_session = r.session AND a.project_name = r.project
              AND a.workflow_dir_name = r.workflow
        )
        INSERT INTO dismissal_scope SELECT suffix FROM related
        WHERE suffix IS NOT NULL LIMIT ?2
        "#,
        params![serde_json::json!(seeds).to_string(), MAX_SCOPE + 1],
    )?;
    Ok(count <= MAX_SCOPE)
}

/// Reconstruct direct evidence only for affected identities. Backfilled
/// rows must never themselves become evidence for another backfill.
pub(super) fn scoped_identities(
    conn: &Connection,
    added: &BTreeSet<AgentCleanupIdentityWire>,
    removed: &BTreeSet<AgentCleanupIdentityWire>,
) -> rusqlite::Result<(
    BTreeSet<AgentCleanupIdentityWire>,
    BTreeSet<AgentCleanupIdentityWire>,
)> {
    let mut current = BTreeSet::new();
    let mut direct = BTreeSet::new();
    let mut stmt = conn.prepare(
        "SELECT d.agent_type, d.cl_name, d.raw_suffix, b.source_suffix
         FROM dismissal_scope s CROSS JOIN dismissed_agents d ON d.raw_suffix = s.suffix
         LEFT JOIN dismissed_agent_backfills b USING (raw_suffix, agent_type, cl_name)",
    )?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let identity = AgentCleanupIdentityWire {
            agent_type: row.get(0)?,
            cl_name: row.get(1)?,
            raw_suffix: row.get(2)?,
        };
        if row.get::<_, Option<String>>(3)?.is_none()
            && !removed.contains(&identity)
        {
            direct.insert(identity.clone());
        }
        current.insert(identity);
    }

    // NULL has no lineage and is not unique in SQLite's composite key.
    // Check exact membership before inserting, even on a repeated batch.
    let mut lookup = conn.prepare(
        "SELECT 1 FROM dismissed_agents WHERE agent_type = ?1 AND cl_name = ?2
         AND raw_suffix IS NULL",
    )?;
    for identity in added
        .iter()
        .chain(removed)
        .filter(|id| id.raw_suffix.is_none())
    {
        if lookup.exists(params![identity.agent_type, identity.cl_name])? {
            current.insert(identity.clone());
        }
    }
    direct.extend(added.iter().cloned());
    Ok((current, direct))
}
