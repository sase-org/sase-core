//! Disposable cache. Read a single SQLite snapshot, release the read lock,
//! then validate/decode in the same workers that parse misses. Only dirty
//! rows go back to SQLite, after all the source I/O has finished.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{params, Connection, ErrorCode};
use sha2::{Digest, Sha256};

use super::wire::{
    AgentNameSourceStateWire as State, AgentNameSourceVersionWire as Version,
    AgentNameSourceWire as Source, AgentNameSourcesRequestWire as Request,
};

const FORMAT: u32 = 1;
const TABLE: &str = "CREATE TABLE sources (
    path TEXT PRIMARY KEY, profile BLOB NOT NULL,
    payload BLOB NOT NULL, checksum BLOB NOT NULL
) WITHOUT ROWID";

pub(super) fn profile(request: &Request) -> [u8; 32] {
    Sha256::digest(serde_json::to_vec(&(FORMAT, &request.fields)).unwrap())
        .into()
}

// Fold the expected version into the checksum instead of trusting a
// second set of metadata from SQLite. A moved row, a different projection,
// or a changed source invalidates even a perfectly decodable payload.
fn checksum(
    profile: &[u8; 32],
    path: &Path,
    version: Version,
    payload: &[u8],
) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(profile);
    let path = path.as_os_str().as_encoded_bytes();
    hash.update((path.len() as u64).to_le_bytes());
    hash.update(path);
    serde_json::to_writer(&mut hash, &version).unwrap();
    hash.update(payload);
    hash.finalize().into()
}

struct Row {
    payload: Vec<u8>,
    checksum: Vec<u8>,
}

#[derive(Default)]
pub(super) struct Snapshot {
    rows: HashMap<PathBuf, Row>,
    profile: [u8; 32],
}

impl Snapshot {
    pub(super) fn get(&self, path: &Path, version: Version) -> Option<State> {
        let row = self.rows.get(path)?;
        if checksum(&self.profile, path, version, &row.payload)
            != row.checksum.as_slice()
        {
            return None;
        }
        match serde_json::from_slice(&row.payload).ok()? {
            state @ (State::Object { .. } | State::NonObject) => Some(state),
            _ => None,
        }
    }
}

pub(super) fn load(request: &Request) -> (Option<Connection>, Snapshot) {
    let path = request.sase_home.join("agent_name_sources.sqlite");
    let before = fs::symlink_metadata(&path).ok();
    if before
        .as_ref()
        .is_some_and(|m| !m.is_file() || m.permissions().readonly())
    {
        return (None, Snapshot::default());
    }
    let profile = profile(request);
    let loaded = read_snapshot(&path, profile).or_else(|err| {
        // Busy or inaccessible databases must never be unlinked. If someone
        // already replaced a broken file, leave their replacement alone.
        if matches!(
            err.sqlite_error_code(),
            Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase)
        ) && before.is_some()
            && fs::symlink_metadata(&path)
                .ok()
                .as_ref()
                .map(Version::from_metadata)
                == before.as_ref().map(Version::from_metadata)
            && fs::remove_file(&path).is_ok()
        {
            read_snapshot(&path, profile)
        } else {
            Err(err)
        }
    });
    match loaded {
        Ok((conn, snapshot)) => (Some(conn), snapshot),
        Err(_) => (None, Snapshot::default()),
    }
}

fn read_snapshot(
    path: &Path,
    profile: [u8; 32],
) -> rusqlite::Result<(Connection, Snapshot)> {
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_millis(25))?;
    let schema: Option<String> = conn.query_row(
        "SELECT (SELECT sql FROM sqlite_master WHERE name='sources')",
        [],
        |row| row.get(0),
    )?;
    if schema.as_deref() != Some(TABLE) {
        let txn = conn.transaction()?;
        txn.execute("DROP TABLE IF EXISTS sources", [])?;
        txn.execute(TABLE, [])?;
        txn.commit()?;
    }
    let mut rows = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT path, CASE WHEN profile=?1 THEN payload END, checksum FROM sources",
        )?;
        let mut cursor = stmt.query([&profile])?;
        while let Some(row) = cursor.next()? {
            // Ignore damaged individual values. A valid path can be repaired
            // by the upsert even if the payload has the wrong SQLite type.
            let Ok(path) = row.get::<_, String>(0) else {
                continue;
            };
            rows.insert(
                PathBuf::from(path),
                Row {
                    payload: row.get(1).unwrap_or_default(),
                    checksum: row.get(2).unwrap_or_default(),
                },
            );
        }
    }
    Ok((conn, Snapshot { rows, profile }))
}

pub(super) fn save(
    conn: &mut Connection,
    snapshot: &Snapshot,
    updates: &[&Source],
    observed: Option<&HashSet<&Path>>,
) -> rusqlite::Result<()> {
    let mut deleted = snapshot
        .rows
        .iter()
        .filter(|(path, _)| {
            observed.is_some_and(|seen| !seen.contains(path.as_path()))
        })
        .peekable();
    if updates.is_empty() && deleted.peek().is_none() {
        return Ok(());
    }
    let txn = conn.transaction()?;
    {
        let mut upsert = txn.prepare(
            "INSERT OR REPLACE INTO sources
            (path, profile, payload, checksum) VALUES (?1, ?2, ?3, ?4)",
        )?;
        for source in updates {
            let payload = serde_json::to_vec(&source.state).unwrap();
            let digest = checksum(
                &snapshot.profile,
                &source.path,
                source.version.unwrap(),
                &payload,
            );
            upsert.execute(params![
                source.path.to_str(),
                snapshot.profile,
                payload,
                digest
            ])?;
        }
        let mut remove =
            txn.prepare("DELETE FROM sources WHERE path=?1 AND checksum=?2")?;
        for (path, row) in deleted {
            remove.execute(params![path.to_str(), row.checksum])?;
        }
    }
    txn.commit()
}
