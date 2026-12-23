//! Locked writes and lock-free reads of the ledger files.

use std::fs::{self, OpenOptions};
use std::io::ErrorKind;
use std::path::Path;
use std::time::{Duration, SystemTime};

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::fs_sig::write_json_atomic;
use crate::store_lock::{
    acquire_store_lock, holder_path_for, timeout_from_env, LockMode,
    StoreLockError,
};

use super::super::wire::BeadError;
use super::merge::{empty_record, empty_signal, merge_record, merge_signal};
use super::paths::{
    bead_sessions_dir, decode_component, lock_path, record_path, sessions_dir,
    signal_path, FILE_SUFFIX,
};
use super::prune::prune_if_due;
use super::wire::{
    BeadChangeSignalEventWire, BeadChangeSignalOutcomeWire,
    BeadChangeSignalWire, BeadSessionRecordOutcomeWire,
    BeadSessionRecordUpdateWire, BeadSessionRecordWire,
    CHANGE_LEDGER_WIRE_SCHEMA_VERSION,
};

pub(super) const LOCK_TIMEOUT_ENV: &str =
    "SASE_BEAD_CHANGE_LEDGER_LOCK_TIMEOUT";
const LOCK_TIMEOUT_DEFAULT: Duration = Duration::from_secs(2);

/// An update that changes nothing refreshes a file's mtime at most this often.
const TOUCH_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

/// Add must-read events to a bead's signal.
pub fn publish_change_signal(
    root: &Path,
    bead_id: &str,
    events: &[BeadChangeSignalEventWire],
) -> Result<BeadChangeSignalOutcomeWire, BeadError> {
    let path = signal_path(root, bead_id)?;
    with_ledger_lock(root, "publish bead change signal", || {
        let before = load_signal(&path, bead_id)?;
        let empty = empty_signal(bead_id);
        let signal = merge_signal(before.as_ref().unwrap_or(&empty), events)?;
        let changed = save(&path, before.as_ref(), &empty, &signal)?;
        prune_if_due(root);
        Ok(BeadChangeSignalOutcomeWire { changed, signal })
    })
}

/// Apply one update to a session's record of a bead, creating it if needed.
pub fn update_session_record(
    root: &Path,
    update: &BeadSessionRecordUpdateWire,
) -> Result<BeadSessionRecordOutcomeWire, BeadError> {
    let (session_id, bead_id) = (&update.session_id, &update.bead_id);
    let path = record_path(root, session_id, bead_id)?;
    with_ledger_lock(root, "update bead session record", || {
        let before = load_record(&path, session_id, bead_id)?;
        let empty = empty_record(session_id, bead_id);
        let record = merge_record(before.as_ref().unwrap_or(&empty), update)?;
        let changed = save(&path, before.as_ref(), &empty, &record)?;
        prune_if_due(root);
        Ok(BeadSessionRecordOutcomeWire { changed, record })
    })
}

/// Read a bead's signal. `None` when it is missing or damaged.
pub fn read_change_signal(
    root: &Path,
    bead_id: &str,
) -> Result<Option<BeadChangeSignalWire>, BeadError> {
    load_signal(&signal_path(root, bead_id)?, bead_id)
}

/// Read a session's record of a bead. `None` when it is missing or damaged.
pub fn read_session_record(
    root: &Path,
    session_id: &str,
    bead_id: &str,
) -> Result<Option<BeadSessionRecordWire>, BeadError> {
    load_record(
        &record_path(root, session_id, bead_id)?,
        session_id,
        bead_id,
    )
}

/// Read every session's record of one bead, sorted by session ID.
pub fn list_session_records(
    root: &Path,
    bead_id: &str,
) -> Result<Vec<BeadSessionRecordWire>, BeadError> {
    let mut records = Vec::new();
    for path in read_dir_paths(&bead_sessions_dir(root, bead_id)?)? {
        let Some(session_id) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(FILE_SUFFIX))
            .and_then(decode_component)
        else {
            continue;
        };
        records.extend(load_record(&path, &session_id, bead_id)?);
    }
    records.sort_by(|a, b| a.session_id.cmp(&b.session_id));
    Ok(records)
}

/// List the beads that at least one session has a record for.
///
/// Looks only at file names, so it stays cheap with many records.
pub fn tracked_bead_ids(root: &Path) -> Result<Vec<String>, BeadError> {
    let mut bead_ids = Vec::new();
    for dir in read_dir_paths(&sessions_dir(root))? {
        let Some(bead_id) = dir
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(decode_component)
        else {
            continue;
        };
        if dir.is_dir()
            && read_dir_paths(&dir)?
                .iter()
                .any(|path| is_ledger_file(path))
        {
            bead_ids.push(bead_id);
        }
    }
    bead_ids.sort();
    Ok(bead_ids)
}

/// Run `body` with the ledger lock held.
///
/// One lock covers the whole ledger: writes are short, and it lets a prune
/// delete files without racing a writer.
pub(super) fn with_ledger_lock<T>(
    root: &Path,
    operation: &str,
    body: impl FnOnce() -> Result<T, BeadError>,
) -> Result<T, BeadError> {
    fs::create_dir_all(root)?;
    let lock_path = lock_path(root);
    let _lock = acquire_store_lock(
        &lock_path,
        &holder_path_for(&lock_path),
        LockMode::Exclusive,
        timeout_from_env(LOCK_TIMEOUT_ENV, LOCK_TIMEOUT_DEFAULT),
        operation,
    )
    .map_err(|error| match error {
        StoreLockError::Timeout { .. } => {
            BeadError::conflict(error.to_string())
        }
        StoreLockError::Open { .. } | StoreLockError::Acquire { .. } => {
            BeadError::io(error.to_string())
        }
    })?;
    body()
}

pub(super) fn is_ledger_file(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.ends_with(FILE_SUFFIX))
}

/// List a directory's entries. A missing directory is empty.
pub(super) fn read_dir_paths(
    dir: &Path,
) -> Result<Vec<std::path::PathBuf>, BeadError> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok(Vec::new())
        }
        Err(error) => return Err(path_error(dir, &error)),
    };
    entries
        .map(|entry| {
            entry
                .map(|entry| entry.path())
                .map_err(|error| path_error(dir, &error))
        })
        .collect()
}

/// How long ago `path` was last modified. `None` when that is unknown or in
/// the future.
pub(super) fn age(path: &Path) -> Option<Duration> {
    let modified = fs::symlink_metadata(path).ok()?.modified().ok()?;
    SystemTime::now().duration_since(modified).ok()
}

fn load_signal(
    path: &Path,
    bead_id: &str,
) -> Result<Option<BeadChangeSignalWire>, BeadError> {
    Ok(load(path)?.filter(|signal: &BeadChangeSignalWire| {
        signal.schema_version == CHANGE_LEDGER_WIRE_SCHEMA_VERSION
            && signal.bead_id == bead_id
    }))
}

fn load_record(
    path: &Path,
    session_id: &str,
    bead_id: &str,
) -> Result<Option<BeadSessionRecordWire>, BeadError> {
    Ok(load(path)?.filter(|record: &BeadSessionRecordWire| {
        record.schema_version == CHANGE_LEDGER_WIRE_SCHEMA_VERSION
            && record.session_id == session_id
            && record.bead_id == bead_id
    }))
}

/// Parse a file. Missing and damaged files are `None`; a file that cannot be
/// read at all is an error, so the caller can log it.
fn load<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, BeadError> {
    match fs::read(path) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes).ok()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(path_error(path, &error)),
    }
}

/// Replace `path` when `after` differs from what it holds.
fn save<T: PartialEq + Serialize>(
    path: &Path,
    before: Option<&T>,
    empty: &T,
    after: &T,
) -> Result<bool, BeadError> {
    if before.unwrap_or(empty) == after {
        if before.is_some() {
            touch(path);
        }
        return Ok(false);
    }
    let value = serde_json::to_value(after)?;
    write_json_atomic(path, &value)
        .map_err(|error| path_error(path, &error))?;
    Ok(true)
}

/// Keep a file that is still in use from looking abandoned to a prune.
fn touch(path: &Path) {
    if age(path).is_some_and(|age| age > TOUCH_INTERVAL) {
        let _ = OpenOptions::new()
            .write(true)
            .open(path)
            .and_then(|file| file.set_modified(SystemTime::now()));
    }
}

fn path_error(path: &Path, error: &std::io::Error) -> BeadError {
    BeadError::io(format!("{}: {error}", path.display()))
}
