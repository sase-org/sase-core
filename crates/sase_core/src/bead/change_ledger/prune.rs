//! Removal of ledger files that nothing has touched for a while.

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::fs;
use std::path::Path;
use std::time::Duration;

use super::super::wire::BeadError;
use super::paths::{prune_marker_path, sessions_dir, signals_dir};
use super::store::{age, is_ledger_file, read_dir_paths, with_ledger_lock};
use super::wire::{BeadChangeLedgerPruneWire, CHANGE_LEDGER_RETENTION_DAYS};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Name prefix `tempfile` gives a staged write. IDs cannot start with a dot,
/// so no ledger file has it.
const TEMPORARY_PREFIX: &str = ".tmp";

/// Remove signals and session records untouched for
/// [`CHANGE_LEDGER_RETENTION_DAYS`].
///
/// A bead's signal stays as long as any session still has a record for it.
/// Every ledger write also prunes once a day, so callers rarely need this.
pub fn prune_change_ledger(
    root: &Path,
) -> Result<BeadChangeLedgerPruneWire, BeadError> {
    if !root.exists() {
        return Ok(BeadChangeLedgerPruneWire::default());
    }
    with_ledger_lock(root, "prune bead change ledger", || prune_locked(root))
}

/// Prune when a day has passed since the last one. Requires the ledger lock.
///
/// The write that triggered this has already succeeded, so a failed prune is
/// left for the next day.
pub(super) fn prune_if_due(root: &Path) {
    let recent = age(&prune_marker_path(root)).is_some_and(|age| age < DAY);
    if !recent {
        let _ = prune_locked(root);
    }
}

fn prune_locked(root: &Path) -> Result<BeadChangeLedgerPruneWire, BeadError> {
    fs::write(prune_marker_path(root), b"")?;
    let mut outcome = BeadChangeLedgerPruneWire::default();
    let mut beads_with_records = BTreeSet::new();
    for dir in read_dir_paths(&sessions_dir(root))? {
        if !dir.is_dir() {
            continue;
        }
        let mut has_records = false;
        for path in read_dir_paths(&dir)? {
            if is_ledger_file(&path) {
                if is_stale(&path) && fs::remove_file(&path).is_ok() {
                    outcome.removed_records += 1;
                } else {
                    has_records = true;
                }
            } else if remove_temporary(&path) {
                outcome.removed_temporaries += 1;
            }
        }
        if has_records {
            beads_with_records.extend(dir.file_name().map(OsStr::to_owned));
        } else {
            // Fails harmlessly when something else is still in there.
            let _ = fs::remove_dir(&dir);
        }
    }
    for path in read_dir_paths(&signals_dir(root))? {
        if is_ledger_file(&path) {
            let in_use = path
                .file_stem()
                .is_some_and(|bead| beads_with_records.contains(bead));
            if !in_use && is_stale(&path) && fs::remove_file(&path).is_ok() {
                outcome.removed_signals += 1;
            }
        } else if remove_temporary(&path) {
            outcome.removed_temporaries += 1;
        }
    }
    Ok(outcome)
}

fn is_stale(path: &Path) -> bool {
    let retention = DAY * CHANGE_LEDGER_RETENTION_DAYS as u32;
    age(path).is_some_and(|age| age > retention)
}

/// Remove a half-written file. Writers stage under the ledger lock, which the
/// caller holds, so any such file belongs to a writer that died.
fn remove_temporary(path: &Path) -> bool {
    path.file_name()
        .and_then(OsStr::to_str)
        .is_some_and(|name| name.starts_with(TEMPORARY_PREFIX))
        && fs::remove_file(path).is_ok()
}
