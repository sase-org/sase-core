//! Marker observations and the write lock they are stored under.
//!
//! A row is trusted later because its stored signatures still match the
//! disk, so those signatures must describe the files the record was read
//! from. [`observe_artifact_dir`] takes them, and the clock, before the scan.
//! [`store_observed`] compares them with the disk again once the write lock
//! is held, so a slow scan cannot overwrite a runner's newer row with an old
//! record that looks fresh.

use super::maintenance::upsert_record;
use super::record_summary::MarkerSignatures;
use crate::agent_scan::scanner::{
    resolve_scannable_artifact_dir, scan_agent_artifact_dir_observed,
};
use crate::agent_scan::wire::{
    AgentArtifactRecordWire, AgentArtifactScanOptionsWire,
};
use chrono::{TimeDelta, Utc};
use rusqlite::{Connection, Transaction, TransactionBehavior};
use std::path::{Path, PathBuf};

/// Slack for file timestamps, which come from a coarser clock than ours and
/// can read a few milliseconds early.
const CLOCK_SLACK_MS: i64 = 50;

/// What the disk looked like just before a directory was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ObservationStamp {
    pub(super) signatures: MarkerSignatures,
    /// Stored as `indexed_at`, in SQLite's `CURRENT_TIMESTAMP` format.
    pub(super) observed_at: String,
}

impl ObservationStamp {
    pub(super) fn take(artifact_dir: &Path) -> Self {
        let now = Utc::now() - TimeDelta::milliseconds(CLOCK_SLACK_MS);
        Self {
            observed_at: now.format("%Y-%m-%d %H:%M:%S").to_string(),
            signatures: MarkerSignatures::from_artifact_dir(
                &artifact_dir.to_string_lossy(),
            ),
        }
    }
}

/// One scanned record with the stamp taken before it was read.
#[derive(Debug, Clone)]
pub(super) struct ObservedRecord {
    pub(super) projects_root: PathBuf,
    pub(super) record: AgentArtifactRecordWire,
    pub(super) stamp: ObservationStamp,
}

/// Scan options for a record that will be stored in the shared row.
///
/// The row's signatures cover every marker file. A caller that omits some
/// markers from its own result must not store a row that claims they were
/// read, so those markers are always read here. See
/// [`narrow_record_for_caller`] for the other direction.
pub(super) fn shared_row_scan_options(
    options: &AgentArtifactScanOptionsWire,
) -> AgentArtifactScanOptionsWire {
    AgentArtifactScanOptionsWire {
        include_waiting: true,
        include_done_markers: true,
        include_workflow_state: true,
        include_prompt_step_markers: true,
        capacity_only: false,
        ..options.clone()
    }
}

/// Drop the markers the caller asked not to receive.
pub(super) fn narrow_record_for_caller(
    record: &mut AgentArtifactRecordWire,
    options: &AgentArtifactScanOptionsWire,
) {
    if !options.include_waiting {
        record.waiting = None;
    }
    if !options.include_done_markers {
        record.done = None;
    }
    if !options.include_workflow_state {
        record.workflow_state = None;
    }
    if !options.include_prompt_step_markers {
        record.prompt_steps.clear();
    }
}

/// Stamp, then scan, one artifact directory for the shared index row.
pub(super) fn observe_artifact_dir(
    projects_root: &Path,
    artifact_dir: &Path,
    options: &AgentArtifactScanOptionsWire,
) -> Option<ObservedRecord> {
    let (record, stamp) = scan_agent_artifact_dir_observed(
        projects_root,
        artifact_dir,
        &shared_row_scan_options(options),
        ObservationStamp::take,
    )?;
    run_after_observe_hook(Path::new(&record.artifact_dir));
    Some(ObservedRecord {
        projects_root: projects_root.to_path_buf(),
        record,
        stamp,
    })
}

/// Store an observation. The caller holds the write lock.
///
/// When the markers moved since the observation, the directory is observed
/// once more and `observed` is replaced, so callers can return what was
/// stored. A change during that second scan leaves a row whose signatures no
/// longer match the disk, which the next revalidation repairs. Returns
/// `false`, writing nothing, when the directory is gone.
pub(super) fn store_observed(
    conn: &Connection,
    observed: &mut ObservedRecord,
    options: &AgentArtifactScanOptionsWire,
) -> Result<bool, String> {
    let artifact_dir = PathBuf::from(&observed.record.artifact_dir);
    if !artifact_dir.is_dir() {
        return Ok(false);
    }
    let current =
        MarkerSignatures::from_artifact_dir(&observed.record.artifact_dir);
    if current != observed.stamp.signatures {
        let Some(fresh) = observe_artifact_dir(
            &observed.projects_root,
            &artifact_dir,
            options,
        ) else {
            return Ok(false);
        };
        *observed = fresh;
    }
    upsert_record(conn, observed)?;
    Ok(true)
}

/// Rows whose directory is still missing, checked under the write lock.
///
/// A walk can miss a directory created after it passed. Its runner may have
/// stored a row since, and deleting that row would hide the run.
pub(super) fn still_missing_dirs(
    rows: impl IntoIterator<Item = (PathBuf, String)>,
    options: &AgentArtifactScanOptionsWire,
) -> Vec<String> {
    rows.into_iter()
        .filter(|(projects_root, artifact_dir)| {
            let path = Path::new(artifact_dir);
            resolve_scannable_artifact_dir(projects_root, path, options)
                .is_none_or(|resolved| resolved != path)
        })
        .map(|(_, artifact_dir)| artifact_dir)
        .collect()
}

/// Begin an index write that must happen.
///
/// The write lock is taken up front, so the connection's busy timeout
/// applies. A deferred transaction that reads first is refused at once when
/// another writer commits in between.
pub(super) fn begin_index_write(
    conn: &Connection,
) -> Result<Transaction<'_>, String> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate)
        .map_err(|error| error.to_string())
}

/// Repairs a query read from disk but could not store.
///
/// Repairs are best-effort: when another writer keeps the lock past the busy
/// timeout, the query still answers from what it just read.
#[derive(Debug, Default)]
pub(super) struct UnwrittenRepairs {
    pub(super) records: Vec<ObservedRecord>,
    lock_unavailable: bool,
}

impl UnwrittenRepairs {
    /// Begin a repair-only batch, or return `None` when the lock is busy.
    /// After one refusal the rest of the query does not wait again.
    pub(super) fn begin_repair_write<'conn>(
        &mut self,
        conn: &'conn Connection,
    ) -> Result<Option<Transaction<'conn>>, String> {
        if self.lock_unavailable {
            return Ok(None);
        }
        match Transaction::new_unchecked(conn, TransactionBehavior::Immediate) {
            Ok(tx) => Ok(Some(tx)),
            Err(error)
                if matches!(
                    error.sqlite_error_code(),
                    Some(
                        rusqlite::ErrorCode::DatabaseBusy
                            | rusqlite::ErrorCode::DatabaseLocked
                    )
                ) =>
            {
                self.lock_unavailable = true;
                Ok(None)
            }
            Err(error) => Err(error.to_string()),
        }
    }

    /// Whether every repair so far reached the index.
    pub(super) fn is_complete(&self) -> bool {
        !self.lock_unavailable && self.records.is_empty()
    }
}

#[cfg(test)]
type ObserveHook = Box<dyn FnMut(&Path)>;

#[cfg(test)]
thread_local! {
    static AFTER_OBSERVE: std::cell::RefCell<Option<ObserveHook>> =
        const { std::cell::RefCell::new(None) };
}

/// Run `hook` after each scan of `body`, before its result is stored.
#[cfg(test)]
pub(super) fn with_after_observe_hook<T>(
    hook: impl FnMut(&Path) + 'static,
    body: impl FnOnce() -> T,
) -> T {
    AFTER_OBSERVE.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    let result = body();
    AFTER_OBSERVE.with(|slot| *slot.borrow_mut() = None);
    result
}

pub(super) fn run_after_observe_hook(artifact_dir: &Path) {
    let _ = artifact_dir;
    #[cfg(test)]
    {
        // Taken out while it runs, so a hook may itself write the index.
        let hook = AFTER_OBSERVE.with(|slot| slot.borrow_mut().take());
        if let Some(mut hook) = hook {
            hook(artifact_dir);
            AFTER_OBSERVE.with(|slot| {
                slot.borrow_mut().get_or_insert(hook);
            });
        }
    }
}
