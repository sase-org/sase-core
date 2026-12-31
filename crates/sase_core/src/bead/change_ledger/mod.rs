//! What changed on a bead, and what each agent session has seen of it.
//!
//! The caller passes the ledger root, normally `~/.sase/bead_changes/`:
//!
//! ```text
//! signals/<bead>.json              the bead's last 50 must-read events
//! sessions/<bead>/<session>.json   what one session has seen of that bead
//! ledger.lock                      held for every write and prune
//! last_prune                       its mtime is the time of the last prune
//! ```
//!
//! Every write takes the lock, merges into what is on disk, and replaces the
//! file atomically, so a reader needs no lock and never sees half a file. The
//! merges do not depend on order: any sequence of the same updates, repeated
//! or not, leaves the same bytes. A file that cannot be parsed, has another
//! schema version, or names another bead or session counts as missing.
//!
//! # Comparing the two files without this crate
//!
//! The reminder and the Claude hook read both files with the Python standard
//! library alone. In a path, each byte of an ID outside `a-z`, `0-9`, `.`, `_`
//! and `-` is written as `%XX`. An event in `signal["events"]` is unread when
//! its `event_id` is in none of `record["baseline"]["event_ids"]`,
//! `record["read"]` and `record["written"]`. A record that is missing or whose
//! `baseline` is null has no starting point yet, so nothing is unread.
//!
//! When `signal["truncated"]` is true, older events were dropped to stay
//! within the limit. An event that arrives late with an old timestamp can then
//! be missing from the signal, and only the bead store has the full answer.
//!
//! The files hold event IDs, kinds, field names, origins, actors and times,
//! never note or field text.

mod merge;
mod paths;
mod prune;
mod store;
#[cfg(test)]
mod tests;
mod wire;

pub use paths::change_ledger_paths;
pub use prune::prune_change_ledger;
pub use store::{
    list_session_records, publish_change_signal, read_change_signal,
    read_session_record, tracked_bead_ids, update_session_record,
};
pub use wire::{
    BeadChangeEventSetWire, BeadChangeLedgerPathsWire,
    BeadChangeLedgerPruneWire, BeadChangeSignalEventWire,
    BeadChangeSignalOutcomeWire, BeadChangeSignalWire,
    BeadSessionRecordOutcomeWire, BeadSessionRecordUpdateWire,
    BeadSessionRecordWire, BeadSessionRoleWire, CHANGE_LEDGER_RETENTION_DAYS,
    CHANGE_LEDGER_WIRE_SCHEMA_VERSION, CHANGE_SIGNAL_EVENT_LIMIT,
};
