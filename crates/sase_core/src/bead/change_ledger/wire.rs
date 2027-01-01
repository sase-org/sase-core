//! On-disk and binding records of the bead change ledger.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

/// Schema version of both ledger files.
pub const CHANGE_LEDGER_WIRE_SCHEMA_VERSION: u32 = 1;

/// How many events a bead's signal keeps.
pub const CHANGE_SIGNAL_EVENT_LIMIT: usize = 50;

/// How long an untouched signal or session record is kept.
pub const CHANGE_LEDGER_RETENTION_DAYS: u64 = 30;

/// One must-read bead event, without its text.
///
/// Unknown input keys are dropped rather than stored, so a caller that passes
/// a richer record cannot leak its text into the ledger.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct BeadChangeSignalEventWire {
    pub event_id: String,
    pub kind: String,
    #[serde(default)]
    pub fields: Vec<String>,
    pub origin: String,
    pub actor: String,
    pub timestamp: String,
}

/// The latest must-read events of one bead, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadChangeSignalWire {
    pub schema_version: u32,
    pub bead_id: String,
    /// True once events were dropped to stay within the limit.
    #[serde(default)]
    pub truncated: bool,
    pub events: Vec<BeadChangeSignalEventWire>,
}

/// A set of event IDs and the time it was taken.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadChangeEventSetWire {
    pub at: String,
    pub event_ids: BTreeSet<String>,
}

/// The latest launch decides a session's role, so an owner can become a
/// follower and a follower can take over. At the same time the owner wins,
/// which is why the order of the variants matters.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum BeadSessionRoleWire {
    Follower,
    Owner,
}

/// What one agent session has seen of one bead.
///
/// `shown`, `read` and `written` map each event ID to the first time that
/// happened.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadSessionRecordWire {
    pub schema_version: u32,
    pub session_id: String,
    pub bead_id: String,
    /// A session with no recorded role counts as an owner (legacy records).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<BeadSessionRoleWire>,
    /// When the update that set `role` happened. A role without a time was
    /// recorded before this field existed and counts as the earliest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_at: Option<String>,
    /// The events that already existed when the session started. `None` until
    /// the session is seeded.
    pub baseline: Option<BeadChangeEventSetWire>,
    pub shown: BTreeMap<String, String>,
    pub read: BTreeMap<String, String>,
    pub written: BTreeMap<String, String>,
    /// The events still unread when finishing started. Unread events outside
    /// this set came too late for the session.
    pub cutoff: Option<BeadChangeEventSetWire>,
    /// When the cutoff was last cleared. An older cutoff stays cleared.
    pub cutoff_cleared_at: Option<String>,
}

/// One change to a session record. Every step in it happened at `at`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BeadSessionRecordUpdateWire {
    pub session_id: String,
    pub bead_id: String,
    /// Omit to leave the role alone. The role with the latest `at` wins in any
    /// order, and at the same time owner wins over follower.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<BeadSessionRoleWire>,
    /// RFC 3339 time with an offset.
    pub at: String,
    /// Seeds the starting point. The earliest seed wins, so a later turn can
    /// seed again without hiding a change the session has not read.
    #[serde(default)]
    pub baseline_event_ids: Option<Vec<String>>,
    #[serde(default)]
    pub shown_event_ids: Vec<String>,
    #[serde(default)]
    pub read_event_ids: Vec<String>,
    #[serde(default)]
    pub written_event_ids: Vec<String>,
    /// Saves the finishing cutoff. The latest one wins.
    #[serde(default)]
    pub cutoff_event_ids: Option<Vec<String>>,
    /// Clears the finishing cutoff, for a session that starts working again.
    #[serde(default)]
    pub clear_cutoff: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadChangeSignalOutcomeWire {
    pub changed: bool,
    pub signal: BeadChangeSignalWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadSessionRecordOutcomeWire {
    pub changed: bool,
    pub record: BeadSessionRecordWire,
}

/// Where the two files of one session and bead live.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadChangeLedgerPathsWire {
    pub signal_path: String,
    pub record_path: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadChangeLedgerPruneWire {
    pub removed_signals: usize,
    pub removed_records: usize,
    /// Half-written files left by a writer that died.
    pub removed_temporaries: usize,
}
