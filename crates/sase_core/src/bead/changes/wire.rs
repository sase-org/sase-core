//! Request and answer types for the unread-changes query.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::bead::events::BeadEventOriginWire;
use crate::bead::touch_member_query::BeadTouchMemberQueryWire;

pub const BEAD_CHANGES_WIRE_SCHEMA_VERSION: u32 = 1;

/// Who is asking, and what they have already seen.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadUnreadChangesRequestWire {
    /// Event IDs this session has already seen.
    #[serde(default)]
    pub seen_ids: BTreeSet<String>,
    /// The session's own agent names; their events are never unread.
    #[serde(default)]
    pub session: BeadTouchMemberQueryWire,
    /// Whether another agent's changes must be read too. Required, because
    /// it is the caller's policy and core has no default for it.
    pub other_agents: bool,
}

/// What happened to the bead.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadChangeKindWire {
    NoteAdded,
    NoteEdited,
    NoteRemoved,
    FieldsEdited,
    /// Closed as `done` or `superseded`.
    Closed,
    Canceled,
    Reopened,
}

/// One must-read event. Never holds note or field text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadChangeWire {
    pub event_id: String,
    pub kind: BeadChangeKindWire,
    /// Must-read fields this event changed, named as in `bead_history`. An
    /// event that also closed or reopened the bead keeps that as its kind.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fields: Vec<String>,
    /// The recorded origin, or the one inferred for an older event.
    pub origin: BeadEventOriginWire,
    /// Who made the change. Absent when an older event names only the
    /// bead's creator, which says nothing about who edited it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub actor: Option<String>,
    pub timestamp: String,
}

/// The unread changes on one bead, from a single read of its events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadUnreadChangesWire {
    pub schema_version: u32,
    pub issue_id: String,
    /// Every event on the bead in this snapshot, in replay order.
    ///
    /// Save all of these as seen, not only the unread ones: a merge can
    /// turn an event that changed nothing into one that did. They also
    /// tell the caller whether this clone has a given event yet.
    pub event_ids: Vec<String>,
    /// Unread changes in replay order, which is not always time order.
    pub changes: Vec<BeadChangeWire>,
}
