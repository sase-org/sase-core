//! Bead changes an agent must read before it goes on.
//!
//! [`wire`] holds the request and answer, and [`unread`] replays one bead
//! and decides which events are unread. Notes and text edits count, and so
//! does another writer closing, canceling or reopening the bead. Links,
//! dependencies, claims, +1s, snoozes, returns and the host's own writes
//! never do. An answer names events and fields but never carries their text.

mod unread;
mod wire;

pub use unread::unread_bead_changes;
pub use wire::{
    BeadChangeKindWire, BeadChangeWire, BeadUnreadChangesRequestWire,
    BeadUnreadChangesWire, BEAD_CHANGES_WIRE_SCHEMA_VERSION,
};

#[cfg(test)]
mod tests;
