//! Pure bead takeover rule over bead state and stranded-work verdicts.
//!
//! Turns a bead's status, assignee, completion-failure record, stranded-work
//! verdict, claiming identity, and current timestamp into `takeover`,
//! `ordinary_claim`, or `refuse` with a stable reason code. Performs no I/O.

mod evaluate;
#[cfg(test)]
mod tests;
mod wire;

pub use evaluate::evaluate_bead_takeover;
pub use wire::{
    BeadTakeoverActionWire, BeadTakeoverDecisionWire, BeadTakeoverError,
    BeadTakeoverInputWire, BeadTakeoverReasonWire,
    BEAD_TAKEOVER_WIRE_SCHEMA_VERSION, DEFAULT_TAKEOVER_SETTLE_GRACE_SECONDS,
};
