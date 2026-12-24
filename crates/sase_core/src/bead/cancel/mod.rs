//! Which agents a person's cancel of a bead stops.
//!
//! [`facts`] reads how a bead and its ancestors were closed, and [`rule`]
//! compares that with how each agent was launched. The canceled bead is the
//! only stop order: nothing here writes, signals or reads a clock, so any
//! later pass over the same facts gives the same answer.

mod facts;
mod rule;
mod wire;

pub use facts::{bead_cancel_facts, bead_launch_close_events};
pub use rule::bead_cancel_verdicts;
pub use wire::{
    BeadCancelAgentWire, BeadCancelBeadWire, BeadCancelCloseWire,
    BeadCancelLeaveReasonWire, BeadCancelRequestWire,
    BeadCancelVerdictKindWire, BeadCancelVerdictWire,
    BEAD_CANCEL_WIRE_SCHEMA_VERSION,
};

#[cfg(test)]
mod tests;
