//! One log of a standing task's runs, for every surface that shows it.
//!
//! The store says what happened. The host passes in the clock and what only
//! its scheduler knows: the last check, and how the open run is doing.

mod agents;
mod cause;
mod evidence;
mod log;
mod pauses;
mod periods;
mod runs;
mod summary;
mod task;
mod wire;

pub use log::standing_log;
pub use wire::*;

#[cfg(test)]
mod tests;
