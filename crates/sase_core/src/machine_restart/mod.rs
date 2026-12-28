//! What happens to each agent before and after this machine restarts.
//!
//! [`before`] says what a planned restart will do to each agent, [`after`]
//! says what to do with each agent once the machine is back, and [`record`]
//! with [`boot`] and [`transition`] keep the durable account of one restart.
//! [`claims`] and [`epic`] say what everybody else has to leave alone.
//!
//! Nothing here reads a file, a clock or a process. The host collects
//! [`facts`], asks, and carries out the answer. A fact it could not read
//! never starts an agent: that agent is listed for the user instead.

mod after;
mod before;
mod boot;
mod claims;
mod epic;
mod error;
mod facts;
mod hold;
mod next;
mod reason;
mod record;
mod transition;

#[cfg(test)]
mod tests;

pub use after::{
    machine_restart_after, RestartAfterRequestWire, RestartAfterVerdictWire,
    RestartAfterWire, RestartHowWire,
};
pub use before::{
    machine_restart_before, RestartBeforeRequestWire, RestartBeforeVerdictWire,
    RestartBeforeWire,
};
pub use boot::{
    machine_restart_boot, RestartBootOutcomeWire, RestartBootRequestWire,
    RestartBootWire, REPEATED_RESTART_SECONDS,
};
pub use claims::{
    machine_restart_claims, RestartClaimFactsWire, RestartClaimOwnerWire,
    RestartClaimsRequestWire,
};
pub use epic::{
    machine_restart_epic_hold, RestartEpicHoldWire, RestartEpicWaiter,
    RestartHistoryWire,
};
pub use error::MachineRestartError;
pub use facts::{
    RestartAgentFactsWire, RestartFactWire, RestartLivenessWire,
    RestartPauseWire, RestartWorkWire,
};
pub use hold::{
    machine_restart_hold, RestartConsentWire, RestartHoldDecisionWire,
    RestartHoldReasonWire, RestartHoldRequestWire, RestartHoldWire,
};
pub use next::{
    machine_restart_next, RestartCandidateWire, RestartLiveTurnWire,
    RestartNextRequestWire, RestartNextWire,
};
pub use reason::RestartReasonWire;
pub use record::{
    machine_restart_begin, machine_restart_is_active,
    machine_restart_outstanding, RestartAgentRecordWire, RestartAgentStateWire,
    RestartBeginRequestWire, RestartKindWire, RestartRecordWire,
    RestartStateWire, MACHINE_RESTART_WIRE_SCHEMA_VERSION,
};
pub use transition::{machine_restart_advance, RestartEventWire};
