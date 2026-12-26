//! Refused restart requests and illegal restart-record changes.

use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MachineRestartError {
    #[error(
        "unsupported machine restart schema_version {found} (expected {expected})"
    )]
    UnsupportedSchema { found: u32, expected: u32 },
    #[error("machine restart is missing {0}")]
    MissingField(&'static str),
    #[error("machine restart {0} is not a usable time")]
    InvalidTime(&'static str),
    #[error("restart {restart_id} is already active ({state})")]
    AlreadyActive { restart_id: String, state: String },
    #[error("illegal restart change: {state} + {event}")]
    IllegalRestartChange { state: String, event: String },
    #[error("illegal agent change for {key}: {state} + {event}")]
    IllegalAgentChange {
        key: String,
        state: String,
        event: String,
    },
    #[error(
        "restart cannot take {event} while agents are unsettled: {agents}"
    )]
    AgentsUnsettled { event: String, agents: String },
    #[error("launch {found} of {key} is not the current launch {expected}")]
    LaunchMismatch {
        key: String,
        found: String,
        expected: String,
    },
    #[error("restart record revision overflow")]
    RevisionOverflow,
}
