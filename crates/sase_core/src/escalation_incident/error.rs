//! Errors for illegal, replayed, or incomplete incident transitions.

use thiserror::Error;

/// Failure to apply an incident transition or build an episode key.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EscalationIncidentError {
    #[error("unsupported escalation incident wire schema_version {0}")]
    UnsupportedSchema(u32),
    #[error("escalation incident missing {0}")]
    MissingField(&'static str),
    #[error("illegal escalation incident transition: {state} + {event}")]
    IllegalTransition { state: String, event: String },
    #[error("second writer for escalation incident {incident_id} ({field})")]
    SecondWriter { incident_id: String, field: String },
    #[error("escalation incident {field} mismatch")]
    IdentityMismatch { field: String },
    #[error("invalid escalation episode key: {0}")]
    InvalidEpisodeKey(&'static str),
}
