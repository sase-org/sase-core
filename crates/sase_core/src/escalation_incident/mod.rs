//! Escalation incident wire, pure state transitions, and stranded-episode
//! eligibility.

mod budget;
mod eligibility;
mod error;
mod transition;
pub mod wire;

#[cfg(test)]
mod tests;

pub use budget::escalation_episode_budget;
pub use eligibility::strand_escalation_eligible;
pub use error::EscalationIncidentError;
pub use transition::{
    apply_escalation_incident_transition, build_escalation_episode_key,
    escalation_trigger_class,
};
pub use wire::{
    escalation_incident_wire_schema_version, EscalationBoundaryPayloadWire,
    EscalationEpisodeBudgetRequestWire, EscalationEpisodeBudgetWire,
    EscalationEpisodeKeyRequestWire, EscalationEpisodeKeyWire,
    EscalationIncidentEventKind, EscalationIncidentEventWire,
    EscalationIncidentOutcome, EscalationIncidentState,
    EscalationIncidentTransitionRequestWire, EscalationIncidentTransitionWire,
    EscalationIncidentWire, EscalationLedgerEntryWire,
    EscalationLedgerViewWire, EscalationTriggerClass,
    StrandEligibilityPolicyWire, StrandEligibilityRequestWire,
    StrandEligibilityResultWire, StrandLastTurnFactsWire,
    ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION, SKIP_AT_OR_ABOVE_FLOOR,
    SKIP_AUTO_RESTART, SKIP_BEFORE_ROLLOUT_CUTOFF, SKIP_CAUSE_NOT_CONFIGURED,
    SKIP_EPISODE_ALREADY_LEDGERED, SKIP_FLOOR_DISABLED, SKIP_GATE,
    SKIP_HIJACKED, SKIP_KILLED, SKIP_LIVE_OWNER, SKIP_MISSING_BEAD_ID,
    SKIP_MISSING_STRANDED_SINCE, SKIP_MONITOR, SKIP_NOT_STRANDED_LEAF,
    SKIP_PINNED_EXEMPT, SKIP_RECOVERY_IN_FLIGHT, SKIP_SETTLE_GRACE,
    SKIP_STAGED_HANDOFF, SKIP_STOPPED, TRIGGER_CLASS_SESSION_BOUNDARY,
    TRIGGER_CLASS_STRAND,
};
