//! One incident per episode. Lineage-bearing successors inherit the key.

use super::error::EscalationIncidentError;
use super::wire::{
    EscalationEpisodeBudgetRequestWire, EscalationEpisodeBudgetWire,
    EscalationEpisodeKeyWire, EscalationLedgerViewWire,
    ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
};

/// Look up an existing incident for this episode key.
pub fn existing_incident_id(
    episode_key: &EscalationEpisodeKeyWire,
    ledger: &EscalationLedgerViewWire,
) -> Option<String> {
    let mut matches: Vec<&str> = ledger
        .incidents
        .iter()
        .filter(|entry| entry.episode_key.same_episode(episode_key))
        .map(|entry| entry.incident_id.trim())
        .filter(|id| !id.is_empty())
        .collect();
    matches.sort_unstable();
    matches.first().map(|id| (*id).to_owned())
}

/// Whether this episode key already has an incident.
pub fn escalation_episode_budget(
    request: &EscalationEpisodeBudgetRequestWire,
) -> Result<EscalationEpisodeBudgetWire, EscalationIncidentError> {
    if request.schema_version != ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION {
        return Err(EscalationIncidentError::UnsupportedSchema(
            request.schema_version,
        ));
    }
    let existing = existing_incident_id(&request.episode_key, &request.ledger);
    Ok(EscalationEpisodeBudgetWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        available: existing.is_none(),
        existing_incident_id: existing,
    })
}
