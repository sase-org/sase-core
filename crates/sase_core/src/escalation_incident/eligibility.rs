//! Stranded-episode eligibility: `eligible` or `skip { reason }`.

use crate::capability_rung::{
    capability_rung_index, facts_inputs, normalize_capability_rung,
};
use crate::stranded_work::{
    StrandedWorkVerdictWire, STRANDED_CAUSE_STOPPED, STRANDED_STATE_BLOCKED,
    STRANDED_STATE_DELEGATED, STRANDED_STATE_OWNED, STRANDED_STATE_SETTLING,
    STRANDED_STATE_STRANDED, STRANDED_STATE_UNKNOWN,
};

use super::budget::existing_incident_id;
use super::error::EscalationIncidentError;
use super::wire::{
    EscalationEpisodeKeyWire, EscalationIncidentState,
    StrandEligibilityRequestWire, StrandEligibilityResultWire,
    ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION, SKIP_AT_OR_ABOVE_FLOOR,
    SKIP_AUTO_RESTART, SKIP_BEFORE_ROLLOUT_CUTOFF, SKIP_CAUSE_NOT_CONFIGURED,
    SKIP_EPISODE_ALREADY_LEDGERED, SKIP_FLOOR_DISABLED, SKIP_GATE,
    SKIP_HIJACKED, SKIP_KILLED, SKIP_LIVE_OWNER, SKIP_MISSING_BEAD_ID,
    SKIP_MISSING_STRANDED_SINCE, SKIP_MONITOR, SKIP_NOT_STRANDED_LEAF,
    SKIP_PINNED_EXEMPT, SKIP_RECOVERY_IN_FLIGHT, SKIP_SETTLE_GRACE,
    SKIP_STAGED_HANDOFF, SKIP_STOPPED,
};

fn normalize_token(value: &str) -> String {
    value.trim().to_lowercase().replace('-', "_")
}

fn skip(reason: &str, recovery: &str) -> StrandEligibilityResultWire {
    StrandEligibilityResultWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        eligible: false,
        recovery: recovery.to_owned(),
        reason: Some(reason.to_owned()),
        episode_key: None,
    }
}

fn skip_recovery(
    reason: &str,
    verdict: &StrandedWorkVerdictWire,
    facts: &super::wire::StrandLastTurnFactsWire,
) -> &'static str {
    match reason {
        SKIP_SETTLE_GRACE => "pending",
        SKIP_LIVE_OWNER
        | SKIP_MONITOR
        | SKIP_GATE
        | SKIP_STAGED_HANDOFF
        | SKIP_RECOVERY_IN_FLIGHT => "active",
        SKIP_AUTO_RESTART if facts.recovery_in_flight => "active",
        _ if normalize_token(&verdict.state) == STRANDED_STATE_UNKNOWN => {
            "unknown"
        }
        _ => "none",
    }
}

fn skip_for_verdict(
    reason: &str,
    verdict: &StrandedWorkVerdictWire,
    facts: &super::wire::StrandLastTurnFactsWire,
) -> StrandEligibilityResultWire {
    skip(reason, skip_recovery(reason, verdict, facts))
}

fn owner_skip_reason(reason: Option<&str>) -> &'static str {
    match reason.map(normalize_token).as_deref() {
        Some("monitor") => SKIP_MONITOR,
        Some("gate") => SKIP_GATE,
        Some("recovery") => SKIP_RECOVERY_IN_FLIGHT,
        Some("handoff") => SKIP_STAGED_HANDOFF,
        _ => SKIP_LIVE_OWNER,
    }
}

fn skip_from_verdict_state(
    verdict: &StrandedWorkVerdictWire,
) -> Option<&'static str> {
    match normalize_token(&verdict.state).as_str() {
        STRANDED_STATE_STRANDED => None,
        STRANDED_STATE_SETTLING => Some(SKIP_SETTLE_GRACE),
        STRANDED_STATE_OWNED => {
            Some(owner_skip_reason(verdict.reason.as_deref()))
        }
        STRANDED_STATE_DELEGATED => Some(SKIP_LIVE_OWNER),
        STRANDED_STATE_BLOCKED | STRANDED_STATE_UNKNOWN => {
            Some(SKIP_NOT_STRANDED_LEAF)
        }
        _ => Some(SKIP_NOT_STRANDED_LEAF),
    }
}

fn occupancy_skip(
    facts: &super::wire::StrandLastTurnFactsWire,
) -> Option<&'static str> {
    if facts.killed {
        return Some(SKIP_KILLED);
    }
    if facts.hijacked {
        return Some(SKIP_HIJACKED);
    }
    if facts.live_owner {
        return Some(SKIP_LIVE_OWNER);
    }
    if facts.live_monitor {
        return Some(SKIP_MONITOR);
    }
    if facts.live_gate {
        return Some(SKIP_GATE);
    }
    if facts.staged_handoff {
        return Some(SKIP_STAGED_HANDOFF);
    }
    if facts.auto_restart_claim {
        return Some(SKIP_AUTO_RESTART);
    }
    if facts.recovery_in_flight {
        return Some(SKIP_RECOVERY_IN_FLIGHT);
    }
    None
}

fn cause_configured(cause: &str, strand_causes: &[String]) -> bool {
    let wanted = normalize_token(cause);
    strand_causes
        .iter()
        .any(|configured| normalize_token(configured) == wanted)
}

/// Whether a stranded episode may receive one at-floor recovery.
pub fn strand_escalation_eligible(
    request: &StrandEligibilityRequestWire,
) -> Result<StrandEligibilityResultWire, EscalationIncidentError> {
    if request.schema_version != ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION {
        return Err(EscalationIncidentError::UnsupportedSchema(
            request.schema_version,
        ));
    }
    let verdict = &request.verdict;
    if let Some(reason) = skip_from_verdict_state(verdict) {
        return Ok(skip_for_verdict(reason, verdict, &request.last_turn_facts));
    }
    if let Some(reason) = occupancy_skip(&request.last_turn_facts) {
        return Ok(skip_for_verdict(reason, verdict, &request.last_turn_facts));
    }
    let cause = verdict
        .reason
        .as_deref()
        .map(normalize_token)
        .unwrap_or_default();
    if cause == STRANDED_CAUSE_STOPPED {
        return Ok(skip_for_verdict(
            SKIP_STOPPED,
            verdict,
            &request.last_turn_facts,
        ));
    }
    if cause.is_empty()
        || !cause_configured(&cause, &request.policy.strand_causes)
    {
        return Ok(skip_for_verdict(
            SKIP_CAUSE_NOT_CONFIGURED,
            verdict,
            &request.last_turn_facts,
        ));
    }
    let floor = request
        .policy
        .floors
        .strand
        .as_deref()
        .map(normalize_capability_rung)
        .filter(|rung| !rung.is_empty());
    let Some(floor) = floor else {
        return Ok(skip_for_verdict(
            SKIP_FLOOR_DISABLED,
            verdict,
            &request.last_turn_facts,
        ));
    };
    if request.policy.respect_pinned_models && request.last_turn_facts.pinned {
        return Ok(skip_for_verdict(
            SKIP_PINNED_EXEMPT,
            verdict,
            &request.last_turn_facts,
        ));
    }
    let ladder: Vec<String> = request
        .policy
        .ladder
        .iter()
        .map(|rung| normalize_capability_rung(rung))
        .collect();
    let Some(floor_index) = ladder.iter().position(|rung| *rung == floor)
    else {
        return Ok(skip_for_verdict(
            SKIP_FLOOR_DISABLED,
            verdict,
            &request.last_turn_facts,
        ));
    };
    let staged = facts_inputs(
        &request.policy.ladder,
        &request.last_turn_facts.model_facts,
        &request.alias_candidates,
        &request.policy.top_models,
    );
    if let Some(at) = capability_rung_index(staged) {
        if at >= floor_index {
            return Ok(skip_for_verdict(
                SKIP_AT_OR_ABOVE_FLOOR,
                verdict,
                &request.last_turn_facts,
            ));
        }
    }
    let bead_id = verdict.bead_id.trim();
    if bead_id.is_empty() {
        return Ok(skip_for_verdict(
            SKIP_MISSING_BEAD_ID,
            verdict,
            &request.last_turn_facts,
        ));
    }
    let Some(stranded_since) = verdict.since else {
        return Ok(skip_for_verdict(
            SKIP_MISSING_STRANDED_SINCE,
            verdict,
            &request.last_turn_facts,
        ));
    };
    if let Some(cutoff) = request.policy.rollout_cutoff {
        if stranded_since <= cutoff {
            return Ok(skip_for_verdict(
                SKIP_BEFORE_ROLLOUT_CUTOFF,
                verdict,
                &request.last_turn_facts,
            ));
        }
    }
    if request.policy.settle_grace_seconds > 0.0
        && (request.now - stranded_since) < request.policy.settle_grace_seconds
    {
        return Ok(skip_for_verdict(
            SKIP_SETTLE_GRACE,
            verdict,
            &request.last_turn_facts,
        ));
    }
    let project = request.project.trim();
    if project.is_empty() {
        return Err(EscalationIncidentError::InvalidEpisodeKey(
            "project required for strand eligibility",
        ));
    }
    let episode_key = EscalationEpisodeKeyWire::Strand {
        project: project.to_owned(),
        bead_id: bead_id.to_owned(),
        stranded_since,
    };
    if let Some(existing_id) =
        existing_incident_id(&episode_key, &request.ledger)
    {
        let recovery = request
            .ledger
            .incidents
            .iter()
            .find(|incident| incident.incident_id == existing_id)
            .and_then(|incident| incident.state)
            .map(|state| match state {
                EscalationIncidentState::Reserved
                | EscalationIncidentState::Launched => "active",
                _ => "none",
            })
            .unwrap_or("none");
        return Ok(skip(SKIP_EPISODE_ALREADY_LEDGERED, recovery));
    }
    Ok(StrandEligibilityResultWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        eligible: true,
        recovery: "pending".to_owned(),
        reason: None,
        episode_key: Some(episode_key),
    })
}
