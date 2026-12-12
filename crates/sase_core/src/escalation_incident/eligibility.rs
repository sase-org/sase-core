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
    EscalationEpisodeKeyWire, StrandEligibilityRequestWire,
    StrandEligibilityResultWire, ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
    SKIP_AT_OR_ABOVE_FLOOR, SKIP_AUTO_RESTART, SKIP_BEFORE_ROLLOUT_CUTOFF,
    SKIP_CAUSE_NOT_CONFIGURED, SKIP_EPISODE_ALREADY_LEDGERED,
    SKIP_FLOOR_DISABLED, SKIP_GATE, SKIP_HIJACKED, SKIP_KILLED,
    SKIP_LIVE_OWNER, SKIP_MISSING_BEAD_ID, SKIP_MISSING_STRANDED_SINCE,
    SKIP_MONITOR, SKIP_NOT_STRANDED_LEAF, SKIP_PINNED_EXEMPT,
    SKIP_RECOVERY_IN_FLIGHT, SKIP_SETTLE_GRACE, SKIP_STAGED_HANDOFF,
    SKIP_STOPPED,
};

fn normalize_token(value: &str) -> String {
    value.trim().to_lowercase().replace('-', "_")
}

fn skip(reason: &str) -> StrandEligibilityResultWire {
    StrandEligibilityResultWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        eligible: false,
        reason: Some(reason.to_owned()),
        episode_key: None,
    }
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
        return Ok(skip(reason));
    }
    if let Some(reason) = occupancy_skip(&request.last_turn_facts) {
        return Ok(skip(reason));
    }
    let cause = verdict
        .reason
        .as_deref()
        .map(normalize_token)
        .unwrap_or_default();
    if cause == STRANDED_CAUSE_STOPPED {
        return Ok(skip(SKIP_STOPPED));
    }
    if cause.is_empty()
        || !cause_configured(&cause, &request.policy.strand_causes)
    {
        return Ok(skip(SKIP_CAUSE_NOT_CONFIGURED));
    }
    let floor = request
        .policy
        .floors
        .strand
        .as_deref()
        .map(normalize_capability_rung)
        .filter(|rung| !rung.is_empty());
    let Some(floor) = floor else {
        return Ok(skip(SKIP_FLOOR_DISABLED));
    };
    if request.policy.respect_pinned_models && request.last_turn_facts.pinned {
        return Ok(skip(SKIP_PINNED_EXEMPT));
    }
    let ladder: Vec<String> = request
        .policy
        .ladder
        .iter()
        .map(|rung| normalize_capability_rung(rung))
        .collect();
    let Some(floor_index) = ladder.iter().position(|rung| *rung == floor)
    else {
        return Ok(skip(SKIP_FLOOR_DISABLED));
    };
    let staged = facts_inputs(
        &request.policy.ladder,
        &request.last_turn_facts.model_facts,
        &request.alias_candidates,
        &request.policy.top_models,
    );
    if let Some(at) = capability_rung_index(staged) {
        if at >= floor_index {
            return Ok(skip(SKIP_AT_OR_ABOVE_FLOOR));
        }
    }
    let bead_id = verdict.bead_id.trim();
    if bead_id.is_empty() {
        return Ok(skip(SKIP_MISSING_BEAD_ID));
    }
    let Some(stranded_since) = verdict.since else {
        return Ok(skip(SKIP_MISSING_STRANDED_SINCE));
    };
    if let Some(cutoff) = request.policy.rollout_cutoff {
        if stranded_since <= cutoff {
            return Ok(skip(SKIP_BEFORE_ROLLOUT_CUTOFF));
        }
    }
    if request.policy.settle_grace_seconds > 0.0
        && (request.now - stranded_since) < request.policy.settle_grace_seconds
    {
        return Ok(skip(SKIP_SETTLE_GRACE));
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
    if existing_incident_id(&episode_key, &request.ledger).is_some() {
        return Ok(skip(SKIP_EPISODE_ALREADY_LEDGERED));
    }
    Ok(StrandEligibilityResultWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        eligible: true,
        reason: None,
        episode_key: Some(episode_key),
    })
}
