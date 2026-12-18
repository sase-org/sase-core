//! Pure incident transitions. Illegal and replayed transitions are
//! rejected or no-ops, keyed by `incident_id` plus staged/launch identity.

use super::error::EscalationIncidentError;
use super::wire::{
    EscalationIncidentEventKind, EscalationIncidentEventWire,
    EscalationIncidentOutcome, EscalationIncidentState,
    EscalationIncidentTransitionWire, EscalationIncidentWire,
    ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
};
use crate::capability_rung::EscalationTrigger;

/// Trimmed non-empty text, or `None`.
fn identity_text(value: &Option<String>) -> Option<&str> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

fn require_text<'a>(
    value: &'a Option<String>,
    field: &'static str,
) -> Result<&'a str, EscalationIncidentError> {
    identity_text(value).ok_or(EscalationIncidentError::MissingField(field))
}

fn require_owned(
    value: &Option<String>,
    field: &'static str,
) -> Result<String, EscalationIncidentError> {
    require_text(value, field).map(str::to_owned)
}

fn identities_match(left: &Option<String>, right: &Option<String>) -> bool {
    identity_text(left) == identity_text(right)
}

fn incident_id_of(
    current: Option<&EscalationIncidentWire>,
    event: &EscalationIncidentEventWire,
) -> Result<String, EscalationIncidentError> {
    if let Some(current) = current {
        if let Some(event_id) = identity_text(&event.incident_id) {
            if event_id != current.incident_id.trim() {
                return Err(EscalationIncidentError::IdentityMismatch {
                    field: "incident_id".to_owned(),
                });
            }
        }
        let id = current.incident_id.trim();
        if id.is_empty() {
            return Err(EscalationIncidentError::MissingField("incident_id"));
        }
        return Ok(id.to_owned());
    }
    require_owned(&event.incident_id, "incident_id")
}

fn check_schema(
    current: Option<&EscalationIncidentWire>,
) -> Result<(), EscalationIncidentError> {
    if let Some(current) = current {
        if current.schema_version != ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION {
            return Err(EscalationIncidentError::UnsupportedSchema(
                current.schema_version,
            ));
        }
    }
    Ok(())
}

fn illegal(
    state: &str,
    event: EscalationIncidentEventKind,
) -> EscalationIncidentError {
    EscalationIncidentError::IllegalTransition {
        state: state.to_owned(),
        event: event.as_str().to_owned(),
    }
}

fn replay(
    incident: EscalationIncidentWire,
) -> EscalationIncidentTransitionWire {
    EscalationIncidentTransitionWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        incident,
        replayed: true,
    }
}

fn applied(
    incident: EscalationIncidentWire,
) -> EscalationIncidentTransitionWire {
    EscalationIncidentTransitionWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        incident,
        replayed: false,
    }
}

fn stamp(incident: &mut EscalationIncidentWire, at: &Option<String>) {
    incident.updated_at = identity_text(at).map(str::to_owned);
}

fn forward_category(event: &EscalationIncidentEventWire) -> String {
    identity_text(&event.category)
        .unwrap_or("unspecified")
        .to_owned()
}

fn second_writer(incident_id: &str, field: &str) -> EscalationIncidentError {
    EscalationIncidentError::SecondWriter {
        incident_id: incident_id.to_owned(),
        field: field.to_owned(),
    }
}

fn terminal_outcome(
    kind: EscalationIncidentEventKind,
) -> Option<(EscalationIncidentState, EscalationIncidentOutcome)> {
    match kind {
        EscalationIncidentEventKind::Resolve => Some((
            EscalationIncidentState::Resolved,
            EscalationIncidentOutcome::Resolved,
        )),
        EscalationIncidentEventKind::Forward => Some((
            EscalationIncidentState::Forwarded,
            EscalationIncidentOutcome::Forwarded,
        )),
        EscalationIncidentEventKind::Fail => Some((
            EscalationIncidentState::Failed,
            EscalationIncidentOutcome::Failed,
        )),
        EscalationIncidentEventKind::Cancel => Some((
            EscalationIncidentState::Cancelled,
            EscalationIncidentOutcome::Cancelled,
        )),
        EscalationIncidentEventKind::FailOpen => Some((
            EscalationIncidentState::FailOpen,
            EscalationIncidentOutcome::FailOpen,
        )),
        EscalationIncidentEventKind::Reserve
        | EscalationIncidentEventKind::Launch => None,
    }
}

fn apply_terminal(
    current: &EscalationIncidentWire,
    event: &EscalationIncidentEventWire,
    state: EscalationIncidentState,
    outcome: EscalationIncidentOutcome,
) -> Result<EscalationIncidentTransitionWire, EscalationIncidentError> {
    if current.state == state {
        if event.event == EscalationIncidentEventKind::Forward {
            let wanted = forward_category(event);
            let existing = current
                .category
                .as_deref()
                .map(str::trim)
                .filter(|text| !text.is_empty())
                .unwrap_or("unspecified");
            if existing != wanted {
                return Err(illegal(current.state.as_str(), event.event));
            }
        }
        return Ok(replay(current.clone()));
    }
    if current.state.is_terminal() {
        return Err(illegal(current.state.as_str(), event.event));
    }
    let from_reserved_ok = matches!(
        event.event,
        EscalationIncidentEventKind::Fail
            | EscalationIncidentEventKind::Cancel
            | EscalationIncidentEventKind::FailOpen
    );
    match current.state {
        EscalationIncidentState::Reserved if from_reserved_ok => {}
        EscalationIncidentState::Launched
            if event.event != EscalationIncidentEventKind::FailOpen => {}
        _ => return Err(illegal(current.state.as_str(), event.event)),
    }
    let mut next = current.clone();
    next.state = state;
    next.outcome = Some(outcome);
    if event.event == EscalationIncidentEventKind::Forward {
        next.category = Some(forward_category(event));
    }
    if let Some(reason) = identity_text(&event.reason) {
        next.reason = Some(reason.to_owned());
    }
    stamp(&mut next, &event.at);
    Ok(applied(next))
}

fn reserve(
    current: Option<&EscalationIncidentWire>,
    event: &EscalationIncidentEventWire,
) -> Result<EscalationIncidentTransitionWire, EscalationIncidentError> {
    let incident_id = incident_id_of(current, event)?;
    let staged = require_owned(&event.staged_identity, "staged_identity")?;
    if let Some(current) = current {
        if identities_match(&current.staged_identity, &event.staged_identity) {
            return Ok(replay(current.clone()));
        }
        return Err(second_writer(&incident_id, "staged_identity"));
    }
    let trigger = event
        .trigger
        .ok_or(EscalationIncidentError::MissingField("trigger"))?;
    let episode_key = event
        .episode_key
        .clone()
        .ok_or(EscalationIncidentError::MissingField("episode_key"))?;
    let created_at = identity_text(&event.at).map(str::to_owned);
    Ok(applied(EscalationIncidentWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        incident_id,
        trigger,
        episode_key,
        from_rung: identity_text(&event.from_rung).map(str::to_owned),
        to_rung: identity_text(&event.to_rung).map(str::to_owned),
        concrete: identity_text(&event.concrete).map(str::to_owned),
        provider_switched: event.provider_switched,
        policy_digest: event
            .policy_digest
            .as_deref()
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .unwrap_or("")
            .to_owned(),
        predecessor: identity_text(&event.predecessor).map(str::to_owned),
        successor: identity_text(&event.successor).map(str::to_owned),
        payload: event.payload.clone().unwrap_or_default(),
        state: EscalationIncidentState::Reserved,
        outcome: None,
        category: None,
        reason: identity_text(&event.reason).map(str::to_owned),
        staged_identity: Some(staged),
        launch_identity: identity_text(&event.launch_identity)
            .map(str::to_owned),
        created_at: created_at.clone(),
        updated_at: created_at,
    }))
}

fn launch(
    current: Option<&EscalationIncidentWire>,
    event: &EscalationIncidentEventWire,
) -> Result<EscalationIncidentTransitionWire, EscalationIncidentError> {
    let Some(current) = current else {
        return Err(illegal("none", event.event));
    };
    let _ = incident_id_of(Some(current), event)?;
    let launch_identity =
        require_owned(&event.launch_identity, "launch_identity")?;
    if let Some(event_staged) = identity_text(&event.staged_identity) {
        let current_staged = identity_text(&current.staged_identity)
            .ok_or(EscalationIncidentError::MissingField("staged_identity"))?;
        if event_staged != current_staged {
            return Err(EscalationIncidentError::IdentityMismatch {
                field: "staged_identity".to_owned(),
            });
        }
    }
    match current.state {
        EscalationIncidentState::Launched => {
            if identities_match(
                &current.launch_identity,
                &event.launch_identity,
            ) {
                return Ok(replay(current.clone()));
            }
            return Err(second_writer(&current.incident_id, "launch_identity"));
        }
        EscalationIncidentState::Reserved => {}
        other => return Err(illegal(other.as_str(), event.event)),
    }
    let mut next = current.clone();
    next.state = EscalationIncidentState::Launched;
    next.launch_identity = Some(launch_identity);
    if let Some(successor) = identity_text(&event.successor) {
        next.successor = Some(successor.to_owned());
    }
    stamp(&mut next, &event.at);
    Ok(applied(next))
}

fn fail_open_new(
    event: &EscalationIncidentEventWire,
) -> Result<EscalationIncidentTransitionWire, EscalationIncidentError> {
    let incident_id = require_owned(&event.incident_id, "incident_id")?;
    let trigger = event
        .trigger
        .ok_or(EscalationIncidentError::MissingField("trigger"))?;
    let episode_key = event
        .episode_key
        .clone()
        .ok_or(EscalationIncidentError::MissingField("episode_key"))?;
    let created_at = identity_text(&event.at).map(str::to_owned);
    Ok(applied(EscalationIncidentWire {
        schema_version: ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION,
        incident_id,
        trigger,
        episode_key,
        from_rung: identity_text(&event.from_rung).map(str::to_owned),
        to_rung: identity_text(&event.to_rung).map(str::to_owned),
        concrete: identity_text(&event.concrete).map(str::to_owned),
        provider_switched: event.provider_switched,
        policy_digest: event
            .policy_digest
            .as_deref()
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .unwrap_or("")
            .to_owned(),
        predecessor: identity_text(&event.predecessor).map(str::to_owned),
        successor: identity_text(&event.successor).map(str::to_owned),
        payload: event.payload.clone().unwrap_or_default(),
        state: EscalationIncidentState::FailOpen,
        outcome: Some(EscalationIncidentOutcome::FailOpen),
        category: None,
        reason: identity_text(&event.reason).map(str::to_owned),
        staged_identity: identity_text(&event.staged_identity)
            .map(str::to_owned),
        launch_identity: identity_text(&event.launch_identity)
            .map(str::to_owned),
        created_at: created_at.clone(),
        updated_at: created_at,
    }))
}

/// Advance an incident. `current` is `None` when reserving or recording a
/// brand-new `fail_open`. A replay of the same `incident_id` plus staged
/// or launch identity returns the existing record unchanged.
pub fn apply_escalation_incident_transition(
    current: Option<&EscalationIncidentWire>,
    event: &EscalationIncidentEventWire,
) -> Result<EscalationIncidentTransitionWire, EscalationIncidentError> {
    check_schema(current)?;
    match event.event {
        EscalationIncidentEventKind::Reserve => reserve(current, event),
        EscalationIncidentEventKind::Launch => launch(current, event),
        EscalationIncidentEventKind::FailOpen if current.is_none() => {
            fail_open_new(event)
        }
        kind => {
            let Some(current) = current else {
                return Err(illegal("none", kind));
            };
            let _ = incident_id_of(Some(current), event)?;
            let Some((state, outcome)) = terminal_outcome(kind) else {
                return Err(illegal(current.state.as_str(), kind));
            };
            apply_terminal(current, event, state, outcome)
        }
    }
}

/// Episode class for a trigger. Questions, tale plans, epic plans, and
/// voluntary escalations share one class per session.
pub fn escalation_trigger_class(
    trigger: EscalationTrigger,
) -> super::wire::EscalationTriggerClass {
    match trigger {
        EscalationTrigger::Strand => {
            super::wire::EscalationTriggerClass::Strand
        }
        EscalationTrigger::Question
        | EscalationTrigger::TalePlan
        | EscalationTrigger::EpicPlan
        | EscalationTrigger::LegendPlan
        | EscalationTrigger::Voluntary => {
            super::wire::EscalationTriggerClass::SessionBoundary
        }
    }
}

/// Build the episode key for a trigger. Lineage-bearing successors pass
/// the inherited session or strand identity so the key does not reset.
pub fn build_escalation_episode_key(
    request: &super::wire::EscalationEpisodeKeyRequestWire,
) -> Result<super::wire::EscalationEpisodeKeyWire, EscalationIncidentError> {
    if request.schema_version != ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION {
        return Err(EscalationIncidentError::UnsupportedSchema(
            request.schema_version,
        ));
    }
    match escalation_trigger_class(request.trigger) {
        super::wire::EscalationTriggerClass::SessionBoundary => {
            let session_id = require_owned(&request.session_id, "session_id")?;
            Ok(super::wire::EscalationEpisodeKeyWire::SessionBoundary {
                session_id,
            })
        }
        super::wire::EscalationTriggerClass::Strand => {
            let project = require_owned(&request.project, "project")?;
            let bead_id = require_owned(&request.bead_id, "bead_id")?;
            let stranded_since = request.stranded_since.ok_or(
                EscalationIncidentError::InvalidEpisodeKey(
                    "stranded_since required for strand triggers",
                ),
            )?;
            Ok(super::wire::EscalationEpisodeKeyWire::Strand {
                project,
                bead_id,
                stranded_since,
            })
        }
    }
}
