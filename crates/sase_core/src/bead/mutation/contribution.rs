use super::mutation_wire::BeadMutationOutcomeWire;
use super::mutation_wire::BeadRecordContributionRequestWire;
use super::return_record::validate_new_evidence_kind;
use super::runner::run_mutation;
use super::runner::MutationStep;
use super::store::now_utc;
use super::store::outcome;
use super::view::MutationView;
use crate::agent_identity::validate_agent_name;
use crate::bead::contribution::upsert_contribution;
use crate::bead::contribution::BeadContributionWire;
use crate::bead::contribution::BEAD_CONTRIBUTION_MAX_REFS;
use crate::bead::contribution::BEAD_CONTRIBUTION_REF_LABEL;
use crate::bead::contribution::BEAD_CONTRIBUTION_WIRE_SCHEMA_VERSION;
use crate::bead::contribution_cause::BeadContributionCauseWire;
use crate::bead::events::BeadEventOperationWire;
use crate::bead::events::BeadEventPayloadWire;
use crate::bead::wire::BeadError;
use std::path::Path;

/// Save what one follower did, replacing its earlier contribution.
///
/// Allowed on a closed bead, because a follower can outlive it. Nothing else
/// on the bead changes. Saving an identical contribution writes no event.
pub fn record_bead_contribution(
    beads_dir: &Path,
    issue_id: &str,
    request: BeadRecordContributionRequestWire,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    run_mutation(beads_dir, "contribution", |view| {
        run_record_contribution(view, issue_id, &request)
    })
}

fn run_record_contribution(
    view: &mut MutationView,
    issue_id: &str,
    request: &BeadRecordContributionRequestWire,
) -> Result<MutationStep<BeadMutationOutcomeWire>, BeadError> {
    let resolved_id = view.resolve(issue_id)?;
    let mut issue = view.get(&resolved_id)?;
    let contribution = new_contribution(request)?;
    if issue.contributions.contains(&contribution) {
        let mut result = outcome("contribution", false, vec![resolved_id]);
        result.issue = Some(issue);
        return Ok(MutationStep::Done(result));
    }
    upsert_contribution(&mut issue.contributions, contribution.clone());
    issue.validate()?;
    view.stage_issue(issue);
    let recorded_at = request.now.clone().unwrap_or_else(now_utc);
    let recorded_by = trimmed(request.recorded_by.as_deref())
        .unwrap_or_else(|| contribution.agent.clone());
    let Some(_) = view.stage_event(
        &resolved_id,
        BeadEventOperationWire::ContributionRecorded,
        BeadEventPayloadWire::ContributionRecorded { contribution },
        &recorded_at,
        &recorded_by,
    )?
    else {
        return Ok(MutationStep::NeedsReplay);
    };
    let Some(mut rows) = view.commit(std::slice::from_ref(&resolved_id))?
    else {
        return Ok(MutationStep::NeedsReplay);
    };
    let issue = rows.pop().expect("one contribution row");
    let mut result = outcome("contribution", true, vec![resolved_id]);
    result.issue = Some(issue);
    Ok(MutationStep::Done(result))
}

/// Normalize and check a new contribution.
///
/// Every ref is checked, also the ones past the limit, so a bad ref fails
/// the same way wherever it stands in the list.
fn new_contribution(
    request: &BeadRecordContributionRequestWire,
) -> Result<BeadContributionWire, BeadError> {
    let agent = request.agent.trim().to_string();
    validate_agent_name(&agent).map_err(|error| {
        BeadError::validation(format!(
            "bead contribution agent must be a full agent name: {error}"
        ))
    })?;
    let mut refs: Vec<String> = Vec::new();
    for reference in &request.refs {
        validate_new_evidence_kind(BEAD_CONTRIBUTION_REF_LABEL, reference)?;
        if !refs.contains(reference) {
            refs.push(reference.clone());
        }
    }
    let left_out = refs.len().saturating_sub(BEAD_CONTRIBUTION_MAX_REFS);
    refs.truncate(BEAD_CONTRIBUTION_MAX_REFS);
    let contribution = BeadContributionWire {
        schema_version: BEAD_CONTRIBUTION_WIRE_SCHEMA_VERSION,
        agent,
        outcome: request.outcome,
        summary: trimmed(request.summary.as_deref()),
        cause: request
            .cause
            .as_ref()
            .map(BeadContributionCauseWire::cleaned)
            .transpose()?,
        model: trimmed(request.model.as_deref()),
        started_at: trimmed(request.started_at.as_deref()),
        finished_at: trimmed(request.finished_at.as_deref()),
        tries: request.tries,
        refs,
        more_refs: request.more_refs.saturating_add(left_out as u64),
        unread: request.unread.clone(),
    };
    contribution.validate()?;
    Ok(contribution)
}

/// The trimmed text, or `None` when there is none.
fn trimmed(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}
