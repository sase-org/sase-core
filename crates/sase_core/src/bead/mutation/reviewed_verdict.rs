use super::mutation_wire::{BeadMutationOutcomeWire, BeadUpdateFieldsWire};
use super::runner::{run_mutation, MutationStep};
use super::standing::{commit_one, linked_standing, stage_update, unchanged};
use super::store::now_utc;
use crate::bead::events::BeadEventOriginWire as Origin;
use crate::bead::reviewed_verdict::{
    BeadReviewedVerdictWire, BeadStoreReviewedVerdictRequestWire,
    REVIEWED_VERDICT_FIELDS, RUN_ITEM, RUN_MISSED_ITEMS, RUN_VERDICT,
    RUN_VERDICT_CLOSED_AT,
};
use crate::bead::standing::BeadRunVerdictWire;
use crate::bead::wire::{BeadError, IssueWire, StatusWire};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

const OPERATION: &str = "reviewed_verdict";

/// Store the host's verdict on the closed bead of a reviewed run.
///
/// The bead stays closed as it is. The same verdict on the same close writes
/// nothing, and a different one is refused. A bead that was reopened and
/// closed again takes a new verdict, which replaces the old one.
pub fn store_reviewed_verdict(
    beads_dir: &Path,
    issue_id: &str,
    request: BeadStoreReviewedVerdictRequestWire,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    check_items(&request)?;
    run_mutation(beads_dir, OPERATION, |view| {
        if view.origin() != Some(Origin::Host) {
            return Err(BeadError::validation(
                "only the host can store the verdict on a reviewed run",
            ));
        }
        let mut bead = view.get(&view.resolve(issue_id)?)?;
        if bead.is_run_task() || linked_standing(view, &bead)?.is_none() {
            return Err(BeadError::validation(format!(
                "{} is not a reviewed run on a standing task",
                bead.id
            )));
        }
        if bead.status != StatusWire::Closed {
            return Err(BeadError::validation(format!(
                "{} is not closed, so it cannot have a verdict",
                bead.id
            )));
        }
        if bead.closed_at.as_deref() != Some(&request.closed_at) {
            return Err(BeadError::conflict(format!(
                "{} closed at {}, not at {}",
                bead.id,
                bead.closed_at.as_deref().unwrap_or("an unknown time"),
                request.closed_at
            )));
        }
        if let Some(stored) = bead.reviewed_verdict() {
            let asked = BeadReviewedVerdictWire {
                verdict: request.verdict,
                items: request.items.clone(),
                missed_items: request.missed_items.clone(),
            };
            if stored == asked {
                return unchanged(OPERATION, bead);
            }
            return Err(BeadError::conflict(format!(
                "{} already has a different verdict on this close: {}",
                bead.id,
                stored.verdict.as_str()
            )));
        }
        let mut fields = bead.task_type_fields.clone();
        write_verdict(&mut fields, &request);
        let now = request.now.clone().unwrap_or_else(now_utc);
        let actor = match request.recorded_by.as_deref().map(str::trim) {
            Some(actor) if !actor.is_empty() => actor.to_string(),
            _ => view.config()?.owner.clone(),
        };
        if !stage_update(
            view,
            &mut bead,
            BeadUpdateFieldsWire {
                task_type_fields: Some(fields),
                ..Default::default()
            },
            &now,
            &actor,
        )? {
            return Ok(MutationStep::NeedsReplay);
        }
        commit_one(view, OPERATION, bead)
    })
}

fn write_verdict(
    fields: &mut BTreeMap<String, String>,
    request: &BeadStoreReviewedVerdictRequestWire,
) {
    // Leave nothing of a verdict on an earlier close.
    fields.retain(|key, _| !REVIEWED_VERDICT_FIELDS.contains(&key.as_str()));
    let mut set = |key: &str, value: String| {
        fields.insert(key.to_string(), value);
    };
    set(RUN_VERDICT, request.verdict.as_str().to_string());
    set(RUN_ITEM, request.items.join("\n"));
    if !request.missed_items.is_empty() {
        set(RUN_MISSED_ITEMS, request.missed_items.join("\n"));
    }
    set(RUN_VERDICT_CLOSED_AT, request.closed_at.clone());
}

/// Items are stored one per line, so each must be a line of its own.
fn check_items(
    request: &BeadStoreReviewedVerdictRequestWire,
) -> Result<(), BeadError> {
    let BeadStoreReviewedVerdictRequestWire {
        verdict,
        items,
        missed_items: missed,
        ..
    } = request;
    let unique = |list: &[String]| {
        list.iter().collect::<BTreeSet<_>>().len() == list.len()
    };
    if items.is_empty()
        || !unique(items)
        || items
            .iter()
            .any(|item| item.trim().is_empty() || item.contains(['\n', '\r']))
    {
        return Err(BeadError::validation(
            "a verdict needs the run's items, each once and on one line",
        ));
    }
    let is_missed = *verdict == BeadRunVerdictWire::Missed;
    if is_missed == missed.is_empty()
        || !unique(missed)
        || missed.iter().any(|item| !items.contains(item))
    {
        return Err(BeadError::validation(
            "a missed run names the items it missed, and no other run does",
        ));
    }
    Ok(())
}

/// Refuse a change to the verdict by anything but `store_reviewed_verdict`.
///
/// An update replaces the whole map of type fields, so a caller that changes
/// another field sends these along unchanged.
pub(super) fn check_fields_kept(
    old: &IssueWire,
    new: &IssueWire,
) -> Result<(), BeadError> {
    if REVIEWED_VERDICT_FIELDS.iter().any(|key| {
        old.task_type_fields.get(*key) != new.task_type_fields.get(*key)
    }) {
        return Err(BeadError::validation(format!(
            "only the host can change the verdict on reviewed run {}",
            old.id
        )));
    }
    Ok(())
}

pub(super) fn check_fields_absent(issue: &IssueWire) -> Result<(), BeadError> {
    if REVIEWED_VERDICT_FIELDS
        .iter()
        .any(|key| issue.task_type_fields.contains_key(*key))
    {
        return Err(BeadError::validation(
            "a new bead cannot have the verdict of a reviewed run",
        ));
    }
    Ok(())
}
