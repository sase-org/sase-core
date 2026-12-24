//! Read how beads were closed from their event streams.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::wire::{BeadCancelBeadWire, BeadCancelCloseWire};
use crate::bead::events::{
    apply_event, merge_stream_events, BeadEventPayloadWire,
    BeadEventRecordWire, BeadEventStreamWire,
};
use crate::bead::history::read_issue_streams;
use crate::bead::wire::{BeadError, BeadResolutionWire, IssueWire, StatusWire};

type BeadFacts = BTreeMap<String, BeadCancelBeadWire>;

/// Return the cancel facts for `issue_ids` and all of their ancestors.
///
/// Takes full bead IDs and leaves out any the store does not have. Reads only
/// the streams each bead's lineage needs, not the whole store.
pub fn bead_cancel_facts(
    beads_dir: &Path,
    issue_ids: &[String],
) -> Result<Vec<BeadCancelBeadWire>, BeadError> {
    let facts = read_facts(beads_dir, issue_ids)?;
    let wanted: BTreeSet<&str> = issue_ids
        .iter()
        .flat_map(|issue_id| lineage(&facts, issue_id))
        .map(|bead| bead.issue_id.as_str())
        .collect();
    Ok(wanted
        .into_iter()
        .filter_map(|issue_id| facts.get(issue_id).cloned())
        .collect())
}

/// Return the close event each agent launch on `issue_ids` has to record.
///
/// Only a bead that is itself closed has one: launching on it anyway is
/// deliberate, so the closes in force right now must not stop the new agent.
/// The outermost closed bead's event stands for all of them, because closing
/// a bead needs everything below it closed first. A bead that is still open
/// under a canceled ancestor has none, so that cancel still covers its agent.
pub fn bead_launch_close_events(
    beads_dir: &Path,
    issue_ids: &[String],
) -> Result<BTreeMap<String, String>, BeadError> {
    let facts = read_facts(beads_dir, issue_ids)?;
    Ok(issue_ids
        .iter()
        .filter_map(|issue_id| {
            facts.get(issue_id)?.close.as_ref()?;
            let outermost = lineage(&facts, issue_id)
                .into_iter()
                .filter_map(|bead| bead.close.as_ref())
                .next_back()?;
            Some((issue_id.clone(), outermost.event_id.clone()))
        })
        .collect())
}

/// The bead and its ancestors, nearest first.
pub(super) fn lineage<'a>(
    facts: &'a BeadFacts,
    issue_id: &str,
) -> Vec<&'a BeadCancelBeadWire> {
    let mut chain: Vec<&BeadCancelBeadWire> = Vec::new();
    let mut next = facts.get(issue_id);
    while let Some(bead) = next {
        if chain.iter().any(|seen| seen.issue_id == bead.issue_id) {
            break;
        }
        chain.push(bead);
        next = bead
            .parent_id
            .as_deref()
            .and_then(|parent_id| facts.get(parent_id));
    }
    chain
}

fn read_facts(
    beads_dir: &Path,
    issue_ids: &[String],
) -> Result<BeadFacts, BeadError> {
    let mut facts = BeadFacts::new();
    for issue_id in issue_ids {
        // Every event on a bead lives in one stream, and a lineage read
        // loads the ancestors' streams too, so one replay is complete for
        // each bead it creates. Siblings usually need no read of their own.
        if facts.contains_key(issue_id) {
            continue;
        }
        facts.extend(replay(&read_issue_streams(beads_dir, issue_id)?)?);
        if !facts.contains_key(issue_id) {
            // A missing bead makes the reader fall back to every stream, so
            // the remaining beads are either loaded now or missing as well.
            break;
        }
    }
    Ok(facts)
}

fn replay(streams: &[BeadEventStreamWire]) -> Result<BeadFacts, BeadError> {
    let mut issues: BTreeMap<String, IssueWire> = BTreeMap::new();
    let mut closes: BTreeMap<String, BeadCancelCloseWire> = BTreeMap::new();
    for event in merge_stream_events(streams) {
        let before = closed_as(issues.get(&event.issue_id));
        apply_event(&mut issues, event)?;
        match closed_as(issues.get(&event.issue_id)) {
            None => {
                closes.remove(&event.issue_id);
            }
            // Compare states rather than trust the operation: an update can
            // close a bead or change how it was closed, and a close merged
            // in behind another one changes nothing.
            Some(after) if before.as_ref() != Some(&after) => {
                closes
                    .insert(event.issue_id.clone(), close_facts(event, after));
            }
            Some(_) => {}
        }
    }
    Ok(issues
        .into_values()
        .map(|issue| {
            let close = closes.remove(&issue.id);
            let bead = BeadCancelBeadWire {
                issue_id: issue.id.clone(),
                parent_id: issue.parent_id,
                close,
            };
            (issue.id, bead)
        })
        .collect())
}

/// `None` unless the bead is closed, else how it was closed.
fn closed_as(issue: Option<&IssueWire>) -> Option<Option<BeadResolutionWire>> {
    issue
        .filter(|issue| issue.status == StatusWire::Closed)
        .map(|issue| issue.resolution.clone())
}

fn close_facts(
    event: &BeadEventRecordWire,
    resolution: Option<BeadResolutionWire>,
) -> BeadCancelCloseWire {
    BeadCancelCloseWire {
        event_id: event.event_id.clone(),
        resolution,
        origin: event.origin,
        keep_agents: matches!(
            event.payload,
            BeadEventPayloadWire::IssueClosed {
                keep_agents: true,
                ..
            }
        ),
    }
}
