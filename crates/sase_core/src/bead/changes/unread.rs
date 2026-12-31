//! Replay one bead and pick out the changes its reader has not seen.

use std::collections::BTreeMap;
use std::path::Path;

use super::wire::{
    BeadChangeKindWire, BeadChangeWire, BeadUnreadChangesRequestWire,
    BeadUnreadChangesWire, BEAD_CHANGES_WIRE_SCHEMA_VERSION,
};
use crate::agent_identity::validate_agent_name;
use crate::bead::events::{
    apply_event, merge_stream_events, BeadEventOperationWire,
    BeadEventOriginWire, BeadEventPayloadWire, BeadEventRecordWire,
    BeadEventStreamWire,
};
use crate::bead::history::read_issue_streams;
use crate::bead::touch_member_query::{match_member_index, resolve_owner};
use crate::bead::wire::{BeadError, BeadResolutionWire, IssueWire, StatusWire};

/// Return the changes on `issue_id` the asking session still has to read.
///
/// Unread is decided by event ID alone, so an event merged in late with an
/// old timestamp is still unread. Reads the same streams `bead_history`
/// does, and like it needs the full bead ID. A removed bead has no unread
/// changes, because no read could ever clear them.
pub fn unread_bead_changes(
    beads_dir: &Path,
    issue_id: &str,
    request: &BeadUnreadChangesRequestWire,
) -> Result<BeadUnreadChangesWire, BeadError> {
    let streams = read_issue_streams(beads_dir, issue_id)?;
    unread_changes_from_streams(&streams, issue_id, request)
}

pub(super) fn unread_changes_from_streams(
    streams: &[BeadEventStreamWire],
    issue_id: &str,
    request: &BeadUnreadChangesRequestWire,
) -> Result<BeadUnreadChangesWire, BeadError> {
    let owner = resolve_owner(&request.session);
    let mut issues = BTreeMap::new();
    let mut event_ids = Vec::new();
    let mut changes = Vec::new();
    // The snooze or wake event whose bookkeeping note comes next.
    let mut snooze: Option<&BeadEventRecordWire> = None;

    for event in merge_stream_events(streams) {
        if event.issue_id != issue_id {
            apply_event(&mut issues, event)?;
            continue;
        }
        let before = needs_prior_state(event.operation)
            .then(|| issues.get(issue_id).cloned())
            .flatten();
        apply_event(&mut issues, event)?;
        event_ids.push(event.event_id.clone());

        if matches!(
            event.operation,
            BeadEventOperationWire::TaskSnoozed
                | BeadEventOperationWire::TaskSnoozeWoken
        ) {
            snooze = Some(event);
            continue;
        }
        if snooze.take().is_some_and(|snooze| {
            event.operation == BeadEventOperationWire::NoteAppended
                && event.timestamp == snooze.timestamp
                && event.actor == snooze.actor
        }) {
            continue;
        }
        let Some((kind, fields)) =
            classify(event, before.as_ref(), issues.get(issue_id))
        else {
            continue;
        };
        let origin = effective_origin(event);
        let actor = acting_actor(event);
        let own = origin == BeadEventOriginWire::Agent
            && actor.is_some_and(|actor| {
                match_member_index(actor, &request.session, owner.as_ref())
                    .is_some()
            });
        if own
            || !must_read_origin(origin, request.other_agents)
            || request.seen_ids.contains(&event.event_id)
        {
            continue;
        }
        changes.push(BeadChangeWire {
            event_id: event.event_id.clone(),
            kind,
            fields,
            origin,
            actor: actor.map(str::to_string),
            timestamp: event.timestamp.clone(),
        });
    }

    if event_ids.is_empty() {
        return Err(BeadError::validation(format!(
            "Issue not found: {issue_id}"
        )));
    }
    if !issues.contains_key(issue_id) {
        changes.clear();
    }
    Ok(BeadUnreadChangesWire {
        schema_version: BEAD_CHANGES_WIRE_SCHEMA_VERSION,
        issue_id: issue_id.to_string(),
        event_ids,
        changes,
    })
}

/// Whether classifying this operation compares the bead before and after.
fn needs_prior_state(operation: BeadEventOperationWire) -> bool {
    matches!(
        operation,
        BeadEventOperationWire::IssueUpdated
            | BeadEventOperationWire::IssueOpened
    )
}

/// The must-read kind and changed fields of one event, or `None`.
///
/// Every operation is listed so that a new one has to be placed here.
fn classify(
    event: &BeadEventRecordWire,
    before: Option<&IssueWire>,
    after: Option<&IssueWire>,
) -> Option<(BeadChangeKindWire, Vec<String>)> {
    let kind = match event.operation {
        BeadEventOperationWire::NoteAppended => BeadChangeKindWire::NoteAdded,
        BeadEventOperationWire::NoteEdited => BeadChangeKindWire::NoteEdited,
        BeadEventOperationWire::NoteRemoved => BeadChangeKindWire::NoteRemoved,
        BeadEventOperationWire::IssueClosed => match &event.payload {
            BeadEventPayloadWire::IssueClosed {
                resolution: Some(BeadResolutionWire::Canceled),
                ..
            } => BeadChangeKindWire::Canceled,
            _ => BeadChangeKindWire::Closed,
        },
        BeadEventOperationWire::IssueUpdated
        | BeadEventOperationWire::IssueOpened => {
            let (before, after) = (before?, after?);
            let fields = changed_must_read_fields(before, after);
            // Compare states rather than trust the operation: moving an
            // in-progress bead back to open is a claim change, not a reopen.
            let kind = match (closed_kind(before), closed_kind(after)) {
                (Some(_), None) => BeadChangeKindWire::Reopened,
                (from, Some(to)) if from != Some(to) => to,
                _ if fields.is_empty() => return None,
                _ => BeadChangeKindWire::FieldsEdited,
            };
            return Some((kind, fields));
        }
        // The host records this while undoing its own failed completion.
        BeadEventOperationWire::CompletionFailureRecovered
        | BeadEventOperationWire::IssueCreated
        | BeadEventOperationWire::IssueRemoved
        | BeadEventOperationWire::DependencyAdded
        | BeadEventOperationWire::DependencyRemoved
        | BeadEventOperationWire::ReferenceAdded
        | BeadEventOperationWire::ReferenceRemoved
        | BeadEventOperationWire::LinkAdded
        | BeadEventOperationWire::LinkRemoved
        | BeadEventOperationWire::ReadyMarked
        | BeadEventOperationWire::ReadyUnmarked
        | BeadEventOperationWire::EpicWorkPreclaimed
        | BeadEventOperationWire::TaskPlusOneRecorded
        | BeadEventOperationWire::TaskSnoozed
        | BeadEventOperationWire::TaskSnoozeCanceled
        | BeadEventOperationWire::TaskSnoozeWoken
        | BeadEventOperationWire::ReturnRecorded
        // A follower's own record of its run, also when a person saves it.
        | BeadEventOperationWire::ContributionRecorded => return None,
    };
    Some((kind, Vec::new()))
}

fn closed_kind(issue: &IssueWire) -> Option<BeadChangeKindWire> {
    if issue.status != StatusWire::Closed {
        return None;
    }
    Some(match issue.resolution {
        Some(BeadResolutionWire::Canceled) => BeadChangeKindWire::Canceled,
        _ => BeadChangeKindWire::Closed,
    })
}

/// Fields whose text the agent works from.
///
/// `notes` changes here only through an update written before notes became
/// their own events.
fn changed_must_read_fields(
    before: &IssueWire,
    after: &IssueWire,
) -> Vec<String> {
    [
        ("title", before.title != after.title),
        ("description", before.description != after.description),
        ("design", before.design != after.design),
        ("notes", before.notes != after.notes),
        (
            "task_type_fields",
            before.task_type_fields != after.task_type_fields,
        ),
    ]
    .into_iter()
    .filter(|(_, changed)| *changed)
    .map(|(field, _)| field.to_string())
    .collect()
}

/// The recorded origin, else `agent` for a valid agent name and `human`
/// for anything else.
fn effective_origin(event: &BeadEventRecordWire) -> BeadEventOriginWire {
    event.origin.unwrap_or_else(|| {
        if validate_agent_name(event.actor.trim()).is_ok() {
            BeadEventOriginWire::Agent
        } else {
            BeadEventOriginWire::Human
        }
    })
}

fn must_read_origin(origin: BeadEventOriginWire, other_agents: bool) -> bool {
    match origin {
        BeadEventOriginWire::Human | BeadEventOriginWire::Bridge => true,
        BeadEventOriginWire::Agent => other_agents,
        BeadEventOriginWire::Host => false,
    }
}

/// Who really made the change, when the event says.
///
/// Before origins existed, updates, opens and closes stored the bead's
/// creator as the actor. Trusting that name would hide a person's edit from
/// an agent working on a bead it created itself. `closed_by` was the first
/// honest record of a closer.
fn acting_actor(event: &BeadEventRecordWire) -> Option<&str> {
    if let BeadEventPayloadWire::IssueClosed {
        closed_by: Some(closed_by),
        ..
    } = &event.payload
    {
        return Some(closed_by.trim());
    }
    let names_creator = event.origin.is_none()
        && matches!(
            event.operation,
            BeadEventOperationWire::IssueUpdated
                | BeadEventOperationWire::IssueOpened
                | BeadEventOperationWire::IssueClosed
        );
    let actor = event.actor.trim();
    (!names_creator && !actor.is_empty()).then_some(actor)
}
