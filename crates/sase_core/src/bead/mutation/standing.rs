//! Standing lifecycle operations. Every decision (including retries) reads
//! the same locked view that will commit the ordinary bead events.

use super::close_remove::run_close;
use super::create::run_create;
use super::dependencies::run_add_dependency;
use super::mutation_wire::{
    BeadCreateRequestWire, BeadMutationOutcomeWire,
    BeadRecordReturnRequestWire, BeadUpdateFieldsWire,
};
use super::notes_update::{
    apply_update_fields, event_fields_from_update_fields,
};
use super::return_record::stage_return;
use super::reviewed_verdict::{check_fields_absent, check_fields_kept};
use super::runner::{run_mutation, MutationStep};
use super::store::{now_utc, outcome};
use super::view::MutationView;
use crate::bead::events::{
    BeadEventOperationWire as Op, BeadEventOriginWire as Origin,
    BeadEventPayloadWire as Payload,
};
use crate::bead::standing::{
    require_person, BeadRunVerdictWire, BeadSettleRunRequestWire,
    BeadStartRunRequestWire, EVIDENCE, ITEM, JOB_RUN_REF_PREFIX, MISSED_ITEMS,
    PAUSED_AT, PAUSED_REASON, RESUMED_AT, RUN_TASK_TYPE, STANDING_REF_PREFIX,
    VERDICT,
};
use crate::bead::wire::{
    normalize_creation_reason, BeadError, IssueTypeWire, IssueWire, StatusWire,
};
use crate::bead::works_on::{BeadWorksOnWire, BEAD_WORKS_ON_CLOSE_NEVER};
use std::path::Path;

type Step = Result<MutationStep<BeadMutationOutcomeWire>, BeadError>;

fn check_standing(issue: &IssueWire) -> Result<(), BeadError> {
    if !issue.is_standing_task() {
        return Err(BeadError::validation(format!(
            "{} is not a standing task",
            issue.id
        )));
    }
    if issue.status == StatusWire::Closed {
        return Err(BeadError::validation(format!(
            "standing task {} is closed",
            issue.id
        )));
    }
    Ok(())
}

/// Applies to *any* task working on a standing bead, including bridge runs.
/// The dependency may not exist yet, so check works_on directly.
fn check_start(
    view: &MutationView,
    task: &IssueWire,
    close: &str,
    ready: bool,
    own_id: Option<&str>,
    requester: Option<&str>,
) -> Result<(), BeadError> {
    check_standing(task)?;
    if close != BEAD_WORKS_ON_CLOSE_NEVER {
        return Err(BeadError::validation(format!(
            "works_on close must be never for standing task {}",
            task.id
        )));
    }
    if task.is_standing_paused() {
        return Err(BeadError::validation(format!(
            "standing task {} is paused; run `sase standing resume {}`",
            task.id, task.id
        )));
    }
    for other in view.unfinished_runs(&task.id)? {
        if Some(other.id.as_str()) == own_id {
            continue;
        }
        if other.status == StatusWire::Ready {
            if ready && requester == Some(other.created_by.as_str()) {
                return Err(BeadError::conflict(format!(
                    "{} already requested run {} on {}",
                    other.created_by, other.id, task.id
                )));
            }
        } else if !ready {
            return Err(BeadError::conflict(format!(
                "standing task {} already has open run {}",
                task.id, other.id
            )));
        }
    }
    Ok(())
}

fn valid_ref(value: &str, prefix: &str) -> bool {
    value.strip_prefix(prefix).is_some_and(|key| {
        !key.is_empty() && !key.contains(char::is_whitespace)
    })
}

pub(super) fn validate_create(
    view: &MutationView,
    issue: &IssueWire,
) -> Result<(), BeadError> {
    check_fields_absent(issue)?;
    if issue.is_standing_task() {
        if view.origin() == Some(Origin::Agent) {
            return Err(BeadError::validation(
                "an agent cannot create a standing task",
            ));
        }
        if !valid_ref(&issue.external_ref, STANDING_REF_PREFIX) {
            return Err(BeadError::validation(
                "standing tasks require external_ref standing:<key>",
            ));
        }
        if issue.works_on.is_some()
            || !issue.assignee.is_empty()
            || issue.close_on_delegated_child
        {
            return Err(BeadError::validation("standing tasks cannot be assigned, delegated or work on another bead"));
        }
        if [PAUSED_AT, PAUSED_REASON, RESUMED_AT]
            .iter()
            .any(|key| issue.task_type_fields.contains_key(*key))
        {
            return Err(BeadError::validation(
                "use sase standing pause or resume to change pause state",
            ));
        }
    }
    if issue.is_run_task() {
        if issue.works_on.is_none()
            || !valid_ref(&issue.external_ref, JOB_RUN_REF_PREFIX)
        {
            return Err(BeadError::validation(
                "run tasks require works_on and external_ref job-run:<id>",
            ));
        }
        if issue.task_type_fields.contains_key(VERDICT)
            || !issue.assignee.is_empty()
            || issue.close_on_delegated_child
        {
            return Err(BeadError::validation(
                "new runs cannot be assigned, delegated or have a verdict",
            ));
        }
        if view.origin() == Some(Origin::Agent)
            && issue.status != StatusWire::Ready
        {
            return Err(BeadError::validation(
                "an agent may only request a ready run",
            ));
        }
    }
    if let Some(link) = &issue.works_on {
        let named = view.get(&link.bead_id)?;
        if named.is_standing_task() || issue.is_run_task() {
            check_start(
                view,
                &named,
                &link.close,
                issue.status == StatusWire::Ready,
                None,
                (view.origin() == Some(Origin::Agent))
                    .then_some(issue.created_by.as_str()),
            )?;
        }
    }
    Ok(())
}

/// Older or bridge-owned runs use other task types. Keep their usual
/// lifecycle, but never let a transition out of ready or closed take
/// a slot already occupied by another run.
pub(super) fn linked_standing(
    view: &MutationView,
    issue: &IssueWire,
) -> Result<Option<IssueWire>, BeadError> {
    let Some(named) = issue.works_on_id() else {
        return Ok(None);
    };
    match view.get(named) {
        Ok(task) => Ok(task.is_standing_task().then_some(task)),
        Err(error) if error.kind == "not_found" => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) fn check_reopen(
    view: &MutationView,
    issue: &IssueWire,
) -> Result<(), BeadError> {
    if issue.is_standing_task() {
        return require_person(view.origin(), "reopen", &issue.id);
    }
    if issue.is_run_task() {
        // A completed job ID is final. A ready run must be promoted under
        // the same checks as a new start.
        return issue.require_ordinary_task_lifecycle();
    }
    if let (Some(link), Some(task)) =
        (&issue.works_on, linked_standing(view, issue)?)
    {
        check_start(view, &task, &link.close, false, Some(&issue.id), None)?;
    }
    Ok(())
}

pub(super) fn check_update(
    view: &MutationView,
    old: &IssueWire,
    new: &IssueWire,
) -> Result<(), BeadError> {
    check_fields_kept(old, new)?;
    if old.is_standing_task() || old.is_run_task() {
        if old.assignee != new.assignee || old.external_ref != new.external_ref
        {
            return Err(BeadError::validation("standing tasks and runs have a fixed identity and cannot be assigned"));
        }
        let protected: &[&str] = if old.is_standing_task() {
            &[PAUSED_AT, PAUSED_REASON, RESUMED_AT]
        } else {
            &[VERDICT]
        };
        if protected.iter().any(|key| {
            old.task_type_fields.get(*key) != new.task_type_fields.get(*key)
        }) {
            return Err(BeadError::validation(
                "use the standing lifecycle to pause, resume or settle",
            ));
        }
        if old.status != new.status {
            match new.status {
                StatusWire::Closed => {
                    old.check_close_origin(view.origin())?;
                    if old.is_run_task() {
                        return Err(BeadError::validation("use bead close or settle to release the run's hold"));
                    }
                }
                StatusWire::Open => check_reopen(view, old)?,
                _ => old.require_ordinary_task_lifecycle()?,
            }
        }
    } else if old.status != new.status && old.works_on.is_some() {
        if new.status == StatusWire::Closed {
            if linked_standing(view, old)?.is_some() {
                return Err(BeadError::validation(
                    "use bead close to release the run's hold",
                ));
            }
        } else if new.status != StatusWire::Ready
            && matches!(old.status, StatusWire::Closed | StatusWire::Ready)
        {
            check_reopen(view, old)?;
        }
    }
    Ok(())
}

/// Use ordinary IssueUpdated events, including when applying a pause in a
/// larger settlement. A cache decline must discard every staged event.
pub(super) fn stage_update(
    view: &mut MutationView,
    issue: &mut IssueWire,
    fields: BeadUpdateFieldsWire,
    now: &str,
    actor: &str,
) -> Result<bool, BeadError> {
    let event = event_fields_from_update_fields(&fields)?;
    apply_update_fields(issue, fields, now)?;
    issue.updated_at = now.to_string();
    issue.validate()?;
    view.stage_issue(issue.clone());
    Ok(view
        .stage_event(
            &issue.id,
            Op::IssueUpdated,
            Payload::IssueUpdated { fields: event },
            now,
            actor,
        )?
        .is_some())
}

pub(super) fn unchanged(operation: &str, issue: IssueWire) -> Step {
    let mut result = outcome(operation, false, Vec::new());
    result.unchanged_ids.push(issue.id.clone());
    result.issue = Some(issue);
    Ok(MutationStep::Done(result))
}

pub(super) fn commit_one(
    view: &mut MutationView,
    operation: &str,
    issue: IssueWire,
) -> Step {
    let Some(mut rows) = view.commit(std::slice::from_ref(&issue.id))? else {
        return Ok(MutationStep::NeedsReplay);
    };
    let mut result = outcome(operation, true, vec![issue.id]);
    result.issue = rows.pop();
    Ok(MutationStep::Done(result))
}

pub fn pause_standing_task(
    beads_dir: &Path,
    issue_id: &str,
    reason: &str,
    now: Option<String>,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    change_pause(beads_dir, issue_id, Some(reason), now)
}

pub fn resume_standing_task(
    beads_dir: &Path,
    issue_id: &str,
    now: Option<String>,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    change_pause(beads_dir, issue_id, None, now)
}

fn change_pause(
    beads_dir: &Path,
    issue_id: &str,
    reason: Option<&str>,
    now: Option<String>,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    let op = if reason.is_some() { "pause" } else { "resume" };
    run_mutation(beads_dir, op, |view| {
        let mut task = view.get(&view.resolve(issue_id)?)?;
        check_standing(&task)?;
        if reason.is_none() || view.origin() != Some(Origin::Host) {
            require_person(view.origin(), op, &task.id)?;
        }
        let now = now.clone().unwrap_or_else(now_utc);
        let actor = view.config()?.owner.clone();
        if reason.is_some() && task.is_standing_paused() {
            return unchanged(op, task);
        }
        if !stage_pause(view, &mut task, reason, &now, &actor)? {
            return Ok(MutationStep::NeedsReplay);
        }
        commit_one(view, op, task)
    })
}

fn stage_pause(
    view: &mut MutationView,
    task: &mut IssueWire,
    reason: Option<&str>,
    now: &str,
    actor: &str,
) -> Result<bool, BeadError> {
    let mut fields = task.task_type_fields.clone();
    if let Some(reason) = reason {
        if reason.trim().is_empty() {
            return Err(BeadError::validation("a pause needs a reason"));
        }
        fields.insert(PAUSED_AT.into(), now.to_string());
        fields.insert(PAUSED_REASON.into(), reason.trim().to_string());
    } else {
        // Explicit resume resets the misses even before an automatic pause.
        fields.remove(PAUSED_AT);
        fields.remove(PAUSED_REASON);
        fields.insert(RESUMED_AT.into(), now.to_string());
    }
    stage_update(
        view,
        task,
        BeadUpdateFieldsWire {
            task_type_fields: Some(fields),
            ..Default::default()
        },
        now,
        actor,
    )
}

pub fn start_standing_run(
    beads_dir: &Path,
    request: BeadStartRunRequestWire,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    let reason = normalize_creation_reason(request.creation_reason.as_deref())?;
    if (request.ready && request.request_id.is_some())
        || !valid_ref(&request.external_ref, JOB_RUN_REF_PREFIX)
    {
        return Err(BeadError::validation("a start needs a job-run:<id> and cannot both request and promote a run"));
    }
    run_mutation(beads_dir, "standing_start", |view| {
        let task = view.get(&view.resolve(&request.standing_id)?)?;
        let agent = view.origin() == Some(Origin::Agent);
        if agent && !request.ready {
            return Err(BeadError::validation(
                "an agent may only request a ready run",
            ));
        }
        let fields = [
            (ITEM.to_string(), request.item.clone()),
            (EVIDENCE.to_string(), request.evidence.clone()),
        ]
        .into();
        let by_ref = view.external_ref_owner(&request.external_ref)?;
        let existing = if let Some(id) = &request.request_id {
            let run = view.get(&view.resolve(id)?)?;
            if by_ref.as_ref().is_some_and(|owner| owner.id != run.id)
                || (run.status != StatusWire::Ready && by_ref.is_none())
            {
                return Err(BeadError::conflict(format!(
                    "{} cannot be promoted for {}",
                    run.id, request.external_ref
                )));
            }
            Some(run)
        } else {
            by_ref
        };
        let Some(mut run) = existing else {
            let create = BeadCreateRequestWire {
                title: request.title.clone(),
                issue_type: IssueTypeWire::Task,
                size: Some(request.size.clone()),
                task_type: Some(RUN_TASK_TYPE.into()),
                task_type_fields: fields,
                works_on: Some(BeadWorksOnWire {
                    bead_id: task.id.clone(),
                    close: BEAD_WORKS_ON_CLOSE_NEVER.into(),
                }),
                external_ref: request.external_ref.clone(),
                created_by: request.created_by.clone(),
                now: request.now.clone(),
                ..Default::default()
            };
            let status = if request.ready {
                StatusWire::Ready
            } else {
                StatusWire::Open
            };
            return match run_create(view, &create, reason.clone(), status)? {
                MutationStep::NeedsReplay => Ok(MutationStep::NeedsReplay),
                MutationStep::Done(mut result) => {
                    result.operation = "standing_start".into();
                    Ok(MutationStep::Done(result))
                }
            };
        };
        let Some(link) = run
            .works_on
            .as_ref()
            .filter(|link| run.is_run_task() && link.bead_id == task.id)
        else {
            return Err(BeadError::conflict(format!(
                "{} is not a run on {}",
                run.id, task.id
            )));
        };
        check_start(
            view,
            &task,
            &link.close,
            request.ready,
            Some(&run.id),
            None,
        )?;
        if request.ready || run.status != StatusWire::Ready {
            // Includes a settled job ID: never run it twice.
            return unchanged("standing_start", run);
        }
        let now = request.now.clone().unwrap_or_else(now_utc);
        let actor = view.config()?.owner.clone();
        if !stage_update(
            view,
            &mut run,
            BeadUpdateFieldsWire {
                status: Some("open".into()),
                external_ref: Some(request.external_ref.clone()),
                task_type_fields: Some(fields),
                ..Default::default()
            },
            &now,
            &actor,
        )? {
            return Ok(MutationStep::NeedsReplay);
        }
        commit_one(view, "standing_start", run)
    })
}

/// Resolve by durable job identity *after* publication. A pre-publication
/// bead number might now belong to another task.
pub fn hold_standing_run(
    beads_dir: &Path,
    external_ref: &str,
    now: Option<String>,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    run_mutation(beads_dir, "standing_hold", |view| {
        let run = view.external_ref_owner(external_ref)?.ok_or_else(|| {
            BeadError::validation(format!("no run for {external_ref}"))
        })?;
        let link = run
            .works_on
            .as_ref()
            .filter(|_| run.is_run_task() && run.status == StatusWire::Open)
            .ok_or_else(|| {
                BeadError::validation(format!("{} is not an open run", run.id))
            })?;
        let task = view.get(&link.bead_id)?;
        check_start(view, &task, &link.close, false, Some(&run.id), None)?;
        if task
            .dependencies
            .iter()
            .any(|dep| dep.depends_on_id == run.id)
        {
            return unchanged("standing_hold", run);
        }
        match run_add_dependency(view, &task.id, &run.id, now.clone())? {
            MutationStep::NeedsReplay => Ok(MutationStep::NeedsReplay),
            MutationStep::Done(mut result) => {
                result.operation = "standing_hold".into();
                result.issue = Some(run);
                Ok(MutationStep::Done(result))
            }
        }
    })
}

/// Runs closed by a person or a bridge release their holds too. An ordinary
/// (non-standing) delivery keeps its dependency as before.
pub(super) fn release_hold(
    view: &mut MutationView,
    run: &IssueWire,
    pause_reason: Option<&str>,
    now: &str,
    actor: &str,
) -> Result<MutationStep<Option<String>>, BeadError> {
    let Some(mut task) = linked_standing(view, run)? else {
        return Ok(MutationStep::Done(None));
    };
    let mut changed = false;
    if let Some(index) = task
        .dependencies
        .iter()
        .position(|dep| dep.depends_on_id == run.id)
    {
        let dependency = task.dependencies.remove(index);
        view.stage_issue(task.clone());
        if view
            .stage_event(
                &task.id,
                Op::DependencyRemoved,
                Payload::DependencyRemoved { dependency },
                now,
                actor,
            )?
            .is_none()
        {
            return Ok(MutationStep::NeedsReplay);
        }
        changed = true;
    }
    if let Some(reason) = pause_reason.filter(|_| {
        task.status != StatusWire::Closed && !task.is_standing_paused()
    }) {
        if !stage_pause(view, &mut task, Some(reason), now, actor)? {
            return Ok(MutationStep::NeedsReplay);
        }
        changed = true;
    }
    Ok(MutationStep::Done(changed.then_some(task.id)))
}

/// Return the missed items to record, one per line, when they are only a part
/// of what the run worked on.
fn partly_missed(
    run: &IssueWire,
    request: &BeadSettleRunRequestWire,
) -> Result<Option<String>, BeadError> {
    let missed = &request.missed_items;
    if missed.is_empty() {
        return Ok(None);
    }
    let items: Vec<&str> = run
        .task_type_fields
        .get(ITEM)
        .map(|items| items.lines().collect())
        .unwrap_or_default();
    if request.verdict != BeadRunVerdictWire::Missed
        || missed.iter().any(|item| !items.contains(&item.as_str()))
    {
        return Err(BeadError::validation(format!(
            "only a missed run may name missed items, and only items of {}",
            run.id
        )));
    }
    let partly = items.iter().any(|item| !missed.iter().any(|m| m == item));
    Ok(partly.then(|| missed.join("\n")))
}

pub fn settle_standing_run(
    beads_dir: &Path,
    run_id: &str,
    request: BeadSettleRunRequestWire,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    run_mutation(beads_dir, "standing_settle", |view| {
        let mut run = view.get(&view.resolve(run_id)?)?;
        let Some(named) = run.works_on_id().filter(|_| run.is_run_task())
        else {
            return Err(BeadError::validation(format!(
                "{} is not a standing run",
                run.id
            )));
        };
        let task = view.get(named)?;
        if !task.is_standing_task() {
            return Err(BeadError::validation(format!(
                "{named} is not a standing task"
            )));
        }
        run.check_close_origin(view.origin())?;
        if request.pause_reason.is_some() && view.origin() != Some(Origin::Host)
        {
            require_person(view.origin(), "pause", named)?;
        }
        let verdict = request.verdict.as_str();
        if run.status == StatusWire::Closed {
            if run
                .task_type_fields
                .get(VERDICT)
                .is_some_and(|value| value == verdict)
            {
                return unchanged("standing_settle", run);
            }
            return Err(BeadError::conflict(format!(
                "{} already closed without verdict {verdict}",
                run.id
            )));
        }
        if run.status == StatusWire::Ready
            && request.verdict != BeadRunVerdictWire::AlreadyTrue
        {
            return Err(BeadError::validation(
                "cannot settle a pending request before approval",
            ));
        }
        let now = request.now.clone().unwrap_or_else(now_utc);
        let actor = request
            .recorded_by
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&view.config()?.owner)
            .to_owned();
        let (outcome, resolution) = request.verdict.result();
        let record = BeadRecordReturnRequestWire {
            outcome,
            summary: request.summary.clone(),
            verify: request.verify.clone(),
            evidence: request.evidence.clone(),
            no_evidence: request.no_evidence.clone(),
            recorded_by: Some(actor.clone()),
            now: Some(now.clone()),
            ..Default::default()
        };
        let mut fields = run.task_type_fields.clone();
        fields.insert(VERDICT.to_string(), verdict.to_string());
        if let Some(missed) = partly_missed(&run, &request)? {
            fields.insert(MISSED_ITEMS.to_string(), missed);
        }
        if !stage_update(
            view,
            &mut run,
            BeadUpdateFieldsWire {
                task_type_fields: Some(fields),
                ..Default::default()
            },
            &now,
            &actor,
        )? || !stage_return(view, &mut run, record)?
        {
            return Ok(MutationStep::NeedsReplay);
        }
        let reason = match request.verdict {
            BeadRunVerdictWire::Interrupted
            | BeadRunVerdictWire::AlreadyTrue => {
                Some(request.summary.trim().to_string())
            }
            _ => None,
        };
        match run_close(
            view,
            std::slice::from_ref(&run.id),
            reason,
            Some(resolution),
            false,
            None,
            Some(actor),
            Some(now),
            None,
            None,
            false,
            request.pause_reason.as_deref(),
        )? {
            MutationStep::NeedsReplay => Ok(MutationStep::NeedsReplay),
            MutationStep::Done(mut result) => {
                result.operation = "standing_settle".into();
                result.issue = result.issues.first().cloned();
                Ok(MutationStep::Done(result))
            }
        }
    })
}
