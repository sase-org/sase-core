use super::mutation_wire::BeadMutationOutcomeWire;
use super::mutation_wire::BeadRecordReturnRequestWire;
use super::runner::run_mutation;
use super::runner::MutationStep;
use super::store::now_utc;
use super::store::outcome;
use super::view::MutationView;
use crate::artifact_ref::parse_artifact_ref_canonical;
use crate::bead::events::BeadEventOperationWire;
use crate::bead::events::BeadEventPayloadWire;
use crate::bead::wire::BeadError;
use crate::bead::wire::BeadReturnWire;
use crate::bead::wire::StatusWire;
use crate::bead::wire::BEAD_RETURN_WIRE_SCHEMA_VERSION;
use std::path::Path;

pub fn record_bead_return(
    beads_dir: &Path,
    issue_id: &str,
    request: BeadRecordReturnRequestWire,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    run_mutation(beads_dir, "return", |view| {
        run_record_return(view, issue_id, request.clone())
    })
}

fn run_record_return(
    view: &mut MutationView,
    issue_id: &str,
    request: BeadRecordReturnRequestWire,
) -> Result<MutationStep<BeadMutationOutcomeWire>, BeadError> {
    let resolved_id = view.resolve(issue_id)?;
    let mut issue = view.get(&resolved_id)?;
    if issue.status == StatusWire::Closed {
        return Err(BeadError::validation(format!(
            "cannot record a return on a closed bead {resolved_id}: reopen it with `sase bead open {resolved_id}` first"
        )));
    }
    if !stage_return(view, &mut issue, request)? {
        return Ok(MutationStep::NeedsReplay);
    }
    let Some(mut rows) = view.commit(std::slice::from_ref(&issue.id))? else {
        return Ok(MutationStep::NeedsReplay);
    };
    let issue = rows.pop().expect("one return row");
    let mut result = outcome("return", true, vec![resolved_id]);
    result.issue = Some(issue);
    Ok(MutationStep::Done(result))
}

/// Stage the validated return without committing, so settlement can
/// append its verdict and close in the same mutation. False asks for replay.
pub(super) fn stage_return(
    view: &mut MutationView,
    issue: &mut crate::bead::wire::IssueWire,
    request: BeadRecordReturnRequestWire,
) -> Result<bool, BeadError> {
    let owner = view.config()?.owner.clone();
    let recorded_by = request
        .recorded_by
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| owner.clone());
    if recorded_by.trim().is_empty() {
        return Err(BeadError::validation(
            "bead return recorded_by cannot be empty or blank",
        ));
    }
    let recorded_at = request.now.clone().unwrap_or_else(now_utc);
    let run = request
        .run
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    let return_record = BeadReturnWire {
        schema_version: BEAD_RETURN_WIRE_SCHEMA_VERSION,
        outcome: request.outcome.clone(),
        summary: request.summary.trim().to_string(),
        verify: request.verify.trim().to_string(),
        evidence: request.evidence.clone(),
        no_evidence: request.no_evidence.clone().map(|value| {
            let trimmed = value.trim().to_string();
            trimmed
        }),
        answer_digest: request.answer_digest.clone(),
        recorded_by: recorded_by.clone(),
        recorded_at: recorded_at.clone(),
        run: run.clone(),
    };
    // Normalize an explicit blank `no_evidence` to None so the XOR check
    // reports the precise blank-reason error instead of a generic shape
    // error. A whitespace-only reason still fails validation below.
    let mut return_record = return_record;
    if return_record
        .no_evidence
        .as_deref()
        .is_some_and(|value| value.is_empty())
    {
        return_record.no_evidence = Some(String::new());
    }
    return_record.keep_answer_from(issue.return_record.as_ref());
    return_record.validate()?;
    for evidence in &return_record.evidence {
        validate_new_evidence_kind("bead return evidence", evidence)?;
    }
    issue.return_record = Some(return_record.clone());
    issue.updated_at = recorded_at.clone();
    issue.validate()?;
    view.stage_issue(issue.clone());
    let Some(_) = view.stage_event(
        &issue.id,
        BeadEventOperationWire::ReturnRecorded,
        BeadEventPayloadWire::ReturnRecorded {
            return_record: return_record.clone(),
        },
        &recorded_at,
        &recorded_by,
    )?
    else {
        return Ok(false);
    };
    Ok(true)
}

/// Validate one evidence ref on a **new** record. `owner` names the record in
/// errors.
///
/// Old events keep loading through the permissive wire bounds (length and
/// whitespace only), so this kind check runs only on the
/// record path. It accepts exactly the parent design's kinds, verified
/// locally with no fetching:
/// - a bare commit SHA (`7..=40` lowercase hex, via the core `stitch:` SHA
///   syntax),
/// - a SASE reference (including provider document kinds) via
///   `parse_artifact_ref_canonical`,
/// - an `https://` URL with a non-empty host.
pub(super) fn validate_new_evidence_kind(
    owner: &str,
    value: &str,
) -> Result<(), BeadError> {
    if let Some(rest) = value.strip_prefix("https://") {
        let host_end =
            rest.find(['/', '?', '#'].as_slice()).unwrap_or(rest.len());
        let host = &rest[..host_end];
        if host.is_empty() {
            return Err(BeadError::validation(format!(
                "{owner} URL must have a host: {value:?}"
            )));
        }
        return Ok(());
    }
    if value.contains("://") {
        return Err(BeadError::validation(format!(
            "{owner} URL must use https:// with a host, not another scheme: {value:?}"
        )));
    }
    // Bare SHAs carry no kind separator. Reuse the core SHA syntax by
    // parsing through `stitch:`, which enforces the same 7-40 lowercase
    // hex rule without duplicating it. Values with a separator fall
    // through to the SASE reference path below.
    if !value.contains(':') && !value.contains('@') {
        let is_lower_hex = !value.is_empty()
            && value.bytes().all(|byte| {
                byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()
            });
        if value.len() >= 7 && value.len() <= 40 && is_lower_hex {
            parse_artifact_ref_canonical(&format!("stitch:{value}")).map_err(
                |_| {
                    BeadError::validation(format!(
                        "{owner} ref must be a commit SHA (7-40 lowercase hex), a SASE reference, or an https:// URL with a host: {value:?}"
                    ))
                },
            )?;
            return Ok(());
        }
    }
    parse_artifact_ref_canonical(value).map_err(|_| {
        BeadError::validation(format!(
            "{owner} ref must be a commit SHA (7-40 lowercase hex), a SASE reference, or an https:// URL with a host: {value:?}"
        ))
    })?;
    Ok(())
}
