//! Repository identity is shared by catalog discovery and apply-time facts.
//! All paths and provider identities are supplied by the host.

use std::path::Path;

use super::plan::{blocker, fold_ref};
use super::wire::{
    ConfiguredProjectRecordWire, ProjectOnboardingBlockerWire,
    ProjectOnboardingMatchInputWire, ProjectOnboardingMatchWire,
    ProjectOnboardingTargetWire, BLOCKER_CHECKOUT_CONFLICT,
    PROJECT_ONBOARDING_WIRE_SCHEMA_VERSION, PROJECT_STATE_SIBLING,
};
use super::ProjectOnboardingError;

pub(super) fn is_registration(record: &ConfiguredProjectRecordWire) -> bool {
    !record.system_managed
        && record.project.state != PROJECT_STATE_SIBLING
        && fold_ref(&record.project.key) != "home"
}

/// Provider identities are canonical. GitHub owner/repo is case-insensitive,
/// but a bare Git identity contains a possibly case-sensitive absolute path.
pub(super) fn same_identity(
    target: &ProjectOnboardingTargetWire,
    identity: &str,
) -> bool {
    if target.workflow_type == "gh" {
        target.identity_key.eq_ignore_ascii_case(identity)
    } else {
        target.identity_key == identity
    }
}

pub(super) fn complete_target(target: &ProjectOnboardingTargetWire) -> bool {
    [
        &target.workflow_type,
        &target.identity_key,
        &target.repo_ref,
        &target.project_key_base,
        &target.checkout_dir,
    ]
    .iter()
    .all(|field| !field.trim().is_empty())
}

/// Check all claims before returning an index. In particular, neither a
/// guessed github.com origin nor a basename may outvote an observed origin.
pub(super) fn matching_record(
    target: &ProjectOnboardingTargetWire,
    records: &[ConfiguredProjectRecordWire],
) -> Result<Option<usize>, ProjectOnboardingBlockerWire> {
    let conflict = |reason: String| {
        blocker(
            BLOCKER_CHECKOUT_CONFLICT,
            format!("{}: {reason}", target.repo_ref),
            "Check the repository, provider and checkout origin before retrying.",
        )
    };
    if !complete_target(target) {
        return Err(conflict("incomplete provider target".into()));
    }
    let key = fold_ref(&target.project_key_base);
    let mut found: Option<usize> = None;
    for (index, record) in records.iter().enumerate() {
        if !is_registration(record) {
            continue;
        }
        let project = &record.project;
        let same_key = fold_ref(&project.key) == key;
        let same_path = record.workspace_dir.as_deref().is_some_and(|path| {
            !path.is_empty()
                && Path::new(path) == Path::new(&target.checkout_dir)
        });
        let origin = record.origin_identity.as_deref();
        let matches_origin = origin.is_some_and(|id| same_identity(target, id));
        if !same_key && !same_path && !matches_origin {
            continue;
        }
        let provider = record.workflow_type.as_deref().unwrap_or_default();
        if !provider.is_empty() && provider != target.workflow_type {
            return Err(conflict(format!(
                "+{} uses provider {provider}, expected {}",
                project.name, target.workflow_type
            )));
        }
        if let Some(id) = origin {
            if !matches_origin {
                let actual = if id.is_empty() {
                    "an unrecognized origin"
                } else {
                    id
                };
                return Err(conflict(format!(
                    "+{} points to {actual}, expected {}",
                    project.name, target.identity_key
                )));
            }
        } else if same_key && !same_path && record.launchable {
            return Err(conflict(format!(
                "+{} has a different checkout and no verified origin",
                project.name
            )));
        }
        if let Some(other) = found {
            return Err(conflict(format!(
                "both +{} and +{} claim this repository",
                records[other].project.name, project.name
            )));
        }
        found = Some(index);
    }
    Ok(found)
}

/// Select the record to pass to the planner. This intentionally has no
/// automatic-add policy: manual add can repair or re-enable a registration.
pub fn match_project_onboarding_record(
    input: &ProjectOnboardingMatchInputWire,
) -> Result<ProjectOnboardingMatchWire, ProjectOnboardingError> {
    ProjectOnboardingError::check_schema(input.schema_version)?;
    let (record_index, blocker) =
        match matching_record(&input.target, &input.records) {
            Ok(index) => (index, None),
            Err(problem) => (None, Some(problem)),
        };
    Ok(ProjectOnboardingMatchWire {
        schema_version: PROJECT_ONBOARDING_WIRE_SCHEMA_VERSION,
        record_index,
        blocker,
    })
}
