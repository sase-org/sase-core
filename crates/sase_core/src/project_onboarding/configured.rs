//! Match configured projects in three passes: local registrations, projected
//! keys and names, then aliases. No pass awards a claim by config order.

use std::collections::BTreeSet;
use std::path::Path;

use super::matching::{
    complete_target, is_registration, matching_record, same_identity,
};
use super::plan::{blocker, fold_ref, occupied_refs, preview_key};
use super::wire::{
    AutomaticProjectAddInputWire, ConfiguredProjectEntryWire,
    ConfiguredProjectRowWire as Row,
    ConfiguredProjectStatusWire::{Conflict, Invalid, NotSetUp, Ready, Update},
    ConfiguredProjectsInputWire, ConfiguredProjectsWire,
    ProjectOnboardingMatchWire, ProjectOnboardingProjectFactsWire,
    ProjectOnboardingTargetWire, PROJECT_ONBOARDING_WIRE_SCHEMA_VERSION,
    PROJECT_STATE_DISABLED, PROJECT_STATE_ENABLED, REMOTE_FOUND,
};
use super::ProjectOnboardingError;
use crate::project_tag::is_tag_name;

impl Row {
    fn conflict(
        &mut self,
        message: impl Into<String>,
        hint: impl Into<String>,
    ) {
        self.status = Conflict;
        self.message = message.into();
        self.hint = hint.into();
    }

    fn applicable(&self) -> bool {
        !matches!(self.status, Invalid | Conflict)
    }
}

/// Match one batch against the same snapshot of local claims. Invalid
/// declarations stay in the response so callers can diagnose their tags.
pub fn match_configured_projects(
    input: &ConfiguredProjectsInputWire,
) -> Result<ConfiguredProjectsWire, ProjectOnboardingError> {
    ProjectOnboardingError::check_schema(input.schema_version)?;
    let projects: Vec<_> = input
        .records
        .iter()
        .filter(|record| is_registration(record))
        .map(|record| record.project.clone())
        .collect();
    let occupied = occupied_refs(&projects, None);
    let mut rows: Vec<_> = (0..input.entries.len())
        .map(|i| match_entry(input, i, &projects, &occupied))
        .collect();

    // Evaluate against the entire projection before changing any status.
    let conflicts: Vec<_> = (0..rows.len())
        .map(|i| projected_conflict(input, &rows, i))
        .collect();
    for (row, conflict) in rows.iter_mut().zip(conflicts) {
        if let Some(message) = conflict {
            row.conflict(message, "Choose distinct project names, repositories and checkout paths.");
        }
    }
    let reserved: BTreeSet<_> = rows
        .iter()
        .flat_map(|row| [&row.name, &row.project_key])
        .map(|value| fold_ref(value))
        .chain(occupied)
        .collect();
    for (i, row) in rows.iter_mut().enumerate() {
        if row.applicable() {
            assign_aliases(input, i, row, &reserved);
        }
    }
    Ok(ConfiguredProjectsWire {
        schema_version: PROJECT_ONBOARDING_WIRE_SCHEMA_VERSION,
        rows,
    })
}

fn validate_entry(
    entries: &[ConfiguredProjectEntryWire],
    i: usize,
) -> Result<&ProjectOnboardingTargetWire, String> {
    let entry = &entries[i];
    let name = &entry.name;
    if !is_tag_name(name) {
        return Err(format!("{name:?} is not a valid project tag name."));
    }
    for (j, other) in entries.iter().enumerate() {
        if i != j && fold_ref(&other.name) == fold_ref(name) {
            return Err(format!(
                "+{name} and +{} repeat the same project name.",
                other.name
            ));
        }
    }
    if let Some(error) = entry.parse_error.as_deref().filter(|s| !s.is_empty())
    {
        return Err(format!("+{name} ({}): {error}", entry.repo));
    }
    let Some(target) = entry
        .target
        .as_ref()
        .filter(|t| !entry.repo.trim().is_empty() && complete_target(t))
    else {
        return Err(format!(
            "+{name} has an incomplete repository reference {:?}.",
            entry.repo
        ));
    };
    if let Some(alias) = entry.aliases.iter().find(|a| !is_tag_name(a)) {
        return Err(format!("+{name} has an invalid project alias {alias:?}."));
    }
    for (j, other) in entries.iter().enumerate() {
        if i != j
            && other.target.as_ref().is_some_and(|t| {
                t.workflow_type == target.workflow_type
                    && same_identity(target, &t.identity_key)
            })
        {
            return Err(format!(
                "+{name} and +{} both configure {}.",
                other.name, target.identity_key
            ));
        }
    }
    Ok(target)
}

fn claims(project: &ProjectOnboardingProjectFactsWire, spelling: &str) -> bool {
    let folded = fold_ref(spelling);
    [&project.key, &project.name]
        .into_iter()
        .chain(&project.aliases)
        .any(|value| fold_ref(value) == folded)
}

fn match_entry(
    input: &ConfiguredProjectsInputWire,
    i: usize,
    projects: &[ProjectOnboardingProjectFactsWire],
    occupied: &BTreeSet<String>,
) -> Row {
    let entry = &input.entries[i];
    let mut row = Row {
        status: NotSetUp,
        record_index: None,
        project_key: String::new(),
        name: entry.name.clone(),
        aliases: Vec::new(),
        extra_spellings: Vec::new(),
        skipped_aliases: Vec::new(),
        message: String::new(),
        hint: String::new(),
    };
    let target = match validate_entry(&input.entries, i) {
        Ok(target) => target,
        Err(message) => {
            row.status = Invalid;
            row.message = message;
            row.hint =
                "Fix this entry under projects in your SASE config.".into();
            return row;
        }
    };
    match matching_record(target, &input.records) {
        Err(problem) => {
            row.conflict(
                format!("+{}: {}", entry.name, problem.message),
                problem.hint,
            );
            return row;
        }
        Ok(Some(index)) => {
            let record = &input.records[index];
            row.record_index = Some(index);
            row.project_key.clone_from(&record.project.key);
            row.status = if record.project.name == entry.name {
                Ready
            } else {
                Update
            };
        }
        Ok(None) => {
            let mut blockers = Vec::new();
            let (key, _) =
                preview_key(target, None, projects, occupied, &mut blockers);
            if let Some(problem) = blockers.into_iter().next() {
                row.conflict(
                    format!("+{}: {}", entry.name, problem.message),
                    problem.hint,
                );
                return row;
            }
            row.project_key = key;
        }
    }

    let name = &entry.name;
    if fold_ref(name) == "home" {
        row.conflict(
            format!("+{name} is reserved for the system home project."),
            "Choose another name in projects.",
        );
    } else if let Some((_, owner)) =
        input.records.iter().enumerate().find(|(j, record)| {
            Some(*j) != row.record_index
                && is_registration(record)
                && claims(&record.project, name)
        })
    {
        let origin = owner
            .origin_identity
            .as_deref()
            .filter(|id| !id.is_empty())
            .map(|id| format!(" ({id})"))
            .unwrap_or_default();
        row.conflict(format!(
            "+{name} names {} in config but belongs to +{}{origin} on this machine.",
            entry.repo, owner.project.name
        ), "Choose another configured name or rename the local project.");
    } else if let Some(index) = row.record_index {
        let record = &input.records[index];
        if record.project.state != PROJECT_STATE_DISABLED
            && (record.project.state != PROJECT_STATE_ENABLED
                || !record.launchable
                || record.workspace_dir.as_deref().is_none_or(str::is_empty)
                || record.workflow_type.as_deref()
                    != Some(&target.workflow_type))
        {
            row.conflict(
                format!("+{name} has no usable checkout for {}.", entry.repo),
                format!(
                    "Repair the checkout or run `sase project add {name}`."
                ),
            );
        }
    }
    row
}

/// An existing registration keeps its claims. A new name/key pair that
/// collides with another projection cannot safely be applied in either order.
fn projected_conflict(
    input: &ConfiguredProjectsInputWire,
    rows: &[Row],
    i: usize,
) -> Option<String> {
    let row = &rows[i];
    if !row.applicable() {
        return None;
    }
    let target = input.entries[i].target.as_ref()?;
    for (j, other) in rows.iter().enumerate() {
        if i == j || !other.applicable() {
            continue;
        }
        let other_target = input.entries[j].target.as_ref()?;
        if fold_ref(&row.project_key) == fold_ref(&other.project_key)
            || fold_ref(&row.project_key) == fold_ref(&other.name)
            || fold_ref(&row.name) == fold_ref(&other.project_key)
            || (row.status == NotSetUp
                && other.status == NotSetUp
                && Path::new(&target.checkout_dir)
                    == Path::new(&other_target.checkout_dir))
        {
            return Some(format!(
                "+{} ({}) and +{} ({}) would claim the same project name, key or checkout.",
                row.name, input.entries[i].repo, other.name, input.entries[j].repo
            ));
        }
    }
    None
}

fn assign_aliases(
    input: &ConfiguredProjectsInputWire,
    i: usize,
    row: &mut Row,
    reserved: &BTreeSet<String>,
) {
    let entry = &input.entries[i];
    let local = row.record_index.map(|index| &input.records[index].project);
    let mut aliases = BTreeSet::new();
    let mut skipped = BTreeSet::new();
    let mut seen =
        BTreeSet::from([fold_ref(&row.name), fold_ref(&row.project_key)]);
    if let Some(project) = local {
        if !claims(project, &row.name) {
            row.extra_spellings.push(row.name.clone());
        }
        for alias in &project.aliases {
            if seen.insert(fold_ref(alias)) {
                aliases.insert(alias.clone());
            }
        }
    }
    for alias in &entry.aliases {
        let folded = fold_ref(alias);
        if !seen.insert(folded.clone()) {
            continue;
        }
        // An alias can preserve this record's former display name.
        let owned = local.is_some_and(|p| claims(p, alias));
        if !owned
            && (reserved.contains(&folded)
                || input.entries.iter().enumerate().any(|(j, e)| {
                    i != j && e.aliases.iter().any(|a| fold_ref(a) == folded)
                }))
        {
            skipped.insert(alias.clone());
            continue;
        }
        aliases.insert(alias.clone());
        if local.is_some() {
            row.status = Update;
            if !owned {
                row.extra_spellings.push(alias.clone());
            }
        }
    }
    row.aliases = aliases.into_iter().collect();
    row.skipped_aliases = skipped.into_iter().collect();
    if !row.skipped_aliases.is_empty() {
        row.message = format!(
            "+{} skipped aliases claimed elsewhere: {}.",
            row.name,
            row.skipped_aliases.join(", ")
        );
        row.hint =
            "Remove or rename the conflicting aliases under projects.".into();
    }
}

/// Re-resolve the locked name against fresh config and ProjectSpecs before
/// recording intent. This supplements the normal add planner's remote and
/// checkout checks. It never authorizes a re-enable or marker write.
pub fn check_automatic_project_add(
    input: &AutomaticProjectAddInputWire,
) -> Result<ProjectOnboardingMatchWire, ProjectOnboardingError> {
    let catalog = match_configured_projects(&input.catalog)?;
    let expected = &input.expected;
    let name = &expected.name;
    let changed = || {
        blocker(
            "target_changed",
            format!(
                "The configured repository or project for +{name} changed."
            ),
            "Check the current project configuration and launch again.",
        )
    };
    let mut result = ProjectOnboardingMatchWire {
        schema_version: catalog.schema_version,
        record_index: None,
        blocker: None,
    };
    let Some((i, row)) = catalog
        .rows
        .iter()
        .enumerate()
        .find(|(_, row)| fold_ref(&row.name) == fold_ref(name))
    else {
        result.blocker = Some(changed());
        return Ok(result);
    };
    let record = row.record_index.map(|index| &input.catalog.records[index]);
    result.record_index = row.record_index;
    let target = input.catalog.entries[i].target.as_ref();
    result.blocker = if !row.applicable() {
        Some(blocker("target_changed", &row.message, &row.hint))
    } else if row.project_key != expected.project_key
        || !target.is_some_and(|target| {
            target.workflow_type == expected.workflow_type
                && same_identity(target, &expected.identity_key)
        })
    {
        Some(changed())
    } else if let Some(disabled) =
        record.filter(|r| r.project.state == PROJECT_STATE_DISABLED)
    {
        Some(blocker(
            "project_disabled",
            format!("+{name} is disabled on this machine."),
            format!(
                "Run `sase project enable {}` before launching.",
                disabled.project.name
            ),
        ))
    } else if record.is_some_and(|r| r.origin_identity.is_none()) {
        Some(blocker(
            "target_changed",
            format!("Could not verify the checkout origin for +{name}."),
            "Repair the checkout origin before launching.",
        ))
    } else if input.requires_management
        && (input.local_managed == Some(false)
            || (input.remote.status == REMOTE_FOUND
                && input.remote.sase_managed == Some(false)))
    {
        Some(blocker(
            "not_managed",
            format!("+{name} is missing the required SASE management marker."),
            format!("Run `sase project add {name} --setup` once."),
        ))
    } else {
        None
    };
    Ok(result)
}
