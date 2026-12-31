//! Read-only bead store queries.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use chrono::{DateTime, Duration, NaiveDate, Utc};
use serde::{Deserialize, Serialize};

use super::events::{
    apply_event, artifact_link_row_from_provenance, merge_stream_events,
    reduce_parsed_event_streams,
    reduce_parsed_event_streams_with_link_provenance, ActiveLinkProvenance,
    BeadEventOperationWire, BeadEventStreamWire, StoredLinkIdentity,
};
use super::jsonl::{
    event_manifest_path, event_store_present, event_streams_dir,
    import_issues_from_jsonl, read_event_store,
};
use super::wire::{
    BeadCompletionFailureWire, BeadError, BeadTierWire, IssueTypeWire,
    IssueWire, StatusWire,
};
use super::zombie_plan::{
    ZombiePlanBeadWire, ZombiePlanTreeSnapshotWire,
    ZOMBIE_PLAN_WIRE_SCHEMA_VERSION,
};
use crate::artifact_link::{
    ArtifactLinkRowWire, BeadLinkDirectionWire,
    ARTIFACT_LINK_ROW_SCHEMA_VERSION,
};
use crate::artifact_ref::{resolve_artifact_ref_list, ArtifactRefContextWire};
use crate::plan::resolve_plan_reference;

pub const BEAD_READ_WIRE_SCHEMA_VERSION: u64 = 1;
const REDUNDANT_CLOSE_RECENT_WINDOW_DAYS: i64 = 7;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadProjectionDriftWire {
    pub issue_id: String,
    pub changed_fields: Vec<String>,
    pub current: Option<IssueWire>,
    pub reduced: Option<IssueWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadDoctorReportWire {
    pub messages: Vec<String>,
    pub projection_drift: Vec<BeadProjectionDriftWire>,
    pub redundant_close_events: usize,
    pub redundant_close_issues: usize,
    pub redundant_close_events_recent: usize,
    pub redundant_close_recent_window_days: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadIssueDetailWire {
    pub issue: IssueWire,
    pub ancestors: Vec<Option<IssueWire>>,
    pub children: Vec<IssueWire>,
    pub depends_on: Vec<Option<IssueWire>>,
    pub blocks: Vec<IssueWire>,
    /// Provenance-bearing neighborhood of bead-owned artifact links.
    ///
    /// Empty when the caller skipped the extra projection. This is not the
    /// outbound `issue.links` storage projection used by list/search.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifact_links: Vec<ArtifactLinkRowWire>,
}

/// One bead row projected for stranded-work collection.
///
/// Only the fields the stranded reducer/fact collector consumes: identity,
/// title, status, kind, ownership, and completion-failure provenance. Heavy
/// free text (description, design), note histories, refs, links, and
/// plus-one evidence never cross this projection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrandedBeadWire {
    pub id: String,
    pub title: String,
    pub status: StatusWire,
    pub issue_type: IssueTypeWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<BeadTierWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_id: Option<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub assignee: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_failure: Option<BeadCompletionFailureWire>,
}

/// Slim candidate/context snapshot behind one stranded-work report.
///
/// `candidates` are the open stranded-report contenders; `context` holds
/// the child plans of candidate phases the reducer needs for blocking
/// semantics. Both arrive in replay (`created_at`) order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrandedSnapshotWire {
    pub candidates: Vec<StrandedBeadWire>,
    pub context: Vec<StrandedBeadWire>,
}

pub fn read_store_issues(
    beads_dir: &Path,
) -> Result<Vec<IssueWire>, BeadError> {
    #[cfg(test)]
    crate::bead::mutation::store_io_stats::record_read();
    if !beads_dir.is_dir() {
        return Err(BeadError::io(format!(
            "No beads directory found at {}",
            beads_dir.display()
        )));
    }
    if event_store_present(beads_dir) {
        // The read model is a transparent cache: a hit serves without
        // replaying history, and any cache fault (or a store without a
        // cache location) falls back to the replay below. A read never
        // fails because of the cache.
        if let Some(snapshot) =
            super::read_model::cached_store_snapshot(beads_dir)?
        {
            return Ok(snapshot.issues);
        }
        return read_event_store_issues(beads_dir);
    }
    read_legacy_jsonl_issues(beads_dir)
}

pub fn read_event_store_issues(
    beads_dir: &Path,
) -> Result<Vec<IssueWire>, BeadError> {
    let (_manifest, streams) = read_event_store(beads_dir)?;
    reduce_parsed_event_streams(&streams)
}

pub fn read_legacy_jsonl_issues(
    beads_dir: &Path,
) -> Result<Vec<IssueWire>, BeadError> {
    Ok(import_issues_from_jsonl(&beads_dir.join("issues.jsonl"))?.issues)
}

pub fn show_issue(
    beads_dir: &Path,
    issue_id: &str,
) -> Result<IssueWire, BeadError> {
    // Indexed lane first: a point lookup without replaying history. The
    // replay below owns the fallback and the legacy layout.
    if let Some(cached) = super::read_model::cached_show(beads_dir, issue_id)? {
        return cached;
    }
    // Resolve inside the single read so callers pass raw IDs: one replay
    // covers both resolution and the point lookup.
    let issues = read_store_issues(beads_dir)?;
    let issue_id = resolve_issue_id_in_issues(&issues, issue_id)?;
    show_issue_in_issues(issues, &issue_id)
}

pub fn show_issue_detail(
    beads_dir: &Path,
    issue_id: &str,
) -> Result<BeadIssueDetailWire, BeadError> {
    show_issue_detail_with_options(beads_dir, issue_id, true)
}

/// Resolve one issue's detail graph, optionally projecting bead-owned links.
///
/// The event store is reduced only once. When `include_links` is false the
/// extra neighborhood projection is skipped entirely.
pub fn show_issue_detail_with_options(
    beads_dir: &Path,
    issue_id: &str,
    include_links: bool,
) -> Result<BeadIssueDetailWire, BeadError> {
    if !beads_dir.is_dir() {
        return Err(BeadError::io(format!(
            "No beads directory found at {}",
            beads_dir.display()
        )));
    }
    // Indexed lane first: the detail graph resolves from index lookups
    // without replaying history. The replay below owns the fallback and
    // the legacy layout.
    if let Some(cached) =
        super::read_model::cached_detail(beads_dir, issue_id, include_links)?
    {
        return cached;
    }
    if event_store_present(beads_dir) {
        // Same transparent cache as `read_store_issues`: the detail
        // graph is resolved from the cached snapshot when fresh, and
        // any cache fault falls back to the replay below.
        if let Some(snapshot) =
            super::read_model::cached_store_snapshot(beads_dir)?
        {
            let empty = BTreeMap::new();
            let provenance = if include_links {
                &snapshot.provenance
            } else {
                &empty
            };
            return finish_issue_detail(
                &snapshot.issues,
                issue_id,
                include_links,
                Some(provenance),
            );
        }
        let (_manifest, streams) = read_event_store(beads_dir)?;
        let (issues, provenance) = if include_links {
            reduce_parsed_event_streams_with_link_provenance(&streams)?
        } else {
            (reduce_parsed_event_streams(&streams)?, BTreeMap::new())
        };
        return finish_issue_detail(
            &issues,
            issue_id,
            include_links,
            Some(&provenance),
        );
    }
    let issues = read_legacy_jsonl_issues(beads_dir)?;
    finish_issue_detail(&issues, issue_id, include_links, None)
}

pub fn resolve_issue_id(
    beads_dir: &Path,
    issue_id: &str,
) -> Result<String, BeadError> {
    if let Some(cached) =
        super::read_model::cached_resolve(beads_dir, issue_id)?
    {
        return cached;
    }
    resolve_issue_id_in_issues(&read_store_issues(beads_dir)?, issue_id)
}

pub fn resolve_issue_ids(
    beads_dir: &Path,
    issue_ids: &[String],
) -> Result<Vec<String>, BeadError> {
    // Resolve each ID through the suffix catalog when the cache serves;
    // one failed lane falls back to the single replay for the whole batch.
    let mut cached = Vec::with_capacity(issue_ids.len());
    for issue_id in issue_ids {
        match super::read_model::cached_resolve(beads_dir, issue_id)? {
            Some(resolved) => cached.push(resolved?),
            None => {
                let issues = read_store_issues(beads_dir)?;
                return issue_ids
                    .iter()
                    .map(|issue_id| {
                        resolve_issue_id_in_issues(&issues, issue_id)
                    })
                    .collect();
            }
        }
    }
    Ok(cached)
}

/// IDs of the dependencies of *issue_id* whose targets are still active.
///
/// Shared by the `dep rm` CLI rendering and the mutation outcome that feeds
/// it, so the post-mutation readiness line never needs its own store read.
pub fn active_blocker_ids(issues: &[IssueWire], issue_id: &str) -> Vec<String> {
    let status_by_id: BTreeMap<&str, &StatusWire> = issues
        .iter()
        .map(|issue| (issue.id.as_str(), &issue.status))
        .collect();
    issues
        .iter()
        .find(|issue| issue.id == issue_id)
        .into_iter()
        .flat_map(|issue| &issue.dependencies)
        .filter(|dependency| {
            status_by_id
                .get(dependency.depends_on_id.as_str())
                .is_some_and(|status| {
                    matches!(
                        status,
                        StatusWire::Open
                            | StatusWire::Claimed
                            | StatusWire::Ready
                            | StatusWire::Snoozed
                            | StatusWire::InProgress
                    )
                })
        })
        .map(|dependency| dependency.depends_on_id.clone())
        .collect()
}

/// Active blocker IDs for one bead, read from the project's store.
///
/// Missing dependency targets count as satisfied, matching
/// [`has_active_blocker`]. Shorthand IDs resolve the same way other
/// point-read bindings do.
pub fn active_blocker_ids_for_store(
    beads_dir: &Path,
    issue_id: &str,
) -> Result<Vec<String>, BeadError> {
    let issues = read_store_issues(beads_dir)?;
    let issue_id = resolve_issue_id_in_issues(&issues, issue_id)?;
    Ok(active_blocker_ids(&issues, &issue_id))
}

pub fn list_issues(
    beads_dir: &Path,
    statuses: Option<&[String]>,
    issue_types: Option<&[String]>,
    tiers: Option<&[String]>,
) -> Result<Vec<IssueWire>, BeadError> {
    if let Some(cached) = super::read_model::cached_list(
        beads_dir,
        statuses,
        issue_types,
        tiers,
        None,
        None,
    )? {
        return cached.map(|page| page.issues);
    }
    list_issues_in_issues(
        read_store_issues(beads_dir)?,
        statuses,
        issue_types,
        tiers,
        None,
        None,
    )
}

/// Filtered list with a pre-limit match count, served from the indexes
/// when the cache is fresh.
///
/// `limit` keeps the newest matches (mirroring the CLI's `issues[-limit:]`
/// slice) and `total` counts every match before it, backing the CLI's
/// `matched` summary count without loading the dropped rows.
#[allow(clippy::too_many_arguments)]
pub fn list_issue_page(
    beads_dir: &Path,
    statuses: Option<&[String]>,
    issue_types: Option<&[String]>,
    tiers: Option<&[String]>,
    task_types: Option<&[String]>,
    limit: Option<usize>,
) -> Result<(usize, Vec<IssueWire>), BeadError> {
    if let Some(cached) = super::read_model::cached_list(
        beads_dir,
        statuses,
        issue_types,
        tiers,
        task_types,
        limit,
    )? {
        return cached.map(|page| (page.total, page.issues));
    }
    // One replay serves both the pre-limit count and the sliced rows.
    let issues = read_store_issues(beads_dir)?;
    let total = list_issues_in_issues_total(
        &issues,
        statuses,
        issue_types,
        tiers,
        task_types,
    )?;
    let issues = list_issues_in_issues(
        issues,
        statuses,
        issue_types,
        tiers,
        task_types,
        limit,
    )?;
    Ok((total, issues))
}

/// Pre-limit match count over one replayed issue list.
fn list_issues_in_issues_total(
    issues: &[IssueWire],
    statuses: Option<&[String]>,
    issue_types: Option<&[String]>,
    tiers: Option<&[String]>,
    task_types: Option<&[String]>,
) -> Result<usize, BeadError> {
    let statuses = parse_statuses(statuses)?;
    let issue_types = parse_issue_types(issue_types)?;
    let tiers = parse_tiers(tiers)?;
    Ok(issues
        .iter()
        .filter(|issue| {
            list_issue_matches(
                issue,
                &statuses,
                &issue_types,
                &tiers,
                task_types,
            )
        })
        .count())
}

pub fn ready_issues(beads_dir: &Path) -> Result<Vec<IssueWire>, BeadError> {
    if let Some(cached) = super::read_model::cached_ready(beads_dir)? {
        return cached;
    }
    ready_issues_in_issues(read_store_issues(beads_dir)?)
}

pub fn blocked_issues(beads_dir: &Path) -> Result<Vec<IssueWire>, BeadError> {
    if let Some(cached) = super::read_model::cached_blocked(beads_dir)? {
        return cached;
    }
    blocked_issues_in_issues(read_store_issues(beads_dir)?)
}

pub fn stats(beads_dir: &Path) -> Result<BTreeMap<String, usize>, BeadError> {
    if let Some(cached) = super::read_model::cached_stats(beads_dir)? {
        return cached;
    }
    Ok(stats_for_issues(&read_store_issues(beads_dir)?))
}

pub fn get_epic_children(
    beads_dir: &Path,
    epic_id: &str,
) -> Result<Vec<IssueWire>, BeadError> {
    if let Some(cached) =
        super::read_model::cached_epic_children(beads_dir, epic_id)?
    {
        return cached;
    }
    get_epic_children_in_issues(read_store_issues(beads_dir)?, epic_id)
}

/// Closed bead IDs in replay order, backing the wait-bead catalog's
/// closed set without hydrating full rows.
pub fn closed_ids(beads_dir: &Path) -> Result<Vec<String>, BeadError> {
    if let Some(cached) = super::read_model::cached_closed_ids(beads_dir)? {
        return cached;
    }
    Ok(read_store_issues(beads_dir)?
        .into_iter()
        .filter(|issue| issue.status == StatusWire::Closed)
        .map(|issue| issue.id)
        .collect())
}

/// Requested IDs mapped to status wire strings, omitting unknown and
/// ambiguous IDs.
///
/// Backs the multi-get behind `bead_statuses_for_project`: exact IDs match
/// first, then unique suffixes, mirroring the Python matcher the indexed
/// lane implements in SQL.
pub fn statuses_for_ids(
    beads_dir: &Path,
    issue_ids: &[String],
) -> Result<BTreeMap<String, String>, BeadError> {
    if let Some(cached) =
        super::read_model::cached_statuses_for_ids(beads_dir, issue_ids)?
    {
        return cached;
    }
    let issues = read_store_issues(beads_dir)?;
    let mut statuses = BTreeMap::new();
    for issue_id in issue_ids {
        if let Some(issue) = issues.iter().find(|issue| issue.id == *issue_id) {
            statuses.insert(
                issue_id.clone(),
                status_as_str(&issue.status).to_string(),
            );
            continue;
        }
        if issue_id.contains('-') {
            continue;
        }
        let Ok(resolved) = resolve_issue_id_in_issues(&issues, issue_id) else {
            continue;
        };
        if let Some(issue) = issues.iter().find(|issue| issue.id == resolved) {
            statuses.insert(
                issue_id.clone(),
                status_as_str(&issue.status).to_string(),
            );
        }
    }
    Ok(statuses)
}

/// Slim stranded-work snapshot: candidates plus child-plan context.
///
/// Candidates are open or in-progress beads the stranded collector claims
/// (in-progress phases/tasks/epics, or open ones carrying a completion
/// failure), optionally scoped to `bead_ids`. Context holds every plan
/// parented to a candidate phase, regardless of status or scope, so the
/// reducer keeps its dependency context. The indexed lane answers from the
/// read-model tables; the replay below owns the fallback and the legacy
/// layout.
pub fn stranded_snapshot(
    beads_dir: &Path,
    bead_ids: Option<&[String]>,
) -> Result<StrandedSnapshotWire, BeadError> {
    if let Some(cached) =
        super::read_model::cached_stranded_snapshot(beads_dir, bead_ids)?
    {
        return cached;
    }
    Ok(stranded_snapshot_in_issues(
        read_store_issues(beads_dir)?,
        bead_ids,
    ))
}

/// One complete, slim project bead graph for zombie-plan evaluation.
///
/// The indexed read model and replay/legacy paths all flow through
/// `read_store_issues`, so a caller reads the project graph once and can
/// evaluate every in-progress plan against the same snapshot.
pub fn zombie_plan_tree_snapshot(
    beads_dir: &Path,
) -> Result<ZombiePlanTreeSnapshotWire, BeadError> {
    let mut beads: Vec<ZombiePlanBeadWire> = read_store_issues(beads_dir)?
        .into_iter()
        .map(ZombiePlanBeadWire::from)
        .collect();
    beads.sort_by(|left, right| left.id.cmp(&right.id));
    Ok(ZombiePlanTreeSnapshotWire {
        schema_version: ZOMBIE_PLAN_WIRE_SCHEMA_VERSION,
        complete: true,
        unknown_reason: None,
        beads,
    })
}

pub(crate) fn stranded_snapshot_in_issues(
    mut issues: Vec<IssueWire>,
    bead_ids: Option<&[String]>,
) -> StrandedSnapshotWire {
    let wanted: Option<BTreeSet<&str>> = bead_ids.map(|ids| {
        ids.iter()
            .filter(|id| !id.is_empty())
            .map(String::as_str)
            .collect()
    });
    sort_by_created_at(&mut issues);
    let mut candidates = Vec::new();
    for issue in &issues {
        if !matches!(issue.status, StatusWire::Open | StatusWire::InProgress) {
            continue;
        }
        if !is_stranded_candidate(issue) {
            continue;
        }
        if wanted
            .as_ref()
            .is_some_and(|ids| !ids.contains(issue.id.as_str()))
        {
            continue;
        }
        candidates.push(stranded_bead_from_issue(issue));
    }
    let candidate_ids: BTreeSet<&str> = candidates
        .iter()
        .map(|candidate| candidate.id.as_str())
        .collect();
    let phase_ids: BTreeSet<&str> = candidates
        .iter()
        .filter(|candidate| candidate.issue_type == IssueTypeWire::Phase)
        .map(|candidate| candidate.id.as_str())
        .collect();
    let mut context = Vec::new();
    if !phase_ids.is_empty() {
        for issue in &issues {
            if issue.issue_type != IssueTypeWire::Plan {
                continue;
            }
            let Some(parent_id) = issue.parent_id.as_deref() else {
                continue;
            };
            if !phase_ids.contains(parent_id) {
                continue;
            }
            if candidate_ids.contains(issue.id.as_str()) {
                continue;
            }
            context.push(stranded_bead_from_issue(issue));
        }
    }
    StrandedSnapshotWire {
        candidates,
        context,
    }
}

/// Mirror the stranded collector's contender rule: phases and tasks contend
/// while open or in progress, epics contend the same way, and an open bead
/// without a completion failure is ordinary backlog.
pub(crate) fn is_stranded_candidate(issue: &IssueWire) -> bool {
    match issue.issue_type {
        IssueTypeWire::Phase | IssueTypeWire::Task => {}
        IssueTypeWire::Plan => {
            if issue.tier != Some(BeadTierWire::Epic) {
                return false;
            }
        }
    }
    match issue.status {
        StatusWire::InProgress => true,
        StatusWire::Open => issue.completion_failure.is_some(),
        _ => false,
    }
}

pub(crate) fn stranded_bead_from_issue(issue: &IssueWire) -> StrandedBeadWire {
    StrandedBeadWire {
        id: issue.id.clone(),
        title: issue.title.clone(),
        status: issue.status.clone(),
        issue_type: issue.issue_type.clone(),
        tier: issue.tier.clone(),
        parent_id: issue.parent_id.clone(),
        assignee: issue.assignee.clone(),
        closed_at: issue.closed_at.clone(),
        completion_failure: issue.completion_failure.clone(),
    }
}

pub fn doctor(beads_dir: &Path) -> Result<Vec<String>, BeadError> {
    Ok(doctor_report_impl(
        beads_dir,
        PlanRootMode::NotRequested,
        ReferenceContextMode::NotRequested,
    )?
    .messages)
}

pub fn doctor_with_plan_roots(
    beads_dir: &Path,
    plan_roots: Option<&[PathBuf]>,
) -> Result<Vec<String>, BeadError> {
    Ok(doctor_report_impl(
        beads_dir,
        plan_roots.map_or(PlanRootMode::Unavailable, PlanRootMode::Available),
        ReferenceContextMode::NotRequested,
    )?
    .messages)
}

pub fn doctor_with_contexts(
    beads_dir: &Path,
    plan_roots: Option<&[PathBuf]>,
    reference_context: Option<&ArtifactRefContextWire>,
) -> Result<Vec<String>, BeadError> {
    Ok(
        doctor_report_with_contexts(beads_dir, plan_roots, reference_context)?
            .messages,
    )
}

pub fn doctor_report(
    beads_dir: &Path,
) -> Result<BeadDoctorReportWire, BeadError> {
    doctor_report_impl(
        beads_dir,
        PlanRootMode::NotRequested,
        ReferenceContextMode::NotRequested,
    )
}

pub fn doctor_report_with_contexts(
    beads_dir: &Path,
    plan_roots: Option<&[PathBuf]>,
    reference_context: Option<&ArtifactRefContextWire>,
) -> Result<BeadDoctorReportWire, BeadError> {
    doctor_report_impl(
        beads_dir,
        plan_roots.map_or(PlanRootMode::Unavailable, PlanRootMode::Available),
        reference_context.map_or(
            ReferenceContextMode::Unavailable,
            ReferenceContextMode::Available,
        ),
    )
}

enum PlanRootMode<'a> {
    NotRequested,
    Unavailable,
    Available(&'a [PathBuf]),
}

enum ReferenceContextMode<'a> {
    NotRequested,
    Unavailable,
    Available(&'a ArtifactRefContextWire),
}

fn doctor_report_impl(
    beads_dir: &Path,
    plan_root_mode: PlanRootMode<'_>,
    reference_context_mode: ReferenceContextMode<'_>,
) -> Result<BeadDoctorReportWire, BeadError> {
    if !beads_dir.is_dir() {
        return Err(BeadError::io(format!(
            "No beads directory found at {}",
            beads_dir.display()
        )));
    }

    let mut messages = Vec::new();
    if !beads_dir.join("config.json").exists() {
        messages.push("WARNING: config.json missing".to_string());
    }
    let event_store_is_present = event_store_present(beads_dir);
    let manifest_path = event_manifest_path(beads_dir);
    let streams_dir = event_streams_dir(beads_dir);
    let legacy_path = beads_dir.join("issues.jsonl");

    if event_store_is_present {
        if !manifest_path.exists() {
            messages.push("WARNING: bead events manifest missing".to_string());
        }
        if !streams_dir.is_dir() {
            messages.push("WARNING: bead event streams missing".to_string());
        }
    }
    // The projection is an on-demand export for event stores, so its absence
    // is only a warning for legacy stores that still read it.
    if !legacy_path.exists() && !event_store_is_present {
        messages.push("WARNING: issues.jsonl missing".to_string());
    }
    if !beads_dir.join("beads.db").exists() {
        messages.push("WARNING: beads.db missing".to_string());
    }

    let (issues, streams) = if event_store_is_present {
        match read_event_store(beads_dir) {
            Ok((_manifest, streams)) => {
                (reduce_parsed_event_streams(&streams)?, Some(streams))
            }
            Err(err) => {
                messages.push(format!(
                    "ERROR: invalid bead event store: {}",
                    err.message
                ));
                return Ok(empty_doctor_report(messages));
            }
        }
    } else {
        (read_legacy_jsonl_issues(beads_dir)?, None)
    };
    let (redundant_close_events, redundant_close_issues, redundant_recent) =
        match streams.as_deref() {
            Some(streams) => redundant_close_census(streams)?,
            None => (0, 0, 0),
        };
    let orphan_ids = orphan_phase_ids(&issues);
    if !orphan_ids.is_empty() {
        messages.push(format!(
            "WARNING: orphan phase records after reduction: {}",
            orphan_ids.join(", ")
        ));
    }
    let orphan_plan_ids = orphan_nested_plan_ids(&issues);
    if !orphan_plan_ids.is_empty() {
        messages.push(format!(
            "WARNING: orphan nested plan records after reduction: {}",
            orphan_plan_ids.join(", ")
        ));
    }
    match plan_root_mode {
        PlanRootMode::NotRequested => {}
        PlanRootMode::Unavailable => messages.push(
            "NOTE: bead design reference validation skipped: plan roots unavailable"
                .to_string(),
        ),
        PlanRootMode::Available(plan_roots) => {
            messages.extend(design_reference_diagnostics(&issues, plan_roots));
        }
    }
    match reference_context_mode {
        ReferenceContextMode::NotRequested => {}
        ReferenceContextMode::Unavailable => messages.push(
            "NOTE: bead artifact reference validation skipped: reference context unavailable"
                .to_string(),
        ),
        ReferenceContextMode::Available(context) => {
            messages.extend(reference_diagnostics(&issues, context));
        }
    }

    let mut projection_drift = Vec::new();
    if event_store_is_present && legacy_path.exists() {
        let legacy_issues = read_legacy_jsonl_issues(beads_dir)?;
        let legacy_orphan_ids = orphan_phase_ids(&legacy_issues);
        if !legacy_orphan_ids.is_empty() {
            messages.push(format!(
                "WARNING: orphan phase records in issues.jsonl: {}",
                legacy_orphan_ids.join(", ")
            ));
        }
        let legacy_orphan_plan_ids = orphan_nested_plan_ids(&legacy_issues);
        if !legacy_orphan_plan_ids.is_empty() {
            messages.push(format!(
                "WARNING: orphan nested plan records in issues.jsonl: {}",
                legacy_orphan_plan_ids.join(", ")
            ));
        }
        projection_drift = compute_projection_drift(&legacy_issues, &issues)?;
        if !projection_drift.is_empty() {
            messages.push(format!(
                "WARNING: issues.jsonl is {} row(s) stale versus the canonical \
                 event streams; run 'sase bead doctor --fix-projection'",
                projection_drift.len()
            ));
        }
    }
    if redundant_close_events > 0 {
        messages.push(format!(
            "NOTE: {redundant_close_events} redundant close event(s) across \
             {redundant_close_issues} bead(s); {redundant_recent} in the last \
             {REDUNDANT_CLOSE_RECENT_WINDOW_DAYS} days"
        ));
    }

    if messages.is_empty() {
        messages.push("OK: no issues found".to_string());
    }
    Ok(BeadDoctorReportWire {
        messages,
        projection_drift,
        redundant_close_events,
        redundant_close_issues,
        redundant_close_events_recent: redundant_recent,
        redundant_close_recent_window_days: REDUNDANT_CLOSE_RECENT_WINDOW_DAYS,
    })
}

fn empty_doctor_report(messages: Vec<String>) -> BeadDoctorReportWire {
    BeadDoctorReportWire {
        messages,
        projection_drift: Vec::new(),
        redundant_close_events: 0,
        redundant_close_issues: 0,
        redundant_close_events_recent: 0,
        redundant_close_recent_window_days: REDUNDANT_CLOSE_RECENT_WINDOW_DAYS,
    }
}

fn redundant_close_census(
    streams: &[BeadEventStreamWire],
) -> Result<(usize, usize, usize), BeadError> {
    // Streams arrive parse-validated and sorted from `read_event_store`.
    let mut issues = BTreeMap::new();
    let mut issue_ids = BTreeSet::new();
    let mut event_count = 0;
    let mut recent_count = 0;
    let now: DateTime<Utc> = SystemTime::now().into();
    let cutoff = now - Duration::days(REDUNDANT_CLOSE_RECENT_WINDOW_DAYS);

    for event in merge_stream_events(streams) {
        if event.operation == BeadEventOperationWire::IssueClosed
            && issues
                .get(&event.issue_id)
                .is_some_and(|issue: &IssueWire| {
                    issue.status == StatusWire::Closed
                        && issue.closed_at.is_some()
                })
        {
            event_count += 1;
            issue_ids.insert(event.issue_id.clone());
            if DateTime::parse_from_rfc3339(&event.timestamp)
                .map(|timestamp| {
                    let timestamp = timestamp.with_timezone(&Utc);
                    timestamp >= cutoff && timestamp <= now
                })
                .unwrap_or(false)
            {
                recent_count += 1;
            }
        }
        apply_event(&mut issues, event)?;
    }
    Ok((event_count, issue_ids.len(), recent_count))
}

fn compute_projection_drift(
    current: &[IssueWire],
    reduced: &[IssueWire],
) -> Result<Vec<BeadProjectionDriftWire>, BeadError> {
    let current_by_id = current
        .iter()
        .map(|issue| (issue.id.as_str(), issue))
        .collect::<BTreeMap<_, _>>();
    let reduced_by_id = reduced
        .iter()
        .map(|issue| (issue.id.as_str(), issue))
        .collect::<BTreeMap<_, _>>();
    let ids = current_by_id
        .keys()
        .chain(reduced_by_id.keys())
        .copied()
        .collect::<BTreeSet<_>>();
    let mut drift = Vec::new();

    for issue_id in ids {
        let current_issue = current_by_id.get(issue_id).copied();
        let reduced_issue = reduced_by_id.get(issue_id).copied();
        if current_issue == reduced_issue {
            continue;
        }
        let changed_fields = match (current_issue, reduced_issue) {
            (Some(current), Some(reduced)) => {
                changed_issue_fields(current, reduced)?
            }
            _ => vec!["row".to_string()],
        };
        drift.push(BeadProjectionDriftWire {
            issue_id: issue_id.to_string(),
            changed_fields,
            current: current_issue.cloned(),
            reduced: reduced_issue.cloned(),
        });
    }
    Ok(drift)
}

fn changed_issue_fields(
    current: &IssueWire,
    reduced: &IssueWire,
) -> Result<Vec<String>, BeadError> {
    let current = serde_json::to_value(current)?;
    let reduced = serde_json::to_value(reduced)?;
    let current = current.as_object().ok_or_else(|| {
        BeadError::json("serialized current issue is not an object")
    })?;
    let reduced = reduced.as_object().ok_or_else(|| {
        BeadError::json("serialized reduced issue is not an object")
    })?;
    Ok(current
        .keys()
        .chain(reduced.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|field| current.get(*field) != reduced.get(*field))
        .cloned()
        .collect())
}

pub fn reference_diagnostics(
    issues: &[IssueWire],
    context: &ArtifactRefContextWire,
) -> Vec<String> {
    let entries = issues
        .iter()
        .flat_map(|issue| {
            issue
                .refs
                .iter()
                .map(move |reference| (issue.id.as_str(), reference.as_str()))
        })
        .collect::<Vec<_>>();
    if entries.is_empty() {
        return Vec::new();
    }
    let raw = entries
        .iter()
        .map(|(_, reference)| *reference)
        .collect::<Vec<_>>();
    let resolution = match resolve_artifact_ref_list(&raw, context) {
        Ok(resolution) => resolution,
        Err(_) => {
            return vec![
                "NOTE: bead artifact reference validation skipped: reference context unavailable"
                    .to_string(),
            ];
        }
    };

    let mut unknown = Vec::new();
    let mut missing = Vec::new();
    let mut ambiguous = Vec::new();
    for ((issue_id, reference), entry) in
        entries.iter().zip(resolution.entries.iter())
    {
        let rendered = format!("{issue_id} [{reference}]");
        match entry.resolution.status.as_str() {
            "unknown_kind" | "unknown_repo" | "unknown_project" => {
                unknown.push(rendered);
            }
            "missing" => missing.push(rendered),
            "ambiguous" => ambiguous.push(rendered),
            "vcs_backed" | "exact" | "drifted" => {}
            _ => {}
        }
    }

    let mut messages = Vec::new();
    if !unknown.is_empty() {
        messages.push(format!(
            "WARNING: artifact references with unknown kinds ({}): {}",
            unknown.len(),
            unknown.join(", ")
        ));
    }
    if !missing.is_empty() {
        messages.push(format!(
            "WARNING: unresolvable artifact references ({}): {}",
            missing.len(),
            missing.join(", ")
        ));
    }
    if !ambiguous.is_empty() {
        messages.push(format!(
            "WARNING: ambiguous artifact references ({}): {}",
            ambiguous.len(),
            ambiguous.join(", ")
        ));
    }
    messages
}

fn design_reference_diagnostics(
    issues: &[IssueWire],
    plan_roots: &[PathBuf],
) -> Vec<String> {
    let mut missing_or_malformed = Vec::new();
    let mut ambiguous = Vec::new();
    let mut owner_mismatches = Vec::new();

    for issue in issues
        .iter()
        .filter(|issue| !issue.design.trim().is_empty())
    {
        let resolution =
            match resolve_plan_reference(issue.design.trim(), plan_roots) {
                Ok(resolution) => resolution,
                Err(_) => {
                    missing_or_malformed
                        .push(format!("{} [{}]", issue.id, issue.design));
                    continue;
                }
            };
        match resolution.status.as_str() {
            "missing" => missing_or_malformed
                .push(format!("{} [{}]", issue.id, issue.design)),
            "ambiguous" => {
                ambiguous.push(format!("{} [{}]", issue.id, issue.design));
            }
            "exact" | "drifted" => {
                let Some(resolved_path) = resolution.resolved_path else {
                    continue;
                };
                let Some(owner) = read_plan_owner(Path::new(&resolved_path))
                else {
                    continue;
                };
                if owner != issue.id {
                    owner_mismatches.push(format!(
                        "{} (plan names {}; {})",
                        issue.id, owner, issue.design
                    ));
                }
            }
            _ => {}
        }
    }

    let mut messages = Vec::new();
    if !missing_or_malformed.is_empty() {
        messages.push(format!(
            "WARNING: missing or malformed bead design references ({}): {}",
            missing_or_malformed.len(),
            missing_or_malformed.join(", ")
        ));
    }
    if !ambiguous.is_empty() {
        messages.push(format!(
            "WARNING: ambiguous bead design references ({}): {}",
            ambiguous.len(),
            ambiguous.join(", ")
        ));
    }
    if !owner_mismatches.is_empty() {
        messages.push(format!(
            "WARNING: bead design reference owner mismatches ({}): {}",
            owner_mismatches.len(),
            owner_mismatches.join(", ")
        ));
    }
    messages
}

fn read_plan_owner(plan_path: &Path) -> Option<String> {
    let content = std::fs::read_to_string(plan_path).ok()?;
    let frontmatter = content.strip_prefix("---\n")?;
    let end = frontmatter.find("\n---")?;
    let parsed: serde_yaml::Value =
        serde_yaml::from_str(&frontmatter[..end]).ok()?;
    let mapping = parsed.as_mapping()?;
    for field in ["bead_id", "bead"] {
        let value = mapping
            .get(serde_yaml::Value::String(field.to_string()))
            .and_then(serde_yaml::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty());
        if let Some(value) = value {
            return Some(value.to_string());
        }
    }
    None
}

fn orphan_phase_ids(issues: &[IssueWire]) -> Vec<&str> {
    orphan_child_ids(issues, IssueTypeWire::Phase)
}

fn orphan_nested_plan_ids(issues: &[IssueWire]) -> Vec<&str> {
    orphan_child_ids(issues, IssueTypeWire::Plan)
}

fn orphan_child_ids(
    issues: &[IssueWire],
    issue_type: IssueTypeWire,
) -> Vec<&str> {
    let ids: BTreeSet<&str> =
        issues.iter().map(|issue| issue.id.as_str()).collect();
    issues
        .iter()
        .filter(|issue| issue.issue_type == issue_type)
        .filter_map(|issue| {
            let parent_id = issue.parent_id.as_deref()?;
            (!ids.contains(parent_id)).then_some(issue.id.as_str())
        })
        .collect()
}

fn show_issue_in_issues(
    issues: Vec<IssueWire>,
    issue_id: &str,
) -> Result<IssueWire, BeadError> {
    issues
        .into_iter()
        .find(|issue| issue.id == issue_id)
        .ok_or_else(|| BeadError {
            kind: "not_found".to_string(),
            message: format!("Issue not found: {issue_id}"),
        })
}

fn show_issue_detail_in_issues(
    issues: &[IssueWire],
    issue_id: &str,
) -> Result<BeadIssueDetailWire, BeadError> {
    let issue = issues
        .iter()
        .find(|issue| issue.id == issue_id)
        .cloned()
        .ok_or_else(|| BeadError {
            kind: "not_found".to_string(),
            message: format!("Issue not found: {issue_id}"),
        })?;

    let ancestors = issue_ancestors_in_issues(issues, &issue)?;
    let mut ordered_issues = issues.to_vec();
    sort_by_created_at(&mut ordered_issues);
    let children = ordered_issues
        .iter()
        .filter(|candidate| candidate.parent_id.as_deref() == Some(issue_id))
        .cloned()
        .collect();
    let depends_on = issue
        .dependencies
        .iter()
        .map(|dependency| {
            resolve_optional_issue_in_issues(issues, &dependency.depends_on_id)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let blocks = ordered_issues
        .into_iter()
        .filter(|candidate| {
            candidate
                .dependencies
                .iter()
                .any(|dependency| dependency.depends_on_id == issue.id)
        })
        .collect();

    Ok(BeadIssueDetailWire {
        issue,
        ancestors,
        children,
        depends_on,
        blocks,
        artifact_links: Vec::new(),
    })
}

fn finish_issue_detail(
    issues: &[IssueWire],
    issue_id: &str,
    include_links: bool,
    provenance: Option<&BTreeMap<StoredLinkIdentity, ActiveLinkProvenance>>,
) -> Result<BeadIssueDetailWire, BeadError> {
    let resolved_id = resolve_issue_id_in_issues(issues, issue_id)?;
    let mut detail = show_issue_detail_in_issues(issues, &resolved_id)?;
    if include_links {
        detail.artifact_links = match provenance {
            Some(provenance) => {
                neighborhood_from_provenance(issues, &resolved_id, provenance)
            }
            None => fallback_neighborhood_from_issues(issues, &resolved_id),
        };
    }
    Ok(detail)
}

fn neighborhood_from_provenance(
    issues: &[IssueWire],
    issue_id: &str,
    provenance: &BTreeMap<StoredLinkIdentity, ActiveLinkProvenance>,
) -> Vec<ArtifactLinkRowWire> {
    let surviving: BTreeSet<&str> =
        issues.iter().map(|issue| issue.id.as_str()).collect();
    let mut rows: Vec<ArtifactLinkRowWire> = provenance
        .values()
        .filter(|link| surviving.contains(link.source_issue_id.as_str()))
        .filter(|link| {
            row_touches_bead(
                &canonical_bead_ref(&link.source_issue_id),
                &link.target_ref,
                issue_id,
                issues,
            )
        })
        .map(artifact_link_row_from_provenance)
        .collect();
    sort_artifact_link_rows(&mut rows);
    rows
}

fn fallback_neighborhood_from_issues(
    issues: &[IssueWire],
    issue_id: &str,
) -> Vec<ArtifactLinkRowWire> {
    let mut rows = Vec::new();
    for issue in issues {
        let own_ref = canonical_bead_ref(&issue.id);
        for link in &issue.links {
            if !row_touches_bead(&own_ref, &link.target_ref, issue_id, issues) {
                continue;
            }
            let created_by = if !issue.owner.is_empty() {
                issue.owner.clone()
            } else if !issue.created_by.is_empty() {
                issue.created_by.clone()
            } else {
                "bead-store".to_string()
            };
            let created_at = if !issue.updated_at.is_empty() {
                issue.updated_at.clone()
            } else if !issue.created_at.is_empty() {
                issue.created_at.clone()
            } else {
                "1970-01-01T00:00:00Z".to_string()
            };
            let (source_ref, target_ref) = match link.direction {
                BeadLinkDirectionWire::Out => {
                    (own_ref.clone(), link.target_ref.clone())
                }
                BeadLinkDirectionWire::In => {
                    (link.target_ref.clone(), own_ref.clone())
                }
            };
            rows.push(ArtifactLinkRowWire {
                schema_version: ARTIFACT_LINK_ROW_SCHEMA_VERSION,
                source_ref,
                relation: link.relation.clone(),
                target_ref,
                description: link.description.clone(),
                origin: link.origin,
                created_by,
                created_at,
                uses: link.uses,
            });
        }
    }
    sort_artifact_link_rows(&mut rows);
    rows
}

fn row_touches_bead(
    source_ref: &str,
    target_ref: &str,
    issue_id: &str,
    issues: &[IssueWire],
) -> bool {
    let canonical = canonical_bead_ref(issue_id);
    if source_ref == canonical || target_ref == canonical {
        return true;
    }
    for candidate in [source_ref, target_ref] {
        let Some(raw_id) = candidate.strip_prefix("bead:") else {
            continue;
        };
        if resolve_issue_id_in_issues(issues, raw_id).ok().as_deref()
            == Some(issue_id)
        {
            return true;
        }
    }
    false
}

fn canonical_bead_ref(issue_id: &str) -> String {
    format!("bead:{issue_id}")
}

pub(crate) fn sort_artifact_link_rows(rows: &mut [ArtifactLinkRowWire]) {
    rows.sort_by(|left, right| {
        (
            left.source_ref.as_str(),
            left.relation.as_str(),
            left.target_ref.as_str(),
            left.created_at.as_str(),
        )
            .cmp(&(
                right.source_ref.as_str(),
                right.relation.as_str(),
                right.target_ref.as_str(),
                right.created_at.as_str(),
            ))
    });
}

fn issue_ancestors_in_issues(
    issues: &[IssueWire],
    issue: &IssueWire,
) -> Result<Vec<Option<IssueWire>>, BeadError> {
    let mut ancestors = Vec::new();
    let mut parent_id = issue.parent_id.clone();
    let mut seen = BTreeSet::from([issue.id.clone()]);
    while let Some(current_parent_id) = parent_id {
        if !seen.insert(current_parent_id.clone()) {
            ancestors.push(None);
            break;
        }
        let Some(parent) =
            resolve_optional_issue_in_issues(issues, &current_parent_id)?
        else {
            ancestors.push(None);
            break;
        };
        parent_id = parent.parent_id.clone();
        ancestors.push(Some(parent));
    }
    Ok(ancestors)
}

fn resolve_optional_issue_in_issues(
    issues: &[IssueWire],
    issue_id: &str,
) -> Result<Option<IssueWire>, BeadError> {
    let resolved_id = match resolve_issue_id_in_issues(issues, issue_id) {
        Ok(resolved_id) => resolved_id,
        Err(error) if error.kind == "not_found" => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(issues.iter().find(|issue| issue.id == resolved_id).cloned())
}

pub fn resolve_issue_id_in_issues(
    issues: &[IssueWire],
    issue_id: &str,
) -> Result<String, BeadError> {
    if issue_id.is_empty() || issue_id.contains('-') {
        return Ok(issue_id.to_string());
    }
    let mut candidates = issues
        .iter()
        .filter_map(|issue| {
            issue.id.rsplit_once('-').and_then(|(_, suffix)| {
                (suffix == issue_id).then(|| issue.id.clone())
            })
        })
        .collect::<Vec<_>>();
    candidates.sort();
    candidates.dedup();
    match candidates.as_slice() {
        [resolved] => Ok(resolved.clone()),
        [] => Err(BeadError {
            kind: "not_found".to_string(),
            message: format!("Issue not found: {issue_id}"),
        }),
        _ => Err(BeadError {
            kind: "ambiguous".to_string(),
            message: format!(
                "ambiguous bead ID shorthand {issue_id:?}: {}",
                candidates.join(", ")
            ),
        }),
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn list_issues_in_issues(
    mut issues: Vec<IssueWire>,
    statuses: Option<&[String]>,
    issue_types: Option<&[String]>,
    tiers: Option<&[String]>,
    task_types: Option<&[String]>,
    limit: Option<usize>,
) -> Result<Vec<IssueWire>, BeadError> {
    let statuses = parse_statuses(statuses)?;
    let issue_types = parse_issue_types(issue_types)?;
    let tiers = parse_tiers(tiers)?;
    issues.retain(|issue| {
        list_issue_matches(issue, &statuses, &issue_types, &tiers, task_types)
    });
    sort_by_created_at(&mut issues);
    // A zero limit slices nothing, mirroring the CLI's `if limit:` guard.
    if let Some(limit) = limit.filter(|limit| *limit > 0) {
        let start = issues.len().saturating_sub(limit);
        issues.drain(..start);
    }
    Ok(issues)
}

fn list_issue_matches(
    issue: &IssueWire,
    statuses: &Option<Vec<StatusWire>>,
    issue_types: &Option<Vec<IssueTypeWire>>,
    tiers: &Option<Vec<BeadTierWire>>,
    task_types: Option<&[String]>,
) -> bool {
    statuses
        .as_ref()
        .is_none_or(|values| values.contains(&issue.status))
        && issue_types
            .as_ref()
            .is_none_or(|values| values.contains(&issue.issue_type))
        && tiers.as_ref().is_none_or(|values| {
            issue
                .tier
                .as_ref()
                .is_some_and(|tier| values.contains(tier))
        })
        && task_type_matches(issue.task_type.as_deref(), task_types)
}

/// Mirror Python's `issue_matches_task_types`: no filter for `None` or an
/// empty wanted list, otherwise the stored slug (untyped beads count as
/// `untyped`) must fold-equal a non-empty wanted entry.
pub(crate) fn task_type_matches(
    task_type: Option<&str>,
    task_types: Option<&[String]>,
) -> bool {
    let Some(wanted) = task_types else {
        return true;
    };
    if wanted.is_empty() {
        return true;
    }
    let stored = task_type.unwrap_or("");
    let current = if stored.is_empty() {
        "untyped".to_string()
    } else {
        stored.to_lowercase()
    };
    wanted
        .iter()
        .filter(|item| !item.is_empty())
        .any(|item| current == item.to_lowercase())
}

pub(crate) fn ready_issues_in_issues(
    mut issues: Vec<IssueWire>,
) -> Result<Vec<IssueWire>, BeadError> {
    sort_by_created_at(&mut issues);
    let status_by_id: BTreeMap<String, StatusWire> = issues
        .iter()
        .map(|issue| (issue.id.clone(), issue.status.clone()))
        .collect();
    Ok(issues
        .into_iter()
        .filter(|issue| {
            issue.status == StatusWire::Ready
                && issue.issue_type == IssueTypeWire::Task
                && !issue.is_standing_task()
        })
        .filter(|issue| !has_active_blocker(issue, &status_by_id))
        .collect())
}

pub(crate) fn blocked_issues_in_issues(
    mut issues: Vec<IssueWire>,
) -> Result<Vec<IssueWire>, BeadError> {
    sort_by_created_at(&mut issues);
    let status_by_id: BTreeMap<String, StatusWire> = issues
        .iter()
        .map(|issue| (issue.id.clone(), issue.status.clone()))
        .collect();
    Ok(issues
        .into_iter()
        .filter(|issue| has_active_blocker(issue, &status_by_id))
        .collect())
}

fn get_epic_children_in_issues(
    mut issues: Vec<IssueWire>,
    epic_id: &str,
) -> Result<Vec<IssueWire>, BeadError> {
    issues.retain(|issue| issue.parent_id.as_deref() == Some(epic_id));
    sort_by_created_at(&mut issues);
    Ok(issues)
}

fn has_active_blocker(
    issue: &IssueWire,
    status_by_id: &BTreeMap<String, StatusWire>,
) -> bool {
    issue.dependencies.iter().any(|dep| {
        status_by_id
            .get(dep.depends_on_id.as_str())
            .is_some_and(|status| {
                matches!(
                    *status,
                    StatusWire::Open
                        | StatusWire::Claimed
                        | StatusWire::Ready
                        | StatusWire::Snoozed
                        | StatusWire::InProgress
                )
            })
    })
}

fn stats_for_issues(issues: &[IssueWire]) -> BTreeMap<String, usize> {
    let mut stats = BTreeMap::new();
    let mut plus_one_total = 0;
    let today = current_date();
    let release = env!("CARGO_PKG_VERSION");
    for issue in issues {
        *stats
            .entry(status_as_str(&issue.status).to_string())
            .or_insert(0) += 1;
        *stats
            .entry(issue_type_as_str(&issue.issue_type).to_string())
            .or_insert(0) += 1;
        if issue.is_flag_task() {
            *stats.entry("flag".to_string()).or_insert(0) += 1;
        }
        if issue.flag_is_due(today, release) {
            *stats.entry("due_flag".to_string()).or_insert(0) += 1;
        }
        plus_one_total += issue.plus_one_count();
    }
    stats.insert("total".to_string(), issues.len());
    stats.insert("plus_one".to_string(), plus_one_total);
    stats
}

fn current_date() -> NaiveDate {
    let now: DateTime<Utc> = SystemTime::now().into();
    now.date_naive()
}

pub(crate) fn parse_statuses(
    statuses: Option<&[String]>,
) -> Result<Option<Vec<StatusWire>>, BeadError> {
    statuses
        .map(|values| values.iter().map(|value| parse_status(value)).collect())
        .transpose()
}

pub(crate) fn parse_issue_types(
    issue_types: Option<&[String]>,
) -> Result<Option<Vec<IssueTypeWire>>, BeadError> {
    issue_types
        .map(|values| {
            values.iter().map(|value| parse_issue_type(value)).collect()
        })
        .transpose()
}

fn parse_status(value: &str) -> Result<StatusWire, BeadError> {
    match value {
        "open" => Ok(StatusWire::Open),
        "claimed" => Ok(StatusWire::Claimed),
        "ready" => Ok(StatusWire::Ready),
        "snoozed" => Ok(StatusWire::Snoozed),
        "in_progress" => Ok(StatusWire::InProgress),
        "closed" => Ok(StatusWire::Closed),
        _ => Err(BeadError::validation(format!(
            "invalid bead status: {value}"
        ))),
    }
}

fn parse_issue_type(value: &str) -> Result<IssueTypeWire, BeadError> {
    match value {
        "plan" => Ok(IssueTypeWire::Plan),
        "phase" => Ok(IssueTypeWire::Phase),
        "task" => Ok(IssueTypeWire::Task),
        _ => Err(BeadError::validation(format!(
            "invalid bead issue_type: {value}"
        ))),
    }
}

pub(crate) fn parse_tiers(
    tiers: Option<&[String]>,
) -> Result<Option<Vec<BeadTierWire>>, BeadError> {
    tiers
        .map(|values| values.iter().map(|value| parse_tier(value)).collect())
        .transpose()
}

fn parse_tier(value: &str) -> Result<BeadTierWire, BeadError> {
    match value {
        "plan" => Ok(BeadTierWire::Plan),
        "epic" => Ok(BeadTierWire::Epic),
        _ => Err(BeadError::validation(format!("invalid bead tier: {value}"))),
    }
}

fn sort_by_created_at(issues: &mut [IssueWire]) {
    issues.sort_by(|a, b| a.created_at.cmp(&b.created_at));
}

fn status_as_str(status: &StatusWire) -> &'static str {
    match status {
        StatusWire::Open => "open",
        StatusWire::Claimed => "claimed",
        StatusWire::Ready => "ready",
        StatusWire::Snoozed => "snoozed",
        StatusWire::InProgress => "in_progress",
        StatusWire::Closed => "closed",
    }
}

fn issue_type_as_str(issue_type: &IssueTypeWire) -> &'static str {
    match issue_type {
        IssueTypeWire::Plan => "plan",
        IssueTypeWire::Phase => "phase",
        IssueTypeWire::Task => "task",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifact_ref::ArtifactRefBeadStoreWire;
    use crate::bead::wire::{DependencyWire, IssueTypeWire};
    use std::fs;
    use tempfile::tempdir;

    fn phase(id: &str, status: StatusWire) -> IssueWire {
        IssueWire {
            id: id.to_string(),
            title: id.to_string(),
            status,
            issue_type: IssueTypeWire::Phase,
            tier: None,
            parent_id: Some("epic".to_string()),
            owner: String::new(),
            assignee: String::new(),
            created_at: String::new(),
            created_by: String::new(),
            updated_at: String::new(),
            closed_at: None,
            close_reason: None,
            close_event_id: None,
            close_provenance: None,
            resolution: None,
            completion_failure: None,
            close_history: Vec::new(),
            description: String::new(),
            notes: Vec::new(),
            design: String::new(),
            refs: Vec::new(),
            links: Vec::new(),
            plus_one_evidence: Vec::new(),
            snooze: None,
            model: String::new(),
            size: None,
            expect_commit: true,
            task_type: None,
            task_type_fields: BTreeMap::new(),
            is_ready_to_work: false,
            changespec_name: String::new(),
            changespec_bug_id: String::new(),
            external_ref: String::new(),
            creation_reason: String::new(),
            return_record: None,
            contributions: Vec::new(),
            close_requires_return: false,
            close_requires_answer: false,
            close_on_delegated_child: false,
            works_on: None,
            dependencies: Vec::new(),
        }
    }

    fn task(id: &str, status: StatusWire) -> IssueWire {
        let mut issue = phase(id, status);
        issue.issue_type = IssueTypeWire::Task;
        issue.parent_id = None;
        issue
    }

    #[test]
    fn resolve_issue_id_accepts_full_ids_and_unique_suffixes() {
        let issues = vec![
            task("sase-a1", StatusWire::Open),
            phase("sase-a1.2", StatusWire::Open),
            task("sase-ai-a1", StatusWire::Open),
            task("sase-ai-b7", StatusWire::Open),
        ];

        assert_eq!(
            resolve_issue_id_in_issues(&issues, "sase-a1").unwrap(),
            "sase-a1"
        );
        assert_eq!(
            resolve_issue_id_in_issues(&issues, "sase-missing").unwrap(),
            "sase-missing"
        );
        assert_eq!(
            resolve_issue_id_in_issues(&issues, "a1.2").unwrap(),
            "sase-a1.2"
        );
        assert_eq!(
            resolve_issue_id_in_issues(&issues, "b7").unwrap(),
            "sase-ai-b7"
        );
    }

    #[test]
    fn resolve_issue_id_reports_unknown_and_ambiguous_suffixes() {
        let issues = vec![
            task("sase-a1", StatusWire::Open),
            task("sase-ai-a1", StatusWire::Open),
        ];

        let missing = resolve_issue_id_in_issues(&issues, "zz").unwrap_err();
        assert_eq!(missing.kind, "not_found");
        assert_eq!(missing.message, "Issue not found: zz");

        let ambiguous = resolve_issue_id_in_issues(&issues, "a1").unwrap_err();
        assert_eq!(ambiguous.kind, "ambiguous");
        assert_eq!(
            ambiguous.message,
            "ambiguous bead ID shorthand \"a1\": sase-a1, sase-ai-a1"
        );
    }

    fn with_dependency(mut issue: IssueWire, depends_on_id: &str) -> IssueWire {
        issue.dependencies.push(DependencyWire {
            issue_id: issue.id.clone(),
            depends_on_id: depends_on_id.to_string(),
            created_at: String::new(),
            created_by: String::new(),
        });
        issue
    }

    #[test]
    fn claimed_dependency_is_an_active_blocker() {
        let blocker = phase("blocker", StatusWire::Claimed);
        let dependent =
            with_dependency(phase("dependent", StatusWire::Open), "blocker");

        let blocked =
            blocked_issues_in_issues(vec![blocker, dependent]).unwrap();
        assert_eq!(
            blocked
                .iter()
                .map(|issue| issue.id.as_str())
                .collect::<Vec<_>>(),
            vec!["dependent"]
        );
    }

    #[test]
    fn active_blocker_ids_include_every_live_status_and_skip_satisfied_targets()
    {
        let open = task("open", StatusWire::Open);
        let claimed = task("claimed", StatusWire::Claimed);
        let ready = task("ready", StatusWire::Ready);
        let snoozed = task("snoozed", StatusWire::Snoozed);
        let in_progress = task("in-progress", StatusWire::InProgress);
        let closed = task("closed", StatusWire::Closed);
        let mut dependent =
            with_dependency(task("dependent", StatusWire::Ready), "open");
        for target in [
            "claimed",
            "ready",
            "snoozed",
            "in-progress",
            "closed",
            "missing",
        ] {
            dependent = with_dependency(dependent, target);
        }

        let issues = vec![
            open,
            claimed,
            ready,
            snoozed,
            in_progress,
            closed,
            dependent,
        ];
        let blockers = active_blocker_ids(&issues, "dependent");
        assert_eq!(
            blockers,
            vec!["open", "claimed", "ready", "snoozed", "in-progress",]
        );
        assert!(active_blocker_ids(&issues, "open").is_empty());
        assert!(active_blocker_ids(&issues, "unknown").is_empty());
    }

    #[test]
    fn ready_query_returns_only_unblocked_ready_tasks() {
        let blocker = task("blocker", StatusWire::Ready);
        let mut blocked = task("blocked", StatusWire::Ready);
        blocked.dependencies.push(DependencyWire {
            issue_id: blocked.id.clone(),
            depends_on_id: blocker.id.clone(),
            created_at: String::new(),
            created_by: String::new(),
        });
        let open_task = task("draft", StatusWire::Open);
        let ready_task = task("ready", StatusWire::Ready);
        let phase = phase("phase", StatusWire::Open);

        let ready = ready_issues_in_issues(vec![
            blocker, blocked, open_task, ready_task, phase,
        ])
        .unwrap();

        assert_eq!(
            ready
                .iter()
                .map(|issue| issue.id.as_str())
                .collect::<Vec<_>>(),
            vec!["blocker", "ready"]
        );
    }

    #[test]
    fn claimed_status_filter_is_parsed_and_counted() {
        let issues = vec![
            phase("claimed", StatusWire::Claimed),
            phase("open", StatusWire::Open),
        ];
        let claimed = list_issues_in_issues(
            issues.clone(),
            Some(&["claimed".to_string()]),
            None,
            None,
            None,
            None,
        )
        .unwrap();

        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, "claimed");
        assert_eq!(stats_for_issues(&issues).get("claimed"), Some(&1));
    }

    #[test]
    fn stats_derive_plus_one_total_from_structured_evidence() {
        use crate::bead::wire::TaskPlusOneEvidenceWire;

        let mut corroborated = task("sase-task", StatusWire::Ready);
        corroborated.plus_one_evidence = vec![
            TaskPlusOneEvidenceWire {
                timestamp: "2026-01-01T00:00:00Z".to_string(),
                observed_since: None,
                reporter: "agent-a".to_string(),
                note: "first".to_string(),
                refs: Vec::new(),
                attachments: Vec::new(),
            },
            TaskPlusOneEvidenceWire {
                timestamp: "2026-01-02T00:00:00Z".to_string(),
                observed_since: None,
                reporter: "agent-b".to_string(),
                note: "second".to_string(),
                refs: Vec::new(),
                attachments: Vec::new(),
            },
        ];

        let stats =
            stats_for_issues(&[corroborated, task("plain", StatusWire::Open)]);

        assert_eq!(stats.get("plus_one"), Some(&2));
    }

    #[test]
    fn reference_diagnostics_groups_unknown_missing_and_ambiguous_entries() {
        let first = tempdir().unwrap();
        let second = tempdir().unwrap();
        for root in [first.path(), second.path()] {
            let page = root.join("pages/foo-1/README.md");
            fs::create_dir_all(page.parent().unwrap()).unwrap();
            fs::write(page, "# bead\n").unwrap();
        }
        let context = ArtifactRefContextWire {
            bead_stores: vec![
                ArtifactRefBeadStoreWire {
                    project: "first".to_string(),
                    prefix: "foo".to_string(),
                    root: first.path().display().to_string(),
                },
                ArtifactRefBeadStoreWire {
                    project: "second".to_string(),
                    prefix: "foo".to_string(),
                    root: second.path().display().to_string(),
                },
            ],
            ..Default::default()
        };
        let mut issue = phase("epic.1", StatusWire::Open);
        issue.refs = vec![
            "reserch:202607/report.md".to_string(),
            "bead:foo-2".to_string(),
            "bead:foo-1".to_string(),
        ];

        let messages = reference_diagnostics(&[issue], &context);

        assert_eq!(messages.len(), 3);
        assert!(messages[0].starts_with(
            "WARNING: artifact references with unknown kinds (1):"
        ));
        assert!(messages[0].contains("epic.1 [reserch:202607/report.md]"));
        assert!(messages[1]
            .starts_with("WARNING: unresolvable artifact references (1):"));
        assert!(messages[1].contains("epic.1 [bead:foo-2]"));
        assert!(messages[2]
            .starts_with("WARNING: ambiguous artifact references (1):"));
        assert!(messages[2].contains("epic.1 [bead:foo-1]"));
    }

    #[test]
    fn doctor_marks_unavailable_reference_context_as_skipped() {
        let temp = tempdir().unwrap();
        let beads_dir = temp.path().join("beads");
        fs::create_dir_all(&beads_dir).unwrap();
        fs::write(beads_dir.join("issues.jsonl"), "").unwrap();
        fs::write(beads_dir.join("beads.db"), "").unwrap();
        fs::write(beads_dir.join("config.json"), "{}").unwrap();

        let messages = doctor_with_contexts(&beads_dir, None, None).unwrap();

        assert!(messages.iter().any(|message| message
            == "NOTE: bead artifact reference validation skipped: reference context unavailable"));
    }

    #[test]
    fn doctor_ignores_transient_mutation_holder_metadata() {
        let temp = tempdir().unwrap();
        let beads_dir = temp.path().join("beads");
        fs::create_dir_all(&beads_dir).unwrap();
        fs::write(beads_dir.join("issues.jsonl"), "").unwrap();
        fs::write(beads_dir.join("beads.db"), "").unwrap();
        fs::write(beads_dir.join("config.json"), "{}").unwrap();
        fs::write(
            beads_dir.join(".bead-mutation-lock.holder"),
            r#"{"pid":42,"operation":"test","acquired_at":"now"}"#,
        )
        .unwrap();

        assert_eq!(doctor(&beads_dir).unwrap(), vec!["OK: no issues found"]);
    }

    fn stranded_issue(
        id: &str,
        issue_type: IssueTypeWire,
        status: StatusWire,
        created_at: &str,
    ) -> IssueWire {
        let mut issue = phase(id, status);
        issue.issue_type = issue_type;
        issue.parent_id = None;
        issue.created_at = created_at.to_string();
        issue
    }

    fn stranded_failure() -> BeadCompletionFailureWire {
        BeadCompletionFailureWire {
            close_event_id: "evt-1".to_string(),
            run_id: "run-1".to_string(),
            agent_name: "sase-x".to_string(),
            artifact_dir: "/tmp/x".to_string(),
            failed_at: "2026-01-02T00:00:00Z".to_string(),
            evidence_locations: Vec::new(),
            failure_code: "failed".to_string(),
        }
    }

    fn stranded_fixture() -> Vec<IssueWire> {
        let at = "2026-01-01T00:00:00Z";
        let mut epic = stranded_issue(
            "s.epic",
            IssueTypeWire::Plan,
            StatusWire::InProgress,
            "2026-01-01T00:00:03Z",
        );
        epic.tier = Some(BeadTierWire::Epic);
        epic.description = "heavy".to_string();
        epic.design = "heavy".to_string();
        epic.notes = vec![crate::bead::wire::BeadNoteWire {
            id: "n1".to_string(),
            timestamp: at.to_string(),
            author: "a".to_string(),
            text: "heavy".to_string(),
            edited_at: None,
            edited_by: None,
            attachments: Vec::new(),
        }];

        let mut ph1 = stranded_issue(
            "s.ph1",
            IssueTypeWire::Phase,
            StatusWire::InProgress,
            "2026-01-01T00:00:01Z",
        );
        ph1.parent_id = Some("s.epic".to_string());
        ph1.assignee = "s.ph1".to_string();

        let mut ph2 = stranded_issue(
            "s.ph2",
            IssueTypeWire::Phase,
            StatusWire::Open,
            "2026-01-01T00:00:02Z",
        );
        ph2.parent_id = Some("s.epic".to_string());
        ph2.completion_failure = Some(stranded_failure());

        let mut ph3 = stranded_issue(
            "s.ph3",
            IssueTypeWire::Phase,
            StatusWire::Open,
            "2026-01-01T00:00:09Z",
        );
        ph3.parent_id = Some("s.epic".to_string());

        let t1 = stranded_issue(
            "s.t1",
            IssueTypeWire::Task,
            StatusWire::InProgress,
            "2026-01-01T00:00:04Z",
        );

        let mut t2 = stranded_issue(
            "s.t2",
            IssueTypeWire::Task,
            StatusWire::Open,
            "2026-01-01T00:00:05Z",
        );
        t2.completion_failure = Some(stranded_failure());

        let t3 = stranded_issue(
            "s.t3",
            IssueTypeWire::Task,
            StatusWire::Closed,
            "2026-01-01T00:00:11Z",
        );

        let mut plain = stranded_issue(
            "s.plain",
            IssueTypeWire::Plan,
            StatusWire::InProgress,
            "2026-01-01T00:00:06Z",
        );
        plain.tier = Some(BeadTierWire::Plan);

        let mut ctx1 = stranded_issue(
            "s.ctx1",
            IssueTypeWire::Plan,
            StatusWire::Closed,
            "2026-01-01T00:00:07Z",
        );
        ctx1.tier = Some(BeadTierWire::Plan);
        ctx1.parent_id = Some("s.ph1".to_string());

        let mut ctx2 = stranded_issue(
            "s.ctx2",
            IssueTypeWire::Plan,
            StatusWire::Open,
            "2026-01-01T00:00:08Z",
        );
        ctx2.tier = Some(BeadTierWire::Plan);
        ctx2.parent_id = Some("s.ph1".to_string());

        let mut epic2 = stranded_issue(
            "s.epic2",
            IssueTypeWire::Plan,
            StatusWire::InProgress,
            "2026-01-01T00:00:10Z",
        );
        epic2.tier = Some(BeadTierWire::Epic);
        epic2.parent_id = Some("s.ph1".to_string());

        let mut orphan = stranded_issue(
            "s.orph",
            IssueTypeWire::Plan,
            StatusWire::Open,
            "2026-01-01T00:00:12Z",
        );
        orphan.tier = Some(BeadTierWire::Plan);
        orphan.parent_id = Some("s.missing".to_string());

        vec![
            epic, ph1, ph2, ph3, t1, t2, t3, plain, ctx1, ctx2, epic2, orphan,
        ]
    }

    #[test]
    fn stranded_snapshot_selects_candidates_and_child_plan_context() {
        let snapshot = stranded_snapshot_in_issues(stranded_fixture(), None);

        let candidate_ids: Vec<&str> = snapshot
            .candidates
            .iter()
            .map(|candidate| candidate.id.as_str())
            .collect();
        assert_eq!(
            candidate_ids,
            vec!["s.ph1", "s.ph2", "s.epic", "s.t1", "s.t2", "s.epic2"]
        );
        let context_ids: Vec<&str> = snapshot
            .context
            .iter()
            .map(|issue| issue.id.as_str())
            .collect();
        // Closed child plans stay in context; the candidate epic parented
        // to a candidate phase is a candidate, never context.
        assert_eq!(context_ids, vec!["s.ctx1", "s.ctx2"]);

        let ph1 = snapshot
            .candidates
            .iter()
            .find(|candidate| candidate.id == "s.ph1")
            .unwrap();
        assert_eq!(ph1.assignee, "s.ph1");
        assert_eq!(ph1.parent_id.as_deref(), Some("s.epic"));
        let ph2 = snapshot
            .candidates
            .iter()
            .find(|candidate| candidate.id == "s.ph2")
            .unwrap();
        assert_eq!(
            ph2.completion_failure
                .as_ref()
                .map(|failure| failure.agent_name.as_str()),
            Some("sase-x")
        );

        // Heavy free text never crosses the projection.
        let value = serde_json::to_value(&snapshot).unwrap();
        for row in value["candidates"].as_array().unwrap() {
            for key in ["description", "design", "notes", "refs", "links"] {
                assert!(row.get(key).is_none(), "leaked {key}");
            }
        }
        assert!(value["candidates"][2]["title"].is_string());
    }

    #[test]
    fn stranded_snapshot_scopes_candidates_but_keeps_context() {
        let snapshot = stranded_snapshot_in_issues(
            stranded_fixture(),
            Some(&["s.ph1".to_string(), String::new()]),
        );

        let candidate_ids: Vec<&str> = snapshot
            .candidates
            .iter()
            .map(|candidate| candidate.id.as_str())
            .collect();
        assert_eq!(candidate_ids, vec!["s.ph1"]);
        let context_ids: Vec<&str> = snapshot
            .context
            .iter()
            .map(|issue| issue.id.as_str())
            .collect();
        // The scoped-out epic parented to the in-scope phase still arrives
        // as dependency context, mirroring the collector's unscoped plan
        // lookup.
        assert_eq!(context_ids, vec!["s.ctx1", "s.ctx2", "s.epic2"]);

        let empty = stranded_snapshot_in_issues(stranded_fixture(), Some(&[]));
        assert!(empty.candidates.is_empty());
        assert!(empty.context.is_empty());
    }

    #[test]
    fn stranded_snapshot_indexed_lane_matches_replay() {
        use crate::bead::events::import_issues_to_event_streams;
        use crate::bead::jsonl::{parse_issues_jsonl, write_event_store};
        use crate::bead::read_model::{
            cached_stranded_snapshot, read_model_cache_path_for_store,
            rebuild_read_model_at,
        };

        let temp = tempdir().unwrap();
        fs::create_dir_all(temp.path().join(".git")).unwrap();
        let beads_dir = temp.path().join("beads");
        fs::create_dir_all(&beads_dir).unwrap();
        fs::write(beads_dir.join("config.json"), "{}\n").unwrap();
        let jsonl = concat!(
            "{\"id\":\"s.epic\",\"title\":\"Epic\",\"status\":\"in_progress\",\"issue_type\":\"plan\",\"tier\":\"epic\",\"created_at\":\"2026-01-01T00:00:03Z\",\"updated_at\":\"2026-01-01T00:00:03Z\"}\n",
            "{\"id\":\"s.ph1\",\"title\":\"Phase\",\"status\":\"in_progress\",\"issue_type\":\"phase\",\"parent_id\":\"s.epic\",\"assignee\":\"s.ph1\",\"created_at\":\"2026-01-01T00:00:01Z\",\"updated_at\":\"2026-01-01T00:00:01Z\"}\n",
            "{\"id\":\"s.ctx1\",\"title\":\"Child\",\"status\":\"closed\",\"issue_type\":\"plan\",\"tier\":\"plan\",\"parent_id\":\"s.ph1\",\"created_at\":\"2026-01-01T00:00:07Z\",\"updated_at\":\"2026-01-01T00:00:07Z\"}\n",
            "{\"id\":\"s.shut\",\"title\":\"Shut\",\"status\":\"closed\",\"issue_type\":\"phase\",\"parent_id\":\"s.epic\",\"created_at\":\"2026-01-01T00:00:09Z\",\"updated_at\":\"2026-01-01T00:00:09Z\"}\n",
        );
        let outcome = parse_issues_jsonl(jsonl);
        assert_eq!(outcome.loaded_rows, 4);
        let streams = import_issues_to_event_streams(&outcome.issues).unwrap();
        write_event_store(&beads_dir, &streams).unwrap();

        let cache_path = read_model_cache_path_for_store(&beads_dir).unwrap();
        rebuild_read_model_at(&beads_dir, &cache_path).unwrap();

        let indexed = cached_stranded_snapshot(&beads_dir, None)
            .unwrap()
            .expect("fresh cache serves the snapshot")
            .unwrap();
        let replayed = stranded_snapshot_in_issues(
            read_store_issues(&beads_dir).unwrap(),
            None,
        );
        assert_eq!(indexed, replayed);

        let candidate_ids: Vec<&str> = indexed
            .candidates
            .iter()
            .map(|candidate| candidate.id.as_str())
            .collect();
        assert_eq!(candidate_ids, vec!["s.ph1", "s.epic"]);
        let context_ids: Vec<&str> = indexed
            .context
            .iter()
            .map(|issue| issue.id.as_str())
            .collect();
        assert_eq!(context_ids, vec!["s.ctx1"]);
    }
}
