//! Pure-Rust filesystem snapshot scanner for agent artifact trees.
//!
//! Mirrors `sase.core.agent_scan_facade.scan_agent_artifacts_python`. The
//! scanner walks `projects_root/<project>/artifacts/<workflow>/<timestamp>/`
//! and parses a small fixed set of marker JSON files into the wire shape
//! defined in [`super::wire`].
//!
//! Soft errors (unreadable directories, malformed marker JSON, marker JSON
//! whose top level is not an object) are absorbed silently and counted on
//! [`AgentArtifactScanStatsWire`]. A single bad artifact never breaks a
//! scan.
//!
//! Records are sorted deterministically by
//! `(project_name, workflow_dir_name, timestamp)` before returning so a
//! Python parity test can compare snapshots without extra agreement.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use super::capacity::{
    marker_may_exist as capacity_marker_may_exist,
    markerless_projection_is_never_live_with, parse_capacity_meta,
    retain_capacity_projections, CapacityProjection,
};
use super::capacity_cache::{
    cached_capacity_meta, capacity_cache_entry, capacity_cache_key,
    is_full_capacity_enumeration, load_capacity_cache, read_meta_bytes_stable,
    store_capacity_cache, DirSig, MetaSig,
};
use super::context::{resolve_clan_context, resolve_clan_context_from_records};
use super::layout::{
    collect_workflow_artifact_candidates, parse_agent_artifact_path,
    resolve_agent_artifact_path,
};
use super::wire::{
    is_supported_workflow_dir, AgentArtifactRecordShapeWire,
    AgentArtifactRecordWire, AgentArtifactScanOptionsWire,
    AgentArtifactScanStatsWire, AgentArtifactScanWire, AgentClanContextWire,
    AgentMetaWire, AgentSessionTurnGateWire, AgentSessionTurnMonitorWire,
    AgentSessionTurnWire, BareWaitWire, CreatedEpicWire, DoneMarkerWire,
    FinalizerStatusInstanceWire, FinalizerStatusRunnerWire,
    FinalizerStatusSummaryWire, GateExecutionFailureWire,
    ImportedSourceOwnerWire, OutputVariableValue, PendingQuestionMarkerWire,
    PlanPathMarkerWire, PromptStepMarkerWire, RunningMarkerWire, UsedMacroWire,
    WaitEpicFollowEntryWire, WaitIdentityTargetWire, WaitTurnBindingWire,
    WaitingMarkerWire, WorkflowStateWire, WorkflowStepStateWire,
    AGENT_SCAN_WIRE_SCHEMA_VERSION,
};
use crate::project_spec::{
    list_project_records, preferred_project_spec_path,
    read_project_lifecycle_from_content, ProjectLifecycleState,
};
use crate::queue_directive::{
    authored_queue_weight_is_valid, queue_weight_is_valid,
};
use crate::staged_handoff::project_monitor_turn_state;
use crate::AgentRecoveryWire;

const USED_MACROS_FILE: &str = "macros.json";
// legacy xprompt spelling
const LEGACY_USED_XPROMPTS_FILE: &str = "xprompts.json";
const RAW_PROMPT_MACROS_FILE: &str = "raw_prompt.md";
// legacy xprompt spelling
const LEGACY_RAW_XPROMPT_FILE: &str = "raw_xprompt.md";
const MAX_OUTPUT_VARIABLE_DEPTH: usize = 8;
const MAX_OUTPUT_VARIABLE_NODES: usize = 1_024;
const MAX_OUTPUT_VARIABLE_ENCODED_BYTES: usize = 65_536;

/// Select the canonical artifact file when present, falling back to the
/// legacy spelling only when the canonical file is absent.
///
/// A present-but-malformed canonical file still wins: callers follow the
/// existing malformed-file behavior and must not consult the stale legacy
/// file. This rule is shared by cold scans and indexed reads so both
/// observe the same selection.
fn select_canonical_or_legacy(
    artifact_dir: &Path,
    canonical_name: &str,
    legacy_name: &str,
) -> PathBuf {
    let canonical = artifact_dir.join(canonical_name);
    if canonical.exists() {
        canonical
    } else {
        artifact_dir.join(legacy_name)
    }
}

/// Prefer `macros.json`, falling back to `xprompts.json` only when the
/// canonical file is absent. Independent of the legacy catalog option.
pub(crate) fn select_used_macros_path(artifact_dir: &Path) -> PathBuf {
    select_canonical_or_legacy(
        artifact_dir,
        USED_MACROS_FILE,
        LEGACY_USED_XPROMPTS_FILE,
    )
}

/// Prefer `raw_prompt.md`, falling back to `raw_xprompt.md` only when the
/// canonical file is absent. Independent of the legacy catalog option.
pub(crate) fn select_raw_prompt_path(artifact_dir: &Path) -> PathBuf {
    select_canonical_or_legacy(
        artifact_dir,
        RAW_PROMPT_MACROS_FILE,
        LEGACY_RAW_XPROMPT_FILE,
    )
}

#[derive(Debug)]
struct ArtifactCandidate {
    project_name: String,
    project_dir: PathBuf,
    workflow_dir_name: String,
    artifact_dir: PathBuf,
    timestamp: String,
}

/// Scan `projects_root` and return a deterministic snapshot of every
/// artifact directory's parsed marker files.
///
/// Returns an empty snapshot (with zero stats) if `projects_root` does
/// not exist. Soft errors do not propagate; check
/// [`AgentArtifactScanWire::stats`] for diagnostics.
pub fn scan_agent_artifacts(
    projects_root: &Path,
    options: AgentArtifactScanOptionsWire,
) -> AgentArtifactScanWire {
    scan_agent_artifacts_with_process_observation(
        projects_root,
        options,
        crate::host_liveness::process_is_provably_missing,
    )
}

/// Scan the whole tree, calling `before_visit` on each candidate directory
/// before anything in it is read.
///
/// Capacity-only scans do not report their candidates.
pub(crate) fn scan_agent_artifacts_observed(
    projects_root: &Path,
    options: AgentArtifactScanOptionsWire,
    before_visit: impl FnMut(&Path),
) -> AgentArtifactScanWire {
    scan_agent_artifacts_visiting(
        projects_root,
        options,
        crate::host_liveness::process_is_provably_missing,
        before_visit,
    )
}

fn scan_agent_artifacts_with_process_observation<F>(
    projects_root: &Path,
    options: AgentArtifactScanOptionsWire,
    process_is_missing: F,
) -> AgentArtifactScanWire
where
    F: Fn(i32) -> bool + Copy,
{
    scan_agent_artifacts_visiting(
        projects_root,
        options,
        process_is_missing,
        |_| {},
    )
}

fn scan_agent_artifacts_visiting<F>(
    projects_root: &Path,
    options: AgentArtifactScanOptionsWire,
    process_is_missing: F,
    mut before_visit: impl FnMut(&Path),
) -> AgentArtifactScanWire
where
    F: Fn(i32) -> bool + Copy,
{
    let mut stats = AgentArtifactScanStatsWire::default();
    let mut records: Vec<AgentArtifactRecordWire> = Vec::new();
    let mut clan_context;

    if projects_root.exists() {
        let project_filter = project_filter_for_scan(projects_root, &options);
        let candidates = collect_artifact_candidates(
            projects_root,
            &options,
            project_filter.as_ref(),
            &mut stats,
        );
        if options.capacity_only {
            let mut capacity_candidates = Vec::new();
            for candidate in candidates {
                stats.artifact_dirs_visited += 1;
                if candidate.artifact_dir.join("done.json").exists() {
                    continue;
                }
                capacity_candidates.push(candidate);
            }
            let allow_prune = is_full_capacity_enumeration(&options);
            (records, clan_context) = scan_capacity_candidates(
                projects_root,
                capacity_candidates,
                &options,
                &mut stats,
                process_is_missing,
                allow_prune,
            );
        } else {
            let mut completed_records = 0u32;
            for candidate in candidates {
                stats.artifact_dirs_visited += 1;
                before_visit(&candidate.artifact_dir);
                let has_done_marker =
                    candidate.artifact_dir.join("done.json").exists();
                if has_done_marker
                    && options.not_before_timestamp.as_deref().is_some_and(
                        |not_before| candidate.timestamp.as_str() < not_before,
                    )
                {
                    continue;
                }
                if has_done_marker
                    && options
                        .max_records
                        .is_some_and(|max| completed_records >= max)
                {
                    continue;
                }

                let record = scan_artifact_dir(
                    &candidate.project_name,
                    &candidate.project_dir,
                    &candidate.workflow_dir_name,
                    &candidate.artifact_dir,
                    &options,
                    &mut stats,
                );
                if record.has_done_marker {
                    completed_records += 1;
                }
                records.push(record);
            }
            sort_records(&mut records, options.newest_first);
            clan_context = resolve_clan_context_from_records(&records);
        }
    } else {
        clan_context = Vec::new();
    }

    sort_records(&mut records, options.newest_first);
    apply_clan_records(&options, &mut clan_context);

    AgentArtifactScanWire {
        schema_version: AGENT_SCAN_WIRE_SCHEMA_VERSION,
        projects_root: projects_root.to_string_lossy().into_owned(),
        options,
        stats,
        index_window: None,
        records,
        clan_context,
        index_completeness: None,
    }
}

struct CapacityScanCandidate {
    candidate: ArtifactCandidate,
    projection: CapacityProjection,
    record: Option<AgentArtifactRecordWire>,
    initially_live: bool,
}

/// Classify markerless candidates from compact metadata, retain the closure
/// required by capacity and clan consumers, then hydrate only selected rows.
///
/// Terminal stopped classifications are served from the persistent
/// verdict cache when their directory and metadata signatures still
/// validate. PID-only verdicts are never cached: a PID reuse or host
/// reboot can flip them without any file mutation.
fn scan_capacity_candidates<F>(
    projects_root: &Path,
    candidates: Vec<ArtifactCandidate>,
    options: &AgentArtifactScanOptionsWire,
    stats: &mut AgentArtifactScanStatsWire,
    process_is_missing: F,
    allow_prune: bool,
) -> (Vec<AgentArtifactRecordWire>, Vec<AgentClanContextWire>)
where
    F: Fn(i32) -> bool + Copy,
{
    let cache = load_capacity_cache(projects_root);
    let mut staged: BTreeMap<
        String,
        super::capacity_cache::CapacityCacheEntryWire,
    > = BTreeMap::new();
    let mut visited: BTreeSet<String> = BTreeSet::new();
    let mut items = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let mut item = CapacityScanCandidate {
            projection: CapacityProjection {
                project_name: candidate.project_name.clone(),
                timestamp: candidate.timestamp.clone(),
                artifact_dir: candidate
                    .artifact_dir
                    .to_string_lossy()
                    .into_owned(),
                meta: None,
            },
            candidate,
            record: None,
            initially_live: true,
        };

        let cache_key =
            capacity_cache_key(projects_root, &item.candidate.artifact_dir);
        if let Some(key) = cache_key.as_deref() {
            visited.insert(key.to_string());
        }
        let meta_path = item.candidate.artifact_dir.join("agent_meta.json");
        let running_path = item.candidate.artifact_dir.join("running.json");
        let waiting_path = item.candidate.artifact_dir.join("waiting.json");
        let pending_path =
            item.candidate.artifact_dir.join("pending_question.json");

        // Every scan checks for possible live markers before using a
        // negative verdict. The cache lookup runs first so one marker
        // observation gates use: skipping the pre-validation probe saves
        // three stats per cached row, and uncached rows pay at most two
        // wasted signature stats. Marker files are still re-checked after
        // every metadata read on the uncached path below.
        let mut served_from_cache = false;
        if let (Some(cache), Some(key)) = (cache.as_ref(), cache_key.as_deref())
        {
            if let Some(meta) = cached_capacity_meta(
                cache,
                key,
                &item.candidate.artifact_dir,
                &meta_path,
            ) {
                if !capacity_marker_may_exist(&running_path)
                    && !capacity_marker_may_exist(&waiting_path)
                    && !capacity_marker_may_exist(&pending_path)
                {
                    item.projection.meta = Some(meta);
                    item.initially_live = false;
                    served_from_cache = true;
                }
            }
        }

        if !served_from_cache {
            let markerless = !capacity_marker_may_exist(&running_path)
                && !capacity_marker_may_exist(&waiting_path)
                && !capacity_marker_may_exist(&pending_path);
            if markerless {
                match load_capacity_meta_projection_stable(
                    &item.candidate.artifact_dir,
                    &meta_path,
                    stats,
                ) {
                    Some((meta, stable_sigs)) => {
                        item.projection.meta = Some(meta.clone());
                        // Recheck after metadata I/O so a marker created
                        // during the read takes the full, conservative
                        // parser path.
                        let still_markerless =
                            !capacity_marker_may_exist(&running_path)
                                && !capacity_marker_may_exist(&waiting_path)
                                && !capacity_marker_may_exist(&pending_path);
                        if still_markerless {
                            item.initially_live =
                                !markerless_projection_is_never_live_with(
                                    &item.projection,
                                    process_is_missing,
                                );
                            if !item.initially_live {
                                if let (Some(key), Some((dir_sig, meta_sig))) =
                                    (cache_key.as_deref(), stable_sigs)
                                {
                                    if let Some(entry) = capacity_cache_entry(
                                        &meta, dir_sig, meta_sig,
                                    ) {
                                        staged.insert(key.to_string(), entry);
                                    }
                                }
                            }
                        } else {
                            hydrate_capacity_candidate(
                                &mut item,
                                options,
                                stats,
                                process_is_missing,
                            );
                        }
                    }
                    None => {
                        // Missing, unstable, or malformed metadata is
                        // conservative. The full parser owns its
                        // established soft-error diagnostics.
                        hydrate_capacity_candidate(
                            &mut item,
                            options,
                            stats,
                            process_is_missing,
                        );
                    }
                }
            } else {
                hydrate_capacity_candidate(
                    &mut item,
                    options,
                    stats,
                    process_is_missing,
                );
            }
        }
        items.push(item);
    }

    // Borrow the candidate table in place: cloning every compact meta
    // here used to duplicate the whole archive's metadata per scan.
    let projections = items
        .iter()
        .map(|item| &item.projection)
        .collect::<Vec<_>>();
    let initially_live = items
        .iter()
        .map(|item| item.initially_live)
        .collect::<Vec<_>>();
    let keep = retain_capacity_projections(&projections, &initially_live);

    let clan_members = projections
        .iter()
        .copied()
        .filter_map(super::capacity::clan_member)
        .collect::<Vec<_>>();
    let clan_keys = clan_members
        .iter()
        .map(|member| {
            (
                member.agent_clan.clone(),
                member.agent_clan_generation.clone(),
            )
        })
        .collect::<BTreeSet<_>>();
    let clan_context = resolve_clan_context(clan_keys, clan_members);

    let mut records = Vec::new();
    for (index, mut item) in items.into_iter().enumerate() {
        if !keep[index] {
            continue;
        }
        if item.record.is_none() {
            // Closure can always re-admit an unchanged cached negative
            // candidate; the retained row is then fully parsed.
            hydrate_capacity_candidate(
                &mut item,
                options,
                stats,
                process_is_missing,
            );
        }
        if let Some(record) = item.record {
            records.push(record);
        }
    }
    let had_os_errors = stats.os_errors != 0;
    store_capacity_cache(
        projects_root,
        cache,
        staged,
        &visited,
        allow_prune,
        had_os_errors,
    );
    (records, clan_context)
}

fn hydrate_capacity_candidate<F>(
    item: &mut CapacityScanCandidate,
    options: &AgentArtifactScanOptionsWire,
    stats: &mut AgentArtifactScanStatsWire,
    process_is_missing: F,
) where
    F: Fn(i32) -> bool + Copy,
{
    if item.record.is_some() {
        return;
    }
    let record = scan_artifact_dir(
        &item.candidate.project_name,
        &item.candidate.project_dir,
        &item.candidate.workflow_dir_name,
        &item.candidate.artifact_dir,
        options,
        stats,
    );
    item.projection = CapacityProjection::from_record(&record);
    item.initially_live =
        !capacity_record_is_never_live_with(&record, process_is_missing);
    item.record = Some(record);
}

/// `None` means the compact path cannot safely classify the metadata and the
/// caller must fall back to the full parser. NotFound remains a soft miss,
/// matching `load_marker_object` diagnostics.
///
/// The returned signatures bracket the metadata read. `None` signatures
/// mean the bytes were parsed from a best-effort fresh read (symlinked or
/// unstable observation): the caller may classify from them exactly as
/// before, but must not publish a reusable cache entry.
fn load_capacity_meta_projection_stable(
    artifact_dir: &Path,
    path: &Path,
    stats: &mut AgentArtifactScanStatsWire,
) -> Option<(AgentMetaWire, Option<(DirSig, MetaSig)>)> {
    if let Some((bytes, dir_sig, meta_sig)) =
        read_meta_bytes_stable(artifact_dir, path)
    {
        return match parse_capacity_meta(&bytes) {
            Ok(meta) => {
                stats.marker_files_parsed += 1;
                Some((meta, Some((dir_sig, meta_sig))))
            }
            Err(_) => {
                stats.json_decode_errors += 1;
                None
            }
        };
    }
    // No stable observation: preserve the established soft-error
    // diagnostics (missing is a silent miss, other errors count), then
    // attempt a best-effort compact parse so classification behavior stays
    // identical to the pre-cache path. No cache entry is published.
    match fs::read(path) {
        Ok(_) => {}
        Err(error) => {
            if error.kind() != io::ErrorKind::NotFound {
                stats.os_errors += 1;
            }
            return None;
        }
    }
    let bytes = fs::read(path).ok()?;
    match parse_capacity_meta(&bytes) {
        Ok(meta) => {
            stats.marker_files_parsed += 1;
            Some((meta, None))
        }
        Err(_) => {
            stats.json_decode_errors += 1;
            None
        }
    }
}

/// Preserved pre-projection capacity implementation, used only as an
/// independent parity oracle in scanner unit tests.
#[cfg(test)]
fn scan_agent_artifacts_legacy_capacity_for_test<F>(
    projects_root: &Path,
    options: AgentArtifactScanOptionsWire,
    process_is_missing: F,
) -> AgentArtifactScanWire
where
    F: Fn(i32) -> bool + Copy,
{
    let mut stats = AgentArtifactScanStatsWire::default();
    let candidates = if projects_root.exists() {
        let project_filter = project_filter_for_scan(projects_root, &options);
        collect_artifact_candidates(
            projects_root,
            &options,
            project_filter.as_ref(),
            &mut stats,
        )
    } else {
        Vec::new()
    };
    let mut records = Vec::new();
    for candidate in candidates {
        stats.artifact_dirs_visited += 1;
        if candidate.artifact_dir.join("done.json").exists() {
            continue;
        }
        records.push(scan_artifact_dir(
            &candidate.project_name,
            &candidate.project_dir,
            &candidate.workflow_dir_name,
            &candidate.artifact_dir,
            &options,
            &mut stats,
        ));
    }
    let newest_first = options.newest_first;
    legacy_capacity_snapshot(
        projects_root,
        options,
        stats,
        records,
        newest_first,
        process_is_missing,
    )
}

#[cfg(test)]
fn scan_agent_artifact_dirs_legacy_capacity_for_test<F>(
    projects_root: &Path,
    artifact_dirs: &[PathBuf],
    options: AgentArtifactScanOptionsWire,
    process_is_missing: F,
) -> AgentArtifactScanWire
where
    F: Fn(i32) -> bool + Copy,
{
    let mut stats = AgentArtifactScanStatsWire::default();
    let mut records = Vec::new();
    let mut seen_dirs = BTreeSet::new();
    let mut seen_projects = BTreeSet::new();
    for artifact_dir in artifact_dirs {
        if !seen_dirs.insert(artifact_dir.to_string_lossy().into_owned()) {
            continue;
        }
        let Some(candidate) =
            exact_artifact_candidate(projects_root, artifact_dir, &options)
        else {
            continue;
        };
        if seen_projects.insert(candidate.project_name.clone()) {
            stats.projects_visited += 1;
        }
        if candidate.artifact_dir.join("done.json").exists() {
            continue;
        }
        stats.artifact_dirs_visited += 1;
        records.push(scan_artifact_dir(
            &candidate.project_name,
            &candidate.project_dir,
            &candidate.workflow_dir_name,
            &candidate.artifact_dir,
            &options,
            &mut stats,
        ));
    }
    let newest_first = options.newest_first;
    legacy_capacity_snapshot(
        projects_root,
        options,
        stats,
        records,
        newest_first,
        process_is_missing,
    )
}

#[cfg(test)]
fn legacy_capacity_snapshot<F>(
    projects_root: &Path,
    options: AgentArtifactScanOptionsWire,
    stats: AgentArtifactScanStatsWire,
    mut records: Vec<AgentArtifactRecordWire>,
    newest_first: bool,
    process_is_missing: F,
) -> AgentArtifactScanWire
where
    F: Fn(i32) -> bool + Copy,
{
    sort_records(&mut records, newest_first);
    let keys = super::context::represented_clan_keys(&records);
    let members = records
        .iter()
        .filter_map(super::context::clan_member_from_record)
        .collect();
    let mut clan_context =
        super::context::resolve_clan_context_legacy(keys, members);
    retain_capacity_records_for_admission_with(
        &mut records,
        process_is_missing,
    );
    apply_clan_records(&options, &mut clan_context);
    AgentArtifactScanWire {
        schema_version: AGENT_SCAN_WIRE_SCHEMA_VERSION,
        projects_root: projects_root.to_string_lossy().into_owned(),
        options,
        stats,
        index_window: None,
        records,
        clan_context,
        index_completeness: None,
    }
}

/// Apply durable clan records over member-derived context when the
/// caller supplied a records directory.
///
/// Scan options echo back verbatim in results; the directory is only
/// ever read from, and a missing or corrupt record keeps the
/// member-derived values.
fn apply_clan_records(
    options: &AgentArtifactScanOptionsWire,
    contexts: &mut [crate::agent_scan::wire::AgentClanContextWire],
) {
    let Some(dir) = options
        .clan_records_dir
        .as_deref()
        .map(str::trim)
        .filter(|dir| !dir.is_empty())
    else {
        return;
    };
    crate::agent_clan_record::apply_clan_records_to_context(
        Path::new(dir),
        contexts,
    );
}

/// Scan an exact set of artifact timestamp directories under
/// `projects_root`.
///
/// Missing directories, paths outside the canonical
/// `projects_root/<project>/artifacts/<workflow>/<timestamp>` layout, and
/// paths excluded by the supplied project/workflow filters are skipped. The
/// returned snapshot has the same scanner-shaped wire contract as
/// [`scan_agent_artifacts`], but it only visits the caller-supplied artifact
/// directories.
pub fn scan_agent_artifact_dirs(
    projects_root: &Path,
    artifact_dirs: &[PathBuf],
    options: AgentArtifactScanOptionsWire,
) -> AgentArtifactScanWire {
    scan_agent_artifact_dirs_with_process_observation(
        projects_root,
        artifact_dirs,
        options,
        crate::host_liveness::process_is_provably_missing,
    )
}

fn scan_agent_artifact_dirs_with_process_observation<F>(
    projects_root: &Path,
    artifact_dirs: &[PathBuf],
    options: AgentArtifactScanOptionsWire,
    process_is_missing: F,
) -> AgentArtifactScanWire
where
    F: Fn(i32) -> bool + Copy,
{
    let mut stats = AgentArtifactScanStatsWire::default();
    let mut records: Vec<AgentArtifactRecordWire> = Vec::new();
    let mut clan_context;
    let mut seen_dirs: BTreeSet<String> = BTreeSet::new();
    let mut seen_projects: BTreeSet<String> = BTreeSet::new();
    let mut completed_records = 0u32;
    let mut capacity_candidates = Vec::new();

    for artifact_dir in artifact_dirs {
        let dir_key = artifact_dir.to_string_lossy().into_owned();
        if !seen_dirs.insert(dir_key) {
            continue;
        }
        let Some(candidate) =
            exact_artifact_candidate(projects_root, artifact_dir, &options)
        else {
            continue;
        };

        if seen_projects.insert(candidate.project_name.clone()) {
            stats.projects_visited += 1;
        }

        let has_done_marker = candidate.artifact_dir.join("done.json").exists();
        if has_done_marker && options.capacity_only {
            continue;
        }
        if has_done_marker
            && options.not_before_timestamp.as_deref().is_some_and(
                |not_before| candidate.timestamp.as_str() < not_before,
            )
        {
            continue;
        }
        if has_done_marker
            && options
                .max_records
                .is_some_and(|max| completed_records >= max)
        {
            continue;
        }

        stats.artifact_dirs_visited += 1;
        if options.capacity_only {
            capacity_candidates.push(candidate);
            continue;
        }
        let record = scan_artifact_dir(
            &candidate.project_name,
            &candidate.project_dir,
            &candidate.workflow_dir_name,
            &candidate.artifact_dir,
            &options,
            &mut stats,
        );
        if record.has_done_marker {
            completed_records += 1;
        }
        records.push(record);
    }

    if options.capacity_only {
        // Exact-directory scans add cache hits but never prune entries for
        // paths they did not visit.
        (records, clan_context) = scan_capacity_candidates(
            projects_root,
            capacity_candidates,
            &options,
            &mut stats,
            process_is_missing,
            false,
        );
    } else {
        sort_records(&mut records, options.newest_first);
        clan_context = resolve_clan_context_from_records(&records);
    }
    sort_records(&mut records, options.newest_first);
    apply_clan_records(&options, &mut clan_context);

    AgentArtifactScanWire {
        schema_version: AGENT_SCAN_WIRE_SCHEMA_VERSION,
        projects_root: projects_root.to_string_lossy().into_owned(),
        options,
        stats,
        index_window: None,
        records,
        clan_context,
        index_completeness: None,
    }
}

/// List canonical artifact timestamp directories without parsing markers.
///
/// Used by index source-discovery so a query can account for previously
/// unindexed directories without paying an archive-wide JSON read.
pub(crate) fn list_agent_artifact_dirs(
    projects_root: &Path,
    options: &AgentArtifactScanOptionsWire,
) -> Vec<PathBuf> {
    let mut stats = AgentArtifactScanStatsWire::default();
    let project_filter = project_filter_for_scan(projects_root, options);
    collect_artifact_candidates(
        projects_root,
        options,
        project_filter.as_ref(),
        &mut stats,
    )
    .into_iter()
    .map(|candidate| candidate.artifact_dir)
    .collect()
}

fn collect_artifact_candidates(
    projects_root: &Path,
    options: &AgentArtifactScanOptionsWire,
    project_filter: Option<&BTreeSet<String>>,
    stats: &mut AgentArtifactScanStatsWire,
) -> Vec<ArtifactCandidate> {
    let mut candidates = Vec::new();
    let project_dirs = sorted_dir_entries(projects_root, stats);
    for project_dir in project_dirs {
        if !project_dir.is_dir() {
            continue;
        }
        let project_name = project_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        if !project_allowed_by_filter(&project_name, project_filter) {
            continue;
        }
        stats.projects_visited += 1;

        let artifacts_base = project_dir.join("artifacts");
        if !artifacts_base.exists() {
            continue;
        }

        let workflow_dirs = sorted_dir_entries(&artifacts_base, stats);
        for workflow_dir in workflow_dirs {
            if !workflow_dir.is_dir() {
                continue;
            }
            let workflow_dir_name = match workflow_dir.file_name() {
                Some(n) => n.to_string_lossy().into_owned(),
                None => continue,
            };
            if !options.only_workflow_dirs.is_empty() {
                if !options
                    .only_workflow_dirs
                    .iter()
                    .any(|s| s == &workflow_dir_name)
                {
                    continue;
                }
            } else if !is_supported_workflow_dir(&workflow_dir_name) {
                continue;
            }

            let collected = collect_workflow_artifact_candidates(
                &workflow_dir,
                &workflow_dir_name,
                options.newest_first,
            );
            stats.os_errors += collected.os_errors;
            for artifact in collected.candidates {
                candidates.push(ArtifactCandidate {
                    project_name: project_name.clone(),
                    project_dir: project_dir.clone(),
                    workflow_dir_name: workflow_dir_name.clone(),
                    artifact_dir: artifact.artifact_dir,
                    timestamp: artifact.timestamp,
                });
            }
        }
    }
    sort_candidates(&mut candidates, options.newest_first);
    candidates
}

fn sort_candidates(candidates: &mut [ArtifactCandidate], newest_first: bool) {
    if newest_first {
        candidates.sort_by(|a, b| {
            b.timestamp
                .cmp(&a.timestamp)
                .then_with(|| a.project_name.cmp(&b.project_name))
                .then_with(|| a.workflow_dir_name.cmp(&b.workflow_dir_name))
        });
    } else {
        candidates.sort_by(|a, b| {
            a.project_name
                .cmp(&b.project_name)
                .then_with(|| a.workflow_dir_name.cmp(&b.workflow_dir_name))
                .then_with(|| a.timestamp.cmp(&b.timestamp))
        });
    }
}

fn sort_records(records: &mut [AgentArtifactRecordWire], newest_first: bool) {
    if newest_first {
        records.sort_by(|a, b| {
            b.timestamp
                .cmp(&a.timestamp)
                .then_with(|| a.project_name.cmp(&b.project_name))
                .then_with(|| a.workflow_dir_name.cmp(&b.workflow_dir_name))
        });
    } else {
        records.sort_by(|a, b| {
            (
                a.project_name.as_str(),
                a.workflow_dir_name.as_str(),
                a.timestamp.as_str(),
            )
                .cmp(&(
                    b.project_name.as_str(),
                    b.workflow_dir_name.as_str(),
                    b.timestamp.as_str(),
                ))
        });
    }
}

/// Remove capacity-scan rows that can never represent a live runner.
///
/// The initial liveness pass is followed by a closure over the fields that
/// runner-capacity and hold-identity consumers look up across records. A
/// pruned row is retained if it is an ancestor, shares an explicit owner key,
/// or supplies an explicit tribe for a represented clan generation.
#[cfg(test)]
fn retain_capacity_records_for_admission_with<F>(
    records: &mut Vec<AgentArtifactRecordWire>,
    process_is_missing: F,
) where
    F: Fn(i32) -> bool + Copy,
{
    if records.is_empty() {
        return;
    }

    let mut keep = records
        .iter()
        .map(|record| {
            !capacity_record_is_never_live_with(record, process_is_missing)
        })
        .collect::<Vec<_>>();
    let mut by_project_timestamp: BTreeMap<(String, String), Vec<usize>> =
        BTreeMap::new();
    let mut by_owner_key: BTreeMap<(String, String), Vec<usize>> =
        BTreeMap::new();
    let mut clan_tribe_sources: BTreeMap<(String, String), Vec<usize>> =
        BTreeMap::new();

    for (index, record) in records.iter().enumerate() {
        by_project_timestamp
            .entry((record.project_name.clone(), record.timestamp.clone()))
            .or_default()
            .push(index);
        let Some(meta) = record.agent_meta.as_ref() else {
            continue;
        };
        if let Some(owner_key) =
            normalized_record_key(meta.runner_claim_owner_key.as_deref())
        {
            by_owner_key
                .entry((record.project_name.clone(), owner_key))
                .or_default()
                .push(index);
        }
        if meta
            .clan_tribe
            .as_deref()
            .is_some_and(|value| !value.is_empty())
        {
            if let Some(clan_key) = hold_clan_generation_key(record, meta) {
                clan_tribe_sources.entry(clan_key).or_default().push(index);
            }
        }
    }

    let mut pending = keep
        .iter()
        .enumerate()
        .filter_map(|(index, retained)| retained.then_some(index))
        .collect::<Vec<_>>();
    let mut cursor = 0;
    while cursor < pending.len() {
        let index = pending[cursor];
        cursor += 1;
        let record = &records[index];
        let Some(meta) = record.agent_meta.as_ref() else {
            continue;
        };

        if let Some(parent_timestamp) =
            normalized_record_key(meta.parent_timestamp.as_deref())
        {
            if let Some(ancestors) = by_project_timestamp
                .get(&(record.project_name.clone(), parent_timestamp))
            {
                retain_indexed_records(ancestors, &mut keep, &mut pending);
            }
        }
        if let Some(owner_key) =
            normalized_record_key(meta.runner_claim_owner_key.as_deref())
        {
            if let Some(neighbours) =
                by_owner_key.get(&(record.project_name.clone(), owner_key))
            {
                retain_indexed_records(neighbours, &mut keep, &mut pending);
            }
        }
        if let Some(clan_key) = hold_clan_generation_key(record, meta) {
            if let Some(sources) = clan_tribe_sources.get(&clan_key) {
                retain_indexed_records(sources, &mut keep, &mut pending);
            }
        }
    }

    let mut index = 0;
    records.retain(|_| {
        let retained = keep[index];
        index += 1;
        retained
    });
}

#[cfg(test)]
fn retain_indexed_records(
    indexes: &[usize],
    keep: &mut [bool],
    pending: &mut Vec<usize>,
) {
    for &index in indexes {
        if !keep[index] {
            keep[index] = true;
            pending.push(index);
        }
    }
}

#[cfg(test)]
fn normalized_record_key(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

#[cfg(test)]
fn hold_clan_generation_key(
    record: &AgentArtifactRecordWire,
    meta: &AgentMetaWire,
) -> Option<(String, String)> {
    let clan = meta.agent_clan.as_deref().filter(|clan| !clan.is_empty())?;
    let generation = [
        meta.agent_clan_generation.as_deref(),
        meta.parent_timestamp.as_deref(),
        Some(record.timestamp.as_str()),
    ]
    .into_iter()
    .flatten()
    .find(|value| !value.is_empty())?;
    Some((clan.to_string(), generation.to_string()))
}

fn capacity_record_is_never_live_with<F>(
    record: &AgentArtifactRecordWire,
    process_is_missing: F,
) -> bool
where
    F: Fn(i32) -> bool,
{
    if record.has_done_marker {
        return true;
    }
    if record.pending_question.is_some() {
        return false;
    }
    let stopped = record
        .agent_meta
        .as_ref()
        .and_then(|meta| meta.stopped_at.as_deref())
        .is_some_and(|value| !value.is_empty());
    if stopped
        && !marker_may_exist(
            &Path::new(&record.artifact_dir).join("running.json"),
        )
        && !marker_may_exist(
            &Path::new(&record.artifact_dir).join("waiting.json"),
        )
    {
        return true;
    }

    let pid = record
        .agent_meta
        .as_ref()
        .and_then(|meta| meta.pid)
        .or_else(|| record.running.as_ref().and_then(|running| running.pid));
    pid.filter(|pid| *pid > 1)
        .and_then(|pid| i32::try_from(pid).ok())
        .is_some_and(process_is_missing)
}

/// Treat marker existence errors as uncertainty. A dangling symlink still
/// counts as a marker entry because `symlink_metadata` does not follow it.
fn marker_may_exist(path: &Path) -> bool {
    match fs::symlink_metadata(path) {
        Ok(_) => true,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(_) => true,
    }
}

/// Scan one artifact timestamp directory under `projects_root`.
///
/// Returns `None` when `artifact_dir` is not a directory in the canonical
/// `projects_root/<project>/artifacts/<workflow>/<timestamp>` layout.
pub fn scan_agent_artifact_dir(
    projects_root: &Path,
    artifact_dir: &Path,
    options: &AgentArtifactScanOptionsWire,
) -> Option<AgentArtifactRecordWire> {
    scan_agent_artifact_dir_observed(
        projects_root,
        artifact_dir,
        options,
        |_| (),
    )
    .map(|(record, ())| record)
}

/// [`scan_agent_artifact_dir`], calling `before_read` on the resolved
/// directory before any marker file is read.
pub(crate) fn scan_agent_artifact_dir_observed<T>(
    projects_root: &Path,
    artifact_dir: &Path,
    options: &AgentArtifactScanOptionsWire,
    before_read: impl FnOnce(&Path) -> T,
) -> Option<(AgentArtifactRecordWire, T)> {
    let candidate =
        exact_artifact_candidate(projects_root, artifact_dir, options)?;
    let observed = before_read(&candidate.artifact_dir);
    let mut stats = AgentArtifactScanStatsWire::default();
    let record = scan_artifact_dir(
        &candidate.project_name,
        &candidate.project_dir,
        &candidate.workflow_dir_name,
        &candidate.artifact_dir,
        options,
        &mut stats,
    );
    Some((record, observed))
}

/// The directory [`scan_agent_artifact_dir`] would read, without reading it.
pub(crate) fn resolve_scannable_artifact_dir(
    projects_root: &Path,
    artifact_dir: &Path,
    options: &AgentArtifactScanOptionsWire,
) -> Option<PathBuf> {
    exact_artifact_candidate(projects_root, artifact_dir, options)
        .map(|candidate| candidate.artifact_dir)
}

fn exact_artifact_candidate(
    projects_root: &Path,
    artifact_dir: &Path,
    options: &AgentArtifactScanOptionsWire,
) -> Option<ArtifactCandidate> {
    let resolved_artifact_dir =
        resolve_agent_artifact_path(projects_root, artifact_dir);
    if !resolved_artifact_dir.is_dir() {
        return None;
    }

    let parsed =
        parse_agent_artifact_path(projects_root, &resolved_artifact_dir)?;
    if !options.only_projects.is_empty()
        && !options
            .only_projects
            .iter()
            .any(|s| s == &parsed.project_name)
    {
        return None;
    }
    if !project_matches_lifecycle_states(
        &projects_root.join(&parsed.project_name),
        &parsed.project_name,
        &options.include_project_states,
    ) {
        return None;
    }
    if !options.only_workflow_dirs.is_empty()
        && !options
            .only_workflow_dirs
            .iter()
            .any(|s| s == &parsed.workflow_dir_name)
    {
        return None;
    }
    if options.only_workflow_dirs.is_empty()
        && !is_supported_workflow_dir(&parsed.workflow_dir_name)
    {
        return None;
    }
    Some(ArtifactCandidate {
        project_name: parsed.project_name.clone(),
        project_dir: projects_root.join(&parsed.project_name),
        workflow_dir_name: parsed.workflow_dir_name,
        artifact_dir: resolved_artifact_dir,
        timestamp: parsed.timestamp,
    })
}

pub(crate) fn project_filter_for_scan(
    projects_root: &Path,
    options: &AgentArtifactScanOptionsWire,
) -> Option<BTreeSet<String>> {
    let mut filter = if options.only_projects.is_empty() {
        None
    } else {
        Some(
            options
                .only_projects
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>(),
        )
    };

    if include_project_states_disabled(&options.include_project_states) {
        return filter;
    }

    let state_records = list_project_records(
        projects_root,
        &options.include_project_states,
        true,
        false,
    )
    .unwrap_or_default();
    let state_names = state_records
        .into_iter()
        .map(|record| record.project_name)
        .collect::<BTreeSet<_>>();
    filter = Some(match filter {
        Some(existing) => existing
            .intersection(&state_names)
            .cloned()
            .collect::<BTreeSet<_>>(),
        None => state_names,
    });
    filter
}

pub(crate) fn project_allowed_by_filter(
    project_name: &str,
    project_filter: Option<&BTreeSet<String>>,
) -> bool {
    match project_filter {
        Some(allowed) => allowed.contains(project_name),
        None => true,
    }
}

fn include_project_states_disabled(states: &[String]) -> bool {
    states.is_empty() || states.iter().any(|state| state == "all")
}

fn project_matches_lifecycle_states(
    project_dir: &Path,
    project_name: &str,
    include_states: &[String],
) -> bool {
    if include_project_states_disabled(include_states) {
        return true;
    }
    let Ok(include_filter) = include_states
        .iter()
        .map(|state| ProjectLifecycleState::parse_target(state))
        .collect::<Result<BTreeSet<_>, _>>()
    else {
        return false;
    };
    let project_file =
        preferred_project_spec_path(project_dir, project_name, false);
    let Ok(content) = fs::read_to_string(&project_file) else {
        return false;
    };
    let lifecycle = read_project_lifecycle_from_content(&content);
    let Ok(state) = ProjectLifecycleState::parse_target(&lifecycle.state)
    else {
        return false;
    };
    include_filter.contains(&state)
}

/// List `path` entries sorted by file name. Soft-errors increment the
/// `os_errors` counter and yield an empty list.
fn sorted_dir_entries(
    path: &Path,
    stats: &mut AgentArtifactScanStatsWire,
) -> Vec<PathBuf> {
    let read_dir = match fs::read_dir(path) {
        Ok(rd) => rd,
        Err(err) => {
            if err.kind() != io::ErrorKind::NotFound {
                stats.os_errors += 1;
            }
            return Vec::new();
        }
    };
    let mut entries: Vec<PathBuf> = Vec::new();
    for entry in read_dir {
        match entry {
            Ok(e) => entries.push(e.path()),
            Err(_) => stats.os_errors += 1,
        }
    }
    entries.sort_by(|a, b| {
        a.file_name()
            .unwrap_or_default()
            .cmp(b.file_name().unwrap_or_default())
    });
    entries
}

fn scan_artifact_dir(
    project_name: &str,
    project_dir: &Path,
    workflow_dir_name: &str,
    artifact_dir: &Path,
    options: &AgentArtifactScanOptionsWire,
    stats: &mut AgentArtifactScanStatsWire,
) -> AgentArtifactRecordWire {
    let project_file =
        preferred_project_spec_path(project_dir, project_name, false);

    let agent_meta =
        load_marker_object(&artifact_dir.join("agent_meta.json"), stats)
            .map(|m| agent_meta_from_object(&m));

    let done_path = artifact_dir.join("done.json");
    let has_done_marker = done_path.exists();
    let done = if has_done_marker && options.include_done_markers {
        match load_marker_object(&done_path, stats) {
            Some(m) => Some(done_marker_from_object(&m)),
            // Mirror Python: "done.json exists but unreadable" still counts
            // as a completed-marker presence; expose a default DoneMarkerWire
            // so `record.done.is_some()` agrees with `has_done_marker`.
            None => Some(DoneMarkerWire::default()),
        }
    } else {
        None
    };

    let running = load_marker_object(&artifact_dir.join("running.json"), stats)
        .map(|m| running_marker_from_object(&m));

    let waiting = if options.include_waiting {
        load_marker_object(&artifact_dir.join("waiting.json"), stats)
            .map(|m| waiting_marker_from_object(&m))
    } else {
        None
    };

    let pending_question_path = artifact_dir.join("pending_question.json");
    let pending_question = if pending_question_path.exists() {
        match load_marker_object(&pending_question_path, stats) {
            Some(m) => Some(pending_question_marker_from_object(&m)),
            // Marker present but unreadable: surface a default record so
            // `record.pending_question.is_some()` agrees with existence.
            None => Some(PendingQuestionMarkerWire::default()),
        }
    } else {
        None
    };

    let workflow_state = if options.include_workflow_state {
        load_marker_object(&artifact_dir.join("workflow_state.json"), stats)
            .map(|m| workflow_state_from_object(&m))
    } else {
        None
    };

    let plan_path = if options.capacity_only {
        None
    } else {
        load_marker_object(&artifact_dir.join("plan_path.json"), stats)
            .map(|m| plan_path_from_object(&m))
    };

    let mut prompt_steps: Vec<PromptStepMarkerWire> = Vec::new();
    if options.include_prompt_step_markers && !options.capacity_only {
        let mut step_files: Vec<PathBuf> =
            sorted_dir_entries(artifact_dir, stats)
                .into_iter()
                .filter(|p| {
                    if !p.is_file() {
                        return false;
                    }
                    let name =
                        p.file_name().and_then(|n| n.to_str()).unwrap_or("");
                    name.starts_with("prompt_step_") && name.ends_with(".json")
                })
                .collect();
        step_files.sort_by(|a, b| {
            a.file_name()
                .unwrap_or_default()
                .cmp(b.file_name().unwrap_or_default())
        });
        for step_file in step_files {
            if let Some(obj) = load_marker_object(&step_file, stats) {
                stats.prompt_step_markers_parsed += 1;
                let file_name = step_file
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default();
                prompt_steps.push(prompt_step_from_object(file_name, &obj));
            }
        }
    }

    let raw_prompt_snippet =
        if options.include_raw_prompt_snippets && !options.capacity_only {
            read_raw_prompt_snippet(
                artifact_dir,
                options.max_prompt_snippet_bytes as usize,
                stats,
            )
        } else {
            None
        };

    let used_macros = if options.capacity_only {
        Vec::new()
    } else {
        load_used_macros(&select_used_macros_path(artifact_dir), stats)
    };

    AgentArtifactRecordWire {
        project_name: project_name.to_string(),
        project_dir: project_dir.to_string_lossy().into_owned(),
        project_file: project_file.to_string_lossy().into_owned(),
        workflow_dir_name: workflow_dir_name.to_string(),
        artifact_dir: artifact_dir.to_string_lossy().into_owned(),
        timestamp: artifact_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(),
        agent_meta,
        done,
        running,
        waiting,
        pending_question,
        workflow_state,
        plan_path,
        prompt_steps,
        raw_prompt_snippet,
        used_macros,
        has_done_marker,
        record_shape: AgentArtifactRecordShapeWire::Full,
    }
}

/// Read `path`, parse as JSON, and return only when the top-level value
/// is a JSON object. All soft-error variants (missing, unreadable,
/// malformed, non-object) are reported by side effect on `stats`.
fn load_marker_object(
    path: &Path,
    stats: &mut AgentArtifactScanStatsWire,
) -> Option<Map<String, Value>> {
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(err) => {
            if err.kind() != io::ErrorKind::NotFound {
                stats.os_errors += 1;
            }
            return None;
        }
    };
    let value: Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(_) => {
            stats.json_decode_errors += 1;
            return None;
        }
    };
    match value {
        Value::Object(map) => {
            stats.marker_files_parsed += 1;
            Some(map)
        }
        _ => {
            stats.json_decode_errors += 1;
            None
        }
    }
}

/// Read and normalize launch-boundary macro usage from the selected
/// `macros.json`/`xprompts.json` path.
///
/// Missing and unreadable files yield no usage. Malformed JSON and valid
/// non-array payloads also yield no usage while incrementing the scanner's
/// soft-error diagnostics. The caller selects new-first; a present
/// malformed canonical file is reported here and never falls back to the
/// legacy file.
fn load_used_macros(
    path: &Path,
    stats: &mut AgentArtifactScanStatsWire,
) -> Vec<UsedMacroWire> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(err) => {
            if err.kind() != io::ErrorKind::NotFound {
                stats.os_errors += 1;
            }
            return Vec::new();
        }
    };
    let entries = match serde_json::from_slice::<Value>(&bytes) {
        Ok(Value::Array(entries)) => {
            stats.marker_files_parsed += 1;
            entries
        }
        Ok(_) | Err(_) => {
            stats.json_decode_errors += 1;
            return Vec::new();
        }
    };

    let mut by_name: BTreeMap<String, UsedMacroWire> = BTreeMap::new();
    for entry in entries {
        let Value::Object(object) = entry else {
            continue;
        };
        let Some(name) = object
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
        else {
            continue;
        };

        if let Some(existing) = by_name.get_mut(name) {
            existing.references = existing.references.saturating_add(1);
            continue;
        }

        let kind = match object.get("kind").and_then(Value::as_str) {
            Some("workflow") => "workflow",
            Some("part") => "part",
            Some("swarm") => "swarm",
            _ => "unknown",
        };
        let tags = object
            .get("tags")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|tag| !tag.is_empty())
            .map(str::to_string)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        by_name.insert(
            name.to_string(),
            UsedMacroWire {
                name: name.to_string(),
                kind: kind.to_string(),
                tags,
                references: 1,
            },
        );
    }

    by_name.into_values().collect()
}

fn read_raw_prompt_snippet(
    artifact_dir: &Path,
    max_bytes: usize,
    stats: &mut AgentArtifactScanStatsWire,
) -> Option<String> {
    let raw_path = select_raw_prompt_path(artifact_dir);
    let mut file = match fs::File::open(&raw_path) {
        Ok(f) => f,
        Err(err) => {
            if err.kind() != io::ErrorKind::NotFound {
                stats.os_errors += 1;
            }
            return None;
        }
    };
    let mut buf = String::new();
    if let Err(_err) = file.read_to_string(&mut buf) {
        stats.os_errors += 1;
        return None;
    }
    let truncated: String = buf
        .chars()
        .scan(0usize, |bytes_so_far, c| {
            let next = *bytes_so_far + c.len_utf8();
            if next > max_bytes {
                None
            } else {
                *bytes_so_far = next;
                Some(c)
            }
        })
        .collect();
    Some(truncated.trim().to_string())
}

// ---------------------------------------------------------------------------
// Coercion helpers
// ---------------------------------------------------------------------------

fn coerce_str(value: Option<&Value>) -> Option<String> {
    match value {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    }
}

fn coerce_int(value: Option<&Value>) -> Option<i64> {
    match value {
        Some(Value::Bool(_)) => None,
        Some(Value::Number(n)) => {
            if let Some(i) = n.as_i64() {
                Some(i)
            } else {
                n.as_f64().map(|f| f as i64)
            }
        }
        Some(Value::String(s)) => s.parse::<i64>().ok(),
        _ => None,
    }
}

fn coerce_float(value: Option<&Value>) -> Option<f64> {
    match value {
        Some(Value::Bool(_)) => None,
        Some(Value::Number(n)) => n.as_f64(),
        Some(Value::String(s)) => s.parse::<f64>().ok(),
        _ => None,
    }
}

fn coerce_gate_execution_failure(
    value: Option<&Value>,
) -> Option<GateExecutionFailureWire> {
    let obj = value?.as_object()?;
    if obj.is_empty() {
        return None;
    }
    let failure = GateExecutionFailureWire {
        stage: coerce_str(obj.get("stage")),
        code: coerce_str(obj.get("code")),
        message: coerce_str(obj.get("message")),
        error_record: coerce_str(obj.get("error_record")),
        error_report_path: coerce_str(obj.get("error_report_path")),
        acceptance_id: coerce_str(obj.get("acceptance_id")),
        attempt_id: coerce_str(obj.get("attempt_id")),
        outcome_id: coerce_str(obj.get("outcome_id")),
        at_unix: coerce_float(obj.get("at_unix")),
        resume_command: coerce_str(obj.get("resume_command")),
        restart_command: coerce_str(obj.get("restart_command")),
        cancel_command: coerce_str(obj.get("cancel_command")),
        recovery_actions: coerce_str(obj.get("recovery_actions")),
        bundle_path: coerce_str(obj.get("bundle_path")),
        request_id: coerce_str(obj.get("request_id")),
        request_kind: coerce_str(obj.get("request_kind")),
        resurfaced: obj
            .get("resurfaced")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        resurfaced_at: coerce_str(obj.get("resurfaced_at")),
    };
    // All-empty objects carry no signal; preserve old-record defaults.
    if failure == GateExecutionFailureWire::default() {
        return None;
    }
    Some(failure)
}

fn coerce_queue_weight(
    data: &Map<String, Value>,
) -> (Option<f64>, bool, Option<String>) {
    if !data.contains_key("queue_weight") {
        return (None, false, None);
    }
    let explicit = coerce_bool_truthy(data.get("queue_weight_explicit"));
    let value = coerce_float(data.get("queue_weight"));
    match value {
        Some(weight) if marker_queue_weight_is_valid(weight, explicit) => {
            (Some(weight), false, None)
        }
        _ => (
            None,
            true,
            Some(
                "queue_weight must be a positive finite capacity weight, \
                 or an explicit zero"
                    .to_string(),
            ),
        ),
    }
}

/// Marker-scan weight validity, mirroring `runner_capacity`'s
/// `record_weight_is_valid`: an explicit `0.0` is a valid non-occupying
/// weight (e.g. the epic-launch monitor); every other value, and every
/// implicit weight, still follows the strictly-positive `%queue`/`%q`
/// weight contract in `queue_weight_is_valid`.
fn marker_queue_weight_is_valid(weight: f64, explicit: bool) -> bool {
    if explicit {
        authored_queue_weight_is_valid(weight)
    } else {
        queue_weight_is_valid(weight)
    }
}

fn coerce_str_list(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|v| match v {
                Value::String(s) => Some(s.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn coerce_object(value: Option<&Value>) -> Option<Map<String, Value>> {
    match value {
        Some(Value::Object(m)) => Some(m.clone()),
        _ => None,
    }
}

fn coerce_imported_source_owner(
    value: Option<&Value>,
) -> Option<ImportedSourceOwnerWire> {
    let obj = value.and_then(|item| item.as_object())?;
    let username = coerce_str(obj.get("username"))?;
    let machine_name = coerce_str(obj.get("machine_name"))?;
    if username.is_empty() || machine_name.is_empty() {
        return None;
    }
    Some(ImportedSourceOwnerWire {
        username,
        machine_name,
    })
}

fn coerce_object_list(value: Option<&Value>) -> Vec<Map<String, Value>> {
    match value {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|v| match v {
                Value::Object(m) => Some(m.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn coerce_str_str_map(
    value: Option<&Value>,
) -> Option<BTreeMap<String, String>> {
    let map = match value {
        Some(Value::Object(m)) => m,
        _ => return None,
    };
    let mut out: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in map.iter() {
        if let Value::String(s) = v {
            out.insert(k.clone(), s.clone());
        }
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

fn coerce_output_variable_map(
    value: Option<&Value>,
) -> Option<BTreeMap<String, OutputVariableValue>> {
    let map = match value {
        Some(Value::Object(m)) => m,
        _ => return None,
    };
    let mut out: BTreeMap<String, OutputVariableValue> = BTreeMap::new();
    for (key, value) in map {
        if output_variable_value_within_caps(value) {
            out.insert(key.clone(), canonicalize_output_variable_value(value));
        }
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

fn output_variable_value_within_caps(value: &Value) -> bool {
    if serde_json::to_vec(value).map_or(true, |encoded| {
        encoded.len() > MAX_OUTPUT_VARIABLE_ENCODED_BYTES
    }) {
        return false;
    }

    let mut node_count = 0usize;
    let mut pending = vec![(value, 0usize)];
    while let Some((node, depth)) = pending.pop() {
        if depth > MAX_OUTPUT_VARIABLE_DEPTH {
            return false;
        }
        node_count += 1;
        if node_count > MAX_OUTPUT_VARIABLE_NODES {
            return false;
        }
        match node {
            Value::Array(items) => {
                pending.extend(items.iter().map(|item| (item, depth + 1)));
            }
            Value::Object(items) => {
                pending.extend(items.values().map(|item| (item, depth + 1)));
            }
            _ => {}
        }
    }
    true
}

fn canonicalize_output_variable_value(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(canonicalize_output_variable_value)
                .collect(),
        ),
        Value::Object(items) => {
            let mut sorted_items: Vec<_> = items.iter().collect();
            sorted_items.sort_by_key(|(key, _)| *key);
            Value::Object(
                sorted_items
                    .into_iter()
                    .map(|(key, value)| {
                        (key.clone(), canonicalize_output_variable_value(value))
                    })
                    .collect(),
            )
        }
        _ => value.clone(),
    }
}

/// Python `bool(x)` semantics: anything truthy → true.
fn coerce_bool_truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => {
            if let Some(i) = n.as_i64() {
                i != 0
            } else if let Some(u) = n.as_u64() {
                u != 0
            } else {
                n.as_f64().map(|f| f != 0.0).unwrap_or(false)
            }
        }
        Some(Value::String(s)) => !s.is_empty(),
        Some(Value::Array(a)) => !a.is_empty(),
        Some(Value::Object(o)) => !o.is_empty(),
    }
}

/// Preserve an explicitly stored boolean without truthiness coercion.
fn coerce_strict_bool(value: Option<&Value>) -> Option<bool> {
    match value {
        Some(Value::Bool(value)) => Some(*value),
        _ => None,
    }
}

/// Strict-int variant for `retry_attempt` (the Python facade only accepts
/// real `int` values here, mirroring the source dataclass field type).
fn coerce_strict_int(value: Option<&Value>) -> Option<i64> {
    match value {
        Some(Value::Bool(_)) => None,
        Some(Value::Number(n)) if n.is_i64() => n.as_i64(),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Marker -> wire converters
// ---------------------------------------------------------------------------

/// Read a hand-scanned marker key under its new `agent_session_*` spelling
/// first, falling back to the legacy `agent_family_*` spelling.
fn agent_session_str(
    data: &Map<String, Value>,
    new_key: &str,
    legacy_key: &str,
) -> Option<String> {
    coerce_str(data.get(new_key)).or_else(|| coerce_str(data.get(legacy_key)))
}

/// Maximum characters kept for any `finalizer_status` string (plan §3.3
/// C5).
const FINALIZER_STATUS_STR_CAP: usize = 120;

/// Maximum per-run instance entries kept on the scan wire (plan §3.3 C5).
const FINALIZER_STATUS_MAX_INSTANCES: usize = 16;

/// Truncate `value` to `FINALIZER_STATUS_STR_CAP` characters on char
/// boundaries.
fn cap_finalizer_status_str(value: String) -> String {
    if value.chars().count() <= FINALIZER_STATUS_STR_CAP {
        return value;
    }
    value.chars().take(FINALIZER_STATUS_STR_CAP).collect()
}

/// Coerce an optional string for the `finalizer_status` summary, capping
/// it at the C5 string ceiling.
fn coerce_finalizer_status_str(value: Option<&Value>) -> Option<String> {
    coerce_str(value).map(cap_finalizer_status_str)
}

/// Coerce an optional timestamp for the `finalizer_status` summary,
/// dropping negative, NaN, infinite and non-numeric values.
fn coerce_finalizer_status_float(value: Option<&Value>) -> Option<f64> {
    let number = coerce_float(value)?;
    if !number.is_finite() || number < 0.0 {
        return None;
    }
    Some(number)
}

/// Coerce an optional count for the `finalizer_status` summary, dropping
/// negative and non-numeric values.
fn coerce_finalizer_status_int(value: Option<&Value>) -> Option<i64> {
    let number = coerce_int(value)?;
    if number < 0 {
        return None;
    }
    Some(number)
}

/// Coerce the `runner` object of a `finalizer_status` summary. A
/// non-object value gives `None`; unknown keys are ignored.
fn finalizer_status_runner_from_value(
    value: &Value,
) -> Option<FinalizerStatusRunnerWire> {
    let obj = value.as_object()?;
    Some(FinalizerStatusRunnerWire {
        pid: coerce_finalizer_status_int(obj.get("pid")),
        identity: coerce_finalizer_status_str(obj.get("identity")),
    })
}

/// Coerce one `finalizer_status` instance entry. Entries without a
/// (non-empty) string `id` are dropped; unknown keys are ignored.
fn finalizer_status_instance_from_value(
    value: &Value,
) -> Option<FinalizerStatusInstanceWire> {
    let obj = value.as_object()?;
    let id = coerce_finalizer_status_str(obj.get("id"))?;
    if id.is_empty() {
        return None;
    }
    Some(FinalizerStatusInstanceWire {
        id,
        status: coerce_finalizer_status_str(obj.get("status")),
        attempt: coerce_finalizer_status_int(obj.get("attempt")),
        max_attempts: coerce_finalizer_status_int(obj.get("max_attempts")),
        op: coerce_finalizer_status_str(obj.get("op")),
        step: coerce_finalizer_status_str(obj.get("step")),
        started_at: coerce_finalizer_status_float(obj.get("started_at")),
        finished_at: coerce_finalizer_status_float(obj.get("finished_at")),
        headline: coerce_finalizer_status_str(obj.get("headline")),
        warnings: coerce_finalizer_status_int(obj.get("warnings")),
        reason: coerce_finalizer_status_str(obj.get("reason")),
    })
}

/// Coerce the `finalizer_status` row summary leniently (plan §3.3 C5).
///
/// A non-object value, or a missing or empty `phase` string, gives `None`.
/// Strings are capped at 120 characters on char boundaries, at most 16
/// instances are kept, negative/NaN/non-numeric numbers are dropped, and
/// unknown keys are ignored. A malformed summary never fails the whole
/// meta.
fn finalizer_status_from_value(
    value: Option<&Value>,
) -> Option<FinalizerStatusSummaryWire> {
    let obj = value?.as_object()?;
    let phase = coerce_finalizer_status_str(obj.get("phase"))?;
    if phase.is_empty() {
        return None;
    }
    let instances = match obj.get("instances") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(finalizer_status_instance_from_value)
            .take(FINALIZER_STATUS_MAX_INSTANCES)
            .collect(),
        _ => Vec::new(),
    };
    Some(FinalizerStatusSummaryWire {
        schema_version: coerce_finalizer_status_int(obj.get("schema_version")),
        phase: Some(phase),
        reason: coerce_finalizer_status_str(obj.get("reason")),
        status: coerce_finalizer_status_str(obj.get("status")),
        plan_digest: coerce_finalizer_status_str(obj.get("plan_digest")),
        run_id: coerce_finalizer_status_str(obj.get("run_id")),
        started_at: coerce_finalizer_status_float(obj.get("started_at")),
        updated_at: coerce_finalizer_status_float(obj.get("updated_at")),
        runner: obj
            .get("runner")
            .and_then(finalizer_status_runner_from_value),
        instances,
        instance_count: coerce_finalizer_status_int(obj.get("instance_count")),
    })
}

/// Coerce an optional `created_epics` string: trimmed, with empty and
/// non-string values dropped.
fn coerce_created_epic_str(value: Option<&Value>) -> Option<String> {
    coerce_str(value)
        .map(|raw| raw.trim().to_string())
        .filter(|trimmed| !trimmed.is_empty())
}

/// Coerce one `created_epics` entry. Entries without a (non-empty)
/// string `bead_id` are dropped; unknown keys are ignored.
fn created_epic_from_value(value: &Value) -> Option<CreatedEpicWire> {
    let obj = value.as_object()?;
    let bead_id = coerce_created_epic_str(obj.get("bead_id"))?;
    Some(CreatedEpicWire {
        bead_id,
        project: coerce_created_epic_str(obj.get("project")),
        plan_ref: coerce_created_epic_str(obj.get("plan_ref")),
        created_at: coerce_created_epic_str(obj.get("created_at")),
        via: coerce_created_epic_str(obj.get("via")),
    })
}

/// Maximum `created_epics` entries kept on the scan wire.
const CREATED_EPICS_MAX_ENTRIES: usize = 64;

/// Coerce the `created_epics` record leniently. A non-array value gives an
/// empty list; a malformed entry never fails the whole meta. Bare string
/// items degrade to entries with default fields, mirroring the Python
/// converter.
fn coerce_created_epics(value: Option<&Value>) -> Vec<CreatedEpicWire> {
    match value {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| match item {
                Value::String(raw) => {
                    let bead_id = raw.trim().to_string();
                    if bead_id.is_empty() {
                        None
                    } else {
                        Some(CreatedEpicWire {
                            bead_id,
                            ..Default::default()
                        })
                    }
                }
                Value::Object(_) => created_epic_from_value(item),
                _ => None,
            })
            .take(CREATED_EPICS_MAX_ENTRIES)
            .collect(),
        _ => Vec::new(),
    }
}

/// Coerce one `wait_epic_follows` entry. Entries without a target or
/// without a persisted stage state (`launching` / `following` / `blocked`)
/// are dropped; unknown keys are ignored.
fn wait_epic_follow_entry_from_value(
    value: &Value,
) -> Option<WaitEpicFollowEntryWire> {
    let obj = value.as_object()?;
    let target = coerce_str(obj.get("target"))
        .map(|raw| raw.trim().to_string())
        .filter(|trimmed| !trimmed.is_empty())?;
    let state = coerce_str(obj.get("state"))
        .map(|raw| raw.trim().to_lowercase())
        .filter(|normalized| {
            matches!(normalized.as_str(), "launching" | "following" | "blocked")
        })?;
    let optional_str = |key: &str| {
        coerce_str(obj.get(key))
            .map(|raw| raw.trim().to_string())
            .filter(|trimmed| !trimmed.is_empty())
    };
    Some(WaitEpicFollowEntryWire {
        target,
        state,
        epic_ids: coerce_str_list(obj.get("epic_ids")),
        added_bead_ids: coerce_str_list(obj.get("added_bead_ids")),
        members: coerce_str_list(obj.get("members")),
        since: coerce_float(obj.get("since")).unwrap_or_default(),
        reason: optional_str("reason"),
        detail: optional_str("detail"),
        resume_command: optional_str("resume_command"),
        skipped_epic_ids: coerce_str_list(obj.get("skipped_epic_ids")),
    })
}

/// Maximum `wait_epic_follows` entries kept on the scan wire.
const WAIT_EPIC_FOLLOWS_MAX_ENTRIES: usize = 64;

/// Coerce the `wait_epic_follows` record leniently. A non-array value gives
/// an empty list; a malformed entry never fails the whole scan.
fn coerce_wait_epic_follows(
    value: Option<&Value>,
) -> Vec<WaitEpicFollowEntryWire> {
    match value {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| match item {
                Value::Object(_) => wait_epic_follow_entry_from_value(item),
                _ => None,
            })
            .take(WAIT_EPIC_FOLLOWS_MAX_ENTRIES)
            .collect(),
        _ => Vec::new(),
    }
}

/// Maximum `wait_turn_bindings` entries kept on the scan wire.
const WAIT_TURN_BINDINGS_MAX_ENTRIES: usize = 64;

fn trimmed_nonempty(value: Option<&Value>) -> Option<String> {
    coerce_str(value)
        .map(|raw| raw.trim().to_string())
        .filter(|trimmed| !trimmed.is_empty())
}

/// Coerce one compact `{name, turn_name}` binding. Missing fields drop
/// the entry; unknown keys are ignored.
fn wait_turn_binding_from_compact(
    value: &Value,
) -> Option<WaitTurnBindingWire> {
    let obj = value.as_object()?;
    Some(WaitTurnBindingWire {
        name: trimmed_nonempty(obj.get("name"))?,
        turn_name: trimmed_nonempty(obj.get("turn_name"))?,
    })
}

/// Derive one binding from a wait identity record. Requires `target:
/// "turn"` and a non-empty `turn_name`. `history_only` fork sources are
/// skipped. `name` prefers `requested`, then `name`.
fn wait_turn_binding_from_record(value: &Value) -> Option<WaitTurnBindingWire> {
    let obj = value.as_object()?;
    if trimmed_nonempty(obj.get("target"))?.as_str() != "turn" {
        return None;
    }
    if coerce_bool_truthy(obj.get("history_only")) {
        return None;
    }
    Some(WaitTurnBindingWire {
        name: trimmed_nonempty(obj.get("requested"))
            .or_else(|| trimmed_nonempty(obj.get("name")))?,
        turn_name: trimmed_nonempty(obj.get("turn_name"))?,
    })
}

fn push_unique_wait_turn_binding(
    bindings: &mut Vec<WaitTurnBindingWire>,
    seen: &mut BTreeSet<String>,
    binding: WaitTurnBindingWire,
) -> bool {
    if !seen.insert(binding.name.clone()) {
        return bindings.len() >= WAIT_TURN_BINDINGS_MAX_ENTRIES;
    }
    bindings.push(binding);
    bindings.len() >= WAIT_TURN_BINDINGS_MAX_ENTRIES
}

/// Coerce `wait_turn_bindings` leniently. An explicit compact field wins
/// when present; otherwise the scanner derives from `wait_for_artifacts`
/// then non-history-only `wait_for_fork_sources`. A malformed entry never
/// fails the whole scan. First name wins; cap 64.
fn coerce_wait_turn_bindings(
    data: &Map<String, Value>,
) -> Vec<WaitTurnBindingWire> {
    if let Some(value) = data.get("wait_turn_bindings") {
        return match value {
            Value::Array(items) => {
                let mut bindings = Vec::new();
                let mut seen = BTreeSet::new();
                for item in items {
                    if let Value::Object(_) = item {
                        if let Some(binding) =
                            wait_turn_binding_from_compact(item)
                        {
                            if push_unique_wait_turn_binding(
                                &mut bindings,
                                &mut seen,
                                binding,
                            ) {
                                break;
                            }
                        }
                    }
                }
                bindings
            }
            _ => Vec::new(),
        };
    }
    let mut bindings = Vec::new();
    let mut seen = BTreeSet::new();
    for key in ["wait_for_artifacts", "wait_for_fork_sources"] {
        let Some(Value::Array(items)) = data.get(key) else {
            continue;
        };
        for item in items {
            let Some(binding) = wait_turn_binding_from_record(item) else {
                continue;
            };
            if push_unique_wait_turn_binding(&mut bindings, &mut seen, binding)
            {
                return bindings;
            }
        }
    }
    bindings
}

/// Maximum `wait_identity_targets` entries kept on the scan wire.
const WAIT_IDENTITY_TARGETS_MAX_ENTRIES: usize = 64;

const BARE_WAIT_RULE_PREVIOUS_PROMPT: &str = "previous_prompt";
const BARE_WAIT_RULE_LATEST_NAMED: &str = "latest_named";

fn wait_identity_target_from_object(
    obj: &Map<String, Value>,
) -> Option<WaitIdentityTargetWire> {
    Some(WaitIdentityTargetWire {
        artifact_dir: trimmed_nonempty(obj.get("artifact_dir"))?,
        name: trimmed_nonempty(obj.get("name")),
        requested: trimmed_nonempty(obj.get("requested")),
        target: trimmed_nonempty(obj.get("target")),
        project_name: trimmed_nonempty(obj.get("project_name")),
        timestamp: trimmed_nonempty(obj.get("timestamp")),
    })
}

fn wait_identity_target_from_record(
    value: &Value,
) -> Option<WaitIdentityTargetWire> {
    let obj = value.as_object()?;
    if coerce_bool_truthy(obj.get("history_only")) {
        return None;
    }
    wait_identity_target_from_object(obj)
}

fn push_unique_wait_identity_target(
    targets: &mut Vec<WaitIdentityTargetWire>,
    seen: &mut BTreeSet<String>,
    target: WaitIdentityTargetWire,
) -> bool {
    if !seen.insert(target.artifact_dir.clone()) {
        return targets.len() >= WAIT_IDENTITY_TARGETS_MAX_ENTRIES;
    }
    targets.push(target);
    targets.len() >= WAIT_IDENTITY_TARGETS_MAX_ENTRIES
}

/// Coerce `wait_identity_targets` leniently. An explicit compact field
/// wins when present; otherwise the scanner derives from
/// `wait_for_artifacts`. `history_only` records are skipped. First
/// `artifact_dir` wins; cap 64. A malformed entry never fails the scan.
fn coerce_wait_identity_targets(
    data: &Map<String, Value>,
) -> Vec<WaitIdentityTargetWire> {
    if let Some(value) = data.get("wait_identity_targets") {
        return match value {
            Value::Array(items) => {
                let mut targets = Vec::new();
                let mut seen = BTreeSet::new();
                for item in items {
                    let Some(obj) = item.as_object() else {
                        continue;
                    };
                    let Some(target) = wait_identity_target_from_object(obj)
                    else {
                        continue;
                    };
                    if push_unique_wait_identity_target(
                        &mut targets,
                        &mut seen,
                        target,
                    ) {
                        break;
                    }
                }
                targets
            }
            _ => Vec::new(),
        };
    }
    let mut targets = Vec::new();
    let mut seen = BTreeSet::new();
    let Some(Value::Array(items)) = data.get("wait_for_artifacts") else {
        return targets;
    };
    for item in items {
        let Some(target) = wait_identity_target_from_record(item) else {
            continue;
        };
        if push_unique_wait_identity_target(&mut targets, &mut seen, target) {
            return targets;
        }
    }
    targets
}

fn bare_wait_from_object(obj: &Map<String, Value>) -> Option<BareWaitWire> {
    let rule = trimmed_nonempty(obj.get("rule"))?;
    if rule != BARE_WAIT_RULE_PREVIOUS_PROMPT
        && rule != BARE_WAIT_RULE_LATEST_NAMED
    {
        return None;
    }
    let name = trimmed_nonempty(obj.get("name"));
    let artifact_dir = trimmed_nonempty(obj.get("artifact_dir"));
    if name.is_none() && artifact_dir.is_none() {
        return None;
    }
    Some(BareWaitWire {
        rule,
        name,
        artifact_dir,
        project_name: trimmed_nonempty(obj.get("project_name")),
        timestamp: trimmed_nonempty(obj.get("timestamp")),
    })
}

fn synthesize_bare_wait_from_predecessor(
    obj: &Map<String, Value>,
) -> Option<BareWaitWire> {
    let name = trimmed_nonempty(obj.get("name"));
    let artifact_dir = trimmed_nonempty(obj.get("artifact_dir"));
    if name.is_none() && artifact_dir.is_none() {
        return None;
    }
    Some(BareWaitWire {
        rule: BARE_WAIT_RULE_PREVIOUS_PROMPT.to_string(),
        name,
        artifact_dir,
        project_name: trimmed_nonempty(obj.get("project_name")),
        timestamp: trimmed_nonempty(obj.get("timestamp")),
    })
}

/// Coerce `bare_wait` leniently. An explicit field wins when present,
/// including a malformed value (dropped, never synthesized). Otherwise
/// the scanner synthesizes `previous_prompt` from
/// `batch_predecessor_context`. Unknown `rule` values are dropped. At
/// least one of `name` / `artifact_dir` is required.
fn coerce_bare_wait(data: &Map<String, Value>) -> Option<BareWaitWire> {
    if let Some(value) = data.get("bare_wait") {
        return match value {
            Value::Object(obj) => bare_wait_from_object(obj),
            _ => None,
        };
    }
    match data.get("batch_predecessor_context") {
        Some(Value::Object(obj)) => synthesize_bare_wait_from_predecessor(obj),
        _ => None,
    }
}

/// Read and validate the stored `%tab` placement for one meta object.
///
/// The raw value is canonicalized (trimmed, lowercased) through
/// `canonicalize_agent_tab_name`. The explicit `%tab:main` placeholder is
/// stored as absent, and invalid values are dropped so one bad meta never
/// fails the whole scan.
fn agent_tab_from_object(data: &Map<String, Value>) -> Option<String> {
    let raw = coerce_str(data.get("agent_tab"))?;
    crate::agent_tab::canonicalize_agent_tab_name(&raw)
        .ok()
        .and_then(|canonical| canonical.stored_name().map(str::to_string))
}

pub(super) fn agent_meta_from_object(
    data: &Map<String, Value>,
) -> AgentMetaWire {
    let legacy_parallel =
        coerce_bool_truthy(data.get("agent_session_parallel"))
            || coerce_bool_truthy(data.get("agent_family_parallel"));
    let raw_agent_session =
        agent_session_str(data, "agent_session", "agent_family");
    let agent_clan = coerce_str(data.get("agent_clan")).or_else(|| {
        if legacy_parallel {
            raw_agent_session.clone()
        } else {
            None
        }
    });
    let agent_session = if legacy_parallel {
        None
    } else {
        raw_agent_session
    };
    let agent_session_role = if legacy_parallel {
        None
    } else {
        agent_session_str(data, "agent_session_role", "agent_family_role")
    };
    let (queue_weight, queue_weight_invalid, queue_weight_error) =
        coerce_queue_weight(data);
    let (queue_capacity, queue_capacity_explicit) =
        crate::queue_directive::queue_capacity_from_map(data);
    let queue_capacity_multiplier =
        crate::queue_directive::queue_capacity_multiplier_from_map(data);

    let autonomy = autonomy_record_from_value(data.get("autonomy"));
    // When the core-owned record is present it wins over stale legacy
    // keys, so fleet facts and the gateway keep working once Python
    // stops writing them.
    let (approve, auto_approve_plan_action) = match &autonomy {
        Some(record) => {
            let projection =
                crate::autonomy::autonomy_legacy_projection(record);
            (projection.approve, projection.auto_approve_plan_action)
        }
        None => (
            coerce_bool_truthy(data.get("approve")),
            coerce_str(data.get("auto_approve_plan_action")),
        ),
    };
    AgentMetaWire {
        name: coerce_str(data.get("name")),
        artifact_agent_id: coerce_str(data.get("artifact_agent_id")),
        artifact_source_dir: coerce_str(data.get("artifact_source_dir")),
        changespec_name: coerce_str(data.get("changespec_name")),
        cl_name: coerce_str(data.get("cl_name")),
        bead_id: coerce_str(data.get("bead_id")),
        plan_path: coerce_str(data.get("plan_path")),
        sdd_prompt_path: coerce_str(data.get("sdd_prompt_path")),
        sdd_plan_path: coerce_str(data.get("sdd_plan_path")),
        epic_plan_ref: coerce_str(data.get("epic_plan_ref")),
        question_request_path: coerce_str(data.get("question_request_path")),
        question_response_path: coerce_str(data.get("question_response_path")),
        question_session_id: coerce_str(data.get("question_session_id")),
        epic_bead_id: coerce_str(data.get("epic_bead_id")),
        phase_bead_id: coerce_str(data.get("phase_bead_id")),
        commit_changespec_name: coerce_str(data.get("commit_changespec_name")),
        commit_entry_id: coerce_str(data.get("commit_entry_id")),
        commit_result: coerce_str(data.get("commit_result")),
        commit_diff_path: coerce_str(data.get("commit_diff_path")),
        parent_agent_timestamp: coerce_str(data.get("parent_agent_timestamp")),
        parent_agent_name: coerce_str(data.get("parent_agent_name")),
        workflow_name: coerce_str(data.get("workflow_name")),
        agent_clan,
        agent_clan_generation: coerce_str(data.get("agent_clan_generation")),
        clan_tribe: coerce_str(data.get("clan_tribe")),
        clan_summary: coerce_str(data.get("clan_summary")),
        agent_session,
        agent_session_role,
        agent_session_parallel: legacy_parallel,
        source_machine: coerce_str(data.get("source_machine")),
        imported_source_owner: coerce_imported_source_owner(
            data.get("imported_source_owner"),
        ),
        plan_chain_root: coerce_bool_truthy(data.get("plan_chain_root")),
        tribe: coerce_str(data.get("tribe"))
            .or_else(|| coerce_str(data.get("tag"))),
        agent_tab: agent_tab_from_object(data),
        agent_tab_source: coerce_str(data.get("agent_tab_source")),
        output_variables: coerce_output_variable_map(
            data.get("output_variables"),
        )
        .unwrap_or_default(),
        output_path: coerce_str(data.get("output_path")),
        pid: coerce_int(data.get("pid")),
        process_identity: coerce_str(data.get("process_identity")),
        model: coerce_str(data.get("model")),
        llm_provider: coerce_str(data.get("llm_provider")),
        reasoning_effort: coerce_str(data.get("reasoning_effort")),
        model_alias: coerce_str(data.get("model_alias")),
        model_alias_trail: coerce_str_list(data.get("model_alias_trail")),
        model_alias_origin: coerce_str(data.get("model_alias_origin")),
        vcs_provider: coerce_str(data.get("vcs_provider")),
        role_suffix: coerce_str(data.get("role_suffix")),
        parent_timestamp: coerce_str(data.get("parent_timestamp")),
        workspace_num: coerce_int(data.get("workspace_num")),
        workspace_dir: coerce_str(data.get("workspace_dir")),
        linked_repos: coerce_object_list(data.get("linked_repos")),
        approve,
        auto_approve_plan_action,
        hidden: coerce_bool_truthy(data.get("hidden")),
        plan: coerce_bool_truthy(data.get("plan")),
        plan_approved: coerce_bool_truthy(data.get("plan_approved")),
        plan_action: coerce_str(data.get("plan_action")),
        plan_committed: coerce_strict_bool(data.get("plan_committed")),
        wait_for: coerce_str_list(data.get("wait_for")),
        wait_for_beads: coerce_str_list(data.get("wait_for_beads")),
        wait_for_hoods: coerce_str_list(data.get("wait_for_hoods")),
        wait_duration: coerce_float(data.get("wait_duration")),
        wait_until: coerce_str(data.get("wait_until")),
        wait_priority: coerce_int(data.get("wait_priority")),
        queue_capacity,
        queue_capacity_explicit,
        queue_capacity_multiplier,
        wait_runners: None,
        wait_runners_explicit: false,
        queue_weight,
        queue_weight_explicit: coerce_bool_truthy(
            data.get("queue_weight_explicit"),
        ),
        queue_weight_invalid,
        queue_weight_error,
        monitor_queue_weight_overridden: coerce_bool_truthy(
            data.get("monitor_queue_weight_overridden"),
        ),
        runner_claim_owner_key: coerce_str(data.get("runner_claim_owner_key"))
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty()),
        wait_completed_at: coerce_str(data.get("wait_completed_at")),
        plan_submitted_at: coerce_str_list(data.get("plan_submitted_at")),
        epic_started_at: coerce_str(data.get("epic_started_at")),
        feedback_submitted_at: coerce_str_list(
            data.get("feedback_submitted_at"),
        ),
        questions_submitted_at: coerce_str_list(
            data.get("questions_submitted_at"),
        ),
        retry_started_at: coerce_str_list(data.get("retry_started_at")),
        run_started_at: coerce_str(data.get("run_started_at")),
        stopped_at: coerce_str(data.get("stopped_at")),
        retry_of_timestamp: coerce_str(data.get("retry_of_timestamp")),
        retry_attempt: coerce_strict_int(data.get("retry_attempt")),
        retry_chain_root_timestamp: coerce_str(
            data.get("retry_chain_root_timestamp"),
        ),
        retried_as_timestamp: coerce_str(data.get("retried_as_timestamp")),
        retry_terminal: coerce_bool_truthy(data.get("retry_terminal")),
        retry_error_category: coerce_str(data.get("retry_error_category")),
        agent_session_turn: agent_session_turn_from_object(data),
        monitor_diagnostic_manifest_ref: coerce_str(
            data.get("monitor_diagnostic_manifest_ref"),
        ),
        monitor_retained_log_ref: coerce_str(
            data.get("monitor_retained_log_ref"),
        ),
        continuation_monitor_result_id: coerce_str(
            data.get("continuation_monitor_result_id"),
        ),
        continuation_monitor_result_ref: coerce_str(
            data.get("continuation_monitor_result_ref"),
        ),
        continuation_node_ref: coerce_str(data.get("continuation_node_ref")),
        continuation_manifest_ref: coerce_str(
            data.get("continuation_manifest_ref"),
        ),
        continuation_budget_decision_path: coerce_str(
            data.get("continuation_budget_decision_path"),
        ),
        monitor_followup_budget_decision_path: coerce_str(
            data.get("monitor_followup_budget_decision_path"),
        ),
        turn_kind: turn_kind_from_object(data),
        proc_id: coerce_str(data.get("proc_id")),
        finalizer_status: finalizer_status_from_value(
            data.get("finalizer_status"),
        ),
        created_epics: coerce_created_epics(data.get("created_epics")),
        wait_for_epics_of: coerce_str_list(data.get("wait_for_epics_of")),
        wait_epic_follows: coerce_wait_epic_follows(
            data.get("wait_epic_follows"),
        ),
        auto_approve_argument: coerce_str(data.get("auto_approve_argument")),
        autonomy,
        auto_restart: coerce_object(data.get("auto_restart")),
        wait_turn_bindings: coerce_wait_turn_bindings(data),
        wait_identity_targets: coerce_wait_identity_targets(data),
        bare_wait: coerce_bare_wait(data),
        escalation_lineage: coerce_object(data.get("escalation_lineage")),
        prompt_origin: coerce_str(data.get("prompt_origin")),
        launch_bead_id: coerce_str(data.get("launch_bead_id")),
        launch_bead_close_event: coerce_str(
            data.get("launch_bead_close_event"),
        ),
        model_pacing: coerce_object(data.get("model_pacing")),
        agent_role: coerce_str(data.get("agent_role")),
        role_grant: coerce_object(data.get("role_grant")),
        queue_roles: coerce_object(data.get("queue_roles")),
        urgency_level: coerce_urgency_level(data.get("urgency_level")),
        urgency_source: coerce_str(data.get("urgency_source")),
        role_capacity: coerce_object(data.get("role_capacity")),
    }
}

fn coerce_urgency_level(value: Option<&Value>) -> Option<u32> {
    value
        .and_then(Value::as_u64)
        .and_then(|level| u32::try_from(level).ok())
}

/// Read the core-owned autonomy record, tolerantly: a malformed record
/// degrades to `None` (legacy keys decide) instead of failing the scan.
fn autonomy_record_from_value(
    value: Option<&Value>,
) -> Option<crate::autonomy::AutonomyRecordWire> {
    let obj = value?.as_object()?;
    serde_json::from_value::<crate::autonomy::AutonomyRecordWire>(
        Value::Object(obj.clone()),
    )
    .ok()
    .map(|record| crate::autonomy::autonomy_effective_record(&record))
}

/// Fold the flat `monitor_*` / `gate_*` marker keys into one
/// [`AgentSessionTurnWire`], the compatibility projection for on-disk
/// `agent_meta.json` / `done.json` files, which still carry the flat shape.
///
/// An agent session turn is either a monitor or a gate, never both -- the
/// two are independent inheritance chains keyed off different launch
/// mechanisms. If both prefixes are somehow present, `agent_session_role`
/// disambiguates rather than silently dropping one side.
///
/// A nested `agent_session_turn` object (falling back to a legacy nested
/// `agent_session_shell` object, then to `family_shell`) wins over the flat
/// keys when present, so newer writers can emit the folded shape directly.
/// When several keys are present, the newest spelling wins.
fn nested_turn_object(
    data: &Map<String, Value>,
) -> Option<&Map<String, Value>> {
    data.get("agent_session_turn")
        .or_else(|| data.get("agent_session_shell"))
        .or_else(|| data.get("family_shell"))
        .and_then(|value| value.as_object())
}

/// Read the metadata member kind, preferring `turn_kind` over the legacy
/// `shell_kind` spelling. A legacy `proc` input is stored as `monitor`.
fn turn_kind_from_object(data: &Map<String, Value>) -> Option<String> {
    let kind = coerce_str(data.get("turn_kind"))
        .or_else(|| coerce_str(data.get("shell_kind")))?;
    if kind == "proc" {
        Some("monitor".to_string())
    } else {
        Some(kind)
    }
}

fn agent_session_turn_from_object(
    data: &Map<String, Value>,
) -> Option<AgentSessionTurnWire> {
    if let Some(nested) = nested_turn_object(data) {
        if let Ok(mut turn) = serde_json::from_value::<AgentSessionTurnWire>(
            Value::Object(nested.clone()),
        ) {
            if turn.kind == "monitor" {
                let stage_held =
                    coerce_bool_truthy(data.get("monitor_stage_held"));
                turn.state = project_monitor_turn_state(
                    turn.state.as_deref(),
                    stage_held,
                );
            }
            return Some(turn);
        }
    }
    let mut has_monitor = data.keys().any(|k| k.starts_with("monitor_"));
    let mut has_gate = data.keys().any(|k| k.starts_with("gate_"));
    if has_monitor && has_gate {
        has_monitor =
            agent_session_str(data, "agent_session_role", "agent_family_role")
                .as_deref()
                != Some("gate");
        has_gate = !has_monitor;
    }
    if has_monitor {
        return Some(AgentSessionTurnWire {
            kind: "monitor".to_string(),
            id: coerce_str(data.get("monitor_id")),
            state: project_monitor_turn_state(
                coerce_str(data.get("monitor_state")).as_deref(),
                coerce_bool_truthy(data.get("monitor_stage_held")),
            ),
            label: coerce_str(data.get("monitor_label")),
            reason: coerce_str(data.get("monitor_reason")),
            start_status: coerce_str(data.get("monitor_start_status")),
            stop_status: coerce_str(data.get("monitor_stop_status")),
            timeout_seconds: coerce_float(data.get("monitor_timeout_seconds")),
            elapsed_seconds: coerce_float(data.get("monitor_elapsed_seconds")),
            output_path: coerce_str(data.get("monitor_output_path")),
            output_truncated: coerce_bool_truthy(
                data.get("monitor_output_truncated"),
            ),
            request_fingerprint: coerce_str(
                data.get("monitor_request_fingerprint"),
            ),
            next_action: coerce_str(data.get("monitor_next_action")),
            next_output: coerce_str(data.get("monitor_next_output")),
            next_model: coerce_str(data.get("monitor_next_model")),
            completion_ref: coerce_str(data.get("monitor_completion_ref")),
            profile: coerce_str(data.get("monitor_profile")),
            policy_digest: coerce_str(data.get("monitor_policy_digest")),
            followup_agent: coerce_str(data.get("monitor_followup_agent")),
            followup_outcome: coerce_str(data.get("monitor_followup_outcome")),
            followup_error: coerce_str(data.get("monitor_followup_error")),
            followup_degraded_reason: coerce_str(
                data.get("monitor_followup_degraded_reason"),
            ),
            followup_prompt_path: coerce_str(
                data.get("monitor_followup_prompt_path"),
            ),
            followup_attempt_id: coerce_str(
                data.get("monitor_followup_attempt_id"),
            ),
            followup_attempt_fingerprint: coerce_str(
                data.get("monitor_followup_attempt_fingerprint"),
            ),
            followup_attempt_stage: coerce_str(
                data.get("monitor_followup_attempt_stage"),
            ),
            followup_error_stage: coerce_str(
                data.get("monitor_followup_error_stage"),
            ),
            followup_error_type: coerce_str(
                data.get("monitor_followup_error_type"),
            ),
            host_completion_status: coerce_str(
                data.get("monitor_host_completion_status"),
            ),
            host_completion_message: coerce_str(
                data.get("monitor_host_completion_message"),
            ),
            host_completion_reason: coerce_str(
                data.get("monitor_host_completion_reason"),
            ),
            monitor: Some(AgentSessionTurnMonitorWire {
                command: coerce_str(data.get("monitor_command")),
                cwd: coerce_str(data.get("monitor_cwd")),
                exit_code: coerce_int(data.get("monitor_exit_code")),
                starter_agent: coerce_str(data.get("monitor_starter_agent")),
                tail_lines: coerce_int(data.get("monitor_tail_lines")),
                pgid: coerce_int(data.get("monitor_pgid")),
                supervisor_identity: coerce_str(
                    data.get("monitor_supervisor_identity"),
                ),
                settled: coerce_bool_truthy(data.get("monitor_settled")),
                idle_timeout_seconds: coerce_float(
                    data.get("monitor_idle_timeout_seconds"),
                ),
            }),
            gate: None,
        });
    }
    if has_gate {
        return Some(AgentSessionTurnWire {
            kind: "gate".to_string(),
            id: coerce_str(data.get("gate_id")),
            state: coerce_str(data.get("gate_state")),
            label: coerce_str(data.get("gate_label")),
            reason: coerce_str(data.get("gate_reason")),
            start_status: coerce_str(data.get("gate_start_status")),
            stop_status: coerce_str(data.get("gate_stop_status")),
            timeout_seconds: coerce_float(data.get("gate_timeout_seconds")),
            elapsed_seconds: coerce_float(data.get("gate_elapsed_seconds")),
            output_path: coerce_str(data.get("gate_output_path")),
            output_truncated: coerce_bool_truthy(
                data.get("gate_output_truncated"),
            ),
            request_fingerprint: coerce_str(
                data.get("gate_request_fingerprint"),
            ),
            next_action: coerce_str(data.get("gate_next_action")),
            next_output: coerce_str(data.get("gate_next_output")),
            next_model: coerce_str(data.get("gate_next_model")),
            completion_ref: None,
            profile: None,
            policy_digest: None,
            followup_agent: coerce_str(data.get("gate_followup_agent")),
            followup_outcome: coerce_str(data.get("gate_followup_outcome")),
            followup_error: coerce_str(data.get("gate_followup_error")),
            followup_degraded_reason: coerce_str(
                data.get("gate_followup_degraded_reason"),
            ),
            followup_prompt_path: coerce_str(
                data.get("gate_followup_prompt_path"),
            ),
            followup_attempt_id: coerce_str(
                data.get("gate_followup_attempt_id"),
            ),
            followup_attempt_fingerprint: coerce_str(
                data.get("gate_followup_attempt_fingerprint"),
            ),
            followup_attempt_stage: coerce_str(
                data.get("gate_followup_attempt_stage"),
            ),
            followup_error_stage: coerce_str(
                data.get("gate_followup_error_stage"),
            ),
            followup_error_type: coerce_str(
                data.get("gate_followup_error_type"),
            ),
            host_completion_status: None,
            host_completion_message: None,
            host_completion_reason: None,
            monitor: None,
            gate: Some(AgentSessionTurnGateWire {
                kind: coerce_str(data.get("gate_kind")),
                accent: coerce_str(data.get("gate_accent")),
                creator_agent: coerce_str(data.get("gate_creator_agent")),
                next_fork: coerce_str(data.get("gate_next_fork")),
                workspace_policy: coerce_str(data.get("gate_workspace_policy")),
                bundle_path: coerce_str(data.get("gate_bundle_path")),
                notification_id: coerce_str(data.get("gate_notification_id")),
                decision_path: coerce_str(data.get("gate_decision_path")),
                claim_holder_pid: coerce_int(data.get("gate_claim_holder_pid")),
                failure: coerce_gate_execution_failure(
                    data.get("gate_execution_failure"),
                ),
            }),
        });
    }
    None
}

fn done_marker_from_object(data: &Map<String, Value>) -> DoneMarkerWire {
    let outcome = coerce_str(data.get("outcome"));
    let recovery = coerce_recovery(data.get("recovery"));
    let status_label =
        crate::agent_hijack::agent_hijack_status_for_done_marker(
            outcome.as_deref(),
            recovery.as_ref(),
        )
        .map(str::to_string)
        .or_else(|| coerce_str(data.get("status_label")));
    DoneMarkerWire {
        outcome,
        finished_at: coerce_float(data.get("finished_at")),
        finished_at_estimated: coerce_bool_truthy(
            data.get("finished_at_estimated"),
        ),
        cl_name: coerce_str(data.get("cl_name")),
        project_file: coerce_str(data.get("project_file")),
        workspace_num: coerce_int(data.get("workspace_num")),
        workspace_dir: coerce_str(data.get("workspace_dir")),
        pid: coerce_int(data.get("pid")),
        model: coerce_str(data.get("model")),
        llm_provider: coerce_str(data.get("llm_provider")),
        vcs_provider: coerce_str(data.get("vcs_provider")),
        name: coerce_str(data.get("name")),
        plan_path: coerce_str(data.get("plan_path")),
        diff_path: coerce_str(data.get("diff_path")),
        markdown_pdf_paths: coerce_str_list(data.get("markdown_pdf_paths")),
        image_paths: coerce_str_list(data.get("image_paths")),
        video_paths: coerce_str_list(data.get("video_paths")),
        response_path: coerce_str(data.get("response_path")),
        output_path: coerce_str(data.get("output_path")),
        step_output: coerce_object(data.get("step_output")),
        error: coerce_str(data.get("error")),
        traceback: coerce_str(data.get("traceback")),
        retried_as_timestamp: coerce_str(data.get("retried_as_timestamp")),
        retry_chain_root_timestamp: coerce_str(
            data.get("retry_chain_root_timestamp"),
        ),
        retry_error_category: coerce_str(data.get("retry_error_category")),
        approve: coerce_bool_truthy(data.get("approve")),
        hidden: coerce_bool_truthy(data.get("hidden")),
        repeat_stopped: coerce_bool_truthy(data.get("repeat_stopped")),
        stopped_by: coerce_str(data.get("stopped_by")),
        stop_reason: coerce_str(data.get("stop_reason")),
        strand_stood_down: coerce_bool_truthy(data.get("strand_stood_down")),
        imported_transaction_key: coerce_str(
            data.get("imported_transaction_key"),
        ),
        source_machine: coerce_str(data.get("source_machine")),
        imported_source_owner: coerce_imported_source_owner(
            data.get("imported_source_owner"),
        ),
        status_label,
        agent_session_turn: agent_session_turn_from_object(data),
        monitor_diagnostic_manifest_ref: coerce_str(
            data.get("monitor_diagnostic_manifest_ref"),
        ),
        monitor_retained_log_ref: coerce_str(
            data.get("monitor_retained_log_ref"),
        ),
        continuation_monitor_result_id: coerce_str(
            data.get("continuation_monitor_result_id"),
        ),
        continuation_monitor_result_ref: coerce_str(
            data.get("continuation_monitor_result_ref"),
        ),
        continuation_node_ref: coerce_str(data.get("continuation_node_ref")),
        continuation_manifest_ref: coerce_str(
            data.get("continuation_manifest_ref"),
        ),
        continuation_budget_decision_path: coerce_str(
            data.get("continuation_budget_decision_path"),
        ),
        monitor_followup_budget_decision_path: coerce_str(
            data.get("monitor_followup_budget_decision_path"),
        ),
        recovery,
    }
}

fn coerce_recovery(value: Option<&Value>) -> Option<AgentRecoveryWire> {
    let obj = value.and_then(|item| item.as_object())?;
    if obj.is_empty() {
        return None;
    }
    Some(AgentRecoveryWire {
        state: coerce_str(obj.get("state")),
        reason: coerce_str(obj.get("reason")),
        reason_text: coerce_str(obj.get("reason_text")),
        requested_at: coerce_str(obj.get("requested_at")),
        updated_at: coerce_str(obj.get("updated_at")),
        episode_id: coerce_str(obj.get("episode_id")),
        ledger_key: coerce_str(obj.get("ledger_key")),
        kind: coerce_str(obj.get("kind")),
        hijack_id: coerce_str(obj.get("hijack_id")),
        action: coerce_str(obj.get("action")),
        successor: coerce_str(obj.get("successor")),
        model_changed: obj.get("model_changed").and_then(Value::as_bool),
        origin: coerce_str(obj.get("origin")),
        restart_id: coerce_str(obj.get("restart_id")),
    })
}

fn running_marker_from_object(data: &Map<String, Value>) -> RunningMarkerWire {
    RunningMarkerWire {
        pid: coerce_int(data.get("pid")),
        process_identity: coerce_str(data.get("process_identity")),
        cl_name: coerce_str(data.get("cl_name")),
        model: coerce_str(data.get("model")),
        llm_provider: coerce_str(data.get("llm_provider")),
        vcs_provider: coerce_str(data.get("vcs_provider")),
        workspace_dir: coerce_str(data.get("workspace_dir")),
    }
}

fn waiting_marker_from_object(data: &Map<String, Value>) -> WaitingMarkerWire {
    let (queue_weight, queue_weight_invalid, queue_weight_error) =
        coerce_queue_weight(data);
    let (queue_capacity, queue_capacity_explicit) =
        crate::queue_directive::queue_capacity_from_map(data);
    let queue_capacity_multiplier =
        crate::queue_directive::queue_capacity_multiplier_from_map(data);
    WaitingMarkerWire {
        waiting_for: coerce_str_list(data.get("waiting_for")),
        wait_for_beads: coerce_str_list(data.get("wait_for_beads")),
        wait_for_hoods: coerce_str_list(data.get("wait_for_hoods")),
        wait_duration: coerce_float(data.get("wait_duration")),
        wait_until: coerce_str(data.get("wait_until")),
        queue_capacity,
        queue_capacity_multiplier,
        queue_capacity_from_role: data
            .get("queue_capacity_from_role")
            .and_then(Value::as_bool)
            .unwrap_or_default(),
        urgency_level: coerce_urgency_level(data.get("urgency_level")),
        urgency_capacity: data
            .get("urgency_capacity")
            .and_then(Value::as_bool)
            .unwrap_or_default(),
        urgency_priority: data
            .get("urgency_priority")
            .and_then(Value::as_bool)
            .unwrap_or_default(),
        wait_priority: coerce_int(data.get("wait_priority")),
        queue_weight,
        queue_weight_explicit: coerce_bool_truthy(
            data.get("queue_weight_explicit"),
        ),
        queue_weight_invalid,
        queue_weight_error,
        wait_priority_explicit: wait_priority_explicit_from_object(data),
        queue_capacity_explicit,
        wait_runners: None,
        wait_runners_explicit: false,
        slot_requested_at: coerce_str(data.get("slot_requested_at")),
        eligible_since: coerce_str(data.get("eligible_since")),
        wait_for_epics_of: coerce_str_list(data.get("wait_for_epics_of")),
        wait_epic_follows: coerce_wait_epic_follows(
            data.get("wait_epic_follows"),
        ),
        wait_turn_bindings: coerce_wait_turn_bindings(data),
        wait_identity_targets: coerce_wait_identity_targets(data),
    }
}

fn wait_priority_explicit_from_object(
    data: &Map<String, Value>,
) -> Option<bool> {
    match data.get("wait_priority_explicit") {
        None | Some(Value::Null) => None,
        Some(value) => Some(coerce_bool_truthy(Some(value))),
    }
}

fn pending_question_marker_from_object(
    data: &Map<String, Value>,
) -> PendingQuestionMarkerWire {
    PendingQuestionMarkerWire {
        session_id: coerce_str(data.get("session_id")),
        request_path: coerce_str(data.get("request_path")),
        submitted_at: coerce_str(data.get("submitted_at")),
    }
}

fn workflow_step_from_object(
    data: &Map<String, Value>,
) -> WorkflowStepStateWire {
    WorkflowStepStateWire {
        name: coerce_str(data.get("name")).unwrap_or_default(),
        status: coerce_str(data.get("status"))
            .unwrap_or_else(|| "pending".to_string()),
        output: coerce_object(data.get("output")),
        output_types: coerce_str_str_map(data.get("output_types")),
        error: coerce_str(data.get("error")),
        traceback: coerce_str(data.get("traceback")),
    }
}

fn workflow_state_from_object(data: &Map<String, Value>) -> WorkflowStateWire {
    let mut steps: Vec<WorkflowStepStateWire> = Vec::new();
    if let Some(Value::Array(raw_steps)) = data.get("steps") {
        for step in raw_steps {
            if let Value::Object(map) = step {
                steps.push(workflow_step_from_object(map));
            }
        }
    }
    let cl_name = match data.get("context") {
        Some(Value::Object(ctx)) => coerce_str(ctx.get("cl_name")),
        _ => None,
    };
    WorkflowStateWire {
        workflow_name: coerce_str(data.get("workflow_name"))
            .unwrap_or_else(|| "unknown".to_string()),
        cl_name,
        status: coerce_str(data.get("status"))
            .unwrap_or_else(|| "running".to_string()),
        pid: coerce_int(data.get("pid")),
        appears_as_agent: coerce_bool_truthy(data.get("appears_as_agent")),
        is_anonymous: coerce_bool_truthy(data.get("is_anonymous")),
        hidden: coerce_bool_truthy(data.get("hidden")),
        current_step_index: coerce_int(data.get("current_step_index"))
            .unwrap_or(0),
        start_time: coerce_str(data.get("start_time")),
        error: coerce_str(data.get("error")),
        traceback: coerce_str(data.get("traceback")),
        activity: coerce_str(data.get("activity")),
        pdf_status: match data.get("pdf_status") {
            Some(Value::Object(map)) => Some(map.clone()),
            _ => None,
        },
        steps,
    }
}

fn prompt_step_from_object(
    file_name: String,
    data: &Map<String, Value>,
) -> PromptStepMarkerWire {
    PromptStepMarkerWire {
        file_name,
        workflow_name: coerce_str(data.get("workflow_name"))
            .unwrap_or_else(|| "unknown".to_string()),
        step_name: coerce_str(data.get("step_name"))
            .unwrap_or_else(|| "unknown".to_string()),
        step_type: coerce_str(data.get("step_type"))
            .unwrap_or_else(|| "agent".to_string()),
        step_source: coerce_str(data.get("step_source")),
        step_index: coerce_int(data.get("step_index")),
        total_steps: coerce_int(data.get("total_steps")),
        parent_step_index: coerce_int(data.get("parent_step_index")),
        parent_total_steps: coerce_int(data.get("parent_total_steps")),
        status: coerce_str(data.get("status"))
            .unwrap_or_else(|| "completed".to_string()),
        hidden: coerce_bool_truthy(data.get("hidden")),
        is_pre_prompt_step: coerce_bool_truthy(data.get("is_pre_prompt_step")),
        embedded_workflow_name: coerce_str(data.get("embedded_workflow_name")),
        artifacts_dir: coerce_str(data.get("artifacts_dir")),
        diff_path: coerce_str(data.get("diff_path")),
        response_path: coerce_str(data.get("response_path")),
        error: coerce_str(data.get("error")),
        traceback: coerce_str(data.get("traceback")),
        model: coerce_str(data.get("model")),
        llm_provider: coerce_str(data.get("llm_provider")),
        reasoning_effort: coerce_str(data.get("reasoning_effort")),
        model_alias: coerce_str(data.get("model_alias")),
        model_alias_trail: coerce_str_list(data.get("model_alias_trail")),
        model_alias_origin: coerce_str(data.get("model_alias_origin")),
        output: coerce_object(data.get("output")),
        output_types: coerce_str_str_map(data.get("output_types")),
    }
}

fn plan_path_from_object(data: &Map<String, Value>) -> PlanPathMarkerWire {
    PlanPathMarkerWire {
        plan_path: coerce_str(data.get("plan_path")),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::{json, Map, Value};
    use tempfile::tempdir;

    use super::*;

    pub(super) fn write_json(path: &Path, payload: Value) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, serde_json::to_string(&payload).unwrap()).unwrap();
    }

    pub(super) fn capacity_artifact_dir(
        projects: &Path,
        timestamp: &str,
    ) -> PathBuf {
        projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join(timestamp)
    }

    pub(super) fn write_capacity_meta(
        projects: &Path,
        timestamp: &str,
        meta: Value,
    ) -> PathBuf {
        let artifact = capacity_artifact_dir(projects, timestamp);
        write_json(&artifact.join("agent_meta.json"), meta);
        artifact
    }

    fn scan_capacity_records(projects: &Path) -> AgentArtifactScanWire {
        scan_agent_artifacts(
            projects,
            AgentArtifactScanOptionsWire {
                capacity_only: true,
                ..AgentArtifactScanOptionsWire::default()
            },
        )
    }

    fn runner_capacity_record_from_scan(
        record: &AgentArtifactRecordWire,
    ) -> crate::runner_capacity::RunnerCapacityRecordWire {
        let meta = record.agent_meta.as_ref();
        let waiting = record.waiting.as_ref();
        let pid = meta.and_then(|meta| meta.pid).or_else(|| {
            record.running.as_ref().and_then(|running| running.pid)
        });
        let stopped = meta
            .and_then(|meta| meta.stopped_at.as_deref())
            .is_some_and(|value| !value.is_empty());
        let live = pid == Some(i64::from(std::process::id())) && !stopped;
        let queue_weight = waiting
            .and_then(|waiting| waiting.queue_weight)
            .or_else(|| meta.and_then(|meta| meta.queue_weight));
        let queue_weight_explicit = waiting
            .map(|waiting| waiting.queue_weight_explicit)
            .or_else(|| meta.map(|meta| meta.queue_weight_explicit))
            .unwrap_or(false);
        let queue_weight_invalid = waiting
            .map(|waiting| waiting.queue_weight_invalid)
            .or_else(|| meta.map(|meta| meta.queue_weight_invalid))
            .unwrap_or(false);
        let queue_capacity = waiting
            .and_then(|waiting| waiting.queue_capacity.or(waiting.wait_runners))
            .or_else(|| {
                meta.and_then(|meta| meta.queue_capacity.or(meta.wait_runners))
            });
        let queue_capacity_explicit = waiting
            .map(|waiting| {
                waiting.queue_capacity_explicit || waiting.wait_runners_explicit
            })
            .or_else(|| {
                meta.map(|meta| {
                    meta.queue_capacity_explicit || meta.wait_runners_explicit
                })
            })
            .unwrap_or(false);
        let tribes = meta
            .into_iter()
            .flat_map(|meta| [meta.tribe.as_ref(), meta.clan_tribe.as_ref()])
            .flatten()
            .filter(|tribe| !tribe.is_empty())
            .cloned()
            .collect::<Vec<_>>();

        serde_json::from_value(serde_json::json!({
            "artifact_dir": record.artifact_dir,
            "project_name": record.project_name,
            "workflow_dir_name": record.workflow_dir_name,
            "timestamp": record.timestamp,
            "agent_name": meta.and_then(|meta| meta.name.as_ref()),
            "workflow": meta.and_then(|meta| meta.workflow_name.as_ref()),
            "clan": meta.and_then(|meta| meta.agent_clan.as_ref()),
            "tribe": meta.and_then(|meta| meta.tribe.as_ref().or(meta.clan_tribe.as_ref())),
            "tribes": tribes,
            "has_agent_meta": meta.is_some(),
            "has_done_marker": record.has_done_marker,
            "appears_as_agent": record.workflow_state.as_ref().is_none_or(|state| state.appears_as_agent),
            "live": live,
            "pending_question": record.pending_question.is_some(),
            "pid": pid,
            "run_started_at": meta.and_then(|meta| meta.run_started_at.as_ref()),
            "parent_timestamp": meta.and_then(|meta| meta.parent_timestamp.as_ref()),
            "agent_session": meta.and_then(|meta| meta.agent_session.as_ref()),
            "agent_session_role": meta.and_then(|meta| meta.agent_session_role.as_ref()),
            "agent_session_parallel": meta.is_some_and(|meta| meta.agent_session_parallel),
            "runner_claim_owner_key": meta.and_then(|meta| meta.runner_claim_owner_key.as_ref()),
            "queue_weight": queue_weight,
            "queue_weight_explicit": queue_weight_explicit,
            "queue_weight_invalid": queue_weight_invalid,
            "slot_requested_at": waiting.and_then(|waiting| waiting.slot_requested_at.as_ref()),
            "queue_capacity": queue_capacity,
            "queue_capacity_explicit": queue_capacity_explicit,
            "queue_capacity_from_role": waiting.is_some_and(|w| w.queue_capacity_from_role),
            "queue_capacity_multiplier": waiting
                .and_then(|waiting| waiting.queue_capacity_multiplier)
                .or_else(|| meta.and_then(|meta| meta.queue_capacity_multiplier)),
            "wait_priority": waiting
                .and_then(|waiting| waiting.wait_priority)
                .or_else(|| meta.and_then(|meta| meta.wait_priority)),
            "eligible_since": waiting.and_then(|waiting| waiting.eligible_since.as_ref()),
        }))
        .expect("scanner record projects into runner-capacity wire")
    }

    pub(super) fn rust_capacity_snapshot(
        records: &[AgentArtifactRecordWire],
        candidate: Option<crate::runner_capacity::RunnerCapacityRecordWire>,
    ) -> crate::runner_capacity::RunnerCapacitySnapshotWire {
        let request = serde_json::from_value(serde_json::json!({
            "effective_limit": 10.0,
            "records": records
                .iter()
                .map(runner_capacity_record_from_scan)
                .collect::<Vec<_>>(),
            "candidate": candidate,
        }))
        .expect("runner-capacity request deserializes");
        crate::runner_capacity::runner_capacity_snapshot(&request)
    }

    #[test]
    fn scanner_round_trips_monitor_next_model() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120000");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "acme--mon",
                "agent_family": "acme",
                "agent_family_role": "monitor",
                "monitor_id": "m4kq",
                "monitor_next_action": "Reply to the user.",
                "monitor_next_model": "@small",
                "monitor_next_output": "auto",
                "monitor_completion_ref": "cci:test",
                "monitor_profile": "verify",
                "monitor_policy_digest": "sha256:policy",
                "monitor_followup_agent": "acme--next",
                "monitor_followup_outcome": "launched-degraded",
                "monitor_followup_degraded_reason": "workspace 0 fallback",
                "monitor_followup_prompt_path": "followup.md",
                "monitor_host_completion_status": "finalizing",
                "monitor_host_completion_message": "running finalizers",
                "monitor_host_completion_reason": "verification succeeded",
                "monitor_diagnostic_manifest_ref": "artifact:diag",
                "monitor_retained_log_ref": "artifact:log",
                "continuation_monitor_result_id": "result-1",
                "continuation_monitor_result_ref": "artifact:result",
                "continuation_node_ref": "node:1",
                "continuation_manifest_ref": "artifact:manifest",
                "continuation_budget_decision_path": "/tmp/budget.json"
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        let turn = meta.agent_session_turn.as_ref().unwrap();
        assert_eq!(turn.kind, "monitor");
        assert_eq!(turn.next_action.as_deref(), Some("Reply to the user."));
        assert_eq!(turn.next_model.as_deref(), Some("@small"));
        assert_eq!(turn.next_output.as_deref(), Some("auto"));
        assert_eq!(turn.completion_ref.as_deref(), Some("cci:test"));
        assert_eq!(turn.profile.as_deref(), Some("verify"));
        assert_eq!(turn.policy_digest.as_deref(), Some("sha256:policy"));
        assert_eq!(turn.followup_agent.as_deref(), Some("acme--next"));
        assert_eq!(
            turn.followup_degraded_reason.as_deref(),
            Some("workspace 0 fallback")
        );
        assert_eq!(turn.followup_prompt_path.as_deref(), Some("followup.md"));
        assert_eq!(turn.host_completion_status.as_deref(), Some("finalizing"));
        assert_eq!(
            turn.host_completion_message.as_deref(),
            Some("running finalizers")
        );
        assert_eq!(
            turn.host_completion_reason.as_deref(),
            Some("verification succeeded")
        );
        assert_eq!(
            meta.monitor_diagnostic_manifest_ref.as_deref(),
            Some("artifact:diag")
        );
        assert_eq!(
            meta.monitor_retained_log_ref.as_deref(),
            Some("artifact:log")
        );
        assert_eq!(
            meta.continuation_monitor_result_id.as_deref(),
            Some("result-1")
        );
        assert_eq!(
            meta.continuation_monitor_result_ref.as_deref(),
            Some("artifact:result")
        );
        assert_eq!(meta.continuation_node_ref.as_deref(), Some("node:1"));
        assert_eq!(
            meta.continuation_manifest_ref.as_deref(),
            Some("artifact:manifest")
        );
        assert_eq!(
            meta.continuation_budget_decision_path.as_deref(),
            Some("/tmp/budget.json")
        );
    }

    #[test]
    fn scanner_defaults_absent_monitor_next_model() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120100");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "legacy-monitor",
                "agent_family_role": "monitor",
                "monitor_id": "oldmon"
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        let turn = meta.agent_session_turn.as_ref().unwrap();
        assert_eq!(turn.id.as_deref(), Some("oldmon"));
        assert_eq!(turn.next_model, None);
    }

    #[test]
    fn scanner_projects_held_for_staged_with_flag() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let held = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120201");
        let staged = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120202");
        let readopted = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120203");
        write_json(
            &held.join("agent_meta.json"),
            json!({
                "name": "held-monitor",
                "monitor_id": "mon-held",
                "monitor_state": "staged",
                "monitor_stage_held": true
            }),
        );
        write_json(
            &staged.join("agent_meta.json"),
            json!({
                "name": "staged-monitor",
                "monitor_id": "mon-staged",
                "monitor_state": "staged"
            }),
        );
        write_json(
            &readopted.join("agent_meta.json"),
            json!({
                "name": "readopted-monitor",
                "monitor_id": "mon-running",
                "monitor_state": "running",
                "monitor_stage_held": true
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 3);
        let held_turn = snapshot.records[0]
            .agent_meta
            .as_ref()
            .unwrap()
            .agent_session_turn
            .as_ref()
            .unwrap();
        assert_eq!(held_turn.kind, "monitor");
        assert_eq!(held_turn.state.as_deref(), Some("held"));
        let staged_turn = snapshot.records[1]
            .agent_meta
            .as_ref()
            .unwrap()
            .agent_session_turn
            .as_ref()
            .unwrap();
        assert_eq!(staged_turn.state.as_deref(), Some("staged"));
        let running_turn = snapshot.records[2]
            .agent_meta
            .as_ref()
            .unwrap()
            .agent_session_turn
            .as_ref()
            .unwrap();
        assert_eq!(running_turn.state.as_deref(), Some("running"));
    }

    #[test]
    fn scanner_projects_held_for_nested_turn_shape() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120204");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "nested-held",
                "monitor_stage_held": true,
                "agent_session_turn": {
                    "kind": "monitor",
                    "id": "mon-nested",
                    "state": "staged"
                }
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let turn = snapshot.records[0]
            .agent_meta
            .as_ref()
            .unwrap()
            .agent_session_turn
            .as_ref()
            .unwrap();
        assert_eq!(turn.kind, "monitor");
        assert_eq!(turn.id.as_deref(), Some("mon-nested"));
        assert_eq!(turn.state.as_deref(), Some("held"));
    }

    #[test]
    fn scanner_reads_agent_session_spellings_first() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120110");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "acme--code",
                "agent_session": "acme",
                "agent_family": "stale",
                "agent_session_role": "code",
                "agent_family_role": "stale-role",
                "agent_session_shell": {"kind": "monitor", "id": "m9"},
                "monitor_id": "flat-wins-not",
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        assert_eq!(meta.agent_session.as_deref(), Some("acme"));
        assert_eq!(meta.agent_session_role.as_deref(), Some("code"));
        let turn = meta.agent_session_turn.as_ref().unwrap();
        assert_eq!(turn.kind, "monitor");
        assert_eq!(turn.id.as_deref(), Some("m9"));
    }

    #[test]
    fn scanner_projects_process_identity_from_metadata_and_running_marker() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120112");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({"name": "identity", "process_identity": "boot:99"}),
        );
        write_json(
            &artifact.join("running.json"),
            json!({"pid": 99, "process_identity": "boot:100"}),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let record = &snapshot.records[0];
        assert_eq!(
            record
                .agent_meta
                .as_ref()
                .unwrap()
                .process_identity
                .as_deref(),
            Some("boot:99")
        );
        assert_eq!(
            record.running.as_ref().unwrap().process_identity.as_deref(),
            Some("boot:100")
        );
    }

    #[test]
    fn scanner_prefers_turn_keys_and_stores_monitor_kind() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120111");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "acme--mon",
                "agent_session_turn": {"kind": "monitor", "id": "new"},
                "agent_session_shell": {"kind": "monitor", "id": "stale"},
                "family_shell": {"kind": "monitor", "id": "staler"},
                "turn_kind": "monitor",
                "shell_kind": "gate",
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        let turn = meta.agent_session_turn.as_ref().unwrap();
        assert_eq!(turn.id.as_deref(), Some("new"));
        assert_eq!(meta.turn_kind.as_deref(), Some("monitor"));
        let encoded = serde_json::to_value(meta).unwrap();
        assert_eq!(encoded["agent_session_turn"]["id"], "new");
        assert_eq!(encoded["turn_kind"], "monitor");
    }

    #[test]
    fn scanner_distinguishes_absent_valid_and_invalid_queue_weight() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let absent = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120101");
        let valid = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120102");
        let invalid = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120103");

        write_json(&absent.join("agent_meta.json"), json!({"name": "legacy"}));
        write_json(
            &valid.join("agent_meta.json"),
            json!({
                "name": "weighted",
                "queue_weight": "0.25",
                "queue_weight_explicit": true
            }),
        );
        write_json(
            &valid.join("waiting.json"),
            json!({
                "slot_requested_at": "2026-08-22T12:01:02Z",
                "queue_weight": 0.25,
                "queue_weight_explicit": true
            }),
        );
        write_json(
            &invalid.join("agent_meta.json"),
            json!({"name": "bad", "queue_weight": "NaN"}),
        );
        write_json(
            &invalid.join("waiting.json"),
            json!({
                "slot_requested_at": "2026-08-22T12:01:03Z",
                "queue_weight": 0
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 3);
        let absent_meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        assert_eq!(absent_meta.queue_weight, None);
        assert!(!absent_meta.queue_weight_invalid);

        let valid_meta = snapshot.records[1].agent_meta.as_ref().unwrap();
        assert_eq!(valid_meta.queue_weight, Some(0.25));
        assert!(valid_meta.queue_weight_explicit);
        assert!(!valid_meta.queue_weight_invalid);
        let valid_waiting = snapshot.records[1].waiting.as_ref().unwrap();
        assert_eq!(valid_waiting.queue_weight, Some(0.25));
        assert!(valid_waiting.queue_weight_explicit);
        assert!(!valid_waiting.queue_weight_invalid);

        let invalid_meta = snapshot.records[2].agent_meta.as_ref().unwrap();
        assert_eq!(invalid_meta.queue_weight, None);
        assert!(invalid_meta.queue_weight_invalid);
        assert!(invalid_meta.queue_weight_error.is_some());
        let invalid_waiting = snapshot.records[2].waiting.as_ref().unwrap();
        assert_eq!(invalid_waiting.queue_weight, None);
        assert!(invalid_waiting.queue_weight_invalid);
        assert!(invalid_waiting.queue_weight_error.is_some());
    }

    #[test]
    fn scanner_accepts_explicit_zero_queue_weight_but_rejects_implicit_zero() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let explicit_zero = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260913120101");
        let implicit_zero = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260913120102");

        write_json(
            &explicit_zero.join("agent_meta.json"),
            json!({
                "name": "epic-launch-monitor",
                "queue_weight": 0,
                "queue_weight_explicit": true
            }),
        );
        write_json(
            &explicit_zero.join("waiting.json"),
            json!({
                "slot_requested_at": "2026-09-13T12:01:01Z",
                "queue_weight": 0.0,
                "queue_weight_explicit": true
            }),
        );
        write_json(
            &implicit_zero.join("agent_meta.json"),
            json!({"name": "no-directive", "queue_weight": 0}),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 2);

        let explicit_meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        assert_eq!(explicit_meta.queue_weight, Some(0.0));
        assert!(explicit_meta.queue_weight_explicit);
        assert!(!explicit_meta.queue_weight_invalid);
        assert_eq!(explicit_meta.queue_weight_error, None);
        let explicit_waiting = snapshot.records[0].waiting.as_ref().unwrap();
        assert_eq!(explicit_waiting.queue_weight, Some(0.0));
        assert!(explicit_waiting.queue_weight_explicit);
        assert!(!explicit_waiting.queue_weight_invalid);

        let implicit_meta = snapshot.records[1].agent_meta.as_ref().unwrap();
        assert_eq!(implicit_meta.queue_weight, None);
        assert!(!implicit_meta.queue_weight_explicit);
        assert!(implicit_meta.queue_weight_invalid);
        assert!(implicit_meta.queue_weight_error.is_some());
    }

    #[test]
    fn scanner_projects_runner_claim_owner_key_and_ignores_blank() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let present = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260910120101");
        let blank = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260910120102");
        write_json(
            &present.join("agent_meta.json"),
            json!({
                "name": "owned",
                "runner_claim_owner_key": "fam:parallel:20260910120000"
            }),
        );
        write_json(
            &blank.join("agent_meta.json"),
            json!({
                "name": "blank",
                "runner_claim_owner_key": "   "
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 2);
        let present_meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        assert_eq!(
            present_meta.runner_claim_owner_key.as_deref(),
            Some("fam:parallel:20260910120000")
        );
        let blank_meta = snapshot.records[1].agent_meta.as_ref().unwrap();
        assert_eq!(blank_meta.runner_claim_owner_key, None);
    }

    #[test]
    fn scanner_round_trips_gate_turn_metadata() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260822120200");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "acme--gate",
                "agent_family": "acme",
                "agent_family_role": "gate",
                "gate_id": "gate-1",
                "gate_kind": "approval",
                "gate_state": "pending",
                "gate_start_status": "WAITING",
                "gate_stop_status": "ANSWERED",
                "gate_accent": "#0BCDEC",
                "gate_output_path": "gate.out",
                "gate_output_truncated": true,
                "gate_creator_agent": "acme--0",
                "gate_followup_agent": "acme--1",
                "gate_next_action": "Resume after gate.",
                "gate_next_fork": "family",
                "gate_next_output": "summary",
                "gate_next_model": "@large",
                "gate_followup_outcome": "launched",
                "gate_followup_error": "claim moved late",
                "gate_followup_degraded_reason": "workspace unavailable",
                "gate_followup_prompt_path": "gate_followup.md",
                "gate_followup_attempt_id": "att-1",
                "gate_followup_attempt_fingerprint": "sha256:cafe",
                "gate_followup_attempt_stage": "launched",
                "gate_followup_error_stage": "recording",
                "gate_followup_error_type": "OSError",
                "gate_elapsed_seconds": 2.5,
                "gate_label": "approval/gate-1",
                "gate_reason": "Need owner approval",
                "gate_timeout_seconds": 600.0,
                "gate_request_fingerprint": "sha256:cafe",
                "gate_workspace_policy": "inherit",
                "gate_bundle_path": "gate_bundle.json",
                "gate_notification_id": "notif-1",
                "gate_decision_path": "gate_decision.md",
                "shell_kind": "gate",
                "proc_id": "proc-gate"
            }),
        );
        write_json(
            &artifact.join("done.json"),
            json!({
                "outcome": "gated",
                "gate_id": "gate-1",
                "gate_kind": "approval",
                "gate_state": "answered",
                "gate_elapsed_seconds": 2.5,
                "status_label": "ANSWERED",
                "gate_output_path": "gate.out",
                "gate_output_truncated": true,
                "gate_bundle_path": "gate_bundle.json",
                "gate_notification_id": "notif-1",
                "gate_followup_outcome": "launched",
                "gate_followup_error": "claim moved late",
                "gate_followup_degraded_reason": "workspace unavailable",
                "gate_followup_prompt_path": "gate_followup.md"
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let record = &snapshot.records[0];
        let meta = record.agent_meta.as_ref().unwrap();
        let meta_turn = meta.agent_session_turn.as_ref().unwrap();
        assert_eq!(meta_turn.kind, "gate");
        assert_eq!(meta_turn.id.as_deref(), Some("gate-1"));
        assert_eq!(meta_turn.state.as_deref(), Some("pending"));
        assert_eq!(meta_turn.next_model.as_deref(), Some("@large"));
        assert_eq!(meta_turn.followup_attempt_id.as_deref(), Some("att-1"));
        assert_eq!(
            meta_turn.followup_attempt_stage.as_deref(),
            Some("launched")
        );
        assert_eq!(meta_turn.followup_error_type.as_deref(), Some("OSError"));
        assert!(meta_turn.output_truncated);
        let meta_gate = meta_turn.gate.as_ref().unwrap();
        assert_eq!(
            meta_gate.decision_path.as_deref(),
            Some("gate_decision.md")
        );
        assert_eq!(meta.turn_kind.as_deref(), Some("gate"));
        let done = record.done.as_ref().unwrap();
        let done_turn = done.agent_session_turn.as_ref().unwrap();
        assert_eq!(done_turn.state.as_deref(), Some("answered"));
        assert_eq!(done_turn.elapsed_seconds, Some(2.5));
        assert!(done_turn.output_truncated);
        assert_eq!(
            done_turn.followup_prompt_path.as_deref(),
            Some("gate_followup.md")
        );
    }

    #[test]
    fn scanner_round_trips_alias_trail_and_origin() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260816120000");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "trail-agent",
                "model_alias": "coder",
                "model_alias_trail": ["coder", "large"],
                "model_alias_origin": "directive"
            }),
        );
        write_json(
            &artifact.join("prompt_step_001_plan.json"),
            json!({
                "workflow_name": "wf",
                "step_name": "plan",
                "step_type": "agent",
                "status": "completed",
                "model_alias": "coder",
                "model_alias_trail": ["coder", "large"],
                "model_alias_origin": "directive"
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        assert_eq!(meta.model_alias.as_deref(), Some("coder"));
        assert_eq!(
            meta.model_alias_trail,
            vec!["coder".to_string(), "large".to_string()]
        );
        assert_eq!(meta.model_alias_origin.as_deref(), Some("directive"));
        let step = &snapshot.records[0].prompt_steps[0];
        assert_eq!(
            step.model_alias_trail,
            vec!["coder".to_string(), "large".to_string()]
        );
        assert_eq!(step.model_alias_origin.as_deref(), Some("directive"));
    }

    #[test]
    fn scanner_defaults_absent_alias_trail_and_origin() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260816120100");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "legacy-agent",
                "model_alias": "large"
            }),
        );
        write_json(
            &artifact.join("prompt_step_001_plan.json"),
            json!({
                "workflow_name": "wf",
                "step_name": "plan",
                "step_type": "agent",
                "status": "completed",
                "model_alias": "large"
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        let meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        assert_eq!(meta.model_alias.as_deref(), Some("large"));
        assert!(meta.model_alias_trail.is_empty());
        assert_eq!(meta.model_alias_origin, None);
        let step = &snapshot.records[0].prompt_steps[0];
        assert!(step.model_alias_trail.is_empty());
        assert_eq!(step.model_alias_origin, None);
    }

    fn write_done_dir(projects: &Path, timestamp: &str) {
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join(timestamp);
        write_json(
            &artifact.join("agent_meta.json"),
            json!({"name": format!("done-{timestamp}")}),
        );
        write_json(
            &artifact.join("done.json"),
            json!({"outcome": "completed"}),
        );
        write_json(
            &artifact.join("plan_path.json"),
            json!({"plan_path": "plans/example.md"}),
        );
        write_json(
            &artifact.join("xprompts.json"),
            json!([{"name": "coder", "kind": "part"}]),
        );
    }

    #[test]
    fn capacity_only_skips_done_dirs_before_parsing_markers() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        for i in 0..20 {
            write_done_dir(&projects, &format!("2026042712{i:04}"));
        }
        let running = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260427130000");
        write_json(&running.join("agent_meta.json"), json!({"name": "runner"}));
        write_json(
            &running.join("running.json"),
            json!({"pid": std::process::id()}),
        );
        let waiting = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260427140000");
        write_json(&waiting.join("agent_meta.json"), json!({"name": "waiter"}));
        write_json(
            &waiting.join("waiting.json"),
            json!({"slot_requested_at": "2026-04-27T14:00:00Z"}),
        );

        let full_scan = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(full_scan.records.len(), 22);

        let capacity_scan = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire {
                capacity_only: true,
                ..AgentArtifactScanOptionsWire::default()
            },
        );
        assert_eq!(capacity_scan.records.len(), 2);
        assert!(capacity_scan
            .records
            .iter()
            .all(|record| !record.has_done_marker));
        // Every dir is still counted as visited (observability), but only
        // the two non-done dirs get their marker files parsed.
        assert_eq!(capacity_scan.stats.artifact_dirs_visited, 22);
        assert!(
            capacity_scan.stats.marker_files_parsed
                < full_scan.stats.marker_files_parsed
        );
        assert_eq!(capacity_scan.stats.marker_files_parsed, 4);
    }

    #[test]
    fn capacity_only_preserves_capacity_snapshot_fields() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let waiting = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260427150000");
        write_json(
            &waiting.join("agent_meta.json"),
            json!({
                "name": "waiter",
                "agent_family": "acme",
                "agent_family_role": null,
                "parent_timestamp": "20260427140000",
                "runner_claim_owner_key": "acme:parallel:20260427140000",
            }),
        );
        write_json(
            &waiting.join("waiting.json"),
            json!({
                "slot_requested_at": "2026-04-27T15:00:00Z",
                "eligible_since": "2026-04-27T15:00:05Z",
                "wait_priority": 3,
                "wait_runners": 1,
                "queue_weight": 2.5,
                "queue_weight_explicit": true,
            }),
        );

        let running = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260427160000");
        write_json(
            &running.join("agent_meta.json"),
            json!({"name": "runner", "pid": 5150, "run_started_at": "2026-04-27T16:00:00Z"}),
        );
        write_json(&running.join("running.json"), json!({"pid": 5150}));
        write_json(
            &running.join("workflow_state.json"),
            json!({"workflow_name": "wf", "status": "running", "appears_as_agent": true}),
        );
        write_json(
            &running.join("pending_question.json"),
            json!({"session_id": "sess-1"}),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire {
                capacity_only: true,
                ..AgentArtifactScanOptionsWire::default()
            },
        );
        assert_eq!(snapshot.records.len(), 2);

        let waiting_record = snapshot
            .records
            .iter()
            .find(|r| r.timestamp == "20260427150000")
            .unwrap();
        let waiting_marker = waiting_record.waiting.as_ref().unwrap();
        assert_eq!(
            waiting_marker.slot_requested_at.as_deref(),
            Some("2026-04-27T15:00:00Z")
        );
        assert_eq!(
            waiting_marker.eligible_since.as_deref(),
            Some("2026-04-27T15:00:05Z")
        );
        assert_eq!(waiting_marker.wait_priority, Some(3));
        assert_eq!(waiting_marker.queue_capacity, Some(1));
        assert!(!waiting_marker.queue_capacity_explicit);
        assert_eq!(waiting_marker.queue_weight, Some(2.5));
        assert!(waiting_marker.queue_weight_explicit);
        let waiting_meta = waiting_record.agent_meta.as_ref().unwrap();
        assert_eq!(
            waiting_meta.parent_timestamp.as_deref(),
            Some("20260427140000")
        );
        assert_eq!(
            waiting_meta.runner_claim_owner_key.as_deref(),
            Some("acme:parallel:20260427140000")
        );

        let running_record = snapshot
            .records
            .iter()
            .find(|r| r.timestamp == "20260427160000")
            .unwrap();
        assert_eq!(running_record.running.as_ref().unwrap().pid, Some(5150));
        assert_eq!(running_record.agent_meta.as_ref().unwrap().pid, Some(5150));
        assert!(
            running_record
                .workflow_state
                .as_ref()
                .unwrap()
                .appears_as_agent
        );
        assert!(running_record.pending_question.is_some());
    }

    #[test]
    fn capacity_only_omits_plan_path_and_used_macros() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let running = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260427170000");
        write_json(&running.join("agent_meta.json"), json!({"name": "runner"}));
        write_json(
            &running.join("running.json"),
            json!({"pid": std::process::id()}),
        );
        write_json(
            &running.join("plan_path.json"),
            json!({"plan_path": "plans/example.md"}),
        );
        write_json(
            &running.join("xprompts.json"),
            json!([{"name": "coder", "kind": "part"}]),
        );

        let capacity_scan = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire {
                capacity_only: true,
                ..AgentArtifactScanOptionsWire::default()
            },
        );
        assert_eq!(capacity_scan.records.len(), 1);
        assert!(capacity_scan.records[0].plan_path.is_none());
        assert!(capacity_scan.records[0].used_macros.is_empty());

        let full_scan = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert!(full_scan.records[0].plan_path.is_some());
        assert!(!full_scan.records[0].used_macros.is_empty());
    }

    #[test]
    fn capacity_only_keeps_active_dir_without_running_or_waiting_marker() {
        // A turn can occupy a runner slot via `agent_meta.run_started_at`
        // alone (home-mode runs only write `running.json`); capacity_only
        // must not drop such dirs just because neither marker file exists.
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let started = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260427180000");
        write_json(
            &started.join("agent_meta.json"),
            json!({"name": "starting", "run_started_at": "2026-04-27T18:00:00Z"}),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire {
                capacity_only: true,
                ..AgentArtifactScanOptionsWire::default()
            },
        );
        assert_eq!(snapshot.records.len(), 1);
        assert!(!snapshot.records[0].has_done_marker);
        assert!(snapshot.records[0].running.is_none());
        assert!(snapshot.records[0].waiting.is_none());
    }

    #[test]
    fn capacity_only_prunes_stopped_markerless_dirs() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        write_capacity_meta(
            &projects,
            "20260427190000",
            json!({"name": "stopped", "stopped_at": "2026-04-27T19:00:00Z"}),
        );

        let snapshot = scan_capacity_records(&projects);

        assert!(snapshot.records.is_empty());
    }

    #[test]
    fn capacity_only_keeps_stopped_dir_with_waiting_marker() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let stopped = write_capacity_meta(
            &projects,
            "20260427190001",
            json!({"name": "stopped-waiter", "stopped_at": "2026-04-27T19:00:00Z"}),
        );
        write_json(
            &stopped.join("waiting.json"),
            json!({"slot_requested_at": "2026-04-27T19:00:01Z"}),
        );

        let snapshot = scan_capacity_records(&projects);

        assert_eq!(snapshot.records.len(), 1);
        assert_eq!(snapshot.records[0].timestamp, "20260427190001");
    }

    #[cfg(unix)]
    #[test]
    fn capacity_only_prunes_dead_pid_waiters() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let dead = write_capacity_meta(
            &projects,
            "20260427190002",
            json!({"name": "dead-waiter", "pid": 1_i64 << 30}),
        );
        write_json(
            &dead.join("waiting.json"),
            json!({"slot_requested_at": "2026-04-27T19:00:02Z"}),
        );

        let snapshot = scan_capacity_records(&projects);

        assert!(snapshot.records.is_empty());
    }

    #[test]
    fn capacity_only_keeps_live_pid_dirs() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        write_capacity_meta(
            &projects,
            "20260427190003",
            json!({"name": "live", "pid": std::process::id()}),
        );

        let snapshot = scan_capacity_records(&projects);

        assert_eq!(snapshot.records.len(), 1);
        assert_eq!(
            snapshot.records[0]
                .agent_meta
                .as_ref()
                .and_then(|meta| meta.pid),
            Some(i64::from(std::process::id()))
        );
    }

    #[test]
    fn capacity_only_keeps_dirs_without_a_pid() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        write_capacity_meta(
            &projects,
            "20260427190004",
            json!({"name": "no-pid"}),
        );

        let snapshot = scan_capacity_records(&projects);

        assert_eq!(snapshot.records.len(), 1);
    }

    #[test]
    fn capacity_only_keeps_stopped_dirs_with_pending_questions() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let stopped = write_capacity_meta(
            &projects,
            "20260427190005",
            json!({"name": "question", "stopped_at": "2026-04-27T19:00:05Z"}),
        );
        write_json(
            &stopped.join("pending_question.json"),
            json!({"session_id": "session-1"}),
        );

        let snapshot = scan_capacity_records(&projects);

        assert_eq!(snapshot.records.len(), 1);
        assert!(snapshot.records[0].pending_question.is_some());
    }

    #[test]
    fn capacity_only_prunes_in_exact_artifact_scans() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let stopped = write_capacity_meta(
            &projects,
            "20260427190006",
            json!({"name": "stopped", "stopped_at": "2026-04-27T19:00:06Z"}),
        );
        let live = write_capacity_meta(
            &projects,
            "20260427190007",
            json!({"name": "live", "pid": std::process::id()}),
        );

        let snapshot = scan_agent_artifact_dirs(
            &projects,
            &[stopped, live],
            AgentArtifactScanOptionsWire {
                capacity_only: true,
                ..AgentArtifactScanOptionsWire::default()
            },
        );

        assert_eq!(snapshot.records.len(), 1);
        assert_eq!(snapshot.records[0].timestamp, "20260427190007");
    }

    #[test]
    fn capacity_only_re_admits_transitive_lineage_ancestors() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let root = write_capacity_meta(
            &projects,
            "20260427200000",
            json!({"name": "stopped-root", "stopped_at": "2026-04-27T20:00:00Z"}),
        );
        let middle = write_capacity_meta(
            &projects,
            "20260427200001",
            json!({
                "name": "dead-middle",
                "pid": 1_i64 << 30,
                "parent_timestamp": "20260427200000"
            }),
        );
        write_json(
            &middle.join("waiting.json"),
            json!({"slot_requested_at": "2026-04-27T20:00:01Z"}),
        );
        write_capacity_meta(
            &projects,
            "20260427200002",
            json!({
                "name": "live-child",
                "pid": std::process::id(),
                "parent_timestamp": "20260427200001"
            }),
        );

        let snapshot = scan_capacity_records(&projects);
        let timestamps = snapshot
            .records
            .iter()
            .map(|record| record.timestamp.as_str())
            .collect::<BTreeSet<_>>();

        assert_eq!(timestamps.len(), 3);
        assert!(timestamps.contains("20260427200000"));
        assert!(timestamps.contains("20260427200001"));
        assert!(timestamps.contains("20260427200002"));
        assert!(root.exists());
    }

    #[test]
    fn capacity_only_re_admits_owner_key_neighbours() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        write_capacity_meta(
            &projects,
            "20260427210000",
            json!({
                "name": "stopped-owner-peer",
                "stopped_at": "2026-04-27T21:00:00Z",
                "runner_claim_owner_key": "shared-owner"
            }),
        );
        write_capacity_meta(
            &projects,
            "20260427210001",
            json!({
                "name": "live-owner",
                "pid": std::process::id(),
                "runner_claim_owner_key": " shared-owner "
            }),
        );

        let snapshot = scan_capacity_records(&projects);

        assert_eq!(snapshot.records.len(), 2);
        assert_eq!(snapshot.records[0].timestamp, "20260427210000");
    }

    #[test]
    fn capacity_only_re_admits_clan_tribe_declarations() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        write_capacity_meta(
            &projects,
            "20260427220000",
            json!({
                "name": "stopped-tribe-source",
                "stopped_at": "2026-04-27T22:00:00Z",
                "agent_clan": "research",
                "agent_clan_generation": "generation-1",
                "clan_tribe": "nightly"
            }),
        );
        write_capacity_meta(
            &projects,
            "20260427220001",
            json!({
                "name": "live-clan-member",
                "pid": std::process::id(),
                "agent_clan": "research",
                "agent_clan_generation": "generation-1"
            }),
        );

        let snapshot = scan_capacity_records(&projects);

        assert_eq!(snapshot.records.len(), 2);
        assert_eq!(snapshot.records[0].timestamp, "20260427220000");
        assert_eq!(snapshot.clan_context.len(), 1);
        assert_eq!(
            snapshot.clan_context[0].clan_tribe.as_deref(),
            Some("nightly")
        );
    }

    #[cfg(unix)]
    #[test]
    fn capacity_only_is_decision_neutral_for_runner_capacity() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let root_timestamp = "20260427230000";
        write_capacity_meta(
            &projects,
            root_timestamp,
            json!({
                "name": "stopped-root",
                "stopped_at": "2026-04-27T23:00:00Z",
                "queue_weight": 2.5,
                "queue_weight_explicit": true
            }),
        );
        let middle = write_capacity_meta(
            &projects,
            "20260427230001",
            json!({
                "name": "dead-middle",
                "pid": 1_i64 << 30,
                "parent_timestamp": root_timestamp
            }),
        );
        write_json(
            &middle.join("waiting.json"),
            json!({"slot_requested_at": "2026-04-27T23:00:01Z"}),
        );
        write_capacity_meta(
            &projects,
            "20260427230002",
            json!({
                "name": "stopped-owner-peer",
                "stopped_at": "2026-04-27T23:00:02Z",
                "runner_claim_owner_key": "shared-owner"
            }),
        );
        let active = write_capacity_meta(
            &projects,
            "20260427230003",
            json!({
                "name": "active-owner",
                "pid": std::process::id(),
                "run_started_at": "2026-04-27T23:00:03Z",
                "runner_claim_owner_key": "shared-owner",
                "queue_weight": 3.0,
                "queue_weight_explicit": true
            }),
        );
        write_json(
            &active.join("running.json"),
            json!({"pid": std::process::id()}),
        );
        let waiter = write_capacity_meta(
            &projects,
            "20260427230004",
            json!({
                "name": "live-waiter",
                "pid": std::process::id(),
                "parent_timestamp": "20260427230001"
            }),
        );
        write_json(
            &waiter.join("waiting.json"),
            json!({"slot_requested_at": "2026-04-27T23:00:04Z"}),
        );
        write_capacity_meta(
            &projects,
            "20260427230005",
            json!({
                "name": "stopped-tribe-source",
                "stopped_at": "2026-04-27T23:00:05Z",
                "agent_clan": "research",
                "agent_clan_generation": "generation-1",
                "clan_tribe": "nightly"
            }),
        );
        write_capacity_meta(
            &projects,
            "20260427230006",
            json!({
                "name": "live-clan-member",
                "pid": std::process::id(),
                "agent_clan": "research",
                "agent_clan_generation": "generation-1"
            }),
        );
        let dead_waiter = write_capacity_meta(
            &projects,
            "20260427230007",
            json!({"name": "dead-waiter", "pid": 1_i64 << 30}),
        );
        write_json(
            &dead_waiter.join("waiting.json"),
            json!({"slot_requested_at": "2026-04-27T23:00:07Z"}),
        );
        let stopped_waiter = write_capacity_meta(
            &projects,
            "20260427230008",
            json!({
                "name": "stopped-waiter",
                "stopped_at": "2026-04-27T23:00:08Z"
            }),
        );
        write_json(
            &stopped_waiter.join("waiting.json"),
            json!({"slot_requested_at": "2026-04-27T23:00:08Z"}),
        );
        write_capacity_meta(
            &projects,
            "20260427230009",
            json!({"name": "no-pid"}),
        );
        let done = write_capacity_meta(
            &projects,
            "20260427230010",
            json!({"name": "done"}),
        );
        write_json(&done.join("done.json"), json!({"outcome": "completed"}));

        let full_scan = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        let unpruned = full_scan
            .records
            .into_iter()
            .filter(|record| !record.has_done_marker)
            .collect::<Vec<_>>();
        let pruned = scan_capacity_records(&projects);
        let candidate: crate::runner_capacity::RunnerCapacityRecordWire =
            serde_json::from_value(serde_json::json!({
                "artifact_dir": "/candidate/20260427230011",
                "project_name": "proj",
                "workflow_dir_name": "ace-run",
                "timestamp": "20260427230011",
                "agent_name": "candidate",
                "has_agent_meta": true,
                "live": true,
                "parent_timestamp": "20260427230001",
                "slot_requested_at": "2026-04-27T23:00:11Z"
            }))
            .unwrap();

        let full_capacity =
            rust_capacity_snapshot(&unpruned, Some(candidate.clone()));
        let pruned_capacity =
            rust_capacity_snapshot(&pruned.records, Some(candidate));

        assert_eq!(pruned_capacity.claims, full_capacity.claims);
        assert_eq!(pruned_capacity.waiters, full_capacity.waiters);
        assert_eq!(
            pruned_capacity.candidate_decision,
            full_capacity.candidate_decision
        );
        assert_eq!(
            pruned_capacity.occupied_capacity,
            full_capacity.occupied_capacity
        );
        assert_eq!(pruned_capacity.claims.len(), 1);
        assert_eq!(pruned_capacity.claims[0].owner_key, "proj:shared-owner");
        assert_eq!(pruned_capacity.claims[0].occupied_capacity, 3.0);
        assert_eq!(pruned_capacity.waiters.len(), 2);
        assert!(pruned_capacity.waiters.iter().any(|waiter| {
            waiter.artifact_dir.ends_with("20260427230004")
                && waiter.requested_weight == 1.0
        }));
        let decision = pruned_capacity.candidate_decision.unwrap();
        assert_eq!(decision.lineage_key, root_timestamp);
        assert_eq!(decision.inherited_weight, Some(2.5));
        assert!(pruned
            .records
            .iter()
            .any(|record| { record.timestamp == "20260427230005" }));
        assert!(!pruned
            .records
            .iter()
            .any(|record| { record.timestamp == "20260427230007" }));
    }

    #[test]
    fn scanner_preserves_canonical_legacy_and_dual_queue_capacity() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let canonical = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260913010000");
        let legacy = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260913010001");
        let dual = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260913010002");
        let omitted = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260913010003");
        let zero = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260913010004");

        write_json(
            &canonical.join("agent_meta.json"),
            json!({
                "name": "canonical",
                "queue_capacity": 100,
                "queue_capacity_explicit": true
            }),
        );
        write_json(
            &canonical.join("waiting.json"),
            json!({
                "queue_capacity": 100,
                "queue_capacity_explicit": true
            }),
        );
        write_json(
            &legacy.join("agent_meta.json"),
            json!({
                "name": "legacy",
                "wait_runners": 3,
                "wait_runners_explicit": true
            }),
        );
        write_json(
            &legacy.join("waiting.json"),
            json!({
                "wait_runners": 3,
                "wait_runners_explicit": true
            }),
        );
        write_json(
            &dual.join("agent_meta.json"),
            json!({
                "name": "dual",
                "queue_capacity": 100,
                "wait_runners": 0,
                "queue_capacity_explicit": true,
                "wait_runners_explicit": true
            }),
        );
        write_json(
            &dual.join("waiting.json"),
            json!({
                "queue_capacity": 100,
                "wait_runners": 0,
                "queue_capacity_explicit": true,
                "wait_runners_explicit": true
            }),
        );
        write_json(
            &omitted.join("agent_meta.json"),
            json!({"name": "omitted"}),
        );
        write_json(
            &zero.join("agent_meta.json"),
            json!({
                "name": "zero",
                "queue_capacity": 0,
                "queue_capacity_explicit": true
            }),
        );
        write_json(
            &zero.join("waiting.json"),
            json!({
                "queue_capacity": 0,
                "queue_capacity_explicit": true
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        let by_ts = |ts: &str| {
            snapshot
                .records
                .iter()
                .find(|record| record.timestamp == ts)
                .unwrap()
        };

        let canonical_rec = by_ts("20260913010000");
        assert_eq!(
            canonical_rec.agent_meta.as_ref().unwrap().queue_capacity,
            Some(100)
        );
        assert!(
            canonical_rec
                .agent_meta
                .as_ref()
                .unwrap()
                .queue_capacity_explicit
        );
        assert_eq!(
            canonical_rec.waiting.as_ref().unwrap().queue_capacity,
            Some(100)
        );
        assert!(
            canonical_rec
                .waiting
                .as_ref()
                .unwrap()
                .queue_capacity_explicit
        );

        let legacy_rec = by_ts("20260913010001");
        assert_eq!(
            legacy_rec.agent_meta.as_ref().unwrap().queue_capacity,
            Some(3)
        );
        assert!(
            legacy_rec
                .agent_meta
                .as_ref()
                .unwrap()
                .queue_capacity_explicit
        );
        assert_eq!(
            legacy_rec.waiting.as_ref().unwrap().queue_capacity,
            Some(3)
        );

        let dual_rec = by_ts("20260913010002");
        assert_eq!(
            dual_rec.agent_meta.as_ref().unwrap().queue_capacity,
            Some(100)
        );
        assert_eq!(
            dual_rec.waiting.as_ref().unwrap().queue_capacity,
            Some(100)
        );
        let encoded = serde_json::to_value(dual_rec).unwrap();
        assert!(encoded["agent_meta"].get("wait_runners").is_none());
        assert_eq!(encoded["waiting"]["queue_capacity"], json!(100));

        let omitted_rec = by_ts("20260913010003");
        assert_eq!(
            omitted_rec.agent_meta.as_ref().unwrap().queue_capacity,
            None
        );
        assert!(
            !omitted_rec
                .agent_meta
                .as_ref()
                .unwrap()
                .queue_capacity_explicit
        );

        let zero_rec = by_ts("20260913010004");
        assert_eq!(
            zero_rec.agent_meta.as_ref().unwrap().queue_capacity,
            Some(0)
        );
        assert!(
            zero_rec
                .agent_meta
                .as_ref()
                .unwrap()
                .queue_capacity_explicit
        );
        assert_eq!(zero_rec.waiting.as_ref().unwrap().queue_capacity, Some(0));
        assert!(zero_rec.waiting.as_ref().unwrap().queue_capacity_explicit);
    }

    #[test]
    fn scanner_reads_valid_queue_capacity_multiplier_from_meta_and_waiting() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let metadata = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260925010000");
        let waiting = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260925010001");
        let invalid = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20260925010002");
        write_json(
            &metadata.join("agent_meta.json"),
            json!({"name": "metadata", "queue_capacity_multiplier": 1.5}),
        );
        write_json(
            &waiting.join("agent_meta.json"),
            json!({"name": "waiting", "queue_capacity_multiplier": 1.5}),
        );
        write_json(
            &waiting.join("waiting.json"),
            json!({"queue_capacity_multiplier": 0.5}),
        );
        write_json(
            &invalid.join("agent_meta.json"),
            json!({"name": "invalid", "queue_capacity_multiplier": 1.0001}),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        let record = |timestamp: &str| {
            snapshot
                .records
                .iter()
                .find(|record| record.timestamp == timestamp)
                .unwrap()
        };
        assert_eq!(
            record("20260925010000")
                .agent_meta
                .as_ref()
                .unwrap()
                .queue_capacity_multiplier,
            Some(1.5)
        );
        let waiting_record = record("20260925010001");
        assert_eq!(
            waiting_record
                .agent_meta
                .as_ref()
                .unwrap()
                .queue_capacity_multiplier,
            Some(1.5)
        );
        assert_eq!(
            waiting_record
                .waiting
                .as_ref()
                .unwrap()
                .queue_capacity_multiplier,
            Some(0.5)
        );
        assert_eq!(
            record("20260925010002")
                .agent_meta
                .as_ref()
                .unwrap()
                .queue_capacity_multiplier,
            None
        );
    }

    fn meta_with_finalizer_status(value: Value) -> AgentMetaWire {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("probe"));
        data.insert("finalizer_status".to_string(), value);
        agent_meta_from_object(&data)
    }

    fn meta_with_created_epics(value: Value) -> AgentMetaWire {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("probe"));
        data.insert("created_epics".to_string(), value);
        agent_meta_from_object(&data)
    }

    fn meta_with_wait_epic_follows(value: Value) -> AgentMetaWire {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("probe"));
        data.insert("wait_epic_follows".to_string(), value);
        agent_meta_from_object(&data)
    }

    fn meta_from_pairs(pairs: &[(&str, Value)]) -> AgentMetaWire {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("probe"));
        for (key, value) in pairs {
            data.insert((*key).to_string(), value.clone());
        }
        agent_meta_from_object(&data)
    }

    fn meta_with_auto_argument(value: Value) -> AgentMetaWire {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("probe"));
        data.insert("auto_approve_argument".to_string(), value);
        agent_meta_from_object(&data)
    }

    fn meta_with_autonomy(value: Value) -> AgentMetaWire {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("probe"));
        data.insert("autonomy".to_string(), value);
        agent_meta_from_object(&data)
    }

    #[test]
    fn scanner_reads_auto_approve_argument() {
        assert_eq!(
            meta_with_auto_argument(json!("plan"))
                .auto_approve_argument
                .as_deref(),
            Some("plan")
        );
        assert_eq!(
            meta_with_auto_argument(json!("tale"))
                .auto_approve_argument
                .as_deref(),
            Some("tale")
        );
        for value in [json!(42), json!(null), json!({}), json!([])] {
            assert_eq!(
                meta_with_auto_argument(value).auto_approve_argument,
                None
            );
        }
    }

    #[test]
    fn scanner_refreshes_stale_builtin_autonomy_policy() {
        let mut record = crate::autonomy::resolve_autonomy_selection(
            Some(""),
            "prompt",
            &crate::autonomy::AutonomyActorWire::default(),
            "2026-10-09",
        )
        .unwrap();
        record.policy.gates.question = Some("first".to_string());
        record.digest = crate::autonomy::policy_digest(&record.policy);
        let meta = meta_with_autonomy(serde_json::to_value(&record).unwrap());
        assert_eq!(
            meta.autonomy,
            Some(crate::autonomy::autonomy_effective_record(&record))
        );
        assert!(meta.approve);
    }

    #[test]
    fn scanner_derives_legacy_auto_fields_from_autonomy_record() {
        let record = crate::autonomy::resolve_autonomy_selection(
            Some("tale"),
            "prompt",
            &crate::autonomy::AutonomyActorWire::default(),
            "",
        )
        .unwrap();
        let meta = meta_with_autonomy(serde_json::to_value(&record).unwrap());
        assert_eq!(meta.autonomy.as_ref(), Some(&record));
        // Stale legacy keys lose to the record projection.
        assert!(!meta.approve);
        assert_eq!(meta.auto_approve_plan_action.as_deref(), Some("tale"));

        // Without a record the legacy keys read through untouched.
        let mut data = Map::new();
        data.insert("approve".to_string(), json!(true));
        let bare = agent_meta_from_object(&data);
        assert_eq!(bare.autonomy, None);
        assert!(bare.approve);
        assert_eq!(bare.auto_approve_plan_action, None);

        // A malformed record degrades to the legacy keys.
        let degraded = meta_with_autonomy(json!({"profile": 7}));
        assert_eq!(degraded.autonomy, None);
    }

    #[test]
    fn agent_meta_wire_omits_absent_autonomy() {
        let encoded = serde_json::to_value(AgentMetaWire::default()).unwrap();
        assert!(encoded.get("autonomy").is_none());
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.autonomy, None);
    }

    fn meta_with_auto_restart(value: Value) -> AgentMetaWire {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("probe"));
        data.insert("auto_restart".to_string(), value);
        agent_meta_from_object(&data)
    }

    #[test]
    fn scanner_omits_missing_or_malformed_model_pacing() {
        let mut data = Map::new();
        for value in [json!(null), json!(7), json!([]), json!("bad")] {
            data.insert("model_pacing".to_string(), value);
            let meta = agent_meta_from_object(&data);
            assert_eq!(meta.model_pacing, None);
            let encoded = serde_json::to_value(meta).unwrap();
            assert!(encoded.get("model_pacing").is_none());
            let old: AgentMetaWire = serde_json::from_value(encoded).unwrap();
            assert_eq!(old.model_pacing, None);
        }
    }

    #[test]
    fn scanner_reads_auto_restart_object() {
        let meta = meta_with_auto_restart(json!({
            "of_artifacts_dir": "/tmp/old",
            "episode_id": "sase@9fd8a08",
            "from_rev": "9c5000f",
            "to_rev": "9fd8a08",
        }));
        let provenance = meta.auto_restart.as_ref().unwrap();
        assert_eq!(provenance["episode_id"], "sase@9fd8a08");
        assert_eq!(provenance["from_rev"], "9c5000f");
        for value in [json!("not-an-object"), json!(7), json!(null), json!([])]
        {
            assert_eq!(meta_with_auto_restart(value).auto_restart, None);
        }
    }

    #[test]
    fn agent_meta_wire_omits_absent_auto_restart() {
        let encoded = serde_json::to_value(AgentMetaWire::default()).unwrap();
        assert!(encoded.get("auto_restart").is_none());
        let decoded: AgentMetaWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.auto_restart, None);
    }

    fn meta_with_escalation_lineage(value: Value) -> AgentMetaWire {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("probe"));
        data.insert("escalation_lineage".to_string(), value);
        agent_meta_from_object(&data)
    }

    #[test]
    fn scanner_reads_escalation_lineage_object() {
        let meta = meta_with_escalation_lineage(json!({
            "incident_id": "inc-1",
            "trigger": "question",
            "from_rung": "@medium",
            "to_rung": "@xlarge",
            "predecessor": "demo",
        }));
        let lineage = meta.escalation_lineage.as_ref().unwrap();
        assert_eq!(lineage["incident_id"], "inc-1");
        assert_eq!(lineage["to_rung"], "@xlarge");
        for value in [json!("not-an-object"), json!(7), json!(null), json!([])]
        {
            assert_eq!(
                meta_with_escalation_lineage(value).escalation_lineage,
                None
            );
        }
    }

    #[test]
    fn scanner_round_trips_auto_restart_through_snapshot() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20261009120400");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "research.46.final",
                "auto_restart": {
                    "of_artifacts_dir": "/tmp/old",
                    "lineage_root": "20261009120000",
                    "episode_id": "sase@9fd8a08",
                    "from_rev": "9c5000f",
                    "to_rev": "9fd8a08"
                }
            }),
        );
        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        let provenance = meta.auto_restart.as_ref().unwrap();
        assert_eq!(provenance["episode_id"], "sase@9fd8a08");
        assert_eq!(provenance["to_rev"], "9fd8a08");
    }

    #[test]
    fn scanner_round_trips_escalation_lineage_through_snapshot() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let artifact = projects
            .join("proj")
            .join("artifacts")
            .join("ace-run")
            .join("20261212120000");
        write_json(
            &artifact.join("agent_meta.json"),
            json!({
                "name": "demo--esc",
                "escalation_lineage": {
                    "incident_id": "inc-1",
                    "trigger": "question",
                    "from_rung": "@medium",
                    "to_rung": "@xlarge",
                    "predecessor": "demo"
                }
            }),
        );
        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 1);
        let meta = snapshot.records[0].agent_meta.as_ref().unwrap();
        let lineage = meta.escalation_lineage.as_ref().unwrap();
        assert_eq!(lineage["incident_id"], "inc-1");
        assert_eq!(lineage["to_rung"], "@xlarge");
    }

    #[test]
    fn scanner_reads_the_launch_bead_tolerantly() {
        let meta = meta_from_pairs(&[
            ("launch_bead_id", json!("sase-1")),
            (
                "launch_bead_close_event",
                json!("sase-1:000003:issue_closed"),
            ),
        ]);
        assert_eq!(meta.launch_bead_id.as_deref(), Some("sase-1"));
        assert_eq!(
            meta.launch_bead_close_event.as_deref(),
            Some("sase-1:000003:issue_closed")
        );
        assert_eq!(meta.bead_id, None, "a launch bead is not an assignment");
        let meta = meta_from_pairs(&[("launch_bead_id", json!(7))]);
        assert_eq!(meta.launch_bead_id, None);
        let encoded = serde_json::to_value(meta_from_pairs(&[])).unwrap();
        assert!(encoded.get("launch_bead_id").is_none());
        assert!(encoded.get("launch_bead_close_event").is_none());
    }

    #[test]
    fn scanner_reads_prompt_origin_tolerantly() {
        let meta = meta_from_pairs(&[("prompt_origin", json!("generated"))]);
        assert_eq!(meta.prompt_origin.as_deref(), Some("generated"));
        assert_eq!(meta_from_pairs(&[]).prompt_origin, None);
        for value in [json!(7), json!(null), json!([]), json!({})] {
            let meta = meta_from_pairs(&[("prompt_origin", value)]);
            assert_eq!(meta.prompt_origin, None);
        }
    }

    #[test]
    fn scanner_coerces_created_epics_tolerantly() {
        // A valid record survives with every field intact.
        let valid = meta_with_created_epics(json!([{
            "bead_id": "sase-7k",
            "project": "demo",
            "plan_ref": "202610/epic.md",
            "created_at": "2026-10-06T00:00:00+00:00",
            "via": "host_launch",
            "future_field": true,
        }]));
        assert_eq!(valid.created_epics.len(), 1);
        let entry = &valid.created_epics[0];
        assert_eq!(entry.bead_id, "sase-7k");
        assert_eq!(entry.project.as_deref(), Some("demo"));
        assert_eq!(entry.plan_ref.as_deref(), Some("202610/epic.md"));
        assert_eq!(entry.via.as_deref(), Some("host_launch"));

        // Malformed entries are dropped while the rest of the meta parses.
        let malformed = meta_with_created_epics(json!([
            {"project": "demo"},
            {"bead_id": 42},
            {"bead_id": ""},
            {"bead_id": "  "},
            42,
            " sase-7m ",
            {"bead_id": " sase-7n ", "via": 7},
        ]));
        assert_eq!(malformed.name.as_deref(), Some("probe"));
        assert_eq!(malformed.created_epics.len(), 2);
        assert_eq!(malformed.created_epics[0].bead_id, "sase-7m");
        assert_eq!(malformed.created_epics[1].bead_id, "sase-7n");
        assert_eq!(malformed.created_epics[1].via, None);

        // A non-array value gives an empty list.
        for value in [json!("sase-7k"), json!(42), json!(null), json!({})] {
            assert!(meta_with_created_epics(value).created_epics.is_empty());
        }
    }

    #[test]
    fn scanner_coerces_wait_epic_follows_tolerantly() {
        // A valid stage entry survives with every field intact.
        let valid = meta_with_wait_epic_follows(json!([{
            "target": "planner",
            "state": "following",
            "epic_ids": ["sase-7k"],
            "added_bead_ids": ["sase-7k"],
            "members": ["planner"],
            "since": 1_800_000_000.0,
            "reason": null,
            "detail": "recorded",
            "resume_command": null,
            "skipped_epic_ids": [],
            "future_field": true,
        }]));
        assert_eq!(valid.wait_epic_follows.len(), 1);
        let entry = &valid.wait_epic_follows[0];
        assert_eq!(entry.target, "planner");
        assert_eq!(entry.state, "following");
        assert_eq!(entry.epic_ids, vec!["sase-7k".to_string()]);
        assert_eq!(entry.detail.as_deref(), Some("recorded"));

        // Malformed entries are dropped while the rest of the meta parses.
        let malformed = meta_with_wait_epic_follows(json!([
            {"state": "following"},
            {"target": "planner"},
            {"target": "planner", "state": "agent"},
            {"target": "planner", "state": "none"},
            42,
            {"target": " planner ", "state": " BLOCKED ", "reason": 7},
        ]));
        assert_eq!(malformed.name.as_deref(), Some("probe"));
        assert_eq!(malformed.wait_epic_follows.len(), 1);
        assert_eq!(malformed.wait_epic_follows[0].target, "planner");
        assert_eq!(malformed.wait_epic_follows[0].state, "blocked");
        assert_eq!(malformed.wait_epic_follows[0].reason, None);

        // A non-array value gives an empty list.
        for value in [json!("planner"), json!(42), json!(null), json!({})] {
            assert!(meta_with_wait_epic_follows(value)
                .wait_epic_follows
                .is_empty());
        }
    }

    #[test]
    fn scanner_derives_wait_turn_bindings_from_identity_records() {
        let meta = meta_from_pairs(&[(
            "wait_for_artifacts",
            json!([
                {
                    "requested": "16h",
                    "name": "16h--gate",
                    "target": "turn",
                    "turn_name": "16h--gate",
                    "future_field": true,
                },
                {
                    "name": "planner",
                    "target": "session",
                    "turn_name": "planner--plan",
                },
                {
                    "requested": "missing-turn",
                    "target": "turn",
                },
                42,
            ]),
        )]);
        assert_eq!(meta.name.as_deref(), Some("probe"));
        assert_eq!(
            meta.wait_turn_bindings,
            vec![WaitTurnBindingWire {
                name: "16h".to_string(),
                turn_name: "16h--gate".to_string(),
            }]
        );
    }

    #[test]
    fn scanner_skips_history_only_fork_turn_bindings() {
        let meta = meta_from_pairs(&[
            (
                "wait_for_artifacts",
                json!([{
                    "requested": "16h",
                    "target": "turn",
                    "turn_name": "16h--gate",
                }]),
            ),
            (
                "wait_for_fork_sources",
                json!([
                    {
                        "requested": "fork-live",
                        "target": "turn",
                        "turn_name": "fork-live--gate",
                    },
                    {
                        "requested": "fork-hist",
                        "target": "turn",
                        "turn_name": "fork-hist--gate",
                        "history_only": true,
                    },
                    {
                        "requested": "16h",
                        "target": "turn",
                        "turn_name": "should-not-win",
                    },
                ]),
            ),
        ]);
        assert_eq!(
            meta.wait_turn_bindings,
            vec![
                WaitTurnBindingWire {
                    name: "16h".to_string(),
                    turn_name: "16h--gate".to_string(),
                },
                WaitTurnBindingWire {
                    name: "fork-live".to_string(),
                    turn_name: "fork-live--gate".to_string(),
                },
            ]
        );
    }

    #[test]
    fn scanner_prefers_explicit_wait_turn_bindings() {
        let meta = meta_from_pairs(&[
            (
                "wait_turn_bindings",
                json!([{
                    "name": "16h",
                    "turn_name": "16h--gate",
                }]),
            ),
            (
                "wait_for_artifacts",
                json!([{
                    "requested": "other",
                    "target": "turn",
                    "turn_name": "other--gate",
                }]),
            ),
        ]);
        assert_eq!(
            meta.wait_turn_bindings,
            vec![WaitTurnBindingWire {
                name: "16h".to_string(),
                turn_name: "16h--gate".to_string(),
            }]
        );
        for value in [json!("16h"), json!(42), json!(null), json!({})] {
            assert!(meta_from_pairs(&[("wait_turn_bindings", value)])
                .wait_turn_bindings
                .is_empty());
        }
    }

    #[test]
    fn scanner_projects_wait_turn_bindings_on_waiting_marker() {
        let mut data = Map::new();
        data.insert(
            "wait_for_artifacts".to_string(),
            json!([{
                "requested": "16h",
                "target": "turn",
                "turn_name": "16h--gate",
            }]),
        );
        let waiting = waiting_marker_from_object(&data);
        assert_eq!(
            waiting.wait_turn_bindings,
            vec![WaitTurnBindingWire {
                name: "16h".to_string(),
                turn_name: "16h--gate".to_string(),
            }]
        );
    }

    #[test]
    fn scanner_derives_wait_identity_targets_from_artifacts() {
        let artifact_dir =
            "/tmp/projects/sase/artifacts/ace-run/202612/06/20261206205348";
        let meta = meta_from_pairs(&[(
            "wait_for_artifacts",
            json!([
                {
                    "schema_version": 1,
                    "project_name": "sase",
                    "timestamp": "261206_205348",
                    "artifact_dir": artifact_dir,
                    "future_field": true,
                },
                {
                    "name": "planner",
                    "target": "session",
                },
                {
                    "artifact_dir": artifact_dir,
                    "name": "should-not-win",
                },
                42,
            ]),
        )]);
        assert_eq!(meta.name.as_deref(), Some("probe"));
        assert_eq!(
            meta.wait_identity_targets,
            vec![WaitIdentityTargetWire {
                artifact_dir: artifact_dir.to_string(),
                name: None,
                requested: None,
                target: None,
                project_name: Some("sase".to_string()),
                timestamp: Some("261206_205348".to_string()),
            }]
        );
    }

    #[test]
    fn scanner_skips_history_only_identity_targets() {
        let live = "/tmp/live";
        let hist = "/tmp/hist";
        let meta = meta_from_pairs(&[(
            "wait_for_artifacts",
            json!([
                {
                    "artifact_dir": live,
                    "name": "live",
                },
                {
                    "artifact_dir": hist,
                    "name": "hist",
                    "history_only": true,
                },
            ]),
        )]);
        assert_eq!(
            meta.wait_identity_targets,
            vec![WaitIdentityTargetWire {
                artifact_dir: live.to_string(),
                name: Some("live".to_string()),
                requested: None,
                target: None,
                project_name: None,
                timestamp: None,
            }]
        );
    }

    #[test]
    fn scanner_caps_wait_identity_targets() {
        let records: Vec<Value> = (0..70)
            .map(|i| json!({"artifact_dir": format!("/tmp/t{i}")}))
            .collect();
        let meta = meta_from_pairs(&[("wait_for_artifacts", json!(records))]);
        assert_eq!(meta.wait_identity_targets.len(), 64);
        assert_eq!(meta.wait_identity_targets[0].artifact_dir, "/tmp/t0");
        assert_eq!(meta.wait_identity_targets[63].artifact_dir, "/tmp/t63");
    }

    #[test]
    fn scanner_prefers_explicit_wait_identity_targets() {
        let meta = meta_from_pairs(&[
            (
                "wait_identity_targets",
                json!([{
                    "artifact_dir": "/tmp/explicit",
                    "name": "1ks",
                }]),
            ),
            (
                "wait_for_artifacts",
                json!([{
                    "artifact_dir": "/tmp/derived",
                    "name": "other",
                }]),
            ),
        ]);
        assert_eq!(
            meta.wait_identity_targets,
            vec![WaitIdentityTargetWire {
                artifact_dir: "/tmp/explicit".to_string(),
                name: Some("1ks".to_string()),
                requested: None,
                target: None,
                project_name: None,
                timestamp: None,
            }]
        );
        for value in [json!("/tmp/x"), json!(42), json!(null), json!({})] {
            assert!(meta_from_pairs(&[("wait_identity_targets", value)])
                .wait_identity_targets
                .is_empty());
        }
    }

    #[test]
    fn scanner_drops_malformed_wait_identity_targets() {
        let meta = meta_from_pairs(&[(
            "wait_identity_targets",
            json!([
                {"name": "no-dir"},
                {"artifact_dir": "  "},
                42,
                {"artifact_dir": "/tmp/ok", "requested": "1ks"},
            ]),
        )]);
        assert_eq!(
            meta.wait_identity_targets,
            vec![WaitIdentityTargetWire {
                artifact_dir: "/tmp/ok".to_string(),
                name: None,
                requested: Some("1ks".to_string()),
                target: None,
                project_name: None,
                timestamp: None,
            }]
        );
    }

    #[test]
    fn scanner_projects_wait_identity_targets_on_waiting_marker() {
        let mut data = Map::new();
        data.insert(
            "wait_for_artifacts".to_string(),
            json!([{
                "artifact_dir": "/tmp/pred",
                "project_name": "sase",
                "timestamp": "261206_205348",
            }]),
        );
        let waiting = waiting_marker_from_object(&data);
        assert_eq!(
            waiting.wait_identity_targets,
            vec![WaitIdentityTargetWire {
                artifact_dir: "/tmp/pred".to_string(),
                name: None,
                requested: None,
                target: None,
                project_name: Some("sase".to_string()),
                timestamp: Some("261206_205348".to_string()),
            }]
        );
    }

    #[test]
    fn scanner_synthesizes_bare_wait_from_batch_predecessor_context() {
        let artifact_dir =
            "/tmp/projects/sase/artifacts/ace-run/202612/06/20261206205348";
        let meta = meta_from_pairs(&[(
            "batch_predecessor_context",
            json!({
                "schema_version": 1,
                "project_name": "sase",
                "timestamp": "261206_205348",
                "artifact_dir": artifact_dir,
                "name": null,
            }),
        )]);
        assert_eq!(
            meta.bare_wait,
            Some(BareWaitWire {
                rule: "previous_prompt".to_string(),
                name: None,
                artifact_dir: Some(artifact_dir.to_string()),
                project_name: Some("sase".to_string()),
                timestamp: Some("261206_205348".to_string()),
            })
        );
    }

    #[test]
    fn scanner_prefers_explicit_bare_wait_over_synthesis() {
        let meta = meta_from_pairs(&[
            (
                "bare_wait",
                json!({
                    "rule": "latest_named",
                    "name": "1ks",
                    "artifact_dir": "/tmp/named",
                }),
            ),
            (
                "batch_predecessor_context",
                json!({
                    "artifact_dir": "/tmp/pred",
                    "name": "1kr",
                }),
            ),
        ]);
        assert_eq!(
            meta.bare_wait,
            Some(BareWaitWire {
                rule: "latest_named".to_string(),
                name: Some("1ks".to_string()),
                artifact_dir: Some("/tmp/named".to_string()),
                project_name: None,
                timestamp: None,
            })
        );
        for value in [
            json!("latest_named"),
            json!(42),
            json!(null),
            json!({"rule": "unknown", "name": "1ks"}),
            json!({"rule": "latest_named"}),
        ] {
            assert!(meta_from_pairs(&[("bare_wait", value)])
                .bare_wait
                .is_none());
        }
    }

    #[test]
    fn scanner_coerces_finalizer_status_tolerantly() {
        // A valid summary survives with every field intact.
        let valid = meta_with_finalizer_status(json!({
            "schema_version": 1,
            "phase": "executing",
            "plan_digest": "84a91c2d",
            "run_id": "run-1",
            "started_at": 1_727_440_000.0,
            "updated_at": 1_727_440_012.5,
            "runner": {"pid": 1234, "identity": "boot-abc:1234"},
            "instances": [{
                "id": "commit",
                "status": "running",
                "attempt": 1,
                "max_attempts": 1,
                "op": "stitch main",
                "started_at": 1_727_440_001.0,
                "warnings": 0,
            }],
            "instance_count": 1,
        }));
        let summary = valid.finalizer_status.as_ref().unwrap();
        assert_eq!(summary.phase.as_deref(), Some("executing"));
        assert_eq!(summary.plan_digest.as_deref(), Some("84a91c2d"));
        assert_eq!(summary.runner.as_ref().unwrap().pid, Some(1234));
        assert_eq!(summary.instances.len(), 1);
        assert_eq!(summary.instances[0].id, "commit");
        assert_eq!(summary.instance_count, Some(1));

        // Extra keys are ignored and never fail the meta.
        let extra = meta_with_finalizer_status(json!({
            "phase": "settled",
            "status": "success",
            "future_field": {"nested": [1, 2, 3]},
            "instances": [{
                "id": "check",
                "status": "success",
                "brand_new_key": true,
            }],
        }));
        let summary = extra.finalizer_status.as_ref().unwrap();
        assert_eq!(summary.phase.as_deref(), Some("settled"));
        assert_eq!(summary.instances.len(), 1);
        assert_eq!(summary.instances[0].id, "check");

        // Malformed nested values degrade to None instead of failing.
        let malformed = meta_with_finalizer_status(json!({
            "phase": "executing",
            "started_at": -5.0,
            "updated_at": "not-a-number",
            "runner": "not-an-object",
            "attempt": "NaN",
            "instances": [
                {"status": "running"},
                {"id": 42, "status": "running"},
                {"id": "", "status": "running"},
                "not-an-object",
                {"id": "ok", "attempt": -2, "warnings": -1,
                 "started_at": "NaN"},
            ],
            "instance_count": -3,
        }));
        assert_eq!(malformed.name.as_deref(), Some("probe"));
        let summary = malformed.finalizer_status.as_ref().unwrap();
        assert_eq!(summary.started_at, None);
        assert_eq!(summary.updated_at, None);
        assert_eq!(summary.runner, None);
        assert_eq!(summary.instance_count, None);
        assert_eq!(summary.instances.len(), 1);
        assert_eq!(summary.instances[0].id, "ok");
        assert_eq!(summary.instances[0].attempt, None);
        assert_eq!(summary.instances[0].warnings, None);
        assert_eq!(summary.instances[0].started_at, None);

        // Oversize strings are capped at 120 characters on char boundaries.
        let long = "é".repeat(200);
        let capped = meta_with_finalizer_status(json!({
            "phase": "executing",
            "reason": long,
            "instances": [{"id": "commit", "headline": long}],
        }));
        let summary = capped.finalizer_status.as_ref().unwrap();
        let reason = summary.reason.as_deref().unwrap();
        assert_eq!(reason.chars().count(), 120);
        let headline = summary.instances[0].headline.as_deref().unwrap();
        assert_eq!(headline.chars().count(), 120);

        // At most 16 instances are kept.
        let many: Vec<Value> = (0..17)
            .map(|n| json!({"id": format!("instance-{n}")}))
            .collect();
        let crowded = meta_with_finalizer_status(json!({"phase": "planned",
                                              "instances": many}));
        let summary = crowded.finalizer_status.as_ref().unwrap();
        assert_eq!(summary.instances.len(), 16);
        assert_eq!(summary.instances[15].id, "instance-15");

        // A non-object value, a missing phase and an empty phase all give
        // None while the rest of the meta still parses.
        for value in [
            json!("executing"),
            json!(42),
            json!({"status": "success"}),
            json!({"phase": ""}),
            json!({"phase": 42}),
            json!(null),
        ] {
            let meta = meta_with_finalizer_status(value);
            assert_eq!(meta.name.as_deref(), Some("probe"));
            assert_eq!(meta.finalizer_status, None);
        }

        // A missing summary is None.
        let bare = agent_meta_from_object(&Map::new());
        assert_eq!(bare.finalizer_status, None);
    }

    fn meta_with_agent_tab(tab: Value, source: Value) -> AgentMetaWire {
        let mut data = Map::new();
        data.insert("name".to_string(), json!("probe"));
        data.insert("agent_tab".to_string(), tab);
        data.insert("agent_tab_source".to_string(), source);
        agent_meta_from_object(&data)
    }

    #[test]
    fn durable_readers_prefer_canonical_macros_and_raw_prompt() {
        use std::io::Write as _;

        fn write_text(path: &Path, body: &str) {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            let mut file = fs::File::create(path).unwrap();
            file.write_all(body.as_bytes()).unwrap();
        }

        fn scan_single(projects: &Path) -> AgentArtifactRecordWire {
            let snapshot = scan_agent_artifacts(
                projects,
                AgentArtifactScanOptionsWire::default(),
            );
            assert_eq!(snapshot.records.len(), 1);
            snapshot.records.into_iter().next().unwrap()
        }

        fn artifact(projects: &Path) -> PathBuf {
            projects
                .join("proj")
                .join("artifacts")
                .join("ace-run")
                .join("20260729120000")
        }

        // Old-only: legacy files are observed.
        {
            let tmp = tempdir().unwrap();
            let projects = tmp.path().join("projects");
            let dir = artifact(&projects);
            write_json(
                &dir.join("agent_meta.json"),
                json!({"name": "old-only"}),
            );
            write_json(
                &dir.join("xprompts.json"),
                json!([{"name": "legacy", "kind": "part"}]),
            );
            write_text(&dir.join("raw_xprompt.md"), "legacy prompt");
            let record = scan_single(&projects);
            assert_eq!(record.used_macros.len(), 1);
            assert_eq!(record.used_macros[0].name, "legacy");
            assert_eq!(
                record.raw_prompt_snippet.as_deref(),
                Some("legacy prompt")
            );
        }

        // New-only: canonical files are observed.
        {
            let tmp = tempdir().unwrap();
            let projects = tmp.path().join("projects");
            let dir = artifact(&projects);
            write_json(
                &dir.join("agent_meta.json"),
                json!({"name": "new-only"}),
            );
            write_json(
                &dir.join("macros.json"),
                json!([{"name": "canonical", "kind": "workflow"}]),
            );
            write_text(&dir.join("raw_prompt.md"), "canonical prompt");
            let record = scan_single(&projects);
            assert_eq!(record.used_macros.len(), 1);
            assert_eq!(record.used_macros[0].name, "canonical");
            assert_eq!(
                record.raw_prompt_snippet.as_deref(),
                Some("canonical prompt")
            );
        }

        // Both-present, late write, and source removal.
        {
            let tmp = tempdir().unwrap();
            let projects = tmp.path().join("projects");
            let dir = artifact(&projects);
            write_json(&dir.join("agent_meta.json"), json!({"name": "both"}));
            write_json(
                &dir.join("xprompts.json"),
                json!([{"name": "legacy", "kind": "part"}]),
            );
            write_text(&dir.join("raw_xprompt.md"), "legacy prompt");
            // Late canonical write wins without touching the legacy file.
            write_json(
                &dir.join("macros.json"),
                json!([{"name": "canonical", "kind": "swarm"}]),
            );
            write_text(&dir.join("raw_prompt.md"), "canonical prompt");
            let record = scan_single(&projects);
            assert_eq!(record.used_macros.len(), 1);
            assert_eq!(record.used_macros[0].name, "canonical");
            assert_eq!(
                record.raw_prompt_snippet.as_deref(),
                Some("canonical prompt")
            );

            // Source removal falls back to the legacy file.
            fs::remove_file(dir.join("macros.json")).unwrap();
            fs::remove_file(dir.join("raw_prompt.md")).unwrap();
            let record = scan_single(&projects);
            assert_eq!(record.used_macros.len(), 1);
            assert_eq!(record.used_macros[0].name, "legacy");
            assert_eq!(
                record.raw_prompt_snippet.as_deref(),
                Some("legacy prompt")
            );
        }

        // Malformed canonical never falls back to the stale legacy file.
        {
            let tmp = tempdir().unwrap();
            let projects = tmp.path().join("projects");
            let dir = artifact(&projects);
            write_json(
                &dir.join("agent_meta.json"),
                json!({"name": "malformed"}),
            );
            write_json(
                &dir.join("xprompts.json"),
                json!([{"name": "legacy", "kind": "part"}]),
            );
            write_text(&dir.join("raw_prompt.md"), "canonical prompt");
            fs::create_dir_all(dir.parent().unwrap()).unwrap();
            fs::write(dir.join("macros.json"), "{not json").unwrap();
            let snapshot = scan_agent_artifacts(
                &projects,
                AgentArtifactScanOptionsWire::default(),
            );
            assert_eq!(snapshot.records.len(), 1);
            assert!(snapshot.records[0].used_macros.is_empty());
            assert!(snapshot.stats.json_decode_errors >= 1);
            // Raw-prompt canonical still wins independently.
            assert_eq!(
                snapshot.records[0].raw_prompt_snippet.as_deref(),
                Some("canonical prompt")
            );
        }

        // Capacity-only skips both durable reads.
        {
            let tmp = tempdir().unwrap();
            let projects = tmp.path().join("projects");
            let dir = artifact(&projects);
            write_json(
                &dir.join("agent_meta.json"),
                json!({"name": "capacity"}),
            );
            write_json(
                &dir.join("macros.json"),
                json!([{"name": "canonical", "kind": "part"}]),
            );
            write_text(&dir.join("raw_prompt.md"), "canonical prompt");
            let snapshot = scan_agent_artifacts(
                &projects,
                AgentArtifactScanOptionsWire {
                    capacity_only: true,
                    ..AgentArtifactScanOptionsWire::default()
                },
            );
            assert_eq!(snapshot.records.len(), 1);
            assert!(snapshot.records[0].used_macros.is_empty());
            assert!(snapshot.records[0].raw_prompt_snippet.is_none());
        }
    }

    #[test]
    fn scanner_canonicalizes_agent_tab_and_drops_invalid_values() {
        let valid = meta_with_agent_tab(json!("Blog"), json!("prompt"));
        assert_eq!(valid.agent_tab.as_deref(), Some("blog"));
        assert_eq!(valid.agent_tab_source.as_deref(), Some("prompt"));

        // The explicit default is stored as absent.
        for raw in [json!("main"), json!("MAIN"), json!("  Main  ")] {
            let meta = meta_with_agent_tab(raw, json!("prompt"));
            assert_eq!(meta.agent_tab, None);
        }

        // Reserved, empty, and malformed names are dropped, never fatal.
        for raw in [
            json!("local"),
            json!("all"),
            json!(""),
            json!("  "),
            json!("Bad Name!"),
            json!("-leading-dash"),
            json!("a".repeat(33)),
            json!(42),
            json!(null),
        ] {
            let meta = meta_with_agent_tab(raw, json!("prompt"));
            assert_eq!(meta.name.as_deref(), Some("probe"));
            assert_eq!(meta.agent_tab, None);
        }

        // A missing tab is None.
        let bare = agent_meta_from_object(&Map::new());
        assert_eq!(bare.agent_tab, None);
        assert_eq!(bare.agent_tab_source, None);
    }

    #[test]
    fn scanner_reads_stop_reason_and_defaults_missing_stop_reason() {
        let tmp = tempdir().unwrap();
        let projects = tmp.path().join("projects");
        let canceled_dir = projects
            .join("demo")
            .join("artifacts")
            .join("ace-run")
            .join("20270101190000");
        write_json(
            &canceled_dir.join("done.json"),
            json!({
                "outcome": "stopped",
                "status_label": "CANCELED",
                "stop_reason": "bead dev-67 was canceled, so its agent was stopped",
            }),
        );
        let old_dir = projects
            .join("demo")
            .join("artifacts")
            .join("ace-run")
            .join("20270101180000");
        write_json(
            &old_dir.join("done.json"),
            json!({
                "outcome": "stopped",
            }),
        );

        let snapshot = scan_agent_artifacts(
            &projects,
            AgentArtifactScanOptionsWire::default(),
        );
        assert_eq!(snapshot.records.len(), 2);

        let old_done = snapshot.records[0].done.as_ref().unwrap();
        assert_eq!(old_done.outcome.as_deref(), Some("stopped"));
        assert_eq!(old_done.status_label, None);
        assert_eq!(old_done.stop_reason, None);

        let canceled_done = snapshot.records[1].done.as_ref().unwrap();
        assert_eq!(canceled_done.outcome.as_deref(), Some("stopped"));
        assert_eq!(canceled_done.status_label.as_deref(), Some("CANCELED"));
        assert_eq!(
            canceled_done.stop_reason.as_deref(),
            Some("bead dev-67 was canceled, so its agent was stopped")
        );
    }
}

#[cfg(test)]
#[path = "scanner_capacity_tests.rs"]
mod capacity_parity_tests;

#[cfg(test)]
#[path = "capacity_cache_tests.rs"]
mod capacity_cache_tests;

#[cfg(test)]
#[path = "capacity_benchmark_tests.rs"]
mod capacity_benchmark_tests;
