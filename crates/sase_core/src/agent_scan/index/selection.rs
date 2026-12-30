use super::candidates::{
    and_pushdown_predicate_to_where, candidate_filter_uses_machine,
    candidate_matches_query_filter, expand_machine_tree_relatives,
    push_machine_value, select_candidate_rows, select_candidate_rows_for_dirs,
    session_name_pushdown_predicate,
};
use super::dismissal::record_is_dismissed;
use super::index_wire::{
    AgentArtifactCandidateFieldWire, AgentArtifactCandidateFilterWire,
    AgentArtifactIndexFreshnessWire, AgentArtifactIndexQueryWire,
};
use super::maintenance::delete_agent_artifact_projection_rows;
use super::observation::{
    begin_index_write, narrow_record_for_caller, observe_artifact_dir,
    store_observed, ObservedRecord, UnwrittenRepairs,
};
use super::placeholders;
use super::record_summary::{MarkerSignatures, RecordSummary};
use crate::agent_cleanup::AgentCleanupIdentityWire;
use crate::agent_runtime::is_real_monitor_member_record;
use crate::agent_scan::context::ClanGenerationKey;
use crate::agent_scan::scanner::project_allowed_by_filter;
use crate::agent_scan::wire::{
    decode_agent_artifact_record_json, AgentArtifactRecordWire,
    AgentArtifactScanOptionsWire, AgentArtifactScanStatsWire,
    DONE_WORKFLOW_DIR_NAMES, DONE_WORKFLOW_DIR_PREFIXES,
    WORKFLOW_STATE_DIR_NAMES, WORKFLOW_STATE_DIR_PREFIXES,
};
use rusqlite::{params_from_iter, Connection};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

pub(super) const TERMINAL_WORKFLOW_STATUSES: &[&str] =
    &["completed", "failed", "cancelled", "noop"];

/// One selected row: decoded from the index, or read again from disk.
enum ResolvedRow {
    Indexed(Box<AgentArtifactRecordWire>),
    Rescanned(Box<ObservedRecord>),
}

pub(super) fn select_records(
    conn: &Connection,
    query: SelectRecordsQuery,
    stats: &mut AgentArtifactScanStatsWire,
    unwritten: &mut UnwrittenRepairs,
    by_dir: &mut BTreeMap<String, AgentArtifactRecordWire>,
    project_filter: Option<&BTreeSet<String>>,
    clan_keys: Option<&mut BTreeSet<ClanGenerationKey>>,
) -> Result<(), String> {
    let options = query.options;
    let pending =
        if query.candidate_filter.is_some() || query.agents_list_projection {
            select_pending_rows_for_candidate_filter(
                conn, &query, by_dir, clan_keys,
            )?
        } else {
            select_pending_rows_for_query(conn, &query, by_dir)?
        };

    // Resolve phase: decode or rescan every pending row without
    // writing. All filesystem and signature work happens outside any
    // transaction; the write phase below applies the collected repairs
    // and removals inside one transaction per pass.
    let mut resolved: Vec<(String, ResolvedRow)> =
        Vec::with_capacity(pending.len());
    let mut has_repairs = false;
    let mut missing: Vec<(PathBuf, String)> = Vec::new();
    for row in pending {
        let PendingRow {
            artifact_dir,
            row_projects_root,
            record_json,
            stored,
        } = row;
        let record = match query.freshness {
            AgentArtifactIndexFreshnessWire::Cached => {
                match decode_agent_artifact_record_json(&record_json) {
                    Ok(record) => {
                        stats.record_json_decoded += 1;
                        ResolvedRow::Indexed(Box::new(record))
                    }
                    Err(_) => {
                        stats.json_decode_errors += 1;
                        continue;
                    }
                }
            }
            AgentArtifactIndexFreshnessWire::Revalidate => {
                stats.marker_signatures_checked += 1;
                let current =
                    MarkerSignatures::from_artifact_dir(&artifact_dir);
                if stored == current {
                    match decode_agent_artifact_record_json(&record_json) {
                        Ok(record) => {
                            stats.record_json_decoded += 1;
                            ResolvedRow::Indexed(Box::new(record))
                        }
                        Err(_) => {
                            stats.json_decode_errors += 1;
                            continue;
                        }
                    }
                } else {
                    let projects_root = PathBuf::from(&row_projects_root);
                    let scanned_dir = PathBuf::from(&artifact_dir);
                    match observe_artifact_dir(
                        &projects_root,
                        &scanned_dir,
                        options,
                    ) {
                        Some(observed) => {
                            has_repairs = true;
                            ResolvedRow::Rescanned(Box::new(observed))
                        }
                        None => {
                            missing.push((projects_root, artifact_dir));
                            continue;
                        }
                    }
                }
            }
        };
        resolved.push((artifact_dir, record));
    }
    // Write phase: one transaction per pass. Repairs stay best-effort:
    // persisting the refreshed record lets the next query see fresh
    // data without re-doing the rescan, and a busy lock or a failed upsert
    // is non-fatal — the refreshed record is still returned below.
    // Removals are not best-effort.
    let tx = if !missing.is_empty() {
        Some(begin_index_write(conn)?)
    } else if has_repairs {
        unwritten.begin_repair_write(conn)?
    } else {
        None
    };
    if let Some(tx) = tx {
        let mut gone: Vec<String> = Vec::new();
        for (artifact_dir, row) in &mut resolved {
            let ResolvedRow::Rescanned(observed) = row else {
                continue;
            };
            match store_observed(&tx, observed, options) {
                Ok(true) => stats.rows_repaired += 1,
                Ok(false) => gone.push(artifact_dir.clone()),
                Err(_) => unwritten.records.push((**observed).clone()),
            }
        }
        resolved.retain(|(artifact_dir, _)| !gone.contains(artifact_dir));
        // A directory that is back belongs in the index and the result.
        for (projects_root, artifact_dir) in missing {
            let path = PathBuf::from(&artifact_dir);
            let restored = observe_artifact_dir(&projects_root, &path, options);
            if let Some(mut observed) = restored {
                if store_observed(&tx, &mut observed, options)? {
                    stats.rows_repaired += 1;
                    resolved.push((
                        artifact_dir,
                        ResolvedRow::Rescanned(Box::new(observed)),
                    ));
                    continue;
                }
            }
            gone.push(artifact_dir);
        }
        stats.rows_removed += gone.len() as u64;
        delete_agent_artifact_projection_rows(&tx, &gone)?;
        tx.commit().map_err(|e| e.to_string())?;
    }
    for (artifact_dir, row) in resolved {
        let (mut record, rescanned) = match row {
            ResolvedRow::Indexed(record) => (*record, false),
            ResolvedRow::Rescanned(observed) => (observed.record, true),
        };
        if !project_allowed_by_filter(&record.project_name, project_filter) {
            continue;
        }
        if record_matches_selection(
            conn,
            &record,
            query.selection,
            query.include_hidden,
            query.only_monitors,
        )? {
            if rescanned {
                narrow_record_for_caller(&mut record, options);
            }
            by_dir.insert(artifact_dir, record);
        }
    }
    Ok(())
}

/// Apply repairs the index could not store to an uncached query result.
///
/// Refresh passes run before the SQL name and session filter. When their
/// batch could not be stored, SQL still filters on the old columns, so a run
/// that just took its session name would be missed and one that just left it
/// would be returned.
pub(super) fn apply_unwritten_repairs(
    conn: &Connection,
    query: &AgentArtifactIndexQueryWire,
    options: &AgentArtifactScanOptionsWire,
    project_filter: Option<&BTreeSet<String>>,
    unwritten: UnwrittenRepairs,
    mut clan_keys: Option<&mut BTreeSet<ClanGenerationKey>>,
    by_dir: &mut BTreeMap<String, AgentArtifactRecordWire>,
) -> Result<(), String> {
    let filter = query.candidate_filter.as_ref();
    let filter_uses_machine = filter.is_some_and(candidate_filter_uses_machine);
    for observed in unwritten.records {
        let mut record = observed.record;
        let artifact_dir = record.artifact_dir.clone();
        if !project_allowed_by_filter(&record.project_name, project_filter) {
            continue;
        }
        let candidate = IndexedCandidateRow::from_record(&record);
        if !candidate_matches_query_filter(&candidate, filter) {
            // Machine queries also return relatives that do not match.
            if !filter_uses_machine {
                by_dir.remove(&artifact_dir);
            }
            continue;
        }
        if by_dir.contains_key(&artifact_dir)
            || !record_fits_query(conn, &record, query, by_dir)?
        {
            continue;
        }
        collect_candidate_clan_key(&candidate, clan_keys.as_deref_mut());
        if candidate_kept_for_hydration(
            &candidate,
            query.agents_list_projection,
        ) {
            narrow_record_for_caller(&mut record, options);
            by_dir.insert(artifact_dir, record);
        }
    }
    Ok(())
}

/// Whether any tier the query asked for selects `record` and has room.
fn record_fits_query(
    conn: &Connection,
    record: &AgentArtifactRecordWire,
    query: &AgentArtifactIndexQueryWire,
    by_dir: &BTreeMap<String, AgentArtifactRecordWire>,
) -> Result<bool, String> {
    let has_room =
        |limit: Option<u32>, in_tier: fn(&AgentArtifactRecordWire) -> bool| {
            limit.is_none_or(|limit| {
                by_dir.values().filter(|other| in_tier(other)).count()
                    < limit as usize
            })
        };
    let tiers = [
        (
            query.include_active
                && has_room(query.active_limit, record_is_active),
            RecordSelection::Active,
        ),
        (
            query.include_recent_completed
                && has_room(query.recent_completed_limit, record_is_completed),
            RecordSelection::Completed,
        ),
        (query.include_full_history, RecordSelection::Visible),
    ];
    for (open, selection) in tiers {
        if open
            && record_matches_selection(
                conn,
                record,
                selection,
                query.include_hidden,
                query.only_monitors,
            )?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn select_pending_rows_for_query(
    conn: &Connection,
    query: &SelectRecordsQuery,
    by_dir: &BTreeMap<String, AgentArtifactRecordWire>,
) -> Result<Vec<PendingRow>, String> {
    let mut sql = format!(
        "SELECT artifact_dir, projects_root, record_json, \
         agent_meta_sig, done_sig, running_sig, waiting_sig, \
         pending_question_sig, workflow_state_sig, plan_path_sig, \
         prompt_steps_sig, macros_sig \
         FROM agent_artifacts {}",
        query.where_sql
    );
    if query.limit.is_some() {
        sql.push_str(" LIMIT ?1");
    }

    let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
    let mut rows = if let Some(limit) = query.limit {
        stmt.query([limit]).map_err(|e| e.to_string())?
    } else {
        stmt.query([]).map_err(|e| e.to_string())?
    };

    let mut pending = Vec::new();
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let artifact_dir: String = row.get(0).map_err(|e| e.to_string())?;
        if by_dir.contains_key(&artifact_dir) {
            continue;
        }
        pending
            .push(pending_row_from_sql_with_artifact_dir(row, artifact_dir)?);
    }
    Ok(pending)
}

pub(super) fn select_pending_rows_for_candidate_filter(
    conn: &Connection,
    query: &SelectRecordsQuery,
    by_dir: &BTreeMap<String, AgentArtifactRecordWire>,
    mut clan_keys: Option<&mut BTreeSet<ClanGenerationKey>>,
) -> Result<Vec<PendingRow>, String> {
    if query.candidate_filter.is_none() && !query.agents_list_projection {
        return select_pending_rows_for_query(conn, query, by_dir);
    }
    // Push session/name equality terms into SQL so the lookup costs
    // O(matches). The Rust `candidate_matches_query_filter` below stays
    // as the exact backstop for every unpushed term.
    let (pushdown_predicate, pushdown_params) =
        session_name_pushdown_predicate(query.candidate_filter.as_ref())
            .unzip();
    let pushdown_params = pushdown_params.unwrap_or_default();
    let candidate_where = match &pushdown_predicate {
        Some(predicate) => {
            and_pushdown_predicate_to_where(query.where_sql.clone(), predicate)
        }
        None => query.where_sql.clone(),
    };
    let candidates = select_candidate_rows(
        conn,
        candidate_where,
        &pushdown_params,
        CandidateSelection::from_record_selection(query.selection),
    )?;

    let mut artifact_dirs = Vec::new();
    for row in candidates {
        if by_dir.contains_key(&row.artifact_dir) {
            continue;
        }
        if !candidate_matches_query_filter(
            &row,
            query.candidate_filter.as_ref(),
        ) {
            continue;
        }
        collect_candidate_clan_key(&row, clan_keys.as_deref_mut());
        if !candidate_kept_for_hydration(&row, query.agents_list_projection) {
            continue;
        }
        artifact_dirs.push(row.artifact_dir);
        if query
            .limit
            .is_some_and(|limit| artifact_dirs.len() >= limit as usize)
        {
            break;
        }
    }
    if query
        .candidate_filter
        .as_ref()
        .is_some_and(candidate_filter_uses_machine)
    {
        let expanded = expand_machine_tree_relatives(conn, &artifact_dirs)?;
        let extras: Vec<String> = expanded
            .into_iter()
            .filter(|dir| !artifact_dirs.iter().any(|selected| selected == dir))
            .collect();
        let extra_rows = select_candidate_rows_for_dirs(
            conn,
            &extras,
            CandidateSelection::from_record_selection(query.selection),
        )?;
        for row in extra_rows {
            collect_candidate_clan_key(&row, clan_keys.as_deref_mut());
            if candidate_kept_for_hydration(&row, query.agents_list_projection)
            {
                artifact_dirs.push(row.artifact_dir);
            }
        }
    }

    select_pending_rows_by_artifact_dirs(conn, &artifact_dirs)
}

pub(super) fn select_pending_rows_by_artifact_dirs(
    conn: &Connection,
    artifact_dirs: &[String],
) -> Result<Vec<PendingRow>, String> {
    const LOAD_RECORDS_BATCH_SIZE: usize = 500;
    if artifact_dirs.is_empty() {
        return Ok(Vec::new());
    }

    let mut rows_by_dir = BTreeMap::new();
    for chunk in artifact_dirs.chunks(LOAD_RECORDS_BATCH_SIZE) {
        let placeholders = placeholders(chunk.len());
        let sql = format!(
            "SELECT artifact_dir, projects_root, record_json, \
             agent_meta_sig, done_sig, running_sig, waiting_sig, \
             pending_question_sig, workflow_state_sig, plan_path_sig, \
             prompt_steps_sig, macros_sig \
             FROM agent_artifacts WHERE artifact_dir IN ({placeholders})"
        );
        let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
        let mut rows = stmt
            .query(params_from_iter(chunk.iter()))
            .map_err(|e| e.to_string())?;
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            let artifact_dir: String = row.get(0).map_err(|e| e.to_string())?;
            rows_by_dir.insert(
                artifact_dir.clone(),
                pending_row_from_sql_with_artifact_dir(row, artifact_dir)?,
            );
        }
    }

    Ok(artifact_dirs
        .iter()
        .filter_map(|artifact_dir| rows_by_dir.remove(artifact_dir))
        .collect())
}

pub(super) fn pending_row_from_sql_with_artifact_dir(
    row: &rusqlite::Row<'_>,
    artifact_dir: String,
) -> Result<PendingRow, String> {
    let row_projects_root: String = row.get(1).map_err(|e| e.to_string())?;
    let record_json: String = row.get(2).map_err(|e| e.to_string())?;
    let stored = MarkerSignatures {
        agent_meta: row.get(3).map_err(|e| e.to_string())?,
        done: row.get(4).map_err(|e| e.to_string())?,
        running: row.get(5).map_err(|e| e.to_string())?,
        waiting: row.get(6).map_err(|e| e.to_string())?,
        pending_question: row.get(7).map_err(|e| e.to_string())?,
        workflow_state: row.get(8).map_err(|e| e.to_string())?,
        plan_path: row.get(9).map_err(|e| e.to_string())?,
        prompt_steps: row.get(10).map_err(|e| e.to_string())?,
        macros: row.get(11).map_err(|e| e.to_string())?,
    };
    Ok(PendingRow {
        artifact_dir,
        row_projects_root,
        record_json,
        stored,
    })
}

pub(super) fn pending_refresh_row_from_sql(
    row: &rusqlite::Row<'_>,
) -> Result<PendingRefreshRow, String> {
    let artifact_dir: String = row.get(0).map_err(|e| e.to_string())?;
    let row_projects_root: String = row.get(1).map_err(|e| e.to_string())?;
    let stored = MarkerSignatures {
        agent_meta: row.get(2).map_err(|e| e.to_string())?,
        done: row.get(3).map_err(|e| e.to_string())?,
        running: row.get(4).map_err(|e| e.to_string())?,
        waiting: row.get(5).map_err(|e| e.to_string())?,
        pending_question: row.get(6).map_err(|e| e.to_string())?,
        workflow_state: row.get(7).map_err(|e| e.to_string())?,
        plan_path: row.get(8).map_err(|e| e.to_string())?,
        prompt_steps: row.get(9).map_err(|e| e.to_string())?,
        macros: row.get(10).map_err(|e| e.to_string())?,
    };
    Ok(PendingRefreshRow {
        artifact_dir,
        row_projects_root,
        stored,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecordSelection {
    Active,
    Completed,
    Visible,
}

pub(super) struct SelectRecordsQuery<'a> {
    pub(super) options: &'a AgentArtifactScanOptionsWire,
    pub(super) where_sql: String,
    pub(super) limit: Option<u32>,
    pub(super) selection: RecordSelection,
    pub(super) include_hidden: bool,
    pub(super) freshness: AgentArtifactIndexFreshnessWire,
    pub(super) only_monitors: bool,
    pub(super) candidate_filter: Option<AgentArtifactCandidateFilterWire>,
    pub(super) agents_list_projection: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CandidateSelection {
    Active,
    Completed,
    Visible,
}

impl CandidateSelection {
    pub(super) fn from_record_selection(selection: RecordSelection) -> Self {
        match selection {
            RecordSelection::Active => Self::Active,
            RecordSelection::Completed => Self::Completed,
            RecordSelection::Visible => Self::Visible,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct IndexedCandidateRow {
    pub(super) artifact_dir: String,
    pub(super) project_name: String,
    pub(super) agent_type: String,
    pub(super) cl_name: Option<String>,
    pub(super) model: Option<String>,
    pub(super) llm_provider: Option<String>,
    pub(super) source_machine: Option<String>,
    pub(super) imported_owner_machine: Option<String>,
    pub(super) workflow_dir_name: String,
    pub(super) has_done_marker: bool,
    pub(super) has_running_marker: bool,
    pub(super) has_workflow_state: bool,
    pub(super) agent_clan: Option<String>,
    pub(super) agent_clan_generation: Option<String>,
    pub(super) agent_session: Option<String>,
    pub(super) agent_name: Option<String>,
    pub(super) launch_bead_id: Option<String>,
    pub(super) selection: CandidateSelection,
}

impl IndexedCandidateRow {
    /// The candidate columns this record would have once stored.
    fn from_record(record: &AgentArtifactRecordWire) -> Self {
        let summary = RecordSummary::from_record(record);
        Self {
            artifact_dir: record.artifact_dir.clone(),
            project_name: record.project_name.clone(),
            agent_type: summary.agent_type,
            cl_name: summary.cl_name,
            model: summary.model,
            llm_provider: summary.llm_provider,
            source_machine: summary.source_machine,
            imported_owner_machine: summary.imported_owner_machine,
            workflow_dir_name: record.workflow_dir_name.clone(),
            has_done_marker: record.has_done_marker,
            has_running_marker: record.running.is_some(),
            has_workflow_state: record.workflow_state.is_some(),
            agent_clan: summary.agent_clan,
            agent_clan_generation: summary.agent_clan_generation,
            agent_session: summary.agent_session,
            agent_name: summary.agent_name,
            launch_bead_id: summary.launch_bead_id,
            selection: CandidateSelection::Visible,
        }
    }

    pub(super) fn scalar_values(
        &self,
        field: AgentArtifactCandidateFieldWire,
    ) -> Vec<&str> {
        match field {
            AgentArtifactCandidateFieldWire::Project => {
                vec![self.project_name.as_str()]
            }
            AgentArtifactCandidateFieldWire::Cl => {
                self.cl_name.as_deref().into_iter().collect()
            }
            AgentArtifactCandidateFieldWire::Model => {
                self.model.as_deref().into_iter().collect()
            }
            AgentArtifactCandidateFieldWire::Provider => {
                self.llm_provider.as_deref().into_iter().collect()
            }
            AgentArtifactCandidateFieldWire::Machine => {
                let mut values = Vec::new();
                push_machine_value(&mut values, "here");
                if let Some(machine) = self.source_machine.as_deref() {
                    push_machine_value(&mut values, machine);
                }
                if let Some(machine) = self.imported_owner_machine.as_deref() {
                    push_machine_value(&mut values, machine);
                }
                values
            }
            AgentArtifactCandidateFieldWire::Type => {
                vec![self.agent_type.as_str()]
            }
            AgentArtifactCandidateFieldWire::AgentSession => {
                self.agent_session.as_deref().into_iter().collect()
            }
            AgentArtifactCandidateFieldWire::AgentName => {
                self.agent_name.as_deref().into_iter().collect()
            }
            AgentArtifactCandidateFieldWire::LaunchBead => {
                self.launch_bead_id.as_deref().into_iter().collect()
            }
        }
    }
}

pub(super) fn projection_clan_keys_sink<'a>(
    query: &AgentArtifactIndexQueryWire,
    keys: &'a mut BTreeSet<ClanGenerationKey>,
) -> Option<&'a mut BTreeSet<ClanGenerationKey>> {
    query.agents_list_projection.then_some(keys)
}

pub(super) fn workflow_dir_supports_done_loader(name: &str) -> bool {
    DONE_WORKFLOW_DIR_NAMES.contains(&name)
        || DONE_WORKFLOW_DIR_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

pub(super) fn workflow_dir_supports_workflow_loader(name: &str) -> bool {
    WORKFLOW_STATE_DIR_NAMES.contains(&name)
        || WORKFLOW_STATE_DIR_PREFIXES
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

pub(super) fn candidate_is_loader_projectable(
    row: &IndexedCandidateRow,
) -> bool {
    if row.has_done_marker
        && workflow_dir_supports_done_loader(&row.workflow_dir_name)
    {
        return true;
    }
    if row.has_running_marker
        && row.project_name == "home"
        && row.workflow_dir_name == "ace-run"
    {
        return true;
    }
    row.has_workflow_state
        && workflow_dir_supports_workflow_loader(&row.workflow_dir_name)
}

pub(super) fn candidate_kept_for_hydration(
    row: &IndexedCandidateRow,
    agents_list_projection: bool,
) -> bool {
    !agents_list_projection || candidate_is_loader_projectable(row)
}

pub(super) fn clan_key_from_candidate(
    row: &IndexedCandidateRow,
) -> Option<ClanGenerationKey> {
    let clan = row.agent_clan.as_deref()?.trim();
    if clan.is_empty() {
        return None;
    }
    let generation = row
        .agent_clan_generation
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    Some((clan.to_string(), generation))
}

pub(super) fn collect_candidate_clan_key(
    row: &IndexedCandidateRow,
    keys: Option<&mut BTreeSet<ClanGenerationKey>>,
) {
    let Some(keys) = keys else {
        return;
    };
    if let Some(key) = clan_key_from_candidate(row) {
        keys.insert(key);
    }
}

pub(super) fn record_matches_selection(
    conn: &Connection,
    record: &AgentArtifactRecordWire,
    selection: RecordSelection,
    include_hidden: bool,
    only_monitors: bool,
) -> Result<bool, String> {
    if only_monitors && !record_is_monitor(record) {
        return Ok(false);
    }
    let summary = RecordSummary::from_record(record);
    if !include_hidden {
        if summary.hidden {
            return Ok(false);
        }
        if record_is_dismissed(conn, record, &summary)? {
            return Ok(false);
        }
    }

    Ok(match selection {
        RecordSelection::Active => record_is_active(record),
        RecordSelection::Completed => record_is_completed(record),
        RecordSelection::Visible => true,
    })
}

pub(super) fn record_is_monitor(record: &AgentArtifactRecordWire) -> bool {
    is_real_monitor_member_record(record)
}

pub(super) fn record_is_active(record: &AgentArtifactRecordWire) -> bool {
    !record.has_done_marker
        || record.workflow_state.as_ref().is_some_and(|workflow| {
            !is_terminal_workflow_status(&workflow.status)
        })
}

pub(super) fn record_is_completed(record: &AgentArtifactRecordWire) -> bool {
    record.has_done_marker
        || record.workflow_state.as_ref().is_some_and(|workflow| {
            is_terminal_workflow_status(&workflow.status)
        })
}

pub(super) fn is_terminal_workflow_status(status: &str) -> bool {
    TERMINAL_WORKFLOW_STATUSES.contains(&status)
}

pub(super) fn record_is_definitively_dead_for_dismissal_backfill(
    record: &AgentArtifactRecordWire,
) -> bool {
    if record.waiting.is_some() || record.pending_question.is_some() {
        return false;
    }
    match record_liveness_for_dismissal_backfill(record) {
        DismissalBackfillLiveness::Alive
        | DismissalBackfillLiveness::Unknown => return false,
        DismissalBackfillLiveness::Dead
        | DismissalBackfillLiveness::NotProcess => return true,
        DismissalBackfillLiveness::NoCurrentProcessEvidence => {}
    }
    match record.workflow_state.as_ref() {
        Some(workflow) if is_terminal_workflow_status(&workflow.status) => true,
        _ => record.has_done_marker || record.done.is_some(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DismissalBackfillLiveness {
    Alive,
    Dead,
    NotProcess,
    Unknown,
    NoCurrentProcessEvidence,
}

pub(super) fn record_liveness_for_dismissal_backfill(
    record: &AgentArtifactRecordWire,
) -> DismissalBackfillLiveness {
    let pid = record
        .running
        .as_ref()
        .and_then(|running| running.pid)
        .or_else(|| record.agent_meta.as_ref().and_then(|meta| meta.pid))
        .or_else(|| {
            record
                .workflow_state
                .as_ref()
                .and_then(|workflow| workflow.pid)
        });
    let Some(pid) = pid else {
        if record.running.is_some()
            || record.workflow_state.as_ref().is_some_and(|workflow| {
                !is_terminal_workflow_status(&workflow.status)
            })
        {
            return DismissalBackfillLiveness::Unknown;
        }
        return DismissalBackfillLiveness::NoCurrentProcessEvidence;
    };
    if pid <= 0 {
        return DismissalBackfillLiveness::NotProcess;
    }
    if process_is_alive_for_dismissal_backfill(pid) {
        DismissalBackfillLiveness::Alive
    } else {
        DismissalBackfillLiveness::Dead
    }
}

pub(super) fn process_is_alive_for_dismissal_backfill(pid: i64) -> bool {
    #[cfg(unix)]
    {
        let pid = match libc::pid_t::try_from(pid) {
            Ok(pid) => pid,
            Err(_) => return false,
        };
        unsafe { libc::kill(pid, 0) == 0 }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        false
    }
}

pub(super) fn dismissed_identity_for_record(
    record: &AgentArtifactRecordWire,
    summary: &RecordSummary,
) -> AgentCleanupIdentityWire {
    AgentCleanupIdentityWire {
        agent_type: if summary.agent_type == "workflow" {
            "workflow".to_string()
        } else {
            "run".to_string()
        },
        cl_name: summary
            .cl_name
            .clone()
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| "unknown".to_string()),
        raw_suffix: Some(record.timestamp.clone()),
    }
}

pub(super) struct PendingRow {
    pub(super) artifact_dir: String,
    pub(super) row_projects_root: String,
    pub(super) record_json: String,
    pub(super) stored: MarkerSignatures,
}

pub(super) struct PendingRefreshRow {
    pub(super) artifact_dir: String,
    pub(super) row_projects_root: String,
    pub(super) stored: MarkerSignatures,
}

pub(super) fn active_where(
    include_hidden: bool,
    project_filter: Option<&BTreeSet<String>>,
) -> String {
    let where_sql = if include_hidden {
        format!(
            "WHERE has_done_marker = 0
         OR workflow_status NOT IN ('completed', 'failed', 'cancelled', 'noop')
         ORDER BY {}, timestamp DESC",
            active_priority_sql()
        )
    } else {
        format!(
            "WHERE hidden = 0 AND (
            has_done_marker = 0
            OR workflow_status NOT IN ('completed', 'failed', 'cancelled', 'noop')
         )
         AND {DISMISSED_NORMAL_VISIBILITY_FILTER}
         ORDER BY {}, timestamp DESC",
            active_priority_sql()
        )
    };
    add_project_filter_to_where(where_sql, project_filter)
}

pub(super) fn active_priority_sql() -> &'static str {
    "(has_running_marker = 1
       OR has_waiting_marker = 1
       OR pending_question_sig IS NOT NULL
       OR (
           has_workflow_state = 1
           AND workflow_status NOT IN ('completed', 'failed', 'cancelled', 'noop')
       )) DESC"
}

pub(super) fn completed_where(
    include_hidden: bool,
    project_filter: Option<&BTreeSet<String>>,
) -> String {
    let where_sql = if include_hidden {
        "WHERE has_done_marker = 1
         OR workflow_status IN ('completed', 'failed', 'cancelled', 'noop')
         ORDER BY COALESCE(finished_at, 0) DESC, timestamp DESC"
            .to_string()
    } else {
        format!(
            "WHERE hidden = 0
         AND (
             has_done_marker = 1
             OR workflow_status IN ('completed', 'failed', 'cancelled', 'noop')
         )
         AND {DISMISSED_NORMAL_VISIBILITY_FILTER}
         ORDER BY COALESCE(finished_at, 0) DESC, timestamp DESC"
        )
    };
    add_project_filter_to_where(where_sql, project_filter)
}

pub(super) fn completed_window_where(
    include_hidden: bool,
    project_filter: Option<&BTreeSet<String>>,
) -> String {
    let where_sql = if include_hidden {
        "WHERE has_done_marker = 1
         OR workflow_status IN ('completed', 'failed', 'cancelled', 'noop')
         ORDER BY timestamp DESC, artifact_dir DESC"
            .to_string()
    } else {
        format!(
            "WHERE hidden = 0
         AND (
             has_done_marker = 1
             OR workflow_status IN ('completed', 'failed', 'cancelled', 'noop')
         )
         AND {DISMISSED_NORMAL_VISIBILITY_FILTER}
         ORDER BY timestamp DESC, artifact_dir DESC"
        )
    };
    add_project_filter_to_where(where_sql, project_filter)
}

pub(super) fn visible_where(
    include_hidden: bool,
    project_filter: Option<&BTreeSet<String>>,
) -> String {
    let where_sql = if include_hidden {
        "ORDER BY project_name ASC, workflow_dir_name ASC, timestamp ASC"
            .to_string()
    } else {
        format!(
            "WHERE hidden = 0
         AND {DISMISSED_NORMAL_VISIBILITY_FILTER}
         ORDER BY project_name ASC, workflow_dir_name ASC, timestamp ASC"
        )
    };
    add_project_filter_to_where(where_sql, project_filter)
}

pub(super) fn add_project_filter_to_where(
    where_sql: String,
    project_filter: Option<&BTreeSet<String>>,
) -> String {
    let Some(projects) = project_filter else {
        return where_sql;
    };
    let condition = if projects.is_empty() {
        "0 = 1".to_string()
    } else {
        let names = projects
            .iter()
            .map(|name| format!("'{}'", name.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(", ");
        format!("project_name IN ({names})")
    };
    let upper = where_sql.to_ascii_uppercase();
    let order_index = upper.find("ORDER BY");
    let (prefix, order_by) = match order_index {
        Some(index) => (&where_sql[..index], &where_sql[index..]),
        None => (where_sql.as_str(), ""),
    };
    let trimmed_prefix = prefix.trim_end();
    if trimmed_prefix.is_empty() {
        return format!("WHERE {condition} {order_by}");
    }
    let leading_trimmed = trimmed_prefix.trim_start();
    if leading_trimmed.starts_with("WHERE") {
        let existing = leading_trimmed.trim_start_matches("WHERE").trim();
        format!("WHERE ({existing}) AND {condition} {order_by}")
    } else {
        format!("{trimmed_prefix} WHERE {condition} {order_by}")
    }
}

/// Selected-row marker signatures without loading `record_json`.
///
/// The dir set is a conservative superset of the decoded result: extra
/// SQL rows (later dropped by `record_matches_selection`) still have to
/// stay signature-fresh for a cached payload reuse.
pub(super) fn collect_query_signature_map(
    conn: &Connection,
    query: &AgentArtifactIndexQueryWire,
    project_filter: Option<&BTreeSet<String>>,
) -> Result<BTreeMap<String, MarkerSignatures>, String> {
    let mut signature_map = BTreeMap::new();
    if query.include_active {
        collect_signature_rows(
            conn,
            &active_where(query.include_hidden, project_filter),
            query.active_limit,
            &mut signature_map,
        )?;
    }
    if query.include_recent_completed {
        collect_signature_rows(
            conn,
            &completed_where(query.include_hidden, project_filter),
            query.recent_completed_limit,
            &mut signature_map,
        )?;
    }
    if query.include_full_history {
        collect_signature_rows(
            conn,
            &visible_where(query.include_hidden, project_filter),
            None,
            &mut signature_map,
        )?;
    }
    Ok(signature_map)
}

fn collect_signature_rows(
    conn: &Connection,
    where_sql: &str,
    limit: Option<u32>,
    signature_map: &mut BTreeMap<String, MarkerSignatures>,
) -> Result<(), String> {
    let mut sql = format!(
        "SELECT artifact_dir, projects_root, \
         agent_meta_sig, done_sig, running_sig, waiting_sig, \
         pending_question_sig, workflow_state_sig, plan_path_sig, \
         prompt_steps_sig, macros_sig \
         FROM agent_artifacts {where_sql}"
    );
    if limit.is_some() {
        sql.push_str(" LIMIT ?1");
    }
    let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
    let mut rows = if let Some(limit) = limit {
        stmt.query([limit]).map_err(|e| e.to_string())?
    } else {
        stmt.query([]).map_err(|e| e.to_string())?
    };
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        let pending = pending_refresh_row_from_sql(row)?;
        signature_map.insert(pending.artifact_dir, pending.stored);
    }
    Ok(())
}

pub(super) const DISMISSED_NORMAL_VISIBILITY_FILTER: &str = r#"NOT EXISTS (
             SELECT 1 FROM dismissed_agents dismissed
             WHERE dismissed.raw_suffix = agent_artifacts.timestamp
               AND (
                   (
                       agent_artifacts.has_done_marker = 1
                       OR agent_artifacts.workflow_status IN (
                           'completed', 'failed', 'cancelled', 'noop'
                       )
                       OR (
                           agent_artifacts.has_running_marker = 0
                           AND agent_artifacts.has_waiting_marker = 0
                           AND agent_artifacts.has_workflow_state = 0
                           AND agent_artifacts.has_done_marker = 0
                       )
                   )
                   OR (
                       dismissed.agent_type =
                           CASE agent_artifacts.agent_type
                               WHEN 'workflow' THEN 'workflow'
                               ELSE 'run'
                           END
                       AND (
                           dismissed.cl_name = agent_artifacts.cl_name
                           OR dismissed.cl_name = 'unknown'
                           OR agent_artifacts.cl_name IS NULL
                       )
                   )
               )
         )"#;
