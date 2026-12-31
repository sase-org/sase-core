//! SQLite materialized view for agent artifact summaries.
//!
//! The artifact tree remains the source of truth. This module stores one
//! row per artifact directory with denormalized query fields and the
//! scanner's canonical `AgentArtifactRecordWire` JSON payload so indexed
//! queries can return loader-equivalent records without walking every
//! historical timestamp directory.

mod alias_history;
mod candidates;
mod changes;
mod checkpoint;
mod dismissal;
mod dismissal_projection;
mod dismissal_scope;
mod group_selection;
mod index_wire;
mod lineage;
mod lookup;
mod lookup_identity;
mod lookup_recovery;
mod maintenance;
mod named_selection;
mod observation;
mod output_variables;
mod query;
mod query_cache;
mod readers;
mod record_summary;
mod refresh;
mod selection;
mod storage;
mod terminalization;

#[cfg(test)]
mod tests;

pub use alias_history::query_agent_alias_history;

pub use checkpoint::{
    checkpoint_agent_artifact_index_wal_if_oversized,
    checkpoint_agent_artifact_index_wal_if_oversized_with_mode,
    AgentArtifactIndexWalCheckpointMode, AgentArtifactIndexWalCheckpointWire,
};

pub use changes::changes_since;

pub use dismissal::{
    reconcile_agent_artifact_index_dismissed_agent_session_members,
    replace_agent_artifact_index_dismissed_agents,
    replace_agent_artifact_index_dismissed_agents_with_force,
    AgentArtifactIndexDismissalReconcileWire,
};

pub use dismissal_projection::{
    update_agent_artifact_index_dismissals,
    AgentArtifactIndexDismissalRequestWire,
    AgentArtifactIndexDismissalResultWire,
};

pub use index_wire::{
    AgentAliasHistoryGroupWire, AgentAliasHistoryLimitWire,
    AgentAliasHistoryQueryWire, AgentAliasHistoryWire, AgentAliasRunWire,
    AgentArtifactAliasWire, AgentArtifactCandidateFieldWire,
    AgentArtifactCandidateFilterWire, AgentArtifactIndexChangesSinceWire,
    AgentArtifactIndexFreshnessWire, AgentArtifactIndexProjectionWire,
    AgentArtifactIndexQueryWire, AgentArtifactIndexStatusWire,
    AgentArtifactIndexUpdateWire, AgentArtifactIndexVacuumWire,
    AGENT_ALIAS_HISTORY_WIRE_SCHEMA_VERSION,
    AGENT_ARTIFACT_INDEX_CHANGES_SINCE_WIRE_SCHEMA_VERSION,
    AGENT_ARTIFACT_INDEX_SCHEMA_VERSION, DEFAULT_HIDDEN_TERMINAL_HOT_ROWS,
};

pub use lineage::{
    query_related_agent_artifact_dirs, resolve_agent_session_dismissal_lineage,
    AgentSessionDismissalLineageCandidateWire,
    AgentSessionDismissalLineageResultWire,
};

pub use lookup::{
    lookup_agent_artifacts, AgentArtifactLookupAvailabilityWire,
    AgentArtifactLookupHitWire, AgentArtifactLookupQueryWire,
    AgentArtifactLookupResultWire, AgentArtifactLookupTargetWire,
    AGENT_ARTIFACT_LOOKUP_FALLBACK_BUDGET,
};

pub use group_selection::{
    select_agent_artifact_group, AgentArtifactGroupSelectionRequestWire,
    AgentArtifactGroupSelectionResultWire,
};

pub use maintenance::{
    delete_agent_artifact_index_row,
    delete_agent_artifact_index_row_with_busy_timeout,
    prune_hidden_terminal_agent_artifact_index_rows,
    rebuild_agent_artifact_index,
    terminalize_stale_active_agent_artifact_index_rows,
    upsert_agent_artifact_index_row,
};

pub use named_selection::{
    select_named_agent, NamedAgentObservationWire, NamedAgentSelectionHitWire,
    NamedAgentSelectionRequestWire, NamedAgentSelectionResultWire,
};

pub use output_variables::query_agent_output_variable_history;

pub use storage::AGENT_ARTIFACT_INDEX_WAL_SIZE_LIMIT_BYTES;

pub use query::{
    agent_artifact_index_status, find_gate_turn_by_gate_id,
    load_agent_artifact_records, query_agent_artifact_index,
    query_agent_artifact_index_reusable, read_agent_artifact_index_meta,
    vacuum_agent_artifact_index, write_agent_artifact_index_meta,
};

pub use readers::{
    agent_artifact_recovery_page, delete_agent_artifact_alias,
    list_agent_artifact_aliases, load_agent_artifact_index_projection,
    read_agent_artifact_index_schema_version, upsert_agent_artifact_alias,
    AGENT_ARTIFACT_INDEX_PROJECTION_BUSY_TIMEOUT,
};

pub(crate) use maintenance::cl_name_is_unknownish;

pub(crate) use output_variables::{
    canonical_output_variable_json, load_output_variable_occurrences,
};

// Test instrumentation and the shared SQL placeholder helper live
// here so every index submodule reaches them through `super`.

#[cfg(test)]
thread_local! {
    static LAST_INDEX_SQL_STATEMENTS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

fn record_index_sql_statements(count: u64) {
    let _ = count;
    #[cfg(test)]
    LAST_INDEX_SQL_STATEMENTS.with(|cell| cell.set(count));
}

#[cfg(test)]
fn last_index_sql_statements() -> u64 {
    LAST_INDEX_SQL_STATEMENTS.with(|cell| cell.get())
}

#[cfg(test)]
thread_local! {
    /// Records decoded (`record_json` parses) by the last
    /// [`find_gate_turn_by_gate_id`] call. A warm-cache lookup that stays
    /// fast could still be decoding every historical row in Rust after an
    /// unfiltered SQL scan; this proves the `WHERE gate_turn_id = ?`
    /// predicate — not warm caches or an incidentally fast host — is what
    /// keeps the lookup bounded as unrelated history grows.
    static LAST_GATE_TURN_LOOKUP_RECORDS_DECODED: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

fn record_gate_turn_lookup_records_decoded(count: u64) {
    let _ = count;
    #[cfg(test)]
    LAST_GATE_TURN_LOOKUP_RECORDS_DECODED.with(|cell| cell.set(count));
}

#[cfg(test)]
fn last_gate_turn_lookup_records_decoded() -> u64 {
    LAST_GATE_TURN_LOOKUP_RECORDS_DECODED.with(|cell| cell.get())
}

#[cfg(test)]
thread_local! {
    /// `record_json` parses issued by the last identity lookup. Healthy
    /// index hits must stay at zero: matching happens on scalar columns.
    static LAST_LOOKUP_RECORDS_DECODED: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

fn record_lookup_records_decoded(count: u64) {
    let _ = count;
    #[cfg(test)]
    LAST_LOOKUP_RECORDS_DECODED.with(|cell| cell.set(count));
}

#[cfg(test)]
fn last_lookup_records_decoded() -> u64 {
    LAST_LOOKUP_RECORDS_DECODED.with(|cell| cell.get())
}

#[cfg(test)]
thread_local! {
    /// Lineage-column pair loads issued by the last
    /// [`resolve_agent_session_dismissal_lineage`] call. The production
    /// resolver must issue one such query per distinct
    /// `(project_name, workflow_dir_name)` pair, not one walk per
    /// candidate.
    static LAST_LINEAGE_PAIR_LOAD_QUERIES: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

fn reset_lineage_pair_load_queries() {
    #[cfg(test)]
    LAST_LINEAGE_PAIR_LOAD_QUERIES.with(|cell| cell.set(0));
}

fn record_lineage_pair_load_query() {
    #[cfg(test)]
    LAST_LINEAGE_PAIR_LOAD_QUERIES.with(|cell| cell.set(cell.get() + 1));
}

#[cfg(test)]
fn last_lineage_pair_load_queries() -> u64 {
    LAST_LINEAGE_PAIR_LOAD_QUERIES.with(|cell| cell.get())
}

fn placeholders(len: usize) -> String {
    std::iter::repeat_n("?", len).collect::<Vec<_>>().join(", ")
}

pub(super) const AGENT_SESSION_INDEX_COLUMN: &str = "agent_session";
pub(super) const LOOKUP_SESSION_INDEX_COLUMN: &str = "lookup_session";
pub(super) const LAUNCH_BEAD_INDEX_COLUMN: &str = "launch_bead_id";

pub(crate) use query::query_agent_artifact_index_reusable_for_shape;
