use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::super::{
    ProviderUsageStoreDiagnosticWire, ProviderUsageStoreError,
    UsageAttentionWire, UsageCollectionHealth, UsageCollectionOutcome,
    UsageCollectorHealthWire, UsageCompleteness, UsageIndicatorPeriodKind,
    UsageIndicatorScopeWire, UsagePublicWindowWire, UsageReasonCode,
    UsageSource, UsageVendorState, DEFAULT_USAGE_CADENCE_SECONDS,
    DEFAULT_USAGE_CRITICAL_PERCENT, DEFAULT_USAGE_WARN_PERCENT,
};
use super::schema::DEFAULT_USAGE_HISTORY_DAYS;

pub const PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION: u32 = 1;

fn default_stats_wire_schema_version() -> u32 {
    PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION
}

fn default_usage_cadence_seconds() -> f64 {
    DEFAULT_USAGE_CADENCE_SECONDS
}

fn default_usage_warn_percent() -> f64 {
    DEFAULT_USAGE_WARN_PERCENT
}

fn default_usage_critical_percent() -> f64 {
    DEFAULT_USAGE_CRITICAL_PERCENT
}

fn default_usage_history_days() -> u32 {
    DEFAULT_USAGE_HISTORY_DAYS
}

#[derive(Debug, Error)]
pub enum ProviderUsageStatsError {
    #[error("{0}")]
    Validation(String),
    #[error(transparent)]
    Store(#[from] ProviderUsageStoreError),
    #[error(
        "usage history schema version {actual} is newer than supported version {supported}"
    )]
    UnsupportedHistorySchema { actual: u32, supported: u32 },
    #[error("usage history SQLite query failed: {0}")]
    Sqlite(String),
}

impl From<super::super::ProviderUsageError> for ProviderUsageStatsError {
    fn from(error: super::super::ProviderUsageError) -> Self {
        Self::Validation(error.to_string())
    }
}

/// Request wire for `query_provider_usage_stats`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageStatsQueryRequestWire {
    #[serde(default = "default_stats_wire_schema_version")]
    pub schema_version: u32,
    /// Inclusive Unix timestamp, or `<= 0` for all retained history.
    pub start_ts: f64,
    /// Exclusive Unix timestamp, clamped to `<= now`.
    pub end_ts: f64,
    /// Injected clock timestamp. Defaults to current system time when omitted.
    #[serde(default)]
    pub now: Option<f64>,
    #[serde(default = "default_usage_cadence_seconds")]
    pub cadence_seconds: f64,
    #[serde(default = "default_usage_warn_percent")]
    pub warn_percent: f64,
    #[serde(default = "default_usage_critical_percent")]
    pub critical_percent: f64,
    #[serde(default)]
    pub provider_min_intervals: Option<BTreeMap<String, f64>>,
    #[serde(default = "default_usage_history_days")]
    pub history_days: u32,
    /// Optional provider ID filter (`None` includes all retained & live providers).
    #[serde(default)]
    pub providers: Option<Vec<String>>,
    /// Optional exact window key filter (`None` includes all windows).
    #[serde(default)]
    pub windows: Option<Vec<String>>,
}

/// Resolved axis metadata for a usage stats query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsRangeWire {
    pub requested_start_ts: f64,
    pub requested_end_ts: f64,
    pub effective_start_ts: f64,
    pub effective_end_ts: f64,
    pub all_time: bool,
    pub step_seconds: f64,
    pub total_bins: u32,
}

/// Store coverage and diagnostics for a usage stats query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsCoverageWire {
    pub store_exists: bool,
    pub history_days: u32,
    pub history_started_ts: Option<f64>,
    pub selected_earliest_sample_ts: Option<f64>,
    pub truncated_before_ts: Option<f64>,
    pub raw_cutoff_ts: f64,
    pub last_compacted_ts: Option<f64>,
    pub storage_epoch: Option<u32>,
    pub step_seconds: f64,
    pub diagnostics: Vec<ProviderUsageStoreDiagnosticWire>,
}

/// One uniform time bin for a single allowance window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsBinWire {
    pub start_ts: f64,
    pub end_ts: f64,
    pub sample_count: u64,
    pub peak_used_percent: Option<f64>,
    pub low_remaining_percent: Option<f64>,
    pub min_used_percent: Option<f64>,
    pub last_used_percent: Option<f64>,
    /// Burn whose later reading falls in this bin. The bins of a grid add up
    /// to the range's `burned_pp`.
    ///
    /// Zero when read from a core that predates it.
    #[serde(default)]
    pub burned_percent: f64,
    pub reset_count: u64,
    pub exhausted: bool,
    pub pre_history: bool,
}

/// Precomputed coarsened bin grid for one target cell budget (`120`, `60`, `30`, `15`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsBinVariantWire {
    pub step_seconds: f64,
    pub sampled_bins: u32,
    pub total_bins: u32,
    pub bins: Vec<UsageStatsBinWire>,
}

/// Aggregated window metrics over the queried range.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsRangeStatsWire {
    pub low_remaining_percent: Option<f64>,
    pub low_observed_at: Option<f64>,
    pub peak_used_percent: Option<f64>,
    pub last_remaining_percent: Option<f64>,
    pub last_observed_at: Option<f64>,
    pub burned_pp: f64,
    pub window_equivalents: f64,
    pub reset_count: u64,
    pub cap_hit_count: u64,
    pub anomaly_count: u64,
    pub sampled_bins: u32,
    pub total_bins: u32,
    pub longest_silence_seconds: f64,
    pub sample_count: u64,
    pub probe_sample_count: u64,
    pub stream_sample_count: u64,
    pub first_observed_at: Option<f64>,
}

/// Single-cycle burn pace classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageStatsPaceState {
    Idle,
    Flat,
    Depleting,
    Exhausted,
    Insufficient,
}

/// Single-cycle linear burn pace and depletion projection.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsPaceWire {
    pub state: UsageStatsPaceState,
    pub pp_per_day: Option<f64>,
    pub pace_ratio: Option<f64>,
    pub projected_exhaustion_ts: Option<f64>,
    pub projected_used_at_reset: Option<f64>,
    pub cycle_start_ts: Option<f64>,
    pub expected_reset_ts: Option<f64>,
    pub duration_seconds: Option<f64>,
    pub nominal_duration: bool,
    pub elapsed_seconds: Option<f64>,
    pub sample_count: u64,
    pub cycle_burned_pp: f64,
}

/// Average burn over one period ending at the range end.
///
/// The measurements are `null` when no two readings cover the period.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsBurnRateWire {
    pub period_seconds: f64,
    /// Time between the two readings the rate was measured from.
    pub observed_seconds: Option<f64>,
    /// Share of the whole allowance used between those readings.
    pub burned_percent: Option<f64>,
    pub percent_per_day: Option<f64>,
    /// True when too little was burned to trust more than its magnitude.
    pub coarse: bool,
    /// Rate over the sustainable rate: at most 1 lasts until the reset.
    pub budget_ratio: Option<f64>,
}

/// Verdict on whether a window's allowance lasts until its reset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageStatsBurnState {
    UsedUp,
    Idle,
    RunsOut,
    Lasts,
    Unknown,
}

/// Verdict and projection as of the query clock.
///
/// An idle window keeps its projection, which describes what happens if burn
/// resumes at the basis rate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsBurnOutlookWire {
    pub state: UsageStatsBurnState,
    /// Period whose rate the projection uses.
    pub basis_period_seconds: Option<f64>,
    /// Set only when the allowance empties before its reset.
    pub projected_exhaustion_ts: Option<f64>,
    pub projected_used_at_reset: Option<f64>,
    pub reset_ts: Option<f64>,
    pub idle_seconds: Option<f64>,
}

/// Burn rates over several periods plus the outlook they support.
///
/// A range that ended in the past has no outlook, sustainable rate, or ratios.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsBurnWire {
    /// Shortest period first; empty without enough raw history.
    pub rates: Vec<UsageStatsBurnRateWire>,
    /// What is left divided by the days until the reset.
    pub sustainable_percent_per_day: Option<f64>,
    pub outlook: Option<UsageStatsBurnOutlookWire>,
}

/// One forensic observation neighbour around the in-range low.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsObservationPointWire {
    pub observed_at: f64,
    pub used_percent: f64,
    pub remaining_percent: f64,
    pub resets_at: Option<f64>,
    pub source: UsageSource,
    pub vendor_state: UsageVendorState,
    pub role: String,
    pub roles: Vec<String>,
}

/// One materialized reset cycle row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsCycleWire {
    pub cycle_start_ts: f64,
    pub expected_reset_ts: Option<f64>,
    pub actual_reset_ts: Option<f64>,
    pub first_observed_ts: f64,
    pub last_observed_ts: f64,
    pub sample_count: u64,
    pub start_used_percent: f64,
    pub peak_used_percent: f64,
    pub end_used_percent: f64,
    pub burned_pp: f64,
    pub first_exhausted_ts: Option<f64>,
    pub max_jump_pp: f64,
    pub reset_kind: String,
}

/// One sparse history transition event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsEventWire {
    pub ts: f64,
    pub kind: String,
    pub window_key: Option<String>,
    pub detail: Option<String>,
}

/// Reduced historical and live state for one independent allowance window.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsWindowWire {
    pub key: String,
    pub label: String,
    pub period_kind: UsageIndicatorPeriodKind,
    pub duration_seconds: Option<f64>,
    pub nominal_duration: bool,
    pub scope: UsageIndicatorScopeWire,
    pub weekly_all: bool,
    pub current: Option<UsagePublicWindowWire>,
    pub latest_history_observed_at: Option<f64>,
    pub snapshot_tail_newer: bool,
    pub range_stats: UsageStatsRangeStatsWire,
    pub pace: UsageStatsPaceWire,
    /// `None` only when read from a core that predates burn rates.
    #[serde(default)]
    pub burn: Option<UsageStatsBurnWire>,
    pub low_neighbours: Vec<UsageStatsObservationPointWire>,
    pub bins: Vec<UsageStatsBinWire>,
    pub bin_variants: BTreeMap<String, UsageStatsBinVariantWire>,
    pub cycles: Vec<UsageStatsCycleWire>,
    pub events: Vec<UsageStatsEventWire>,
}

/// Reduced usage stats for one provider (never merges windows into one % field).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageStatsProviderWire {
    pub provider: String,
    pub has_live_snapshot: bool,
    pub has_history: bool,
    pub context_ref: Option<String>,
    pub account_generation: Option<u64>,
    pub collection_status: Option<UsageCollectionOutcome>,
    pub collection_reason: Option<UsageReasonCode>,
    pub collector_health: Option<UsageCollectorHealthWire>,
    pub completeness: Option<UsageCompleteness>,
    pub last_attempt_at: Option<f64>,
    pub last_full_observation_at: Option<f64>,
    pub diagnostic: Option<String>,
    pub account_mode: Option<String>,
    pub plan: Option<String>,
    pub attention: Option<UsageAttentionWire>,
    pub headline_window_key: Option<String>,
    pub windows: Vec<UsageStatsWindowWire>,
    pub events: Vec<UsageStatsEventWire>,
}

/// Top-level response wire for `query_provider_usage_stats`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageStatsQueryResponseWire {
    pub schema_version: u32,
    pub generated_at: f64,
    pub range: UsageStatsRangeWire,
    pub coverage: UsageStatsCoverageWire,
    pub snapshot_collection_health: UsageCollectionHealth,
    pub providers: Vec<UsageStatsProviderWire>,
}
