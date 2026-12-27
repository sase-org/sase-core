mod burn;
mod classify;
mod compaction;
mod query;
mod reduce;
mod retraction;
mod schema;
mod wire;
mod writer;

pub(super) use classify::{is_all_model_scope, period_kind, WEEK_SECONDS};
pub use compaction::prune_provider_usage_history;
pub use query::query_provider_usage_stats;
pub use schema::{
    provider_usage_history_path, DEFAULT_USAGE_HISTORY_DAYS,
    MAX_USAGE_HISTORY_BYTES, PROVIDER_USAGE_HISTORY_FILENAME,
    PROVIDER_USAGE_HISTORY_SCHEMA_VERSION,
};
pub use wire::{
    ProviderUsageStatsError, ProviderUsageStatsQueryRequestWire,
    ProviderUsageStatsQueryResponseWire, UsageStatsBinVariantWire,
    UsageStatsBinWire, UsageStatsBurnOutlookWire, UsageStatsBurnRateWire,
    UsageStatsBurnState, UsageStatsBurnWire, UsageStatsCoverageWire,
    UsageStatsCycleWire, UsageStatsEventWire, UsageStatsObservationPointWire,
    UsageStatsPaceState, UsageStatsPaceWire, UsageStatsProviderWire,
    UsageStatsRangeStatsWire, UsageStatsRangeWire, UsageStatsWindowWire,
    PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION,
};
pub(crate) use writer::{
    persist_history_fail_open, HistoryCollector, HistoryEventKind,
};

#[cfg(test)]
mod bin_burn_tests;
#[cfg(test)]
mod burn_tests;
#[cfg(test)]
mod query_tests;
#[cfg(test)]
mod retraction_tests;
#[cfg(test)]
mod tests;
