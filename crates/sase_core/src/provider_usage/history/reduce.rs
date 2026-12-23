use std::collections::BTreeMap;

use super::super::{
    remaining_percent_value, UsageIndicatorPeriodKind, UsageIndicatorScopeKind,
    UsagePublicWindowWire, UsageSource, UsageVendorState,
};
use super::burn::{
    cumulative_burn, raw_range_rises, rollup_crossed_reset,
    rollup_dropped_early, rollup_rises, window_burn, BurnClock, BurnPoint,
};
use super::classify::{
    classify_window_parts, nominal_period_duration, period_kind_enum,
    scope_wire_from_applicability, scope_wire_from_parts,
};
use super::wire::{
    UsageStatsBinVariantWire, UsageStatsBinWire, UsageStatsCycleWire,
    UsageStatsEventWire, UsageStatsObservationPointWire, UsageStatsPaceState,
    UsageStatsPaceWire, UsageStatsRangeStatsWire, UsageStatsWindowWire,
};

const MAX_CANONICAL_BINS: usize = 120;
const BIN_VARIANT_BUDGETS: [(&str, usize); 4] =
    [("120", 120), ("60", 60), ("30", 30), ("15", 15)];
const STEP_CANDIDATES: [f64; 15] = [
    300.0,
    600.0,
    900.0,
    1_800.0,
    3_600.0,
    7_200.0,
    10_800.0,
    21_600.0,
    43_200.0,
    86_400.0,
    172_800.0,
    259_200.0,
    604_800.0,
    1_209_600.0,
    2_592_000.0,
];

pub(super) const RESET_TOLERANCE_SECONDS: f64 = 300.0;
pub(super) const EARLY_RESET_PP: f64 = 15.0;
const SPIKE_PP: f64 = 25.0;
const SPIKE_WINDOW_SECONDS: f64 = 15.0 * 60.0;
const MIN_PACE_ELAPSED_SECONDS: f64 = 30.0 * 60.0;
const MIN_PACE_SAMPLES: u64 = 2;
const IDLE_BURN_PP_THRESHOLD: f64 = 2.0;
const IDLE_USED_PERCENT_THRESHOLD: f64 = 5.0;

#[derive(Debug, Clone)]
pub(super) struct SeriesMeta {
    pub series_id: i64,
    pub provider: String,
    pub window_key: String,
    pub window_label: String,
    pub period_kind: String,
    pub scope_kind: String,
    pub scope_label: String,
    pub weekly_all: bool,
    pub last_observed_ts: f64,
}

#[derive(Debug, Clone)]
pub(super) struct SampleRow {
    pub series_id: i64,
    pub observed_at: f64,
    pub used_percent: f64,
    pub resets_at: Option<f64>,
    pub period_start: Option<f64>,
    pub duration_seconds: Option<f64>,
    pub vendor_state: UsageVendorState,
    pub source: UsageSource,
}

#[derive(Debug, Clone)]
pub(super) struct RollupRow {
    pub bucket_ts: f64,
    pub sample_count: u64,
    pub used_min: f64,
    pub used_max: f64,
    pub used_first: f64,
    pub used_last: f64,
    pub resets_at_last: Option<f64>,
    pub reset_count: u64,
    pub exhausted_count: u64,
    pub rejected_count: u64,
}

/// What one series contributes to a range, without retracted readings.
#[derive(Debug, Default)]
pub(super) struct SeriesRangeInput {
    /// Raw samples before the range, back to where the running peak began.
    pub prior: Vec<SampleRow>,
    /// First raw sample still retained for the series, in range or not.
    pub raw_started_ts: Option<f64>,
    pub samples: Vec<SampleRow>,
    pub rollups: Vec<RollupRow>,
    /// Reset cycles that overlap the range, oldest first.
    pub cycles: Vec<UsageStatsCycleWire>,
    pub active_cycle: Option<UsageStatsCycleWire>,
    pub active_cycle_last_sample: Option<SampleRow>,
}

impl SeriesRangeInput {
    fn prev_before_range(&self) -> Option<&SampleRow> {
        self.prior.last()
    }
}

pub(super) struct WindowReduceInput<'a> {
    pub provider: &'a str,
    pub key: &'a str,
    pub live: Option<&'a UsagePublicWindowWire>,
    pub series_list: &'a [(SeriesMeta, SeriesRangeInput)],
    pub window_earliest_ts: Option<f64>,
    pub global_history_started_ts: Option<f64>,
    pub truncated_before_ts: Option<f64>,
    pub cycles: Vec<UsageStatsCycleWire>,
    pub events: Vec<UsageStatsEventWire>,
    pub effective_start_ts: f64,
    pub effective_end_ts: f64,
    pub step_seconds: f64,
    pub bin_edges: &'a [(f64, f64)],
    pub burn_clock: BurnClock,
}

pub(super) fn choose_step_seconds(start_ts: f64, end_ts: f64) -> f64 {
    if end_ts <= start_ts {
        return STEP_CANDIDATES[0];
    }
    let span = end_ts - start_ts;
    for step in STEP_CANDIDATES {
        if span <= (MAX_CANONICAL_BINS as f64) * step + 1e-9 {
            return step;
        }
    }
    let mut step = STEP_CANDIDATES[STEP_CANDIDATES.len() - 1] * 2.0;
    while span > (MAX_CANONICAL_BINS as f64) * step + 1e-9 {
        step *= 2.0;
    }
    step
}

pub(super) fn build_bin_grid(
    start_ts: f64,
    end_ts: f64,
) -> (f64, Vec<(f64, f64)>) {
    if end_ts <= start_ts {
        return (STEP_CANDIDATES[0], Vec::new());
    }
    let step = choose_step_seconds(start_ts, end_ts);
    let mut edges = Vec::new();
    for idx in 0..MAX_CANONICAL_BINS {
        let bin_start = start_ts + (idx as f64) * step;
        if bin_start >= end_ts - 1e-9 {
            break;
        }
        let bin_end = if idx + 1 == MAX_CANONICAL_BINS {
            end_ts
        } else {
            (bin_start + step).min(end_ts)
        };
        edges.push((bin_start, bin_end));
        if bin_end >= end_ts - 1e-9 {
            break;
        }
    }
    (step, edges)
}

fn resolved_window_duration(
    explicit: Option<f64>,
    period_start: Option<f64>,
    resets_at: Option<f64>,
) -> Option<f64> {
    explicit.or(match (period_start, resets_at) {
        (Some(start), Some(end)) if end > start => Some(end - start),
        _ => None,
    })
}

pub(super) fn reduce_window(
    input: WindowReduceInput<'_>,
) -> UsageStatsWindowWire {
    let latest_series = input.series_list.iter().max_by(|(a, _), (b, _)| {
        a.last_observed_ts
            .total_cmp(&b.last_observed_ts)
            .then_with(|| a.series_id.cmp(&b.series_id))
    });
    let latest_raw = input
        .series_list
        .iter()
        .flat_map(|(_, data)| data.samples.iter())
        .max_by(|a, b| a.observed_at.total_cmp(&b.observed_at));
    let latest_series_sample = latest_raw.or_else(|| {
        latest_series.and_then(|(_, data)| {
            data.active_cycle_last_sample
                .as_ref()
                .or(data.prev_before_range())
        })
    });

    let (label, period_kind, raw_duration, scope, weekly_all) =
        if let Some(live) = input.live {
            let classified = classify_window_parts(
                input.provider,
                input.key,
                live.duration_seconds,
                &live.applicability,
            );
            let duration = resolved_window_duration(
                live.duration_seconds,
                live.period_start,
                live.resets_at,
            );
            (
                live.label.clone(),
                period_kind_enum(classified.period_kind),
                duration,
                scope_wire_from_applicability(
                    input.provider,
                    input.key,
                    &live.applicability,
                ),
                classified.weekly_all != 0,
            )
        } else if let Some((series, _)) = latest_series {
            let duration = latest_series_sample.and_then(|sample| {
                resolved_window_duration(
                    sample.duration_seconds,
                    sample.period_start,
                    sample.resets_at,
                )
            });
            (
                series.window_label.clone(),
                period_kind_enum(&series.period_kind),
                duration,
                scope_wire_from_parts(
                    input.provider,
                    input.key,
                    &series.scope_kind,
                    &series.scope_label,
                ),
                series.weekly_all,
            )
        } else {
            (
                input.key.to_string(),
                UsageIndicatorPeriodKind::Unknown,
                None,
                scope_wire_from_parts(input.provider, input.key, "unknown", ""),
                false,
            )
        };

    let (duration_seconds, nominal_duration) = match raw_duration {
        Some(duration) => (Some(duration), false),
        None => match nominal_period_duration(period_kind) {
            Some(nominal) => (Some(nominal), true),
            None => (None, false),
        },
    };

    let mut bin_accs = vec![BinAcc::default(); input.bin_edges.len()];
    let mut burned_pp = 0.0_f64;
    let mut burn_curves: Vec<Vec<BurnPoint>> =
        Vec::with_capacity(input.series_list.len());
    let mut reset_count = 0_u64;
    let mut raw_cap_hits = 0_u64;
    let mut raw_anomalies = 0_u64;
    let mut peak_used: Option<(f64, f64)> = None;
    let mut last_point: Option<(f64, f64)> = None;
    let mut all_raw_samples: Vec<SampleRow> = Vec::new();
    let mut latest_history_observed_at: Option<f64> =
        latest_series.map(|(s, _)| s.last_observed_ts);

    for (series, data) in input.series_list {
        latest_history_observed_at = Some(
            latest_history_observed_at
                .map_or(series.last_observed_ts, |prev| {
                    prev.max(series.last_observed_ts)
                }),
        );

        let mut prev_rollup: Option<&RollupRow> = None;
        for rollup in &data.rollups {
            if let Some(idx) = bin_index_for(
                rollup.bucket_ts,
                input.effective_start_ts,
                input.step_seconds,
                bin_accs.len(),
            ) {
                bin_accs[idx].push_rollup(rollup);
            }
            // A reset between two hours is in neither hour's own count.
            let crossed_between_hours = rollup.reset_count == 0
                && prev_rollup.is_some_and(|prev| {
                    rollup_crossed_reset(prev, rollup)
                        || rollup_dropped_early(prev, rollup)
                });
            let hour_resets =
                rollup.reset_count + u64::from(crossed_between_hours);
            if let Some(idx) = bin_index_for(
                rollup.bucket_ts,
                input.effective_start_ts,
                input.step_seconds,
                bin_accs.len(),
            ) {
                bin_accs[idx].reset_count += hour_resets;
            }
            reset_count += hour_resets;
            update_peak(&mut peak_used, rollup.used_max, rollup.bucket_ts);
            update_last(&mut last_point, rollup.used_last, rollup.bucket_ts);
            prev_rollup = Some(rollup);
        }

        let (hourly_rises, rollup_seed) =
            rollup_rises(series.series_id, &data.rollups);
        let seed = rollup_seed.as_ref().filter(|_| data.prior.is_empty());
        let curve =
            cumulative_burn(seed, data.prior.iter().chain(&data.samples));
        let raw_rises =
            raw_range_rises(&curve, data.prior.len(), input.effective_start_ts);
        for rise in hourly_rises.into_iter().chain(raw_rises) {
            burned_pp += rise.burned;
            if let Some(idx) = bin_index_for(
                rise.at,
                input.effective_start_ts,
                input.step_seconds,
                bin_accs.len(),
            ) {
                bin_accs[idx].burned += rise.burned;
            }
        }
        burn_curves.push(curve);

        let mut prev_raw: Option<&SampleRow> = data.prev_before_range();
        for (idx_in_series, sample) in data.samples.iter().enumerate() {
            if let Some(bin_idx) = bin_index_for(
                sample.observed_at,
                input.effective_start_ts,
                input.step_seconds,
                bin_accs.len(),
            ) {
                bin_accs[bin_idx].push_sample(sample);
            }
            update_peak(
                &mut peak_used,
                sample.used_percent,
                sample.observed_at,
            );
            update_last(
                &mut last_point,
                sample.used_percent,
                sample.observed_at,
            );
            all_raw_samples.push(sample.clone());

            if idx_in_series == 0 && prev_raw.is_none() {
                if let Some(rollup) = prev_rollup {
                    let crossed = rollup_seed.as_ref().is_some_and(|seed| {
                        detect_reset(&seed.sample, sample).is_some()
                    });
                    if crossed {
                        reset_count += 1;
                        if let Some(bin_idx) = bin_index_for(
                            sample.observed_at,
                            input.effective_start_ts,
                            input.step_seconds,
                            bin_accs.len(),
                        ) {
                            bin_accs[bin_idx].reset_count += 1;
                        }
                    }
                    if is_exhausted_sample(sample)
                        && rollup.exhausted_count == 0
                    {
                        raw_cap_hits += 1;
                    }
                } else if is_exhausted_sample(sample) {
                    raw_cap_hits += 1;
                }
            } else if let Some(prev) = prev_raw {
                let crossing_entry =
                    idx_in_series == 0 && !data.prior.is_empty();
                if detect_reset(prev, sample).is_some() {
                    let reset_ts = prev
                        .resets_at
                        .filter(|&r| {
                            prev.observed_at < r && r <= sample.observed_at
                        })
                        .unwrap_or(sample.observed_at);
                    if !crossing_entry || reset_ts >= input.effective_start_ts {
                        reset_count += 1;
                        if let Some(bin_idx) = bin_index_for(
                            sample.observed_at,
                            input.effective_start_ts,
                            input.step_seconds,
                            bin_accs.len(),
                        ) {
                            bin_accs[bin_idx].reset_count += 1;
                        }
                    }
                }
                if is_spike(prev, sample) {
                    raw_anomalies += 1;
                }
                if is_exhausted_sample(sample) && !is_exhausted_sample(prev) {
                    raw_cap_hits += 1;
                }
            }
            prev_raw = Some(sample);
        }
    }

    all_raw_samples.sort_by(|a, b| {
        a.observed_at
            .total_cmp(&b.observed_at)
            .then_with(|| a.series_id.cmp(&b.series_id))
    });

    let anchor_ts =
        input.window_earliest_ts.or(input.global_history_started_ts);
    let bins: Vec<UsageStatsBinWire> = input
        .bin_edges
        .iter()
        .zip(bin_accs)
        .map(|(&(start_ts, end_ts), acc)| {
            acc.into_wire(
                start_ts,
                end_ts,
                anchor_ts,
                input.truncated_before_ts,
            )
        })
        .collect();

    let mut bin_variants = BTreeMap::new();
    for (label_key, budget) in BIN_VARIANT_BUDGETS {
        bin_variants.insert(
            label_key.to_string(),
            coarsen_bins(&bins, input.step_seconds, budget),
        );
    }

    let event_cap_hits = input
        .events
        .iter()
        .filter(|event| event.kind == "exhausted")
        .count() as u64;
    let event_anomalies = input
        .events
        .iter()
        .filter(|event| event.kind == "spike_anomaly")
        .count() as u64;
    let cap_hit_count = event_cap_hits.max(raw_cap_hits);
    let anomaly_count = event_anomalies.max(raw_anomalies);

    let total_bins = bins.len() as u32;
    let sampled_bins =
        bins.iter().filter(|bin| bin.sample_count > 0).count() as u32;
    let sample_count: u64 = bins.iter().map(|bin| bin.sample_count).sum();
    let probe_sample_count = all_raw_samples
        .iter()
        .filter(|sample| sample.source == UsageSource::Probe)
        .count() as u64;
    let stream_sample_count = all_raw_samples
        .iter()
        .filter(|sample| sample.source == UsageSource::StreamEvent)
        .count() as u64;
    let first_observed_at =
        bins.iter().find(|bin| bin.sample_count > 0).and_then(|_| {
            all_raw_samples
                .first()
                .map(|sample| sample.observed_at)
                .or_else(|| {
                    input
                        .series_list
                        .iter()
                        .flat_map(|(_, data)| data.rollups.iter())
                        .map(|rollup| rollup.bucket_ts)
                        .min_by(f64::total_cmp)
                })
        });

    let longest_silence_seconds = compute_longest_silence(
        &all_raw_samples,
        input.series_list,
        input.window_earliest_ts,
        input.effective_start_ts,
        input.effective_end_ts,
    );

    let low_neighbours = peak_used
        .map(|(peak, _)| extract_low_neighbours(&all_raw_samples, peak))
        .unwrap_or_default();

    let pace = compute_active_cycle_pace(
        latest_series,
        duration_seconds,
        nominal_duration,
    );

    let burn = window_burn(
        input.series_list,
        &burn_curves,
        input.live,
        duration_seconds,
        input.burn_clock,
    );

    let snapshot_tail_newer = input.live.is_some_and(|live| {
        latest_history_observed_at
            .is_none_or(|history_ts| live.observed_at > history_ts + 1e-6)
    });

    let range_stats = UsageStatsRangeStatsWire {
        low_remaining_percent: peak_used
            .map(|(peak, _)| remaining_percent_value(peak)),
        low_observed_at: peak_used.map(|(_, ts)| ts),
        peak_used_percent: peak_used.map(|(peak, _)| peak),
        last_remaining_percent: last_point
            .map(|(used, _)| remaining_percent_value(used)),
        last_observed_at: last_point.map(|(_, ts)| ts),
        burned_pp,
        window_equivalents: burned_pp / 100.0,
        reset_count,
        cap_hit_count,
        anomaly_count,
        sampled_bins,
        total_bins,
        longest_silence_seconds,
        sample_count,
        probe_sample_count,
        stream_sample_count,
        first_observed_at,
    };

    UsageStatsWindowWire {
        key: input.key.to_string(),
        label,
        period_kind,
        duration_seconds,
        nominal_duration,
        scope,
        weekly_all,
        current: input.live.cloned(),
        latest_history_observed_at,
        snapshot_tail_newer,
        range_stats,
        pace,
        burn: Some(burn),
        low_neighbours,
        bins,
        bin_variants,
        cycles: input.cycles,
        events: input.events,
    }
}

pub(super) fn select_headline_window_key(
    windows: &[UsageStatsWindowWire],
) -> Option<String> {
    if let Some(weekly_all) = windows.iter().find(|window| window.weekly_all) {
        return Some(weekly_all.key.clone());
    }
    if let Some(weekly) = windows
        .iter()
        .find(|window| window.period_kind == UsageIndicatorPeriodKind::Weekly)
    {
        return Some(weekly.key.clone());
    }
    windows.first().map(|window| window.key.clone())
}

pub(super) fn sort_windows(windows: &mut [UsageStatsWindowWire]) {
    windows.sort_by(|left, right| {
        right
            .weekly_all
            .cmp(&left.weekly_all)
            .then_with(|| {
                scope_rank(left.scope.kind).cmp(&scope_rank(right.scope.kind))
            })
            .then_with(|| {
                period_rank(left.period_kind)
                    .cmp(&period_rank(right.period_kind))
            })
            .then_with(|| left.key.cmp(&right.key))
    });
}

fn scope_rank(kind: UsageIndicatorScopeKind) -> u8 {
    match kind {
        UsageIndicatorScopeKind::AllModels => 0,
        UsageIndicatorScopeKind::Product => 1,
        UsageIndicatorScopeKind::ModelFamily => 2,
        UsageIndicatorScopeKind::Models => 3,
        UsageIndicatorScopeKind::Unknown => 4,
    }
}

fn period_rank(kind: UsageIndicatorPeriodKind) -> u8 {
    match kind {
        UsageIndicatorPeriodKind::Weekly => 0,
        UsageIndicatorPeriodKind::Session => 1,
        UsageIndicatorPeriodKind::Monthly => 2,
        UsageIndicatorPeriodKind::Duration => 3,
        UsageIndicatorPeriodKind::Unknown => 4,
    }
}

#[derive(Debug, Clone, Default)]
struct BinAcc {
    sample_count: u64,
    peak_used: Option<f64>,
    min_used: Option<f64>,
    last_used: Option<(f64, f64)>,
    burned: f64,
    reset_count: u64,
    exhausted: bool,
}

impl BinAcc {
    fn push_sample(&mut self, sample: &SampleRow) {
        self.sample_count += 1;
        self.peak_used = Some(
            self.peak_used
                .map_or(sample.used_percent, |v| v.max(sample.used_percent)),
        );
        self.min_used = Some(
            self.min_used
                .map_or(sample.used_percent, |v| v.min(sample.used_percent)),
        );
        update_last(
            &mut self.last_used,
            sample.used_percent,
            sample.observed_at,
        );
        if is_exhausted_sample(sample) {
            self.exhausted = true;
        }
    }

    fn push_rollup(&mut self, rollup: &RollupRow) {
        self.sample_count += rollup.sample_count;
        self.peak_used = Some(
            self.peak_used
                .map_or(rollup.used_max, |v| v.max(rollup.used_max)),
        );
        self.min_used = Some(
            self.min_used
                .map_or(rollup.used_min, |v| v.min(rollup.used_min)),
        );
        update_last(&mut self.last_used, rollup.used_last, rollup.bucket_ts);
        if rollup.used_max >= 100.0
            || rollup.exhausted_count > 0
            || rollup.rejected_count > 0
        {
            self.exhausted = true;
        }
    }

    fn into_wire(
        self,
        start_ts: f64,
        end_ts: f64,
        anchor_ts: Option<f64>,
        truncated_before_ts: Option<f64>,
    ) -> UsageStatsBinWire {
        if self.sample_count == 0 {
            let pre_history = match (anchor_ts, truncated_before_ts) {
                (None, None) => true,
                (Some(anchor), _) if end_ts <= anchor + 1e-9 => true,
                (_, Some(trunc)) if end_ts <= trunc + 1e-9 => true,
                _ => false,
            };
            return UsageStatsBinWire {
                start_ts,
                end_ts,
                sample_count: 0,
                peak_used_percent: None,
                low_remaining_percent: None,
                min_used_percent: None,
                last_used_percent: None,
                burned_percent: self.burned,
                reset_count: 0,
                exhausted: false,
                pre_history,
            };
        }
        let peak = self.peak_used;
        UsageStatsBinWire {
            start_ts,
            end_ts,
            sample_count: self.sample_count,
            peak_used_percent: peak,
            low_remaining_percent: peak.map(remaining_percent_value),
            min_used_percent: self.min_used,
            last_used_percent: self.last_used.map(|(used, _)| used),
            burned_percent: self.burned,
            reset_count: self.reset_count,
            exhausted: self.exhausted,
            pre_history: false,
        }
    }
}

fn coarsen_bins(
    canonical: &[UsageStatsBinWire],
    canonical_step: f64,
    budget: usize,
) -> UsageStatsBinVariantWire {
    if canonical.is_empty() {
        return UsageStatsBinVariantWire {
            step_seconds: canonical_step,
            sampled_bins: 0,
            total_bins: 0,
            bins: Vec::new(),
        };
    }
    let group_size = canonical.len().div_ceil(budget).max(1);
    let step_seconds = canonical_step * (group_size as f64);
    let mut bins = Vec::with_capacity(canonical.len().div_ceil(group_size));
    for chunk in canonical.chunks(group_size) {
        let start_ts = chunk[0].start_ts;
        let end_ts = chunk[chunk.len() - 1].end_ts;
        let sample_count: u64 = chunk.iter().map(|b| b.sample_count).sum();
        let burned_percent: f64 = chunk.iter().map(|b| b.burned_percent).sum();
        let reset_count: u64 = chunk.iter().map(|b| b.reset_count).sum();
        let exhausted = chunk.iter().any(|b| b.exhausted);
        if sample_count == 0 {
            let pre_history = chunk.iter().all(|b| b.pre_history);
            bins.push(UsageStatsBinWire {
                start_ts,
                end_ts,
                sample_count: 0,
                peak_used_percent: None,
                low_remaining_percent: None,
                min_used_percent: None,
                last_used_percent: None,
                burned_percent,
                reset_count: 0,
                exhausted: false,
                pre_history,
            });
            continue;
        }
        let peak = chunk
            .iter()
            .filter_map(|b| b.peak_used_percent)
            .fold(f64::NEG_INFINITY, f64::max);
        let min_used = chunk
            .iter()
            .filter_map(|b| b.min_used_percent)
            .fold(f64::INFINITY, f64::min);
        let last_used = chunk.iter().rev().find_map(|b| b.last_used_percent);
        bins.push(UsageStatsBinWire {
            start_ts,
            end_ts,
            sample_count,
            peak_used_percent: Some(peak),
            low_remaining_percent: Some(remaining_percent_value(peak)),
            min_used_percent: Some(min_used),
            last_used_percent: last_used,
            burned_percent,
            reset_count,
            exhausted,
            pre_history: false,
        });
    }
    let total_bins = bins.len() as u32;
    let sampled_bins =
        bins.iter().filter(|bin| bin.sample_count > 0).count() as u32;
    UsageStatsBinVariantWire {
        step_seconds,
        sampled_bins,
        total_bins,
        bins,
    }
}

fn bin_index_for(
    ts: f64,
    start_ts: f64,
    step_seconds: f64,
    bin_count: usize,
) -> Option<usize> {
    if bin_count == 0 {
        return None;
    }
    let idx = ((ts - start_ts) / step_seconds).floor() as isize;
    Some(idx.clamp(0, (bin_count - 1) as isize) as usize)
}

fn update_peak(peak: &mut Option<(f64, f64)>, used_percent: f64, ts: f64) {
    match peak {
        Some((current_peak, current_ts))
            if used_percent > *current_peak
                || (used_percent == *current_peak && ts >= *current_ts) =>
        {
            *current_peak = used_percent;
            *current_ts = ts;
        }
        None => *peak = Some((used_percent, ts)),
        _ => {}
    }
}

fn update_last(last: &mut Option<(f64, f64)>, used_percent: f64, ts: f64) {
    match last {
        Some((current_used, current_ts)) if ts >= *current_ts => {
            *current_used = used_percent;
            *current_ts = ts;
        }
        None => *last = Some((used_percent, ts)),
        _ => {}
    }
}

fn is_exhausted_sample(sample: &SampleRow) -> bool {
    sample.used_percent >= 100.0
        || sample.vendor_state == UsageVendorState::Rejected
}

pub(super) fn is_spike(prev: &SampleRow, curr: &SampleRow) -> bool {
    curr.used_percent - prev.used_percent >= SPIKE_PP
        && curr.observed_at - prev.observed_at <= SPIKE_WINDOW_SECONDS
}

pub(super) fn detect_reset(
    prev: &SampleRow,
    curr: &SampleRow,
) -> Option<&'static str> {
    let resets_jump = match (prev.resets_at, curr.resets_at) {
        (Some(p), Some(c)) => c - p > RESET_TOLERANCE_SECONDS,
        _ => false,
    };
    let period_jump = match (prev.period_start, curr.period_start) {
        (Some(p), Some(c)) => c - p > RESET_TOLERANCE_SECONDS,
        _ => false,
    };
    let crossed = match prev.resets_at {
        Some(reset) => {
            prev.observed_at < reset
                && reset <= curr.observed_at
                && curr.used_percent < prev.used_percent
        }
        None => false,
    };
    let early =
        curr.used_percent <= prev.used_percent - EARLY_RESET_PP && !crossed;
    if crossed || resets_jump {
        Some("scheduled")
    } else if early {
        Some("early_reset")
    } else if period_jump {
        Some("inferred_drop")
    } else {
        None
    }
}

fn compute_longest_silence(
    raw_samples: &[SampleRow],
    series_list: &[(SeriesMeta, SeriesRangeInput)],
    window_earliest_ts: Option<f64>,
    effective_start_ts: f64,
    effective_end_ts: f64,
) -> f64 {
    if effective_end_ts <= effective_start_ts {
        return 0.0;
    }
    let mut timestamps: Vec<f64> =
        raw_samples.iter().map(|s| s.observed_at).collect();
    for (_, data) in series_list {
        for rollup in &data.rollups {
            timestamps.push(rollup.bucket_ts);
        }
    }
    timestamps.sort_by(f64::total_cmp);
    let Some(post_start) = window_earliest_ts else {
        return 0.0;
    };
    let coverage_start = effective_start_ts.max(post_start);
    if coverage_start >= effective_end_ts {
        return 0.0;
    }
    if timestamps.is_empty() {
        return (effective_end_ts - coverage_start).max(0.0);
    }
    let mut longest = (timestamps[0] - coverage_start).max(0.0);
    for pair in timestamps.windows(2) {
        longest = longest.max((pair[1] - pair[0]).max(0.0));
    }
    let trailing =
        (effective_end_ts - timestamps[timestamps.len() - 1]).max(0.0);
    longest.max(trailing)
}

fn extract_low_neighbours(
    samples: &[SampleRow],
    overall_peak_used: f64,
) -> Vec<UsageStatsObservationPointWire> {
    if samples.is_empty() {
        return Vec::new();
    }
    let raw_peak = samples
        .iter()
        .map(|s| s.used_percent)
        .fold(f64::NEG_INFINITY, f64::max);
    if raw_peak + 1e-9 < overall_peak_used {
        return Vec::new();
    }
    let Some(low_idx) = samples
        .iter()
        .rposition(|s| (s.used_percent - raw_peak).abs() <= 1e-9)
    else {
        return Vec::new();
    };
    let latest_idx = samples.len() - 1;
    let recovery_idx = (low_idx + 1 < samples.len()).then_some(low_idx + 1);
    let preceding_idx = low_idx.checked_sub(1);

    let mut by_index: BTreeMap<usize, Vec<&'static str>> = BTreeMap::new();
    if let Some(idx) = preceding_idx {
        by_index.entry(idx).or_default().push("preceding");
    }
    by_index.entry(low_idx).or_default().push("low");
    if let Some(idx) = recovery_idx {
        by_index.entry(idx).or_default().push("recovery");
    }
    by_index.entry(latest_idx).or_default().push("latest");

    by_index
        .into_iter()
        .map(|(idx, roles)| {
            let sample = &samples[idx];
            let primary_role = if roles.contains(&"low") {
                "low"
            } else if roles.contains(&"recovery") {
                "recovery"
            } else if roles.contains(&"preceding") {
                "preceding"
            } else {
                "latest"
            };
            UsageStatsObservationPointWire {
                observed_at: sample.observed_at,
                used_percent: sample.used_percent,
                remaining_percent: remaining_percent_value(sample.used_percent),
                resets_at: sample.resets_at,
                source: sample.source,
                vendor_state: sample.vendor_state,
                role: primary_role.to_string(),
                roles: roles.into_iter().map(str::to_string).collect(),
            }
        })
        .collect()
}

fn compute_active_cycle_pace(
    latest_series: Option<&(SeriesMeta, SeriesRangeInput)>,
    duration_seconds: Option<f64>,
    nominal_duration: bool,
) -> UsageStatsPaceWire {
    let empty = UsageStatsPaceWire {
        state: UsageStatsPaceState::Insufficient,
        pp_per_day: None,
        pace_ratio: None,
        projected_exhaustion_ts: None,
        projected_used_at_reset: None,
        cycle_start_ts: None,
        expected_reset_ts: None,
        duration_seconds,
        nominal_duration,
        elapsed_seconds: None,
        sample_count: 0,
        cycle_burned_pp: 0.0,
    };
    let Some((_, data)) = latest_series else {
        return empty;
    };
    let Some(cycle) = data.active_cycle.as_ref() else {
        return empty;
    };
    let latest_vendor_state = data
        .active_cycle_last_sample
        .as_ref()
        .or_else(|| data.samples.last())
        .map_or(UsageVendorState::Unknown, |s| s.vendor_state);
    let has_period_start = cycle.cycle_start_ts < cycle.first_observed_ts;
    let origin_ts = if has_period_start {
        cycle.cycle_start_ts
    } else {
        cycle.first_observed_ts
    };
    let elapsed = (cycle.last_observed_ts - origin_ts).max(0.0);

    if cycle.end_used_percent >= 100.0
        || latest_vendor_state == UsageVendorState::Rejected
    {
        let exhaust_ts = cycle.first_exhausted_ts;
        let exhaust_elapsed = exhaust_ts.map(|ts| (ts - origin_ts).max(0.0));
        let (pp_per_day, pace_ratio) = match exhaust_elapsed {
            Some(el)
                if el >= MIN_PACE_ELAPSED_SECONDS
                    && cycle.sample_count >= MIN_PACE_SAMPLES =>
            {
                let pp_day = 100.0 / (el / 86_400.0);
                let ratio = duration_seconds.map(|d| d / el);
                (Some(pp_day), ratio)
            }
            _ => (None, None),
        };
        return UsageStatsPaceWire {
            state: UsageStatsPaceState::Exhausted,
            pp_per_day,
            pace_ratio,
            projected_exhaustion_ts: exhaust_ts,
            projected_used_at_reset: Some(100.0),
            cycle_start_ts: Some(cycle.cycle_start_ts),
            expected_reset_ts: cycle.expected_reset_ts,
            duration_seconds,
            nominal_duration,
            elapsed_seconds: Some(exhaust_elapsed.unwrap_or(elapsed)),
            sample_count: cycle.sample_count,
            cycle_burned_pp: cycle.burned_pp,
        };
    }

    if elapsed < MIN_PACE_ELAPSED_SECONDS
        || cycle.sample_count < MIN_PACE_SAMPLES
    {
        return UsageStatsPaceWire {
            cycle_start_ts: Some(cycle.cycle_start_ts),
            expected_reset_ts: cycle.expected_reset_ts,
            elapsed_seconds: Some(elapsed),
            sample_count: cycle.sample_count,
            cycle_burned_pp: cycle.burned_pp,
            ..empty
        };
    }

    let used_for_pace = if has_period_start {
        cycle.end_used_percent
    } else {
        cycle.burned_pp
    };
    if cycle.burned_pp < IDLE_BURN_PP_THRESHOLD {
        let state = if cycle.end_used_percent < IDLE_USED_PERCENT_THRESHOLD {
            UsageStatsPaceState::Idle
        } else {
            UsageStatsPaceState::Flat
        };
        let pp_per_day = used_for_pace / (elapsed / 86_400.0);
        let pace_ratio =
            duration_seconds.map(|d| (used_for_pace / 100.0) / (elapsed / d));
        return UsageStatsPaceWire {
            state,
            pp_per_day: Some(pp_per_day),
            pace_ratio,
            projected_exhaustion_ts: None,
            projected_used_at_reset: cycle
                .expected_reset_ts
                .map(|_| cycle.end_used_percent),
            cycle_start_ts: Some(cycle.cycle_start_ts),
            expected_reset_ts: cycle.expected_reset_ts,
            duration_seconds,
            nominal_duration,
            elapsed_seconds: Some(elapsed),
            sample_count: cycle.sample_count,
            cycle_burned_pp: cycle.burned_pp,
        };
    }

    if used_for_pace <= 0.0 {
        return UsageStatsPaceWire {
            state: UsageStatsPaceState::Flat,
            pp_per_day: Some(0.0),
            pace_ratio: duration_seconds.map(|_| 0.0),
            projected_exhaustion_ts: None,
            projected_used_at_reset: cycle
                .expected_reset_ts
                .map(|_| cycle.end_used_percent),
            cycle_start_ts: Some(cycle.cycle_start_ts),
            expected_reset_ts: cycle.expected_reset_ts,
            duration_seconds,
            nominal_duration,
            elapsed_seconds: Some(elapsed),
            sample_count: cycle.sample_count,
            cycle_burned_pp: cycle.burned_pp,
        };
    }

    let pp_per_sec = used_for_pace / elapsed;
    let pp_per_day = pp_per_sec * 86_400.0;
    let pace_ratio =
        duration_seconds.map(|d| (used_for_pace / 100.0) / (elapsed / d));
    let projected_exhaustion_ts =
        if pace_ratio.is_some_and(|r| r > 1.0) && pp_per_sec > 0.0 {
            let remaining = (100.0 - cycle.end_used_percent).max(0.0);
            Some(cycle.last_observed_ts + remaining / pp_per_sec)
        } else {
            None
        };
    let projected_used_at_reset = cycle.expected_reset_ts.map(|reset| {
        let dt = (reset - cycle.last_observed_ts).max(0.0);
        (cycle.end_used_percent + pp_per_sec * dt).clamp(0.0, 100.0)
    });

    UsageStatsPaceWire {
        state: UsageStatsPaceState::Depleting,
        pp_per_day: Some(pp_per_day),
        pace_ratio,
        projected_exhaustion_ts,
        projected_used_at_reset,
        cycle_start_ts: Some(cycle.cycle_start_ts),
        expected_reset_ts: cycle.expected_reset_ts,
        duration_seconds,
        nominal_duration,
        elapsed_seconds: Some(elapsed),
        sample_count: cycle.sample_count,
        cycle_burned_pp: cycle.burned_pp,
    }
}
