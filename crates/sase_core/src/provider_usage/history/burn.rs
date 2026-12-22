//! Allowance burn: how much was used, how fast, and whether it will last.
//!
//! Burn is the rise of the running peak inside one allowance period, so a
//! reading that flickers below the peak adds nothing. `cumulative_burn` is the
//! only place that arithmetic lives; range totals, period rates, and the idle
//! check are all differences between its points.

use super::super::{UsagePublicWindowWire, UsageSource, UsageVendorState};
use super::reduce::{
    RollupRow, SampleRow, SeriesMeta, SeriesRangeInput, EARLY_RESET_PP,
    RESET_TOLERANCE_SECONDS,
};
use super::schema::HOUR_SECONDS;
use super::wire::{
    UsageStatsBurnOutlookWire, UsageStatsBurnRateWire, UsageStatsBurnState,
    UsageStatsBurnWire,
};

const DAY_SECONDS: f64 = 24.0 * HOUR_SECONDS;
const STANDARD_PERIODS: [f64; 5] = [
    HOUR_SECONDS,
    6.0 * HOUR_SECONDS,
    DAY_SECONDS,
    7.0 * DAY_SECONDS,
    30.0 * DAY_SECONDS,
];
const MAX_PERIODS: usize = 4;
const MIN_HISTORY_SECONDS: f64 = 30.0 * 60.0;
/// Share of a period by which a reading may miss either period endpoint.
const ENDPOINT_TOLERANCE: f64 = 0.25;
const COARSE_BURN_PERCENT: f64 = 2.0;
const MAX_BASIS_SECONDS: f64 = 36.0 * HOUR_SECONDS;
const IDLE_SECONDS: f64 = 6.0 * HOUR_SECONDS;
const SHORT_WINDOW_IDLE_SECONDS: f64 = HOUR_SECONDS;
/// Callers round an exclusive "now" end up to the next whole second.
const END_ROUNDING_SECONDS: f64 = 1.0;
/// Callers resolve the range before they read the query clock.
const LIVE_RANGE_TOLERANCE_SECONDS: f64 = 60.0;
const TIME_EPSILON_SECONDS: f64 = 1e-3;
const PERCENT_EPSILON: f64 = 1e-9;

/// The queried range as burn periods see it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct BurnClock {
    pub now: f64,
    pub start_ts: f64,
    pub end_ts: f64,
    /// False when the range ended in the past, which rules out an outlook.
    pub live: bool,
}

impl BurnClock {
    pub(super) fn new(start_ts: f64, requested_end_ts: f64, now: f64) -> Self {
        // Keep a rounded-up end exact so `-r 9h` spans nine hours whether the
        // query clock reads just before or just after it.
        let end_ts = if requested_end_ts - now <= END_ROUNDING_SECONDS {
            requested_end_ts
        } else {
            now
        };
        Self {
            now,
            start_ts,
            end_ts,
            live: requested_end_ts >= now - LIVE_RANGE_TOLERANCE_SECONDS,
        }
    }
}

/// How a reading relates to the reading before it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum BurnStep {
    /// Same allowance period: only a rise above the running peak is burn.
    Grow,
    /// The allowance refilled, so everything used since then is new burn.
    Refill { reset_ts: f64 },
    /// The provider lowered its number without a refill: no burn.
    Correction,
}

fn classify_step(prev: &SampleRow, curr: &SampleRow) -> BurnStep {
    let crossed_reset = prev
        .resets_at
        .filter(|&reset| prev.observed_at < reset && reset <= curr.observed_at);
    if let Some(reset_ts) = crossed_reset {
        return BurnStep::Refill { reset_ts };
    }
    let period_moved = moved_forward(prev.resets_at, curr.resets_at)
        || moved_forward(prev.period_start, curr.period_start);
    let refill = BurnStep::Refill {
        reset_ts: curr.observed_at,
    };
    if period_moved && curr.used_percent < prev.used_percent {
        refill
    } else if curr.used_percent <= prev.used_percent - EARLY_RESET_PP {
        if curr.used_percent < EARLY_RESET_PP {
            refill
        } else {
            BurnStep::Correction
        }
    } else {
        BurnStep::Grow
    }
}

fn moved_forward(prev: Option<f64>, curr: Option<f64>) -> bool {
    match (prev, curr) {
        (Some(prev), Some(curr)) => curr - prev > RESET_TOLERANCE_SECONDS,
        _ => false,
    }
}

/// Whether `curr` starts a new running peak instead of extending the old one.
pub(super) fn burn_peak_restarts(prev: &SampleRow, curr: &SampleRow) -> bool {
    classify_step(prev, curr) != BurnStep::Grow
}

/// One reading on the cumulative burn curve.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct BurnPoint {
    pub observed_at: f64,
    /// Burn since the curve began.
    pub burned: f64,
    /// Set when this reading follows a refill.
    refill: Option<Refill>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Refill {
    reset_ts: f64,
    landing: f64,
}

/// The last state before a curve's first sample, when one is known.
#[derive(Debug, Clone)]
pub(super) struct BurnSeed {
    pub sample: SampleRow,
    pub peak: f64,
}

/// Turn samples in time order into their cumulative burn curve.
///
/// Without a seed the first reading is the baseline and burns nothing.
pub(super) fn cumulative_burn<'a>(
    seed: Option<&'a BurnSeed>,
    samples: impl IntoIterator<Item = &'a SampleRow>,
) -> Vec<BurnPoint> {
    let mut prev = seed.map(|seed| &seed.sample);
    let mut peak = seed.map_or(0.0, |seed| seed.peak);
    let mut burned = 0.0_f64;
    let mut points = Vec::new();
    for sample in samples {
        let used = sample.used_percent;
        let mut refill = None;
        match prev.map(|prev| classify_step(prev, sample)) {
            Some(BurnStep::Grow) => {
                burned += (used - peak).max(0.0);
                peak = peak.max(used);
            }
            Some(BurnStep::Refill { reset_ts }) => {
                burned += used;
                peak = used;
                refill = Some(Refill {
                    reset_ts,
                    landing: used,
                });
            }
            Some(BurnStep::Correction) | None => peak = used,
        }
        points.push(BurnPoint {
            observed_at: sample.observed_at,
            burned,
            refill,
        });
        prev = Some(sample);
    }
    points
}

/// Burn inside the range for a curve whose first `prior_len` points precede it.
pub(super) fn raw_range_burn(
    points: &[BurnPoint],
    prior_len: usize,
    start_ts: f64,
) -> f64 {
    let Some(last) = points.last() else {
        return 0.0;
    };
    let Some(entry) = prior_len.checked_sub(1).map(|idx| points[idx]) else {
        return last.burned;
    };
    // A refill that happened before the range began was not burned inside it.
    let landed_before_range = points
        .get(prior_len)
        .and_then(|point| point.refill)
        .filter(|refill| refill.reset_ts < start_ts)
        .map_or(0.0, |refill| refill.landing);
    last.burned - entry.burned - landed_before_range
}

/// Whether a reset fell between two hourly rollups.
pub(super) fn rollup_crossed_reset(prev: &RollupRow, curr: &RollupRow) -> bool {
    prev.resets_at_last.is_some_and(|reset| {
        prev.bucket_ts < reset
            && reset <= curr.bucket_ts + HOUR_SECONDS
            && curr.used_first < prev.used_last
    })
}

/// Whether usage fell between two hourly rollups like an early reset.
pub(super) fn rollup_dropped_early(prev: &RollupRow, curr: &RollupRow) -> bool {
    curr.used_first <= prev.used_last - EARLY_RESET_PP
}

/// Estimate burn over hourly rollups and return the state raw samples resume.
///
/// Rollups omit the order of peaks and resets, so an hour that contains a
/// reset is an estimate and resumes from its last reading.
pub(super) fn rollup_burn(
    series_id: i64,
    rollups: &[RollupRow],
) -> (f64, Option<BurnSeed>) {
    let mut burned = 0.0_f64;
    let mut peak = 0.0_f64;
    let mut prev: Option<&RollupRow> = None;
    for curr in rollups {
        let climb = (curr.used_max - curr.used_first).max(0.0);
        let crossed = prev.is_some_and(|prev| rollup_crossed_reset(prev, curr));
        let dropped = prev.is_some_and(|prev| rollup_dropped_early(prev, curr));
        if curr.reset_count > 0 {
            burned += climb
                + curr.used_last
                + 100.0 * (curr.reset_count.saturating_sub(1) as f64);
            peak = curr.used_last;
        } else if crossed || dropped {
            if crossed || curr.used_first < EARLY_RESET_PP {
                burned += curr.used_first;
            }
            burned += climb;
            peak = curr.used_max;
        } else if prev.is_some() {
            burned += (curr.used_max - peak).max(0.0);
            peak = peak.max(curr.used_max);
        } else {
            burned += climb;
            peak = curr.used_max;
        }
        prev = Some(curr);
    }
    let seed = prev.map(|last| BurnSeed {
        sample: rollup_tail_sample(series_id, last),
        peak,
    });
    (burned, seed)
}

/// The last reading a rollup still remembers.
fn rollup_tail_sample(series_id: i64, rollup: &RollupRow) -> SampleRow {
    SampleRow {
        series_id,
        observed_at: rollup.bucket_ts,
        used_percent: rollup.used_last,
        resets_at: rollup.resets_at_last,
        period_start: None,
        duration_seconds: None,
        vendor_state: UsageVendorState::Allowed,
        source: UsageSource::Probe,
    }
}

/// Growth of one reset cycle since its first sample.
pub(super) fn cycle_burn(
    start_used_percent: f64,
    peak_used_percent: f64,
) -> f64 {
    (peak_used_percent - start_used_percent).max(0.0)
}

/// Periods to report for a range of `span` seconds, shortest first.
pub(super) fn period_ladder(span: f64, live: bool) -> Vec<f64> {
    if span < MIN_HISTORY_SECONDS {
        return Vec::new();
    }
    if !live {
        return vec![span];
    }
    // The two-thirds rule stops near-duplicates such as 24h beside 25h.
    let mut periods: Vec<f64> = STANDARD_PERIODS
        .into_iter()
        .filter(|period| period * 3.0 <= span * 2.0)
        .collect();
    periods.push(span);
    let surplus = periods.len().saturating_sub(MAX_PERIODS);
    periods.split_off(surplus)
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct PeriodBurn {
    observed_seconds: f64,
    burned: f64,
}

/// Measure one period, or `None` when no two readings cover its endpoints.
fn measure_period(
    points: &[BurnPoint],
    end_ts: f64,
    period: f64,
) -> Option<PeriodBurn> {
    let tolerance = period * ENDPOINT_TOLERANCE;
    let last = points.last()?;
    let start_ts = end_ts - period;
    let after = points.partition_point(|point| point.observed_at < start_ts);
    let baseline = [after.checked_sub(1), Some(after)]
        .into_iter()
        .flatten()
        .filter_map(|idx| points.get(idx))
        .min_by(|a, b| {
            (a.observed_at - start_ts)
                .abs()
                .total_cmp(&(b.observed_at - start_ts).abs())
        })?;
    let covered = end_ts - last.observed_at <= tolerance
        && (baseline.observed_at - start_ts).abs() <= tolerance
        && baseline.observed_at < last.observed_at;
    covered.then_some(PeriodBurn {
        observed_seconds: last.observed_at - baseline.observed_at,
        burned: last.burned - baseline.burned,
    })
}

fn rate_wire(
    period: f64,
    measured: Option<PeriodBurn>,
) -> UsageStatsBurnRateWire {
    UsageStatsBurnRateWire {
        period_seconds: period,
        observed_seconds: measured.map(|m| m.observed_seconds),
        burned_percent: measured.map(|m| m.burned),
        percent_per_day: measured
            .map(|m| m.burned * DAY_SECONDS / m.observed_seconds),
        coarse: measured.is_some_and(|m| {
            m.burned > 0.0 && m.burned < COARSE_BURN_PERCENT - PERCENT_EPSILON
        }),
        budget_ratio: None,
    }
}

/// Seconds from the last rise (or first baseline) through the last reading.
fn quiet_seconds(points: &[BurnPoint]) -> Option<f64> {
    let last = points.last()?;
    let quiet_from = points
        .windows(2)
        .rev()
        .find(|pair| pair[1].burned > pair[0].burned)
        .map_or(points.first()?, |pair| &pair[1]);
    Some(last.observed_at - quiet_from.observed_at)
}

/// Rates and outlook for one window.
///
/// `curves` holds the burn curve of each entry in `series_list`. Rates come
/// from a single series, the newest as of the range end, because a later
/// account must not speak for a past range.
pub(super) fn window_burn(
    series_list: &[(SeriesMeta, SeriesRangeInput)],
    curves: &[Vec<BurnPoint>],
    live: Option<&UsagePublicWindowWire>,
    duration_seconds: Option<f64>,
    clock: BurnClock,
) -> UsageStatsBurnWire {
    let newest = series_list
        .iter()
        .zip(curves)
        .filter_map(|((meta, data), points)| {
            let last = points.last()?;
            let history_start = data.raw_started_ts?;
            Some((last.observed_at, meta.series_id, history_start, points))
        })
        .max_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    let (points, span) = match newest {
        Some((_, _, history_start, points)) => (
            points.as_slice(),
            clock.end_ts - clock.start_ts.max(history_start),
        ),
        None => (&[][..], 0.0),
    };
    let mut rates: Vec<UsageStatsBurnRateWire> =
        period_ladder(span, clock.live)
            .into_iter()
            .map(|period| {
                rate_wire(period, measure_period(points, clock.end_ts, period))
            })
            .collect();
    if !clock.live {
        return UsageStatsBurnWire {
            rates,
            sustainable_percent_per_day: None,
            outlook: None,
        };
    }

    // Once its reset passes, a reading no longer describes the allowance.
    let balance = live.filter(|window| !window.reset_passed);
    let short_window =
        duration_seconds.is_some_and(|duration| duration < DAY_SECONDS);
    let sustainable = balance.and_then(|window| {
        let days_left = (window.resets_at? - clock.now) / DAY_SECONDS;
        (days_left > 0.0).then(|| window.remaining_percent / days_left)
    });
    if let Some(sustainable) = sustainable.filter(|rate| *rate > 0.0) {
        for rate in &mut rates {
            rate.budget_ratio =
                rate.percent_per_day.map(|per_day| per_day / sustainable);
        }
    }
    let idle_seconds = if rates.is_empty() {
        None
    } else {
        let threshold = if short_window {
            SHORT_WINDOW_IDLE_SECONDS
        } else {
            IDLE_SECONDS
        };
        measure_period(points, clock.end_ts, threshold.min(span))
            .filter(|measured| measured.burned <= 0.0)
            .and_then(|_| quiet_seconds(points))
    };
    let basis = if short_window {
        rates.first()
    } else {
        rates
            .iter()
            .rev()
            .find(|rate| rate.period_seconds <= MAX_BASIS_SECONDS)
    };
    let outlook = window_outlook(balance, idle_seconds, basis, clock.now);
    UsageStatsBurnWire {
        rates,
        sustainable_percent_per_day: sustainable,
        outlook: Some(outlook),
    }
}

fn window_outlook(
    balance: Option<&UsagePublicWindowWire>,
    idle_seconds: Option<f64>,
    basis: Option<&UsageStatsBurnRateWire>,
    now: f64,
) -> UsageStatsBurnOutlookWire {
    let mut outlook = UsageStatsBurnOutlookWire {
        state: UsageStatsBurnState::Unknown,
        basis_period_seconds: None,
        projected_exhaustion_ts: None,
        projected_used_at_reset: None,
        reset_ts: balance.and_then(|window| window.resets_at),
        idle_seconds: None,
    };
    if balance.is_some_and(|window| {
        window.used_percent >= 100.0
            || window.vendor_state == UsageVendorState::Rejected
    }) {
        outlook.state = UsageStatsBurnState::UsedUp;
        return outlook;
    }
    if let (Some(window), Some((period, per_day))) = (
        balance,
        basis.and_then(|rate| {
            rate.percent_per_day
                .map(|per_day| (rate.period_seconds, per_day))
        }),
    ) {
        outlook.basis_period_seconds = Some(period);
        let empty_ts = (per_day > 0.0)
            .then(|| now + window.remaining_percent / per_day * DAY_SECONDS);
        let runs_out = empty_ts.is_some_and(|empty_ts| {
            window
                .resets_at
                .is_none_or(|reset| empty_ts < reset - TIME_EPSILON_SECONDS)
        });
        if runs_out {
            outlook.state = UsageStatsBurnState::RunsOut;
            outlook.projected_exhaustion_ts = empty_ts;
        } else if window.resets_at.is_some() {
            outlook.state = UsageStatsBurnState::Lasts;
        }
        outlook.projected_used_at_reset = window.resets_at.map(|reset| {
            let days_left = (reset - now) / DAY_SECONDS;
            (window.used_percent + per_day * days_left).clamp(0.0, 100.0)
        });
    }
    // Idle outranks the projection: a burst that already stopped would
    // otherwise read as a false alarm.
    if idle_seconds.is_some() {
        outlook.state = UsageStatsBurnState::Idle;
        outlook.idle_seconds = idle_seconds;
    }
    outlook
}
