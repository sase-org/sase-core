//! Readings the provider took back.
//!
//! A collector sometimes records a few readings of a freshly reset allowance
//! and then returns to the level and reset time it reported before. A real
//! reset never gives its new reset time back, so those readings are neither a
//! reset nor burn.
//!
//! The writer and the live snapshot keep them on purpose: the newest reading
//! cannot be judged until the next one arrives. History drops them when it is
//! read, which also corrects what is already stored, and compaction drops them
//! before the readings that expose them are gone.

use super::burn::cycle_burn;
use super::reduce::{
    detect_reset, is_spike, SampleRow, RESET_TOLERANCE_SECONDS,
};
use super::schema::HOUR_SECONDS;
use super::wire::UsageStatsCycleWire;
use super::writer::HistoryEventKind;

/// How soon the earlier reset time must return for a run to be retracted.
pub(super) const RETRACTION_SECONDS: f64 = HOUR_SECONDS;

/// A run of retracted readings, named by the readings around it.
#[derive(Debug, Clone)]
pub(super) struct Retraction {
    /// The last reading before the run.
    pub previous: SampleRow,
    /// The first reading after it, back at the previous reset time.
    pub returned: SampleRow,
}

impl Retraction {
    /// Whether the writer recorded this event only because of the run.
    pub(super) fn explains_event(
        &self,
        series_id: i64,
        ts: f64,
        kind: &str,
    ) -> bool {
        if series_id != self.previous.series_id
            || ts <= self.previous.observed_at
            || ts > self.returned.observed_at
        {
            return false;
        }
        ts < self.returned.observed_at
            || !records_event(&self.previous, &self.returned, kind)
    }
}

/// Whether two neighbouring readings give the writer cause for this event.
fn records_event(prev: &SampleRow, curr: &SampleRow, kind: &str) -> bool {
    let is = |event: HistoryEventKind| kind == event.as_str();
    if is(HistoryEventKind::SpikeAnomaly) {
        is_spike(prev, curr)
    } else if is(HistoryEventKind::Exhausted) {
        prev.used_percent < 100.0 && curr.used_percent >= 100.0
    } else if is(HistoryEventKind::ResetScheduled)
        || is(HistoryEventKind::ResetEarly)
    {
        detect_reset(prev, curr).is_some()
    } else {
        true
    }
}

/// Count the readings right after `previous` that the provider took back.
///
/// `later` holds the readings after `previous`, oldest first.
fn retracted_run_len<'a>(
    previous: &SampleRow,
    later: impl IntoIterator<Item = &'a SampleRow>,
) -> usize {
    let Some(reset) = previous.resets_at else {
        return 0;
    };
    let mut run_began = None;
    for (len, reading) in later.into_iter().enumerate() {
        let began = *run_began.get_or_insert(reading.observed_at);
        let Some(shift) = reading.resets_at.map(|ts| ts - reset) else {
            return 0;
        };
        if reading.observed_at >= reset
            || reading.observed_at - began > RETRACTION_SECONDS
        {
            return 0;
        }
        let looks_reset = shift > RESET_TOLERANCE_SECONDS
            && reading.used_percent < previous.used_percent;
        if !looks_reset {
            let returned = shift.abs() <= RESET_TOLERANCE_SECONDS;
            return if returned { len } else { 0 };
        }
    }
    0
}

/// Readings of one series that stand, collected from the newest backwards.
///
/// Going backwards lets a caller stop as soon as it has read far enough.
#[derive(Debug, Default)]
pub(super) struct StandingReadings {
    newest_first: Vec<SampleRow>,
    retractions: Vec<Retraction>,
}

impl StandingReadings {
    /// Add the next older reading and drop any run it exposes.
    pub(super) fn push_older(&mut self, older: SampleRow) {
        let run = retracted_run_len(&older, self.newest_first.iter().rev());
        if run > 0 {
            self.newest_first.truncate(self.newest_first.len() - run);
            if let Some(returned) = self.newest_first.last() {
                self.retractions.push(Retraction {
                    previous: older.clone(),
                    returned: returned.clone(),
                });
            }
        }
        self.newest_first.push(older);
    }

    pub(super) fn newest_first(&self) -> &[SampleRow] {
        &self.newest_first
    }

    /// The readings that stand, oldest first, and the runs that do not.
    pub(super) fn into_oldest_first(self) -> (Vec<SampleRow>, Vec<Retraction>) {
        let mut standing = self.newest_first;
        standing.reverse();
        (standing, self.retractions)
    }
}

/// Remove retracted readings from one series' samples in time order.
pub(super) fn drop_retracted(
    samples: Vec<SampleRow>,
) -> (Vec<SampleRow>, Vec<Retraction>) {
    let mut readings = StandingReadings::default();
    for sample in samples.into_iter().rev() {
        readings.push_older(sample);
    }
    readings.into_oldest_first()
}

/// Rejoin stored cycles that the writer split at a retracted reading.
///
/// Both lists belong to one series and run oldest first. `standing` need not
/// reach back over every cycle: a cycle that begins on a standing reading is
/// real, and for any other the stored reset times decide.
pub(super) fn rejoin_split_cycles(
    cycles: Vec<UsageStatsCycleWire>,
    standing: &[SampleRow],
) -> Vec<UsageStatsCycleWire> {
    let mut joined: Vec<UsageStatsCycleWire> = Vec::with_capacity(cycles.len());
    for later in cycles {
        let begins_on_standing = standing
            .binary_search_by(|sample| {
                sample.observed_at.total_cmp(&later.first_observed_ts)
            })
            .is_ok();
        let origin = if begins_on_standing {
            None
        } else {
            // A run whose reset time kept moving left cycles of its own.
            joined
                .iter()
                .enumerate()
                .rev()
                .take_while(|(_, earlier)| {
                    earlier.actual_reset_ts.is_some_and(|split_ts| {
                        later.first_observed_ts - split_ts <= RETRACTION_SECONDS
                    })
                })
                .find(|(_, earlier)| is_split(earlier, &later))
                .map(|(idx, _)| idx)
        };
        match origin {
            Some(idx) => {
                joined.truncate(idx + 1);
                rejoin(&mut joined[idx], later, standing);
            }
            None => joined.push(later),
        }
    }
    joined
}

/// Whether two stored cycles are halves of one that never reset in between.
fn is_split(
    earlier: &UsageStatsCycleWire,
    later: &UsageStatsCycleWire,
) -> bool {
    let (Some(reset), Some(later_reset)) =
        (earlier.expected_reset_ts, later.expected_reset_ts)
    else {
        return false;
    };
    earlier.reset_kind == "scheduled"
        && (later_reset - reset).abs() <= RESET_TOLERANCE_SECONDS
        && later.first_observed_ts < reset
        && later.start_used_percent < earlier.end_used_percent
}

fn rejoin(
    earlier: &mut UsageStatsCycleWire,
    later: UsageStatsCycleWire,
    standing: &[SampleRow],
) {
    let from =
        standing.partition_point(|s| s.observed_at < earlier.last_observed_ts);
    let to =
        standing.partition_point(|s| s.observed_at <= later.last_observed_ts);
    let tail = standing.get(from..to).unwrap_or_default();
    if tail
        .first()
        .is_some_and(|s| s.observed_at == earlier.last_observed_ts)
    {
        earlier.sample_count += tail.len() as u64 - 1;
        earlier.max_jump_pp = tail
            .windows(2)
            .map(|pair| pair[1].used_percent - pair[0].used_percent)
            .fold(earlier.max_jump_pp, f64::max);
    } else {
        // Without the samples, only the reading at the split is known to be
        // false, and the later half's largest jump may be the return itself.
        earlier.sample_count += later.sample_count.saturating_sub(1);
    }
    earlier.peak_used_percent =
        earlier.peak_used_percent.max(later.peak_used_percent);
    earlier.burned_pp =
        cycle_burn(earlier.start_used_percent, earlier.peak_used_percent);
    earlier.first_exhausted_ts =
        earlier.first_exhausted_ts.or(later.first_exhausted_ts);
    earlier.expected_reset_ts = later.expected_reset_ts;
    earlier.actual_reset_ts = later.actual_reset_ts;
    earlier.last_observed_ts = later.last_observed_ts;
    earlier.end_used_percent = later.end_used_percent;
    earlier.reset_kind = later.reset_kind;
}
