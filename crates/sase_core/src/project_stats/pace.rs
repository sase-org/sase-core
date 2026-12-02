//! Commit-pace block for every measured Output.

use chrono::{LocalResult, NaiveDate, TimeZone};
use chrono_tz::Tz;

use super::history::HistoryRow;
use super::wire::ProjectStatsPaceWire;

const SECONDS_PER_DAY: f64 = 86_400.0;

/// Effective window, rate, and local-date daily counts for one subject.
///
/// `history` is the subject's unique rows (first commit is the minimum
/// committer timestamp). `in_range` is the Output-counted subset.
pub(crate) fn pace(
    history: &[&HistoryRow],
    in_range: &[&HistoryRow],
    start_ts: i64,
    end_ts: i64,
    timezone: &str,
) -> ProjectStatsPaceWire {
    let tz: Tz = timezone.parse().unwrap_or(chrono_tz::UTC);
    let Some(first_ts) = history.iter().map(|row| row.committer_ts).min()
    else {
        return empty_pace(end_ts);
    };
    if first_ts >= end_ts {
        return empty_pace(end_ts);
    }
    let first_midnight = local_date(first_ts, tz)
        .and_then(|date| start_of_local_day(date, tz))
        .unwrap_or(first_ts);
    let window_start_ts = start_ts.max(first_midnight).min(end_ts);
    let window_end_ts = end_ts;
    if window_start_ts >= window_end_ts {
        return empty_pace(end_ts);
    }
    let window_days =
        (window_end_ts - window_start_ts) as f64 / SECONDS_PER_DAY;
    let commits = in_range.len() as u64;
    let commits_per_day = commits as f64 / window_days.max(1.0);
    let Some(start_date) = local_date(window_start_ts, tz) else {
        return empty_pace(end_ts);
    };
    let end_date =
        local_date(window_end_ts.saturating_sub(1), tz).unwrap_or(start_date);
    if end_date < start_date {
        return empty_pace(end_ts);
    }
    let day_count = (end_date - start_date).num_days() + 1;
    let mut daily = vec![0_u64; day_count as usize];
    for row in in_range {
        let Some(date) = local_date(row.committer_ts, tz) else {
            continue;
        };
        let offset = (date - start_date).num_days();
        if let Some(slot) = usize::try_from(offset)
            .ok()
            .and_then(|index| daily.get_mut(index))
        {
            *slot += 1;
        }
    }
    ProjectStatsPaceWire {
        window_start_ts,
        window_end_ts,
        window_days,
        commits_per_day,
        first_day: start_date.to_string(),
        daily,
    }
}

fn empty_pace(end_ts: i64) -> ProjectStatsPaceWire {
    ProjectStatsPaceWire {
        window_start_ts: end_ts,
        window_end_ts: end_ts,
        window_days: 0.0,
        commits_per_day: 0.0,
        first_day: String::new(),
        daily: Vec::new(),
    }
}

fn local_date(ts: i64, tz: Tz) -> Option<NaiveDate> {
    let converted = tz.timestamp_opt(ts, 0);
    converted
        .single()
        .or_else(|| converted.latest())
        .map(|datetime| datetime.date_naive())
}

fn start_of_local_day(date: NaiveDate, tz: Tz) -> Option<i64> {
    let midnight = date.and_hms_opt(0, 0, 0)?;
    match tz.from_local_datetime(&midnight) {
        LocalResult::Single(datetime) => Some(datetime.timestamp()),
        LocalResult::Ambiguous(earliest, latest) => {
            Some(earliest.timestamp().min(latest.timestamp()))
        }
        LocalResult::None => {
            // Midnight falls in a DST gap: resolve the earliest valid local
            // instant on this date with one-second precision. The bound is one
            // full day, so transitions at non-hour and non-minute boundaries
            // (for example Asia/Kathmandu 00:15 or Africa/Monrovia 00:44:30)
            // resolve exactly instead of rounding up to the next whole hour.
            for offset_secs in 1..86400 {
                let candidate =
                    midnight + chrono::Duration::seconds(offset_secs);
                if candidate.date() != date {
                    break;
                }
                match tz.from_local_datetime(&candidate) {
                    LocalResult::Single(datetime) => {
                        return Some(datetime.timestamp());
                    }
                    LocalResult::Ambiguous(earliest, latest) => {
                        return Some(
                            earliest.timestamp().min(latest.timestamp()),
                        );
                    }
                    LocalResult::None => {}
                }
            }
            None
        }
    }
}
