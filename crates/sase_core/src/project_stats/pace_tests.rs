use chrono::TimeZone;
use chrono_tz::America::New_York;

use super::aggregate::{
    check_output_invariants, rows_in_output_range, unique_by_sha,
};
use super::history::HistoryRow;
use super::pace::pace;
use super::wire::{
    ProjectStatsModelKindWire, ProjectStatsModelWire, ProjectStatsOutputWire,
    ProjectStatsPaceWire,
};

const TZ: &str = "America/New_York";

fn ny(year: i32, month: u32, day: u32, hour: u32, minute: u32) -> i64 {
    New_York
        .with_ymd_and_hms(year, month, day, hour, minute, 0)
        .unwrap()
        .timestamp()
}

fn row(id: u8, committer_ts: i64, author_ts: i64) -> HistoryRow {
    HistoryRow {
        sha: format!("{id:040x}"),
        author_ts,
        committer_ts,
        is_merge: false,
        agent_tag: None,
        model_tag: None,
    }
}

fn refs(rows: &[HistoryRow]) -> Vec<&HistoryRow> {
    rows.iter().collect()
}

fn measured(
    commits: u64,
    pace: ProjectStatsPaceWire,
) -> ProjectStatsOutputWire {
    ProjectStatsOutputWire {
        commits: Some(commits),
        agent_commits: Some(0),
        agent_share: (commits > 0).then_some(0.0),
        models: vec![ProjectStatsModelWire {
            kind: ProjectStatsModelKindWire::NoAgent,
            commits,
            ..ProjectStatsModelWire::default()
        }],
        pace: Some(pace),
        ..ProjectStatsOutputWire::default()
    }
}

#[test]
fn seven_day_range_on_older_project_has_eight_daily_buckets() {
    let start = ny(2026, 10, 9, 15, 0);
    let end = ny(2026, 10, 16, 15, 0);
    let history = vec![
        row(1, ny(2026, 9, 1, 12, 0), ny(2026, 9, 1, 12, 0)),
        row(2, ny(2026, 10, 9, 18, 0), ny(2026, 10, 9, 18, 0)),
        row(3, ny(2026, 10, 10, 12, 0), ny(2026, 10, 10, 12, 0)),
        row(4, ny(2026, 10, 12, 12, 0), ny(2026, 10, 12, 12, 0)),
        row(5, ny(2026, 10, 13, 12, 0), ny(2026, 10, 13, 12, 0)),
        row(6, ny(2026, 10, 14, 12, 0), ny(2026, 10, 14, 12, 0)),
        row(7, ny(2026, 10, 15, 12, 0), ny(2026, 10, 15, 12, 0)),
        row(8, ny(2026, 10, 16, 12, 0), ny(2026, 10, 16, 12, 0)),
    ];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, start, end);
    let block = pace(&all, &in_range, start, end, TZ);
    assert_eq!(block.window_days, 7.0);
    assert_eq!(block.daily.len(), 8);
    assert_eq!(block.first_day, "2026-10-09");
    assert_eq!(block.daily[2], 0);
    let commits = in_range.len() as u64;
    assert_eq!(block.daily.iter().sum::<u64>(), commits);
    assert!((block.commits_per_day - commits as f64 / 7.0).abs() < 1e-9);
    check_output_invariants(&measured(commits, block)).unwrap();
}

#[test]
fn first_commit_after_range_start_clamps_to_local_midnight() {
    let start = ny(2026, 10, 9, 15, 0);
    let end = ny(2026, 10, 16, 15, 0);
    let first = ny(2026, 10, 12, 10, 30);
    let history = vec![
        row(1, first, first),
        row(2, ny(2026, 10, 13, 8, 0), ny(2026, 10, 13, 8, 0)),
        row(3, ny(2026, 10, 15, 8, 0), ny(2026, 10, 15, 8, 0)),
    ];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, start, end);
    let block = pace(&all, &in_range, start, end, TZ);
    let midnight = ny(2026, 10, 12, 0, 0);
    assert_eq!(block.window_start_ts, midnight);
    assert_eq!(block.window_end_ts, end);
    let days = (end - midnight) as f64 / 86_400.0;
    assert!((block.window_days - days).abs() < 1e-9);
    let commits = in_range.len() as u64;
    assert_eq!(commits, 3);
    assert!(
        (block.commits_per_day - commits as f64 / days.max(1.0)).abs() < 1e-9
    );
    assert_eq!(block.first_day, "2026-10-12");
    check_output_invariants(&measured(commits, block)).unwrap();
}

#[test]
fn all_time_range_starts_at_first_commit_day_not_epoch() {
    let first = ny(2026, 6, 1, 14, 0);
    let end = ny(2026, 6, 8, 14, 0);
    let history = vec![
        row(1, first, first),
        row(2, ny(2026, 6, 3, 9, 0), ny(2026, 6, 3, 9, 0)),
        row(3, ny(2026, 6, 7, 9, 0), ny(2026, 6, 7, 9, 0)),
    ];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, 0, end);
    let block = pace(&all, &in_range, 0, end, TZ);
    assert_eq!(block.window_start_ts, ny(2026, 6, 1, 0, 0));
    assert_ne!(block.window_start_ts, 0);
    assert_eq!(block.first_day, "2026-06-01");
    assert_eq!(block.daily.iter().sum::<u64>(), 3);
    check_output_invariants(&measured(3, block)).unwrap();
}

#[test]
fn sub_day_window_uses_one_day_floor() {
    let start = ny(2026, 10, 14, 10, 0);
    let end = ny(2026, 10, 14, 16, 0);
    let history = vec![
        row(1, ny(2026, 10, 14, 11, 0), ny(2026, 10, 14, 11, 0)),
        row(2, ny(2026, 10, 14, 12, 0), ny(2026, 10, 14, 12, 0)),
        row(3, ny(2026, 10, 14, 15, 0), ny(2026, 10, 14, 15, 0)),
    ];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, start, end);
    let block = pace(&all, &in_range, start, end, TZ);
    assert!(block.window_days < 1.0);
    assert_eq!(block.window_days, (end - start) as f64 / 86_400.0);
    assert_eq!(block.commits_per_day, 3.0);
    assert_eq!(block.daily, vec![3]);
    check_output_invariants(&measured(3, block)).unwrap();
}

#[test]
fn history_that_begins_after_the_range_is_an_empty_window() {
    let start = ny(2026, 10, 9, 15, 0);
    let end = ny(2026, 10, 16, 15, 0);
    let later = ny(2026, 10, 20, 12, 0);
    let history = vec![row(1, later, later)];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, start, end);
    let block = pace(&all, &in_range, start, end, TZ);
    assert!(in_range.is_empty());
    assert_eq!(block.daily, Vec::<u64>::new());
    assert_eq!(block.window_days, 0.0);
    assert_eq!(block.commits_per_day, 0.0);
    assert_eq!(block.window_start_ts, end);
    assert_eq!(block.window_end_ts, end);
    check_output_invariants(&measured(0, block)).unwrap();
}

#[test]
fn empty_history_is_a_measured_zero_pace() {
    let start = ny(2026, 10, 9, 15, 0);
    let end = ny(2026, 10, 16, 15, 0);
    let history: Vec<HistoryRow> = Vec::new();
    let all = refs(&history);
    let block = pace(&all, &all, start, end, TZ);
    assert_eq!(block.daily, Vec::<u64>::new());
    assert_eq!(block.window_days, 0.0);
    assert_eq!(block.commits_per_day, 0.0);
    check_output_invariants(&measured(0, block)).unwrap();
}

#[test]
fn daily_buckets_use_committer_date_not_author_date() {
    let start = ny(2026, 10, 9, 0, 0);
    let end = ny(2026, 10, 12, 0, 0);
    let author = ny(2026, 10, 9, 23, 0);
    let committer = ny(2026, 10, 10, 1, 0);
    let history = vec![
        row(1, ny(2026, 10, 8, 12, 0), ny(2026, 10, 8, 12, 0)),
        row(2, committer, author),
    ];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, start, end);
    let block = pace(&all, &in_range, start, end, TZ);
    assert_eq!(block.first_day, "2026-10-09");
    assert_eq!(block.daily, vec![0, 1, 0]);
    check_output_invariants(&measured(1, block)).unwrap();
}

#[test]
fn shared_sha_across_repos_counts_once_in_daily() {
    let start = ny(2026, 10, 9, 15, 0);
    let end = ny(2026, 10, 16, 15, 0);
    let ts = ny(2026, 10, 12, 12, 0);
    let shared = row(7, ts, ts);
    let other = row(8, ny(2026, 10, 13, 12, 0), ny(2026, 10, 13, 12, 0));
    let duplicated = [shared.clone(), shared, other];
    let unique = unique_by_sha(duplicated.iter());
    let in_range = rows_in_output_range(&unique, start, end);
    let block = pace(&unique, &in_range, start, end, TZ);
    assert_eq!(in_range.len(), 2);
    assert_eq!(block.daily.iter().sum::<u64>(), 2);
    check_output_invariants(&measured(2, block)).unwrap();
}

#[test]
fn portfolio_anchors_to_the_earliest_first_commit() {
    let start = ny(2026, 10, 1, 0, 0);
    let end = ny(2026, 10, 20, 0, 0);
    let alpha_first = ny(2026, 10, 12, 10, 0);
    let beta_first = ny(2026, 10, 5, 10, 0);
    let history = vec![
        row(1, alpha_first, alpha_first),
        row(2, beta_first, beta_first),
        row(3, ny(2026, 10, 14, 10, 0), ny(2026, 10, 14, 10, 0)),
    ];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, start, end);
    let block = pace(&all, &in_range, start, end, TZ);
    assert_eq!(block.window_start_ts, ny(2026, 10, 5, 0, 0));
    assert_eq!(block.first_day, "2026-10-05");
    check_output_invariants(&measured(3, block)).unwrap();
}

#[test]
fn unavailable_output_must_omit_pace() {
    let output = ProjectStatsOutputWire {
        commits: None,
        pace: None,
        ..ProjectStatsOutputWire::default()
    };
    check_output_invariants(&output).unwrap();
    let invalid = ProjectStatsOutputWire {
        commits: None,
        pace: Some(ProjectStatsPaceWire::default()),
        ..ProjectStatsOutputWire::default()
    };
    assert!(check_output_invariants(&invalid).is_err());
}

#[test]
fn pre_pace_output_json_still_deserializes() {
    let output: ProjectStatsOutputWire =
        serde_json::from_value(serde_json::json!({
            "commits": 4,
            "agent_commits": 2,
            "agent_share": 0.5,
            "plans_committed": 0,
            "plans_epic": 0,
            "plans_tale": 0,
            "models": [],
            "commit_coverage": {
                "configured_repos": 1,
                "measured_repos": 1,
                "partial_repos": 0,
                "unavailable_repos": 0,
                "agent_tagged_commits": 0,
                "resolved_agent_commits": 0,
                "unknown_agent_commits": 0,
                "unknown_reasons": []
            },
            "plan_coverage": {
                "configured_repos": 0,
                "measured_repos": 0,
                "partial_repos": 0,
                "unavailable_repos": 0,
                "agent_tagged_commits": 0,
                "resolved_agent_commits": 0,
                "unknown_agent_commits": 0,
                "unknown_reasons": []
            }
        }))
        .unwrap();
    assert_eq!(output.commits, Some(4));
    assert!(output.pace.is_none());
}

#[test]
fn kathmandu_midnight_gap_resolves_to_first_valid_instant() {
    let tzname = "Asia/Kathmandu";
    // One commit at 1986-01-01T00:20:00+05:45; midnight does not exist.
    // First valid instant on that date is 00:15 (+05:45).
    let first_ts: i64 = 504902100;
    let end_ts: i64 = 505073700;
    let expected_start: i64 = 504901800;
    // Sanity: the fixture really is a gap midnight in the checked-in tz data.
    let tz: chrono_tz::Tz = tzname.parse().unwrap();
    assert!(matches!(
        tz.from_local_datetime(
            &chrono::NaiveDate::from_ymd_opt(1986, 1, 1)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        ),
        chrono::LocalResult::None
    ));
    let history = vec![row(1, first_ts, first_ts)];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, 0, end_ts);
    let block = pace(&all, &in_range, 0, end_ts, tzname);
    assert_eq!(block.window_start_ts, expected_start);
    assert_eq!(block.window_end_ts, end_ts);
    let expected_days = 171900.0 / 86_400.0;
    assert!((block.window_days - expected_days).abs() < 1e-9);
    assert!((block.commits_per_day - 1.0 / expected_days).abs() < 1e-9);
    assert_eq!(block.first_day, "1986-01-01");
    assert_eq!(block.daily, vec![1, 0]);
    assert_eq!(block.daily.iter().sum::<u64>(), 1);
    check_output_invariants(&measured(1, block)).unwrap();
}

#[test]
fn monrovia_midnight_gap_ends_at_non_minute_boundary() {
    let tzname = "Africa/Monrovia";
    // 1972-01-07 midnight does not exist; the first valid instant is
    // 00:44:30 (+00:00), timestamp 63593070.
    let tz: chrono_tz::Tz = tzname.parse().unwrap();
    assert!(matches!(
        tz.from_local_datetime(
            &chrono::NaiveDate::from_ymd_opt(1972, 1, 7)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
        ),
        chrono::LocalResult::None
    ));
    let first_ts: i64 = 63594000;
    let end_ts: i64 = 63676800;
    let expected_start: i64 = 63593070;
    let history = vec![row(1, first_ts, first_ts)];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, 0, end_ts);
    let block = pace(&all, &in_range, 0, end_ts, tzname);
    assert_eq!(block.window_start_ts, expected_start);
    assert_eq!(block.first_day, "1972-01-07");
    assert_eq!(block.daily, vec![1]);
    assert_eq!(block.daily.iter().sum::<u64>(), 1);
    // The sub-day elapsed window keeps the one-day floor for the rate.
    assert!(block.window_days < 1.0);
    assert_eq!(block.commits_per_day, 1.0);
    check_output_invariants(&measured(1, block)).unwrap();
}

#[test]
fn ambiguous_midnight_uses_the_earlier_instant() {
    let tzname = "America/Havana";
    // 2023-11-05 midnight is ambiguous (fall-back at 01:00 -> 00:00).
    let tz: chrono_tz::Tz = tzname.parse().unwrap();
    let midnight = chrono::NaiveDate::from_ymd_opt(2023, 11, 5)
        .unwrap()
        .and_hms_opt(0, 0, 0)
        .unwrap();
    let (earlier, later) = match tz.from_local_datetime(&midnight) {
        chrono::LocalResult::Ambiguous(first, second) => (
            first.timestamp().min(second.timestamp()),
            first.timestamp().max(second.timestamp()),
        ),
        other => panic!("expected ambiguous Havana midnight, got {other:?}"),
    };
    assert_eq!(earlier, 1699156800);
    assert_eq!(later, 1699160400);
    let noon: i64 = 1699203600;
    let end_ts: i64 = 1699246800;
    let history = vec![row(1, noon, noon)];
    let all = refs(&history);
    let in_range = rows_in_output_range(&all, 0, end_ts);
    let block = pace(&all, &in_range, 0, end_ts, tzname);
    assert_eq!(block.window_start_ts, earlier);
    assert_eq!(block.first_day, "2023-11-05");
    check_output_invariants(&measured(1, block)).unwrap();
}
