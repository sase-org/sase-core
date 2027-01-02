//! Which profile applies when, also on the days the clocks change.

use chrono::{DateTime, TimeZone};
use serde_json::json;

use super::super::*;
use super::support::{shared_block, table};

const ZONE: &str = "America/New_York";

fn at(text: &str) -> f64 {
    DateTime::parse_from_rfc3339(text).unwrap().timestamp() as f64
}

fn pick(
    table: &UrgencyTableWire,
    choice: Option<UrgencyChoiceWire>,
    now: f64,
) -> UrgencyMomentWire {
    pick_urgency_profile(&UrgencyMomentRequestWire {
        table: table.clone(),
        choice,
        timezone: ZONE.to_string(),
        now,
    })
    .unwrap()
}

fn choice(profile: &str, expires_at: Option<f64>) -> UrgencyChoiceWire {
    UrgencyChoiceWire {
        version: URGENCY_CHOICE_WIRE_SCHEMA_VERSION,
        profile: profile.to_string(),
        created_at: 1.0,
        expires_at,
        pinned: expires_at.is_none(),
        source: "test".to_string(),
    }
}

/// Blocks release: each change happens exactly on time, on an ordinary day and
/// on both days the clocks change.
#[test]
fn the_profile_changes_on_time_every_day() {
    let table = table(&shared_block());
    let zone: chrono_tz::Tz = ZONE.parse().unwrap();
    // The clocks go forward on March 14 and back on November 7, at 2 AM.
    for (year, month, day) in
        [(2027, 1, 15), (2027, 3, 14), (2027, 11, 7), (2027, 12, 31)]
    {
        let local = |hour: u32| {
            zone.with_ymd_and_hms(year, month, day, hour, 0, 0)
                .single()
                .unwrap()
                .timestamp() as f64
        };
        let midnight_before = local(0);
        let next_midnight = zone
            .from_local_datetime(
                &chrono::NaiveDate::from_ymd_opt(year, month, day)
                    .unwrap()
                    .succ_opt()
                    .unwrap()
                    .and_hms_opt(0, 0, 0)
                    .unwrap(),
            )
            .single()
            .unwrap()
            .timestamp() as f64;
        for (moment, before, after, next) in [
            (midnight_before, "inactive", "sleeping", local(6)),
            (local(6), "sleeping", "active", local(17)),
            (local(17), "active", "inactive", next_midnight),
        ] {
            let label = format!("{year}-{month}-{day} {before} to {after}");
            let earlier = pick(&table, None, moment - 1.0);
            assert_eq!(earlier.profile.as_deref(), Some(before), "{label}");
            assert_eq!(earlier.ends_at, Some(moment), "{label}");
            assert_eq!(
                pick(&table, None, moment - 0.001).profile.as_deref(),
                Some(before),
                "{label}"
            );
            for now in [moment, moment + 1.0] {
                let later = pick(&table, None, now);
                assert_eq!(later.profile.as_deref(), Some(after), "{label}");
                assert_eq!(later.ends_at, Some(next), "{label}");
                assert_eq!(
                    later.source,
                    Some(if after == "active" {
                        UrgencyProfileSourceWire::Default
                    } else {
                        UrgencyProfileSourceWire::Schedule
                    })
                );
            }
        }
    }
}

#[test]
fn hours_that_a_clock_change_skips_or_repeats_follow_the_wall_clock() {
    let night = |hours: &str| {
        table(&json!({
            "default_profile": "day",
            "profiles": {
                "day": {"description": "Day"},
                "night": {"description": "Night", "hours": hours}
            }
        }))
    };
    // 2:30 does not exist on March 14. The clock jumps from 2:00 to 3:00.
    let skipped = night("02:30-06:00");
    let before = pick(&skipped, None, at("2027-03-14T01:59:59-05:00"));
    assert_eq!(before.profile.as_deref(), Some("day"));
    assert_eq!(before.ends_at, Some(at("2027-03-14T03:00:00-04:00")));
    assert_eq!(
        pick(&skipped, None, at("2027-03-14T03:00:00-04:00")).ends_at,
        Some(at("2027-03-14T06:00:00-04:00"))
    );

    // 1:30 comes twice on November 7.
    let repeated = night("00:00-01:30");
    for (now, profile, ends_at) in [
        ("01:29:00-04:00", "night", "01:30:00-04:00"),
        ("01:30:00-04:00", "day", "01:00:00-05:00"),
        ("01:00:00-05:00", "night", "01:30:00-05:00"),
    ] {
        let moment = pick(&repeated, None, at(&format!("2027-11-07T{now}")));
        assert_eq!(moment.profile.as_deref(), Some(profile), "{now}");
        assert_eq!(
            moment.ends_at,
            Some(at(&format!("2027-11-07T{ends_at}"))),
            "{now}"
        );
    }
}

#[test]
fn a_choice_wins_until_it_ends() {
    let table = table(&shared_block());
    let now = at("2027-01-15T12:00:00-05:00");
    let end = now + 60.0;
    let chosen = pick(&table, Some(choice("sleeping", Some(end))), now);
    assert_eq!(chosen.profile.as_deref(), Some("sleeping"));
    assert_eq!(chosen.source, Some(UrgencyProfileSourceWire::Choice));
    assert_eq!((chosen.ends_at, chosen.pinned), (Some(end), false));
    assert_eq!(chosen.scheduled_profile.as_deref(), Some("active"));
    assert_eq!(
        chosen.next_scheduled_change,
        Some(at("2027-01-15T17:00:00-05:00"))
    );

    let over = pick(&table, Some(choice("sleeping", Some(end))), end);
    assert_eq!(over.profile.as_deref(), Some("active"));
    assert_eq!(over.warnings, [""; 0]);

    let pinned = pick(&table, Some(choice("active", None)), now);
    assert_eq!(pinned.source, Some(UrgencyProfileSourceWire::Choice));
    assert_eq!((pinned.ends_at, pinned.pinned), (None, true));
}

#[test]
fn a_choice_of_a_removed_profile_is_ignored_with_a_warning() {
    let table = table(&shared_block());
    let now = at("2027-01-15T18:00:00-05:00");
    let moment = pick(&table, Some(choice("away", None)), now);
    assert_eq!(moment.profile.as_deref(), Some("inactive"));
    assert!(!moment.pinned);
    assert!(moment.warnings[0].contains("away"), "{:?}", moment.warnings);
}

#[test]
fn without_hours_the_default_never_ends_and_without_a_default_none_applies() {
    let plain = json!({"profiles": {"calm": {"description": "Calm"}}});
    let now = at("2027-01-15T18:00:00-05:00");
    let none = pick(&table(&plain), None, now);
    assert_eq!(
        (none.profile, none.source, none.ends_at),
        (None, None, None)
    );
    let mut with_default = plain;
    with_default["default_profile"] = json!("calm");
    let calm = pick(&table(&with_default), None, now);
    assert_eq!(calm.profile.as_deref(), Some("calm"));
    assert_eq!(calm.ends_at, None);
}

#[test]
fn a_bad_clock_or_time_zone_is_an_error() {
    let request = |timezone: &str, now| UrgencyMomentRequestWire {
        table: table(&shared_block()),
        choice: None,
        timezone: timezone.to_string(),
        now,
    };
    assert_eq!(
        pick_urgency_profile(&request("Mars/Base", 1.0)),
        Err(UrgencyScheduleError::InvalidTimezone("Mars/Base".into()))
    );
    for now in [0.0, -1.0, f64::NAN, f64::INFINITY] {
        assert_eq!(
            pick_urgency_profile(&request(ZONE, now)),
            Err(UrgencyScheduleError::InvalidNow)
        );
    }
}
