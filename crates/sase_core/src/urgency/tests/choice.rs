//! The saved choice of a profile.

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use fs2::FileExt;
use serde_json::{json, Value};
use tempfile::tempdir;

use super::super::*;
use super::support::{shared_block, table};

/// Noon in New York on January 15, 2027.
const NOON: f64 = 1_800_032_400.0;
const HOUR: f64 = 3600.0;

fn request(profile: &str) -> UrgencyChoiceRequestWire {
    UrgencyChoiceRequestWire {
        table: table(&shared_block()),
        profile: profile.to_string(),
        until: None,
        pinned: false,
        timezone: "America/New_York".to_string(),
        source: "test".to_string(),
        now: NOON,
    }
}

fn saved(home: &Path, now: f64) -> Option<UrgencyChoiceWire> {
    get_urgency_choice(home, now).unwrap()
}

#[test]
fn a_choice_ends_at_the_next_scheduled_change() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    let choice = set_urgency_choice(home, &request("sleeping")).unwrap();
    assert_eq!(choice.expires_at, Some(NOON + 5.0 * HOUR));
    assert!(!choice.pinned);
    assert_eq!(saved(home, NOON), Some(choice.clone()));
    assert_eq!(saved(home, NOON + 5.0 * HOUR - 0.001), Some(choice));
    assert_eq!(saved(home, NOON + 5.0 * HOUR), None);
    assert!(!urgency_choice_state_path(home).exists());
}

#[test]
fn a_time_or_a_pin_replaces_that_end() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    let mut timed = request("sleeping");
    timed.until = Some(NOON + 14.0 * HOUR);
    let choice = set_urgency_choice(home, &timed).unwrap();
    assert_eq!(choice.expires_at, timed.until);

    let mut pinned = request("inactive");
    pinned.pinned = true;
    let choice = set_urgency_choice(home, &pinned).unwrap();
    assert_eq!((choice.expires_at, choice.pinned), (None, true));
    assert_eq!(saved(home, NOON + 1_000.0 * HOUR), Some(choice));

    assert!(clear_urgency_choice(home).unwrap());
    assert!(!clear_urgency_choice(home).unwrap());
    assert_eq!(saved(home, NOON), None);
}

#[test]
fn without_a_schedule_a_choice_stays_until_it_is_changed() {
    let temp = tempdir().unwrap();
    let mut plain = request("calm");
    plain.table =
        table(&json!({"profiles": {"calm": {"description": "Calm"}}}));
    let choice = set_urgency_choice(temp.path(), &plain).unwrap();
    assert_eq!((choice.expires_at, choice.pinned), (None, false));
}

#[test]
fn impossible_choices_are_refused_and_change_nothing() {
    let temp = tempdir().unwrap();
    let home = temp.path();
    let error = |change: &dyn Fn(&mut UrgencyChoiceRequestWire)| {
        let mut bad = request("sleeping");
        change(&mut bad);
        match set_urgency_choice(home, &bad) {
            Err(UrgencyChoiceError::Validation(message)) => message,
            other => panic!("expected a validation error, got {other:?}"),
        }
    };
    let unknown = error(&|r| r.profile = "away".to_string());
    assert!(unknown.contains("active, inactive, sleeping"), "{unknown}");
    assert!(error(&|r| r.table = UrgencyTableWire::default())
        .contains("urgency.profiles"));
    for until in [NOON, NOON - 1.0, f64::NAN, f64::INFINITY] {
        error(&|r| r.until = Some(until));
    }
    error(&|r| {
        r.until = Some(NOON + 1.0);
        r.pinned = true;
    });
    error(&|r| r.timezone = "Mars/Base".to_string());
    error(&|r| r.source = " ".to_string());
    for now in [0.0, -1.0, f64::NAN] {
        error(&|r| r.now = now);
        assert!(get_urgency_choice(home, now).is_err());
    }
    assert_eq!(saved(home, NOON), None);
}

#[test]
fn malformed_state_cleans_itself_up() {
    let temp = tempdir().unwrap();
    let path = urgency_choice_state_path(temp.path());
    let good = json!({
        "version": 1, "profile": "sleeping", "created_at": 1.0,
        "expires_at": null, "pinned": true, "source": "test"
    });
    fs::write(&path, good.to_string()).unwrap();
    assert!(saved(temp.path(), NOON).is_some());
    let broken = |key: &str, value: Value| {
        let mut record = good.clone();
        record[key] = value;
        record.to_string()
    };
    for body in [
        "not json".to_string(),
        broken("version", json!(99)),
        broken("profile", json!("")),
        broken("created_at", json!(0)),
        broken("source", json!(" ")),
        broken("later_field", json!(1)),
        // A pinned choice has no end.
        broken("expires_at", json!(NOON + 1.0)),
    ] {
        fs::write(&path, &body).unwrap();
        assert_eq!(saved(temp.path(), NOON), None, "{body}");
        assert!(!path.exists(), "{body}");
    }
}

#[test]
fn the_wait_for_the_lock_is_bounded() {
    let temp = tempdir().unwrap();
    let holder =
        fs::File::create(temp.path().join("urgency_profile_choice.lock"))
            .unwrap();
    FileExt::lock_exclusive(&holder).unwrap();
    let started = Instant::now();
    let result = get_urgency_choice(temp.path(), NOON);
    assert!(matches!(result, Err(UrgencyChoiceError::LockTimeout)));
    assert!(started.elapsed() < Duration::from_secs(2));
}
