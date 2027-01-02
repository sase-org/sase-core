//! The reader of the `urgency` block, and the limits that it gives.

use serde_json::{json, Value};

use super::super::*;
use super::support::{apollo_block, shared_block, state, table};

fn limits(block: &Value, profile: &str, machine: f64, weight: f64) -> Vec<f64> {
    urgency_limits(&UrgencyLimitsRequestWire {
        urgency: state(block, profile),
        effective_limit: machine,
        weight,
    })
    .iter()
    .map(|level| level.limit)
    .collect()
}

/// Blocks release: the rollout's configuration gives the numbers in the plan.
#[test]
fn the_rollout_config_gives_every_planned_limit() {
    let (athena, apollo) = (shared_block(), apollo_block());
    for (block, machine, profile, expected) in [
        (
            &athena,
            32.0,
            "active",
            [48.0, 32.0, 28.0, 24.0, 20.0, 16.0],
        ),
        (
            &athena,
            32.0,
            "inactive",
            [48.0, 32.0, 32.0, 28.0, 24.0, 20.0],
        ),
        (
            &athena,
            32.0,
            "sleeping",
            [48.0, 32.0, 32.0, 32.0, 28.0, 24.0],
        ),
        (&apollo, 20.0, "active", [30.0, 20.0, 20.0, 16.0, 12.0, 8.0]),
        (
            &apollo,
            20.0,
            "inactive",
            [30.0, 20.0, 20.0, 20.0, 16.0, 12.0],
        ),
        (
            &apollo,
            20.0,
            "sleeping",
            [30.0, 20.0, 20.0, 20.0, 20.0, 16.0],
        ),
        // athena turned down. The last two stop at the worker's own weight.
        (&athena, 16.0, "active", [24.0, 16.0, 12.0, 8.0, 4.0, 4.0]),
        // hypnos runs one worker at a time.
        (&athena, 4.0, "active", [6.0, 4.0, 4.0, 4.0, 4.0, 4.0]),
    ] {
        assert_eq!(
            limits(block, profile, machine, 4.0),
            expected,
            "{profile} on {machine}"
        );
    }
}

#[test]
fn a_kept_free_level_never_passes_the_machine_even_for_a_heavier_agent() {
    assert_eq!(
        limits(&shared_block(), "active", 2.0, 4.0),
        [4.0, 2.0, 2.0, 2.0, 2.0, 2.0]
    );
}

#[test]
fn no_block_and_a_null_block_mean_no_levels() {
    assert_eq!(
        read_urgency_config(&Value::Null),
        UrgencyConfigWire::default()
    );
    assert_eq!(table(&json!({})), UrgencyTableWire::default());
}

#[test]
fn a_table_keeps_levels_in_order_and_profiles_as_written() {
    let mut block = shared_block();
    block["levels"]["u10"] = json!({"description": "Some day.", "capacity": 4});
    let table = table(&block);
    let numbers: Vec<u32> = table.levels.iter().map(|l| l.level).collect();
    assert_eq!(numbers, [0, 1, 2, 3, 4, 5, 10]);
    assert_eq!(table.level(0).unwrap().queue_capacity_multiplier, Some(1.5));
    assert_eq!(table.level(10).unwrap().queue_capacity, Some(4));
    assert_eq!(table.level(10).unwrap().priority, None);
    let names: Vec<&str> =
        table.profiles.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, ["active", "inactive", "sleeping"]);
    let json = serde_json::to_value(&table).unwrap();
    assert_eq!(
        serde_json::from_value::<UrgencyTableWire>(json).unwrap(),
        table
    );
}

#[test]
fn every_problem_is_reported_at_its_own_path_and_no_table_is_returned() {
    let mut block = shared_block();
    block["default_level"] = json!(7);
    block["job_level"] = json!("5");
    block["default_profile"] = json!("away");
    block["extra"] = json!(1);
    block["levels"]["2"] = json!({"description": "Bare", "keep_free": 1});
    block["levels"]["u02"] = json!({"description": "Padded", "keep_free": 1});
    block["levels"]["u1"] = json!({"keep_free": 0});
    block["levels"]["u2"] =
        json!({"description": " ", "keep_free": 4, "capacity": 4});
    block["levels"]["u3"] = json!({"description": "No limit"});
    block["levels"]["u4"] = json!({
        "description": "Bad values",
        "keep_free": -1,
        "priority": 4_000_000_000u32,
        "applies_to": "planners",
        "weight": 2
    });
    block["levels"]["u5"] = json!({"description": "Zero", "capacity": "0x"});
    block["profiles"]["inactive"]["hours"] = json!("17:00-01:00");
    block["profiles"]["late"] =
        json!({"description": "Late", "hours": "25:00-26:00"});
    block["profiles"]["never"] =
        json!({"description": "Never", "hours": "09:00-09:00", "free_up": 1.5});
    block["profiles"]["odd"] = json!(3);

    let config = read_urgency_config(&block);
    assert_eq!(config.table, None);
    let paths: Vec<&str> =
        config.problems.iter().map(|p| p.path.as_str()).collect();
    for path in [
        "urgency.default_level",
        "urgency.job_level",
        "urgency.default_profile",
        "urgency.extra",
        "urgency.levels.2",
        "urgency.levels.u02",
        "urgency.levels.u1.description",
        "urgency.levels.u2.description",
        "urgency.levels.u2",
        "urgency.levels.u3",
        "urgency.levels.u4.keep_free",
        "urgency.levels.u4.priority",
        "urgency.levels.u4.applies_to",
        "urgency.levels.u4.weight",
        "urgency.levels.u5.capacity",
        "urgency.profiles.sleeping.hours",
        "urgency.profiles.late.hours",
        "urgency.profiles.never.hours",
        "urgency.profiles.never.free_up",
        "urgency.profiles.odd",
    ] {
        assert!(paths.contains(&path), "{path} is missing from {paths:#?}");
    }
    assert_eq!(paths.len(), 20, "{paths:#?}");
    assert!(config
        .problems
        .iter()
        .any(|p| p.message.contains("overlap those of inactive")));
}

#[test]
fn hours_overlap_only_when_they_share_a_minute() {
    for (first, second, overlap) in [
        ("17:00-00:00", "00:00-06:00", false),
        ("22:00-06:00", "06:00-22:00", false),
        ("22:00-06:00", "05:59-07:00", true),
        ("22:00-06:00", "23:00-01:00", true),
        ("09:00-17:00", "08:00-18:00", true),
        ("09:00-10:00", "09:00-10:00", true),
    ] {
        let config = read_urgency_config(&json!({
            "profiles": {
                "a": {"description": "A", "hours": first},
                "b": {"description": "B", "hours": second}
            }
        }));
        assert_eq!(!config.problems.is_empty(), overlap, "{first} {second}");
    }
}

#[test]
fn a_level_value_is_one_whole_number() {
    use UrgencyLevelError::{Conflict, Invalid};
    assert_eq!(merge_urgency_level(None, "2"), Ok(2));
    assert_eq!(merge_urgency_level(Some(2), " 2 "), Ok(2));
    assert_eq!(
        merge_urgency_level(Some(2), "4"),
        Err(Conflict {
            first: 2,
            second: 4
        })
    );
    for raw in ["", "u2", "+2", "-1", "2.0", "99999999999"] {
        assert_eq!(merge_urgency_level(None, raw), Err(Invalid), "{raw}");
    }
}
