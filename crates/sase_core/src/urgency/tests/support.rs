//! The configuration that the first rollout ships, per machine.

use serde_json::{json, Value};

use super::super::*;

pub(crate) fn shared_block() -> Value {
    json!({
        "default_level": 3,
        "job_level": 5,
        "default_profile": "active",
        "levels": {
            "u0": {
                "description": "Drop everything. The planner goes first too.",
                "capacity": "1.5x",
                "priority": 1,
                "applies_to": "everyone"
            },
            "u1": {
                "description": "Needed today. May fill the machine.",
                "keep_free": 0,
                "priority": 5
            },
            "u2": {
                "description": "Next up, ahead of normal work.",
                "keep_free": 4,
                "priority": 8
            },
            "u3": {
                "description": "Normal work.",
                "keep_free": 8,
                "priority": 10
            },
            "u4": {
                "description": "When there is room.",
                "keep_free": 12,
                "priority": 20
            },
            "u5": {
                "description": "Background upkeep.",
                "keep_free": 16,
                "priority": 30
            }
        },
        "profiles": {
            "active": {
                "description": "At my desk. Keep room for new planners.",
                "icon": "●"
            },
            "inactive": {
                "description": "Around, but launching less.",
                "icon": "◐",
                "hours": "17:00-00:00",
                "free_up": 4
            },
            "sleeping": {
                "description": "Asleep. Let work fill the machine.",
                "icon": "☾",
                "hours": "00:00-06:00",
                "free_up": 8
            }
        }
    })
}

pub(crate) fn apollo_block() -> Value {
    let mut block = shared_block();
    for (level, keep_free) in [("u2", 0), ("u3", 4), ("u4", 8), ("u5", 12)] {
        block["levels"][level]["keep_free"] = json!(keep_free);
    }
    block
}

pub(crate) fn table(block: &Value) -> UrgencyTableWire {
    let config = read_urgency_config(block);
    assert_eq!(config.problems, [], "{block}");
    config.table.expect("a block without problems has a table")
}

pub(crate) fn state(block: &Value, profile: &str) -> UrgencyStateWire {
    UrgencyStateWire {
        table: table(block),
        profile: Some(profile.to_string()),
    }
}
