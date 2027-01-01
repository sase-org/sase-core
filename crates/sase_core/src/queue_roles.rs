//! Queue settings that a prompt gives to one role, as in `%q(20, role=worker)`.
//!
//! A launch keeps one set of fields per role, under `queue_roles` in
//! `agent_meta.json`. Each later turn of the session starts with the sets of the
//! turn before it. [`crate::runner_capacity::resolve_turn_queue_weight`] uses
//! the set of the turn's own role.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::queue_directive::{
    authored_queue_weight_is_valid, format_queue_directive,
    queue_capacity_multiplier_is_valid, QueueFieldsWire,
};
use crate::runner_capacity::merge_agent_role;

/// The queue fields that each role was given, by role name.
pub type QueueRolesWire = BTreeMap<String, QueueFieldsWire>;

/// Read saved sets and leave out everything that no launch could have written.
///
/// A record can come from another version or be damaged. One bad value must not
/// stop a turn, so it reads as omitted.
pub fn queue_roles_from_value(value: &Value) -> QueueRolesWire {
    let Value::Object(roles) = value else {
        return QueueRolesWire::new();
    };
    roles
        .iter()
        .filter(|(role, _)| {
            merge_agent_role(None, role).is_ok_and(|name| name == **role)
        })
        .filter_map(|(role, fields)| {
            let number = |key: &str| fields.get(key).and_then(Value::as_u64);
            let queue_capacity = number("queue_capacity")
                .and_then(|units| u32::try_from(units).ok())
                .filter(|units| *units > 0);
            let fields = QueueFieldsWire {
                queue_capacity,
                queue_capacity_multiplier: fields
                    .get("queue_capacity_multiplier")
                    .and_then(Value::as_f64)
                    .filter(|share| {
                        queue_capacity.is_none()
                            && queue_capacity_multiplier_is_valid(*share)
                    }),
                priority: number("priority")
                    .and_then(|priority| i32::try_from(priority).ok()),
                weight: fields
                    .get("weight")
                    .and_then(Value::as_f64)
                    .filter(|weight| authored_queue_weight_is_valid(*weight)),
            };
            (fields != QueueFieldsWire::default())
                .then(|| (role.clone(), fields))
        })
        .collect()
}

/// Lay a turn's `own` sets over the `inherited` ones, value by value.
///
/// Units and a share of the machine are two spellings of one value, so either
/// replaces the other.
pub fn merge_queue_roles(
    inherited: &QueueRolesWire,
    own: &QueueRolesWire,
) -> QueueRolesWire {
    let mut merged = inherited.clone();
    for (role, fields) in own {
        let target = merged.entry(role.clone()).or_default();
        if fields.has_capacity() {
            target.queue_capacity = fields.queue_capacity;
            target.queue_capacity_multiplier = fields.queue_capacity_multiplier;
        }
        target.priority = fields.priority.or(target.priority);
        target.weight = fields.weight.or(target.weight);
    }
    merged
}

/// Canonical role line: `%queue(capacity=N, priority=P, weight=W, role=NAME)`,
/// omitting absent fields. Returns `None` when every field is omitted.
pub fn format_queue_role_directive(
    role: &str,
    fields: &QueueFieldsWire,
) -> Option<String> {
    let plain = format_queue_directive(fields)?;
    Some(format!("{}, role={role})", plain.strip_suffix(')')?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn read(value: Value) -> QueueRolesWire {
        queue_roles_from_value(&value)
    }

    #[test]
    fn saved_sets_drop_what_no_launch_could_write() {
        assert!(read(json!(null)).is_empty());
        assert!(read(json!(["worker"])).is_empty());
        let roles = read(json!({
            "worker": {
                "queue_capacity_multiplier": 0.5,
                "priority": 20,
                "weight": 0,
                "later_field": true
            },
            "both": {"queue_capacity": 3, "queue_capacity_multiplier": 0.5},
            "partial": {"queue_capacity": 0, "priority": -1, "weight": 2},
            "empty": {"queue_capacity": "3", "weight": -1},
            "odd": 4,
            "Not A Role": {"queue_capacity": 3}
        }));
        assert_eq!(
            serde_json::to_value(&roles).unwrap(),
            json!({
                "worker": {
                    "queue_capacity_multiplier": 0.5,
                    "priority": 20,
                    "weight": 0.0
                },
                "both": {"queue_capacity": 3},
                "partial": {"weight": 2.0}
            })
        );
    }

    #[test]
    fn own_sets_win_value_by_value() {
        let merged = merge_queue_roles(
            &read(json!({
                "worker": {"queue_capacity": 6, "priority": 20},
                "planner": {"weight": 2.0}
            })),
            &read(json!({
                "worker": {"queue_capacity_multiplier": 1.5, "weight": 3.0},
                "default": {"priority": 5}
            })),
        );
        assert_eq!(
            serde_json::to_value(&merged).unwrap(),
            json!({
                "worker": {
                    "queue_capacity_multiplier": 1.5,
                    "priority": 20,
                    "weight": 3.0
                },
                "planner": {"weight": 2.0},
                "default": {"priority": 5}
            })
        );
    }

    #[test]
    fn a_role_line_formats_with_the_role_last() {
        let roles = read(json!({
            "worker": {"queue_capacity_multiplier": 0.5, "priority": 20}
        }));
        assert_eq!(
            format_queue_role_directive("worker", &roles["worker"]).as_deref(),
            Some("%queue(capacity=0.5x, priority=20, role=worker)")
        );
        assert_eq!(
            format_queue_role_directive("worker", &QueueFieldsWire::default()),
            None
        );
    }
}
