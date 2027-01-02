//! Put the numbers of every waiting agent's urgency level on its record.
//!
//! Each waiter saved its limit at its own last check, which can be 20 seconds
//! ago. Working all of them out from the request's one table, before anything
//! is judged, keeps a change from letting the wrong agent start first.

use crate::urgency::{level_capacity, UrgencyStateWire};

use super::wire::{
    diagnostic, RunnerCapacityDiagnosticWire, RunnerCapacityRecordWire,
};

/// Replace what a record saved with what its level gives now.
///
/// Without the level in the table, the record keeps its last saved values, so
/// a broken configuration frees nobody.
pub(super) fn apply_urgency_level(
    record: &mut RunnerCapacityRecordWire,
    urgency: Option<&UrgencyStateWire>,
    machine_limit: f64,
) -> Option<RunnerCapacityDiagnosticWire> {
    let number = record.urgency_level?;
    if !record.urgency_capacity && !record.urgency_priority {
        return None;
    }
    let Some((state, level)) =
        urgency.and_then(|state| Some((state, state.table.level(number)?)))
    else {
        return Some(diagnostic(
            "urgency-level-unresolved",
            &format!(
                "Urgency level u{number} is not configured, so this agent keeps the limit and priority it saved last."
            ),
            Some(record.artifact_dir.clone()),
        ));
    };
    if record.urgency_capacity {
        let capacity = level_capacity(level, state.free_up(), machine_limit);
        record.queue_capacity = capacity.queue_capacity.map(i64::from);
        record.queue_capacity_explicit = capacity.queue_capacity.is_some();
        record.queue_capacity_multiplier = capacity.queue_capacity_multiplier;
        record.queue_capacity_from_role = capacity.bounded;
    }
    if record.urgency_priority {
        if let Some(priority) = level.priority {
            record.wait_priority = Some(i64::from(priority));
        }
    }
    None
}
