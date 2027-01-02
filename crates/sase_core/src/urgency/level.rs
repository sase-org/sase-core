//! The `%urgency` value, and the limit that a level gives.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::queue_directive::normalize_persisted_queue_capacity_for_origin;

use super::config::{UrgencyLevelWire, UrgencyTableWire};

/// Why an `%urgency` value cannot name a level.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum UrgencyLevelError {
    #[error("%urgency takes one whole number, such as %u:2 or %u(2). 0 is the most urgent.")]
    Invalid,
    #[error("%u:{first} and %u:{second} disagree. A piece of work has one urgency level, so keep one of them.")]
    Conflict { first: u32, second: u32 },
}

/// Add one `%urgency` value to the level that a launch unit has so far.
///
/// The same level twice is fine, because macros nest. Which levels exist
/// depends on the target machine's configuration, so the host checks that.
pub fn merge_urgency_level(
    current: Option<u32>,
    raw: &str,
) -> Result<u32, UrgencyLevelError> {
    let raw = raw.trim();
    // `u32::from_str` also accepts a leading plus sign.
    if !raw.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(UrgencyLevelError::Invalid);
    }
    let level = raw.parse().map_err(|_| UrgencyLevelError::Invalid)?;
    match current {
        Some(first) if first != level => Err(UrgencyLevelError::Conflict {
            first,
            second: level,
        }),
        _ => Ok(level),
    }
}

/// The table and the profile that every level is looked up in.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyStateWire {
    pub table: UrgencyTableWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
}

impl UrgencyStateWire {
    pub(crate) fn free_up(&self) -> u32 {
        self.profile
            .as_deref()
            .and_then(|name| self.table.profile(name))
            .map_or(0, |profile| profile.free_up)
    }
}

/// A level's limit in the fields that a queue record holds. All of them empty
/// means the machine's own limit.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub(crate) struct LevelCapacity {
    pub(crate) queue_capacity: Option<u32>,
    pub(crate) queue_capacity_multiplier: Option<f64>,
    /// Never admit above the machine's limit, as for a role's default.
    pub(crate) bounded: bool,
}

/// Work out a level's limit before it is lifted to an agent's weight.
pub(crate) fn level_capacity(
    level: &UrgencyLevelWire,
    free_up: u32,
    machine_limit: f64,
) -> LevelCapacity {
    let Some(keep_free) = level.keep_free else {
        return LevelCapacity {
            queue_capacity: level.queue_capacity,
            queue_capacity_multiplier: level.queue_capacity_multiplier,
            bounded: false,
        };
    };
    let kept = keep_free.saturating_sub(free_up);
    if kept == 0 {
        return LevelCapacity::default();
    }
    LevelCapacity {
        // A saved capacity of zero has an older meaning. Queue checks lift one
        // unit to the agent's weight.
        queue_capacity: Some(
            (machine_limit - f64::from(kept)).floor().max(1.0) as u32,
        ),
        queue_capacity_multiplier: None,
        bounded: true,
    }
}

/// Input to [`urgency_limits`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyLimitsRequestWire {
    pub urgency: UrgencyStateWire,
    /// The machine's limit.
    pub effective_limit: f64,
    /// The weight of the agent that asks. No limit is below it.
    pub weight: f64,
}

/// What one level gives an agent under one profile.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyLimitWire {
    pub level: u32,
    pub limit: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
}

/// Return every level's limit, in the order of the levels.
pub fn urgency_limits(
    request: &UrgencyLimitsRequestWire,
) -> Vec<UrgencyLimitWire> {
    let free_up = request.urgency.free_up();
    request
        .urgency
        .table
        .levels
        .iter()
        .map(|level| {
            let capacity =
                level_capacity(level, free_up, request.effective_limit);
            UrgencyLimitWire {
                level: level.level,
                limit: capacity
                    .admission_limit(request.weight, request.effective_limit),
                priority: level.priority,
            }
        })
        .collect()
}

impl LevelCapacity {
    /// The limit that a queue check uses for an agent of this weight.
    pub(crate) fn admission_limit(
        &self,
        weight: f64,
        machine_limit: f64,
    ) -> f64 {
        normalize_persisted_queue_capacity_for_origin(
            self.queue_capacity,
            self.queue_capacity.is_some(),
            self.queue_capacity_multiplier,
            self.bounded,
            weight,
            machine_limit,
        )
        .admission_limit
    }
}
