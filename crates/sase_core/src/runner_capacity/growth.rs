//! Decide whether a running turn may hold more units than it does now.
//!
//! Admission never changes the weight of a live claim. This is the one rule
//! that lets a claim grow, so it asks for everything a new start would need:
//! room under its limit, no matching hold, and nobody ahead in line. That limit
//! is the machine's, unless an urgency level covers the turn.

use serde::{Deserialize, Serialize};

use crate::queue_directive::queue_weight_is_valid;
use crate::urgency::level_capacity;

use super::capacity_math::{capacity_fits, compensated_sum, weights_equal};
use super::holds::hold_barrier_blockers;
use super::records::is_occupying_record;
use super::snapshot::runner_capacity_snapshot;
use super::wire::{
    blocker, RunnerCapacityBlockerWire, RunnerCapacityRequestWire,
};

/// Input to [`decide_claim_growth`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimGrowthRequestWire {
    /// The machine as admission sees it. Its `candidate` is ignored, because
    /// the turn that asks is one of the running `records`.
    pub capacity: RunnerCapacityRequestWire,
    /// The running turn that asks.
    pub artifact_dir: String,
    /// The units its claim would hold in total.
    pub weight: f64,
    /// The urgency level that covers the turn while it asks, from
    /// [`super::resolve_turn_queue_weight`]. Its limit in `capacity.urgency`
    /// replaces the machine's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency_level: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClaimGrowthOutcomeWire {
    /// The claim may hold the requested weight now.
    Grant,
    /// The claim already holds that much.
    AlreadyEnough,
    /// It cannot grow now, but an ordinary queued turn could get the units.
    Blocked,
    /// It can never have the units on this machine.
    Refused,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClaimGrowthDecisionWire {
    pub outcome: ClaimGrowthOutcomeWire,
    pub requested_weight: f64,
    /// What the claim holds now.
    pub held_weight: f64,
    /// The limit that the claim was checked against.
    pub effective_limit: f64,
    /// Units that nobody holds under that limit.
    pub free_capacity: f64,
    /// Every reason against growing. `queue-order` alone means that the units
    /// are free and a queued agent is about to take its turn.
    #[serde(default)]
    pub blockers: Vec<RunnerCapacityBlockerWire>,
}

/// Return whether the running turn may hold `weight` units from now on.
pub fn decide_claim_growth(
    request: &ClaimGrowthRequestWire,
) -> ClaimGrowthDecisionWire {
    let mut capacity = request.capacity.clone();
    capacity.candidate = None;
    let snapshot = runner_capacity_snapshot(&capacity);
    let weight = request.weight;
    let limit = growth_limit(request);
    let free_capacity = (limit - snapshot.occupied_capacity).max(0.0);
    let decide = |outcome, held_weight, blockers| ClaimGrowthDecisionWire {
        outcome,
        requested_weight: weight,
        held_weight,
        effective_limit: limit,
        free_capacity,
        blockers,
    };
    let reason = |code: &str, message: &str| {
        blocker(
            code,
            message,
            Some(weight),
            Some(free_capacity),
            None,
            None,
            Some(limit),
        )
    };

    if !queue_weight_is_valid(weight) {
        return decide(
            ClaimGrowthOutcomeWire::Refused,
            0.0,
            vec![reason(
                "invalid-request-weight",
                "A claim can only grow to a positive finite weight.",
            )],
        );
    }
    let Some(record) = capacity.records.iter().find(|record| {
        record.artifact_dir == request.artifact_dir
            && is_occupying_record(record)
    }) else {
        return decide(
            ClaimGrowthOutcomeWire::Refused,
            0.0,
            vec![reason(
                "not-running",
                "Only a running turn can ask for more units.",
            )],
        );
    };
    let claim = snapshot
        .claims
        .iter()
        .find(|claim| claim.artifact_dirs.contains(&record.artifact_dir));
    let held_weight = claim.map_or(0.0, |claim| claim.occupied_capacity);
    if claim.is_some()
        && (held_weight > weight || weights_equal(held_weight, weight))
    {
        return decide(
            ClaimGrowthOutcomeWire::AlreadyEnough,
            held_weight,
            Vec::new(),
        );
    }

    let mut blockers = hold_barrier_blockers(&capacity, record);
    if claim.is_none() || !snapshot.accounting_valid {
        blockers.push(reason(
            "capacity-snapshot-invalid",
            "The claim cannot grow because the live snapshot is invalid.",
        ));
    } else if !capacity_fits(weight, limit) {
        return decide(
            ClaimGrowthOutcomeWire::Refused,
            held_weight,
            vec![reason(
                "weight-exceeds-limit",
                "The requested weight exceeds the turn's limit.",
            )],
        );
    } else {
        // Count this claim once, at its new size.
        let proposed = compensated_sum(
            snapshot
                .claims
                .iter()
                .filter(|other| {
                    claim.is_none_or(|own| own.owner_key != other.owner_key)
                })
                .map(|other| other.occupied_capacity)
                .chain(std::iter::once(weight)),
        );
        if !proposed.is_some_and(|total| capacity_fits(total, limit)) {
            blockers.push(reason(
                "insufficient-capacity",
                "Insufficient free runner capacity for the larger claim.",
            ));
        }
    }
    if snapshot.first_eligible_artifact_dir.is_some() {
        blockers.push(reason(
            "queue-order",
            "A queued agent that can start now goes first.",
        ));
    }
    let outcome = if blockers.is_empty() {
        ClaimGrowthOutcomeWire::Grant
    } else {
        ClaimGrowthOutcomeWire::Blocked
    };
    decide(outcome, held_weight, blockers)
}

/// The limit for the whole machine's load while the turn asks for more.
fn growth_limit(request: &ClaimGrowthRequestWire) -> f64 {
    let machine_limit = request.capacity.effective_limit;
    request
        .capacity
        .urgency
        .as_ref()
        .and_then(|state| {
            let level = state.table.level(request.urgency_level?)?;
            Some(
                level_capacity(level, state.free_up(), machine_limit)
                    .admission_limit(request.weight, machine_limit),
            )
        })
        .unwrap_or(machine_limit)
}
