//! Pure turn queue-weight precedence and claim-reuse resolver.
//!
//! Decides a turn's effective queue weight, `queue_weight_explicit`,
//! `queue_weight_role`, and whether the turn reuses its predecessor's runner
//! claim or acquires a fresh one.
//!
//! Precedence order:
//! 1. Approval-panel weight override (`panel_weight`)
//! 2. Explicit `%q(w=...)` in this turn's own prompt (`prompt_weight`)
//! 3. Configured role weight (`role_weights[turn_role]`), only when this turn
//!    starts a role (predecessor has no `queue_weight_role` and is not a coder)
//! 4. Predecessor's inheritable weight (`predecessor.weight`)
//! 5. Default weight (`1.0`)

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::queue_directive::{
    authored_queue_weight_is_valid, queue_weight_is_valid, DEFAULT_QUEUE_WEIGHT,
};

use super::capacity_math::weights_equal;

/// Role names eligible for `queue.role_weights`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum QueueWeightRoleWire {
    Coder,
    EpicPhase,
    EpicLand,
}

impl QueueWeightRoleWire {
    /// Canonical snake_case wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Coder => "coder",
            Self::EpicPhase => "epic_phase",
            Self::EpicLand => "epic_land",
        }
    }
}

/// Configured per-role queue weights (`queue.role_weights`).
///
/// Each value is an optional strictly-positive finite number (`None` means no
/// role weight is configured for that role).
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueueRoleWeightsWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coder: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epic_phase: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub epic_land: Option<f64>,
}

impl QueueRoleWeightsWire {
    /// Look up the configured weight for `role`, if any.
    pub fn weight_for(&self, role: QueueWeightRoleWire) -> Option<f64> {
        match role {
            QueueWeightRoleWire::Coder => self.coder,
            QueueWeightRoleWire::EpicPhase => self.epic_phase,
            QueueWeightRoleWire::EpicLand => self.epic_land,
        }
    }
}

/// Predecessor turn facts needed for inheritance, role start detection, and
/// claim reuse vs acquisition.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnQueueWeightPredecessorWire {
    /// Inheritable weight from the predecessor (after stripping any temporary
    /// monitor zero override). `None` means the predecessor had no stored
    /// weight and therefore held the default `1.0` weight.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<f64>,
    /// Whether `weight` was explicitly authored (required to admit `0.0`).
    #[serde(default)]
    pub weight_explicit: bool,
    /// Persisted `queue_weight_role` carried by the predecessor, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_weight_role: Option<QueueWeightRoleWire>,
    /// Whether the predecessor turn itself was a coder (`agent_session_role == "code"`).
    #[serde(default)]
    pub is_coder: bool,
}

/// Input to [`resolve_turn_queue_weight`].
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnQueueWeightRequestWire {
    /// Explicit Weight field chosen in Custom Approval (order 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub panel_weight: Option<f64>,
    /// Explicit `%q(w=...)` authored in this turn's own prompt (order 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_weight: Option<f64>,
    /// Heavy role this turn enters, if any (`coder`, `epic_phase`, `epic_land`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_role: Option<QueueWeightRoleWire>,
    /// Configured `queue.role_weights` table.
    #[serde(default)]
    pub role_weights: QueueRoleWeightsWire,
    /// Predecessor turn facts when this turn continues a session; `None` for a
    /// fresh launch with no predecessor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predecessor: Option<TurnQueueWeightPredecessorWire>,
    /// True for an in-process continuation (`create_followup_artifacts`),
    /// false for a launch in its own process (`build_agent_meta`).
    #[serde(default)]
    pub same_process: bool,
}

/// Which row of the precedence table produced the turn's resolved weight.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TurnQueueWeightSourceWire {
    Panel,
    Prompt,
    Role,
    Predecessor,
    Default,
}

/// Whether this turn reuses its predecessor's runner claim or acquires a fresh
/// claim.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TurnClaimActionWire {
    Reuse,
    Acquire,
}

/// Resolved queue weight, metadata stamps, and claim action for one turn.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnQueueWeightResolutionWire {
    /// Effective queue weight (`>= 0.0`, finite, never `-0.0`).
    pub weight: f64,
    /// Value to persist in `agent_meta.queue_weight_explicit`.
    pub explicit: bool,
    /// Precedence-table source that selected `weight`.
    pub source: TurnQueueWeightSourceWire,
    /// Value to persist in `agent_meta.queue_weight_role`, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_weight_role: Option<QueueWeightRoleWire>,
    /// True when this turn enters a heavy role for the first time in the
    /// session (`turn_role` is set and predecessor has no `queue_weight_role`
    /// and is not a coder).
    pub starts_role: bool,
    /// Whether this turn reuses its predecessor's claim or acquires a new one.
    pub claim_action: TurnClaimActionWire,
    /// True when a predecessor exists and `weight` differs from the
    /// predecessor's effective weight.
    pub weight_changed: bool,
    /// True when a predecessor exists and `weight` is strictly greater than
    /// the predecessor's effective weight.
    pub weight_increased: bool,
}

/// Validation errors for [`resolve_turn_queue_weight`].
#[derive(Debug, Clone, PartialEq, Error)]
pub enum TurnQueueWeightError {
    #[error("{field} must be a non-negative finite number; got {value}")]
    InvalidAuthoredWeight { field: &'static str, value: f64 },
    #[error(
        "role_weights.{role} must be a positive finite number; got {value}"
    )]
    InvalidRoleWeight { role: &'static str, value: f64 },
    #[error(
        "predecessor.weight must be a positive finite number, or an explicit zero (got {value} with weight_explicit={explicit})"
    )]
    InvalidPredecessorWeight { value: f64, explicit: bool },
}

fn normalize_non_negative_zero(value: f64) -> f64 {
    if value == 0.0 {
        0.0
    } else {
        value
    }
}

fn validate_authored_weight(
    field: &'static str,
    value: Option<f64>,
) -> Result<Option<f64>, TurnQueueWeightError> {
    match value {
        None => Ok(None),
        Some(weight) if authored_queue_weight_is_valid(weight) => {
            Ok(Some(normalize_non_negative_zero(weight)))
        }
        Some(weight) => Err(TurnQueueWeightError::InvalidAuthoredWeight {
            field,
            value: weight,
        }),
    }
}

fn validate_role_weights(
    role_weights: &QueueRoleWeightsWire,
) -> Result<(), TurnQueueWeightError> {
    for (role, value) in [
        (QueueWeightRoleWire::Coder, role_weights.coder),
        (QueueWeightRoleWire::EpicPhase, role_weights.epic_phase),
        (QueueWeightRoleWire::EpicLand, role_weights.epic_land),
    ] {
        if let Some(weight) = value {
            if !queue_weight_is_valid(weight) {
                return Err(TurnQueueWeightError::InvalidRoleWeight {
                    role: role.as_str(),
                    value: weight,
                });
            }
        }
    }
    Ok(())
}

fn validate_predecessor_weight(
    predecessor: Option<&TurnQueueWeightPredecessorWire>,
) -> Result<Option<f64>, TurnQueueWeightError> {
    let Some(predecessor) = predecessor else {
        return Ok(None);
    };
    let Some(weight) = predecessor.weight else {
        return Ok(None);
    };
    let valid = if predecessor.weight_explicit {
        authored_queue_weight_is_valid(weight)
    } else {
        queue_weight_is_valid(weight)
    };
    if !valid {
        return Err(TurnQueueWeightError::InvalidPredecessorWeight {
            value: weight,
            explicit: predecessor.weight_explicit,
        });
    }
    Ok(Some(normalize_non_negative_zero(weight)))
}

/// Resolve a turn's queue weight, `queue_weight_role`, explicitness, and
/// claim reuse/acquisition decision in one pure rule.
pub fn resolve_turn_queue_weight(
    request: &TurnQueueWeightRequestWire,
) -> Result<TurnQueueWeightResolutionWire, TurnQueueWeightError> {
    let panel_weight =
        validate_authored_weight("panel_weight", request.panel_weight)?;
    let prompt_weight =
        validate_authored_weight("prompt_weight", request.prompt_weight)?;
    validate_role_weights(&request.role_weights)?;
    let predecessor_weight =
        validate_predecessor_weight(request.predecessor.as_ref())?;

    let predecessor_role = request
        .predecessor
        .as_ref()
        .and_then(|predecessor| predecessor.queue_weight_role);
    let predecessor_is_coder = request
        .predecessor
        .as_ref()
        .is_some_and(|predecessor| predecessor.is_coder);

    let starts_role = request.turn_role.is_some()
        && predecessor_role.is_none()
        && !predecessor_is_coder;

    let (weight, source) = if let Some(weight) = panel_weight {
        (weight, TurnQueueWeightSourceWire::Panel)
    } else if let Some(weight) = prompt_weight {
        (weight, TurnQueueWeightSourceWire::Prompt)
    } else if starts_role {
        if let Some(weight) = request
            .turn_role
            .and_then(|role| request.role_weights.weight_for(role))
        {
            (weight, TurnQueueWeightSourceWire::Role)
        } else if let Some(weight) = predecessor_weight {
            (weight, TurnQueueWeightSourceWire::Predecessor)
        } else {
            (DEFAULT_QUEUE_WEIGHT, TurnQueueWeightSourceWire::Default)
        }
    } else if let Some(weight) = predecessor_weight {
        (weight, TurnQueueWeightSourceWire::Predecessor)
    } else {
        (DEFAULT_QUEUE_WEIGHT, TurnQueueWeightSourceWire::Default)
    };

    let queue_weight_role = if predecessor_role.is_some() {
        predecessor_role
    } else if starts_role
        && matches!(
            source,
            TurnQueueWeightSourceWire::Panel
                | TurnQueueWeightSourceWire::Prompt
                | TurnQueueWeightSourceWire::Role
        )
    {
        request.turn_role
    } else {
        None
    };

    // Stamp explicit whenever the weight was authored (panel/prompt/role),
    // whenever `queue_weight_role` is set (so core does not walk back to the
    // session root's weight), or whenever the weight is explicit zero.
    let explicit = matches!(
        source,
        TurnQueueWeightSourceWire::Panel
            | TurnQueueWeightSourceWire::Prompt
            | TurnQueueWeightSourceWire::Role
    ) || queue_weight_role.is_some()
        || weight == 0.0;

    let (weight_changed, weight_increased, claim_action) =
        if request.predecessor.is_none() {
            (false, false, TurnClaimActionWire::Acquire)
        } else {
            let predecessor_effective =
                predecessor_weight.unwrap_or(DEFAULT_QUEUE_WEIGHT);
            let equal = weights_equal(weight, predecessor_effective);
            let changed = !equal;
            let increased = changed && weight > predecessor_effective;
            let claim_action = if !changed {
                TurnClaimActionWire::Reuse
            } else if request.same_process {
                if increased {
                    TurnClaimActionWire::Acquire
                } else {
                    TurnClaimActionWire::Reuse
                }
            } else {
                TurnClaimActionWire::Acquire
            };
            (changed, increased, claim_action)
        };

    Ok(TurnQueueWeightResolutionWire {
        weight,
        explicit,
        source,
        queue_weight_role,
        starts_role,
        claim_action,
        weight_changed,
        weight_increased,
    })
}
