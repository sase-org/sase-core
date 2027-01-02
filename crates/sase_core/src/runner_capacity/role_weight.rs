//! Resolve a turn's role, fixed weight, live capacity default, and claim.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::queue_directive::{
    authored_queue_weight_is_valid, queue_weight_is_valid, DEFAULT_QUEUE_WEIGHT,
};
use crate::queue_roles::QueueRolesWire;
use crate::urgency::{
    UrgencyAppliesToWire, UrgencyLevelWire, UrgencyTableWire,
};

use super::capacity_math::weights_equal;

/// Why a `%role` value cannot name an agent's role.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum AgentRoleNameError {
    #[error("%role takes one role name, such as %role:planner or %role(planner). A name starts with a lowercase letter and uses only lowercase letters, digits and underscores.")]
    Invalid,
    #[error("%role:{first} and %role:{second} disagree. An agent has one role, so keep one of them.")]
    Conflict { first: String, second: String },
}

/// Add one `%role` value to the role that a launch unit has so far.
///
/// The same name twice is fine, because macros nest. Which names exist depends
/// on the target project's configuration, so the host checks that.
pub fn merge_agent_role(
    current: Option<&str>,
    raw: &str,
) -> Result<String, AgentRoleNameError> {
    let name = raw.trim();
    // A role also names a session turn, which is why the grammar is narrow.
    let valid = name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| matches!(c, 'a'..='z' | '0'..='9' | '_'));
    if !valid {
        return Err(AgentRoleNameError::Invalid);
    }
    match current {
        Some(first) if first != name => Err(AgentRoleNameError::Conflict {
            first: first.to_string(),
            second: name.to_string(),
        }),
        _ => Ok(name.to_string()),
    }
}

/// Per-field role settings, with authored capacity parsed by the queue parser.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentRoleWire {
    pub weight: Option<f64>,
    pub capacity: Option<u32>,
    pub capacity_multiplier: Option<f64>,
    pub description: Option<String>,
}

impl AgentRoleWire {
    fn has_capacity(&self) -> bool {
        self.capacity.is_some() || self.capacity_multiplier.is_some()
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
    /// The host maps legacy role stamps to worker before sending them.
    pub agent_role: Option<String>,
}

/// The role that `urgency.default_level` covers. Planners and researchers ask
/// for it when they need its weight for a while.
const WORKER_ROLE: &str = "worker";
/// An agent with no role of its own.
const DEFAULT_ROLE: &str = "default";

/// Whether a typed level covers a turn of this role without saying that it
/// applies to everyone. An absent role is an agent with no role of its own.
pub(crate) fn typed_level_covers_role(role: Option<&str>) -> bool {
    matches!(role.unwrap_or(DEFAULT_ROLE), WORKER_ROLE | DEFAULT_ROLE)
}

/// Who set the urgency level that covers a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UrgencyLevelSourceWire {
    /// `%urgency` in a prompt, or a level picked for the agent.
    Typed,
    /// A scheduled job or a standing task started the session.
    Job,
    /// `urgency.default_level`. Never saved on an agent.
    Default,
}

/// The urgency facts that [`resolve_turn_queue_weight`] needs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnUrgencyWire {
    pub table: UrgencyTableWire,
    /// The level saved for the turn's session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<u32>,
    /// Who set `level`. An absent source means that it was typed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<UrgencyLevelSourceWire>,
    /// With `borrowed_role`, the turn's role before it asked for another.
    /// Absent means that it had none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_role: Option<String>,
    /// The agent holds others with `%hold`, which gives it a priority of its
    /// own. Only a typed level replaces that one.
    #[serde(default)]
    pub holds_others: bool,
}

impl TurnUrgencyWire {
    /// Find the level that covers a turn.
    ///
    /// A job's level covers every turn. A typed one covers workers and agents
    /// with no role, or everyone when the level says so. Any other role, such
    /// as planner or researcher, keeps the machine's limit. The default level
    /// covers only workers, and not a turn that borrowed the role.
    fn covering_level(
        &self,
        role: &str,
        borrowed: bool,
    ) -> Option<(&UrgencyLevelWire, UrgencyLevelSourceWire)> {
        use UrgencyLevelSourceWire::{Default, Job, Typed};
        let saved = self.level.and_then(|level| self.table.level(level));
        let Some(level) = saved else {
            // Also for a saved level that the configuration no longer has.
            let level = self.table.level(self.table.default_level?)?;
            return (role == WORKER_ROLE && !borrowed)
                .then_some((level, Default));
        };
        let source = self.source.unwrap_or(Typed);
        let own_role = if borrowed {
            self.base_role.as_deref()
        } else {
            Some(role)
        };
        let covers = source == Job
            || level.applies_to == UrgencyAppliesToWire::Everyone
            || typed_level_covers_role(own_role);
        covers.then_some((level, source))
    }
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
    /// A named role starts a new weight only when it differs from the previous one.
    pub turn_role: Option<String>,
    #[serde(default)]
    pub roles: BTreeMap<String, AgentRoleWire>,
    /// Queue settings that the prompt gave to each role with
    /// `%queue(..., role=...)`. Only an exact name match applies, so a set for
    /// `default` never reaches another role.
    #[serde(default)]
    pub queue_roles: QueueRolesWire,
    /// This turn asked for `turn_role` and holds it for a while. It may use the
    /// whole machine, so neither `queue_roles` nor `roles` limits it. Only an
    /// urgency level that covers its own role does.
    #[serde(default)]
    pub borrowed_role: bool,
    /// The urgency table, and the level saved for this session. Absent when no
    /// levels are configured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency: Option<TurnUrgencyWire>,
    /// Predecessor turn facts when this turn continues a session; `None` for a
    /// fresh launch with no predecessor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predecessor: Option<TurnQueueWeightPredecessorWire>,
    /// True for an in-process continuation (`create_followup_artifacts`),
    /// false for a launch in its own process (`build_agent_meta`).
    #[serde(default)]
    pub same_process: bool,
}

/// Which row of the precedence table produced one of the turn's values.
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
    /// A `%queue(..., role=...)` line that names this turn's role.
    RoleLine,
    /// The urgency level that covers this turn.
    Urgency,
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
    pub agent_role: String,
    /// Limit for a turn whose own prompt sets none. One from `role_line` was
    /// typed, so it may pass the machine's limit. One from `role` or `default`
    /// may not. One from `urgency` is left out here, because it depends on the
    /// machine and the profile: save `urgency_level`, and the queue check
    /// works it out.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capacity: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capacity_multiplier: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capacity_source: Option<TurnQueueWeightSourceWire>,
    /// Priority for a turn whose own prompt sets none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority_source: Option<TurnQueueWeightSourceWire>,
    /// The urgency level that covers this turn, even where something typed
    /// replaces its limit and priority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency_level: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency_source: Option<UrgencyLevelSourceWire>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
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
        "roles.{role}.weight must be a positive finite number; got {value}"
    )]
    InvalidRoleWeight { role: String, value: f64 },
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

/// Resolve a turn's queue weight, role, explicitness, and
/// claim reuse/acquisition decision in one pure rule.
pub fn resolve_turn_queue_weight(
    request: &TurnQueueWeightRequestWire,
) -> Result<TurnQueueWeightResolutionWire, TurnQueueWeightError> {
    let panel_weight =
        validate_authored_weight("panel_weight", request.panel_weight)?;
    let prompt_weight =
        validate_authored_weight("prompt_weight", request.prompt_weight)?;
    for fields in request.queue_roles.values() {
        validate_authored_weight("queue_roles weight", fields.weight)?;
    }
    for (role, settings) in &request.roles {
        if let Some(value) = settings.weight {
            if !queue_weight_is_valid(value) {
                return Err(TurnQueueWeightError::InvalidRoleWeight {
                    role: role.clone(),
                    value,
                });
            }
        }
    }
    let predecessor_weight =
        validate_predecessor_weight(request.predecessor.as_ref())?;

    let predecessor_role = request
        .predecessor
        .as_ref()
        .and_then(|p| p.agent_role.as_deref())
        .unwrap_or("default");
    let role = request.turn_role.as_deref().unwrap_or(predecessor_role);
    let starts_role = request.predecessor.is_none() || role != predecessor_role;
    let empty = AgentRoleWire::default();
    let settings = request.roles.get(role).unwrap_or(&empty);
    let fallback = request.roles.get("default").unwrap_or(&empty);
    let line = request
        .queue_roles
        .get(role)
        .filter(|_| !request.borrowed_role);
    let covering = request.urgency.as_ref().and_then(|urgency| {
        urgency.covering_level(role, request.borrowed_role)
    });
    // A fixed capacity replaces a multiplier and vice versa. They are one setting.
    let (capacity, capacity_multiplier, capacity_source) =
        if let Some(line) = line.filter(|line| line.has_capacity()) {
            (
                line.queue_capacity,
                line.queue_capacity_multiplier,
                Some(TurnQueueWeightSourceWire::RoleLine),
            )
        } else if covering.is_some() {
            (None, None, Some(TurnQueueWeightSourceWire::Urgency))
        } else if request.borrowed_role {
            (None, None, None)
        } else if settings.has_capacity() {
            (
                settings.capacity,
                settings.capacity_multiplier,
                Some(TurnQueueWeightSourceWire::Role),
            )
        } else {
            (
                fallback.capacity,
                fallback.capacity_multiplier,
                fallback
                    .has_capacity()
                    .then_some(TurnQueueWeightSourceWire::Default),
            )
        };
    let keeps_hold_priority = request
        .urgency
        .as_ref()
        .is_some_and(|urgency| urgency.holds_others);
    let level_priority = covering
        .filter(|(_, source)| {
            *source == UrgencyLevelSourceWire::Typed || !keeps_hold_priority
        })
        .and_then(|(level, _)| level.priority);
    let (priority, priority_source) =
        if let Some(priority) = line.and_then(|line| line.priority) {
            (Some(priority), Some(TurnQueueWeightSourceWire::RoleLine))
        } else {
            (
                level_priority,
                level_priority.map(|_| TurnQueueWeightSourceWire::Urgency),
            )
        };
    let (weight, source) = if let Some(weight) = panel_weight {
        (weight, TurnQueueWeightSourceWire::Panel)
    } else if let Some(weight) = prompt_weight {
        (weight, TurnQueueWeightSourceWire::Prompt)
    } else if !starts_role {
        (
            predecessor_weight.unwrap_or(DEFAULT_QUEUE_WEIGHT),
            TurnQueueWeightSourceWire::Predecessor,
        )
    } else if let Some(weight) = line.and_then(|line| line.weight) {
        (
            normalize_non_negative_zero(weight),
            TurnQueueWeightSourceWire::RoleLine,
        )
    } else if let Some(weight) = settings.weight.filter(|_| role != "default") {
        (weight, TurnQueueWeightSourceWire::Role)
    } else {
        (
            fallback.weight.unwrap_or(DEFAULT_QUEUE_WEIGHT),
            TurnQueueWeightSourceWire::Default,
        )
    };

    // An explicit stamp keeps accounting from walking back to a heavier or
    // lighter session root, including on a switch back to the default role.
    let explicit = matches!(
        source,
        TurnQueueWeightSourceWire::Panel
            | TurnQueueWeightSourceWire::Prompt
            | TurnQueueWeightSourceWire::RoleLine
    ) || role != "default"
        || weight == 0.0
        || (starts_role
            && (request.predecessor.is_some()
                || weight != DEFAULT_QUEUE_WEIGHT))
        || request
            .predecessor
            .as_ref()
            .is_some_and(|p| p.agent_role.is_some() && p.weight_explicit);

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
        agent_role: role.to_owned(),
        capacity,
        capacity_multiplier,
        capacity_source,
        priority,
        priority_source,
        urgency_level: covering.map(|(level, _)| level.level),
        urgency_source: covering.map(|(_, source)| source),
        description: settings
            .description
            .as_ref()
            .or(fallback.description.as_ref())
            .cloned(),
        starts_role,
        claim_action,
        weight_changed,
        weight_increased,
    })
}
