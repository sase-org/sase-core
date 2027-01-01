//! The role that a turn asked for while it ran, as other machines see it.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::error::{FleetContractError, MAX_INTENT_BYTES, MAX_LABEL_BYTES};
use super::projection::replace_control_characters;
use super::validation::{reject_secretish, trim_to_limit, validate_label};
use crate::fleet_catalog::parse_rfc3339_unix;
use crate::runner_capacity::merge_agent_role;

/// Safe projection of `agent_meta.role_grant`.
///
/// Keys and timestamps keep their local spelling, so a viewer reads a remote
/// grant the way it reads its own. The weight and role to go back to stay on
/// the owner's machine. Unknown keys are ignored, so later additions do not
/// make a viewer reject the row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FleetRoleGrantWire {
    pub role: String,
    pub weight: f64,
    pub how: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub granted_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<String>,
}

impl FleetRoleGrantWire {
    pub(crate) fn validate(&self) -> Result<(), FleetContractError> {
        validate_label("role_grant.role", &self.role, MAX_LABEL_BYTES)?;
        validate_label("role_grant.how", &self.how, MAX_LABEL_BYTES)?;
        if !self.weight.is_finite() || self.weight < 0.0 {
            return Err(FleetContractError::Validation(
                "role_grant.weight must be a finite, non-negative weight"
                    .to_string(),
            ));
        }
        if let Some(reason) = &self.reason {
            validate_label("role_grant.reason", reason, MAX_INTENT_BYTES)?;
            reject_secretish("role_grant.reason", reason)?;
        }
        for (field, value) in [
            ("role_grant.requested_at", &self.requested_at),
            ("role_grant.granted_at", &self.granted_at),
            ("role_grant.ended_at", &self.ended_at),
        ] {
            if value
                .as_deref()
                .is_some_and(|value| parse_rfc3339_unix(value).is_none())
            {
                return Err(FleetContractError::Validation(format!(
                    "{field} must be an RFC 3339 timestamp"
                )));
            }
        }
        Ok(())
    }
}

/// Project a local grant record. One bad record never costs the row: an
/// unusable grant is left out, and so is a reason that looks like a secret.
pub(crate) fn fleet_role_grant(
    grant: &Map<String, Value>,
) -> Option<FleetRoleGrantWire> {
    let text = |key: &str| grant.get(key).and_then(Value::as_str);
    let time = |key: &str| {
        text(key)
            .filter(|value| parse_rfc3339_unix(value).is_some())
            .map(str::to_string)
    };
    let projected = FleetRoleGrantWire {
        role: merge_agent_role(None, text("role")?).ok()?,
        weight: grant.get("weight")?.as_f64()?,
        how: text("how")?.to_string(),
        reason: text("reason")
            .map(|value| {
                trim_to_limit(
                    &replace_control_characters(value),
                    MAX_INTENT_BYTES,
                )
            })
            .filter(|value| {
                !value.is_empty()
                    && reject_secretish("role_grant.reason", value).is_ok()
            }),
        requested_at: time("requested_at"),
        granted_at: time("granted_at"),
        ended_at: time("ended_at"),
    };
    projected.validate().is_ok().then_some(projected)
}
