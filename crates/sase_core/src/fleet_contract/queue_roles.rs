//! The queue fields that a prompt gave to each role, as other machines see them.

use serde_json::{Map, Value};

use super::error::{FleetContractError, MAX_LABEL_BYTES};
use crate::queue_roles::{queue_roles_from_value, QueueRolesWire};

/// Far more roles than a project defines. It only bounds the row.
const MAX_QUEUE_ROLES: usize = 16;

/// Project the saved sets. Unusable ones are left out and never cost the row.
pub(crate) fn fleet_queue_roles(saved: &Map<String, Value>) -> QueueRolesWire {
    queue_roles_from_value(&Value::Object(saved.clone()))
        .into_iter()
        .filter(|(role, _)| role.len() <= MAX_LABEL_BYTES)
        .take(MAX_QUEUE_ROLES)
        .collect()
}

/// Refuse a row whose sets this projection could not have produced.
pub(crate) fn validate_queue_roles(
    roles: &QueueRolesWire,
) -> Result<(), FleetContractError> {
    let projected = match serde_json::to_value(roles) {
        Ok(Value::Object(saved)) => fleet_queue_roles(&saved),
        _ => QueueRolesWire::new(),
    };
    if projected == *roles {
        Ok(())
    } else {
        Err(FleetContractError::Validation(
            "summary queue_roles must hold valid queue fields by role name"
                .to_string(),
        ))
    }
}
