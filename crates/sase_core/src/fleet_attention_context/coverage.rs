//! Local identity coverage for remote bead-gate echoes.

use std::collections::BTreeSet;

use super::wire::{
    validate_context_schema, validate_fleet_attention_context,
    validate_project_id, FleetAttentionContextError,
    FleetAttentionIdentityCoverageWire,
    FleetAttentionLocalCoverageDecisionWire,
    FleetAttentionLocalCoverageRequestWire,
};

/// Decide whether every represented project is locally covered.
///
/// Suppression is eligible only for [`Covered`]: identity must be complete,
/// the local inventory must be complete, and every canonical project id must
/// match a local id exactly. Equal basenames are never equated.
pub fn evaluate_local_identity_coverage(
    request: &FleetAttentionLocalCoverageRequestWire,
) -> Result<FleetAttentionLocalCoverageDecisionWire, FleetAttentionContextError>
{
    validate_context_schema(request.schema_version)?;
    validate_fleet_attention_context(&request.context)?;
    if request.local_project_ids.len()
        > crate::fleet_contract::FLEET_READ_MAX_PROJECT_IDS
    {
        return Err(FleetAttentionContextError::invalid(
            "local_project_ids",
            format!(
                "exceeds {} entries",
                crate::fleet_contract::FLEET_READ_MAX_PROJECT_IDS
            ),
        ));
    }
    let mut local = BTreeSet::new();
    for (index, project_id) in request.local_project_ids.iter().enumerate() {
        validate_project_id(project_id).map_err(|error| {
            FleetAttentionContextError::invalid(
                format!("local_project_ids[{index}]"),
                error.message,
            )
        })?;
        local.insert(project_id.as_str());
    }
    if !request.inventory_complete {
        return Ok(FleetAttentionLocalCoverageDecisionWire::Unknown);
    }
    match request.context.identity_coverage {
        FleetAttentionIdentityCoverageWire::Unknown => {
            return Ok(FleetAttentionLocalCoverageDecisionWire::Unknown);
        }
        FleetAttentionIdentityCoverageWire::Incomplete => {
            return Ok(FleetAttentionLocalCoverageDecisionWire::Incomplete);
        }
        FleetAttentionIdentityCoverageWire::Complete => {}
    }
    if request.context.targets.is_empty() {
        return Ok(FleetAttentionLocalCoverageDecisionWire::Unknown);
    }
    let mut covered = 0usize;
    for target in &request.context.targets {
        if local.contains(target.project_id.as_str()) {
            covered += 1;
        }
    }
    if covered == request.context.targets.len() {
        Ok(FleetAttentionLocalCoverageDecisionWire::Covered)
    } else if covered == 0 {
        Ok(FleetAttentionLocalCoverageDecisionWire::Uncovered)
    } else {
        Ok(FleetAttentionLocalCoverageDecisionWire::Mixed)
    }
}
