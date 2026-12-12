//! PyO3 bindings for the shared capability-rung policy.

use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;
use pyo3::wrap_pyfunction;
use sase_core::capability_rung::{
    capability_policy_digest as core_digest, capability_rank as core_rank,
    capability_rung_wire_schema_version as core_version,
    escalation_decision as core_decision,
    normalize_capability_rung as core_normalize, CapabilityPolicyWire,
    CapabilityRankRequestWire, EscalationDecisionRequestWire,
};

/// Return the capability-rung wire schema version.
#[pyfunction]
#[pyo3(name = "capability_rung_wire_schema_version")]
fn py_capability_rung_wire_schema_version() -> u32 {
    core_version()
}

/// Normalize a rung name to `@`-prefixed canonical form.
#[pyfunction]
#[pyo3(name = "normalize_capability_rung")]
fn py_normalize_capability_rung(value: &str) -> String {
    core_normalize(value)
}

/// Rank a run on a ladder from its wire facts.
#[pyfunction]
#[pyo3(name = "capability_rank")]
fn py_capability_rank<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: CapabilityRankRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid CapabilityRankRequestWire dict: {error}"
        ))
    })?;
    let result = py.allow_threads(|| core_rank(&request));
    serialize_to_py(py, &result)
}

/// Compute the typed floor decision for a trigger.
#[pyfunction]
#[pyo3(name = "escalation_decision")]
fn py_escalation_decision<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: EscalationDecisionRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid EscalationDecisionRequestWire dict: {error}"
        ))
    })?;
    let result = py.allow_threads(|| core_decision(&request));
    serialize_to_py(py, &result)
}

/// Return the policy digest for a policy wire dict.
#[pyfunction]
#[pyo3(name = "capability_policy_digest")]
fn py_capability_policy_digest(policy: &Bound<'_, PyDict>) -> PyResult<String> {
    let policy: CapabilityPolicyWire = serde_json::from_value(
        py_to_json_value(policy.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "policy is not a valid CapabilityPolicyWire dict: {error}"
        ))
    })?;
    Ok(core_digest(&policy))
}

pub(crate) fn register_capability_rung(
    module: &Bound<'_, PyModule>,
) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(
        py_capability_rung_wire_schema_version,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        py_normalize_capability_rung,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(py_capability_rank, module)?)?;
    module.add_function(wrap_pyfunction!(py_escalation_decision, module)?)?;
    module
        .add_function(wrap_pyfunction!(py_capability_policy_digest, module)?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
