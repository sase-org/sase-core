//! PyO3 bindings for escalation incident transitions and strand eligibility.

use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;
use pyo3::wrap_pyfunction;
use sase_core::escalation_incident::{
    apply_escalation_incident_transition as core_apply,
    build_escalation_episode_key as core_episode_key,
    escalation_episode_budget as core_budget,
    escalation_incident_wire_schema_version as core_version,
    strand_escalation_eligible as core_eligible,
    EscalationEpisodeBudgetRequestWire, EscalationEpisodeKeyRequestWire,
    EscalationIncidentError, EscalationIncidentTransitionRequestWire,
    StrandEligibilityRequestWire,
};

fn map_error(error: EscalationIncidentError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn parse_dict<'py, T: serde::de::DeserializeOwned>(
    value: &Bound<'py, PyDict>,
    name: &str,
) -> PyResult<T> {
    serde_json::from_value(py_to_json_value(value.as_any())?).map_err(|error| {
        PyValueError::new_err(format!(
            "{name} is not a valid escalation-incident dict: {error}"
        ))
    })
}

/// Return the escalation-incident wire schema version.
#[pyfunction]
#[pyo3(name = "escalation_incident_wire_schema_version")]
fn py_escalation_incident_wire_schema_version() -> u32 {
    core_version()
}

/// Build the episode key for a trigger.
#[pyfunction]
#[pyo3(name = "escalation_episode_key")]
fn py_escalation_episode_key<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: EscalationEpisodeKeyRequestWire =
        parse_dict(request, "request")?;
    let key = core_episode_key(&request).map_err(map_error)?;
    serialize_to_py(py, &key)
}

/// Whether an episode key already has an incident.
#[pyfunction]
#[pyo3(name = "escalation_episode_budget")]
fn py_escalation_episode_budget<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: EscalationEpisodeBudgetRequestWire =
        parse_dict(request, "request")?;
    let out = py
        .allow_threads(|| core_budget(&request))
        .map_err(map_error)?;
    serialize_to_py(py, &out)
}

/// Apply a pure incident transition. Omit `current` when reserving.
#[pyfunction]
#[pyo3(name = "apply_escalation_incident_transition")]
fn py_apply_escalation_incident_transition<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: EscalationIncidentTransitionRequestWire =
        parse_dict(request, "request")?;
    if request.schema_version
        != sase_core::escalation_incident::ESCALATION_INCIDENT_WIRE_SCHEMA_VERSION
    {
        return Err(map_error(EscalationIncidentError::UnsupportedSchema(
            request.schema_version,
        )));
    }
    let out = py
        .allow_threads(|| core_apply(request.current.as_ref(), &request.event))
        .map_err(map_error)?;
    serialize_to_py(py, &out)
}

/// Whether a stranded episode may receive one at-floor recovery.
#[pyfunction]
#[pyo3(name = "strand_escalation_eligible")]
fn py_strand_escalation_eligible<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: StrandEligibilityRequestWire = parse_dict(request, "request")?;
    let out = py
        .allow_threads(|| core_eligible(&request))
        .map_err(map_error)?;
    serialize_to_py(py, &out)
}

pub(crate) fn register_escalation_incident(
    module: &Bound<'_, PyModule>,
) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(
        py_escalation_incident_wire_schema_version,
        module
    )?)?;
    module
        .add_function(wrap_pyfunction!(py_escalation_episode_key, module)?)?;
    module.add_function(wrap_pyfunction!(
        py_escalation_episode_budget,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        py_apply_escalation_incident_transition,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        py_strand_escalation_eligible,
        module
    )?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
