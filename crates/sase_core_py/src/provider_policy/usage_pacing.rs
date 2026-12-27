use super::{provider_priority_dict_from_py, provider_usage_error_to_pyerr};
use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;
use sase_core::provider_usage::{
    project_usage_pacing, validate_usage_pacing_config, UsagePacingRequestWire,
};

#[pyfunction]
#[pyo3(name = "provider_usage_validate_pacing_config", signature = (pacing, known_providers))]
fn py_provider_usage_validate_pacing_config(
    py: Python<'_>,
    pacing: Option<&Bound<'_, PyAny>>,
    known_providers: Vec<String>,
) -> PyResult<PyObject> {
    let raw = pacing.map(py_to_json_value).transpose()?;
    let validation =
        validate_usage_pacing_config(raw.as_ref(), &known_providers);
    serialize_to_py(py, &validation)
}

#[pyfunction]
#[pyo3(name = "provider_usage_project_pacing")]
fn py_provider_usage_project_pacing(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request: UsagePacingRequestWire =
        provider_priority_dict_from_py(request.as_any(), "request")?;
    let projection =
        project_usage_pacing(request).map_err(provider_usage_error_to_pyerr)?;
    serialize_to_py(py, &projection)
}

pub(super) fn register_usage_pacing(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(
        py_provider_usage_validate_pacing_config,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_provider_usage_project_pacing, m)?)?;
    Ok(())
}
