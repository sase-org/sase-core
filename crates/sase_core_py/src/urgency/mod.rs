//! Urgency bindings: levels, profiles, the saved choice, and the preview.

use std::path::PathBuf;

use pyo3::exceptions::{PyRuntimeError, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::wrap_pyfunction;
use serde::de::DeserializeOwned;

use sase_core::runner_capacity::{
    preview_urgency_profile, UrgencyPreviewRequestWire,
};
use sase_core::urgency::{
    clear_urgency_choice, get_urgency_choice, merge_urgency_level,
    pick_urgency_profile, read_urgency_config, set_urgency_choice,
    urgency_limits, UrgencyChoiceError, UrgencyChoiceRequestWire,
    UrgencyLimitsRequestWire, UrgencyMomentRequestWire,
    URGENCY_CHOICE_WIRE_SCHEMA_VERSION,
};

use crate::json_bridge::{py_to_json_value, serialize_to_py};

#[cfg(test)]
mod tests;

fn value_error(error: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn choice_error(error: UrgencyChoiceError) -> PyErr {
    let message = error.to_string();
    match error {
        UrgencyChoiceError::Validation(_) => PyValueError::new_err(message),
        UrgencyChoiceError::LockTimeout => PyTimeoutError::new_err(message),
        UrgencyChoiceError::Io(_) | UrgencyChoiceError::Json(_) => {
            PyRuntimeError::new_err(message)
        }
    }
}

fn read_request<T: DeserializeOwned>(
    name: &str,
    request: &Bound<'_, PyAny>,
) -> PyResult<T> {
    serde_json::from_value(py_to_json_value(request)?).map_err(|error| {
        value_error(format!("invalid {name} request: {error}"))
    })
}

/// Add one `%urgency` value to the level a launch has so far.
#[pyfunction]
#[pyo3(name = "merge_urgency_level", signature = (current, raw))]
fn py_merge_urgency_level(current: Option<u32>, raw: &str) -> PyResult<u32> {
    merge_urgency_level(current, raw).map_err(value_error)
}

/// Read the merged `urgency` block into `{"table": ..., "problems": [...]}`.
#[pyfunction]
#[pyo3(name = "read_urgency_config")]
fn py_read_urgency_config(
    py: Python<'_>,
    block: &Bound<'_, PyAny>,
) -> PyResult<PyObject> {
    serialize_to_py(py, &read_urgency_config(&py_to_json_value(block)?))
}

/// Pick the profile for `now`, and say when it ends.
#[pyfunction]
#[pyo3(name = "pick_urgency_profile")]
fn py_pick_urgency_profile(
    py: Python<'_>,
    request: &Bound<'_, PyAny>,
) -> PyResult<PyObject> {
    let request: UrgencyMomentRequestWire =
        read_request("urgency profile", request)?;
    let moment = pick_urgency_profile(&request).map_err(value_error)?;
    serialize_to_py(py, &moment)
}

/// Return the limit and priority of every level under one profile.
#[pyfunction]
#[pyo3(name = "urgency_limits")]
fn py_urgency_limits(
    py: Python<'_>,
    request: &Bound<'_, PyAny>,
) -> PyResult<PyObject> {
    let request: UrgencyLimitsRequestWire =
        read_request("urgency limits", request)?;
    serialize_to_py(py, &urgency_limits(&request))
}

/// Return which waiting agents another profile would start.
#[pyfunction]
#[pyo3(name = "preview_urgency_profile")]
fn py_preview_urgency_profile(
    py: Python<'_>,
    request: &Bound<'_, PyAny>,
) -> PyResult<PyObject> {
    let request: UrgencyPreviewRequestWire =
        read_request("urgency preview", request)?;
    let preview = preview_urgency_profile(&request).map_err(value_error)?;
    serialize_to_py(py, &preview)
}

#[pyfunction]
#[pyo3(name = "urgency_choice_wire_schema_version")]
fn py_urgency_choice_wire_schema_version() -> u32 {
    URGENCY_CHOICE_WIRE_SCHEMA_VERSION
}

/// Return the saved choice, or `None`.
#[pyfunction]
#[pyo3(name = "urgency_choice_get", signature = (sase_home, now))]
fn py_urgency_choice_get(
    py: Python<'_>,
    sase_home: PathBuf,
    now: f64,
) -> PyResult<PyObject> {
    let choice = get_urgency_choice(&sase_home, now).map_err(choice_error)?;
    serialize_to_py(py, &choice)
}

/// Save a choice, and return it with the end that core worked out.
#[pyfunction]
#[pyo3(name = "urgency_choice_set", signature = (sase_home, request))]
fn py_urgency_choice_set(
    py: Python<'_>,
    sase_home: PathBuf,
    request: &Bound<'_, PyAny>,
) -> PyResult<PyObject> {
    let request: UrgencyChoiceRequestWire =
        read_request("urgency choice", request)?;
    let choice =
        set_urgency_choice(&sase_home, &request).map_err(choice_error)?;
    serialize_to_py(py, &choice)
}

/// Remove the choice, and return whether there was one.
#[pyfunction]
#[pyo3(name = "urgency_choice_clear")]
fn py_urgency_choice_clear(sase_home: PathBuf) -> PyResult<bool> {
    clear_urgency_choice(&sase_home).map_err(choice_error)
}

pub(crate) fn register_urgency(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(py_merge_urgency_level, m)?)?;
    m.add_function(wrap_pyfunction!(py_read_urgency_config, m)?)?;
    m.add_function(wrap_pyfunction!(py_pick_urgency_profile, m)?)?;
    m.add_function(wrap_pyfunction!(py_urgency_limits, m)?)?;
    m.add_function(wrap_pyfunction!(py_preview_urgency_profile, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_urgency_choice_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_urgency_choice_get, m)?)?;
    m.add_function(wrap_pyfunction!(py_urgency_choice_set, m)?)?;
    m.add_function(wrap_pyfunction!(py_urgency_choice_clear, m)?)?;
    Ok(())
}
