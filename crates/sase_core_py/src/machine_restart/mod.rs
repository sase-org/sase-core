//! PyO3 bindings for the machine restart rules and the restart record.

use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;
use pyo3::wrap_pyfunction;
use sase_core::machine_restart::{
    machine_restart_advance as core_advance,
    machine_restart_after as core_after, machine_restart_before as core_before,
    machine_restart_begin as core_begin, machine_restart_boot as core_boot,
    machine_restart_claims as core_claims, machine_restart_hold as core_hold,
    machine_restart_is_active as core_is_active,
    machine_restart_next as core_next,
    machine_restart_outstanding as core_outstanding, MachineRestartError,
    MACHINE_RESTART_WIRE_SCHEMA_VERSION,
};

fn map_error(error: MachineRestartError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn parse<T: serde::de::DeserializeOwned>(
    value: &Bound<'_, PyAny>,
    name: &str,
) -> PyResult<T> {
    serde_json::from_value(py_to_json_value(value)?).map_err(|error| {
        PyValueError::new_err(format!(
            "{name} is not a valid machine-restart value: {error}"
        ))
    })
}

/// Return the machine-restart wire schema version.
#[pyfunction]
#[pyo3(name = "machine_restart_wire_schema_version")]
fn py_machine_restart_wire_schema_version() -> u32 {
    MACHINE_RESTART_WIRE_SCHEMA_VERSION
}

/// Say what a planned restart will do to each agent.
#[pyfunction]
#[pyo3(name = "machine_restart_before")]
fn py_machine_restart_before(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = parse(request, "request")?;
    let out = py
        .allow_threads(|| core_before(&request))
        .map_err(map_error)?;
    serialize_to_py(py, &out)
}

/// Choose the next step of a planned restart from the current inventory.
#[pyfunction]
#[pyo3(name = "machine_restart_next")]
fn py_machine_restart_next(
    py: Python<'_>,
    record: &Bound<'_, PyDict>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let record = parse(record, "record")?;
    let request = parse(request, "request")?;
    let out = py
        .allow_threads(|| core_next(&record, &request))
        .map_err(map_error)?;
    serialize_to_py(py, &out)
}

/// Say what to do with each agent once the machine is back.
#[pyfunction]
#[pyo3(name = "machine_restart_after")]
fn py_machine_restart_after(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = parse(request, "request")?;
    let out = py
        .allow_threads(|| core_after(&request))
        .map_err(map_error)?;
    serialize_to_py(py, &out)
}

/// Open the record of a planned restart.
#[pyfunction]
#[pyo3(name = "machine_restart_begin")]
fn py_machine_restart_begin(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let out = core_begin(&parse(request, "request")?).map_err(map_error)?;
    serialize_to_py(py, &out)
}

/// Return the record that covers the boot that is running now.
#[pyfunction]
#[pyo3(name = "machine_restart_boot")]
fn py_machine_restart_boot(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let out = core_boot(&parse(request, "request")?).map_err(map_error)?;
    serialize_to_py(py, &out)
}

/// Apply events to a record in order, all of them or none.
#[pyfunction]
#[pyo3(name = "machine_restart_advance")]
fn py_machine_restart_advance(
    py: Python<'_>,
    record: &Bound<'_, PyDict>,
    events: &Bound<'_, PyList>,
    at: f64,
) -> PyResult<PyObject> {
    let record = parse(record, "record")?;
    let events: Vec<_> = parse(events, "events")?;
    let out = core_advance(&record, &events, at).map_err(map_error)?;
    serialize_to_py(py, &out)
}

/// Whether a record still holds the machine's one active restart.
#[pyfunction]
#[pyo3(name = "machine_restart_is_active")]
fn py_machine_restart_is_active(record: &Bound<'_, PyDict>) -> PyResult<bool> {
    core_is_active(&parse(record, "record")?).map_err(map_error)
}

/// Return the keys of the agents that a record still owes a return or answer.
#[pyfunction]
#[pyo3(name = "machine_restart_outstanding")]
fn py_machine_restart_outstanding(
    record: &Bound<'_, PyDict>,
) -> PyResult<Vec<String>> {
    core_outstanding(&parse(record, "record")?).map_err(map_error)
}

/// Return who decides about the claims of each turn whose process is gone.
#[pyfunction]
#[pyo3(name = "machine_restart_claims")]
fn py_machine_restart_claims(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let out = core_claims(&parse(request, "request")?).map_err(map_error)?;
    serialize_to_py(py, &out)
}

/// Verify live custody and judge a reboot hold, including a manual resume.
#[pyfunction]
#[pyo3(name = "machine_restart_hold")]
fn py_machine_restart_hold(
    py: Python<'_>,
    record: &Bound<'_, PyDict>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let out = core_hold(&parse(record, "record")?, &parse(request, "request")?)
        .map_err(map_error)?;
    serialize_to_py(py, &out)
}

pub(crate) fn register_machine_restart(
    m: &Bound<'_, PyModule>,
) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(
        py_machine_restart_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_before, m)?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_next, m)?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_hold, m)?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_after, m)?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_begin, m)?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_boot, m)?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_advance, m)?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_is_active, m)?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_outstanding, m)?)?;
    m.add_function(wrap_pyfunction!(py_machine_restart_claims, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
