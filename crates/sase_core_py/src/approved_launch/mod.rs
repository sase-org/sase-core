//! PyO3 bindings for the host-local approved-launch journal and evaluator.
//!
//! Caller identity is intentionally not checked here. The sase adapter is
//! responsible for refusing agent-run setters and selecting a state-directory
//! path outside Git stores.

use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;
use pyo3::wrap_pyfunction;
use sase_core::bead::approved_launch::{
    approved_launch_dry_run as core_dry_run,
    approved_launch_grant as core_grant,
    approved_launch_mark_launched as core_mark_launched,
    approved_launch_mark_submitted as core_mark_submitted,
    approved_launch_mark_submitting as core_mark_submitting,
    approved_launch_pause as core_pause,
    approved_launch_release as core_release,
    approved_launch_report_source as core_report_source,
    approved_launch_reserve as core_reserve,
    approved_launch_resume as core_resume,
    approved_launch_retire as core_retire,
    approved_launch_revoke as core_revoke,
    approved_launch_status as core_status,
    approved_launch_wire_schema_version as core_wire_version,
    evaluate_admission as core_evaluate, AdmissionEvaluationInputWire,
    LaunchGrantWire, SourceReportWire,
};
use serde::de::DeserializeOwned;
use std::path::Path;

fn deserialize_dict<T: DeserializeOwned>(
    dict: &Bound<'_, PyDict>,
    label: &str,
) -> PyResult<T> {
    serde_json::from_value(py_to_json_value(dict.as_any())?).map_err(|error| {
        PyValueError::new_err(format!(
            "{label} is not a valid wire dict: {error}"
        ))
    })
}

fn core_error(error: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(error.to_string())
}

#[pyfunction]
#[pyo3(name = "approved_launch_wire_schema_version")]
fn py_approved_launch_wire_schema_version() -> u32 {
    core_wire_version()
}

#[pyfunction]
#[pyo3(name = "approved_launch_evaluate_admission")]
fn py_approved_launch_evaluate_admission(
    py: Python<'_>,
    input: &Bound<'_, PyDict>,
    now_unix: i64,
) -> PyResult<PyObject> {
    let input: AdmissionEvaluationInputWire = deserialize_dict(input, "input")?;
    let decisions = py.allow_threads(|| core_evaluate(&input, now_unix));
    serialize_to_py(py, &decisions)
}

#[pyfunction]
#[pyo3(name = "approved_launch_dry_run")]
fn py_approved_launch_dry_run(
    py: Python<'_>,
    input: &Bound<'_, PyDict>,
    now_unix: i64,
) -> PyResult<PyObject> {
    let input: AdmissionEvaluationInputWire = deserialize_dict(input, "input")?;
    let decisions = py.allow_threads(|| core_dry_run(&input, now_unix));
    serialize_to_py(py, &decisions)
}

#[pyfunction]
#[pyo3(name = "approved_launch_grant")]
fn py_approved_launch_grant(
    py: Python<'_>,
    db_path: &str,
    grant: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let grant: LaunchGrantWire = deserialize_dict(grant, "grant")?;
    let path = db_path.to_owned();
    let result = py
        .allow_threads(|| core_grant(Path::new(&path), &grant))
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "approved_launch_revoke")]
fn py_approved_launch_revoke(
    py: Python<'_>,
    db_path: &str,
    project: &str,
    request_id: &str,
) -> PyResult<PyObject> {
    let path = db_path.to_owned();
    let project = project.to_owned();
    let request_id = request_id.to_owned();
    let result = py
        .allow_threads(|| core_revoke(Path::new(&path), &project, &request_id))
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "approved_launch_retire")]
fn py_approved_launch_retire(
    py: Python<'_>,
    db_path: &str,
    project: &str,
    request_id: &str,
) -> PyResult<PyObject> {
    let path = db_path.to_owned();
    let project = project.to_owned();
    let request_id = request_id.to_owned();
    let result = py
        .allow_threads(|| core_retire(Path::new(&path), &project, &request_id))
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "approved_launch_report_source")]
fn py_approved_launch_report_source(
    py: Python<'_>,
    db_path: &str,
    report: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let report: SourceReportWire = deserialize_dict(report, "report")?;
    let path = db_path.to_owned();
    let result = py
        .allow_threads(|| core_report_source(Path::new(&path), &report))
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "approved_launch_pause")]
fn py_approved_launch_pause(db_path: &str, at_unix: i64) -> PyResult<()> {
    core_pause(Path::new(db_path), at_unix).map_err(core_error)
}

#[pyfunction]
#[pyo3(name = "approved_launch_resume")]
fn py_approved_launch_resume(db_path: &str, at_unix: i64) -> PyResult<()> {
    core_resume(Path::new(db_path), at_unix).map_err(core_error)
}

#[pyfunction]
#[pyo3(name = "approved_launch_reserve")]
fn py_approved_launch_reserve(
    py: Python<'_>,
    db_path: &str,
    project: &str,
    request_id: &str,
    bead_id: &str,
    reserved_at: i64,
) -> PyResult<PyObject> {
    let path = db_path.to_owned();
    let project = project.to_owned();
    let request_id = request_id.to_owned();
    let bead_id = bead_id.to_owned();
    let result = py
        .allow_threads(|| {
            core_reserve(
                Path::new(&path),
                &project,
                &request_id,
                &bead_id,
                reserved_at,
            )
        })
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "approved_launch_mark_submitting")]
fn py_approved_launch_mark_submitting(
    py: Python<'_>,
    db_path: &str,
    project: &str,
    request_id: &str,
    proc_id: &str,
) -> PyResult<PyObject> {
    let path = db_path.to_owned();
    let project = project.to_owned();
    let request_id = request_id.to_owned();
    let proc_id = proc_id.to_owned();
    let result = py
        .allow_threads(|| {
            core_mark_submitting(
                Path::new(&path),
                &project,
                &request_id,
                &proc_id,
            )
        })
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "approved_launch_mark_submitted")]
fn py_approved_launch_mark_submitted(
    py: Python<'_>,
    db_path: &str,
    project: &str,
    request_id: &str,
    proc_id: &str,
    acked_at: i64,
) -> PyResult<PyObject> {
    let path = db_path.to_owned();
    let project = project.to_owned();
    let request_id = request_id.to_owned();
    let proc_id = proc_id.to_owned();
    let result = py
        .allow_threads(|| {
            core_mark_submitted(
                Path::new(&path),
                &project,
                &request_id,
                &proc_id,
                acked_at,
            )
        })
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "approved_launch_mark_launched", signature = (db_path, project, request_id, proc_id=None, acked_at=None))]
fn py_approved_launch_mark_launched(
    py: Python<'_>,
    db_path: &str,
    project: &str,
    request_id: &str,
    proc_id: Option<&str>,
    acked_at: Option<i64>,
) -> PyResult<PyObject> {
    let path = db_path.to_owned();
    let project = project.to_owned();
    let request_id = request_id.to_owned();
    let proc_id = proc_id.map(str::to_owned);
    let result = py
        .allow_threads(|| {
            core_mark_launched(
                Path::new(&path),
                &project,
                &request_id,
                proc_id.as_deref(),
                acked_at,
            )
        })
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "approved_launch_release")]
fn py_approved_launch_release(
    py: Python<'_>,
    db_path: &str,
    project: &str,
    request_id: &str,
) -> PyResult<PyObject> {
    let path = db_path.to_owned();
    let project = project.to_owned();
    let request_id = request_id.to_owned();
    let result = py
        .allow_threads(|| core_release(Path::new(&path), &project, &request_id))
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "approved_launch_status")]
fn py_approved_launch_status(
    py: Python<'_>,
    db_path: &str,
) -> PyResult<PyObject> {
    let path = db_path.to_owned();
    let result = py
        .allow_threads(|| core_status(Path::new(&path)))
        .map_err(core_error)?;
    serialize_to_py(py, &result)
}

pub(crate) fn register_approved_launch(
    module: &Bound<'_, PyModule>,
) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(
        py_approved_launch_wire_schema_version,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        py_approved_launch_evaluate_admission,
        module
    )?)?;
    module
        .add_function(wrap_pyfunction!(py_approved_launch_dry_run, module)?)?;
    module.add_function(wrap_pyfunction!(py_approved_launch_grant, module)?)?;
    module
        .add_function(wrap_pyfunction!(py_approved_launch_revoke, module)?)?;
    module
        .add_function(wrap_pyfunction!(py_approved_launch_retire, module)?)?;
    module.add_function(wrap_pyfunction!(
        py_approved_launch_report_source,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(py_approved_launch_pause, module)?)?;
    module
        .add_function(wrap_pyfunction!(py_approved_launch_resume, module)?)?;
    module
        .add_function(wrap_pyfunction!(py_approved_launch_reserve, module)?)?;
    module.add_function(wrap_pyfunction!(
        py_approved_launch_mark_submitting,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        py_approved_launch_mark_submitted,
        module
    )?)?;
    module.add_function(wrap_pyfunction!(
        py_approved_launch_mark_launched,
        module
    )?)?;
    module
        .add_function(wrap_pyfunction!(py_approved_launch_release, module)?)?;
    module
        .add_function(wrap_pyfunction!(py_approved_launch_status, module)?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
