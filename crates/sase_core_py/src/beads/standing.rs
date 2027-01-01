//! Standing-task mutations and paged run history.

use super::{bead_mutation_to_py, bead_result_to_py};
use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;
use pyo3::wrap_pyfunction;
use sase_core::bead::mutation::{
    hold_standing_run, pause_standing_task, resume_standing_task,
    settle_standing_run, start_standing_run, store_reviewed_verdict,
};
use sase_core::bead::reviewed_verdict::{
    reviewed_verdict, BeadStoreReviewedVerdictRequestWire,
};
use sase_core::bead::standing::{
    bead_runs, BeadSettleRunRequestWire, BeadStartRunRequestWire,
};
use sase_core::bead::standing_log::{standing_log, StandingLogRequestWire};
use std::collections::BTreeMap;
use std::path::Path;

#[pyfunction]
#[pyo3(name = "bead_standing_pause", signature = (beads_dir, issue_id, reason, now=None, origin=None))]
fn py_bead_standing_pause(
    py: Python<'_>,
    beads_dir: &str,
    issue_id: &str,
    reason: &str,
    now: Option<String>,
    origin: Option<&str>,
) -> PyResult<PyObject> {
    bead_mutation_to_py(py, origin, || {
        pause_standing_task(Path::new(beads_dir), issue_id, reason, now)
    })
}

#[pyfunction]
#[pyo3(name = "bead_standing_resume", signature = (beads_dir, issue_id, now=None, origin=None))]
fn py_bead_standing_resume(
    py: Python<'_>,
    beads_dir: &str,
    issue_id: &str,
    now: Option<String>,
    origin: Option<&str>,
) -> PyResult<PyObject> {
    bead_mutation_to_py(py, origin, || {
        resume_standing_task(Path::new(beads_dir), issue_id, now)
    })
}

#[pyfunction]
#[pyo3(name = "bead_standing_start", signature = (beads_dir, request, origin=None))]
fn py_bead_standing_start(
    py: Python<'_>,
    beads_dir: &str,
    request: &Bound<'_, PyDict>,
    origin: Option<&str>,
) -> PyResult<PyObject> {
    let request: BeadStartRunRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|err| {
        PyValueError::new_err(format!("invalid standing start request: {err}"))
    })?;
    bead_mutation_to_py(py, origin, || {
        start_standing_run(Path::new(beads_dir), request)
    })
}

#[pyfunction]
#[pyo3(name = "bead_standing_hold", signature = (beads_dir, external_ref, now=None, origin=None))]
fn py_bead_standing_hold(
    py: Python<'_>,
    beads_dir: &str,
    external_ref: &str,
    now: Option<String>,
    origin: Option<&str>,
) -> PyResult<PyObject> {
    bead_mutation_to_py(py, origin, || {
        hold_standing_run(Path::new(beads_dir), external_ref, now)
    })
}

#[pyfunction]
#[pyo3(name = "bead_standing_settle", signature = (beads_dir, run_id, request, origin=None))]
fn py_bead_standing_settle(
    py: Python<'_>,
    beads_dir: &str,
    run_id: &str,
    request: &Bound<'_, PyDict>,
    origin: Option<&str>,
) -> PyResult<PyObject> {
    let request: BeadSettleRunRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|err| {
        PyValueError::new_err(format!("invalid standing settle request: {err}"))
    })?;
    bead_mutation_to_py(py, origin, || {
        settle_standing_run(Path::new(beads_dir), run_id, request)
    })
}

/// Store the host's verdict on the closed bead of a reviewed run.
#[pyfunction]
#[pyo3(name = "bead_store_reviewed_verdict", signature = (beads_dir, issue_id, request, origin=None))]
fn py_bead_store_reviewed_verdict(
    py: Python<'_>,
    beads_dir: &str,
    issue_id: &str,
    request: &Bound<'_, PyDict>,
    origin: Option<&str>,
) -> PyResult<PyObject> {
    let request: BeadStoreReviewedVerdictRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|err| {
        PyValueError::new_err(format!(
            "invalid reviewed verdict request: {err}"
        ))
    })?;
    bead_mutation_to_py(py, origin, || {
        store_reviewed_verdict(Path::new(beads_dir), issue_id, request)
    })
}

/// Read the verdict on a reviewed run's current close, or return `None`.
///
/// Takes the bead's `task_type_fields` and its `closed_at`, which is `None`
/// while the bead is open.
#[pyfunction]
#[pyo3(name = "bead_reviewed_verdict", signature = (task_type_fields, closed_at))]
fn py_bead_reviewed_verdict(
    py: Python<'_>,
    task_type_fields: BTreeMap<String, String>,
    closed_at: Option<&str>,
) -> PyResult<PyObject> {
    serialize_to_py(py, &reviewed_verdict(&task_type_fields, closed_at))
}

#[pyfunction]
#[pyo3(name = "bead_runs", signature = (beads_dir, issue_id, limit=20))]
fn py_bead_runs(
    py: Python<'_>,
    beads_dir: &str,
    issue_id: &str,
    limit: usize,
) -> PyResult<PyObject> {
    bead_result_to_py(
        py,
        py.allow_threads(|| bead_runs(Path::new(beads_dir), issue_id, limit)),
    )
}

/// Return the log of one standing task, or one log across several.
///
/// The request holds the clock, the time zone and one source per task. See
/// `StandingLogRequestWire` and `StandingLogWire`.
#[pyfunction]
#[pyo3(name = "bead_standing_log", signature = (request))]
fn py_bead_standing_log(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request: StandingLogRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|err| {
        PyValueError::new_err(format!("invalid standing log request: {err}"))
    })?;
    bead_result_to_py(py, py.allow_threads(|| standing_log(&request)))
}

pub(super) fn register_standing(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(py_bead_standing_pause, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_standing_resume, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_standing_start, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_standing_hold, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_standing_settle, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_store_reviewed_verdict, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_reviewed_verdict, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_runs, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_standing_log, m)?)?;
    Ok(())
}
