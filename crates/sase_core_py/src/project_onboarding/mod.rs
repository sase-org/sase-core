//! Project-onboarding bindings: classify candidates, evaluate
//! repository-creation forms, and derive onboarding plans.

use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;

use pyo3::wrap_pyfunction;
use sase_core::project_onboarding::{
    check_automatic_project_add,
    classify_project_candidates as core_classify_project_candidates,
    evaluate_repo_creation_form as core_evaluate_repo_creation_form,
    match_configured_projects, match_project_onboarding_record,
    plan_project_onboarding as core_plan_project_onboarding,
    project_onboarding_wire_schema_version as core_wire_version,
    CreationFormRequestWire, ProjectCandidateInputWire, ProjectOnboardingError,
    ProjectOnboardingPlanInputWire,
};

fn project_onboarding_error_to_pyerr(error: ProjectOnboardingError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn call_matching_policy<I, O>(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
    policy: fn(&I) -> Result<O, ProjectOnboardingError>,
) -> PyResult<PyObject>
where
    I: serde::de::DeserializeOwned + Sync,
    O: serde::Serialize + Send,
{
    let input: I = serde_json::from_value(py_to_json_value(request.as_any())?)
        .map_err(|error| {
            PyValueError::new_err(format!(
                "invalid project matching request: {error}"
            ))
        })?;
    let result = py
        .allow_threads(|| policy(&input))
        .map_err(project_onboarding_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

/// Match configured entries against this machine's observed registrations.
#[pyfunction]
#[pyo3(name = "match_configured_projects")]
fn py_match_configured_projects(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    call_matching_policy(py, request, match_configured_projects)
}

/// Select a unique registration when gathering onboarding facts.
#[pyfunction]
#[pyo3(name = "match_project_onboarding_record")]
fn py_match_project_onboarding_record(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    call_matching_policy(py, request, match_project_onboarding_record)
}

/// Recheck the locked binding and automatic-only blockers before applying.
#[pyfunction]
#[pyo3(name = "check_automatic_project_add")]
fn py_check_automatic_project_add(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    call_matching_policy(py, request, check_automatic_project_add)
}

/// Return the project-onboarding wire schema version.
#[pyfunction]
#[pyo3(name = "project_onboarding_wire_schema_version")]
fn py_project_onboarding_wire_schema_version() -> u32 {
    core_wire_version()
}

/// Classify project candidates into grouped and search-only rows.
#[pyfunction]
#[pyo3(name = "classify_project_candidates")]
fn py_classify_project_candidates<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: ProjectCandidateInputWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid ProjectCandidateInputWire dict: {error}"
        ))
    })?;
    let result = py
        .allow_threads(|| core_classify_project_candidates(&request))
        .map_err(project_onboarding_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

/// Evaluate a repository creation form in strict or lenient mode.
#[pyfunction]
#[pyo3(name = "evaluate_repo_creation_form")]
fn py_evaluate_repo_creation_form<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: CreationFormRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid CreationFormRequestWire dict: {error}"
        ))
    })?;
    let result = py
        .allow_threads(|| core_evaluate_repo_creation_form(&request))
        .map_err(project_onboarding_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

/// Derive an onboarding plan from intent and observed facts.
#[pyfunction]
#[pyo3(name = "plan_project_onboarding")]
fn py_plan_project_onboarding<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: ProjectOnboardingPlanInputWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid ProjectOnboardingPlanInputWire dict: {error}"
        ))
    })?;
    let result = py
        .allow_threads(|| core_plan_project_onboarding(&request))
        .map_err(project_onboarding_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

pub(crate) fn register_project_onboarding(
    m: &Bound<'_, PyModule>,
) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(
        py_project_onboarding_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_classify_project_candidates, m)?)?;
    m.add_function(wrap_pyfunction!(py_match_configured_projects, m)?)?;
    m.add_function(wrap_pyfunction!(py_match_project_onboarding_record, m)?)?;
    m.add_function(wrap_pyfunction!(py_check_automatic_project_add, m)?)?;
    m.add_function(wrap_pyfunction!(py_evaluate_repo_creation_form, m)?)?;
    m.add_function(wrap_pyfunction!(py_plan_project_onboarding, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
