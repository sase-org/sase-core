//! Bindings for the record of a renamed project's former keys.

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use pyo3::wrap_pyfunction;

use sase_core::artifact_link::{
    adopt_artifact_link_project_identity,
    artifact_link_project_identity_accepted_keys,
    parse_artifact_link_project_identity, ArtifactLinkProjectIdentityWire,
    ARTIFACT_LINK_PROJECT_IDENTITY_WIRE_SCHEMA_VERSION,
};

use super::artifact_link_error_to_pyerr;
use crate::json_bridge::{py_to_json_value, serialize_to_py};

fn project_identity_from_pydict(
    dict: &Bound<'_, PyDict>,
) -> PyResult<ArtifactLinkProjectIdentityWire> {
    serde_json::from_value(py_to_json_value(dict.as_any())?).map_err(|error| {
        PyValueError::new_err(format!(
            "record is not a valid ArtifactLinkProjectIdentityWire dict: {error}"
        ))
    })
}

/// Return the artifact-link project identity wire schema version.
#[pyfunction]
#[pyo3(name = "artifact_link_project_identity_wire_schema_version")]
pub(crate) fn py_artifact_link_project_identity_wire_schema_version() -> u64 {
    ARTIFACT_LINK_PROJECT_IDENTITY_WIRE_SCHEMA_VERSION
}

/// Strictly parse one canonical artifact-link project identity record.
#[pyfunction]
#[pyo3(name = "artifact_link_project_identity_parse")]
pub(crate) fn py_artifact_link_project_identity_parse(
    py: Python<'_>,
    payload: &str,
) -> PyResult<PyObject> {
    let record = parse_artifact_link_project_identity(payload)
        .map_err(artifact_link_error_to_pyerr)?;
    serialize_to_py(py, &record)
}

/// Return the project keys to accept, current key first.
#[pyfunction]
#[pyo3(
    name = "artifact_link_project_identity_accepted_keys",
    signature = (project_key, record=None)
)]
pub(crate) fn py_artifact_link_project_identity_accepted_keys(
    project_key: &str,
    record: Option<&Bound<'_, PyDict>>,
) -> PyResult<Vec<String>> {
    let record = record.map(project_identity_from_pydict).transpose()?;
    artifact_link_project_identity_accepted_keys(project_key, record.as_ref())
        .map_err(artifact_link_error_to_pyerr)
}

/// Return the record that adopts one former key, and its canonical JSON.
#[pyfunction]
#[pyo3(
    name = "artifact_link_project_identity_adopt",
    signature = (project_key, former_key, existing=None)
)]
pub(crate) fn py_artifact_link_project_identity_adopt(
    py: Python<'_>,
    project_key: &str,
    former_key: &str,
    existing: Option<&Bound<'_, PyDict>>,
) -> PyResult<PyObject> {
    let existing = existing.map(project_identity_from_pydict).transpose()?;
    let adoption = adopt_artifact_link_project_identity(
        project_key,
        former_key,
        existing.as_ref(),
    )
    .map_err(artifact_link_error_to_pyerr)?;
    serialize_to_py(py, &adoption)
}

pub(crate) fn register_artifact_link_project_identity(
    m: &Bound<'_, PyModule>,
) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(
        py_artifact_link_project_identity_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_artifact_link_project_identity_parse,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_artifact_link_project_identity_accepted_keys,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_artifact_link_project_identity_adopt,
        m
    )?)?;
    Ok(())
}
