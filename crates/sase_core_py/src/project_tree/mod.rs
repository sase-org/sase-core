//! Project-tree binding.

use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;

use pyo3::wrap_pyfunction;
use sase_core::project_tree::{build_project_tree, ProjectTreeInputWire};

/// Build the ordered project tree and its problems.
#[pyfunction]
#[pyo3(name = "build_project_tree")]
fn py_build_project_tree(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let input: ProjectTreeInputWire = serde_json::from_value(py_to_json_value(
        request.as_any(),
    )?)
    .map_err(|error| {
        PyValueError::new_err(format!("invalid project tree request: {error}"))
    })?;
    let tree = py
        .allow_threads(|| build_project_tree(&input))
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &tree)
}

pub(crate) fn register_project_tree(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(py_build_project_tree, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
