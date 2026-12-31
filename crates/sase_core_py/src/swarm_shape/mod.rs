//! Task swarm dependency and ownership analysis.

use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;
use pyo3::wrap_pyfunction;
use sase_core::swarm_shape::{analyze_swarm_shape, SwarmShapeRequestWire};

#[pyfunction]
#[pyo3(name = "analyze_swarm_shape")]
fn py_analyze_swarm_shape<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: SwarmShapeRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!("invalid swarm shape request: {error}"))
    })?;
    let shape = py.allow_threads(|| analyze_swarm_shape(&request));
    serialize_to_py(py, &shape)
}

pub(crate) fn register_swarm_shape(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(py_analyze_swarm_shape, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
