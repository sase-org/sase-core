use pyo3::wrap_pyfunction;
use sase_core::agent_name_sources::{
    agent_name_sources_signature, scan_agent_name_sources,
    AgentNameSourcesRequestWire,
};

use crate::json_bridge::{json_value_from_pydict, serialize_to_py};
use crate::prelude::*;

fn scan_request(
    dict: &Bound<'_, PyDict>,
) -> PyResult<AgentNameSourcesRequestWire> {
    let mut request: AgentNameSourcesRequestWire = serde_json::from_value(
        json_value_from_pydict(dict)?,
    )
    .map_err(|err| {
        PyValueError::new_err(format!("invalid name sources request: {err}"))
    })?;
    request.pathlib_312 = dict.py().version_info().minor == 12;
    Ok(request)
}

#[pyfunction]
#[pyo3(name = "scan_agent_name_sources")]
fn py_scan_agent_name_sources(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = scan_request(request)?;
    let out = py.allow_threads(|| scan_agent_name_sources(&request));
    serialize_to_py(py, &out)
}

#[pyfunction]
#[pyo3(name = "agent_name_sources_signature")]
fn py_agent_name_sources_signature(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<Option<String>> {
    let request = scan_request(request)?;
    Ok(py.allow_threads(|| agent_name_sources_signature(&request)))
}

pub(crate) fn register_agent_name_sources(
    m: &Bound<'_, PyModule>,
) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(py_scan_agent_name_sources, m)?)?;
    m.add_function(wrap_pyfunction!(py_agent_name_sources_signature, m)?)?;
    Ok(())
}
