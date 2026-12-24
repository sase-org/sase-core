//! Bindings for the rule that names the agents a bead's cancel stops.

use super::bead_result_to_py;
use crate::json_bridge::{py_to_json_value, serialize_to_py};
use crate::prelude::*;
use sase_core::bead::cancel::{
    bead_cancel_facts, bead_cancel_verdicts, bead_launch_close_events,
    BeadCancelRequestWire, BEAD_CANCEL_WIRE_SCHEMA_VERSION,
};

#[pyfunction]
#[pyo3(name = "bead_cancel_wire_schema_version")]
fn py_bead_cancel_wire_schema_version() -> u32 {
    BEAD_CANCEL_WIRE_SCHEMA_VERSION
}

/// Return how the given beads and their ancestors are closed.
///
/// Takes full bead IDs and leaves out unknown ones. The list goes into
/// `bead_cancel_verdicts` as `beads`. An unreadable store raises `ValueError`.
#[pyfunction]
#[pyo3(name = "bead_cancel_facts")]
fn py_bead_cancel_facts(
    py: Python<'_>,
    beads_dir: &str,
    bead_ids: Vec<String>,
) -> PyResult<PyObject> {
    let beads_dir = PathBuf::from(beads_dir);
    bead_result_to_py(
        py,
        py.allow_threads(|| bead_cancel_facts(&beads_dir, &bead_ids)),
    )
}

/// Return `{bead_id: event_id}` for the given beads that are closed now.
///
/// A launch on one of them records its event ID, so the closes already in
/// force never stop the new agent.
#[pyfunction]
#[pyo3(name = "bead_launch_close_events")]
fn py_bead_launch_close_events(
    py: Python<'_>,
    beads_dir: &str,
    bead_ids: Vec<String>,
) -> PyResult<PyObject> {
    let beads_dir = PathBuf::from(beads_dir);
    bead_result_to_py(
        py,
        py.allow_threads(|| bead_launch_close_events(&beads_dir, &bead_ids)),
    )
}

/// Return one verdict per agent turn, in request order.
///
/// `request` holds `beads` from `bead_cancel_facts` and `agents`, one dict of
/// launch facts per turn. Pure: it reads no store, process or clock.
#[pyfunction]
#[pyo3(name = "bead_cancel_verdicts")]
fn py_bead_cancel_verdicts<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request = serde_json::from_value::<BeadCancelRequestWire>(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid BeadCancelRequestWire dict: {error}"
        ))
    })?;
    let verdicts = py.allow_threads(|| bead_cancel_verdicts(&request));
    serialize_to_py(py, &verdicts)
}

/// Register the bead-cancel bindings on the extension module.
pub(crate) fn register_cancel(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(py_bead_cancel_wire_schema_version, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_cancel_facts, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_launch_close_events, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_cancel_verdicts, m)?)?;
    Ok(())
}

#[cfg(test)]
mod cancel_tests {
    use super::*;
    use crate::sase_core_rs;
    use serde_json::{json, Value};
    use tempfile::tempdir;

    fn call(
        module: &Bound<'_, PyModule>,
        name: &str,
        args: impl IntoPy<Py<pyo3::types::PyTuple>>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> Value {
        let result = module.getattr(name).unwrap().call(args, kwargs).unwrap();
        py_to_json_value(&result).unwrap()
    }

    fn agent(py: Python<'_>, event: Option<&str>) -> Py<PyDict> {
        let agent = PyDict::new_bound(py);
        agent.set_item("key", "/runs/one").unwrap();
        agent.set_item("launch_bead_id", "sase-1").unwrap();
        agent.set_item("launch_bead_close_event", event).unwrap();
        agent.unbind()
    }

    #[test]
    fn a_saved_close_reaches_the_rule_through_the_bindings() {
        pyo3::prepare_freethreaded_python();
        Python::with_gil(|py| {
            let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
            sase_core_rs(py, &module).unwrap();
            assert_eq!(
                call(&module, "bead_cancel_wire_schema_version", (), None),
                json!(1)
            );

            for keep_agents in [false, true] {
                let temp = tempdir().unwrap();
                call(
                    &module,
                    "bead_init_store",
                    (temp.path().to_str().unwrap(), "beads", "sase", "o@e.x"),
                    None,
                );
                let dir = temp.path().join("beads");
                let dir = dir.to_str().unwrap();
                let request = PyDict::new_bound(py);
                request.set_item("title", "Canceled").unwrap();
                request.set_item("issue_type", "plan").unwrap();
                request.set_item("tier", "epic").unwrap();
                request.set_item("now", "2026-01-01T00:00:00Z").unwrap();
                let created =
                    call(&module, "bead_create", (dir, &request), None);
                let bead = created["issue"]["id"].as_str().unwrap();
                assert_eq!(
                    call(
                        &module,
                        "bead_launch_close_events",
                        (dir, vec![bead]),
                        None
                    ),
                    json!({})
                );

                let kwargs = PyDict::new_bound(py);
                kwargs.set_item("reason", "Not needed").unwrap();
                kwargs.set_item("resolution", "canceled").unwrap();
                kwargs.set_item("origin", "human").unwrap();
                kwargs.set_item("keep_agents", keep_agents).unwrap();
                let closed = call(
                    &module,
                    "bead_close",
                    (dir, vec![bead]),
                    Some(&kwargs),
                );
                let event =
                    closed["issues"][0]["close_event_id"].as_str().unwrap();
                assert_eq!(
                    call(
                        &module,
                        "bead_launch_close_events",
                        (dir, vec![bead]),
                        None
                    ),
                    json!({ bead: event })
                );

                let facts = module
                    .getattr("bead_cancel_facts")
                    .unwrap()
                    .call1((dir, vec![bead]))
                    .unwrap();
                assert_eq!(
                    py_to_json_value(&facts).unwrap(),
                    json!([{
                        "issue_id": bead,
                        "parent_id": null,
                        "close": {
                            "event_id": event,
                            "resolution": "canceled",
                            "origin": "human",
                            "keep_agents": keep_agents,
                        },
                    }])
                );
                let request = PyDict::new_bound(py);
                let before = agent(py, None);
                before.bind(py).set_item("launch_bead_id", bead).unwrap();
                let after = agent(py, Some(event));
                after.bind(py).set_item("launch_bead_id", bead).unwrap();
                request.set_item("beads", facts).unwrap();
                request.set_item("agents", vec![before, after]).unwrap();
                let verdicts =
                    call(&module, "bead_cancel_verdicts", (request,), None);
                let (first, second) = if keep_agents {
                    (json!("keep_agents"), json!("keep_agents"))
                } else {
                    (Value::Null, json!("launched_after_cancel"))
                };
                assert_eq!(verdicts[0]["reason"], first);
                assert_eq!(verdicts[1]["reason"], second);
                assert_eq!(
                    verdicts[0]["verdict"],
                    if keep_agents { "leave_alone" } else { "stop" }
                );
                assert_eq!(verdicts[0]["close_event_id"], json!(event));
            }
        });
    }

    #[test]
    fn a_malformed_request_is_a_value_error() {
        pyo3::prepare_freethreaded_python();
        Python::with_gil(|py| {
            let request = PyDict::new_bound(py);
            request
                .set_item("agents", vec![PyDict::new_bound(py)])
                .unwrap();
            let error = py_bead_cancel_verdicts(py, &request).unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py));
        });
    }
}
