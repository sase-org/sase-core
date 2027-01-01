//! Bead change ledger bindings: per-bead signals and per-session records.

use super::bead_result_to_py;
use crate::json_bridge::py_to_json_value;
use crate::prelude::*;
use sase_core::bead::change_ledger::{
    change_ledger_paths, list_session_records, prune_change_ledger,
    publish_change_signal, read_change_signal, read_session_record,
    tracked_bead_ids, update_session_record, BeadChangeSignalEventWire,
    BeadSessionRecordUpdateWire, CHANGE_LEDGER_WIRE_SCHEMA_VERSION,
};

#[pyfunction]
#[pyo3(name = "bead_change_ledger_wire_schema_version")]
fn py_bead_change_ledger_wire_schema_version() -> u32 {
    CHANGE_LEDGER_WIRE_SCHEMA_VERSION
}

/// Return the `signal_path` and `record_path` of one session and bead.
#[pyfunction]
#[pyo3(name = "bead_change_ledger_paths")]
fn py_bead_change_ledger_paths(
    py: Python<'_>,
    root: &str,
    session_id: &str,
    bead_id: &str,
) -> PyResult<PyObject> {
    let root = PathBuf::from(root);
    bead_result_to_py(py, change_ledger_paths(&root, session_id, bead_id))
}

/// Add must-read events to a bead's signal.
#[pyfunction]
#[pyo3(name = "bead_change_signal_publish")]
fn py_bead_change_signal_publish(
    py: Python<'_>,
    root: &str,
    bead_id: &str,
    events: &Bound<'_, PyList>,
) -> PyResult<PyObject> {
    let root = PathBuf::from(root);
    let events: Vec<BeadChangeSignalEventWire> =
        parse_argument(events.as_any(), "BeadChangeSignalEventWire list")?;
    bead_result_to_py(
        py,
        py.allow_threads(|| publish_change_signal(&root, bead_id, &events)),
    )
}

/// Read a bead's signal, or `None` when it is missing or damaged.
#[pyfunction]
#[pyo3(name = "bead_change_signal_read")]
fn py_bead_change_signal_read(
    py: Python<'_>,
    root: &str,
    bead_id: &str,
) -> PyResult<PyObject> {
    let root = PathBuf::from(root);
    bead_result_to_py(
        py,
        py.allow_threads(|| read_change_signal(&root, bead_id)),
    )
}

/// Apply one update to a session's record of a bead.
#[pyfunction]
#[pyo3(name = "bead_change_session_update")]
fn py_bead_change_session_update(
    py: Python<'_>,
    root: &str,
    update: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let root = PathBuf::from(root);
    let update: BeadSessionRecordUpdateWire =
        parse_argument(update.as_any(), "BeadSessionRecordUpdateWire dict")?;
    bead_result_to_py(
        py,
        py.allow_threads(|| update_session_record(&root, &update)),
    )
}

/// Read a session's record of a bead, or `None` when missing or damaged.
#[pyfunction]
#[pyo3(name = "bead_change_session_read")]
fn py_bead_change_session_read(
    py: Python<'_>,
    root: &str,
    session_id: &str,
    bead_id: &str,
) -> PyResult<PyObject> {
    let root = PathBuf::from(root);
    bead_result_to_py(
        py,
        py.allow_threads(|| read_session_record(&root, session_id, bead_id)),
    )
}

/// Read every session's record of one bead.
#[pyfunction]
#[pyo3(name = "bead_change_session_list")]
fn py_bead_change_session_list(
    py: Python<'_>,
    root: &str,
    bead_id: &str,
) -> PyResult<PyObject> {
    let root = PathBuf::from(root);
    bead_result_to_py(
        py,
        py.allow_threads(|| list_session_records(&root, bead_id)),
    )
}

/// List the beads that at least one session has a record for.
#[pyfunction]
#[pyo3(name = "bead_change_ledger_tracked_beads")]
fn py_bead_change_ledger_tracked_beads(
    py: Python<'_>,
    root: &str,
) -> PyResult<PyObject> {
    let root = PathBuf::from(root);
    bead_result_to_py(py, py.allow_threads(|| tracked_bead_ids(&root)))
}

/// Remove signals and records that nothing has touched for 30 days.
#[pyfunction]
#[pyo3(name = "bead_change_ledger_prune")]
fn py_bead_change_ledger_prune(
    py: Python<'_>,
    root: &str,
) -> PyResult<PyObject> {
    let root = PathBuf::from(root);
    bead_result_to_py(py, py.allow_threads(|| prune_change_ledger(&root)))
}

fn parse_argument<T: serde::de::DeserializeOwned>(
    argument: &Bound<'_, PyAny>,
    label: &str,
) -> PyResult<T> {
    serde_json::from_value(py_to_json_value(argument)?).map_err(|error| {
        PyValueError::new_err(format!(
            "argument is not a valid {label}: {error}"
        ))
    })
}

pub(crate) fn register_change_ledger(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(
        py_bead_change_ledger_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_bead_change_ledger_paths, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_change_signal_publish, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_change_signal_read, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_change_session_update, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_change_session_read, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_change_session_list, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_change_ledger_tracked_beads, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_change_ledger_prune, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sase_core_rs;
    use tempfile::tempdir;

    /// Drives the bindings from Python, then finds the unread events the way
    /// the reminder and the Claude hook do: standard library only, from the
    /// two files, with the path rule the core module documents.
    const SCRIPT: &str = r#"
import json
import os

SAFE = b"abcdefghijklmnopqrstuvwxyz0123456789._-"
AT = "2026-12-22T19:00:00+00:00"
bead, session = "Demo-1.2", "user.host/demo"


def component(value):
    return "".join(
        chr(byte) if byte in SAFE else f"%{byte:02X}"
        for byte in value.encode()
    )


def load(path):
    try:
        with open(path, encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return None


def unread():
    signal = load(os.path.join(root, "signals", component(bead) + ".json"))
    record = load(
        os.path.join(
            root, "sessions", component(bead), component(session) + ".json"
        )
    )
    if not signal or not record or record["baseline"] is None:
        return []
    seen = {
        *record["baseline"]["event_ids"],
        *record["read"],
        *record["written"],
    }
    return [
        event["event_id"]
        for event in signal["events"]
        if event["event_id"] not in seen
    ]


def event(event_id):
    return {
        "event_id": event_id,
        "kind": "note_added",
        "fields": [],
        "origin": "human",
        "actor": "user",
        "timestamp": AT,
    }


def update(**steps):
    return core.bead_change_session_update(
        root, {"session_id": session, "bead_id": bead, "at": AT, **steps}
    )


assert core.bead_change_ledger_wire_schema_version() == 1
assert core.bead_change_signal_read(root, bead) is None
assert core.bead_change_session_read(root, session, bead) is None
assert core.bead_change_ledger_tracked_beads(root) == []

assert core.bead_change_signal_publish(root, bead, [event("e1")])["changed"]
assert unread() == []
assert update(baseline_event_ids=["e1"])["changed"]
published = core.bead_change_signal_publish(
    root, bead, [event("e1"), event("e2"), event("e3"), event("e4")]
)
assert published["signal"] == core.bead_change_signal_read(root, bead)
assert unread() == ["e2", "e3", "e4"]
update(written_event_ids=["e3"], shown_event_ids=["e2", "e4"])
assert unread() == ["e2", "e4"]
record = update(read_event_ids=["e2"], cutoff_event_ids=["e4"])["record"]
assert unread() == ["e4"]
assert record["cutoff"]["event_ids"] == ["e4"]
assert record == core.bead_change_session_read(root, session, bead)
assert core.bead_change_session_list(root, bead) == [record]
assert update(clear_cutoff=True)["record"]["cutoff"] is None
assert "role" not in record

helper = {"session_id": "helper", "bead_id": bead, "at": AT}
core.bead_change_session_update(root, dict(helper, role="follower", baseline_event_ids=[]))
core.bead_change_session_update(root, dict(helper, read_event_ids=["e2"]))
assert core.bead_change_session_read(root, "helper", bead)["role"] == "follower"
core.bead_change_session_update(root, dict(helper, role="owner"))
assert core.bead_change_session_list(root, bead)[0]["role"] == "owner"
relaunch = dict(helper, at="2099-01-01T00:00:00Z", role="follower")
assert core.bead_change_session_update(root, relaunch)["record"]["role"] == "follower"

assert core.bead_change_ledger_tracked_beads(root) == [bead]
assert core.bead_change_ledger_paths(root, session, bead) == {
    "signal_path": os.path.join(root, "signals", component(bead) + ".json"),
    "record_path": os.path.join(
        root, "sessions", component(bead), component(session) + ".json"
    ),
}
assert core.bead_change_ledger_prune(root) == {
    "removed_signals": 0,
    "removed_records": 0,
    "removed_temporaries": 0,
}

for call in (
    lambda: update(seen_event_ids=["e1"]),
    lambda: update(role="observer"),
    lambda: core.bead_change_signal_publish(root, bead, [{"event_id": "e1"}]),
    lambda: core.bead_change_signal_read(root, "../escape"),
):
    try:
        call()
    except ValueError:
        pass
    else:
        raise AssertionError("expected ValueError")
"#;

    #[test]
    fn change_ledger_bindings_match_a_standard_library_reader() {
        pyo3::prepare_freethreaded_python();
        Python::with_gil(|py| {
            let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
            sase_core_rs(py, &module).unwrap();
            let temp = tempdir().unwrap();
            let globals = PyDict::new_bound(py);
            globals.set_item("core", module).unwrap();
            globals
                .set_item("root", temp.path().to_str().unwrap())
                .unwrap();
            if let Err(error) = py.run_bound(SCRIPT, Some(&globals), None) {
                error.print(py);
                panic!("the binding script failed: {error}");
            }
        });
    }
}
