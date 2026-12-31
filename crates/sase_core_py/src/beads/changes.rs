//! `bead_unread_changes` binding: what one agent session still has to read.

use super::bead_result_to_py;
use crate::json_bridge::py_to_json_value;
use crate::prelude::*;
use sase_core::bead::changes::{
    unread_bead_changes, BeadUnreadChangesRequestWire,
    BEAD_CHANGES_WIRE_SCHEMA_VERSION,
};
use sase_core::bead::BeadTouchMemberQueryWire;

#[pyfunction]
#[pyo3(name = "bead_changes_wire_schema_version")]
fn py_bead_changes_wire_schema_version() -> u32 {
    BEAD_CHANGES_WIRE_SCHEMA_VERSION
}

/// Return the changes on one bead that an agent session has not read.
///
/// `session_members` is the same dict `bead_touch_member_query` takes.
/// `other_agents` says whether other agents' changes count. The answer
/// carries every event ID on the bead beside the unread `changes`; it holds
/// no note or field text. An unknown bead raises `ValueError`.
#[pyfunction]
#[pyo3(name = "bead_unread_changes")]
fn py_bead_unread_changes<'py>(
    py: Python<'py>,
    beads_dir: &str,
    bead_id: &str,
    seen_ids: Vec<String>,
    session_members: &Bound<'py, PyDict>,
    other_agents: bool,
) -> PyResult<PyObject> {
    let session = serde_json::from_value::<BeadTouchMemberQueryWire>(
        py_to_json_value(session_members.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "session_members is not a valid BeadTouchMemberQueryWire dict: {error}"
        ))
    })?;
    let request = BeadUnreadChangesRequestWire {
        seen_ids: seen_ids.into_iter().collect(),
        session,
        other_agents,
    };
    let beads_dir = PathBuf::from(beads_dir);
    bead_result_to_py(
        py,
        py.allow_threads(|| unread_bead_changes(&beads_dir, bead_id, &request)),
    )
}

/// Register the unread-changes bindings on the extension module.
pub(crate) fn register_changes(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(py_bead_changes_wire_schema_version, m)?)?;
    m.add_function(wrap_pyfunction!(py_bead_unread_changes, m)?)?;
    Ok(())
}

#[cfg(test)]
mod changes_tests {
    use super::*;
    use crate::sase_core_rs;
    use serde_json::{json, Value};
    use tempfile::tempdir;

    const AGENT: &str = "bryan.athena.worker";

    fn call(
        module: &Bound<'_, PyModule>,
        name: &str,
        args: impl IntoPy<Py<pyo3::types::PyTuple>>,
        origin: Option<&str>,
    ) -> PyResult<Value> {
        let kwargs = PyDict::new_bound(module.py());
        if let Some(origin) = origin {
            kwargs.set_item("origin", origin)?;
        }
        let result = module.getattr(name)?.call(args, Some(&kwargs))?;
        py_to_json_value(&result)
    }

    #[test]
    fn mutating_bindings_accept_an_origin_that_defaults_to_absent() {
        pyo3::prepare_freethreaded_python();
        Python::with_gil(|py| {
            let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
            sase_core_rs(py, &module).unwrap();
            for name in [
                "bead_create",
                "bead_update",
                "bead_update_many",
                "bead_append_note",
                "bead_note_edit",
                "bead_note_remove",
                "bead_plus_one",
                "bead_snooze",
                "bead_snooze_cancel",
                "bead_claim_for_agent_launch",
                "bead_claim_for_agent_wait",
                "bead_release_agent_claim",
                "bead_preclaim_epic_work",
                "bead_open",
                "bead_close",
                "bead_recover_failed_closes",
                "bead_record_return",
                "bead_record_contribution",
                "bead_remove",
                "bead_remove_many",
                "bead_set_link_projections",
                "bead_dep_add",
                "bead_dep_remove",
                "bead_mark_ready_to_work",
                "bead_unmark_ready_to_work",
                "bead_cli_execute",
            ] {
                let signature: String = module
                    .getattr(name)
                    .unwrap()
                    .getattr("__text_signature__")
                    .unwrap()
                    .extract()
                    .unwrap();
                assert!(
                    signature.ends_with("origin=None)"),
                    "{name}{signature}"
                );
            }
        });
    }

    #[test]
    fn unread_changes_binding_round_trips_stamped_mutations() {
        pyo3::prepare_freethreaded_python();
        Python::with_gil(|py| {
            let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
            sase_core_rs(py, &module).unwrap();
            assert_eq!(py_bead_changes_wire_schema_version(), 1);

            let temp = tempdir().unwrap();
            let root = temp.path().to_str().unwrap();
            init_store(&module, root);
            let beads_dir = temp.path().join("beads");
            let path = beads_dir.to_str().unwrap();
            let fields = PyDict::new_bound(py);
            fields.set_item("title", "Worked bead").unwrap();
            fields.set_item("issue_type", "plan").unwrap();
            fields.set_item("tier", "epic").unwrap();
            let created =
                call(&module, "bead_create", (path, fields), Some("human"))
                    .unwrap();
            let id = created["issue"]["id"].as_str().unwrap().to_string();

            let note = (path, id.as_str(), "Keep the JSON shape.");
            call(&module, "bead_append_note", note, Some("human")).unwrap();
            let argv = vec!["update", id.as_str(), "--title", "Renamed"];
            let cli = (argv, vec![path], path, root, false);
            let outcome =
                call(&module, "bead_cli_execute", cli, Some("bridge")).unwrap();
            assert_eq!(outcome["exit_code"], json!(0), "{outcome}");
            let own = (path, id.as_str(), "Done.", AGENT);
            call(&module, "bead_append_note", own, Some("agent")).unwrap();

            let session = PyDict::new_bound(py);
            let member = PyDict::new_bound(py);
            member.set_item("globalized_name", AGENT).unwrap();
            session.set_item("members", vec![member]).unwrap();
            let none: Vec<String> = Vec::new();
            let query = (path, id.as_str(), none, &session, true);
            let answer =
                call(&module, "bead_unread_changes", query, None).unwrap();
            assert_eq!(answer["schema_version"], json!(1));
            assert_eq!(answer["issue_id"], json!(id));
            assert_eq!(answer["event_ids"].as_array().unwrap().len(), 4);
            let changes = answer["changes"].as_array().unwrap();
            assert_eq!(changes.len(), 2);
            assert_eq!(changes[0]["kind"], json!("note_added"));
            assert_eq!(changes[0]["origin"], json!("human"));
            assert_eq!(changes[1]["kind"], json!("fields_edited"));
            assert_eq!(changes[1]["fields"], json!(["title"]));
            assert_eq!(changes[1]["origin"], json!("bridge"));

            let seen: Vec<String> =
                serde_json::from_value(answer["event_ids"].clone()).unwrap();
            let query = (path, id.as_str(), seen, &session, true);
            let answer =
                call(&module, "bead_unread_changes", query, None).unwrap();
            assert_eq!(answer["changes"], json!([]));

            let error = call(&module, "bead_append_note", note, Some("robot"))
                .unwrap_err()
                .to_string();
            assert!(error.contains("invalid bead event origin: robot"));
            let missing: Vec<String> = Vec::new();
            let query = (path, "sase-404", missing, &session, true);
            call(&module, "bead_unread_changes", query, None)
                .expect_err("an unknown bead must fail");
        });
    }

    fn init_store(module: &Bound<'_, PyModule>, root: &str) {
        module
            .getattr("bead_init_store")
            .unwrap()
            .call1((root, "beads", "sase", "owner@example.com"))
            .unwrap();
    }
}
