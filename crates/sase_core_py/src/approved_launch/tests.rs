use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::sase_core_rs;
use serde_json::json;

#[test]
fn approved_launch_bindings_are_registered() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "approved_launch_wire_schema_version",
            "approved_launch_evaluate_admission",
            "approved_launch_dry_run",
            "approved_launch_grant",
            "approved_launch_revoke",
            "approved_launch_retire",
            "approved_launch_report_source",
            "approved_launch_pause",
            "approved_launch_resume",
            "approved_launch_reserve",
            "approved_launch_mark_submitted",
            "approved_launch_mark_launched",
            "approved_launch_release",
            "approved_launch_status",
        ] {
            assert!(module.getattr(name).is_ok(), "missing {name}");
        }
        let version: u32 = module
            .getattr("approved_launch_wire_schema_version")
            .unwrap()
            .call0()
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(version, 1);
    });
}

#[test]
fn approved_launch_bindings_round_trip_and_persist_journal_records() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    let path = temp
        .path()
        .join("approved-launch.sqlite")
        .to_string_lossy()
        .into_owned();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let grant = json_value_to_py(
            py,
            &json!({
                "project": "sase",
                "bead_id": "sase-task-1",
                "request_id": "request-1",
                "generation": 1,
                "via": "bob-tag",
                "by": "bridge:bob_sase",
                "granted_at": 1_766_000_000_i64,
                "state": "granted"
            }),
        )
        .unwrap();
        let grant = grant.bind(py).downcast::<PyDict>().unwrap();
        let created = module
            .getattr("approved_launch_grant")
            .unwrap()
            .call1((&path, grant))
            .unwrap();
        let created = py_to_json_value(&created).unwrap();
        assert_eq!(created["state"], json!("granted"));

        let reserved = module
            .getattr("approved_launch_reserve")
            .unwrap()
            .call1((
                &path,
                "sase",
                "request-1",
                "sase-task-1",
                1_766_000_010_i64,
            ))
            .unwrap();
        let reserved = py_to_json_value(&reserved).unwrap();
        assert_eq!(reserved["state"], json!("reserved"));

        let status = module
            .getattr("approved_launch_status")
            .unwrap()
            .call1((&path,))
            .unwrap();
        let status = py_to_json_value(&status).unwrap();
        assert_eq!(status["schema_version"], json!(1));
        assert_eq!(status["grants"][0]["state"], json!("admitted"));
        assert_eq!(status["reservations"][0]["state"], json!("reserved"));
        assert_eq!(status["daily_counts"][0]["count"], json!(1));
    });
}
