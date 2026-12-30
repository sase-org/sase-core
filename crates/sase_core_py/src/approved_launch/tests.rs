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
            "approved_launch_mark_submitting",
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
        assert_eq!(version, 2);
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
        assert_eq!(status["schema_version"], json!(2));
        assert_eq!(status["grants"][0]["state"], json!("admitted"));
        assert_eq!(status["reservations"][0]["state"], json!("reserved"));
        assert_eq!(
            status["reservations"][0]["submit_phase"],
            json!("preparing")
        );
        assert_eq!(status["daily_counts"][0]["count"], json!(1));

        let mark_submitting =
            module.getattr("approved_launch_mark_submitting").unwrap();
        let submitting = mark_submitting
            .call1((&path, "sase", "request-1", "proc-1"))
            .unwrap();
        let submitting = py_to_json_value(&submitting).unwrap();
        assert_eq!(submitting["state"], json!("reserved"));
        assert_eq!(submitting["submit_phase"], json!("submitting"));
        assert_eq!(submitting["proc_id"], json!("proc-1"));
        let refused = mark_submitting
            .call1((&path, "sase", "request-1", "proc-2"))
            .unwrap_err();
        assert!(refused.is_instance_of::<PyValueError>(py));
    });
}

#[test]
fn approved_launch_evaluate_admission_proves_in_progress_reservation() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let now = 1_766_000_000_i64;
        let input = json_value_to_py(
            py,
            &json!({
                "grants": [{
                    "project": "sase",
                    "bead_id": "sase-task-1",
                    "request_id": "request-1",
                    "generation": 1,
                    "via": "bob-tag",
                    "by": "bridge:bob_sase",
                    "granted_at": now,
                    "state": "admitted"
                }],
                "project_beads": [{
                    "project": "sase",
                    "issues": [{
                        "id": "sase-task-1",
                        "title": "Task",
                        "status": "in_progress",
                        "issue_type": "task"
                    }]
                }],
                "launch_proofs": [],
                "source_reports": [{
                    "via": "bob-tag",
                    "intake": "on",
                    "unreviewed": 0,
                    "observed_at": now
                }],
                "reservations": [{
                    "project": "sase",
                    "request_id": "request-1",
                    "bead_id": "sase-task-1",
                    "state": "submitted",
                    "proc_id": "proc-1",
                    "acked_at": now,
                    "reserved_at": now,
                    "admitted_day": "2025-12-24"
                }],
                "paused": false,
                "daily_admitted": 0,
                "tick_admitted": 0,
                "config": {
                    "daily_cap": 12,
                    "tick_cap": 5,
                    "unreviewed_hold": 8,
                    "report_max_age_seconds": 600
                }
            }),
        )
        .unwrap();
        let input = input.bind(py).downcast::<PyDict>().unwrap();
        let decisions = module
            .getattr("approved_launch_evaluate_admission")
            .unwrap()
            .call1((input, now))
            .unwrap();
        let decisions = py_to_json_value(&decisions).unwrap();
        assert_eq!(decisions[0]["verdict"], json!("retire"));
        assert_eq!(decisions[0]["reason_code"], json!("launch_proven"));
    });
}

#[test]
fn approved_launch_evaluate_admission_settles_a_refused_submit() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let now = 1_766_000_000_i64;
        let input = json_value_to_py(
            py,
            &json!({
                "grants": [{
                    "project": "sase",
                    "bead_id": "sase-task-1",
                    "request_id": "request-1",
                    "generation": 1,
                    "via": "bob-tag",
                    "by": "bridge:bob_sase",
                    "granted_at": now,
                    "state": "admitted"
                }],
                "project_beads": [{
                    "project": "sase",
                    "issues": [{
                        "id": "sase-task-1",
                        "title": "Task",
                        "status": "open",
                        "issue_type": "task"
                    }]
                }],
                "launch_refusals": [{
                    "project": "sase",
                    "request_id": "request-1",
                    "bead_id": "sase-task-1",
                    "proc_id": "proc-1"
                }],
                "reservations": [{
                    "project": "sase",
                    "request_id": "request-1",
                    "bead_id": "sase-task-1",
                    "state": "submitted",
                    "proc_id": "proc-1",
                    "acked_at": now,
                    "reserved_at": now,
                    "admitted_day": "2025-12-24"
                }],
                "paused": false,
                "daily_admitted": 1,
                "tick_admitted": 0,
                "config": {
                    "daily_cap": 12,
                    "tick_cap": 5,
                    "unreviewed_hold": 8,
                    "report_max_age_seconds": 600
                }
            }),
        )
        .unwrap();
        let input = input.bind(py).downcast::<PyDict>().unwrap();
        let decisions = module
            .getattr("approved_launch_evaluate_admission")
            .unwrap()
            .call1((input, now))
            .unwrap();
        let decisions = py_to_json_value(&decisions).unwrap();
        assert_eq!(decisions[0]["verdict"], json!("retire"));
        assert_eq!(decisions[0]["reason_code"], json!("launch_refused"));
    });
}

#[test]
fn approved_launch_evaluate_admission_resumes_a_preparing_reservation() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let now = 1_766_000_000_i64;
        let decide = |reservation: serde_json::Value| {
            let input = json_value_to_py(
                py,
                &json!({
                    "grants": [{
                        "project": "sase",
                        "bead_id": "sase-task-1",
                        "request_id": "request-1",
                        "generation": 1,
                        "via": "bob-tag",
                        "by": "bridge:bob_sase",
                        "granted_at": now,
                        "state": "admitted"
                    }],
                    "project_beads": [{
                        "project": "sase",
                        "issues": [{
                            "id": "sase-task-1",
                            "title": "Task",
                            "status": "open",
                            "issue_type": "task"
                        }]
                    }],
                    "source_reports": [{
                        "via": "bob-tag",
                        "intake": "on",
                        "unreviewed": 0,
                        "observed_at": now
                    }],
                    "reservations": [reservation],
                    "paused": false,
                    "daily_admitted": 1,
                    "tick_admitted": 0,
                    "config": {
                        "daily_cap": 12,
                        "tick_cap": 5,
                        "unreviewed_hold": 8,
                        "report_max_age_seconds": 600
                    }
                }),
            )
            .unwrap();
            let input = input.bind(py).downcast::<PyDict>().unwrap();
            let decisions = module
                .getattr("approved_launch_evaluate_admission")
                .unwrap()
                .call1((input, now))
                .unwrap();
            py_to_json_value(&decisions).unwrap()[0].clone()
        };

        let mut reservation = json!({
            "project": "sase",
            "request_id": "request-1",
            "bead_id": "sase-task-1",
            "state": "reserved",
            "submit_phase": "preparing",
            "reserved_at": now - 65,
            "admitted_day": "2025-12-17"
        });
        let resumed = decide(reservation.clone());
        assert_eq!(resumed["verdict"], json!("admit"));
        assert_eq!(resumed["reason_code"], json!("submit_resumable"));

        // A version 1 reservation carries no phase at all.
        reservation.as_object_mut().unwrap().remove("submit_phase");
        let legacy = decide(reservation);
        assert_eq!(legacy["verdict"], json!("hold"));
        assert_eq!(legacy["reason_code"], json!("launch_unproven"));
    });
}
