use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyModule;
use serde_json::{json, Value};

use super::register_urgency;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::provider_policy::register_provider_policy;

/// Noon in New York on January 15, 2027.
const NOON: f64 = 1_800_032_400.0;

fn block() -> Value {
    json!({
        "default_level": 2,
        "default_profile": "active",
        "levels": {
            "u0": {"description": "Now", "capacity": "1.5x", "applies_to": "everyone"},
            "u2": {"description": "Soon", "keep_free": 4, "priority": 8}
        },
        "profiles": {
            "active": {"description": "Here"},
            "asleep": {"description": "Night", "hours": "17:00-06:00", "free_up": 4}
        }
    })
}

#[test]
fn urgency_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "urgency_test").unwrap();
        register_urgency(&module).unwrap();
        register_provider_policy(&module).unwrap();
        let call = |name: &str, request: &Value| -> PyResult<Value> {
            let request = json_value_to_py(py, request)?;
            let out = module.getattr(name)?.call1((request,))?;
            py_to_json_value(&out)
        };

        let config = call("read_urgency_config", &block()).unwrap();
        assert_eq!(config["problems"], json!([]));
        let table = &config["table"];
        let broken = call("read_urgency_config", &json!({"levels": {"2": {}}}));
        let broken = broken.unwrap();
        assert!(broken.get("table").is_none());
        assert_eq!(broken["problems"][0]["path"], json!("urgency.levels.2"));

        let moment = json!({
            "table": table, "timezone": "America/New_York", "now": NOON
        });
        let picked = call("pick_urgency_profile", &moment).unwrap();
        assert_eq!(picked["profile"], json!("active"));
        assert_eq!(picked["source"], json!("default"));
        assert_eq!(picked["ends_at"], json!(NOON + 5.0 * 3600.0));
        let mut bad = moment.clone();
        bad["timezone"] = json!("Mars/Base");
        let error = call("pick_urgency_profile", &bad).unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));

        let urgency = json!({"table": table, "profile": "active"});
        let limits = call(
            "urgency_limits",
            &json!({"urgency": urgency, "effective_limit": 32, "weight": 4}),
        )
        .unwrap();
        assert_eq!(
            limits,
            json!([
                {"level": 0, "limit": 48.0},
                {"level": 2, "limit": 28.0, "priority": 8}
            ])
        );

        let capacity = json!({
            "effective_limit": 32,
            "urgency": urgency,
            "records": [
                {
                    "artifact_dir": "/tmp/load", "project_name": "p",
                    "timestamp": "1", "queue_weight": 26.0,
                    "run_started_at": "2027-01-15T16:00:00Z"
                },
                {
                    "artifact_dir": "/tmp/soon", "project_name": "p",
                    "timestamp": "2", "queue_weight": 4.0,
                    "slot_requested_at": "2027-01-15T16:30:00Z",
                    "urgency_level": 2, "urgency_capacity": true,
                    "urgency_priority": true
                }
            ]
        });
        let snapshot = call("runner_capacity_snapshot", &capacity).unwrap();
        let waiter = &snapshot["waiters"][0];
        assert_eq!(waiter["admission_limit"], json!(28.0));
        assert_eq!(waiter["priority"], json!(8));
        assert_eq!(waiter["eligible"], json!(false));
        let preview = |profile: &str| {
            call(
                "preview_urgency_profile",
                &json!({"capacity": capacity, "profile": profile}),
            )
        };
        let asleep = preview("asleep").unwrap();
        assert_eq!(asleep["starts"][0]["artifact_dir"], json!("/tmp/soon"));
        assert_eq!(asleep["waits"], json!([]));
        assert!(preview("away").is_err());

        let turn = json!({
            "turn_role": "worker", "urgency": {"table": table, "level": 0}
        });
        let resolved = call("resolve_turn_queue_weight", &turn).unwrap();
        assert_eq!(resolved["urgency_level"], json!(0));
        assert_eq!(resolved["urgency_source"], json!("typed"));
        assert_eq!(resolved["capacity_source"], json!("urgency"));
    });
}

#[test]
fn urgency_level_and_choice_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "urgency_choice_test").unwrap();
        register_urgency(&module).unwrap();
        let function = |name: &str| module.getattr(name).unwrap();
        let merge = function("merge_urgency_level");
        let level: u32 =
            merge.call1((py.None(), "2")).unwrap().extract().unwrap();
        assert_eq!(level, 2);
        assert!(merge.call1((2, "4")).is_err());

        let home = tempfile::tempdir().unwrap();
        let home = home.path().to_str().unwrap();
        let config = function("read_urgency_config")
            .call1((json_value_to_py(py, &block()).unwrap(),))
            .unwrap();
        let table = py_to_json_value(&config).unwrap()["table"].clone();
        let request = |profile: &str| {
            json_value_to_py(
                py,
                &json!({
                    "table": table, "profile": profile,
                    "timezone": "America/New_York", "source": "test",
                    "now": NOON
                }),
            )
            .unwrap()
        };
        let set = function("urgency_choice_set");
        let chosen = set.call1((home, request("asleep"))).unwrap();
        let saved = function("urgency_choice_get").call1((home, NOON)).unwrap();
        assert!(saved.eq(&chosen).unwrap());
        let chosen = py_to_json_value(&chosen).unwrap();
        assert_eq!(chosen["expires_at"], json!(NOON + 5.0 * 3600.0));
        assert_eq!(chosen["version"], json!(1));
        let error = set.call1((home, request("away"))).unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        let clear = function("urgency_choice_clear");
        assert!(clear.call1((home,)).unwrap().extract::<bool>().unwrap());
        assert!(!clear.call1((home,)).unwrap().extract::<bool>().unwrap());
    });
}
