use super::usage_stats::{
    py_provider_usage_history_prune, py_provider_usage_stats_query,
};
use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use sase_core::provider_usage::{
    provider_usage_history_path, PROVIDER_USAGE_HISTORY_SCHEMA_VERSION,
    PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION,
};
use serde_json::{json, Value};
use std::fs;
use tempfile::tempdir;

fn dict_from_json<'py>(py: Python<'py>, value: Value) -> Bound<'py, PyDict> {
    let obj = json_value_to_py(py, &value).unwrap();
    obj.into_bound(py).downcast_into::<PyDict>().unwrap()
}

fn sample_observation_json(
    provider: &str,
    observed_at: f64,
    used_percent: f64,
) -> Value {
    json!({
        "schema_version": 1,
        "provider": provider,
        "context_id": format!("ctx-{provider}"),
        "account_generation": 1,
        "ordering_token": observed_at,
        "received_at": observed_at + 1.0,
        "source": "probe",
        "outcome": "ok",
        "reason_code": null,
        "retry_after_seconds": null,
        "diagnostic": null,
        "completeness": "complete",
        "authoritative_empty": false,
        "account_mode": "subscription",
        "plan": "max",
        "windows": [{
            "key": "seven_day",
            "label": "Weekly",
            "used_percent": used_percent,
            "resets_at": observed_at + 6.0 * 86_400.0,
            "duration_seconds": 7.0 * 86_400.0,
            "period_start": observed_at - 86_400.0,
            "applicability": {"kind": "account"},
            "observed_at": observed_at,
            "source": "probe",
            "vendor_state": "allowed"
        }]
    })
}

#[test]
fn usage_stats_bindings_register_and_round_trip() {
    pyo3::prepare_freethreaded_python();
    let temp = tempdir().unwrap();
    let missing_home = temp.path().join("absent-home");
    let home_dir = temp.path().join("home");
    let now = 1_800_000_000.0;
    let day = 86_400.0;

    Python::with_gil(|py| {
        let module =
            PyModule::new_bound(py, "provider_policy_stats_test").unwrap();
        register_provider_policy(&module).unwrap();

        let schema_ver: u32 = module
            .getattr("provider_usage_stats_wire_schema_version")
            .unwrap()
            .call0()
            .unwrap()
            .extract()
            .unwrap();
        assert_eq!(schema_ver, PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION);

        // Cold start does not create sase_home or SQLite files.
        let cold_req = dict_from_json(
            py,
            json!({
                "start_ts": now - 7.0 * day,
                "end_ts": now,
                "now": now
            }),
        );
        let cold_res = module
            .getattr("provider_usage_stats_query")
            .unwrap()
            .call1((missing_home.to_string_lossy().as_ref(), &cold_req))
            .unwrap();
        let cold_val = py_to_json_value(&cold_res).unwrap();
        assert!(!missing_home.exists());
        assert_eq!(cold_val["schema_version"], json!(1));
        assert_eq!(cold_val["coverage"]["store_exists"], json!(false));
        assert_eq!(cold_val["providers"], json!([]));

        // 3-arg backwards-compatible record_observation persists history (default 90d).
        let home_str = home_dir.to_string_lossy().to_string();
        let record_fn =
            module.getattr("provider_usage_record_observation").unwrap();
        let obs0 = dict_from_json(
            py,
            sample_observation_json("claude", now - 7_200.0, 15.0),
        );
        record_fn
            .call1((home_str.as_str(), &obs0, now - 7_200.0))
            .unwrap();
        let obs1 = dict_from_json(
            py,
            sample_observation_json("claude", now - 3_600.0, 22.0),
        );
        let w1 = record_fn
            .call1((home_str.as_str(), &obs1, now - 3_600.0))
            .unwrap();
        assert_eq!(py_to_json_value(&w1).unwrap()["accepted"], json!(true));

        // 4-arg record_observation with history_retention_days = 0 suppresses history write
        // while keeping live snapshot updated.
        let obs2 = dict_from_json(
            py,
            sample_observation_json("claude", now - 600.0, 44.0),
        );
        let w2 = record_fn
            .call1((home_str.as_str(), &obs2, now - 600.0, 0u32))
            .unwrap();
        assert_eq!(py_to_json_value(&w2).unwrap()["accepted"], json!(true));

        let query_req = dict_from_json(
            py,
            json!({
                "start_ts": 0.0,
                "end_ts": now,
                "now": now,
                "providers": ["claude"],
                "windows": ["seven_day"]
            }),
        );
        let stats_res = module
            .getattr("provider_usage_stats_query")
            .unwrap()
            .call1((home_str.as_str(), &query_req))
            .unwrap();
        let stats_val = py_to_json_value(&stats_res).unwrap();
        assert_eq!(stats_val["coverage"]["store_exists"], json!(true));
        assert_eq!(stats_val["providers"].as_array().unwrap().len(), 1);
        let win = &stats_val["providers"][0]["windows"][0];
        assert_eq!(win["key"], json!("seven_day"));
        assert_eq!(win["range_stats"]["sample_count"], json!(2));
        assert_eq!(win["range_stats"]["peak_used_percent"], json!(22.0));
        assert_eq!(win["snapshot_tail_newer"], json!(true));
        assert_eq!(win["current"]["used_percent"], json!(44.0));
        // The rise from 15% to 22% lands in the bin that starts at the second
        // reading, an hour of five-minute bins into the range.
        assert_eq!(win["range_stats"]["burned_pp"], json!(7.0));
        assert_eq!(win["bins"][11]["burned_percent"], json!(0.0));
        assert_eq!(win["bins"][12]["burned_percent"], json!(7.0));

        // Prune with default and explicit arguments succeeds.
        let prune_fn = module.getattr("provider_usage_history_prune").unwrap();
        prune_fn.call1((home_str.as_str(),)).unwrap();
        prune_fn.call1((home_str.as_str(), 90u32, now)).unwrap();
    });
}

#[test]
fn usage_stats_bindings_map_validation_and_corrupt_db_errors() {
    pyo3::prepare_freethreaded_python();
    let temp = tempdir().unwrap();
    let home_str = temp.path().to_string_lossy().to_string();
    let now = 1_800_000_000.0;

    Python::with_gil(|py| {
        let bad_req = dict_from_json(
            py,
            json!({
                "start_ts": now,
                "end_ts": now - 10.0,
                "now": now
            }),
        );
        let err =
            py_provider_usage_stats_query(py, &home_str, &bad_req).unwrap_err();
        assert!(err.is_instance_of::<PyValueError>(py));

        let prune_err =
            py_provider_usage_history_prune(py, &home_str, 90, Some(-1.0))
                .unwrap_err();
        assert!(prune_err.is_instance_of::<PyValueError>(py));

        let db_path = provider_usage_history_path(temp.path());
        fs::create_dir_all(db_path.parent().unwrap()).unwrap();
        fs::write(&db_path, b"corrupt-sqlite-bytes").unwrap();
        let ok_req = dict_from_json(
            py,
            json!({
                "start_ts": now - 3_600.0,
                "end_ts": now,
                "now": now
            }),
        );
        let sqlite_err =
            py_provider_usage_stats_query(py, &home_str, &ok_req).unwrap_err();
        assert!(sqlite_err.is_instance_of::<PyRuntimeError>(py));

        // Corrupt bytes remain untouched by read-only query.
        assert_eq!(fs::read(&db_path).unwrap(), b"corrupt-sqlite-bytes");
        let _ = PROVIDER_USAGE_HISTORY_SCHEMA_VERSION;
    });
}
