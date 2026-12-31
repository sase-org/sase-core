use super::*;
use crate::json_bridge::json_value_to_py;
use crate::sase_core_rs;
use serde_json::json;

#[test]
fn analyze_swarm_shape_round_trips_through_the_extension() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let analyze = module.getattr("analyze_swarm_shape").unwrap();
        let request = json!({"agents": [
            {"name": "z", "step": 1},
            {"name": "a", "step": 1, "wait_for": ["outside"]},
            {"name": "join", "step": 2, "wait_for": ["z", "a"]},
        ]});
        let result = analyze
            .call1((json_value_to_py(py, &request).unwrap(),))
            .unwrap();
        assert_eq!(
            py_to_json_value(&result).unwrap(),
            json!({
                "owner": "join", "loose_ends": [], "waves": [["z", "a"], ["join"]],
                "external_waits": [{"agent": "a", "target": "outside"}],
                "problems": []
            })
        );

        let empty = json_value_to_py(py, &json!({"agents": []})).unwrap();
        let result =
            py_to_json_value(&analyze.call1((empty,)).unwrap()).unwrap();
        assert_eq!(result["owner"], json!(null));
        assert_eq!(result["problems"], json!([{"code": "no_agents"}]));
        assert!(analyze
            .call1((PyDict::new_bound(py),))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));
    });
}
