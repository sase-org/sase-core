use super::*;
use crate::json_bridge::json_value_to_py;
use serde_json::json;

#[test]
fn build_project_tree_round_trips() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_tree(&module).unwrap();
        let build = module.getattr("build_project_tree").unwrap();
        let call = |input: serde_json::Value| {
            build.call1((json_value_to_py(py, &input).unwrap(),))
        };

        let result = call(json!({
            "schema_version": 1,
            "repos": [{
                "key": "gh_org__dev", "name": "dev", "repo_type": "area",
                "parent": {
                    "identity": "github.com/org/life",
                    "address": "gh:org/life", "name": "life"
                }
            }]
        }))
        .unwrap();
        let tree = py_to_json_value(&result).unwrap();
        assert_eq!(tree["roots"], json!(["github.com/org/life"]));
        assert_eq!(tree["nodes"][0]["on_machine"], false);
        assert_eq!(tree["nodes"][1]["parent"], "github.com/org/life");

        let error = call(json!({"schema_version": 2, "repos": []}))
            .unwrap_err()
            .to_string();
        assert!(error.contains("schema_version 2"), "{error}");
        assert!(call(json!({"repos": "nope"})).is_err());
    });
}
