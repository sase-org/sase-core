use super::register_provider_policy;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::prelude::*;
use serde_json::json;

#[test]
fn usage_pacing_bindings_validate_and_project_a_public_snapshot() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "usage_pacing_test").unwrap();
        register_provider_policy(&module).unwrap();
        let validate = module
            .getattr("provider_usage_validate_pacing_config")
            .unwrap();
        let providers = vec!["claude", "codex"];
        let settings =
            json_value_to_py(py, &json!({"prefer": ["claude", "codex"]}))
                .unwrap();
        let result = validate.call1((settings, providers.clone())).unwrap();
        let validation = py_to_json_value(&result).unwrap();
        assert_eq!(validation["diagnostics"], json!([]));
        assert_eq!(
            validation["config"],
            json!({
                "enabled": false, "prefer": [["claude"], ["codex"]], "reserve_percent": 5.0
            })
        );
        let invalid =
            json_value_to_py(py, &json!({"prefer": ["typo"]})).unwrap();
        let error = validate.call1((invalid, providers.clone())).unwrap();
        assert_eq!(
            py_to_json_value(&error).unwrap()["diagnostics"][0]["path"],
            "llm_provider.pacing.prefer[0]"
        );

        let now = 1_800_000_000.0;
        let observations = json_value_to_py(py, &json!([{
            "schema_version": 1, "provider": "claude", "context_id": "ctx",
            "account_generation": 1, "ordering_token": now, "received_at": now,
            "source": "probe", "outcome": "ok", "completeness": "complete",
            "windows": [{
                "key": "weekly", "label": "Weekly", "used_percent": 0.0,
                "applicability": {"kind": "product", "product": "claude"},
                "observed_at": now, "source": "probe", "vendor_state": "allowed"
            }]
        }])).unwrap();
        let snapshot = module
            .getattr("provider_usage_project_snapshot")
            .unwrap()
            .call1((observations, now))
            .unwrap();
        let request = json_value_to_py(py, &json!({
            "now": now, "known_providers": providers, "pacing": validation["config"],
            "sizes": {
                "large": [{"provider": "claude", "model": "opus", "effort": "high",
                    "availability": "preferred"}],
                "medium": [{"provider": "codex", "model": "luna", "availability": "preferred"}]
            }
        })).unwrap();
        request.bind(py).set_item("snapshot", snapshot).unwrap();
        let project = module.getattr("provider_usage_project_pacing").unwrap();
        let preview =
            py_to_json_value(&project.call1((&request,)).unwrap()).unwrap();
        let medium = &preview["sizes"]["medium"];
        assert_eq!(medium["reason"], "stepped_up");
        assert_eq!(medium["pick"]["entry"]["effort"], "high");
        assert_eq!(medium["pick"]["reading"]["room"], 0.0);
        assert_eq!(medium["runners_up"][0]["entry"]["provider"], "codex");
        request.bind(py).set_item("now", -1.0).unwrap();
        assert!(project
            .call1((request,))
            .unwrap_err()
            .is_instance_of::<PyValueError>(py));
    });
}
