use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use serde_json::json;

fn dict<'py>(py: Python<'py>, value: serde_json::Value) -> Bound<'py, PyDict> {
    json_value_to_py(py, &value)
        .unwrap()
        .bind(py)
        .downcast::<PyDict>()
        .unwrap()
        .clone()
}

fn rank_request() -> serde_json::Value {
    json!({
        "schema_version": 1,
        "ladder": ["@large", "@xlarge"],
        "model_facts": {
            "alias": null,
            "alias_trail": [],
            "provider": "claude",
            "model": "opus",
            "effort": "max",
            "lineage_to_rung": null,
            "stalled_concrete": "claude/opus@max",
        },
        "alias_candidates": {
            "@large": ["claude/opus@high"],
            "@xlarge": ["claude/opus@xhigh"],
        },
        "top_models": [],
    })
}

fn decision_request() -> serde_json::Value {
    json!({
        "schema_version": 1,
        "trigger": "question",
        "model_facts": {
            "alias": "medium",
            "alias_trail": [],
            "provider": "claude",
            "model": "sonnet",
            "effort": "xhigh",
            "lineage_to_rung": null,
            "stalled_concrete": null,
        },
        "alias_candidates": {
            "@large": ["claude/opus@high"],
            "@xlarge": ["claude/opus@xhigh"],
        },
        "policy": {
            "floors": {
                "question": "@xlarge",
                "tale_plan": "@large",
                "epic_plan": "@large",
                "strand": "@xlarge",
                "voluntary": "@xlarge",
            },
            "ladder": ["@xsmall", "@small", "@medium", "@large", "@xlarge"],
            "top_models": ["claude/claude-fable-*"],
            "respect_pinned_models": true,
            "pinned": false,
            "pipe_depth": 0,
            "pipe_chain_cap": 3,
            "incidents_used": 0,
            "max_incidents_per_session": 1,
            "cross_provider": "floor_alias_fallback",
        },
    })
}

#[test]
fn capability_bindings_are_registered() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_capability_rung(&module).unwrap();
        assert!(module.getattr("capability_rank").is_ok());
        assert!(module.getattr("escalation_decision").is_ok());
        assert!(module.getattr("normalize_capability_rung").is_ok());
        assert!(module.getattr("capability_policy_digest").is_ok());
        assert_eq!(py_capability_rung_wire_schema_version(), 1);
        assert_eq!(py_normalize_capability_rung("large"), "@large");
        assert_eq!(py_normalize_capability_rung("@xlarge"), "@xlarge");
    });
}

#[test]
fn rank_binding_reports_dominance_top_rung() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let out = py_capability_rank(py, &dict(py, rank_request())).unwrap();
        let value = py_to_json_value(out.bind(py)).unwrap();
        assert_eq!(value["rung"], json!("@xlarge"));
        assert_eq!(value["index"], json!(1));
        assert_eq!(value["resolved_concrete"], json!("claude/opus@max"));
    });
}

#[test]
fn decision_binding_escalates_below_floor() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let out =
            py_escalation_decision(py, &dict(py, decision_request())).unwrap();
        let value = py_to_json_value(out.bind(py)).unwrap();
        assert_eq!(value["verdict"], json!("escalate"));
        assert_eq!(value["from_rung"], json!("@medium"));
        assert_eq!(value["to_rung"], json!("@xlarge"));
        assert_eq!(value["concrete"], json!("claude/opus@xhigh"));
        assert_eq!(value["provider_switched"], json!(false));
        assert_eq!(value["resolved_concrete"], json!("claude/sonnet@xhigh"));
        assert!(value["policy_digest"].as_str().unwrap().starts_with("v1:"));
    });
}

#[test]
fn decision_binding_rejects_unknown_fields() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let mut raw = decision_request();
        raw["policy"]["floors"]["bogus"] = json!("@large");
        let result = py_escalation_decision(py, &dict(py, raw));
        assert!(result.is_err());
    });
}

#[test]
fn digest_binding_matches_decision_digest() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request = decision_request();
        let decided =
            py_escalation_decision(py, &dict(py, request.clone())).unwrap();
        let decided = py_to_json_value(decided.bind(py)).unwrap();
        let digest =
            py_capability_policy_digest(&dict(py, request["policy"].clone()))
                .unwrap();
        assert_eq!(decided["policy_digest"], json!(digest));
    });
}
