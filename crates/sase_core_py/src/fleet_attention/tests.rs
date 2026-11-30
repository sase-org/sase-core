use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};

#[test]
fn fleet_attention_inventory_bindings_validate_envelopes() {
    use serde_json::json;

    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let origin_installation_id = format!(
            "{}{}",
            sase_core::FLEET_INSTALLATION_ID_PREFIX,
            "a".repeat(64)
        );
        let rows = json!([
            {
                "schema_version": 1,
                "notification": {
                    "id": "question-00000001",
                    "timestamp": "2026-09-07T00:00:00Z",
                    "sender": "uncataloged-agent",
                    "notes": ["Need a decision"],
                    "action": "UserQuestion",
                    "action_data": {
                        "question_count": "1"
                    }
                },
                "state": "available"
            }
        ]);
        let resolved = json!([]);
        let request = json!({
            "schema_version": 1,
            "limit": 10
        });
        let freshness = json!({
            "schema_version": 1,
            "freshness": "fresh",
            "partial": false,
            "refreshed_at_unix": 100.0,
            "error": null
        });

        let rows = json_value_to_py(py, &rows).unwrap().into_bound(py);
        let rows = rows.downcast::<PyList>().unwrap();
        let resolved = json_value_to_py(py, &resolved).unwrap().into_bound(py);
        let resolved = resolved.downcast::<PyList>().unwrap();
        let request = json_value_to_py(py, &request).unwrap().into_bound(py);
        let request = request.downcast::<PyDict>().unwrap();
        let freshness =
            json_value_to_py(py, &freshness).unwrap().into_bound(py);
        let freshness = freshness.downcast::<PyDict>().unwrap();

        let validated_request =
            py_fleet_validate_attention_inventory_request(py, request).unwrap();
        assert_eq!(
            py_to_json_value(validated_request.bind(py)).unwrap()["limit"],
            json!(10)
        );

        let projected = py_fleet_project_attention_inventory(
            py,
            &origin_installation_id,
            rows,
            resolved,
            request,
            100.0,
            freshness,
        )
        .unwrap();
        let projected_value = py_to_json_value(projected.bind(py)).unwrap();
        assert_eq!(projected_value["page"]["total_matching_entries"], json!(1));
        assert_eq!(
            projected_value["page"]["entries"][0]["logical_key"],
            json!(null)
        );
        assert_eq!(
            projected_value["page"]["entries"][0]["state"],
            json!("pending")
        );

        let projected_dict = projected.bind(py).downcast::<PyDict>().unwrap();
        let validated =
            py_fleet_validate_attention_inventory_response(py, projected_dict)
                .unwrap();
        assert_eq!(
            py_to_json_value(validated.bind(py)).unwrap(),
            projected_value
        );
    });
}

#[test]
fn fleet_attention_context_bindings_round_trip() {
    use serde_json::json;

    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let origin = format!(
            "{}{}",
            sase_core::FLEET_INSTALLATION_ID_PREFIX,
            "a".repeat(64)
        );
        let facts = json!({
            "schema_version": 1,
            "request_key": {
                "schema_version": sase_core::FLEET_CONTRACT_SCHEMA_VERSION,
                "origin_installation_id": origin,
                "request_id": "notif-1",
                "pending_action_prefix": "notif-1"
            },
            "raw_revision": 42,
            "source_action": "TaskTriage",
            "title": "sase-1abc — Fix the inbox echo",
            "authored_description": "Do the work.",
            "authored_notes": "See the preview.",
            "envelope": {
                "schema_version": 3,
                "kind": "task_triage",
                "payload": {
                    "bead_id": "sase-1abc",
                    "project": "sase",
                    "title": "Fix the inbox echo",
                    "size": "medium",
                    "refs": [],
                    "plus_one_count": 1,
                    "plus_one_evidence": [{"note": "ignored"}],
                    "close_history": [],
                    "task_type": "bug",
                    "task_type_fields": {}
                },
                "options": [
                    {"id": "launch", "label": "Launch", "feedback": "optional"}
                ]
            }
        });
        let facts = json_value_to_py(py, &facts).unwrap().into_bound(py);
        let facts = facts.downcast::<PyDict>().unwrap();
        let projected = py_fleet_project_attention_context(py, facts).unwrap();
        let projected_value = py_to_json_value(projected.bind(py)).unwrap();
        assert_eq!(projected_value["source_action"], json!("task_triage"));
        assert_eq!(projected_value["identity_coverage"], json!("complete"));
        assert_eq!(
            projected_value["targets"][0]["bead_id"],
            json!("sase-1abc")
        );

        let projected_dict = projected.bind(py).downcast::<PyDict>().unwrap();
        let validated =
            py_fleet_validate_attention_context(py, projected_dict).unwrap();
        assert_eq!(
            py_to_json_value(validated.bind(py)).unwrap(),
            projected_value
        );

        let compare = json!({
            "schema_version": 1,
            "left": projected_value["semantic_revision"],
            "right": projected_value["semantic_revision"]
        });
        let compare = json_value_to_py(py, &compare).unwrap().into_bound(py);
        let compare = compare.downcast::<PyDict>().unwrap();
        let compared =
            py_fleet_compare_attention_semantics(py, compare).unwrap();
        assert_eq!(
            py_to_json_value(compared.bind(py)).unwrap(),
            json!("unchanged")
        );

        let coverage = json!({
            "schema_version": 1,
            "context": projected_value,
            "local_project_ids": ["sase"],
            "inventory_complete": true
        });
        let coverage = json_value_to_py(py, &coverage).unwrap().into_bound(py);
        let coverage = coverage.downcast::<PyDict>().unwrap();
        let decided =
            py_fleet_evaluate_attention_identity_coverage(py, coverage)
                .unwrap();
        assert_eq!(
            py_to_json_value(decided.bind(py)).unwrap(),
            json!("covered")
        );

        let unsupported = json!({
            "schema_version": 1,
            "request_key": {
                "schema_version": sase_core::FLEET_CONTRACT_SCHEMA_VERSION,
                "origin_installation_id": origin,
                "request_id": "notif-2",
                "pending_action_prefix": "notif-2"
            },
            "raw_revision": 1,
            "source_action": "UserQuestion",
            "title": "Need a decision",
            "authored_description": "",
            "authored_notes": "",
            "envelope": {"schema_version": 3, "kind": "task_triage", "payload": {}}
        });
        let unsupported =
            json_value_to_py(py, &unsupported).unwrap().into_bound(py);
        let unsupported = unsupported.downcast::<PyDict>().unwrap();
        let error =
            py_fleet_project_attention_context(py, unsupported).unwrap_err();
        let message = error.into_value(py).bind(py).str().unwrap().to_string();
        assert!(message.starts_with("unsupported_attention_context:"));

        let policy = json!({
            "schema_version": 1,
            "local_project_ids": ["sase"],
            "inventory_complete": true,
            "items": [{
                "origin_installation_id": origin,
                "request_id": "notif-1",
                "raw_revision": 1,
                "context": projected_value
            }]
        });
        let policy = json_value_to_py(py, &policy).unwrap().into_bound(py);
        let policy = policy.downcast::<PyDict>().unwrap();
        let decided =
            py_fleet_decide_attention_inbox_policies(py, policy).unwrap();
        let decided_value = py_to_json_value(decided.bind(py)).unwrap();
        assert_eq!(decided_value[0]["suppress"], json!(true));
        assert_eq!(decided_value[0]["panel"], json!("beads"));

        let activity = json!({
            "on_disk_semantic": "abc",
            "incoming_semantic": "abc",
            "raw_revision_changed": true
        });
        let activity = json_value_to_py(py, &activity).unwrap().into_bound(py);
        let activity = activity.downcast::<PyDict>().unwrap();
        let activity =
            py_fleet_decide_attention_inbox_activity(py, activity).unwrap();
        assert_eq!(
            py_to_json_value(activity.bind(py)).unwrap(),
            json!("quiet")
        );
    });
}
