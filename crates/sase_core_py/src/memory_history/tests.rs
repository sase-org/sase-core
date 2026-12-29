use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::test_support::git;
use serde_json::json;
use std::fs;

fn tiny_repo() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--initial-branch=master"]);
    git(&repo, &["config", "user.name", "SASE Test"]);
    git(&repo, &["config", "user.email", "sase@example.com"]);
    git(&repo, &["config", "commit.gpgsign", "false"]);
    fs::create_dir_all(repo.join("memory")).unwrap();
    fs::write(repo.join("memory").join("note.md"), "tiny words here\n")
        .unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "add tiny note"]);
    let cache = tmp.path().join("cache");
    (tmp, repo, cache)
}

fn tiny_scope(
    repo: &std::path::Path,
    cache: &std::path::Path,
) -> serde_json::Value {
    json!({
        "scope_key": "project:tiny",
        "scope_kind": "project",
        "repo_root": repo.to_string_lossy(),
        "memory_roots": ["memory"],
        "instruction_files": [],
        "generated_notes": [],
        "renderer_prefixes": [],
        "config_paths": [],
        "cache_dir": cache.to_string_lossy(),
    })
}

#[test]
fn memory_history_bindings_are_registered() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_memory_history(&module).unwrap();
        for name in [
            "memory_history_wire_schema_version",
            "memory_history_sync",
            "memory_history_subjects",
            "memory_history_resolve",
            "memory_history_timeline",
            "memory_history_version",
            "memory_history_compare",
            "memory_history_feed",
            "memory_history_review_state",
            "memory_history_mark_reviewed",
            "memory_audit_query",
            "memory_audit_query_wire_schema_version",
            "memory_target_reads_query",
            "memory_read_owner",
            "artifact_read_audit_query",
            "artifact_read_audit_query_wire_schema_version",
        ] {
            assert!(module.getattr(name).is_ok(), "missing {name}");
        }
        assert_eq!(py_memory_history_wire_schema_version(), 1);
        assert_eq!(py_memory_audit_query_wire_schema_version(), 1);
        assert_eq!(py_artifact_read_audit_query_wire_schema_version(), 1);
    });
}

#[test]
fn artifact_read_audit_query_binding_returns_typed_matches_and_handshake() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    let log = temp.path().join("artifact_reads.jsonl");
    std::fs::write(
        &log,
        concat!(
            "{\"schema_version\":1,\"id\":\"keep\",\"timestamp\":",
            "\"2026-05-24T10:00:00+00:00\",\"project\":\"sase\",",
            "\"cwd\":\"/tmp/demo\",\"ref\":\"research:report.md\",",
            "\"reason\":\"Need report\",\"agent_name\":\"alpha\",",
            "\"agent_source\":\"SASE_AGENT_NAME\",",
            "\"artifacts_dir\":\"/runs/target\",",
            "\"recorded_link\":false,\"resolved_path\":\"/tmp/report.md\"}\n",
            "{\"schema_version\":1,\"id\":\"other\",\"timestamp\":",
            "\"2026-05-24T10:01:00+00:00\",\"project\":\"sase\",",
            "\"cwd\":\"/tmp/demo\",\"ref\":\"research:other.md\",",
            "\"reason\":\"Need other\",\"agent_name\":\"beta\",",
            "\"agent_source\":\"SASE_AGENT_NAME\",",
            "\"artifacts_dir\":\"/runs/other\",",
            "\"recorded_link\":true,\"resolved_path\":null}\n",
        ),
    )
    .unwrap();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_memory_history(&module).unwrap();
        let query = json_value_to_py(
            py,
            &json!({
                "members": [
                    {"artifacts_dir": "/runs/target", "agent_name": "alpha"}
                ],
                "limit": 50,
                "deduplicate": false,
            }),
        )
        .unwrap();
        let query = query.bind(py).downcast::<PyDict>().unwrap();
        let result =
            py_artifact_read_audit_query(py, log.to_str().unwrap(), query)
                .unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["rows"].as_array().unwrap().len(), 1);
        assert_eq!(value["rows"][0]["event"]["id"], json!("keep"));
        assert_eq!(
            value["rows"][0]["event"]["ref"],
            json!("research:report.md")
        );
        assert_eq!(value["rows"][0]["member_index"], json!(0));
        assert_eq!(value["source"]["missing"], json!(false));
        assert_eq!(py_artifact_read_audit_query_wire_schema_version(), 1);
    });
}

#[test]
fn memory_audit_query_binding_returns_matches_and_handshake() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    let log = temp.path().join("memory_reads.jsonl");
    std::fs::write(
        &log,
        concat!(
            "{\"schema_version\":3,\"id\":\"keep\",\"timestamp\":",
            "\"2026-05-24T10:00:00+00:00\",\"project\":\"sase\",",
            "\"cwd\":\"/tmp/demo\",\"canonical_path\":\"foo.md\",",
            "\"resolved_path\":\"/tmp/demo/memory/foo.md\",",
            "\"agent_name\":\"alpha\",\"agent_source\":\"SASE_AGENT_NAME\",",
            "\"artifacts_dir\":\"/runs/target\",\"reason\":\"Need foo\",",
            "\"byte_count\":10,\"frontmatter_stripped\":false,",
            "\"kind\":\"note\",\"selectors\":[\"foo.md\"],",
            "\"resolved_targets\":[\"foo.md\"],\"included_targets\":[]}\n",
            "{\"schema_version\":3,\"id\":\"other\",\"timestamp\":",
            "\"2026-05-24T10:01:00+00:00\",\"project\":\"sase\",",
            "\"cwd\":\"/tmp/demo\",\"canonical_path\":\"bar.md\",",
            "\"resolved_path\":\"/tmp/demo/memory/bar.md\",",
            "\"agent_name\":\"beta\",\"agent_source\":\"SASE_AGENT_NAME\",",
            "\"artifacts_dir\":\"/runs/other\",\"reason\":\"Need bar\",",
            "\"byte_count\":10,\"frontmatter_stripped\":false,",
            "\"kind\":\"note\",\"selectors\":[\"bar.md\"],",
            "\"resolved_targets\":[\"bar.md\"],\"included_targets\":[]}\n",
        ),
    )
    .unwrap();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_memory_history(&module).unwrap();
        let query = json_value_to_py(
            py,
            &json!({
                "members": [
                    {"artifacts_dir": "/runs/target", "agent_name": "alpha"}
                ],
                "limit": 50,
                "deduplicate": false,
            }),
        )
        .unwrap();
        let query = query.bind(py).downcast::<PyDict>().unwrap();
        let result =
            py_memory_audit_query(py, log.to_str().unwrap(), query).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["rows"].as_array().unwrap().len(), 1);
        assert_eq!(value["rows"][0]["event"]["id"], json!("keep"));
        assert_eq!(value["rows"][0]["member_index"], json!(0));
        assert_eq!(value["source"]["missing"], json!(false));
        assert_eq!(py_memory_audit_query_wire_schema_version(), 1);
    });
}

#[test]
fn memory_read_owner_binding_accepts_python_pairs() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_memory_history(&module).unwrap();
        let owner = |target_project: Option<&str>| -> String {
            let scopes = vec![("tailnet.md", "home")];
            module
                .getattr("memory_read_owner")
                .unwrap()
                .call1(("dev", target_project, "tailnet.md", scopes))
                .unwrap()
                .extract()
                .unwrap()
        };
        assert_eq!(owner(None), "home");
        assert_eq!(owner(Some("bob")), "bob");
    });
}

#[test]
fn memory_target_reads_query_binding_round_trips_target_fields() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    let row = |id: &str, timestamp: &str| {
        json!({
            "schema_version": 3,
            "id": id,
            "timestamp": timestamp,
            "project": "reader",
            "cwd": "/tmp/demo",
            "canonical_path": "docs.md",
            "resolved_path": "/work/bob/sase/memory/docs.md",
            "agent_name": "alpha",
            "agent_source": "SASE_AGENT_NAME",
            "reason": "Need docs",
            "byte_count": 10,
            "frontmatter_stripped": false,
        })
    };
    let own = row("own", "2026-12-29T10:00:00+00:00");
    let mut foreign = row("foreign", "2026-12-29T10:01:00+00:00");
    foreign["target_project"] = json!("bob");
    foreign["target_kind"] = json!("project");
    foreign["target_root"] = json!("/work/bob");
    for (key, row) in [("bob", &own), ("dev", &foreign)] {
        fs::create_dir_all(temp.path().join(key)).unwrap();
        fs::write(
            temp.path().join(key).join("memory_reads.jsonl"),
            format!("{row}\n"),
        )
        .unwrap();
    }
    Python::with_gil(|py| {
        let query = |request: serde_json::Value| {
            let request = json_value_to_py(py, &request).unwrap();
            let request = request.bind(py).downcast::<PyDict>().unwrap();
            py_memory_target_reads_query(
                py,
                temp.path().to_str().unwrap(),
                request,
            )
            .map(|result| py_to_json_value(result.bind(py)).unwrap())
        };
        let value = query(json!({"keys": ["bob"], "home": false})).unwrap();
        let rows = value["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["log_key"], json!("dev"));
        for field in ["id", "target_project", "target_kind", "target_root"] {
            assert_eq!(rows[0]["event"][field], foreign[field], "{field}");
        }
        assert_eq!(rows[1]["log_key"], json!("bob"));
        assert_eq!(rows[1]["event"]["id"], json!("own"));
        assert!(rows[1]["event"].get("target_project").is_none());
        assert_eq!(rows[0]["owner"], json!("bob"));
        assert_eq!(rows[0]["targets"], json!(["docs.md"]));
        assert_eq!(rows[0]["foreign"], json!(true));
        assert_eq!(rows[1]["foreign"], json!(false));

        let summary =
            query(json!({"keys": ["bob"], "summary_only": true})).unwrap();
        assert_eq!(summary["rows"], json!([]));
        assert_eq!(
            summary["summaries"][0]["foreign_readers"],
            json!([{"project": "dev", "read_count": 1}])
        );

        assert!(query(json!({"keys": "bob"})).is_err());
    });
}

#[test]
fn memory_history_sync_and_subjects_round_trip() {
    pyo3::prepare_freethreaded_python();
    let (_tmp, repo, cache) = tiny_repo();
    let head = git(&repo, &["rev-parse", "HEAD"]);
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_memory_history(&module).unwrap();

        let request = json_value_to_py(
            py,
            &json!({ "scope": tiny_scope(&repo, &cache) }),
        )
        .unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let result = py_memory_history_sync(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();
        assert_eq!(value["schema_version"], json!(1));
        assert_eq!(value["status"], json!("rebuilt"));
        assert_eq!(value["tip"], json!(head));
        assert_eq!(value["subject_count"], json!(1));

        let listed = py_memory_history_subjects(py, request).unwrap();
        let listed = py_to_json_value(listed.bind(py)).unwrap();
        assert_eq!(listed["schema_version"], json!(1));
        assert_eq!(listed["subjects"].as_array().unwrap().len(), 1);
        assert_eq!(
            listed["subjects"][0]["id"],
            json!("note:project:tiny/note")
        );
        assert!(listed["subjects"][0]["versions"]
            .as_array()
            .unwrap()
            .is_empty());
    });
}

#[test]
fn memory_history_review_state_and_mark_round_trip() {
    pyo3::prepare_freethreaded_python();
    let (_tmp, repo, cache) = tiny_repo();
    let head = git(&repo, &["rev-parse", "HEAD"]);
    let state = _tmp.path().join("state");
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_memory_history(&module).unwrap();

        let request = json_value_to_py(
            py,
            &json!({
                "scopes": [tiny_scope(&repo, &cache)],
                "state_dir": state.to_string_lossy(),
            }),
        )
        .unwrap();
        let request = request.bind(py).downcast::<PyDict>().unwrap();
        let before = py_memory_history_review_state(py, request).unwrap();
        let before = py_to_json_value(before.bind(py)).unwrap();
        assert_eq!(before["schema_version"], json!(1));
        assert_eq!(before["store_corrupt"], json!(false));
        assert_eq!(before["scopes"][0]["watermark"], json!(null));
        assert_eq!(before["scopes"][0]["new_count"], json!(0));
        assert_eq!(before["scopes"][0]["newest_commit"], json!(head));

        let mark = json_value_to_py(
            py,
            &json!({
                "scope": tiny_scope(&repo, &cache),
                "through_commit": head,
                "state_dir": state.to_string_lossy(),
            }),
        )
        .unwrap();
        let mark = mark.bind(py).downcast::<PyDict>().unwrap();
        let marked = py_memory_history_mark_reviewed(py, mark).unwrap();
        let marked = py_to_json_value(marked.bind(py)).unwrap();
        assert_eq!(marked["scope_key"], json!("project:tiny"));
        assert_eq!(marked["watermark"]["commit"], json!(head));

        let after = py_memory_history_review_state(py, request).unwrap();
        let after = py_to_json_value(after.bind(py)).unwrap();
        assert_eq!(after["scopes"][0]["watermark"]["commit"], json!(head));
        assert_eq!(after["scopes"][0]["new_count"], json!(0));
    });
}
