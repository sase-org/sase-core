use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::sase_core_rs;
use crate::test_support::append_json;
use serde_json::json;

#[test]
fn agent_artifact_run_retention_binding_refuses_apply_without_protection() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();

    Python::with_gil(|py| {
        let request_obj = json_value_to_py(
                py,
                &json!({
                    "schema_version": AGENT_ARTIFACT_RUN_RETENTION_WIRE_SCHEMA_VERSION,
                    "projects_root": temp.path().to_string_lossy(),
                    "apply": true
                }),
            )
            .unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();

        let outcome =
            py_apply_agent_artifact_run_retention(py, request).unwrap();
        let outcome = py_to_json_value(outcome.bind(py)).unwrap();

        assert_eq!(
            outcome["blocked_reason"],
            json!("authoritative_protection_unavailable")
        );
        assert_eq!(outcome["removed_runs"], json!(0));
        assert_eq!(outcome["removed_empty_shards"], json!(0));
        assert_eq!(outcome["bytes_reclaimed"], json!(0));
    });
}

#[test]
fn agent_artifact_run_trash_bindings_round_trip() {
    pyo3::prepare_freethreaded_python();
    let temp = tempfile::tempdir().unwrap();
    let projects = temp.path().join("projects");
    let trash = temp.path().join("trash");
    let run = projects.join("demo/artifacts/ace-run/202601/01/20260101000000");
    std::fs::create_dir_all(&run).unwrap();
    std::fs::write(run.join("done.json"), b"{}\n").unwrap();
    std::fs::write(run.join("result.txt"), b"keep me\n").unwrap();

    Python::with_gil(|py| {
        assert_eq!(py_agent_artifact_run_trash_wire_schema_version(), 2);
        let quarantine = json!({
            "schema_version": 2,
            "projects_root": projects,
            "sources_unavailable": [],
            "protected_dirs": [],
            "protected_timestamps": [],
            "recent_months": [],
            "current_timestamp": "20260102000000",
            "items": [{
                "artifact_dir": run,
                "project": "demo",
                "timestamp": "20260101000000",
                "protected_reasons": []
            }],
            "trash_root": trash,
            "batch_id": "binding-round-trip",
            "created_at": "2026-01-02T00:00:00Z"
        });
        let quarantine = json_value_to_py(py, &quarantine).unwrap();
        let quarantine = quarantine.bind(py).downcast::<PyDict>().unwrap();
        let moved = py_quarantine_agent_artifact_runs(py, quarantine).unwrap();
        let moved = py_to_json_value(moved.bind(py)).unwrap();
        assert_eq!(moved["quarantined"], json!(1));

        let listed = py_list_agent_artifact_run_trash(
            py,
            trash.to_string_lossy().as_ref(),
        )
        .unwrap();
        let listed = py_to_json_value(listed.bind(py)).unwrap();
        assert_eq!(listed["batches"][0]["run_count"], json!(1));

        let restore = json_value_to_py(
            py,
            &json!({
                "schema_version": 2,
                "trash_root": trash,
                "projects_root": projects,
                "batch_id": "binding-round-trip",
                "items": null
            }),
        )
        .unwrap();
        let restore = restore.bind(py).downcast::<PyDict>().unwrap();
        let restored =
            py_restore_agent_artifact_run_trash(py, restore).unwrap();
        let restored = py_to_json_value(restored.bind(py)).unwrap();
        assert_eq!(restored["restored"], json!(1));
        assert_eq!(
            std::fs::read(run.join("result.txt")).unwrap(),
            b"keep me\n"
        );

        let quarantine = json!({
            "schema_version": 2,
            "projects_root": projects,
            "sources_unavailable": [],
            "protected_dirs": [],
            "protected_timestamps": [],
            "recent_months": [],
            "current_timestamp": "20260102000000",
            "items": [{
                "artifact_dir": run,
                "project": "demo",
                "timestamp": "20260101000000",
                "protected_reasons": []
            }],
            "trash_root": trash,
            "batch_id": "binding-purge",
            "created_at": "2026-01-02T00:00:00Z"
        });
        let quarantine = json_value_to_py(py, &quarantine).unwrap();
        let quarantine = quarantine.bind(py).downcast::<PyDict>().unwrap();
        py_quarantine_agent_artifact_runs(py, quarantine).unwrap();
        let purge = json_value_to_py(
            py,
            &json!({
                "schema_version": 2,
                "trash_root": trash,
                "projects_root": projects,
                "before": null,
                "purge_all": true,
                "sources_unavailable": [],
                "protected_dirs": [],
                "protected_timestamps": [],
                "protected_agent_names": [],
                "non_closed_bead_ids_by_project": {},
                "continuation_runs": []
            }),
        )
        .unwrap();
        let purge = purge.bind(py).downcast::<PyDict>().unwrap();
        let purged = py_purge_agent_artifact_run_trash(py, purge).unwrap();
        let purged = py_to_json_value(purged.bind(py)).unwrap();
        assert_eq!(purged["purged"], json!(1));
    });
}

#[test]
fn agent_archive_capability_bindings_are_exported_and_preserve_shapes() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "query_agent_archive",
            "agent_archive_facet_counts",
            "validate_agent_archive_key",
            "validate_agent_archive_visibility",
            "validate_agent_archive_capabilities",
            "mark_agent_archive_bundles_revived",
            "verify_agent_archive_index",
        ] {
            assert!(module.getattr(name).is_ok(), "missing {name}");
        }

        let key = PyDict::new_bound(py);
        key.set_item("source_username", "alice").unwrap();
        key.set_item("source_machine", "athena").unwrap();
        key.set_item("source_run_id", "run-123").unwrap();
        let key = py_validate_agent_archive_key(py, &key).unwrap();
        let key = py_to_json_value(key.bind(py)).unwrap();
        assert_eq!(key["source_username"], json!("alice"));
        assert_eq!(key["source_machine"], json!("athena"));
        assert_eq!(key["source_run_id"], json!("run-123"));

        let visibility = PyDict::new_bound(py);
        visibility.set_item("visibility", "pinned").unwrap();
        let visibility =
            py_validate_agent_archive_visibility(py, &visibility).unwrap();
        let visibility = py_to_json_value(visibility.bind(py)).unwrap();
        assert_eq!(visibility["visibility"], json!("pinned"));

        let facts = PyDict::new_bound(py);
        facts.set_item("has_metadata", true).unwrap();
        facts.set_item("has_state", true).unwrap();
        facts.set_item("has_commits", true).unwrap();
        facts.set_item("loader_reconstructible", true).unwrap();
        facts.set_item("has_prompt", false).unwrap();
        facts.set_item("has_model", true).unwrap();
        facts.set_item("has_llm_provider", true).unwrap();
        facts.set_item("has_reasoning_effort", true).unwrap();
        let request = PyDict::new_bound(py);
        request.set_item("facts", &facts).unwrap();
        request.set_item("asserted", py.None()).unwrap();
        let capabilities =
            py_validate_agent_archive_capabilities(py, &request).unwrap();
        let capabilities = py_to_json_value(capabilities.bind(py)).unwrap();
        assert_eq!(capabilities["historically_viewable"], json!(true));
        assert_eq!(capabilities["durably_revivable"], json!(true));
        assert_eq!(capabilities["restartable"], json!(false));
        assert_eq!(capabilities["missing_requirements"], json!(["prompt"]));
    });
}

#[test]
fn status_bucket_binding_round_trips_canonical_text() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let binding = module.getattr("status_bucket_for_status").unwrap();
        for (canonical, bucket) in [
            ("DONE", "Done"),
            ("TALE DONE", "Done"),
            ("EPIC CREATED", "Done"),
            ("STOPPED", "Done"),
            ("CANCELED", "Done"),
            ("FAILED", "Failed"),
            ("PLAN FAILED", "Failed"),
            ("NOT ADOPTED", "Failed"),
            ("RUNNING", "Running"),
            ("WAITING", "Waiting"),
            ("QUESTION", "Stopped"),
        ] {
            let value = binding.call1((canonical,)).unwrap();
            assert_eq!(
                py_to_json_value(&value).unwrap(),
                json!(bucket),
                "{canonical}"
            );
        }
        let direct = py_status_bucket_for_status(py, "STARTING").unwrap();
        assert_eq!(
            py_to_json_value(direct.bind(py)).unwrap(),
            json!("Starting")
        );
    });
}

#[test]
fn aggregate_agent_group_status_binding_round_trips_reported_clan() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let binding = module.getattr("aggregate_agent_group_status").unwrap();
        let call = |entries: serde_json::Value| {
            let entries = json_value_to_py(py, &entries).unwrap();
            binding
                .call1((entries,))
                .map(|value| py_to_json_value(&value).unwrap())
        };

        // The clan chip `[S1 R1 W2 D4]` with one custom gate label.
        let mut entries = vec![
            json!({"status": "RUNNING", "effective_bucket": "Running"}),
            json!({"status": "WAITING", "effective_bucket": "Waiting"}),
            json!({"status": "WAITING", "effective_bucket": "Waiting"}),
            json!({
                "status": "UPDATE SASE?",
                "effective_bucket": "Stopped",
                "live_monitor": false,
            }),
        ];
        entries.extend(
            [(); 4].map(
                |()| json!({"status": "DONE", "effective_bucket": "Done"}),
            ),
        );
        assert_eq!(
            call(json!(entries)).unwrap(),
            json!({
                "status": "QUESTION",
                "bucket": "Stopped",
                "clan_source_index": 3,
            })
        );
        assert_eq!(
            call(json!([
                {
                    "status": "WAITING INPUT",
                    "effective_bucket": "Running",
                    "live_monitor": true,
                },
                {"status": "DONE", "effective_bucket": "Done"},
            ]))
            .unwrap(),
            json!({
                "status": "RUNNING",
                "bucket": "Running",
                "clan_source_index": 0,
            })
        );
        assert_eq!(
            call(json!([
                {"status": "DONE", "effective_bucket": "Done"},
                {"status": "CANCELED", "effective_bucket": "Done"},
            ]))
            .unwrap(),
            json!({
                "status": "CANCELED",
                "bucket": "Done",
                "clan_source_index": null,
            })
        );
        assert_eq!(
            call(json!([])).unwrap(),
            json!({"status": null, "bucket": null, "clan_source_index": null})
        );

        let error = call(json!([{"status": "DONE"}, {}])).unwrap_err();
        assert!(error.is_instance_of::<PyValueError>(py));
        assert!(error.to_string().contains("entries[1]"), "{error}");
    });
}

#[test]
fn agent_publication_batch_binding_returns_plain_dict() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        module
            .add_function(
                wrap_pyfunction!(py_plan_agent_publication_batches, &module)
                    .unwrap(),
            )
            .unwrap();
        let records = PyList::empty_bound(py);
        append_json(py, &records, json!({"path": "a.txt", "size_bytes": 4}));
        append_json(py, &records, json!({"path": "b.txt", "size_bytes": 7}));
        let value = module
            .getattr("plan_agent_publication_batches")
            .unwrap()
            .call1((records, 10_u64))
            .unwrap();
        assert_eq!(
            py_to_json_value(&value).unwrap(),
            json!({
                "schema_version": 1,
                "budget_bytes": 10,
                "total_size_bytes": 11,
                "batches": [
                    {"paths": ["a.txt"], "size_bytes": 4},
                    {"paths": ["b.txt"], "size_bytes": 7}
                ]
            })
        );
    });
}

#[test]
fn plan_agent_cleanup_binding_round_trips_json_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = PyList::empty_bound(py);
        append_json(
            py,
            &targets,
            json!({
                "identity": {"agent_type": "run", "cl_name": "done", "raw_suffix": "1"},
                "agent_type": "run",
                "status": "DONE",
                "pid": null,
                "workflow": null,
                "parent_workflow": null,
                "parent_timestamp": null,
                "raw_suffix": "1",
                "project_file": "/tmp/project.sase",
                "artifacts_dir": "/tmp/artifacts",
                "workspace": null,
                "tribe": null,
                "agent_clan": "shipping",
                "agent_clan_generation": "current-gen",
                "agent_name": "done",
                "display_name": "done",
                "start_time": null,
                "stop_time": null,
                "is_workflow_child": false,
                "agent_family_parallel": false,
                "appears_as_agent": false,
                "step_type": null
            }),
        );
        let request_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": sase_core::AGENT_CLEANUP_WIRE_SCHEMA_VERSION,
                "scope": "clan",
                "mode": "dismiss_completed",
                "focused_panel_tribe": null,
                "tribe": null,
                "clan_name": "shipping",
                "clan_generation": "current-gen",
                "identities": [],
                "include_pidless_as_dismissable": false
            }),
        )
        .unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();

        let result = py_plan_agent_cleanup(py, &targets, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();

        assert_eq!(
            value["schema_version"],
            json!(sase_core::AGENT_CLEANUP_WIRE_SCHEMA_VERSION)
        );
        assert_eq!(
            value["dismiss_items"][0]["identity"]["cl_name"],
            json!("done")
        );
        assert_eq!(value["kill_items"], json!([]));
        assert_eq!(value["confirmation_severity"], json!("dismiss"));
    });
}

#[test]
fn plan_agent_cleanup_binding_rejects_schema_mismatch() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let targets = PyList::empty_bound(py);
        let request_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": 999,
                "scope": "all_panels",
                "mode": "dismiss_completed"
            }),
        )
        .unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();

        let err = py_plan_agent_cleanup(py, &targets, request).unwrap_err();
        assert!(err.to_string().contains("schema mismatch"));
    });
}

#[test]
fn force_reuse_stop_barrier_binding_round_trips_json_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request_obj = json_value_to_py(
                py,
                &json!({
                    "schema_version": sase_core::FORCE_REUSE_STOP_BARRIER_WIRE_SCHEMA_VERSION,
                    "targets": [{
                        "name": "worker",
                        "artifacts_dir": "/tmp/worker",
                        "pid": 1234,
                        "was_live": true,
                        "stop_status": "killed",
                        "alive_after_stop": false,
                        "detail": null
                    }]
                }),
            )
            .unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();

        let result = py_decide_force_reuse_stop_barrier(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();

        assert_eq!(
            value["schema_version"],
            json!(sase_core::FORCE_REUSE_STOP_BARRIER_WIRE_SCHEMA_VERSION)
        );
        assert_eq!(value["proceed"], json!(true));
        assert_eq!(value["stopped"][0]["name"], json!("worker"));
        assert_eq!(value["unresolved"], json!([]));
    });
}

#[test]
fn plan_agent_ownership_batch_binding_round_trips_json_shape() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request_obj = json_value_to_py(
                py,
                &json!({
                    "schema_version": sase_core::AGENT_OWNERSHIP_BATCH_WIRE_SCHEMA_VERSION,
                    "owner": {"username": "alice", "machine_name": "athena"},
                    "known_owner_roots": ["athena", "alice.athena"],
                    "logical_slots": [{
                        "slot_id": "phase-1",
                        "requested_name": "alpha",
                        "expected_bead_id": "sase-xr.2",
                        "expected_assignee": "sase-xr.2",
                        "expected_owner": {
                            "name": "alpha",
                            "raw_suffix": "ts-a",
                            "artifacts_dir": "/projects/proj/artifacts/workflow/ts-a",
                            "reservation_kind": "claimed",
                            "marker_state": {
                                "status": "DONE",
                                "terminal": true,
                                "cleanup_allowed": true
                            }
                        }
                    }],
                    "cleanup_roots": [{
                        "root_id": "phase-1",
                        "requested_name": "alpha",
                        "expected_bead_id": "sase-xr.2",
                        "expected_assignee": "sase-xr.2",
                        "expected_owner": {
                            "name": "alpha",
                            "agent_name": "alpha",
                            "raw_suffix": "ts-a",
                            "artifacts_dir": "/projects/proj/artifacts/workflow/ts-a",
                            "reservation_kind": "claimed",
                            "marker_state": {
                                "status": "DONE",
                                "terminal": true,
                                "cleanup_allowed": true
                            }
                        }
                    }],
                    "source_records": [{
                        "record_id": "artifact-a",
                        "source_kind": "artifact",
                        "artifact_dir": "/projects/proj/artifacts/workflow/ts-a",
                        "raw_suffix": "ts-a",
                        "canonical_names": ["alpha"],
                        "relation_refs": [],
                        "outgoing_suffixes": []
                    }],
                    "reservation_snapshot": [{
                        "name": "alpha",
                        "source": "artifact",
                        "origin": "local",
                        "artifacts_dir": "/projects/proj/artifacts/workflow/ts-a",
                        "reservation_kind": "planned"
                    }],
                    "reservation_requests": [{
                        "request_id": "claim-alpha",
                        "operation": "claim_planned",
                        "name": "alice.athena.alpha",
                        "artifact_dir": "/projects/proj/artifacts/workflow/ts-a"
                    }]
                }),
            )
            .unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();

        let result = py_plan_agent_ownership_batch(py, request).unwrap();
        let value = py_to_json_value(result.bind(py)).unwrap();

        assert_eq!(
            value["schema_version"],
            json!(sase_core::AGENT_OWNERSHIP_BATCH_WIRE_SCHEMA_VERSION)
        );
        assert_eq!(value["selected_owners"][0]["root_id"], json!("phase-1"));
        assert_eq!(
            value["cleanup_closure"]["artifact_dirs"],
            json!(["/projects/proj/artifacts/workflow/ts-a"])
        );
        assert_eq!(
            value["slot_owner_predicates"][0]["expected_bead_id"],
            json!("sase-xr.2")
        );
        assert_eq!(
            value["reservation_decisions"][0]["storage_name"],
            json!("alpha")
        );
        assert_eq!(
            value["registry_merge_plan"][0]["expected"]["reservation_kind"],
            json!("planned")
        );
    });
}

#[test]
fn plan_agent_ownership_batch_binding_rejects_schema_mismatch() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let request_obj = json_value_to_py(
            py,
            &json!({
                "schema_version": 999,
                "owner": {"username": "alice", "machine_name": "athena"}
            }),
        )
        .unwrap();
        let request = request_obj.bind(py).downcast::<PyDict>().unwrap();

        let err = py_plan_agent_ownership_batch(py, request).unwrap_err();
        assert!(err.to_string().contains("schema mismatch"));
    });
}

fn archive_profile() -> serde_json::Value {
    json!({
        "pane_id": "agents-archive",
        "boolean": true,
        "fields": [
            {"key": "name", "exact_match": true, "searchable": true},
            {
                "key": "outcome",
                "value_kind": "enum",
                "static_values": ["done", "failed", "interrupted"],
            },
        ],
    })
}

fn request_dict<'py>(
    py: Python<'py>,
    value: serde_json::Value,
) -> Bound<'py, PyDict> {
    json_value_to_py(py, &value)
        .unwrap()
        .bind(py)
        .downcast::<PyDict>()
        .unwrap()
        .clone()
}

fn write_v3_index(py: Python<'_>, root: &std::path::Path) {
    std::fs::create_dir_all(root).unwrap();
    let bundle = root.join("alpha.json");
    std::fs::write(&bundle, "{}").unwrap();
    let sqlite3 = py.import_bound("sqlite3").unwrap();
    let conn = sqlite3
        .call_method1("connect", (root.join("index.sqlite").to_string_lossy(),))
        .unwrap();
    conn.call_method1(
        "executescript",
        ("
            CREATE TABLE dismissed_bundle_index_meta (
                key TEXT PRIMARY KEY, value TEXT NOT NULL
            );
            CREATE TABLE dismissed_bundle_summaries (
                bundle_path TEXT PRIMARY KEY,
                filename TEXT NOT NULL,
                source_username TEXT,
                source_machine TEXT,
                source_run_id TEXT,
                archive_visibility TEXT NOT NULL,
                agent_name TEXT,
                agent_session TEXT,
                agent_clan TEXT,
                agent_clan_generation TEXT,
                project_name TEXT,
                agent_session_role TEXT,
                workflow TEXT,
                agent_type TEXT NOT NULL,
                status TEXT NOT NULL,
                start_time TEXT,
                stop_time TEXT,
                dismissed_at TEXT,
                model TEXT,
                llm_provider TEXT,
                agent_tab TEXT,
                tribe TEXT,
                clan_tribe TEXT,
                runtime TEXT,
                retry_attempt INTEGER NOT NULL,
                retry_of_timestamp TEXT,
                durably_revivable INTEGER NOT NULL,
                is_workflow_child INTEGER NOT NULL,
                raw_suffix TEXT,
                parent_timestamp TEXT
            );
            CREATE TABLE archive_visibility_projection (
                source_username TEXT NOT NULL,
                source_machine TEXT NOT NULL,
                source_run_id TEXT NOT NULL,
                visibility TEXT NOT NULL,
                dismissed_at TEXT,
                PRIMARY KEY(source_username, source_machine, source_run_id)
            );
            INSERT INTO dismissed_bundle_index_meta(key, value)
                VALUES ('schema_version', '4');
        ",),
    )
    .unwrap();
    conn.call_method1(
        "execute",
        (
            "
            INSERT INTO dismissed_bundle_summaries (
                bundle_path, filename, source_username, source_machine,
                source_run_id, archive_visibility, agent_name, agent_type,
                status, stop_time, retry_attempt, durably_revivable,
                is_workflow_child, raw_suffix
            ) VALUES (
                ?, 'alpha.json', 'bryan', 'athena', 'alpha', 'hidden',
                '250302.alpha', 'run', 'DONE', '2025-03-02T12:00:00Z',
                0, 1, 0, 'alpha'
            )
            ",
            (bundle.to_string_lossy().as_ref(),),
        ),
    )
    .unwrap();
    conn.call_method0("commit").unwrap();
    conn.call_method0("close").unwrap();
}

#[test]
fn agent_archive_corpus_bindings_round_trip_missing_index() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "AgentArchiveCorpusHandle",
            "compile_agent_archive_corpus",
            "summarize_agent_archive_corpus",
            "rows_agent_archive_corpus",
            "lookup_agent_archive_corpus",
            "count_agent_archive_corpus",
        ] {
            assert!(module.getattr(name).is_ok(), "missing {name}");
        }

        // A root without an index file compiles to a missing, empty corpus
        // without creating or rebuilding anything on disk.
        let temp = tempfile::tempdir().unwrap();
        let request = request_dict(
            py,
            json!({
                "root": temp.path().to_string_lossy(),
                "index_status": {"status": "missing"},
                "timezone": "America/New_York",
            }),
        );
        let corpus = Bound::new(
            py,
            py_compile_agent_archive_corpus(py, &request).unwrap(),
        )
        .unwrap();
        let handle = corpus.get();
        assert_eq!(handle.__len__(), 0);
        assert_eq!(handle.timezone(), "America/New_York");
        assert_eq!(
            py_to_json_value(handle.status(py).unwrap().bind(py)).unwrap(),
            json!({"status": "missing"})
        );
        assert!(
            !temp.path().join("index.sqlite").exists(),
            "compile must not create the index"
        );

        let profile = archive_profile();
        let count_request =
            request_dict(py, json!({"query": "", "profile": profile}));
        let count =
            py_count_agent_archive_corpus(py, corpus.get(), &count_request)
                .unwrap();
        assert_eq!(
            py_to_json_value(count.bind(py)).unwrap(),
            json!({"count": 0})
        );
        let via_module = module
            .getattr("count_agent_archive_corpus")
            .unwrap()
            .call1((&corpus, &count_request))
            .unwrap();
        assert_eq!(py_to_json_value(&via_module).unwrap(), json!({"count": 0}));

        let summary_request = request_dict(
            py,
            json!({
                "query": "",
                "profile": profile,
                "group_by": "day",
            }),
        );
        let summary =
            py_summarize_agent_archive_corpus(py, handle, &summary_request)
                .unwrap();
        let summary = py_to_json_value(summary.bind(py)).unwrap();
        assert_eq!(summary["total"], json!(0));
        assert_eq!(summary["groups"], json!([]));

        let rows_request = request_dict(
            py,
            json!({
                "query": "",
                "profile": profile,
                "group_by": "day",
                "group_key": "2025-01-01",
                "offset": 0,
                "limit": 10,
            }),
        );
        let rows =
            py_rows_agent_archive_corpus(py, handle, &rows_request).unwrap();
        let rows = py_to_json_value(rows.bind(py)).unwrap();
        assert_eq!(rows["rows"], json!([]));
        assert_eq!(rows["total"], json!(0));

        let lookup_request = request_dict(py, json!({"name": "no-such-agent"}));
        let lookup =
            py_lookup_agent_archive_corpus(py, corpus.get(), &lookup_request)
                .unwrap();
        assert_eq!(
            py_to_json_value(lookup.bind(py)).unwrap(),
            json!({"row": null})
        );

        let bad_group_request = request_dict(
            py,
            json!({
                "query": "",
                "profile": profile,
                "group_by": "century",
            }),
        );
        let err =
            py_summarize_agent_archive_corpus(py, handle, &bad_group_request)
                .unwrap_err();
        assert!(
            err.to_string().contains("unsupported archive group_by"),
            "unexpected error: {err}"
        );
    });
}

#[test]
fn agent_archive_corpus_bindings_round_trip_current_index() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let temp = tempfile::tempdir().unwrap();
        write_v3_index(py, temp.path());
        let request = request_dict(
            py,
            json!({
                "root": temp.path().to_string_lossy(),
                "index_status": {"status": "ok"},
                "timezone": "UTC",
            }),
        );
        let corpus = Bound::new(
            py,
            py_compile_agent_archive_corpus(py, &request).unwrap(),
        )
        .unwrap();
        assert_eq!(corpus.get().__len__(), 1);
        assert_eq!(
            py_to_json_value(corpus.get().status(py).unwrap().bind(py))
                .unwrap(),
            json!({"status": "ok"})
        );

        let profile = archive_profile();
        let count_request =
            request_dict(py, json!({"query": "", "profile": profile}));
        let count =
            py_count_agent_archive_corpus(py, corpus.get(), &count_request)
                .unwrap();
        assert_eq!(
            py_to_json_value(count.bind(py)).unwrap(),
            json!({"count": 1})
        );

        let lookup_request = request_dict(py, json!({"name": "alpha"}));
        let lookup =
            py_lookup_agent_archive_corpus(py, corpus.get(), &lookup_request)
                .unwrap();
        let lookup = py_to_json_value(lookup.bind(py)).unwrap();
        assert_eq!(
            lookup["row"]["archive_key"]["source_run_id"],
            json!("alpha")
        );
    });
}

#[test]
fn dismissed_bundle_index_bindings_are_exported_and_round_trip() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        for name in [
            "upsert_dismissed_bundle_summary",
            "delete_dismissed_bundle_summaries_for_suffixes",
            "query_dismissed_bundle_summaries",
            "lookup_named_dismissed_bundle",
            "query_dismissed_bundle_paths_by_suffixes",
            "set_dismissed_bundle_visibility_for_suffixes",
            "query_dismissed_bundle_summary_identities",
            "dismissed_bundle_index_signature",
            "rebuild_dismissed_bundle_index",
            "dismissed_bundle_index_progress",
        ] {
            assert!(module.getattr(name).is_ok(), "missing {name}");
        }

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().to_string_lossy().into_owned();
        let bundle_path = temp
            .path()
            .join("20260512120000.json")
            .to_string_lossy()
            .into_owned();
        let bundle = json!({
            "raw_suffix": "20260512120000",
            "status": "DONE",
            "cl_name": "cl_a",
            "agent_type": "run",
            "agent_name": "agent-1",
            "workflow_name": "workflow-1",
            "source_username": "alice",
            "source_machine": "athena",
            "source_run_id": "run-1",
            "start_time": "2026-05-12T12:00:00",
            "dismissed_at": "2026-05-12T12:30:00",
            "model": "m1",
            "llm_provider": "p1",
        });
        std::fs::write(&bundle_path, serde_json::to_vec(&bundle).unwrap())
            .unwrap();

        assert!(py_upsert_dismissed_bundle_summary(
            py,
            &root,
            &bundle_path,
            &serde_json::to_string(&bundle).unwrap(),
        )
        .unwrap());
        assert!(py_upsert_dismissed_bundle_summary(
            py,
            &root,
            &bundle_path,
            "[1]"
        )
        .is_err());

        let signature = py_dismissed_bundle_index_signature(py, &root).unwrap();
        let signature = py_to_json_value(signature.bind(py)).unwrap();
        assert_eq!(signature["schema_version"], json!(4));
        assert_eq!(signature["row_count"], json!(1));

        let request = request_dict(py, json!({}));
        let rows =
            py_query_dismissed_bundle_summaries(py, &root, &request).unwrap();
        let rows = py_to_json_value(rows.bind(py)).unwrap();
        assert_eq!(rows.as_array().unwrap().len(), 1);
        assert_eq!(rows[0]["agent_id"], json!("alice.athena@run-1"));

        let named =
            py_lookup_named_dismissed_bundle(py, &root, "workflow-1", 200)
                .unwrap();
        let named = py_to_json_value(named.bind(py)).unwrap();
        assert_eq!(named["availability"], json!("ready"));
        assert_eq!(named["complete"], json!(true));
        assert_eq!(named["source"], json!("index"));
        assert_eq!(named["winner"]["bundle_path"], json!(bundle_path));
        assert_eq!(named["winner"]["artifacts_dir"], json!(temp.path()));

        let paths = py_query_dismissed_bundle_paths_by_suffixes(
            py,
            &root,
            vec!["20260512120000".to_string()],
        )
        .unwrap();
        let paths = py_to_json_value(paths.bind(py)).unwrap();
        assert_eq!(paths, json!([bundle_path]));

        let changed = py_set_dismissed_bundle_visibility_for_suffixes(
            py,
            &root,
            vec!["20260512120000".to_string()],
            "visible",
            Some("2026-05-12T13:00:00"),
            None,
            None,
        )
        .unwrap();
        assert_eq!(changed, 1);

        let identities =
            py_query_dismissed_bundle_summary_identities(py, &root).unwrap();
        let identities = py_to_json_value(identities.bind(py)).unwrap();
        assert_eq!(identities, json!([]));

        // Paths follow the hidden default, so the visible row drops out.
        let paths = py_query_dismissed_bundle_paths_by_suffixes(
            py,
            &root,
            vec!["20260512120000".to_string()],
        )
        .unwrap();
        let paths = py_to_json_value(paths.bind(py)).unwrap();
        assert_eq!(paths, json!([]));

        let progress = py_dismissed_bundle_index_progress(py, &root).unwrap();
        let progress = py_to_json_value(progress.bind(py)).unwrap();
        assert_eq!(progress, json!({"rebuilding": false, "indexed_rows": 0}));

        let report = py_rebuild_dismissed_bundle_index(py, &root).unwrap();
        let report = py_to_json_value(report.bind(py)).unwrap();
        assert_eq!(report, json!({"indexed_rows": 1, "skipped_corrupt": 0}));

        assert!(py_delete_dismissed_bundle_summaries_for_suffixes(
            py,
            &root,
            vec!["20260512120000".to_string()],
        )
        .unwrap());
        let signature = py_dismissed_bundle_index_signature(py, &root).unwrap();
        let signature = py_to_json_value(signature.bind(py)).unwrap();
        assert_eq!(signature["row_count"], json!(0));
    });
}
