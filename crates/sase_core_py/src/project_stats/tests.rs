use super::*;
use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::prelude::*;
use crate::test_support::git;
use serde_json::json;
use std::fs;

fn tiny_repo() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    git(&repo, &["init", "--initial-branch=main"]);
    git(&repo, &["config", "user.name", "SASE Test"]);
    git(&repo, &["config", "user.email", "sase@example.test"]);
    git(&repo, &["config", "commit.gpgsign", "false"]);
    fs::write(repo.join("src/lib.rs"), "pub fn hello() {}\n").unwrap();
    git(&repo, &["add", "-A"]);
    git(
        &repo,
        &[
            "commit",
            "-m",
            "agent commit\n\nSASE_AGENT=writer\nSASE_MODEL=anthropic/opus\n",
        ],
    );
    let cache = tmp.path().join("cache");
    (tmp, repo, cache)
}

fn empty_repo() -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "--initial-branch=main"]);
    git(&repo, &["config", "user.name", "SASE Test"]);
    git(&repo, &["config", "user.email", "sase@example.test"]);
    git(&repo, &["config", "commit.gpgsign", "false"]);
    let cache = tmp.path().join("cache");
    (tmp, repo, cache)
}

fn request_dict<'py>(
    py: Python<'py>,
    repo: &std::path::Path,
    cache: &std::path::Path,
) -> Bound<'py, PyDict> {
    request_dict_with(py, repo, cache, &["output"], repo, true)
}

fn request_dict_with<'py>(
    py: Python<'py>,
    code_repo: &std::path::Path,
    cache: &std::path::Path,
    facets: &[&str],
    record_repo: &std::path::Path,
    include_code: bool,
) -> Bound<'py, PyDict> {
    let code_repos = if include_code {
        json!([{
            "id": "primary",
            "name": "primary",
            "kind": "primary",
            "path": code_repo.to_string_lossy(),
            "identity": "https://example.test/tiny.git",
            "ref_candidates": ["main", "HEAD"],
        }])
    } else {
        json!([])
    };
    let record_repos = if record_repo != code_repo || !include_code {
        json!([{
            "id": "records",
            "name": "records",
            "kind": "sidecar",
            "path": record_repo.to_string_lossy(),
            "identity": "https://example.test/records.git",
            "ref_candidates": ["main", "HEAD"],
        }])
    } else {
        json!([])
    };
    let value = json!({
        "schema_version": 1,
        "start_ts": 0,
        "end_ts": 4_000_000_000i64,
        "now_ts": 4_000_000_000i64,
        "timezone": "America/New_York",
        "facets": facets,
        "cache_dir": cache.to_string_lossy(),
        "projects": [{
            "key": "tiny",
            "label": "Tiny",
            "state": "enabled",
            "selection": "always",
            "index_project_names": [],
            "code_repos": code_repos,
            "record_repos": record_repos,
            "not_counted": [],
            "plan_store": {
                "storage": "in_tree",
                "plans_dir": "sdd/plans",
            },
        }],
    });
    let object = json_value_to_py(py, &value).unwrap();
    object
        .bind(py)
        .downcast::<pyo3::types::PyDict>()
        .unwrap()
        .clone()
}

#[test]
fn project_stats_query_is_registered() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_stats(&module).unwrap();
        assert!(module.getattr("project_stats_query").is_ok());
    });
}

#[test]
fn project_stats_query_round_trips_a_nontrivial_repo() {
    pyo3::prepare_freethreaded_python();
    let (_tmp, repo, cache) = tiny_repo();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_stats(&module).unwrap();
        let request = request_dict(py, &repo, &cache);
        let func = module.getattr("project_stats_query").unwrap();
        let result = func.call1((request,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["schema_version"], json!(1));
        assert_eq!(value["projects"][0]["output"]["commits"], json!(1));
        assert_eq!(value["projects"][0]["output"]["agent_commits"], json!(1));
        assert_eq!(value["projects"][0]["output"]["plans_legend"], json!(0));
        assert!(value["projects"][0]["code"].is_null());
        assert!(value["projects"][0]["runs"].is_null());
        assert!(value["projects"][0]["output"]["commits"].is_number());
        let pace = &value["projects"][0]["output"]["pace"];
        assert!(pace["commits_per_day"].is_number());
        assert!(pace["window_days"].is_number());
        assert!(pace["first_day"].is_string());
        let daily = pace["daily"].as_array().expect("pace.daily");
        let daily_sum: u64 =
            daily.iter().map(|value| value.as_u64().unwrap()).sum();
        assert_eq!(daily_sum, 1);
        assert!(value["fingerprint"].as_str().unwrap().len() > 16);
    });
}

#[test]
fn project_stats_query_serializes_null_counts_for_unavailable_sources() {
    pyo3::prepare_freethreaded_python();
    let tmp = tempfile::tempdir().unwrap();
    let cache = tmp.path().join("cache");
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_stats(&module).unwrap();
        let value = json!({
            "schema_version": 1,
            "start_ts": 0,
            "end_ts": 4_000_000_000i64,
            "now_ts": 4_000_000_000i64,
            "timezone": "America/New_York",
            "facets": ["output"],
            "cache_dir": cache.to_string_lossy(),
            "projects": [{
                "key": "missing",
                "label": "Missing",
                "state": "enabled",
                "selection": "always",
                "index_project_names": [],
                "code_repos": [{
                    "id": "primary",
                    "name": "primary",
                    "kind": "primary",
                    "path": "/no/such/project-stats-repo",
                    "identity": "https://example.test/missing.git",
                    "ref_candidates": ["main"],
                }],
                "record_repos": [],
                "not_counted": [],
                "plan_store": {
                    "storage": "in_tree",
                    "plans_dir": "sdd/plans",
                },
            }],
        });
        let request = json_value_to_py(py, &value).unwrap();
        let object = request
            .bind(py)
            .downcast::<pyo3::types::PyDict>()
            .unwrap()
            .clone();
        let func = module.getattr("project_stats_query").unwrap();
        let result = func.call1((object,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert!(value["projects"][0]["output"].is_object());
        assert!(value["projects"][0]["output"]["commits"].is_null());
        assert!(value["projects"][0]["output"]["pace"].is_null());
        assert!(value["projects"][0]["lifetime"]["commits"].is_null());
        assert!(value["portfolio"]["output"]["commits"].is_null());
        assert!(value["projects"][0]["code"].is_null());
    });
}

#[test]
fn project_stats_query_rejects_an_invalid_request() {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_stats(&module).unwrap();
        let request = json_value_to_py(
            py,
            &json!({
                "schema_version": 99,
                "start_ts": 0,
                "end_ts": 1,
                "now_ts": 1,
                "timezone": "America/New_York",
            }),
        )
        .unwrap();
        let func = module.getattr("project_stats_query").unwrap();
        let error = func.call1((request,)).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("unsupported project statistics schema"),
            "{message}"
        );
    });
}

#[test]
fn project_stats_query_round_trips_code_only() {
    pyo3::prepare_freethreaded_python();
    let (_tmp, repo, cache) = tiny_repo();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_stats(&module).unwrap();
        let request =
            request_dict_with(py, &repo, &cache, &["code"], &repo, true);
        let func = module.getattr("project_stats_query").unwrap();
        let result = func.call1((request,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert!(value["projects"][0]["output"].is_null());
        assert_eq!(value["projects"][0]["code"]["code_files"], json!(1));
        assert_eq!(value["projects"][0]["code"]["counter"], json!("sloc"));
        assert_eq!(
            value["projects"][0]["repos"][0]["snapshot"]["counter"],
            json!("sloc")
        );
        assert_eq!(value["portfolio"]["code"]["counter"], json!("sloc"));
        assert!(value["projects"][0]["repos"][0]["snapshot"].is_object());
        assert!(value["portfolio"]["code"].is_object());
    });
}

#[test]
fn project_stats_query_round_trips_combined_and_records() {
    pyo3::prepare_freethreaded_python();
    let (_tmp, repo, cache) = tiny_repo();
    let records = _tmp.path().join("records");
    fs::create_dir_all(&records).unwrap();
    git(&records, &["init", "--initial-branch=main"]);
    git(&records, &["config", "user.name", "SASE Test"]);
    git(&records, &["config", "user.email", "sase@example.test"]);
    git(&records, &["config", "commit.gpgsign", "false"]);
    fs::write(records.join("note.md"), "body\n").unwrap();
    git(&records, &["add", "-A"]);
    git(&records, &["commit", "-m", "record"]);
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_stats(&module).unwrap();
        let request = request_dict_with(
            py,
            &repo,
            &cache,
            &["output", "code"],
            &records,
            true,
        );
        let func = module.getattr("project_stats_query").unwrap();
        let result = func.call1((request,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["projects"][0]["output"]["commits"], json!(1));
        assert_eq!(value["projects"][0]["code"]["code_files"], json!(1));
        let record = value["projects"][0]["repos"]
            .as_array()
            .unwrap()
            .iter()
            .find(|repo| repo["tier"] == json!("records"))
            .unwrap();
        assert_eq!(record["snapshot"]["tracked_files"], json!(1));
        assert!(record["snapshot"]["tracked_lines"].is_null());
        assert_eq!(record["snapshot"]["lifetime_commits"], json!(1));
    });
}

#[test]
fn project_stats_query_code_unavailable_and_zero() {
    pyo3::prepare_freethreaded_python();
    let tmp = tempfile::tempdir().unwrap();
    let cache = tmp.path().join("cache");
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_stats(&module).unwrap();
        let value = json!({
            "schema_version": 1,
            "start_ts": 0,
            "end_ts": 4_000_000_000i64,
            "now_ts": 4_000_000_000i64,
            "timezone": "America/New_York",
            "facets": ["code"],
            "cache_dir": cache.to_string_lossy(),
            "projects": [{
                "key": "missing",
                "label": "Missing",
                "state": "enabled",
                "selection": "always",
                "index_project_names": [],
                "code_repos": [{
                    "id": "primary",
                    "name": "primary",
                    "kind": "primary",
                    "path": "/no/such/project-stats-repo",
                    "identity": "https://example.test/missing.git",
                    "ref_candidates": ["main"],
                }],
                "record_repos": [],
                "not_counted": [],
                "plan_store": {
                    "storage": "in_tree",
                    "plans_dir": "sdd/plans",
                },
            }],
        });
        let request = json_value_to_py(py, &value).unwrap();
        let object = request
            .bind(py)
            .downcast::<pyo3::types::PyDict>()
            .unwrap()
            .clone();
        let func = module.getattr("project_stats_query").unwrap();
        let result = func.call1((object,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert!(value["projects"][0]["code"].is_object());
        assert!(value["projects"][0]["code"]["code_files"].is_null());
        assert_eq!(value["projects"][0]["code"]["repos_measured"], json!(0));
    });

    let (_tmp, repo, cache) = empty_repo();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_stats(&module).unwrap();
        let request =
            request_dict_with(py, &repo, &cache, &["code"], &repo, true);
        let func = module.getattr("project_stats_query").unwrap();
        let result = func.call1((request,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        assert_eq!(value["projects"][0]["code"]["code_files"], json!(0));
        assert!(value["projects"][0]["code"]["test_share"].is_null());
        assert_eq!(value["projects"][0]["code"]["repos_measured"], json!(1));
    });
}

#[test]
fn project_stats_pace_resolves_kathmandu_midnight_gap_through_binding() {
    use std::process::Command;
    pyo3::prepare_freethreaded_python();
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    fs::create_dir_all(repo.join("src")).unwrap();
    git(&repo, &["init", "--initial-branch=main"]);
    git(&repo, &["config", "user.name", "SASE Test"]);
    git(&repo, &["config", "user.email", "sase@example.test"]);
    git(&repo, &["config", "commit.gpgsign", "false"]);
    fs::write(repo.join("src/lib.rs"), "pub fn hello() {}\n").unwrap();
    git(&repo, &["add", "-A"]);
    let status = Command::new("git")
        .arg("-C")
        .arg(&repo)
        .args(["commit", "-m", "kathmandu"])
        .env("GIT_AUTHOR_DATE", "@504902100")
        .env("GIT_COMMITTER_DATE", "@504902100")
        .status()
        .unwrap();
    assert!(status.success());
    let cache = tmp.path().join("cache");
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_project_stats(&module).unwrap();
        let value = json!({
            "schema_version": 1,
            "start_ts": 0,
            "end_ts": 505073700i64,
            "now_ts": 505073700i64,
            "timezone": "Asia/Kathmandu",
            "facets": ["output"],
            "cache_dir": cache.to_string_lossy(),
            "projects": [{
                "key": "tiny",
                "label": "Tiny",
                "state": "enabled",
                "selection": "always",
                "index_project_names": [],
                "code_repos": [{
                    "id": "primary",
                    "name": "primary",
                    "kind": "primary",
                    "path": repo.to_string_lossy(),
                    "identity": "https://example.test/tiny.git",
                    "ref_candidates": ["main", "HEAD"],
                }],
                "record_repos": [],
                "not_counted": [],
                "plan_store": {
                    "storage": "in_tree",
                    "plans_dir": "sdd/plans",
                },
            }],
        });
        let request = json_value_to_py(py, &value).unwrap();
        let object = request
            .bind(py)
            .downcast::<pyo3::types::PyDict>()
            .unwrap()
            .clone();
        let func = module.getattr("project_stats_query").unwrap();
        let result = func.call1((object,)).unwrap();
        let value = py_to_json_value(&result).unwrap();
        let pace = &value["projects"][0]["output"]["pace"];
        assert_eq!(pace["window_start_ts"], json!(504901800i64));
        assert_eq!(pace["window_end_ts"], json!(505073700i64));
        assert_eq!(pace["first_day"], json!("1986-01-01"));
        assert_eq!(pace["daily"], json!([1, 0]));
        let daily_sum: u64 = pace["daily"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item.as_u64().unwrap())
            .sum();
        assert_eq!(daily_sum, 1);
        let window_days = pace["window_days"].as_f64().unwrap();
        assert!((window_days - 171900.0 / 86_400.0).abs() < 1e-9);
        let rate = pace["commits_per_day"].as_f64().unwrap();
        assert!((rate - 86_400.0 / 171900.0).abs() < 1e-9);
        for path in [
            "projects[0].repos[0].output.pace",
            "projects[0].output.pace",
            "portfolio.output.pace",
        ] {
            let mut node = &value;
            for key in path.split('.') {
                if let Some(index) = key.strip_suffix(']') {
                    let (name, num) = index.split_once('[').unwrap();
                    node = &node[name][num.parse::<usize>().unwrap()];
                } else {
                    node = &node[key];
                }
            }
            assert_eq!(node["window_start_ts"], json!(504901800i64), "{path}");
        }
    });
}
