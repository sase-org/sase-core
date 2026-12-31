use std::fs;

use serde_json::json;
use tempfile::tempdir;

use crate::json_bridge::{json_value_to_py, py_to_json_value};
use crate::prelude::*;
use crate::sase_core_rs;

#[test]
fn registered_scan_and_signature_round_trip_and_follow_pathlib_order() {
    let home = tempdir().unwrap();
    let dir = home
        .path()
        .join("projects/p/artifacts/ace-run/202612/30/20261230123456");
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("agent_meta.json"), r#"{"ignored":1}"#).unwrap();
    fs::write(dir.join("done.json"), "{}").unwrap();
    let root = home.path().join("dismissed_bundles");
    for path in [
        "root.json",
        "a/nested/bundle.json",
        "b/child.json",
        "a/other/inner.json",
        "a/child.json",
        "b/nested/child/bundle.json",
        "b/nested/bundle.json",
        ".hidden.json",
        "a/bundle.json.txt",
    ] {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(
            path,
            r#"{"name":"kept","ignored":1,"turn":{"name":"nested"}}"#,
        )
        .unwrap();
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(root.join("a"), root.join("link")).unwrap();

    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        sase_core_rs(py, &module).unwrap();
        let scan = module.getattr("scan_agent_name_sources").unwrap();
        let signature = module.getattr("agent_name_sources_signature").unwrap();
        assert!(scan.call1((PyDict::new_bound(py),)).is_err());
        let request = json_value_to_py(py, &json!({
            "sase_home": home.path(), "fields": ["name", "turn"], "project_aliases": {}
        })).unwrap();
        let result =
            py_to_json_value(&scan.call1((&request,)).unwrap()).unwrap();
        let artifact = &result["artifacts"][0];
        assert_eq!(artifact["artifact_dir"], json!(dir));
        assert_eq!(artifact["meta"]["status"], "object");
        assert_eq!(artifact["meta"]["fields"], json!({}));
        assert_eq!(artifact["meta"]["nonempty"], true);
        assert_eq!(artifact["done"]["nonempty"], false);
        assert_eq!(artifact["done"]["version"]["size"], 2);
        assert_eq!(result["read_errors"], 0);
        assert_eq!(result["walk_errors"], json!([]));
        let expected: Vec<_> = py
            .import_bound("pathlib")
            .unwrap()
            .getattr("Path")
            .unwrap()
            .call1((root,))
            .unwrap()
            .call_method1("rglob", ("*.json",))
            .unwrap()
            .iter()
            .unwrap()
            .map(|p| p.unwrap().extract::<PathBuf>().unwrap())
            .collect();
        let bundles = result["bundles"].as_array().unwrap();
        assert_eq!(bundles.len(), expected.len());
        for (file, path) in bundles.iter().zip(expected) {
            assert_eq!(file["path"], json!(path));
            assert_eq!(
                file["fields"],
                json!({"name":"kept","turn":{"name":"nested"}})
            );
        }
        let recheck = || {
            py_to_json_value(&signature.call1((&request,)).unwrap()).unwrap()
        };
        assert_eq!(result["signature"], recheck());
        #[cfg(unix)]
        {
            assert!(result["signature"].is_string());
            fs::remove_file(dir.join("done.json")).unwrap();
            assert_ne!(result["signature"], recheck());
        }
    });
}
