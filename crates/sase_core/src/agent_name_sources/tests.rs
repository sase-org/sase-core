use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use rusqlite::Connection;
use serde_json::{json, Value};
use tempfile::tempdir;

use super::wire::{
    AgentNameSourceStateWire as State, AgentNameSourceVersionWire as Version,
    AgentNameSourceWire as Source, AgentNameSourcesRequestWire as Request,
    AgentNameSourcesWire as Scan,
};
use super::{
    agent_name_sources_signature, files, scan::scan_at, scan_agent_name_sources,
};

const WORKFLOW: &str = "projects/example/artifacts/ace-run";
const BUNDLE: &str = "dismissed_bundles/202612/nested/bundle.json";
const CACHE: &str = "agent_name_sources.sqlite";

fn request(home: &Path) -> Request {
    Request {
        sase_home: home.to_owned(),
        project_aliases: Default::default(),
        fields: vec!["name".into(), "turn".into()],
        pathlib_312: false,
    }
}

fn write(path: PathBuf, content: &str) -> PathBuf {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(&path, content).unwrap();
    path
}

// Exercise warm scans without sleeping through the coarse timestamp guard.
fn aged(request: &Request) -> Scan {
    scan_at(
        request,
        crate::fs_sig::mtime_ns(Some(
            SystemTime::now() + Duration::from_secs(10),
        )),
    )
}

fn object(nonempty: bool, fields: Value) -> State {
    State::Object {
        nonempty,
        fields: fields.as_object().unwrap().clone(),
    }
}

fn check_direct(source: &Source) {
    if !source.path.exists() {
        assert_eq!(source.state, State::Missing);
        assert_eq!(source.version, None);
        return;
    }
    let value: Value =
        serde_json::from_slice(&fs::read(&source.path).unwrap()).unwrap();
    let fields = value.as_object().unwrap();
    let mut projected = json!({});
    for key in ["name", "turn"] {
        if let Some(value) = fields.get(key) {
            projected[key] = value.clone();
        }
    }
    assert_eq!(source.state, object(!fields.is_empty(), projected));
    assert_eq!(
        source.version,
        Some(Version::from_metadata(&source.path.metadata().unwrap()))
    );
}

#[test]
fn ordered_cold_and_warm_artifacts_and_recursive_bundles_match_direct_reads() {
    let home = tempdir().unwrap();
    let request = request(home.path());
    let workflow = home.path().join(WORKFLOW);
    let flat = workflow.join("20261230110000");
    let sharded = workflow.join("202612/30/20261230120000");
    write(
        workflow.join("20261230120000/agent_meta.json"),
        r#"{"name":"shadowed"}"#,
    );
    write(sharded.join("agent_meta.json"), r#"{"unrequested":true}"#);
    write(sharded.join("done.json"), "{}");
    write(
        flat.join("agent_meta.json"),
        r#"{"name":"first","turn":{"key":[1,null,true]},"private":42}"#,
    );
    write(home.path().join(BUNDLE), r#"{"name":"nested","turn":null}"#);
    write(home.path().join("dismissed_bundles/.hidden.json"), "{}");
    write(home.path().join("dismissed_bundles/ignore.json.tmp"), "bad");
    // Enough distinct sources to split the parallel scan into chunks.
    for i in 0..96 {
        write(
            home.path().join(format!("dismissed_bundles/{i}.json")),
            &format!(r#"{{"name":"{i}"}}"#),
        );
    }

    let cold = aged(&request);
    let warm = aged(&request);
    assert_eq!((cold.parsed_files, cold.reused_files), (101, 0));
    #[cfg(unix)]
    assert_eq!((warm.parsed_files, warm.reused_files), (0, 101));
    assert!(cold.walk_errors.is_empty());
    assert_eq!(cold.read_errors, 0);
    assert_eq!(cold.artifacts.len(), 2);
    assert_eq!(cold.artifacts[0].artifact_dir, flat);
    assert_eq!(cold.artifacts[1].artifact_dir, sharded);
    assert_eq!(cold.bundles.len(), 98);
    assert_eq!(cold.bundles.last().unwrap().path, home.path().join(BUNDLE));
    for a in &cold.artifacts {
        check_direct(&a.meta);
        check_direct(&a.done);
    }
    for file in &cold.bundles {
        check_direct(file);
    }
    for scan in [scan_agent_name_sources(&request), warm] {
        assert_eq!(scan.artifacts, cold.artifacts);
        assert_eq!(scan.bundles, cold.bundles);
        assert_eq!(scan.signature, cold.signature);
    }
    assert_eq!(cold.signature, agent_name_sources_signature(&request));
    #[cfg(unix)]
    assert!(cold.signature.is_some());
}

#[test]
fn alias_selects_physical_workflow_and_preserves_original_owner_and_order() {
    let home = tempdir().unwrap();
    let mut request = request(home.path());
    request
        .project_aliases
        .insert("alias".into(), "example".into());
    let source = write(
        home.path()
            .join("projects/example/artifacts/custom/t/agent_meta.json"),
        r#"{"name":"physical"}"#,
    );
    write(
        home.path()
            .join("projects/alias/artifacts/custom/x/agent_meta.json"),
        r#"{"name":"alias"}"#,
    );
    let projects: Vec<_> = fs::read_dir(home.path().join("projects"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    let scan = aged(&request);
    assert_eq!(scan.artifacts.len(), 2);
    for (a, project) in scan.artifacts.iter().zip(projects) {
        assert_eq!(a.project_name, project);
        assert_eq!(a.workflow_dir, "custom");
        assert_eq!(a.meta.path, source);
        check_direct(&a.meta);
    }
}

#[test]
fn unsupported_json_is_never_cached_as_an_empty_object() {
    let home = tempdir().unwrap();
    let request = request(home.path());
    let dir = home.path().join(WORKFLOW).join("legacy");
    write(
        dir.join("agent_meta.json"),
        r#"{"name":"python","extra":NaN}"#,
    );
    write(dir.join("done.json"), "[]");
    write(home.path().join(BUNDLE), "{");
    for _ in 0..2 {
        let scan = aged(&request);
        assert!(scan.walk_errors.is_empty());
        assert_eq!(scan.read_errors, 0);
        let a = &scan.artifacts[0];
        assert_eq!(a.meta.state, State::Unparsed);
        assert!(a.meta.version.is_some());
        assert_eq!(a.done.state, State::NonObject);
        assert_eq!(scan.bundles[0].state, State::Unparsed);
        assert!(scan.parsed_files >= 2);
    }
}

#[test]
fn read_errors_are_distinct_from_absence_and_walk_errors() {
    let home = tempdir().unwrap();
    let request = request(home.path());
    let dir = home.path().join(WORKFLOW).join("legacy");
    fs::create_dir_all(dir.join("agent_meta.json")).unwrap();
    let scan = aged(&request);
    assert!(scan.walk_errors.is_empty());
    assert_eq!(scan.read_errors, 1);
    assert!(matches!(
        scan.artifacts[0].meta.state,
        State::ReadError { .. }
    ));
    assert_eq!(scan.artifacts[0].done.state, State::Missing);
    assert_eq!(scan.signature, None);
    assert_eq!(agent_name_sources_signature(&request), None);
    fs::remove_dir(dir.join("agent_meta.json")).unwrap();
    fs::write(home.path().join("dismissed_bundles"), "").unwrap();
    let scan = aged(&request);
    assert_eq!(scan.read_errors, 0);
    assert_eq!(scan.walk_errors.len(), 1);
    assert_eq!(scan.signature, None);
}

#[cfg(unix)]
#[test]
fn dangling_links_are_not_proof_of_absence() {
    use std::os::unix::fs::symlink;
    let home = tempdir().unwrap();
    let request = request(home.path());
    let dir = home.path().join(WORKFLOW).join("legacy");
    fs::create_dir_all(&dir).unwrap();
    symlink("missing", dir.join("agent_meta.json")).unwrap();
    symlink("missing", home.path().join("dismissed_bundles")).unwrap();
    let scan = aged(&request);
    assert_eq!(scan.walk_errors.len(), 1);
    assert_eq!(scan.read_errors, 1);
    assert!(matches!(
        scan.artifacts[0].meta.state,
        State::ReadError { .. }
    ));
    assert_eq!(scan.artifacts[0].done.state, State::Missing);
    assert!(scan.signature.is_none());
}

#[test]
fn race_retries_replacement_and_never_stamps_old_bytes_as_new() {
    let home = tempdir().unwrap();
    let source = write(home.path().join(BUNDLE), r#"{"name":"one"}"#);
    let mut result = files::observe(source.clone(), false);
    let fields = HashSet::from(["name"]);
    let mut calls = 0;
    files::parse(&mut result, &fields, || {
        calls += 1;
        if calls == 1 {
            let other =
                write(home.path().join("replacement"), r#"{"name":"two"}"#);
            fs::rename(other, &source).unwrap();
        }
    });
    assert_eq!(calls, 2);
    assert_eq!(result.state, object(true, json!({"name":"two"})));
    check_direct(&result);

    files::parse(&mut result, &fields, || {
        let other =
            write(home.path().join("replacement"), r#"{"name":"again"}"#);
        fs::rename(other, &source).unwrap();
    });
    assert_eq!(result.state, State::Unstable);
}

#[test]
fn recent_future_and_unreliable_versions_bypass_the_cache() {
    let home = tempdir().unwrap();
    let request = request(home.path());
    let path = write(home.path().join(BUNDLE), "{}");
    let version = Version::from_metadata(&path.metadata().unwrap());
    let now = version.mtime_ns.unwrap();
    assert!(!version.cacheable(now + 2_000_000_000));
    assert!(!version.cacheable(now - 1));
    for v in [
        Version {
            dev: None,
            ..version
        },
        Version {
            ino: Some(0),
            ..version
        },
        Version {
            ctime_ns: None,
            ..version
        },
        Version {
            mtime_ns: None,
            ..version
        },
    ] {
        assert!(!v.cacheable(i64::MAX));
    }
    assert_eq!(scan_at(&request, now).parsed_files, 1);
    // Recent sources must neither seed the next scan nor hit old rows.
    assert_eq!(aged(&request).parsed_files, 1);
    assert_eq!(scan_at(&request, now).reused_files, 0);
    assert_eq!(scan_at(&request, now - 1).reused_files, 0);
}

#[cfg(unix)]
#[test]
fn restored_mtime_cannot_hide_an_in_place_rewrite() {
    let home = tempdir().unwrap();
    let request = request(home.path());
    let path = write(home.path().join(BUNDLE), r#"{"name":"one"}"#);
    let original = path.metadata().unwrap().modified().unwrap();
    let first = aged(&request);
    let before = first.bundles[0].version.unwrap();
    // Move beyond the filesystem's ctime tick even on fast tmpfs.
    std::thread::sleep(Duration::from_millis(20));
    fs::write(&path, r#"{"name":"two"}"#).unwrap();
    fs::File::open(&path)
        .unwrap()
        .set_modified(original)
        .unwrap();
    let after = Version::from_metadata(&path.metadata().unwrap());
    assert_ne!(after.ctime_ns, before.ctime_ns);
    assert_eq!(
        after,
        Version {
            ctime_ns: after.ctime_ns,
            ..before
        }
    );
    assert_ne!(first.signature, agent_name_sources_signature(&request));
    let current = aged(&request);
    assert_eq!(current.parsed_files, 1);
    check_direct(&current.bundles[0]);
    assert_eq!(current.signature, agent_name_sources_signature(&request));
    assert_eq!(aged(&request).reused_files, 1);
}

#[cfg(unix)]
#[test]
fn rewalk_finds_creations_and_only_prunes_deletions_after_complete_walk() {
    let home = tempdir().unwrap();
    let request = request(home.path());
    let path = write(home.path().join(BUNDLE), "{}");
    let first = aged(&request);
    let meta = write(
        home.path().join(WORKFLOW).join("legacy/agent_meta.json"),
        "{}",
    );
    assert_ne!(first.signature, agent_name_sources_signature(&request));
    let mixed = aged(&request);
    assert_eq!((mixed.parsed_files, mixed.reused_files), (1, 1));
    let done = write(meta.with_file_name("done.json"), "{}");
    assert_ne!(mixed.signature, agent_name_sources_signature(&request));
    let all = aged(&request);
    assert_eq!((all.parsed_files, all.reused_files), (1, 2));
    let count = || {
        Connection::open(home.path().join(CACHE))
            .unwrap()
            .query_row("SELECT COUNT(*) FROM sources", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
    };
    assert_eq!(count(), 3);
    fs::remove_file(path).unwrap();
    fs::remove_file(done).unwrap();
    let broken = home.path().join(WORKFLOW).join("broken");
    std::os::unix::fs::symlink(&broken, &broken).unwrap();
    let failed = aged(&request);
    assert!(!failed.walk_errors.is_empty());
    assert_eq!(failed.signature, None);
    assert_eq!(count(), 3);
    fs::remove_file(broken).unwrap();
    let latest = aged(&request);
    assert_ne!(all.signature, latest.signature);
    assert!(latest.bundles.is_empty());
    assert_eq!(latest.artifacts[0].done.state, State::Missing);
    assert_eq!(count(), 1);
}

#[cfg(unix)]
#[test]
fn unavailable_or_corrupt_cache_preserves_results_and_is_rebuilt_when_possible()
{
    use std::os::unix::fs::PermissionsExt;
    let home = tempdir().unwrap();
    let request = request(home.path());
    write(home.path().join(BUNDLE), r#"{"name":"held"}"#);
    let path = home.path().join(CACHE);
    let expected = aged(&request);
    assert_eq!(expected.parsed_files, 1);
    let assert_direct = || {
        let result = aged(&request);
        assert_eq!(result.bundles, expected.bundles);
        assert_eq!(result.signature, expected.signature);
        assert_eq!((result.parsed_files, result.reused_files), (1, 0));
    };
    let locked = Connection::open(&path).unwrap();
    locked.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let before = Version::from_metadata(&path.metadata().unwrap());
    assert_direct();
    locked.execute_batch("ROLLBACK").unwrap();
    drop(locked);
    assert_eq!(Version::from_metadata(&path.metadata().unwrap()), before);
    assert_eq!(aged(&request).reused_files, 1);

    fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
    assert_direct();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(&path, b"damaged SQLite database").unwrap();
    assert_direct();
    assert_eq!(aged(&request).reused_files, 1);
    fs::remove_file(&path).unwrap();
    assert_direct();
    assert_eq!(aged(&request).reused_files, 1);
}

#[cfg(unix)]
#[test]
fn decodable_damage_and_key_or_profile_substitution_are_misses() {
    let home = tempdir().unwrap();
    let mut request = request(home.path());
    let path =
        write(home.path().join(BUNDLE), r#"{"name":"held","other":123}"#);
    let expected = aged(&request);
    let conn = Connection::open(home.path().join(CACHE)).unwrap();
    let replacement =
        serde_json::to_vec(&object(true, json!({"name":"free"}))).unwrap();
    conn.execute("UPDATE sources SET payload=?1", [replacement])
        .unwrap();
    let repaired = aged(&request);
    assert_eq!(repaired.parsed_files, 1);
    assert_eq!(repaired.bundles, expected.bundles);
    assert_eq!(aged(&request).reused_files, 1);

    // A hard link deliberately gives the two paths identical versions.
    let other = home.path().join("dismissed_bundles/twin.json");
    fs::hard_link(&path, &other).unwrap();
    aged(&request);
    conn.execute("DELETE FROM sources WHERE path=?1", [other.to_str()])
        .unwrap();
    conn.execute("UPDATE sources SET path=?1", [other.to_str()])
        .unwrap();
    assert_eq!(aged(&request).parsed_files, 2);

    request.fields = vec!["other".into()];
    conn.execute(
        "UPDATE sources SET profile=?1",
        [super::cache::profile(&request)],
    )
    .unwrap();
    let changed = aged(&request);
    assert_eq!(changed.parsed_files, 2);
    assert_eq!(changed.bundles[0].state, object(true, json!({"other":123})));
    assert_eq!(aged(&request).reused_files, 2);
    conn.execute("UPDATE sources SET checksum=zeroblob(32)", [])
        .unwrap();
    assert_eq!(aged(&request).parsed_files, 2);
}

#[cfg(unix)]
#[test]
fn different_field_lists_cannot_mix_across_processes() {
    use std::process::Command;

    const CHILD_HOME: &str = "SASE_NAME_SOURCES_CHILD_HOME";
    if let Some(home) = std::env::var_os(CHILD_HOME) {
        let mut request = request(Path::new(&home));
        request.fields = vec!["other".into()];
        let changed = aged(&request);
        assert_eq!(changed.parsed_files, 2);
        for source in changed.bundles {
            assert_eq!(source.state, object(true, json!({"other":"child"})));
        }
        assert_eq!(aged(&request).reused_files, 2);
        return;
    }
    let home = tempdir().unwrap();
    let request = request(home.path());
    let contents = r#"{"name":"parent","other":"child"}"#;
    write(home.path().join(BUNDLE), contents);
    aged(&request);
    write(home.path().join("dismissed_bundles/added.json"), contents);

    // Pause the parent between its snapshot and its update. The child
    // replaces the old row and populates the new path using its own fields.
    let (mut connection, snapshot) = super::cache::load(&request);
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", std::thread::current().name().unwrap()])
        .env(CHILD_HOME, home.path())
        .output()
        .unwrap();
    assert!(child.status.success(), "{child:?}");

    let mut added =
        files::observe(home.path().join("dismissed_bundles/added.json"), false);
    files::parse(&mut added, &HashSet::from(["name", "turn"]), || {});
    super::cache::save(
        connection.as_mut().unwrap(),
        &snapshot,
        &[&added],
        None,
    )
    .unwrap();
    let parent = aged(&request);
    assert_eq!((parent.parsed_files, parent.reused_files), (1, 1));
    for source in &parent.bundles {
        assert_eq!(source.state, object(true, json!({"name":"parent"})));
    }
    assert_eq!(aged(&request).reused_files, 2);
}
