//! Tests that need more than one real process.
//!
//! Each one runs this test binary again with [`CHILD_ROOT_ENV`] set, and the
//! same test then plays the part of the child.

use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use tempfile::{tempdir, NamedTempFile};

use super::super::store::{with_ledger_lock, LOCK_TIMEOUT_ENV};
use super::*;

const CHILD_ROOT_ENV: &str = "SASE_BEAD_CHANGE_LEDGER_TEST_ROOT";
const CHILD_NAME_ENV: &str = "SASE_BEAD_CHANGE_LEDGER_TEST_NAME";
const WRITES: u32 = 20;

fn child_root() -> Option<PathBuf> {
    env::var_os(CHILD_ROOT_ENV).map(PathBuf::from)
}

fn spawn_child(root: &Path, name: &str) -> Child {
    let test_name = std::thread::current().name().unwrap().to_owned();
    Command::new(env::current_exe().unwrap())
        .args(["--exact", &test_name, "--nocapture"])
        .env(CHILD_ROOT_ENV, root)
        .env(CHILD_NAME_ENV, name)
        // A loaded machine may make the children wait on each other.
        .env(LOCK_TIMEOUT_ENV, "60")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap()
}

#[test]
fn two_processes_writing_at_once_lose_nothing() {
    if let Some(root) = child_root() {
        let name = env::var(CHILD_NAME_ENV).unwrap();
        for index in 0..WRITES {
            let id = format!("{name}{index:02}");
            publish_change_signal(&root, BEAD, &[event(&id, &at(index))])
                .unwrap();
            let read = BeadSessionRecordUpdateWire {
                read_event_ids: vec![id],
                ..update(index)
            };
            update_session_record(&root, &read).unwrap();
        }
        return;
    }

    let temp = tempdir().unwrap();
    let root = temp.path();
    let children = ["a", "b"].map(|name| spawn_child(root, name));
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }

    let expected: std::collections::BTreeSet<_> = ["a", "b"]
        .iter()
        .flat_map(|name| (0..WRITES).map(move |i| format!("{name}{i:02}")))
        .collect();
    let signal = read_change_signal(root, BEAD).unwrap().unwrap();
    let published: std::collections::BTreeSet<_> = signal
        .events
        .into_iter()
        .map(|event| event.event_id)
        .collect();
    assert_eq!(published, expected);
    let record = read_session_record(root, SESSION, BEAD).unwrap().unwrap();
    assert_eq!(
        record.read.into_keys().collect::<Vec<_>>(),
        expected.into_iter().collect::<Vec<_>>()
    );
}

#[test]
fn a_crash_between_write_and_rename_keeps_the_old_file() {
    if let Some(root) = child_root() {
        let _: Result<(), _> = with_ledger_lock(&root, "crash", || {
            let mut staged = NamedTempFile::new_in(root.join("signals"))?;
            staged.write_all(b"{\"schema_version\":1,")?;
            staged.flush()?;
            // Skips every destructor, so the staged file stays behind.
            std::process::exit(3)
        });
        unreachable!("the child exits while it holds the lock");
    }

    let temp = tempdir().unwrap();
    let root = temp.path();
    let before = publish_change_signal(root, BEAD, &[event("e1", &at(1))])
        .unwrap()
        .signal;
    assert!(!spawn_child(root, "crash").wait().unwrap().success());
    let signal_files = || fs::read_dir(root.join("signals")).unwrap().count();
    assert_eq!(signal_files(), 2, "the child left a half-written file");

    assert_eq!(read_change_signal(root, BEAD).unwrap(), Some(before));
    let after = publish_change_signal(root, BEAD, &[event("e2", &at(2))])
        .unwrap()
        .signal;
    assert_eq!(event_ids(&after), ["e1", "e2"]);
    let outcome = prune_change_ledger(root).unwrap();
    assert_eq!(outcome.removed_temporaries, 1);
    assert_eq!(signal_files(), 1);
}
