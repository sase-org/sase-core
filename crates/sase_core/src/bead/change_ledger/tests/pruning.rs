use std::fs::OpenOptions;
use std::path::Path;
use std::time::{Duration, SystemTime};

use tempfile::tempdir;

use super::super::paths::prune_marker_path;
use super::*;

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

fn make_older(path: impl AsRef<Path>, days: u32) {
    OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_modified(SystemTime::now() - DAY * days)
        .unwrap();
}

/// Write a signal and a record for `bead`, and return their paths.
fn track(root: &Path, bead: &str) -> BeadChangeLedgerPathsWire {
    publish_change_signal(root, bead, &[event("e1", &at(1))]).unwrap();
    let seed = BeadSessionRecordUpdateWire {
        bead_id: bead.to_string(),
        baseline_event_ids: Some(Vec::new()),
        ..update(1)
    };
    update_session_record(root, &seed).unwrap();
    change_ledger_paths(root, SESSION, bead).unwrap()
}

#[test]
fn prune_removes_only_what_nothing_has_touched() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    let gone = track(root, "gone-1");
    make_older(&gone.signal_path, 31);
    make_older(&gone.record_path, 31);
    let recent = track(root, "recent-1");
    make_older(&recent.signal_path, 29);
    make_older(&recent.record_path, 29);
    // Its session is alive, so an old signal may still hold unread changes.
    let waiting = track(root, "waiting-1");
    make_older(&waiting.signal_path, 90);

    let outcome = prune_change_ledger(root).unwrap();
    assert_eq!(
        outcome,
        BeadChangeLedgerPruneWire {
            removed_signals: 1,
            removed_records: 1,
            removed_temporaries: 0,
        }
    );
    assert!(!Path::new(&gone.signal_path).exists());
    assert!(!root.join("sessions/gone-1").exists());
    for paths in [recent, waiting] {
        assert!(Path::new(&paths.signal_path).exists());
        assert!(Path::new(&paths.record_path).exists());
    }
}

#[test]
fn pruning_a_missing_ledger_does_not_create_one() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("bead_changes");
    let outcome = prune_change_ledger(&root).unwrap();
    assert_eq!(outcome, BeadChangeLedgerPruneWire::default());
    assert!(!root.exists());
}

#[test]
fn a_repeated_update_keeps_a_record_alive() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    let paths = track(root, BEAD);
    make_older(&paths.record_path, 31);
    make_older(&paths.signal_path, 31);
    track(root, BEAD);
    let outcome = prune_change_ledger(root).unwrap();
    assert_eq!(outcome, BeadChangeLedgerPruneWire::default());
}

#[test]
fn a_write_prunes_once_a_day() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    let gone = track(root, "gone-1");
    make_older(&gone.signal_path, 31);
    make_older(&gone.record_path, 31);

    track(root, BEAD);
    assert!(Path::new(&gone.record_path).exists());

    make_older(prune_marker_path(root), 2);
    track(root, BEAD);
    assert!(!Path::new(&gone.record_path).exists());
    assert!(!Path::new(&gone.signal_path).exists());
}
