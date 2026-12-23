use std::fs;
use std::path::Path;

use tempfile::tempdir;

use super::super::paths::decode_component;
use super::*;

fn seed(root: &Path) -> BeadSessionRecordWire {
    let seed = BeadSessionRecordUpdateWire {
        baseline_event_ids: Some(ids(&["e1"])),
        ..update(1)
    };
    update_session_record(root, &seed).unwrap().record
}

#[test]
fn signal_and_record_round_trip_and_repeats_change_nothing() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("bead_changes");
    assert_eq!(read_change_signal(&root, BEAD).unwrap(), None);
    assert_eq!(read_session_record(&root, SESSION, BEAD).unwrap(), None);

    let events = [event("e2", &at(2)), event("e1", &at(1))];
    let published = publish_change_signal(&root, BEAD, &events).unwrap();
    assert!(published.changed);
    assert_eq!(event_ids(&published.signal), ["e1", "e2"]);
    let record = seed(&root);

    let paths = change_ledger_paths(&root, SESSION, BEAD).unwrap();
    let signal_bytes = fs::read(&paths.signal_path).unwrap();
    let record_bytes = fs::read(&paths.record_path).unwrap();
    for event in &events {
        let again =
            publish_change_signal(&root, BEAD, std::slice::from_ref(event))
                .unwrap();
        assert!(!again.changed);
    }
    assert_eq!(seed(&root), record);
    assert_eq!(fs::read(&paths.signal_path).unwrap(), signal_bytes);
    assert_eq!(fs::read(&paths.record_path).unwrap(), record_bytes);

    assert_eq!(
        read_change_signal(&root, BEAD).unwrap(),
        Some(published.signal)
    );
    assert_eq!(
        read_session_record(&root, SESSION, BEAD).unwrap(),
        Some(record)
    );
}

#[test]
fn updates_with_nothing_to_say_create_no_files() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    assert!(!publish_change_signal(root, BEAD, &[]).unwrap().changed);
    assert!(!update_session_record(root, &update(1)).unwrap().changed);
    let paths = change_ledger_paths(root, SESSION, BEAD).unwrap();
    assert!(!Path::new(&paths.signal_path).exists());
    assert!(!Path::new(&paths.record_path).exists());
}

#[test]
fn damaged_files_count_as_missing_and_are_replaced() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    publish_change_signal(root, BEAD, &[event("e1", &at(1))]).unwrap();
    seed(root);
    let paths = change_ledger_paths(root, SESSION, BEAD).unwrap();
    let signal = fs::read_to_string(&paths.signal_path).unwrap();
    let record = fs::read_to_string(&paths.record_path).unwrap();

    let damage = |text: &str| {
        [
            String::new(),
            text[..text.len() / 2].to_string(),
            "[]".to_string(),
            text.replace("\"schema_version\":1", "\"schema_version\":99"),
            text.replace(BEAD, "other-1"),
        ]
    };
    for bad in damage(&signal) {
        assert_ne!(bad, signal);
        fs::write(&paths.signal_path, bad).unwrap();
        assert_eq!(read_change_signal(root, BEAD).unwrap(), None);
        let published =
            publish_change_signal(root, BEAD, &[event("e2", &at(2))]).unwrap();
        assert!(published.changed);
        assert_eq!(event_ids(&published.signal), ["e2"]);
    }
    for bad in damage(&record) {
        assert_ne!(bad, record);
        fs::write(&paths.record_path, bad).unwrap();
        assert_eq!(read_session_record(root, SESSION, BEAD).unwrap(), None);
        assert!(list_session_records(root, BEAD).unwrap().is_empty());
        seed(root);
        assert_eq!(fs::read_to_string(&paths.record_path).unwrap(), record);
    }
}

#[test]
fn an_unusable_root_is_an_error_not_a_missing_file() {
    let temp = tempdir().unwrap();
    let root = temp.path().join("not-a-directory");
    fs::write(&root, "").unwrap();
    assert!(publish_change_signal(&root, BEAD, &[]).is_err());
    assert!(update_session_record(&root, &update(1)).is_err());
    assert!(read_change_signal(&root, BEAD).is_err());
}

#[test]
fn text_in_a_richer_event_never_reaches_the_disk() {
    let temp = tempdir().unwrap();
    let mut value = serde_json::to_value(event("e1", &at(1))).unwrap();
    value["text"] = "SECRET".into();
    let event: BeadChangeSignalEventWire =
        serde_json::from_value(value).unwrap();
    publish_change_signal(temp.path(), BEAD, &[event]).unwrap();
    let paths = change_ledger_paths(temp.path(), SESSION, BEAD).unwrap();
    let written = fs::read_to_string(paths.signal_path).unwrap();
    assert!(!written.contains("SECRET"));

    // A misspelled update key is refused rather than ignored.
    let mut value = serde_json::to_value(update(1)).unwrap();
    value["seen_event_ids"] = serde_json::json!(["e1"]);
    assert!(
        serde_json::from_value::<BeadSessionRecordUpdateWire>(value).is_err()
    );
}

#[test]
fn ids_become_safe_distinct_file_names() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    let mut seen = std::collections::BTreeSet::new();
    for session in ["user.host.a", "User.host.a", "user/host/a", "user%2Fé"] {
        let paths = change_ledger_paths(root, session, BEAD).unwrap();
        let path = Path::new(&paths.record_path);
        assert_eq!(path.parent().unwrap(), root.join("sessions").join(BEAD));
        let stem = path.file_stem().unwrap().to_str().unwrap();
        assert_eq!(decode_component(stem).as_deref(), Some(session));
        assert!(seen.insert(stem.to_lowercase()));
    }
    let long = "x".repeat(300);
    for bad in ["", "..", ".hidden", "two words", "line\nbreak", &long] {
        assert!(change_ledger_paths(root, bad, BEAD).is_err(), "{bad:?}");
        assert!(change_ledger_paths(root, SESSION, bad).is_err(), "{bad:?}");
    }
}

#[test]
fn listings_find_each_beads_sessions() {
    let temp = tempdir().unwrap();
    let root = temp.path();
    assert!(tracked_bead_ids(root).unwrap().is_empty());
    assert!(list_session_records(root, BEAD).unwrap().is_empty());

    for (session, bead) in [
        ("b/2", BEAD),
        ("a", BEAD),
        ("a", "Other-1"),
        ("c", "demo-9"),
    ] {
        let seed = BeadSessionRecordUpdateWire {
            session_id: session.to_string(),
            bead_id: bead.to_string(),
            baseline_event_ids: Some(Vec::new()),
            ..update(1)
        };
        update_session_record(root, &seed).unwrap();
    }
    // A signal alone does not mean a session is following the bead.
    publish_change_signal(root, "quiet-1", &[event("e1", &at(1))]).unwrap();
    fs::create_dir_all(root.join("sessions/empty-1")).unwrap();

    assert_eq!(tracked_bead_ids(root).unwrap(), ["Other-1", BEAD, "demo-9"]);
    let sessions: Vec<_> = list_session_records(root, BEAD)
        .unwrap()
        .into_iter()
        .map(|record| record.session_id)
        .collect();
    assert_eq!(sessions, ["a", "b/2"]);
}
