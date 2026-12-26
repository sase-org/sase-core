use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};
use tempfile::tempdir;

use super::super::{
    arm_recovery_activation, create_recovery_claim, inspect_recovery_store,
    recovery_dir, RecoveryArmRequestWire, RecoveryClaimCreateRequestWire,
};
use super::*;

const OLD: &str = "gh_o__old";
const NEW: &str = "gh_o__new";
const CUTOFF: &str = "2026-11-28T11:12:24+00:00";
const EVENTS: [(&str, &str); 2] =
    [("demo-1", "demo-1.1:evt-1"), ("demo-2", "rearm:boot-1")];

type Tree = BTreeMap<PathBuf, Vec<u8>>;

fn request() -> RecoveryRekeyRequestWire {
    RecoveryRekeyRequestWire {
        from_project_id: OLD.to_string(),
        to_project_id: NEW.to_string(),
    }
}

/// A store armed at generation 3 under the old key, with one claim per event.
fn old_store() -> (tempfile::TempDir, PathBuf) {
    let temp = tempdir().unwrap();
    let beads_dir = temp.path().join("beads");
    fs::create_dir_all(&beads_dir).unwrap();
    arm_recovery_activation(
        &beads_dir,
        &RecoveryArmRequestWire {
            project_id: OLD.to_string(),
            armed_at: Some(CUTOFF.to_string()),
            generation: Some(3),
        },
    )
    .unwrap();
    for (epic_id, close_token) in EVENTS {
        let key = recovery_claim_key(OLD, epic_id, close_token);
        let created = create_recovery_claim(
            &beads_dir,
            &RecoveryClaimCreateRequestWire {
                project_id: OLD.to_string(),
                epic_id: epic_id.to_string(),
                close_token: close_token.to_string(),
                owner_machine: "athena".to_string(),
                proc_id: format!("epic-recovery-{key}"),
                request_fingerprint: format!("epic-recovery:{key}"),
                activation_generation: Some(3),
                created_at: Some("2026-12-02T05:32:46Z".to_string()),
            },
        )
        .unwrap();
        assert_eq!(created.state, "created");
    }
    (temp, beads_dir)
}

/// Every file under `recovery/`, by relative path.
fn tree(beads_dir: &Path) -> Tree {
    let root = recovery_dir(beads_dir);
    let mut files = Tree::new();
    let mut pending = vec![root.clone()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                let relative = path.strip_prefix(&root).unwrap().to_path_buf();
                files.insert(relative, fs::read(&path).unwrap());
            }
        }
    }
    files
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn edit_json(path: &Path, field: &str, value: Value) {
    let mut record = read_json(path);
    record[field] = value;
    fs::write(path, serde_json::to_vec_pretty(&record).unwrap()).unwrap();
}

fn stored_claim(beads_dir: &Path, project_id: &str, event: usize) -> PathBuf {
    let (epic_id, close_token) = EVENTS[event];
    claim_path(
        beads_dir,
        &recovery_claim_key(project_id, epic_id, close_token),
    )
}

/// The call refuses for `reason` and leaves every byte as it was.
fn assert_refuses(beads_dir: &Path, reason: &str) {
    let before = tree(beads_dir);
    let result = rekey_recovery_project(beads_dir, &request()).unwrap();
    assert_eq!(result.state, "refused");
    assert_eq!(result.claims_moved, 0);
    let diagnostic = result.diagnostic.unwrap();
    assert!(diagnostic.contains(reason), "{diagnostic}");
    assert_eq!(tree(beads_dir), before);
}

#[test]
fn rekey_changes_only_the_project_of_every_record() {
    let (_temp, beads_dir) = old_store();
    let old_activation = read_json(&activation_path(&beads_dir));
    let old_claims: Vec<Value> = (0..EVENTS.len())
        .map(|event| read_json(&stored_claim(&beads_dir, OLD, event)))
        .collect();

    let result = rekey_recovery_project(&beads_dir, &request()).unwrap();
    assert_eq!(result.state, "rekeyed");
    assert_eq!(result.claims_moved, 2);
    assert_eq!(result.diagnostic, None);
    let activation = result.activation.unwrap();
    assert_eq!(activation.project_id, NEW);
    assert_eq!(activation.armed_at, CUTOFF);
    assert_eq!(activation.generation, 3);

    let with_new_key = |mut record: Value| {
        record["project_id"] = json!(NEW);
        record
    };
    assert_eq!(
        read_json(&activation_path(&beads_dir)),
        with_new_key(old_activation)
    );
    for (event, claim) in old_claims.into_iter().enumerate() {
        assert!(!stored_claim(&beads_dir, OLD, event).exists());
        assert_eq!(
            read_json(&stored_claim(&beads_dir, NEW, event)),
            with_new_key(claim)
        );
    }
    assert_eq!(tree(&beads_dir).len(), 3);
    let store = inspect_recovery_store(&beads_dir, NEW).unwrap();
    assert!(store.activation.recovery_enabled);
    assert!(store.claims.iter().all(|claim| claim.state == "present"));
}

#[test]
fn rekey_twice_reports_unchanged_and_writes_nothing() {
    let (_temp, beads_dir) = old_store();
    rekey_recovery_project(&beads_dir, &request()).unwrap();
    let moved = tree(&beads_dir);

    let again = rekey_recovery_project(&beads_dir, &request()).unwrap();
    assert_eq!(again.state, "unchanged");
    assert_eq!(again.claims_moved, 0);
    assert_eq!(again.activation.unwrap().project_id, NEW);
    assert_eq!(tree(&beads_dir), moved);
}

#[test]
fn rekey_without_claims_moves_the_activation() {
    let (_temp, beads_dir) = old_store();
    fs::remove_dir_all(claims_dir(&beads_dir)).unwrap();
    let result = rekey_recovery_project(&beads_dir, &request()).unwrap();
    assert_eq!(result.state, "rekeyed");
    assert_eq!(result.claims_moved, 0);
    assert_eq!(result.activation.unwrap().project_id, NEW);
}

#[test]
fn rekey_finishes_after_an_interruption_at_every_step() {
    let (_done, done_dir) = old_store();
    rekey_recovery_project(&done_dir, &request()).unwrap();
    let finished = tree(&done_dir);

    // Two claim writes, the activation, then two claim deletions.
    let steps = 2 * EVENTS.len() + 1;
    for stop_after in 1..=steps {
        let (_temp, beads_dir) = old_store();
        let mut taken = 0;
        let interrupted = rekey_locked(&beads_dir, &request(), &mut || {
            taken += 1;
            if taken == stop_after {
                Err(BeadError::io("interrupted"))
            } else {
                Ok(())
            }
        });
        assert!(interrupted.is_err(), "step {stop_after}");
        let key = read_json(&activation_path(&beads_dir))["project_id"].clone();
        let expected = if stop_after > EVENTS.len() { NEW } else { OLD };
        assert_eq!(key, json!(expected), "step {stop_after}");

        let resumed = rekey_recovery_project(&beads_dir, &request()).unwrap();
        let expected = if stop_after == steps {
            "unchanged"
        } else {
            "rekeyed"
        };
        assert_eq!(resumed.state, expected, "step {stop_after}");
        assert_eq!(tree(&beads_dir), finished, "step {stop_after}");
    }
}

#[test]
fn rekey_refuses_blank_and_equal_ids() {
    let (_temp, beads_dir) = old_store();
    let before = tree(&beads_dir);
    for (from, to, reason) in [
        (" ", NEW, "from_project_id"),
        (OLD, "", "to_project_id"),
        (OLD, OLD, "must differ"),
    ] {
        let request = RecoveryRekeyRequestWire {
            from_project_id: from.to_string(),
            to_project_id: to.to_string(),
        };
        let result = rekey_recovery_project(&beads_dir, &request).unwrap();
        assert_eq!(result.state, "refused");
        assert!(result.diagnostic.unwrap().contains(reason));
    }
    assert_eq!(tree(&beads_dir), before);
}

#[test]
fn rekey_refuses_a_missing_activation() {
    let (_temp, beads_dir) = old_store();
    fs::remove_file(activation_path(&beads_dir)).unwrap();
    assert_refuses(&beads_dir, "activation is absent");
}

#[test]
fn rekey_refuses_an_invalid_activation() {
    for (field, value, reason) in [
        ("project_id", json!("gh_o__third"), "gh_o__third"),
        ("armed_at", json!("yesterday"), "armed_at"),
        ("generation", json!(0), "generation"),
        ("schema_version", json!(9), "schema_version"),
    ] {
        let (_temp, beads_dir) = old_store();
        edit_json(&activation_path(&beads_dir), field, value);
        assert_refuses(&beads_dir, reason);
    }
}

#[test]
fn rekey_refuses_a_malformed_or_foreign_claim() {
    for (field, value, reason) in [
        ("owner_machine", json!(" "), "owner_machine"),
        ("created_at", json!("yesterday"), "created_at"),
        ("activation_generation", json!(0), "generation"),
    ] {
        let (_temp, beads_dir) = old_store();
        edit_json(&stored_claim(&beads_dir, OLD, 1), field, value);
        assert_refuses(&beads_dir, reason);
    }

    let (_temp, beads_dir) = old_store();
    let old_path = stored_claim(&beads_dir, OLD, 1);
    edit_json(&old_path, "project_id", json!("gh_o__third"));
    fs::rename(old_path, stored_claim(&beads_dir, "gh_o__third", 1)).unwrap();
    assert_refuses(&beads_dir, "gh_o__third");

    let (_temp, beads_dir) = old_store();
    fs::write(claims_dir(&beads_dir).join("junk.json"), "{").unwrap();
    assert_refuses(&beads_dir, "junk.json");
}

#[test]
fn rekey_refuses_a_claim_under_the_wrong_file_name() {
    let (_temp, beads_dir) = old_store();
    fs::rename(
        stored_claim(&beads_dir, OLD, 0),
        claims_dir(&beads_dir).join("0000.json"),
    )
    .unwrap();
    assert_refuses(&beads_dir, "file name does not match");
}

#[test]
fn rekey_refuses_conflicting_claim_copies() {
    // An unrelated reservation already holds the new key's slot.
    let (_temp, beads_dir) = old_store();
    let copy = stored_claim(&beads_dir, NEW, 0);
    fs::copy(stored_claim(&beads_dir, OLD, 0), &copy).unwrap();
    edit_json(&copy, "project_id", json!(NEW));
    edit_json(&copy, "proc_id", json!("another-proc"));
    assert_refuses(&beads_dir, "different content");

    // A new-key claim that no old-key claim explains.
    fs::remove_file(stored_claim(&beads_dir, OLD, 0)).unwrap();
    assert_refuses(&beads_dir, "without a claim under");
}

#[test]
fn rekey_refuses_a_leftover_claim_without_its_copy() {
    let (_temp, beads_dir) = old_store();
    edit_json(&activation_path(&beads_dir), "project_id", json!(NEW));
    assert_refuses(&beads_dir, "has no copy under");
}
