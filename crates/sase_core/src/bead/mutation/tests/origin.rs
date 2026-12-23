use super::super::*;
use super::support::*;
use crate::bead::events::BeadEventOriginWire;
use crate::bead::events::BeadEventRecordWire;
use crate::bead::jsonl::read_event_store;
use crate::bead::wire::StatusWire;
use std::path::Path;

fn events(beads_dir: &Path) -> Vec<BeadEventRecordWire> {
    let (_manifest, streams) = read_event_store(beads_dir).unwrap();
    streams
        .into_iter()
        .flat_map(|stream| stream.events)
        .collect()
}

fn note(beads_dir: &Path, task_id: &str, text: &str) {
    append_issue_note(
        beads_dir,
        task_id,
        text,
        Some("agent-a".to_string()),
        Some("2026-01-03T00:00:00Z".to_string()),
        None,
    )
    .unwrap();
}

#[test]
fn every_event_in_a_mutation_carries_the_callers_origin() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir, task_id) =
            task_plus_one_fixture(StatusWire::Open);
        let before = events(&beads_dir).len();
        with_mutation_origin(Some(BeadEventOriginWire::Bridge), || {
            close_issues_with_note(
                &beads_dir,
                std::slice::from_ref(&task_id),
                None,
                None,
                false,
                Some("Closed upstream.".to_string()),
                Some("agent-a".to_string()),
                Some("2026-01-02T00:00:00Z".to_string()),
                None,
            )
        })
        .unwrap();

        let after = events(&beads_dir);
        assert!(after[..before].iter().all(|event| event.origin.is_none()));
        // The note and the close are separate events from one call.
        assert_eq!(after.len(), before + 2);
        assert!(after[before..]
            .iter()
            .all(|event| event.origin == Some(BeadEventOriginWire::Bridge)));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_mutation_without_an_origin_writes_no_origin_key() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir, task_id) =
            task_plus_one_fixture(StatusWire::Open);
        note(&beads_dir, &task_id, "unstamped");
        // An explicit `None` also hides an enclosing scope.
        with_mutation_origin(Some(BeadEventOriginWire::Host), || {
            with_mutation_origin(None, || {
                note(&beads_dir, &task_id, "still unstamped");
            });
            note(&beads_dir, &task_id, "stamped");
        });
        note(&beads_dir, &task_id, "unstamped again");

        let stamped = persisted_stream_files(&beads_dir)
            .into_values()
            .flat_map(|file| {
                String::from_utf8(file.bytes)
                    .unwrap()
                    .lines()
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .filter(|line| line.contains(r#""origin""#))
            .collect::<Vec<_>>();
        assert_eq!(stamped.len(), 1, "{stamped:?}");
        assert!(stamped[0].contains(r#""entry":"stamped""#));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_panicking_mutation_does_not_leak_its_origin() {
    let (_temp, beads_dir, task_id) = task_plus_one_fixture(StatusWire::Open);
    std::panic::catch_unwind(|| {
        with_mutation_origin(Some(BeadEventOriginWire::Host), || {
            panic!("mutation failed")
        })
    })
    .unwrap_err();

    note(&beads_dir, &task_id, "after the panic");
    assert_eq!(events(&beads_dir).last().unwrap().origin, None);
}

#[test]
fn an_update_records_who_made_it() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir, task_id) =
            task_plus_one_fixture(StatusWire::Open);
        let update = |title: &str, actor: Option<&str>| {
            update_issue(
                &beads_dir,
                &task_id,
                BeadUpdateFieldsWire {
                    title: Some(title.to_string()),
                    actor: actor.map(str::to_string),
                    ..Default::default()
                },
            )
            .unwrap();
            events(&beads_dir).last().unwrap().actor.clone()
        };

        assert_eq!(update("named", Some(" agent-b ")), "agent-b");
        // Callers that stamp no origin keep the historical creator.
        assert_eq!(update("unnamed", None), "creator-agent");
        assert_eq!(update("blank", Some(" ")), "creator-agent");
        with_mutation_origin(Some(BeadEventOriginWire::Human), || {
            assert_eq!(update("by a person", None), "owner@example.com");
        });
        assert_dual_mode_parity_for_current_mode();
    });
}
