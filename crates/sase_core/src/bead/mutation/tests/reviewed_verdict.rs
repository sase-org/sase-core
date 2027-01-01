//! Storing the verdict on a run that a person reviewed, on both backings.

use super::super::*;
use super::support::*;
use crate::bead::events::{
    BeadEventOperationWire as Op, BeadEventOriginWire as Origin,
};
use crate::bead::jsonl::read_event_store;
use crate::bead::read::show_issue;
use crate::bead::reviewed_verdict::{
    BeadStoreReviewedVerdictRequestWire as Request, REVIEWED_VERDICT_FIELDS,
    RUN_ITEM, RUN_MISSED_ITEMS, RUN_VERDICT, RUN_VERDICT_CLOSED_AT,
};
use crate::bead::standing::BeadRunVerdictWire as Verdict;
use crate::bead::wire::{BeadError, IssueTypeWire, IssueWire, PhaseSizeWire};
use crate::bead::works_on::BeadWorksOnWire;
use std::collections::BTreeMap;
use std::path::Path;

const FIRST_CLOSE: &str = "2026-01-02T00:00:00Z";
const SECOND_CLOSE: &str = "2026-01-04T00:00:00Z";

fn create(dir: &Path, request: BeadCreateRequestWire) -> IssueWire {
    create_issue(
        dir,
        BeadCreateRequestWire {
            title: "Files fit".into(),
            issue_type: IssueTypeWire::Task,
            size: Some(PhaseSizeWire::Small),
            now: Some("2026-01-01T00:00:00Z".into()),
            ..request
        },
    )
    .unwrap()
    .issue
    .unwrap()
}

/// A standing task and the plugin's bead that works on it.
fn reviewed(dir: &Path) -> (String, String) {
    let task = create(
        dir,
        BeadCreateRequestWire {
            task_type: Some("standing".into()),
            external_ref: "standing:files".into(),
            ..Default::default()
        },
    );
    let bead = create(
        dir,
        BeadCreateRequestWire {
            task_type: Some("bridge".into()),
            task_type_fields: [("text".to_string(), "Split it".to_string())]
                .into(),
            works_on: Some(BeadWorksOnWire {
                bead_id: task.id.clone(),
                close: "never".into(),
            }),
            ..Default::default()
        },
    );
    (task.id, bead.id)
}

fn close(dir: &Path, id: &str, at: &str) {
    with_mutation_origin(Some(Origin::Bridge), || {
        close_issues(
            dir,
            &[id.to_string()],
            Some("reviewed".into()),
            Some(crate::bead::wire::BeadResolutionWire::Canceled),
            false,
            Some(at.into()),
        )
    })
    .unwrap();
}

fn request(verdict: Verdict, closed_at: &str) -> Request {
    let missed = verdict == Verdict::Missed;
    Request {
        verdict,
        items: vec!["one.rs".into(), "two.rs".into()],
        missed_items: missed.then(|| "two.rs".into()).into_iter().collect(),
        closed_at: closed_at.into(),
        recorded_by: Some("scheduler".into()),
        now: Some("2026-01-05T00:00:00Z".into()),
    }
}

fn store(
    dir: &Path,
    id: &str,
    request: Request,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    with_mutation_origin(Some(Origin::Host), || {
        store_reviewed_verdict(dir, id, request)
    })
}

/// The bead as a replay of the events gives it.
fn replayed(dir: &Path, id: &str) -> IssueWire {
    let issue = reduces_to_store(dir)
        .into_iter()
        .find(|issue| issue.id == id)
        .unwrap();
    assert_eq!(issue, show_issue(dir, id).unwrap());
    issue
}

fn set_fields(
    dir: &Path,
    id: &str,
    fields: BTreeMap<String, String>,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    update_issue(
        dir,
        id,
        BeadUpdateFieldsWire {
            task_type_fields: Some(fields),
            ..Default::default()
        },
    )
}

#[test]
fn a_verdict_goes_into_the_type_fields_of_the_closed_bead() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let (_, id) = reviewed(&dir);
        close(&dir, &id, FIRST_CLOSE);
        let before = replayed(&dir, &id);
        assert!(before.reviewed_verdict().is_none());

        let ask = || request(Verdict::Missed, FIRST_CLOSE);
        let outcome = store(&dir, &id, ask()).unwrap();
        assert!(outcome.changed);
        let after = replayed(&dir, &id);
        assert_eq!(outcome.issue.unwrap(), after);
        assert_eq!(
            after.task_type_fields,
            [
                ("text", "Split it"),
                (RUN_VERDICT, "missed"),
                (RUN_ITEM, "one.rs\ntwo.rs"),
                (RUN_MISSED_ITEMS, "two.rs"),
                (RUN_VERDICT_CLOSED_AT, FIRST_CLOSE),
            ]
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .into()
        );
        let verdict = after.reviewed_verdict().unwrap();
        assert_eq!(verdict.verdict, Verdict::Missed);
        assert_eq!(verdict.items, ["one.rs", "two.rs"]);
        assert_eq!(verdict.missed_items, ["two.rs"]);
        // Only the fields and the time of the update differ.
        assert_eq!(
            IssueWire {
                task_type_fields: before.task_type_fields.clone(),
                updated_at: before.updated_at.clone(),
                ..after
            },
            before
        );

        // An older reader refuses an event kind that it doesn't know.
        let events = read_event_store(&dir).unwrap();
        let last = events
            .1
            .iter()
            .flat_map(|stream| &stream.events)
            .rfind(|event| event.issue_id == id)
            .unwrap();
        assert_eq!(last.operation, Op::IssueUpdated);
        assert_eq!(last.actor, "scheduler");

        // The same again writes nothing, and another verdict is refused.
        assert!(!store(&dir, &id, ask()).unwrap().changed);
        let error =
            store(&dir, &id, request(Verdict::Fixed, FIRST_CLOSE)).unwrap_err();
        assert!(error.message.contains("different verdict"));
        assert_eq!(read_event_store(&dir).unwrap(), events);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_verdict_counts_only_for_the_close_it_judged() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let (_, id) = reviewed(&dir);
        close(&dir, &id, FIRST_CLOSE);
        store(&dir, &id, request(Verdict::Missed, FIRST_CLOSE)).unwrap();

        with_mutation_origin(Some(Origin::Bridge), || {
            open_issue(&dir, &id, Some("2026-01-03T00:00:00Z".into()))
        })
        .unwrap();
        assert!(replayed(&dir, &id).reviewed_verdict().is_none());
        let open = store(&dir, &id, request(Verdict::Missed, FIRST_CLOSE))
            .unwrap_err();
        assert!(open.message.contains("not closed"), "{}", open.message);

        close(&dir, &id, SECOND_CLOSE);
        let closed = replayed(&dir, &id);
        assert_eq!(closed.task_type_fields[RUN_VERDICT], "missed");
        assert!(closed.reviewed_verdict().is_none());
        let stale = store(&dir, &id, request(Verdict::Missed, FIRST_CLOSE))
            .unwrap_err();
        assert!(stale.message.contains(SECOND_CLOSE), "{}", stale.message);

        store(&dir, &id, request(Verdict::Fixed, SECOND_CLOSE)).unwrap();
        let fixed = replayed(&dir, &id);
        assert_eq!(fixed.reviewed_verdict().unwrap().verdict, Verdict::Fixed);
        assert!(!fixed.task_type_fields.contains_key(RUN_MISSED_ITEMS));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn ordinary_changes_keep_the_verdict_fields() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let (_, id) = reviewed(&dir);
        close(&dir, &id, FIRST_CLOSE);
        store(&dir, &id, request(Verdict::Missed, FIRST_CLOSE)).unwrap();
        let stored = replayed(&dir, &id).task_type_fields;

        for origin in [None, Some(Origin::Host), Some(Origin::Bridge)] {
            with_mutation_origin(origin, || {
                for key in REVIEWED_VERDICT_FIELDS {
                    let mut changed = stored.clone();
                    changed.insert(key.into(), "fixed".into());
                    let mut removed = stored.clone();
                    removed.remove(key);
                    for fields in [changed, removed] {
                        let error = set_fields(&dir, &id, fields).unwrap_err();
                        assert!(error.message.contains("only the host"));
                    }
                }
            });
        }
        // sase-bob sends the whole map back with a new text.
        let mut text = stored.clone();
        text.insert("text".into(), "Split it in two".into());
        with_mutation_origin(Some(Origin::Bridge), || {
            set_fields(&dir, &id, text.clone())
        })
        .unwrap();
        let after = replayed(&dir, &id);
        assert_eq!(after.task_type_fields, text);
        assert_eq!(after.reviewed_verdict().unwrap().verdict, Verdict::Missed);

        let born_judged = create_issue(
            &dir,
            BeadCreateRequestWire {
                title: "Copied".into(),
                issue_type: IssueTypeWire::Task,
                size: Some(PhaseSizeWire::Small),
                task_type: Some("bridge".into()),
                task_type_fields: stored,
                ..Default::default()
            },
        );
        assert!(born_judged.unwrap_err().message.contains("a new bead"));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_verdict_is_refused_from_others_on_other_beads_and_for_odd_items() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let (task, id) = reviewed(&dir);
        let other = create(
            &dir,
            BeadCreateRequestWire {
                task_type: Some("bridge".into()),
                ..Default::default()
            },
        )
        .id;
        close(&dir, &id, FIRST_CLOSE);
        close(&dir, &other, FIRST_CLOSE);
        let run = with_mutation_origin(Some(Origin::Host), || {
            start_standing_run(
                &dir,
                serde_json::from_value(serde_json::json!({
                    "standing_id": task, "title": "Run", "size": "small",
                    "external_ref": "job-run:routine/files/1",
                    "creation_reason": "Files over 700 lines",
                }))
                .unwrap(),
            )
        })
        .unwrap()
        .issue
        .unwrap()
        .id;
        close(&dir, &run, FIRST_CLOSE);
        let before = read_event_store(&dir).unwrap();

        for origin in [
            None,
            Some(Origin::Human),
            Some(Origin::Bridge),
            Some(Origin::Agent),
        ] {
            let error = with_mutation_origin(origin, || {
                store_reviewed_verdict(
                    &dir,
                    &id,
                    request(Verdict::Fixed, FIRST_CLOSE),
                )
            })
            .unwrap_err();
            assert!(error.message.contains("only the host"));
        }
        for bead in [&task, &other, &run] {
            let error = store(&dir, bead, request(Verdict::Fixed, FIRST_CLOSE))
                .unwrap_err();
            assert!(error.message.contains("not a reviewed run"));
        }
        let fixed = || request(Verdict::Fixed, FIRST_CLOSE);
        let missed = || request(Verdict::Missed, FIRST_CLOSE);
        let list = |items: &[&str]| -> Vec<String> {
            items.iter().map(|item| item.to_string()).collect()
        };
        for bad in [
            Request {
                items: list(&[]),
                ..fixed()
            },
            Request {
                items: list(&[" "]),
                ..fixed()
            },
            Request {
                items: list(&["a\nb"]),
                ..fixed()
            },
            Request {
                items: list(&["a", "a"]),
                ..fixed()
            },
            Request {
                missed_items: list(&["two.rs"]),
                ..fixed()
            },
            Request {
                missed_items: list(&[]),
                ..missed()
            },
            Request {
                missed_items: list(&["three.rs"]),
                ..missed()
            },
        ] {
            assert!(store(&dir, &id, bad.clone()).is_err(), "{bad:?}");
        }
        assert_eq!(read_event_store(&dir).unwrap(), before);
        assert_dual_mode_parity_for_current_mode();
    });
}
