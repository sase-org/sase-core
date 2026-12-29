use super::super::*;
use super::support::*;
use crate::bead::events::{
    merge_bead_event_streams_with_relocation, BeadEventOriginWire as Origin,
};
use crate::bead::jsonl::{
    export_issues_to_jsonl, read_event_store, write_event_store,
};
use crate::bead::read::{ready_issues, show_issue};
use crate::bead::standing::{
    bead_runs, BeadRunVerdictWire as Verdict, BeadSettleRunRequestWire,
    BeadStartRunRequestWire, MISSED_ITEMS, PAUSED_REASON, RESUMED_AT, VERDICT,
};
use crate::bead::wire::{
    BeadResolutionWire as Resolution, BeadReturnOutcomeWire as Return,
    IssueTypeWire, IssueWire, PhaseSizeWire, StatusWire,
};
use crate::bead::works_on::BeadWorksOnWire;
use std::path::Path;
use std::sync::Barrier;

fn task(kind: &str) -> BeadCreateRequestWire {
    BeadCreateRequestWire {
        issue_type: IssueTypeWire::Task,
        title: "Files fit".into(),
        task_type: Some(kind.into()),
        size: Some(PhaseSizeWire::Small),
        now: Some("2026-01-01T00:00:00Z".into()),
        ..Default::default()
    }
}

fn standing(dir: &Path) -> IssueWire {
    create_issue(
        dir,
        BeadCreateRequestWire {
            external_ref: "standing:files".into(),
            ..task("standing")
        },
    )
    .unwrap()
    .issue
    .unwrap()
}

fn start(id: &str, n: usize) -> BeadStartRunRequestWire {
    BeadStartRunRequestWire {
        standing_id: id.into(),
        title: "Split files".into(),
        size: PhaseSizeWire::Small,
        external_ref: format!("job-run:routine/files/{n}"),
        item: "one.rs\ntwo.rs".into(),
        evidence: "850 lines".into(),
        ready: false,
        request_id: None,
        created_by: Some("worker".into()),
        creation_reason: Some("Files over 700 lines".into()),
        now: Some(format!("2026-01-02T00:{n:02}:00Z")),
    }
}

fn settle(verdict: Verdict) -> BeadSettleRunRequestWire {
    BeadSettleRunRequestWire {
        verdict,
        summary: "Checked files".into(),
        verify: "Run the size check".into(),
        evidence: vec!["abcdef0".into()],
        no_evidence: None,
        missed_items: Vec::new(),
        recorded_by: Some("scheduler".into()),
        pause_reason: None,
        now: Some("2026-01-03T00:00:00Z".into()),
    }
}

fn replay(dir: &Path, id: &str) -> IssueWire {
    let issue = reduces_to_store(dir)
        .into_iter()
        .find(|i| i.id == id)
        .unwrap();
    assert_eq!(issue, show_issue(dir, id).unwrap());
    issue
}

#[test]
fn standing_lifecycle_checks_origin_including_generic_mutations() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let id = standing(&dir).id;
        let close = || {
            close_issues(
                &dir,
                std::slice::from_ref(&id),
                None,
                None,
                false,
                None,
            )
        };
        let update = |status: &str| {
            update_issue(
                &dir,
                &id,
                BeadUpdateFieldsWire {
                    status: Some(status.into()),
                    ..Default::default()
                },
            )
        };
        for origin in [None, Some(Origin::Host), Some(Origin::Agent)] {
            with_mutation_origin(origin, || {
                assert!(close().is_err());
                assert!(update("closed").is_err());
                assert!(resume_standing_task(&dir, &id, None).is_err());
                if origin != Some(Origin::Host) {
                    assert!(
                        pause_standing_task(&dir, &id, "stop", None).is_err()
                    );
                }
            });
        }
        for status in ["ready", "claimed", "in_progress", "snoozed"] {
            assert!(with_mutation_origin(Some(Origin::Human), || update(
                status
            ))
            .is_err());
        }
        assert!(claim_for_agent_launch(
            &dir,
            &id,
            "agent",
            None,
            &Default::default()
        )
        .is_err());
        assert!(claim_for_agent_wait(&dir, &id, "agent", None).is_err());
        assert!(snooze_task(
            &dir,
            &id,
            "2036-03-01T00:00:00Z",
            None,
            "",
            "owner",
            None
        )
        .is_err());
        assert_eq!(replay(&dir, &id).status, StatusWire::Open);
        with_mutation_origin(Some(Origin::Host), || {
            pause_standing_task(&dir, &id, "misses", None)
        })
        .unwrap();
        assert!(update_issue(
            &dir,
            &id,
            BeadUpdateFieldsWire {
                task_type_fields: Some(Default::default()),
                ..Default::default()
            }
        )
        .is_err());
        assert!(replay(&dir, &id).is_standing_paused());
        for origin in [Origin::Human, Origin::Bridge] {
            with_mutation_origin(Some(origin), || {
                let resumed = resume_standing_task(&dir, &id, None)
                    .unwrap()
                    .issue
                    .unwrap();
                assert!(!resumed.is_standing_paused());
                assert!(resumed.task_type_fields.contains_key(RESUMED_AT));
                close().unwrap();
                for denied in [None, Some(Origin::Host), Some(Origin::Agent)] {
                    with_mutation_origin(denied, || {
                        assert!(open_issue(&dir, &id, None).is_err());
                        assert!(update("open").is_err());
                    });
                }
                assert_eq!(replay(&dir, &id).status, StatusWire::Closed);
                assert!(start_standing_run(&dir, start(&id, 1))
                    .unwrap_err()
                    .message
                    .contains("closed"));
                open_issue(&dir, &id, None).unwrap();
                pause_standing_task(&dir, &id, "human pause", None).unwrap();
            });
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_plus_one_never_promotes_or_reopens_on_replay() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let id = standing(&dir).id;
        for (reporter, status) in
            [("first", StatusWire::Open), ("second", StatusWire::Closed)]
        {
            if status == StatusWire::Closed {
                with_mutation_origin(Some(Origin::Human), || {
                    close_issues(
                        &dir,
                        std::slice::from_ref(&id),
                        None,
                        None,
                        false,
                        None,
                    )
                })
                .unwrap();
            }
            let plus = || {
                add_task_plus_one(
                    &dir,
                    &id,
                    reporter,
                    "reproduced",
                    &[],
                    None,
                    None,
                    None,
                )
                .unwrap()
            };
            let issue = plus().issue.unwrap();
            assert_eq!(issue.status, status);
            assert_eq!(issue, replay(&dir, &id));
            assert!(!plus().changed);
            assert!(ready_issues(&dir).unwrap().is_empty());
        }
        assert_eq!(replay(&dir, &id).plus_one_count(), 2);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_all_verdicts_release_and_repeat_without_a_second_write() {
    run_dual_mode_test(|mode| {
        for (verdict, result, resolution) in [
            (Verdict::Fixed, Return::Done, Resolution::Done),
            (Verdict::Missed, Return::Partial, Resolution::Done),
            (Verdict::Interrupted, Return::Declined, Resolution::Canceled),
            (Verdict::AlreadyTrue, Return::Declined, Resolution::Canceled),
        ] {
            let (_temp, dir) = mode_store(mode);
            let id = standing(&dir).id;
            let request = start(&id, 1);
            let run = start_standing_run(&dir, request.clone())
                .unwrap()
                .issue
                .unwrap();
            assert_eq!(run.works_on_id(), Some(id.as_str()));
            assert_eq!(run.works_on.as_ref().unwrap().close, "never");
            assert!(run.assignee.is_empty());
            assert_eq!(run.task_type_fields["item"], "one.rs\ntwo.rs");
            assert!(replay(&dir, &id).dependencies.is_empty());
            assert!(
                !start_standing_run(&dir, request.clone()).unwrap().changed
            );
            let hold = || {
                hold_standing_run(
                    &dir,
                    &request.external_ref,
                    Some("2026-01-02T01:00:00Z".into()),
                )
                .unwrap()
            };
            assert!(hold().changed);
            assert!(!hold().changed);
            let held = replay(&dir, &id);
            assert_eq!(held.dependencies.len(), 1);
            assert_eq!(held.dependencies[0].depends_on_id, run.id);
            let mut finish = settle(verdict);
            if verdict == Verdict::Missed {
                finish.pause_reason = Some("three misses".into());
            }
            let apply = || settle_standing_run(&dir, &run.id, finish.clone());
            with_mutation_origin(Some(Origin::Agent), || {
                assert!(apply().is_err());
                assert!(close_issues(
                    &dir,
                    std::slice::from_ref(&run.id),
                    None,
                    Some(Resolution::Canceled),
                    false,
                    None
                )
                .is_err());
            });
            let bad = BeadSettleRunRequestWire {
                evidence: vec!["invalid".into()],
                ..finish.clone()
            };
            assert!(settle_standing_run(&dir, &run.id, bad).is_err());
            assert_eq!(replay(&dir, &run.id), run);
            assert_eq!(replay(&dir, &id), held);
            let outcome =
                with_mutation_origin(Some(Origin::Host), apply).unwrap();
            assert_eq!(outcome.closed_ids, vec![run.id.clone()]);
            let closed = replay(&dir, &run.id);
            assert_eq!(outcome.issue.unwrap(), closed);
            assert_eq!(closed.status, StatusWire::Closed);
            assert_eq!(closed.resolution, Some(resolution.clone()));
            assert_eq!(
                closed.close_reason.is_some(),
                resolution == Resolution::Canceled
            );
            assert_eq!(closed.return_record.unwrap().outcome, result);
            assert_eq!(closed.task_type_fields[VERDICT], verdict.as_str());
            let task = replay(&dir, &id);
            assert_eq!(task.status, StatusWire::Open);
            assert!(task.dependencies.is_empty());
            assert_eq!(task.is_standing_paused(), verdict == Verdict::Missed);
            if task.is_standing_paused() {
                assert_eq!(
                    task.task_type_fields[PAUSED_REASON],
                    "three misses"
                );
                with_mutation_origin(Some(Origin::Human), || {
                    resume_standing_task(&dir, &id, None)
                })
                .unwrap();
            }
            let before = read_event_store(&dir).unwrap();
            assert!(
                !with_mutation_origin(Some(Origin::Host), apply)
                    .unwrap()
                    .changed
            );
            assert_eq!(read_event_store(&dir).unwrap(), before);
            assert!(!start_standing_run(&dir, request).unwrap().changed);
            assert!(hold_standing_run(&dir, &run.external_ref, None).is_err());
            assert_dual_mode_parity_for_current_mode();
        }
    });
}

#[test]
fn standing_settle_keeps_which_items_a_partial_fix_missed() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let id = standing(&dir).id;
        for (n, missed, recorded) in [
            (1, vec!["two.rs"], Some("two.rs")),
            (2, vec!["one.rs", "two.rs"], None),
            (3, vec![], None),
        ] {
            let run = start_standing_run(&dir, start(&id, n))
                .unwrap()
                .issue
                .unwrap();
            let finish = |verdict, missed: &[&str]| {
                let request = BeadSettleRunRequestWire {
                    missed_items: missed.iter().map(|s| (*s).into()).collect(),
                    ..settle(verdict)
                };
                settle_standing_run(&dir, &run.id, request)
            };
            assert!(finish(Verdict::Missed, &["three.rs"]).is_err());
            assert!(finish(Verdict::Fixed, &["two.rs"]).is_err());
            assert_eq!(replay(&dir, &run.id), run);
            finish(Verdict::Missed, &missed).unwrap();
            let closed = replay(&dir, &run.id);
            assert_eq!(
                closed
                    .task_type_fields
                    .get(MISSED_ITEMS)
                    .map(String::as_str),
                recorded
            );
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_requests_wait_and_promote_only_after_rechecking() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let id = standing(&dir).id;
        let run = start_standing_run(&dir, start(&id, 1))
            .unwrap()
            .issue
            .unwrap();
        let mut request = start(&id, 2);
        request.ready = true;
        let pending = with_mutation_origin(Some(Origin::Agent), || {
            assert!(start_standing_run(&dir, start(&id, 3)).is_err());
            let pending = start_standing_run(&dir, request.clone())
                .unwrap()
                .issue
                .unwrap();
            let mut duplicate = start(&id, 3);
            duplicate.ready = true;
            assert!(start_standing_run(&dir, duplicate)
                .unwrap_err()
                .message
                .contains(&pending.id));
            pending
        });
        assert_eq!(pending.status, StatusWire::Ready);
        assert_eq!(ready_issues(&dir).unwrap(), vec![pending.clone()]);
        request.ready = false;
        assert!(start_standing_run(&dir, request.clone())
            .unwrap_err()
            .message
            .contains(&run.id));
        assert!(open_issue(&dir, &pending.id, None).is_err());
        assert!(claim_for_agent_launch(
            &dir,
            &pending.id,
            "worker",
            None,
            &Default::default()
        )
        .is_err());
        with_mutation_origin(Some(Origin::Human), || {
            pause_standing_task(&dir, &id, "hold", None)
        })
        .unwrap();
        for attempt in [start(&id, 1), request.clone(), start(&id, 3)] {
            assert!(start_standing_run(&dir, attempt)
                .unwrap_err()
                .message
                .contains(&format!("sase standing resume {id}")));
        }
        settle_standing_run(&dir, &run.id, settle(Verdict::Fixed)).unwrap();
        assert_eq!(replay(&dir, &id).task_type_fields[PAUSED_REASON], "hold");
        with_mutation_origin(Some(Origin::Bridge), || {
            resume_standing_task(&dir, &id, None)
        })
        .unwrap();
        request.request_id = Some(pending.id.clone());
        request.external_ref = "job-run:routine/files/approved".into();
        request.now = None;
        let approved = start_standing_run(&dir, request.clone())
            .unwrap()
            .issue
            .unwrap();
        assert_eq!(approved.id, pending.id);
        assert_eq!(approved.status, StatusWire::Open);
        assert_eq!(approved, replay(&dir, &pending.id));
        assert!(!start_standing_run(&dir, request).unwrap().changed);
        assert!(ready_issues(&dir).unwrap().is_empty());
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_concurrent_starts_have_one_winner_without_a_dependency() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let id = standing(&dir).id;
        let barrier = Barrier::new(2);
        let results = std::thread::scope(|s| {
            let launch = |n| {
                barrier.wait();
                start_standing_run(&dir, start(&id, n))
            };
            let one = s.spawn(move || launch(1));
            let two = launch(2);
            [one.join().unwrap(), two]
        });
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        let winner = bead_runs(&dir, &id, 1).unwrap();
        assert_eq!(winner.total, 1);
        let error = results.iter().find_map(|r| r.as_ref().err()).unwrap();
        assert!(error.message.contains(&winner.runs[0].id));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_works_on_checks_apply_to_bridge_runs_and_history_survives_cancel() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let id = standing(&dir).id;
        let bridge = |close: &str| {
            create_issue(
                &dir,
                BeadCreateRequestWire {
                    works_on: Some(BeadWorksOnWire {
                        bead_id: id.clone(),
                        close: close.into(),
                    }),
                    now: Some("2026-01-01T01:00:00Z".into()),
                    ..task("bridge")
                },
            )
        };
        assert!(bridge("when_done").unwrap_err().message.contains("never"));
        let run = bridge("never").unwrap().issue.unwrap();
        assert!(start_standing_run(&dir, start(&id, 1))
            .unwrap_err()
            .message
            .contains(&run.id));
        assert!(bridge("never").unwrap_err().message.contains(&run.id));
        add_dependency(&dir, &id, &run.id, None).unwrap();
        with_mutation_origin(Some(Origin::Human), || {
            close_issues(
                &dir,
                &[run.id],
                None,
                Some(Resolution::Canceled),
                false,
                None,
            )
        })
        .unwrap();
        assert!(replay(&dir, &id).dependencies.is_empty());
        let mut last = String::new();
        for n in 1..=3 {
            let run = start_standing_run(&dir, start(&id, n))
                .unwrap()
                .issue
                .unwrap();
            settle_standing_run(&dir, &run.id, settle(Verdict::Fixed)).unwrap();
            last = run.id;
        }
        let page = bead_runs(&dir, id.split_once('-').unwrap().1, 2).unwrap();
        assert_eq!(page.total, 4);
        assert_eq!(page.runs.len(), 2);
        assert_eq!(page.runs[0].id, last);
        assert!(page.runs[0].created_at > page.runs[1].created_at);
        let count = bead_runs(&dir, &id, 0).unwrap();
        assert_eq!(count.total, 4);
        assert!(count.runs.is_empty());
        if mode == StoreMode::Cached {
            let indexed =
                crate::bead::read_model::queries::cached_runs(&dir, &id, 2)
                    .unwrap()
                    .unwrap()
                    .unwrap();
            assert_eq!(indexed, page);
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_hold_follows_a_run_renumbered_by_publication() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let (_other_temp, other) = mode_store(mode);
        let (_merged_temp, merged) = mode_store(mode);
        let id = standing(&dir).id;
        standing(&other);
        let ours = start_standing_run(&dir, start(&id, 1))
            .unwrap()
            .issue
            .unwrap();
        let theirs = create_issue(&other, task("bug")).unwrap().issue.unwrap();
        assert_eq!(ours.id, theirs.id);
        let mut streams = read_event_store(&dir).unwrap().1;
        let index = streams
            .iter()
            .position(|s| s.root_issue_id == ours.id)
            .unwrap();
        let theirs = read_event_store(&other)
            .unwrap()
            .1
            .into_iter()
            .find(|s| s.root_issue_id == ours.id)
            .unwrap();
        let mut empty = theirs.clone();
        empty.events.clear();
        let publication = merge_bead_event_streams_with_relocation(
            &empty,
            &streams[index],
            &theirs,
            Some("sase-zz"),
        )
        .unwrap();
        streams[index] = publication.merged;
        streams.push(publication.relocated.unwrap());
        write_event_store(&merged, &streams).unwrap();
        let hold =
            || hold_standing_run(&merged, &ours.external_ref, None).unwrap();
        assert_eq!(hold().issue.unwrap().id, "sase-zz");
        assert!(!hold().changed);
        assert_eq!(
            replay(&merged, &id).dependencies[0].depends_on_id,
            "sase-zz"
        );
        assert_eq!(bead_runs(&merged, &id, 1).unwrap().runs[0].id, "sase-zz");
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_legacy_store_without_standing_tasks_is_unchanged() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let (_original, source) = mode_store(mode);
        let task = create_issue(&source, task("bug")).unwrap().issue.unwrap();
        let jsonl =
            export_issues_to_jsonl(std::slice::from_ref(&task)).unwrap();
        std::fs::write(dir.join("issues.jsonl"), jsonl).unwrap();
        assert_eq!(bead_runs(&dir, &task.id, 5).unwrap().total, 0);
        add_task_plus_one(
            &dir,
            &task.id,
            "worker",
            "confirmed",
            &[],
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(ready_issues(&dir).unwrap()[0].id, task.id);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_old_delivery_link_does_not_close_a_standing_task() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let (_original, source) = mode_store(mode);
        let mut named = standing(&source);
        let mut run = start_standing_run(&source, start(&named.id, 1))
            .unwrap()
            .issue
            .unwrap();
        // A store written by a core that did not know the standing rules.
        named.status = StatusWire::Ready;
        run.works_on.as_mut().unwrap().close = "when_done".into();
        let jsonl =
            export_issues_to_jsonl(&[named.clone(), run.clone()]).unwrap();
        std::fs::write(dir.join("issues.jsonl"), jsonl).unwrap();
        assert!(ready_issues(&dir).unwrap().is_empty());
        record_bead_return(
            &dir,
            &run.id,
            BeadRecordReturnRequestWire {
                summary: "fixed".into(),
                verify: "run check".into(),
                evidence: vec!["abcdef0".into()],
                ..Default::default()
            },
        )
        .unwrap();
        assert!(ready_issues(&dir).unwrap().is_empty());
        let closed = with_mutation_origin(Some(Origin::Human), || {
            close_issues(
                &dir,
                std::slice::from_ref(&run.id),
                None,
                None,
                false,
                None,
            )
        })
        .unwrap();
        assert_eq!(closed.closed_ids, vec![run.id]);
        assert_eq!(replay(&dir, &named.id).status, StatusWire::Ready);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_finish_after_person_closes_task_does_not_pause_or_reopen_it() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let id = standing(&dir).id;
        let run = start_standing_run(&dir, start(&id, 1))
            .unwrap()
            .issue
            .unwrap();
        hold_standing_run(&dir, &run.external_ref, None).unwrap();
        with_mutation_origin(Some(Origin::Human), || {
            close_issues(
                &dir,
                std::slice::from_ref(&id),
                None,
                None,
                false,
                None,
            )
        })
        .unwrap();
        let mut finish = settle(Verdict::Missed);
        finish.now = None;
        finish.pause_reason = Some("three misses".into());
        with_mutation_origin(Some(Origin::Host), || {
            settle_standing_run(&dir, &run.id, finish)
        })
        .unwrap();
        let closed = replay(&dir, &id);
        assert_eq!(closed.status, StatusWire::Closed);
        assert!(!closed.is_standing_paused());
        assert!(closed.dependencies.is_empty());
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_bridge_activation_checks_claims_and_batched_promotions() {
    run_dual_mode_test(|mode| {
        let (_temp, dir) = mode_store(mode);
        let id = standing(&dir).id;
        let bridge = || {
            create_issue(
                &dir,
                BeadCreateRequestWire {
                    works_on: Some(BeadWorksOnWire {
                        bead_id: id.clone(),
                        close: "never".into(),
                    }),
                    now: None,
                    ..task("bridge")
                },
            )
            .unwrap()
            .issue
            .unwrap()
        };
        let status = |value: &str| BeadUpdateFieldsWire {
            status: Some(value.into()),
            ..Default::default()
        };
        let first = bridge();
        update_issue(&dir, &first.id, status("ready")).unwrap();
        let other = bridge();
        assert!(claim_for_agent_launch(
            &dir,
            &first.id,
            "worker",
            None,
            &Default::default()
        )
        .unwrap_err()
        .message
        .contains(&other.id));
        update_issue(&dir, &other.id, status("ready")).unwrap();
        assert!(update_issues(
            &dir,
            &[first.id.clone(), other.id.clone()],
            status("open")
        )
        .is_err());
        assert_eq!(replay(&dir, &first.id).status, StatusWire::Ready);
        assert_eq!(replay(&dir, &other.id).status, StatusWire::Ready);
        claim_for_agent_launch(
            &dir,
            &first.id,
            "worker",
            None,
            &Default::default(),
        )
        .unwrap();
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn standing_cancel_by_a_person_cancels_only_its_own_runs() {
    run_dual_mode_test(|mode| {
        for (origin, resolution) in [
            (Origin::Human, Resolution::Canceled),
            (Origin::Bridge, Resolution::Canceled),
            (Origin::Human, Resolution::Done),
        ] {
            let (_temp, dir) = mode_store(mode);
            let id = standing(&dir).id;
            let request = start_standing_run(
                &dir,
                BeadStartRunRequestWire {
                    ready: true,
                    ..start(&id, 1)
                },
            )
            .unwrap()
            .issue
            .unwrap()
            .id;
            let run = start_standing_run(&dir, start(&id, 2))
                .unwrap()
                .issue
                .unwrap();
            hold_standing_run(&dir, &run.external_ref, None).unwrap();
            let closed = with_mutation_origin(Some(origin), || {
                close_issues(
                    &dir,
                    std::slice::from_ref(&id),
                    None,
                    Some(resolution.clone()),
                    false,
                    None,
                )
            })
            .unwrap();
            let task = replay(&dir, &id);
            assert_eq!(task.status, StatusWire::Closed);
            if resolution == Resolution::Done {
                assert!(closed.cascade_closed_ids.is_empty());
                assert_eq!(replay(&dir, &run.id).status, StatusWire::Open);
                assert_eq!(task.dependencies.len(), 1);
                continue;
            }
            let mut canceled = closed.cascade_closed_ids.clone();
            canceled.sort();
            let mut expected = vec![request, run.id];
            expected.sort();
            assert_eq!(canceled, expected);
            assert!(task.dependencies.is_empty());
            for id in canceled {
                assert!(closed.issues.iter().any(|issue| issue.id == id));
                let issue = replay(&dir, &id);
                assert_eq!(issue.resolution, Some(Resolution::Canceled));
                assert!(!issue.task_type_fields.contains_key(VERDICT));
            }
            // The agents of each run stop on this person's order.
            let (_, streams) = read_event_store(&dir).unwrap();
            let closes: Vec<_> = streams
                .iter()
                .flat_map(|stream| &stream.events)
                .filter(|event| {
                    event.operation
                        == crate::bead::events::BeadEventOperationWire::IssueClosed
                })
                .collect();
            assert_eq!(closes.len(), 3);
            assert!(closes.iter().all(|event| event.origin == Some(origin)));
        }
        assert_dual_mode_parity_for_current_mode();
    });
}
