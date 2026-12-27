//! A run that works on another bead: the create rules, the close that
//! delivers the named bead, and recovery when that close is undone.

use super::super::*;
use super::support::*;
use crate::bead::active_blocker_ids_for_store;
use crate::bead::bead_delivered_by;
use crate::bead::wire::{
    BeadCloseProvenanceWire, BeadError, BeadResolutionWire,
    BeadReturnOutcomeWire, IssueTypeWire, IssueWire, PhaseSizeWire, StatusWire,
};
use crate::bead::works_on::{
    BeadWorksOnWire, BEAD_WORKS_ON_CLOSE_NEVER, BEAD_WORKS_ON_CLOSE_WHEN_DONE,
};
use std::fs;
use std::path::{Path, PathBuf};

const RUN_ID: &str = "host-run";

/// How a run closes: by its own close, or because its delegated plan landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClosePath {
    Direct,
    Delegated,
}

const CLOSE_PATHS: [ClosePath; 2] = [ClosePath::Direct, ClosePath::Delegated];

fn store() -> (tempfile::TempDir, PathBuf) {
    let temp = dual_tempdir();
    init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
    let beads_dir = temp.path().join("beads");
    (temp, beads_dir)
}

fn task_request(title: &str) -> BeadCreateRequestWire {
    BeadCreateRequestWire {
        title: title.to_string(),
        issue_type: IssueTypeWire::Task,
        size: Some(PhaseSizeWire::Small),
        task_type: Some("bug".to_string()),
        close_on_delegated_child: Some(true),
        now: Some("2026-01-01T00:00:00Z".to_string()),
        ..Default::default()
    }
}

fn create(beads_dir: &Path, request: BeadCreateRequestWire) -> String {
    create_issue(beads_dir, request).unwrap().issue.unwrap().id
}

fn works_on(bead_id: &str, close: &str) -> Option<BeadWorksOnWire> {
    Some(BeadWorksOnWire {
        bead_id: bead_id.to_string(),
        close: close.to_string(),
    })
}

/// A run on `named`, attached the way callers attach it: the named bead
/// depends on the run.
fn attach_run(beads_dir: &Path, named: &str, close: &str) -> String {
    let run = create(
        beads_dir,
        BeadCreateRequestWire {
            works_on: works_on(named, close),
            ..task_request("Run")
        },
    );
    add_dependency(
        beads_dir,
        named,
        &run,
        Some("2026-01-01T00:01:00Z".to_string()),
    )
    .unwrap();
    run
}

fn plan_child(beads_dir: &Path, parent: &str) -> String {
    create(
        beads_dir,
        BeadCreateRequestWire {
            title: "Child plan".to_string(),
            issue_type: IssueTypeWire::Plan,
            parent_id: Some(parent.to_string()),
            now: Some("2026-01-01T00:02:00Z".to_string()),
            ..Default::default()
        },
    )
}

fn record_return(
    beads_dir: &Path,
    run: &str,
    outcome: BeadReturnOutcomeWire,
    summary: &str,
) {
    record_bead_return(
        beads_dir,
        run,
        BeadRecordReturnRequestWire {
            outcome,
            summary: summary.to_string(),
            verify: "Ran the tests".to_string(),
            no_evidence: Some("test".to_string()),
            recorded_by: Some("worker".to_string()),
            now: Some("2026-01-02T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap();
}

fn provenance() -> BeadCloseProvenanceWire {
    BeadCloseProvenanceWire {
        run_id: RUN_ID.to_string(),
        agent_name: "worker".to_string(),
        artifact_dir: "/artifacts/host-run".to_string(),
    }
}

fn close(
    beads_dir: &Path,
    ids: &[&str],
    resolution: BeadResolutionWire,
) -> Result<BeadMutationOutcomeWire, BeadError> {
    close_issues_with_note_and_provenance(
        beads_dir,
        &ids.iter().map(|id| id.to_string()).collect::<Vec<_>>(),
        Some("finished".to_string()),
        Some(resolution),
        false,
        None,
        Some("worker".to_string()),
        Some("2026-01-03T00:00:00Z".to_string()),
        None,
        Some(provenance()),
        false,
    )
}

/// Close `run` as done along `path`, and check that the rows the mutation
/// returned are the rows its events replay to.
fn finish(
    beads_dir: &Path,
    run: &str,
    path: ClosePath,
) -> BeadMutationOutcomeWire {
    let requested = match path {
        ClosePath::Direct => run.to_string(),
        ClosePath::Delegated => plan_child(beads_dir, run),
    };
    let outcome =
        close(beads_dir, &[&requested], BeadResolutionWire::Done).unwrap();
    assert_eq!(outcome.issues.len(), outcome.old_issues.len());
    for (issue, old_issue) in outcome.issues.iter().zip(&outcome.old_issues) {
        assert_eq!(issue.id, old_issue.id);
        assert_eq!(*issue, replayed(beads_dir, &issue.id));
    }
    let run = replayed(beads_dir, run);
    assert_eq!(run.status, StatusWire::Closed);
    assert_eq!(run.resolution, Some(BeadResolutionWire::Done));
    outcome
}

/// The bead as its persisted events reduce it.
fn replayed(beads_dir: &Path, bead_id: &str) -> IssueWire {
    reduces_to_store(beads_dir)
        .into_iter()
        .find(|issue| issue.id == bead_id)
        .unwrap()
}

fn assert_free(beads_dir: &Path, bead_id: &str) {
    assert_eq!(
        active_blocker_ids_for_store(beads_dir, bead_id).unwrap(),
        Vec::<String>::new()
    );
}

/// Run `test` for both close paths on both backings, each in a new store.
fn on_every_path(test: impl Fn(&Path, ClosePath)) {
    run_dual_mode_test(|_mode| {
        let mut temps = Vec::new();
        for path in CLOSE_PATHS {
            let (temp, beads_dir) = store();
            test(&beads_dir, path);
            temps.push(temp);
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_done_return_closes_the_named_bead_with_the_run() {
    on_every_path(|beads_dir, path| {
        let named = create(beads_dir, task_request("Named"));
        let run = attach_run(beads_dir, &named, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
        assert_eq!(
            active_blocker_ids_for_store(beads_dir, &named).unwrap(),
            vec![run.clone()]
        );
        record_return(beads_dir, &run, BeadReturnOutcomeWire::Done, "Fixed");

        let outcome = finish(beads_dir, &run, path);

        let closed = replayed(beads_dir, &named);
        assert_eq!(closed.status, StatusWire::Closed);
        assert_eq!(closed.resolution, Some(BeadResolutionWire::Done));
        assert_eq!(
            closed.close_reason,
            Some(format!("delivered by {run}")),
            "{path:?}"
        );
        assert_eq!(
            bead_delivered_by(closed.close_reason.as_deref()),
            Some(run.as_str())
        );
        assert_eq!(closed.close_provenance, Some(provenance()));
        assert_eq!(
            closed.close_provenance,
            replayed(beads_dir, &run).close_provenance
        );
        assert!(closed.notes.is_empty());
        assert!(outcome.noted_ids.is_empty());

        // The named bead follows the run that delivered it.
        assert!(outcome.closed_ids.ends_with(&[run.clone(), named.clone()]));
        let cascade = match path {
            ClosePath::Direct => vec![named],
            ClosePath::Delegated => vec![run, named],
        };
        assert_eq!(outcome.cascade_closed_ids, cascade);
    });
}

#[test]
fn close_never_leaves_the_named_bead_open_and_free() {
    on_every_path(|beads_dir, path| {
        for outcome in
            [BeadReturnOutcomeWire::Done, BeadReturnOutcomeWire::Partial]
        {
            let named = create(beads_dir, task_request("Standing bug"));
            let run = attach_run(beads_dir, &named, BEAD_WORKS_ON_CLOSE_NEVER);
            record_return(beads_dir, &run, outcome, "Fixed one");
            let before = replayed(beads_dir, &named);

            let closed = finish(beads_dir, &run, path);

            assert_eq!(replayed(beads_dir, &named), before);
            assert_free(beads_dir, &named);
            assert!(!closed.closed_ids.contains(&named));
        }
    });
}

#[test]
fn an_unknown_close_value_loads_and_does_not_deliver() {
    on_every_path(|beads_dir, path| {
        let named = create(beads_dir, task_request("Named"));
        let run = attach_run(beads_dir, &named, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
        // A later version's value: this core refuses to create one.
        let stream = beads_dir.join(format!("events/streams/{run}.jsonl"));
        let text = fs::read_to_string(&stream).unwrap();
        assert!(text.contains(r#""close":"when_done""#), "{text}");
        fs::write(
            &stream,
            text.replace(
                r#""close":"when_done""#,
                r#""close":"when_a_person_accepts""#,
            ),
        )
        .unwrap();
        record_return(beads_dir, &run, BeadReturnOutcomeWire::Done, "Fixed");
        let before = replayed(beads_dir, &named);

        finish(beads_dir, &run, path);

        assert_eq!(replayed(beads_dir, &named), before);
        assert_eq!(
            replayed(beads_dir, &run).works_on,
            works_on(&named, "when_a_person_accepts")
        );
        // The unknown text also survived every rewrite of the stream.
        assert!(fs::read_to_string(&stream)
            .unwrap()
            .contains("when_a_person_accepts"));
    });
}

#[test]
fn a_partial_or_declined_return_leaves_a_note_with_its_summary() {
    on_every_path(|beads_dir, path| {
        for (outcome, word) in [
            (BeadReturnOutcomeWire::Partial, "partial"),
            (BeadReturnOutcomeWire::Declined, "declined"),
        ] {
            let named = create(beads_dir, task_request("Named"));
            let run =
                attach_run(beads_dir, &named, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
            record_return(beads_dir, &run, outcome, "Two of three rows left");

            let closed = finish(beads_dir, &run, path);

            let open = replayed(beads_dir, &named);
            assert_eq!(open.status, StatusWire::Open);
            assert_eq!(open.notes.len(), 1);
            assert_eq!(
                open.notes[0].text,
                format!(
                    "{run} returned {word}, so {named} stays open. Its summary: Two of three rows left"
                )
            );
            assert_free(beads_dir, &named);
            assert_eq!(closed.noted_ids, vec![named.clone()]);
            assert!(!closed.closed_ids.contains(&named));
        }
    });
}

#[test]
fn unmet_close_rules_and_open_children_withhold_the_delivery() {
    on_every_path(|beads_dir, path| {
        for (needs_answer, has_child) in
            [(true, false), (false, true), (true, true)]
        {
            let named = create(
                beads_dir,
                BeadCreateRequestWire {
                    close_requires_answer: Some(needs_answer),
                    ..task_request("Named")
                },
            );
            let child = has_child.then(|| plan_child(beads_dir, &named));
            let run =
                attach_run(beads_dir, &named, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
            record_return(
                beads_dir,
                &run,
                BeadReturnOutcomeWire::Done,
                "Fixed",
            );

            finish(beads_dir, &run, path);

            let open = replayed(beads_dir, &named);
            assert_eq!(open.status, StatusWire::Open);
            assert_eq!(open.notes.len(), 1);
            let note = &open.notes[0].text;
            assert!(
                note.starts_with(&format!(
                    "{run} finished, but {named} stays open: "
                )),
                "{note}"
            );
            assert_eq!(note.contains("requires an answer"), needs_answer);
            assert_eq!(note.contains("not closed"), has_child, "{note}");
            if let Some(child) = child {
                assert!(note.contains(&format!("{child} (open)")), "{note}");
            }
        }
    });
}

#[test]
fn a_canceled_or_superseded_run_only_frees_the_named_bead() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        for resolution in
            [BeadResolutionWire::Canceled, BeadResolutionWire::Superseded]
        {
            let named = create(&beads_dir, task_request("Named"));
            let run =
                attach_run(&beads_dir, &named, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
            // Even a recorded `done` return delivers nothing here.
            record_return(
                &beads_dir,
                &run,
                BeadReturnOutcomeWire::Done,
                "Fixed",
            );
            let before = replayed(&beads_dir, &named);

            let outcome = close(&beads_dir, &[&run], resolution).unwrap();

            assert_eq!(outcome.closed_ids, vec![run]);
            assert_eq!(replayed(&beads_dir, &named), before);
            assert_free(&beads_dir, &named);
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_named_bead_that_is_closed_or_gone_never_stops_the_run() {
    on_every_path(|beads_dir, path| {
        let closed = create(beads_dir, task_request("Closed by hand"));
        let run = attach_run(beads_dir, &closed, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
        record_return(beads_dir, &run, BeadReturnOutcomeWire::Done, "Fixed");
        close(beads_dir, &[&closed], BeadResolutionWire::Canceled).unwrap();
        let before = replayed(beads_dir, &closed);
        finish(beads_dir, &run, path);
        assert_eq!(replayed(beads_dir, &closed), before);

        let gone = create(beads_dir, task_request("Removed"));
        let run = attach_run(beads_dir, &gone, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
        record_return(beads_dir, &run, BeadReturnOutcomeWire::Done, "Fixed");
        remove_issue(beads_dir, &gone).unwrap();
        let outcome = finish(beads_dir, &run, path);
        assert!(!outcome.closed_ids.contains(&gone));
    });
}

#[test]
fn a_request_that_also_names_the_bead_closes_it_on_its_own_terms() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        for run_first in [true, false] {
            let named = create(&beads_dir, task_request("Named"));
            let run =
                attach_run(&beads_dir, &named, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
            record_return(
                &beads_dir,
                &run,
                BeadReturnOutcomeWire::Done,
                "Fixed",
            );
            let mut ids = vec![run.as_str(), named.as_str()];
            if !run_first {
                ids.reverse();
            }

            let outcome =
                close(&beads_dir, &ids, BeadResolutionWire::Done).unwrap();

            assert_eq!(outcome.closed_ids.len(), 2);
            assert!(outcome.cascade_closed_ids.is_empty());
            assert_eq!(
                replayed(&beads_dir, &named).close_reason.as_deref(),
                Some("finished")
            );
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn an_update_to_closed_does_not_deliver() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let named = create(&beads_dir, task_request("Named"));
        let run = attach_run(&beads_dir, &named, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
        record_return(&beads_dir, &run, BeadReturnOutcomeWire::Done, "Fixed");
        let before = replayed(&beads_dir, &named);
        update_issues(
            &beads_dir,
            std::slice::from_ref(&run),
            BeadUpdateFieldsWire {
                status: Some("closed".to_string()),
                now: Some("2026-01-03T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(replayed(&beads_dir, &run).status, StatusWire::Closed);
        assert_eq!(replayed(&beads_dir, &named), before);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn recovery_returns_a_delivered_bead_to_ready_and_keeps_it_blocked() {
    on_every_path(|beads_dir, path| {
        let named = create(beads_dir, task_request("Named"));
        let run = attach_run(beads_dir, &named, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
        record_return(beads_dir, &run, BeadReturnOutcomeWire::Done, "Fixed");
        let closed = finish(beads_dir, &run, path).closed_ids;
        let request = BeadFailedCloseRecoveryRequestWire {
            run_id: RUN_ID.to_string(),
            failed_at: "2026-01-04T00:00:00Z".to_string(),
            failure_code: "hook_failed".to_string(),
            evidence_locations: Vec::new(),
            note: "STITCH FAILED: the host commit hook failed.".to_string(),
            actor: "sase-finalizer".to_string(),
        };

        let recovered =
            recover_failed_closes(beads_dir, request.clone()).unwrap();

        assert_eq!(recovered.recovered.len(), closed.len());
        assert_eq!(replayed(beads_dir, &run).status, StatusWire::Open);
        let reopened = replayed(beads_dir, &named);
        assert_eq!(reopened.status, StatusWire::Ready);
        assert_eq!(reopened.close_history.len(), 1);
        assert_eq!(
            reopened.close_history[0].close_reason,
            Some(format!("delivered by {run}"))
        );
        assert_eq!(
            reopened.completion_failure.as_ref().unwrap().run_id,
            RUN_ID
        );
        assert_eq!(
            active_blocker_ids_for_store(beads_dir, &named).unwrap(),
            vec![run.clone()]
        );

        let repeated = recover_failed_closes(beads_dir, request).unwrap();
        assert!(!repeated.changed);
        assert_eq!(repeated.already_applied.len(), closed.len());

        // The same close, now that its host works, delivers again.
        close(beads_dir, &[&closed[0]], BeadResolutionWire::Done).unwrap();
        assert_eq!(replayed(beads_dir, &named).status, StatusWire::Closed);
        assert_reprojection_byte_stable(beads_dir, "works-on-recovery");
    });
}

#[test]
fn create_stores_the_full_id_and_requires_a_return() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let named = create(&beads_dir, task_request("Named"));
        let suffix = named.strip_prefix("sase-").unwrap();
        let run = attach_run(&beads_dir, suffix, BEAD_WORKS_ON_CLOSE_NEVER);

        let stored = replayed(&beads_dir, &run);
        assert_eq!(
            stored.works_on,
            works_on(&named, BEAD_WORKS_ON_CLOSE_NEVER)
        );
        assert!(stored.close_requires_return);
        let error =
            close(&beads_dir, &[&run], BeadResolutionWire::Done).unwrap_err();
        assert_eq!(error.kind, "close_requires_return");

        // A bead that works on nothing says nothing about it.
        let plain = serde_json::to_value(replayed(&beads_dir, &named)).unwrap();
        assert!(plain.get("works_on").is_none());
        assert!(plain.get("close_requires_return").is_none());
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn create_refuses_a_bead_that_cannot_be_worked_on() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let named = create(&beads_dir, task_request("Named"));
        let run = attach_run(&beads_dir, &named, BEAD_WORKS_ON_CLOSE_WHEN_DONE);
        let plan = plan_child(&beads_dir, &named);
        let flag = create(
            &beads_dir,
            BeadCreateRequestWire {
                task_type: Some("flag".to_string()),
                ..task_request("Flag")
            },
        );
        let on = |bead_id: &str, close: &str| BeadCreateRequestWire {
            works_on: works_on(bead_id, close),
            ..task_request("Run")
        };
        let plan_run = BeadCreateRequestWire {
            title: "Plan".to_string(),
            issue_type: IssueTypeWire::Plan,
            works_on: works_on(&named, BEAD_WORKS_ON_CLOSE_WHEN_DONE),
            ..Default::default()
        };
        let before = persisted_stream_files(&beads_dir);
        for (request, expected) in [
            (on("sase-zzz", BEAD_WORKS_ON_CLOSE_WHEN_DONE), "not found"),
            (on(&plan, BEAD_WORKS_ON_CLOSE_WHEN_DONE), "only a task bead"),
            (on(&flag, BEAD_WORKS_ON_CLOSE_WHEN_DONE), "flag bead"),
            (on(&run, BEAD_WORKS_ON_CLOSE_WHEN_DONE), "itself a run"),
            (on(&named, "when-done"), "when_done or never"),
            (plan_run, "Only task issues"),
        ] {
            let error = create_issue(&beads_dir, request).unwrap_err();
            assert!(error.message.contains(expected), "{}", error.message);
        }
        assert_eq!(persisted_stream_files(&beads_dir), before);
        assert_dual_mode_parity_for_current_mode();
    });
}
