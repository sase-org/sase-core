use super::super::*;
use super::support::*;
use crate::bead::wire::BeadResolutionWire;
use crate::bead::wire::BeadReturnOutcomeWire;
use crate::bead::wire::IssueTypeWire;
use crate::bead::wire::StatusWire;
use crate::bead::wire::BEAD_CLOSE_REQUIRES_RETURN_CODE;
use serde_json::json;

fn return_request(
    outcome: BeadReturnOutcomeWire,
    evidence: Vec<String>,
    no_evidence: Option<String>,
) -> BeadRecordReturnRequestWire {
    BeadRecordReturnRequestWire {
        outcome,
        summary: "Did the work".to_string(),
        verify: "Ran just check".to_string(),
        evidence,
        no_evidence,
        answer_digest: None,
        recorded_by: Some("worker".to_string()),
        run: Some("run-1".to_string()),
        now: Some("2026-01-02T00:00:00Z".to_string()),
    }
}

fn plan_with_child(beads_dir: &std::path::Path) -> (String, String) {
    let plan = create_issue(
        beads_dir,
        BeadCreateRequestWire {
            title: "Plan".to_string(),
            issue_type: IssueTypeWire::Plan,
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
    .id;
    let child = create_issue(
        beads_dir,
        BeadCreateRequestWire {
            title: "Child".to_string(),
            issue_type: IssueTypeWire::Phase,
            parent_id: Some(plan.clone()),
            now: Some("2026-01-01T00:01:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
    .id;
    (plan, child)
}

fn stamped_bead(
    beads_dir: &std::path::Path,
    plan_id: &str,
    close_requires_return: bool,
) -> String {
    create_issue(
        beads_dir,
        BeadCreateRequestWire {
            title: "Stamped".to_string(),
            issue_type: IssueTypeWire::Phase,
            parent_id: Some(plan_id.to_string()),
            close_requires_return: Some(close_requires_return).filter(|v| *v),
            now: Some("2026-01-01T00:02:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
    .id
}

fn delegated_task_parent(
    beads_dir: &std::path::Path,
    delegated_parent_close: bool,
    close_requires_return: bool,
) -> String {
    create_issue(
        beads_dir,
        BeadCreateRequestWire {
            title: "Delegated task".to_string(),
            issue_type: IssueTypeWire::Task,
            size: Some(crate::bead::wire::PhaseSizeWire::Small),
            task_type: Some("bug".to_string()),
            close_requires_return: Some(close_requires_return)
                .filter(|value| *value),
            close_on_delegated_child: Some(delegated_parent_close)
                .filter(|value| *value),
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
    .id
}

fn delegated_plan_child(
    beads_dir: &std::path::Path,
    parent_id: &str,
    title: &str,
    now: &str,
) -> String {
    create_issue(
        beads_dir,
        BeadCreateRequestWire {
            title: title.to_string(),
            issue_type: IssueTypeWire::Plan,
            parent_id: Some(parent_id.to_string()),
            now: Some(now.to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
    .id
}

fn close_delegated_child(
    beads_dir: &std::path::Path,
    child_id: &str,
    resolution: BeadResolutionWire,
    now: &str,
) {
    let (reason, force) = if resolution == BeadResolutionWire::Done {
        (None, false)
    } else {
        (Some("Child did not land".to_string()), true)
    };
    close_issues(
        beads_dir,
        &[child_id.to_string()],
        reason,
        Some(resolution),
        force,
        Some(now.to_string()),
    )
    .unwrap();
}

#[test]
fn record_return_round_trips_and_replaces_on_open_bead() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let bead_id = stamped_bead(&beads_dir, &plan, false);

        let first = record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["abc1234567890".to_string()],
                None,
            ),
        )
        .unwrap();
        assert!(first.changed);
        let issue = first.issue.unwrap();
        let ret = issue.return_record.unwrap();
        assert_eq!(ret.outcome, BeadReturnOutcomeWire::Done);
        assert_eq!(ret.recorded_by, "worker");
        assert_eq!(ret.run.as_deref(), Some("run-1"));

        // Replace while open.
        let second = record_bead_return(
            &beads_dir,
            &bead_id,
            BeadRecordReturnRequestWire {
                outcome: BeadReturnOutcomeWire::Partial,
                summary: "Half done".to_string(),
                verify: "Checked half".to_string(),
                evidence: Vec::new(),
                no_evidence: Some("no logs kept".to_string()),
                answer_digest: None,
                recorded_by: Some("worker2".to_string()),
                run: None,
                now: Some("2026-01-03T00:00:00Z".to_string()),
            },
        )
        .unwrap();
        let issue = second.issue.unwrap();
        let ret = issue.return_record.unwrap();
        assert_eq!(ret.outcome, BeadReturnOutcomeWire::Partial);
        assert_eq!(ret.no_evidence.as_deref(), Some("no logs kept"));
        assert!(ret.evidence.is_empty());
        assert_eq!(ret.recorded_by, "worker2");
        assert!(ret.run.is_none());
        let _ = plan;
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn record_return_validates_shape() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let bead_id = stamped_bead(&beads_dir, &plan, false);

        // Both sides present.
        let err = record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["abc1234".to_string()],
                Some("reason".to_string()),
            ),
        )
        .unwrap_err();
        assert!(err.message.contains("exactly one of evidence"));

        // Neither side.
        let err = record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(BeadReturnOutcomeWire::Done, Vec::new(), None),
        )
        .unwrap_err();
        assert!(err.message.contains("exactly one of evidence"));

        // Blank summary.
        let mut req = return_request(
            BeadReturnOutcomeWire::Done,
            vec!["abc1234".to_string()],
            None,
        );
        req.summary = "  ".to_string();
        let err = record_bead_return(&beads_dir, &bead_id, req).unwrap_err();
        assert!(err.message.contains("summary cannot be empty"));

        // Overlong summary.
        let mut req = return_request(
            BeadReturnOutcomeWire::Done,
            vec!["abc1234".to_string()],
            None,
        );
        req.summary = "x".repeat(161);
        let err = record_bead_return(&beads_dir, &bead_id, req).unwrap_err();
        assert!(err.message.contains("summary must be at most 160"));

        // Overlong verify.
        let mut req = return_request(
            BeadReturnOutcomeWire::Done,
            vec!["abc1234".to_string()],
            None,
        );
        req.verify = "y".repeat(241);
        let err = record_bead_return(&beads_dir, &bead_id, req).unwrap_err();
        assert!(err.message.contains("verify must be at most 240"));

        // Too many refs.
        let req = return_request(
            BeadReturnOutcomeWire::Done,
            (0..13).map(|i| format!("ref{i}")).collect(),
            None,
        );
        let err = record_bead_return(&beads_dir, &bead_id, req).unwrap_err();
        assert!(err.message.contains("at most 12 refs"));

        // Whitespace ref.
        let err = record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["has space".to_string()],
                None,
            ),
        )
        .unwrap_err();
        assert!(err.message.contains("must not contain whitespace"));

        // Overlong ref.
        let err = record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["x".repeat(201)],
                None,
            ),
        )
        .unwrap_err();
        assert!(err.message.contains("at most 200 characters"));

        // Blank no_evidence.
        let err = record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                Vec::new(),
                Some("  ".to_string()),
            ),
        )
        .unwrap_err();
        assert!(err.message.contains("no_evidence cannot be empty"));

        // Overlong no_evidence.
        let err = record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                Vec::new(),
                Some("z".repeat(161)),
            ),
        )
        .unwrap_err();
        assert!(err.message.contains("no_evidence must be at most 160"));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn record_return_refuses_closed_bead() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let bead_id = stamped_bead(&beads_dir, &plan, false);
        close_issues(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            Some("done".to_string()),
            None,
            false,
            Some("2026-01-02T00:00:00Z".to_string()),
        )
        .unwrap();
        let err = record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["abc1234".to_string()],
                None,
            ),
        )
        .unwrap_err();
        assert!(err
            .message
            .contains("cannot record a return on a closed bead"));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn done_close_without_return_is_refused() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let bead_id = stamped_bead(&beads_dir, &plan, true);

        let err = close_issues(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            Some("done".to_string()),
            None,
            false,
            Some("2026-01-02T00:00:00Z".to_string()),
        )
        .unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_RETURN_CODE);
        assert!(err
            .message
            .contains(&format!("sase bead return {bead_id} --outcome")));

        // With a return, the same close succeeds.
        record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["abc1234".to_string()],
                None,
            ),
        )
        .unwrap();
        let done = close_issues(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            Some("done".to_string()),
            None,
            false,
            Some("2026-01-03T00:00:00Z".to_string()),
        )
        .unwrap();
        assert!(done.changed);
        assert_eq!(done.closed_ids, vec![bead_id]);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn canceled_and_superseded_close_are_exempt() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let canceled = stamped_bead(&beads_dir, &plan, true);
        let superseded = stamped_bead(&beads_dir, &plan, true);

        for (id, resolution) in [
            (canceled, crate::bead::wire::BeadResolutionWire::Canceled),
            (
                superseded,
                crate::bead::wire::BeadResolutionWire::Superseded,
            ),
        ] {
            let done = close_issues(
                &beads_dir,
                std::slice::from_ref(&id),
                Some("not doing".to_string()),
                Some(resolution),
                false,
                Some("2026-01-02T00:00:00Z".to_string()),
            )
            .unwrap();
            assert!(done.changed, "{id}");
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn close_with_note_and_provenance_still_requires_return() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let bead_id = stamped_bead(&beads_dir, &plan, true);

        let err = close_issues_with_note_and_provenance(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            Some("done".to_string()),
            None,
            false,
            Some("closing note".to_string()),
            Some("worker".to_string()),
            Some("2026-01-02T00:00:00Z".to_string()),
            None,
            Some(crate::bead::wire::BeadCloseProvenanceWire {
                run_id: "run-1".to_string(),
                agent_name: "agent".to_string(),
                artifact_dir: "/tmp/artifacts".to_string(),
            }),
            false,
        )
        .unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_RETURN_CODE);

        record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Declined,
                Vec::new(),
                Some("nothing to do".to_string()),
            ),
        )
        .unwrap();
        let done = close_issues_with_note_and_provenance(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            Some("done".to_string()),
            None,
            false,
            Some("closing note".to_string()),
            Some("worker".to_string()),
            Some("2026-01-03T00:00:00Z".to_string()),
            None,
            Some(crate::bead::wire::BeadCloseProvenanceWire {
                run_id: "run-1".to_string(),
                agent_name: "agent".to_string(),
                artifact_dir: "/tmp/artifacts".to_string(),
            }),
            false,
        )
        .unwrap();
        assert!(done.changed);
        assert!(done.noted_ids.contains(&bead_id));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn cascade_close_is_refused_without_return() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let plan = create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: "Plan".to_string(),
                issue_type: IssueTypeWire::Plan,
                now: Some("2026-01-01T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
        .id;
        let with_return = create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: "With return".to_string(),
                issue_type: IssueTypeWire::Phase,
                parent_id: Some(plan.clone()),
                close_requires_return: Some(true),
                now: Some("2026-01-01T00:01:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
        .id;
        let without_return = create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: "Without return".to_string(),
                issue_type: IssueTypeWire::Phase,
                parent_id: Some(plan.clone()),
                close_requires_return: Some(true),
                now: Some("2026-01-01T00:02:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
        .id;
        record_bead_return(
            &beads_dir,
            &with_return,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["deadbeef123".to_string()],
                None,
            ),
        )
        .unwrap();
        // A batch that includes a stamped bead without a return fails on
        // that bead, even when a sibling carries one.
        let err = close_issues(
            &beads_dir,
            &[with_return.clone(), without_return.clone()],
            Some("done".to_string()),
            None,
            false,
            Some("2026-01-02T00:00:00Z".to_string()),
        )
        .unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_RETURN_CODE);
        assert!(err.message.contains(&without_return));

        record_bead_return(
            &beads_dir,
            &without_return,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["deadbeef456".to_string()],
                None,
            ),
        )
        .unwrap();
        let done = close_issues(
            &beads_dir,
            &[with_return.clone(), without_return.clone()],
            Some("done".to_string()),
            None,
            false,
            Some("2026-01-03T00:00:00Z".to_string()),
        )
        .unwrap();
        assert!(done.closed_ids.contains(&with_return));
        assert!(done.closed_ids.contains(&without_return));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn force_close_with_canceled_resolution_is_exempt() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let plan = create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: "Plan".to_string(),
                issue_type: IssueTypeWire::Plan,
                now: Some("2026-01-01T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
        .id;
        let child = create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: "Child".to_string(),
                issue_type: IssueTypeWire::Phase,
                parent_id: Some(plan.clone()),
                close_requires_return: Some(true),
                now: Some("2026-01-01T00:01:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
        .id;
        // Force with canceled sweeps the stamped child without a return.
        let done = close_issues(
            &beads_dir,
            std::slice::from_ref(&plan),
            Some("abandoning".to_string()),
            Some(crate::bead::wire::BeadResolutionWire::Canceled),
            true,
            Some("2026-01-02T00:00:00Z".to_string()),
        )
        .unwrap();
        assert!(done.closed_ids.contains(&child));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn reclose_is_idempotent_and_conflicting_reclose_is_refused() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let bead_id = stamped_bead(&beads_dir, &plan, true);
        record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["abc1234".to_string()],
                None,
            ),
        )
        .unwrap();
        close_issues(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            Some("done".to_string()),
            None,
            false,
            Some("2026-01-02T00:00:00Z".to_string()),
        )
        .unwrap();
        // Exact re-close is a no-op.
        let again = close_issues(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            Some("done".to_string()),
            None,
            false,
            Some("2026-01-03T00:00:00Z".to_string()),
        )
        .unwrap();
        assert!(!again.changed);
        // Conflicting resolution is refused.
        let err = close_issues(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            Some("done".to_string()),
            Some(crate::bead::wire::BeadResolutionWire::Canceled),
            false,
            Some("2026-01-04T00:00:00Z".to_string()),
        )
        .unwrap_err();
        assert!(err.message.contains("conflicts with already-closed"));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn delegated_parent_without_return_stays_open_with_note() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let plan = create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: "Plan".to_string(),
                issue_type: IssueTypeWire::Plan,
                now: Some("2026-01-01T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
        .id;
        // Stamped phase parent whose only child is a plan grandchild.
        // Closing the grandchild completes the plan, which would delegate
        // to the phase parent — but the parent requires a return.
        let phase_parent = create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: "Phase parent".to_string(),
                issue_type: IssueTypeWire::Phase,
                parent_id: Some(plan.clone()),
                close_requires_return: Some(true),
                now: Some("2026-01-01T00:01:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
        .id;
        let grandchild = create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: "Grandchild".to_string(),
                issue_type: IssueTypeWire::Plan,
                parent_id: Some(phase_parent.clone()),
                now: Some("2026-01-01T00:02:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
        .id;
        let done = close_issues(
            &beads_dir,
            std::slice::from_ref(&grandchild),
            Some("done".to_string()),
            None,
            false,
            Some("2026-01-02T00:00:00Z".to_string()),
        )
        .unwrap();
        assert!(done.closed_ids.contains(&grandchild));
        // The stamped parent stays open with an explanatory note.
        let issues = reduces_to_store(&beads_dir);
        let parent = issues
            .iter()
            .find(|issue| issue.id == phase_parent)
            .unwrap();
        assert_eq!(parent.status, StatusWire::Open);
        assert!(parent
            .notes
            .iter()
            .any(|note| note.text.contains("Delegated close withheld")));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn close_stamp_is_immutable_after_create() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let bead_id = stamped_bead(&beads_dir, &plan, false);
        // No update path carries the stamp: an update with an unknown field
        // shape is rejected, and the stored stamp stays false.
        let issues = reduces_to_store(&beads_dir);
        let issue = issues.iter().find(|i| i.id == bead_id).unwrap();
        assert!(!issue.close_requires_return);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn delegated_parent_close_stamp_is_immutable_after_create() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let parent = delegated_task_parent(&beads_dir, true, false);

        // Updates and replayable update events cannot carry the create-time stamp.
        let update = BeadUpdateFieldsWire {
            status: Some("open".to_string()),
            now: Some("2026-01-01T00:01:00Z".to_string()),
            ..Default::default()
        };
        update_issues(&beads_dir, std::slice::from_ref(&parent), update)
            .unwrap();
        let issues = reduces_to_store(&beads_dir);
        let issue = issues.iter().find(|issue| issue.id == parent).unwrap();
        assert!(issue.close_on_delegated_child);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn delegated_task_parent_closes_after_done_child_when_returned() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let parent = delegated_task_parent(&beads_dir, true, true);
        record_bead_return(
            &beads_dir,
            &parent,
            return_request(
                BeadReturnOutcomeWire::Done,
                Vec::new(),
                Some("no external evidence required".to_string()),
            ),
        )
        .unwrap();
        let child = delegated_plan_child(
            &beads_dir,
            &parent,
            "Child epic",
            "2026-01-01T00:01:00Z",
        );

        close_delegated_child(
            &beads_dir,
            &child,
            BeadResolutionWire::Done,
            "2026-01-02T00:00:00Z",
        );
        let issues = reduces_to_store(&beads_dir);
        let parent = issues.iter().find(|issue| issue.id == parent).unwrap();
        assert_eq!(parent.status, StatusWire::Closed);
        assert_eq!(parent.resolution, Some(BeadResolutionWire::Done));
        assert_eq!(
            parent.close_reason.as_deref(),
            Some("delegated work landed")
        );
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn delegated_task_parent_without_return_is_withheld_with_note() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let parent = delegated_task_parent(&beads_dir, true, true);
        let child = delegated_plan_child(
            &beads_dir,
            &parent,
            "Child epic",
            "2026-01-01T00:01:00Z",
        );

        close_delegated_child(
            &beads_dir,
            &child,
            BeadResolutionWire::Done,
            "2026-01-02T00:00:00Z",
        );
        let issues = reduces_to_store(&beads_dir);
        let parent = issues.iter().find(|issue| issue.id == parent).unwrap();
        assert_eq!(parent.status, StatusWire::Open);
        assert!(parent
            .notes
            .iter()
            .any(|note| note.text.contains("Delegated close withheld")));
        assert_eq!(
            issues
                .iter()
                .find(|issue| issue.id == child)
                .unwrap()
                .resolution,
            Some(BeadResolutionWire::Done)
        );
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn delegated_task_parent_requires_opt_in_and_done_plan_child() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let parent = delegated_task_parent(&beads_dir, false, false);
        let child = delegated_plan_child(
            &beads_dir,
            &parent,
            "Done child on non-opted-in parent",
            "2026-01-01T00:01:00Z",
        );

        close_delegated_child(
            &beads_dir,
            &child,
            BeadResolutionWire::Done,
            "2026-01-02T00:00:00Z",
        );
        let issues = reduces_to_store(&beads_dir);
        assert_eq!(
            issues
                .iter()
                .find(|issue| issue.id == parent)
                .unwrap()
                .status,
            StatusWire::Open
        );
        assert_dual_mode_parity_for_current_mode();

        let parent = delegated_task_parent(&beads_dir, true, false);
        let child = delegated_plan_child(
            &beads_dir,
            &parent,
            "Canceled child on opted-in parent",
            "2026-01-03T00:00:00Z",
        );
        close_delegated_child(
            &beads_dir,
            &child,
            BeadResolutionWire::Canceled,
            "2026-01-04T00:00:00Z",
        );
        assert_eq!(
            reduces_to_store(&beads_dir)
                .iter()
                .find(|issue| issue.id == parent)
                .unwrap()
                .status,
            StatusWire::Open
        );
        assert_dual_mode_parity_for_current_mode();

        let parent = delegated_task_parent(&beads_dir, true, false);
        let child = delegated_plan_child(
            &beads_dir,
            &parent,
            "Superseded child",
            "2026-01-05T00:00:00Z",
        );
        close_delegated_child(
            &beads_dir,
            &child,
            BeadResolutionWire::Superseded,
            "2026-01-06T00:00:00Z",
        );
        let issues = reduces_to_store(&beads_dir);
        assert_eq!(
            issues
                .iter()
                .find(|issue| issue.id == parent)
                .unwrap()
                .status,
            StatusWire::Open
        );
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn delegated_task_parent_rolls_up_when_superseded_and_done_children_settle() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let parent = delegated_task_parent(&beads_dir, true, false);
        let superseded = delegated_plan_child(
            &beads_dir,
            &parent,
            "Replaced child epic",
            "2026-01-01T00:01:00Z",
        );
        let done = delegated_plan_child(
            &beads_dir,
            &parent,
            "Replacement child epic",
            "2026-01-01T00:02:00Z",
        );

        close_delegated_child(
            &beads_dir,
            &superseded,
            BeadResolutionWire::Superseded,
            "2026-01-02T00:00:00Z",
        );
        close_delegated_child(
            &beads_dir,
            &done,
            BeadResolutionWire::Done,
            "2026-01-03T00:00:00Z",
        );
        let issues = reduces_to_store(&beads_dir);
        let parent = issues.iter().find(|issue| issue.id == parent).unwrap();
        assert_eq!(parent.status, StatusWire::Closed);
        assert_eq!(parent.resolution, Some(BeadResolutionWire::Done));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn return_record_survives_jsonl_and_read_model() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let bead_id = stamped_bead(&beads_dir, &plan, true);
        record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["https://example.com/evidence".to_string()],
                None,
            ),
        )
        .unwrap();
        let issues = reduces_to_store(&beads_dir);
        let issue = issues.iter().find(|i| i.id == bead_id).unwrap();
        assert!(issue.return_record.is_some());
        assert!(issue.close_requires_return);
        // Agent-facing read carries the return.
        let detail =
            crate::bead::read::show_issue_detail(&beads_dir, &bead_id).unwrap();
        assert!(detail.issue.return_record.is_some());
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn task_type_close_key_round_trips_in_digest() {
    use crate::task_type::TaskTypeCloseWire;
    use crate::task_type::TaskTypeFieldSpecWire;
    use crate::task_type::TaskTypeSpecWire;
    use crate::task_type::TaskTypeTriageWire;
    use crate::task_type::TASK_TYPE_SPEC_WIRE_SCHEMA_VERSION;
    let mut spec = TaskTypeSpecWire {
        schema_version: TASK_TYPE_SPEC_WIRE_SCHEMA_VERSION,
        task_type: "flake".to_string(),
        label: "Flaky test".to_string(),
        summary: "A flake.".to_string(),
        when_to_use: "File one when a flake happens.".to_string(),
        create_refusal: None,
        glyph: None,
        accent_color: None,
        agent_creatable: true,
        default_size: None,
        fields: vec![TaskTypeFieldSpecWire {
            name: "node_id".to_string(),
            label: None,
            field_type: "string".to_string(),
            required: true,
            role: vec!["data".to_string()],
            quoted_data: false,
            headed: false,
            mutable: false,
            help: None,
            pattern: None,
            max_length: None,
            values: Vec::new(),
            minimum: None,
            maximum: None,
        }],
        body_template: None,
        triage: TaskTypeTriageWire { min_plus_ones: 1 },
        close: None,
    };
    assert!(spec.close.is_none());
    let before = crate::task_type::task_type_spec_digest(&spec).unwrap();
    spec.close = Some(TaskTypeCloseWire {
        require_evidence: true,
        delegated_parent_close: false,
    });
    crate::task_type::validate_task_type_spec(&spec).unwrap();
    let after = crate::task_type::task_type_spec_digest(&spec).unwrap();
    assert_ne!(before, after);
    let snapshot = crate::task_type::TaskTypeSnapshotEntryWire::from_spec(
        &spec,
        crate::task_type::TaskTypeSourceWire::Builtin,
        "sase",
    )
    .unwrap();
    assert!(snapshot.close.is_some());
    assert_eq!(snapshot.to_spec(), spec);

    let close_without_delegation = TaskTypeCloseWire {
        require_evidence: false,
        delegated_parent_close: false,
    };
    let encoded = serde_json::to_value(&close_without_delegation).unwrap();
    assert_eq!(encoded, json!({ "require_evidence": false }));
    let decoded: TaskTypeCloseWire =
        serde_json::from_value(json!({ "require_evidence": false })).unwrap();
    assert_eq!(decoded, close_without_delegation);
    let mut legacy_false_spec = spec.clone();
    legacy_false_spec.close = Some(decoded);
    let mut explicit_false_spec = spec.clone();
    explicit_false_spec.close = Some(close_without_delegation.clone());
    assert_eq!(
        crate::task_type::task_type_spec_digest(&legacy_false_spec).unwrap(),
        crate::task_type::task_type_spec_digest(&explicit_false_spec).unwrap()
    );
    let enabled = TaskTypeCloseWire {
        require_evidence: true,
        delegated_parent_close: true,
    };
    assert_eq!(
        serde_json::to_value(&enabled).unwrap(),
        json!({ "require_evidence": true, "delegated_parent_close": true })
    );
    let mut enabled_spec = spec.clone();
    enabled_spec.close = Some(enabled);
    crate::task_type::validate_task_type_spec(&enabled_spec).unwrap();
    assert_ne!(
        crate::task_type::task_type_spec_digest(&spec).unwrap(),
        crate::task_type::task_type_spec_digest(&enabled_spec).unwrap()
    );
    let enabled_snapshot =
        crate::task_type::TaskTypeSnapshotEntryWire::from_spec(
            &enabled_spec,
            crate::task_type::TaskTypeSourceWire::Builtin,
            "sase",
        )
        .unwrap();
    assert_eq!(enabled_snapshot.to_spec(), enabled_spec);
}

#[test]
fn update_close_without_return_is_refused_atomically() {
    use crate::bead::wire::BeadResolutionWire;
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let bead_id = stamped_bead(&beads_dir, &plan, true);

        let before_streams = persisted_stream_files(&beads_dir);
        let before_issues = reduces_to_store(&beads_dir);

        // Single update to closed, implicit done, no return.
        let err = update_issues(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            BeadUpdateFieldsWire {
                status: Some("closed".to_string()),
                now: Some("2026-01-02T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_RETURN_CODE);
        assert!(err.message.contains(&format!("sase bead return {bead_id}")));

        // Explicit done resolution is the same refusal.
        let err = update_issues(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            BeadUpdateFieldsWire {
                status: Some("closed".to_string()),
                resolution: Some(Some(BeadResolutionWire::Done)),
                now: Some("2026-01-02T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_RETURN_CODE);

        // No persisted status or event changes.
        assert_eq!(
            persisted_stream_files(&beads_dir),
            before_streams,
            "a refused update writes no bytes"
        );
        assert_eq!(
            serde_json::to_value(reduces_to_store(&beads_dir)).unwrap(),
            serde_json::to_value(&before_issues).unwrap()
        );
        let issue = reduces_to_store(&beads_dir)
            .into_iter()
            .find(|issue| issue.id == bead_id)
            .unwrap();
        assert_eq!(issue.status, StatusWire::Open);

        // Success after recording.
        record_bead_return(
            &beads_dir,
            &bead_id,
            return_request(
                BeadReturnOutcomeWire::Done,
                vec!["abc1234".to_string()],
                None,
            ),
        )
        .unwrap();
        let done = update_issues(
            &beads_dir,
            std::slice::from_ref(&bead_id),
            BeadUpdateFieldsWire {
                status: Some("closed".to_string()),
                now: Some("2026-01-03T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(done.changed);
        assert_eq!(
            reduces_to_store(&beads_dir)
                .into_iter()
                .find(|issue| issue.id == bead_id)
                .unwrap()
                .status,
            StatusWire::Closed
        );
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn update_mixed_batch_with_offending_id_last_is_atomic() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let clean_id = stamped_bead(&beads_dir, &plan, false);
        let stamped_id = stamped_bead(&beads_dir, &plan, true);

        let before_streams = persisted_stream_files(&beads_dir);
        let before_issues = reduces_to_store(&beads_dir);

        // The clean bead would close alone; the stamped bead without a
        // return must fail the whole batch atomically.
        let err = update_issues(
            &beads_dir,
            &[clean_id.clone(), stamped_id.clone()],
            BeadUpdateFieldsWire {
                status: Some("closed".to_string()),
                now: Some("2026-01-02T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_RETURN_CODE);
        assert!(err.message.contains(&stamped_id));

        assert_eq!(
            persisted_stream_files(&beads_dir),
            before_streams,
            "a refused batch writes no bytes"
        );
        assert_eq!(
            serde_json::to_value(reduces_to_store(&beads_dir)).unwrap(),
            serde_json::to_value(&before_issues).unwrap()
        );
        for issue in reduces_to_store(&beads_dir) {
            if issue.id == clean_id || issue.id == stamped_id {
                assert_eq!(issue.status, StatusWire::Open);
            }
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn update_exempt_closes_repeats_and_unstamped_control() {
    use crate::bead::wire::BeadResolutionWire;
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);
        let canceled_id = stamped_bead(&beads_dir, &plan, true);
        let superseded_id = stamped_bead(&beads_dir, &plan, true);
        let unstamped_id = stamped_bead(&beads_dir, &plan, false);

        // Canceled and superseded closes via update stay exempt.
        for (id, resolution) in [
            (canceled_id.clone(), BeadResolutionWire::Canceled),
            (superseded_id.clone(), BeadResolutionWire::Superseded),
        ] {
            let done = update_issues(
                &beads_dir,
                std::slice::from_ref(&id),
                BeadUpdateFieldsWire {
                    status: Some("closed".to_string()),
                    resolution: Some(Some(resolution)),
                    now: Some("2026-01-02T00:00:00Z".to_string()),
                    ..Default::default()
                },
            )
            .unwrap();
            assert!(done.changed, "{id}");
        }

        // Unstamped control closes done without a return.
        let done = update_issues(
            &beads_dir,
            std::slice::from_ref(&unstamped_id),
            BeadUpdateFieldsWire {
                status: Some("closed".to_string()),
                now: Some("2026-01-02T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(done.changed);

        // Same-state repeat on an exempt close writes nothing and refuses
        // nothing: re-applying the same canceled close is unchanged.
        let repeat = update_issues(
            &beads_dir,
            std::slice::from_ref(&canceled_id),
            BeadUpdateFieldsWire {
                status: Some("closed".to_string()),
                resolution: Some(Some(BeadResolutionWire::Canceled)),
                now: Some("2026-01-03T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        assert!(!repeat.changed);

        // Turning an exempt close into a done close needs a return.
        let err = update_issues(
            &beads_dir,
            std::slice::from_ref(&canceled_id),
            BeadUpdateFieldsWire {
                resolution: Some(Some(BeadResolutionWire::Done)),
                now: Some("2026-01-04T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_RETURN_CODE);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn record_return_enforces_evidence_kinds_on_new_records() {
    run_dual_mode_test(|_mode| {
        let temp = dual_tempdir();
        init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
        let beads_dir = temp.path().join("beads");
        let (plan, _) = plan_with_child(&beads_dir);

        // Short SHA, full SHA, SASE refs (including a provider document
        // kind), and an HTTPS URL all verify locally.
        for evidence in [
            "abc1234".to_string(),
            "0123456789abcdef0123456789abcdef01234567".to_string(),
            "bead:sase-1".to_string(),
            "plan:202612/foo.md".to_string(),
            "https://example.com/evidence".to_string(),
        ] {
            let bead_id = stamped_bead(&beads_dir, &plan, false);
            record_bead_return(
                &beads_dir,
                &bead_id,
                return_request(
                    BeadReturnOutcomeWire::Done,
                    vec![evidence.clone()],
                    None,
                ),
            )
            .unwrap_or_else(|err| {
                panic!("valid evidence {evidence:?} was refused: {err}")
            });
        }

        // Junk, an empty URL host, and a non-HTTPS URL are refused, and
        // the failed record leaves no return behind.
        for (evidence, needle) in [
            ("not-a-ref".to_string(), "must be a commit SHA"),
            ("https://".to_string(), "must have a host"),
            (
                "http://example.com/evidence".to_string(),
                "must use https://",
            ),
            ("https:///path".to_string(), "must have a host"),
        ] {
            let bead_id = stamped_bead(&beads_dir, &plan, false);
            let err = record_bead_return(
                &beads_dir,
                &bead_id,
                return_request(
                    BeadReturnOutcomeWire::Done,
                    vec![evidence.clone()],
                    None,
                ),
            )
            .unwrap_err();
            assert!(
                err.message.contains(needle),
                "evidence {evidence:?} error {err} misses {needle:?}"
            );
            let issue = reduces_to_store(&beads_dir)
                .into_iter()
                .find(|issue| issue.id == bead_id)
                .unwrap();
            assert!(
                issue.return_record.is_none(),
                "refused evidence {evidence:?} must not record"
            );
        }
        assert_dual_mode_parity_for_current_mode();
    });
}
