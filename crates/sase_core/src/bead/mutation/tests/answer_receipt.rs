//! The answer requirement: the create-time stamp, the receipt on a return,
//! and the three paths that can close a bead as `done`.

use super::super::*;
use super::support::*;
use crate::bead::wire::BeadResolutionWire;
use crate::bead::wire::BeadReturnOutcomeWire;
use crate::bead::wire::IssueTypeWire;
use crate::bead::wire::IssueWire;
use crate::bead::wire::PhaseSizeWire;
use crate::bead::wire::StatusWire;
use crate::bead::wire::BEAD_CLOSE_REQUIRES_ANSWER_CODE;
use crate::bead::wire::BEAD_CLOSE_REQUIRES_RETURN_CODE;
use std::path::Path;
use std::path::PathBuf;

const FIRST: &str =
    "sha256:1111111111111111111111111111111111111111111111111111111111111111";
const SECOND: &str =
    "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

fn store() -> (tempfile::TempDir, PathBuf) {
    let temp = dual_tempdir();
    init_store(temp.path(), "beads", "sase", "owner@example.com").unwrap();
    let beads_dir = temp.path().join("beads");
    (temp, beads_dir)
}

/// A task that requires an answer and rolls up from delegated plan children.
fn question(beads_dir: &Path, close_requires_return: bool) -> String {
    create_issue(
        beads_dir,
        BeadCreateRequestWire {
            title: "Question".to_string(),
            issue_type: IssueTypeWire::Task,
            size: Some(PhaseSizeWire::Small),
            task_type: Some("bug".to_string()),
            close_requires_return: Some(close_requires_return)
                .filter(|value| *value),
            close_requires_answer: Some(true),
            close_on_delegated_child: Some(true),
            now: Some("2026-01-01T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
    .id
}

fn record(
    beads_dir: &Path,
    bead_id: &str,
    outcome: BeadReturnOutcomeWire,
    answer_digest: Option<&str>,
) -> IssueWire {
    record_bead_return(
        beads_dir,
        bead_id,
        BeadRecordReturnRequestWire {
            outcome,
            summary: "Answered".to_string(),
            verify: "Read the answer".to_string(),
            no_evidence: Some("The answer is the evidence".to_string()),
            answer_digest: answer_digest.map(str::to_string),
            recorded_by: Some("worker".to_string()),
            now: Some("2026-01-02T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
}

fn close(
    beads_dir: &Path,
    bead_id: &str,
    resolution: BeadResolutionWire,
) -> Result<BeadMutationOutcomeWire, crate::bead::wire::BeadError> {
    close_issues(
        beads_dir,
        &[bead_id.to_string()],
        Some("finished".to_string()),
        Some(resolution),
        false,
        Some("2026-01-03T00:00:00Z".to_string()),
    )
}

fn update_closed(
    beads_dir: &Path,
    bead_id: &str,
) -> Result<BeadMutationOutcomeWire, crate::bead::wire::BeadError> {
    update_issues(
        beads_dir,
        &[bead_id.to_string()],
        BeadUpdateFieldsWire {
            status: Some("closed".to_string()),
            now: Some("2026-01-03T00:00:00Z".to_string()),
            ..Default::default()
        },
    )
}

/// Close a delegated plan child of `parent_id`, then return the parent.
fn close_plan_child(beads_dir: &Path, parent_id: &str) -> IssueWire {
    let child = create_issue(
        beads_dir,
        BeadCreateRequestWire {
            title: "Child plan".to_string(),
            issue_type: IssueTypeWire::Plan,
            parent_id: Some(parent_id.to_string()),
            now: Some("2026-01-01T00:01:00Z".to_string()),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
    .id;
    close(beads_dir, &child, BeadResolutionWire::Done).unwrap();
    replayed(beads_dir, parent_id)
}

/// The bead as its persisted events reduce it.
fn replayed(beads_dir: &Path, bead_id: &str) -> IssueWire {
    reduces_to_store(beads_dir)
        .into_iter()
        .find(|issue| issue.id == bead_id)
        .unwrap()
}

fn receipt(issue: &IssueWire) -> Option<&str> {
    issue.return_record.as_ref()?.answer_digest.as_deref()
}

#[test]
fn ordinary_close_needs_a_receipt() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let bead_id = question(&beads_dir, false);
        let before = persisted_stream_files(&beads_dir);

        let err =
            close(&beads_dir, &bead_id, BeadResolutionWire::Done).unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_ANSWER_CODE);
        assert!(err.message.contains(&format!(
            "cannot done-close {bead_id} without an answer"
        )));
        assert!(err.message.contains("answer command in its description"));
        assert_eq!(persisted_stream_files(&beads_dir), before);

        // A done return on its own does not say the question was answered.
        record(&beads_dir, &bead_id, BeadReturnOutcomeWire::Done, None);
        let err =
            close(&beads_dir, &bead_id, BeadResolutionWire::Done).unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_ANSWER_CODE);

        record(
            &beads_dir,
            &bead_id,
            BeadReturnOutcomeWire::Done,
            Some(FIRST),
        );
        close(&beads_dir, &bead_id, BeadResolutionWire::Done).unwrap();
        let closed = replayed(&beads_dir, &bead_id);
        assert_eq!(closed.status, StatusWire::Closed);
        assert_eq!(receipt(&closed), Some(FIRST));
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn update_to_closed_needs_a_receipt() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let bead_id = question(&beads_dir, false);
        record(&beads_dir, &bead_id, BeadReturnOutcomeWire::Done, None);
        let before = persisted_stream_files(&beads_dir);

        let err = update_closed(&beads_dir, &bead_id).unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_ANSWER_CODE);
        assert_eq!(persisted_stream_files(&beads_dir), before);

        record(
            &beads_dir,
            &bead_id,
            BeadReturnOutcomeWire::Done,
            Some(FIRST),
        );
        update_closed(&beads_dir, &bead_id).unwrap();
        assert_eq!(replayed(&beads_dir, &bead_id).status, StatusWire::Closed);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn delegated_close_without_a_receipt_is_withheld() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let unanswered = question(&beads_dir, true);
        record(&beads_dir, &unanswered, BeadReturnOutcomeWire::Done, None);
        let parent = close_plan_child(&beads_dir, &unanswered);
        assert_eq!(parent.status, StatusWire::Open);
        assert_eq!(parent.notes.len(), 1);
        let note = &parent.notes[0].text;
        assert!(note.starts_with("Delegated close withheld"), "{note}");
        assert!(note.contains("it requires an answer"), "{note}");

        let answered = question(&beads_dir, true);
        record(
            &beads_dir,
            &answered,
            BeadReturnOutcomeWire::Done,
            Some(FIRST),
        );
        let parent = close_plan_child(&beads_dir, &answered);
        assert_eq!(parent.status, StatusWire::Closed);
        assert_eq!(parent.resolution, Some(BeadResolutionWire::Done));
        assert!(parent.notes.is_empty());
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn partial_and_declined_returns_pass_every_path_without_a_receipt() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        for outcome in [
            BeadReturnOutcomeWire::Partial,
            BeadReturnOutcomeWire::Declined,
        ] {
            let closed = question(&beads_dir, true);
            record(&beads_dir, &closed, outcome.clone(), None);
            close(&beads_dir, &closed, BeadResolutionWire::Done).unwrap();

            let updated = question(&beads_dir, true);
            record(&beads_dir, &updated, outcome.clone(), None);
            update_closed(&beads_dir, &updated).unwrap();

            let delegated = question(&beads_dir, true);
            record(&beads_dir, &delegated, outcome, None);
            let parent = close_plan_child(&beads_dir, &delegated);
            assert_eq!(parent.status, StatusWire::Closed);
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn canceled_and_superseded_closes_ask_for_nothing() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        for resolution in
            [BeadResolutionWire::Canceled, BeadResolutionWire::Superseded]
        {
            let bead_id = question(&beads_dir, true);
            close(&beads_dir, &bead_id, resolution).unwrap();
        }
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_missing_answer_is_reported_ahead_of_a_missing_return() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let bead_id = question(&beads_dir, true);
        let err =
            close(&beads_dir, &bead_id, BeadResolutionWire::Done).unwrap_err();
        assert_eq!(err.kind, BEAD_CLOSE_REQUIRES_ANSWER_CODE);
        assert_ne!(err.kind, BEAD_CLOSE_REQUIRES_RETURN_CODE);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_later_return_keeps_the_receipt_unless_it_brings_one() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let bead_id = question(&beads_dir, true);
        for (sent, kept) in [
            (Some(FIRST), FIRST),
            (None, FIRST),
            (Some(SECOND), SECOND),
            (None, SECOND),
        ] {
            let live =
                record(&beads_dir, &bead_id, BeadReturnOutcomeWire::Done, sent);
            assert_eq!(receipt(&live), Some(kept));
            assert_eq!(live, replayed(&beads_dir, &bead_id));
        }
        close(&beads_dir, &bead_id, BeadResolutionWire::Done).unwrap();
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_receipt_must_be_a_digest_and_is_never_echoed() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let bead_id = question(&beads_dir, false);
        let before = persisted_stream_files(&beads_dir);
        for bad in [
            "Run the pair command on athena.".to_string(),
            "sha256:".to_string(),
            "sha256:1111".to_string(),
            FIRST.replace("sha256:", ""),
            FIRST.replace("sha256:", "sha512:"),
            SECOND.to_uppercase().replace("SHA256:", "sha256:"),
            format!("{FIRST}1"),
        ] {
            let err = record_bead_return(
                &beads_dir,
                &bead_id,
                BeadRecordReturnRequestWire {
                    summary: "Answered".to_string(),
                    verify: "Read the answer".to_string(),
                    no_evidence: Some("reason".to_string()),
                    answer_digest: Some(bad.clone()),
                    ..Default::default()
                },
            )
            .unwrap_err();
            assert_eq!(err.kind, "validation", "{bad}");
            assert!(err.message.contains("answer_digest"), "{bad}");
            assert!(!err.message.contains("athena"), "{}", err.message);
        }
        assert_eq!(persisted_stream_files(&beads_dir), before);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn unset_answer_fields_stay_off_the_wire() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir) = store();
        let plain = create_issue(
            &beads_dir,
            BeadCreateRequestWire {
                title: "Plain".to_string(),
                issue_type: IssueTypeWire::Task,
                size: Some(PhaseSizeWire::Small),
                task_type: Some("bug".to_string()),
                now: Some("2026-01-01T00:00:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap()
        .issue
        .unwrap()
        .id;
        record(&beads_dir, &plain, BeadReturnOutcomeWire::Done, None);
        for file in persisted_stream_files(&beads_dir).into_values() {
            let text = String::from_utf8(file.bytes).unwrap();
            assert!(!text.contains("close_requires_answer"), "{text}");
            assert!(!text.contains("answer_digest"), "{text}");
        }
        close(&beads_dir, &plain, BeadResolutionWire::Done).unwrap();

        let asked = question(&beads_dir, false);
        let value = serde_json::to_value(replayed(&beads_dir, &asked)).unwrap();
        assert_eq!(value["close_requires_answer"], true);
        assert_dual_mode_parity_for_current_mode();
    });
}
