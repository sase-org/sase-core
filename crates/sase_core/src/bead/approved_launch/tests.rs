use super::*;
use serde_json::json;
use tempfile::tempdir;

mod launch_refusal;
mod submit_phase;

const NOW: i64 = 1_766_000_000;

fn grant() -> LaunchGrantWire {
    LaunchGrantWire {
        project: "sase".to_owned(),
        bead_id: "sase-task-1".to_owned(),
        request_id: "request-1".to_owned(),
        generation: 1,
        via: "bob-tag".to_owned(),
        by: "bridge:bob_sase".to_owned(),
        granted_at: NOW,
        state: LaunchGrantStateWire::Granted,
    }
}

fn issue(status: &str) -> IssueWire {
    serde_json::from_value(json!({
        "id": "sase-task-1",
        "title": "Task",
        "status": status,
        "issue_type": "task"
    }))
    .unwrap()
}

fn eval_input() -> AdmissionEvaluationInputWire {
    AdmissionEvaluationInputWire {
        grants: vec![grant()],
        project_beads: vec![AdmissionProjectBeadsWire {
            project: "sase".to_owned(),
            issues: vec![issue("open")],
        }],
        launch_proofs: vec![],
        launch_refusals: vec![],
        source_reports: vec![SourceReportWire {
            via: "bob-tag".to_owned(),
            intake: SourceIntakeWire::On,
            unreviewed: 0,
            observed_at: NOW,
        }],
        reservations: vec![],
        paused: false,
        daily_admitted: 0,
        tick_admitted: 0,
        config: AdmissionConfigWire {
            daily_cap: 12,
            tick_cap: 5,
            unreviewed_hold: 8,
            report_max_age_seconds: 600,
        },
    }
}

fn decision(
    input: &AdmissionEvaluationInputWire,
    now: i64,
) -> AdmissionDecisionWire {
    evaluate_admission(input, now).remove(0)
}

#[test]
fn evaluator_uses_first_failing_predicate_in_order() {
    let mut input = eval_input();
    input.paused = true;
    input.project_beads[0].issues[0].dependencies.push(
        super::super::wire::DependencyWire {
            issue_id: "sase-task-1".to_owned(),
            depends_on_id: "sase-blocker-1".to_owned(),
            created_at: String::new(),
            created_by: String::new(),
        },
    );
    input.project_beads[0].issues.push(
        serde_json::from_value(json!({
            "id": "sase-blocker-1",
            "title": "Blocker",
            "status": "open",
            "issue_type": "task"
        }))
        .unwrap(),
    );
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::Paused
    );

    input.paused = false;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::Blocked
    );
    assert_eq!(
        decision(&input, NOW).reason_text,
        "waiting on sase-blocker-1"
    );

    input.project_beads[0].issues[0].dependencies.clear();
    input.source_reports.clear();
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::SourceUnknown
    );

    input.source_reports = vec![SourceReportWire {
        via: "bob-tag".to_owned(),
        intake: SourceIntakeWire::On,
        unreviewed: 0,
        observed_at: NOW - 601,
    }];
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::SourceUnknown
    );

    input.source_reports[0].observed_at = NOW;
    input.source_reports[0].intake = SourceIntakeWire::Off;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::SourcePaused
    );
    input.source_reports[0].intake = SourceIntakeWire::Tripped;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::SourceTripped
    );

    input.source_reports[0].intake = SourceIntakeWire::On;
    input.source_reports[0].unreviewed = 8;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::ReviewBacklog
    );

    input.source_reports[0].unreviewed = 0;
    input.daily_admitted = 12;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::DailyCap
    );
    input.daily_admitted = 0;
    input.tick_admitted = 5;
    assert_eq!(decision(&input, NOW).verdict, AdmissionVerdictWire::Defer);

    input.tick_admitted = 0;
    input.reservations.push(ReservationWire {
        project: "sase".to_owned(),
        request_id: "request-1".to_owned(),
        bead_id: "sase-task-1".to_owned(),
        state: ReservationStateWire::Reserved,
        submit_phase: None,
        proc_id: None,
        acked_at: None,
        reserved_at: NOW,
        admitted_day: "2025-12-24".to_owned(),
    });
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::LaunchUnproven
    );
}

#[test]
fn evaluator_retires_non_open_or_proven_grants_and_admits_clean_requests() {
    let mut input = eval_input();
    assert_eq!(decision(&input, NOW).verdict, AdmissionVerdictWire::Admit);

    input.project_beads[0].issues[0].status = StatusWire::InProgress;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );
    input.project_beads[0].issues[0].status = StatusWire::Closed;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );

    input.project_beads[0].issues.clear();
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadUnknown
    );

    input.project_beads[0].issues.push(issue("open"));
    input.launch_proofs.push(LaunchProofWire {
        project: "sase".to_owned(),
        bead_id: "sase-task-1".to_owned(),
        live_agent_named_bead: true,
        done_marker_exists: false,
    });
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::LaunchProven
    );

    input.launch_proofs.clear();
    input.grants[0].state = LaunchGrantStateWire::Admitted;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::LaunchUnproven
    );
}

fn reservation(state: ReservationStateWire) -> ReservationWire {
    ReservationWire {
        project: "sase".to_owned(),
        request_id: "request-1".to_owned(),
        bead_id: "sase-task-1".to_owned(),
        state,
        submit_phase: Some(SubmitPhaseWire::Submitting),
        proc_id: Some("proc-1".to_owned()),
        acked_at: Some(NOW),
        reserved_at: NOW,
        admitted_day: "2025-12-24".to_owned(),
    }
}

#[test]
fn evaluator_proves_in_progress_reservations_without_inferring_closure() {
    use super::super::wire::BeadResolutionWire;

    let mut input = eval_input();
    input.project_beads[0].issues[0].status = StatusWire::InProgress;
    for state in [
        ReservationStateWire::Reserved,
        ReservationStateWire::Submitted,
        ReservationStateWire::Launched,
    ] {
        input.reservations = vec![reservation(state.clone())];
        let got = decision(&input, NOW);
        assert_eq!(got.verdict, AdmissionVerdictWire::Retire, "{state:?}");
        assert_eq!(
            got.reason_code,
            AdmissionReasonCodeWire::LaunchProven,
            "{state:?}"
        );
    }

    input.reservations = vec![reservation(ReservationStateWire::Submitted)];
    input.launch_proofs.push(LaunchProofWire {
        project: "sase".to_owned(),
        bead_id: "sase-task-1".to_owned(),
        live_agent_named_bead: true,
        done_marker_exists: false,
    });
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::LaunchProven
    );

    input.launch_proofs.clear();
    input.reservations.clear();
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );

    input.reservations = vec![reservation(ReservationStateWire::Released)];
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::ReservationReleased
    );

    input.reservations = vec![reservation(ReservationStateWire::Submitted)];
    input.paused = true;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::Paused
    );
    input.paused = false;

    input.project_beads[0].issues[0].status = StatusWire::Closed;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );
    input.launch_proofs.push(LaunchProofWire {
        project: "sase".to_owned(),
        bead_id: "sase-task-1".to_owned(),
        live_agent_named_bead: true,
        done_marker_exists: false,
    });
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::LaunchProven
    );
    input.reservations.clear();
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );
    input.launch_proofs.clear();

    input.reservations = vec![reservation(ReservationStateWire::Submitted)];
    input.project_beads[0].issues[0].status = StatusWire::Ready;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );
    input.project_beads[0].issues[0].status = StatusWire::Closed;
    input.project_beads[0].issues[0].resolution =
        Some(BeadResolutionWire::Canceled);
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );

    input.project_beads[0].issues[0].resolution = None;
    input.project_beads[0].issues[0].status = StatusWire::InProgress;
    let mut foreign_request = reservation(ReservationStateWire::Submitted);
    foreign_request.request_id = "request-other".to_owned();
    input.reservations = vec![foreign_request];
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );
    let mut foreign_project = reservation(ReservationStateWire::Submitted);
    foreign_project.project = "other".to_owned();
    input.reservations = vec![foreign_project];
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );
    let mut foreign_bead = reservation(ReservationStateWire::Submitted);
    foreign_bead.bead_id = "sase-task-9".to_owned();
    input.reservations = vec![foreign_bead];
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );
    input.reservations.clear();
    input.launch_proofs.push(LaunchProofWire {
        project: "other".to_owned(),
        bead_id: "sase-task-1".to_owned(),
        live_agent_named_bead: true,
        done_marker_exists: false,
    });
    input.reservations = vec![reservation(ReservationStateWire::Submitted)];
    input.project_beads[0].issues[0].status = StatusWire::Closed;
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::BeadNotOpen
    );
}

#[test]
fn grant_and_reservation_are_idempotent_and_collisions_are_refused() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    let first = approved_launch_grant(&path, &grant()).unwrap();
    let retried = approved_launch_grant(&path, &grant()).unwrap();
    assert_eq!(first, retried);

    let mut collision = grant();
    collision.bead_id = "sase-task-2".to_owned();
    assert!(matches!(
        approved_launch_grant(&path, &collision),
        Err(ApprovedLaunchError::GrantCollision { .. })
    ));

    let reserved =
        approved_launch_reserve(&path, "sase", "request-1", "sase-task-1", NOW)
            .unwrap();
    assert_eq!(reserved.state, ReservationStateWire::Reserved);
    assert_eq!(
        approved_launch_reserve(
            &path,
            "sase",
            "request-1",
            "sase-task-1",
            NOW + 10,
        )
        .unwrap(),
        reserved
    );
    assert_eq!(
        approved_launch_status(&path).unwrap().daily_counts[0].count,
        1
    );
}

#[test]
fn pause_refuses_new_reservations_but_resume_allows_them() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    approved_launch_grant(&path, &grant()).unwrap();
    approved_launch_pause(&path, NOW).unwrap();
    assert!(matches!(
        approved_launch_reserve(&path, "sase", "request-1", "sase-task-1", NOW,),
        Err(ApprovedLaunchError::Paused)
    ));
    assert!(approved_launch_status(&path)
        .unwrap()
        .reservations
        .is_empty());

    approved_launch_resume(&path, NOW + 1).unwrap();
    let reservation = approved_launch_reserve(
        &path,
        "sase",
        "request-1",
        "sase-task-1",
        NOW + 2,
    )
    .unwrap();
    assert_eq!(reservation.state, ReservationStateWire::Reserved);
}

#[test]
fn unknown_submission_stays_reserved_until_proof_or_explicit_release() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    approved_launch_grant(&path, &grant()).unwrap();
    let reserved =
        approved_launch_reserve(&path, "sase", "request-1", "sase-task-1", NOW)
            .unwrap();

    // A status read after reopening the database still shows the durable
    // reservation, and retrying reserve cannot resubmit or increment again.
    let reopened = approved_launch_status(&path).unwrap();
    assert_eq!(reopened.reservations, vec![reserved.clone()]);
    assert_eq!(
        approved_launch_reserve(
            &path,
            "sase",
            "request-1",
            "sase-task-1",
            NOW + 50,
        )
        .unwrap(),
        reserved
    );
    assert_eq!(
        approved_launch_status(&path).unwrap().daily_counts[0].count,
        1
    );

    let submitted = approved_launch_mark_submitted(
        &path,
        "sase",
        "request-1",
        "proc-1",
        NOW + 2,
    )
    .unwrap();
    assert_eq!(submitted.state, ReservationStateWire::Submitted);
    let launched = approved_launch_mark_launched(
        &path,
        "sase",
        "request-1",
        Some("proc-1"),
        None,
    )
    .unwrap();
    assert_eq!(launched.state, ReservationStateWire::Launched);
    assert!(matches!(
        approved_launch_release(&path, "sase", "request-1"),
        Err(ApprovedLaunchError::Transition(_))
    ));
}

#[test]
fn admission_counts_use_new_york_midnight_and_survive_reopen() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    let before_midnight = 1_767_243_599; // 2026-01-01 04:59:59 UTC
    let after_midnight = before_midnight + 1;
    assert_eq!(new_york_day(before_midnight).unwrap(), "2025-12-31");
    assert_eq!(new_york_day(after_midnight).unwrap(), "2026-01-01");

    approved_launch_grant(&path, &grant()).unwrap();
    approved_launch_reserve(
        &path,
        "sase",
        "request-1",
        "sase-task-1",
        before_midnight,
    )
    .unwrap();
    let mut second = grant();
    second.request_id = "request-2".to_owned();
    second.bead_id = "sase-task-2".to_owned();
    approved_launch_grant(&path, &second).unwrap();
    approved_launch_reserve(
        &path,
        "sase",
        "request-2",
        "sase-task-2",
        after_midnight,
    )
    .unwrap();

    let status = approved_launch_status(&path).unwrap();
    assert_eq!(
        status.daily_counts,
        vec![
            DailyAdmissionCountWire {
                day: "2025-12-31".to_owned(),
                count: 1,
            },
            DailyAdmissionCountWire {
                day: "2026-01-01".to_owned(),
                count: 1,
            },
        ]
    );
}

#[test]
fn source_reports_are_monotonic_and_missing_or_stale_reports_hold() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    let fresh = SourceReportWire {
        via: "bob-tag".to_owned(),
        intake: SourceIntakeWire::On,
        unreviewed: 0,
        observed_at: NOW,
    };
    approved_launch_report_source(&path, &fresh).unwrap();
    let stale_retry = SourceReportWire {
        observed_at: NOW - 1,
        intake: SourceIntakeWire::Off,
        ..fresh.clone()
    };
    assert_eq!(
        approved_launch_report_source(&path, &stale_retry).unwrap(),
        fresh
    );
    assert_eq!(
        approved_launch_status(&path).unwrap().source_reports,
        vec![fresh]
    );

    let mut input = eval_input();
    input.source_reports.clear();
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::SourceUnknown
    );
    input.source_reports.push(SourceReportWire {
        via: "bob-tag".to_owned(),
        intake: SourceIntakeWire::On,
        unreviewed: 0,
        observed_at: NOW - 601,
    });
    assert_eq!(
        decision(&input, NOW).reason_code,
        AdmissionReasonCodeWire::SourceUnknown
    );
}
