//! A verified refusal settles the failed attempt and nothing else.

use super::*;
use AdmissionReasonCodeWire as Reason;
use AdmissionVerdictWire as Verdict;

fn refusal() -> LaunchRefusalWire {
    LaunchRefusalWire {
        project: "sase".to_owned(),
        request_id: "request-1".to_owned(),
        bead_id: "sase-task-1".to_owned(),
        proc_id: "proc-1".to_owned(),
    }
}

/// A submitted launch whose proc refused it before any agent started.
fn refused_input() -> AdmissionEvaluationInputWire {
    let mut input = eval_input();
    input.grants[0].state = LaunchGrantStateWire::Admitted;
    input.reservations = vec![reservation(ReservationStateWire::Submitted)];
    input.launch_refusals = vec![refusal()];
    input.daily_admitted = 1;
    input
}

#[track_caller]
fn assert_decision(
    input: &AdmissionEvaluationInputWire,
    verdict: Verdict,
    reason_code: Reason,
) {
    let got = decision(input, NOW);
    assert_eq!((got.verdict, got.reason_code), (verdict, reason_code));
}

fn add_blocker(input: &mut AdmissionEvaluationInputWire) {
    let mut blocker = issue("open");
    blocker.id = "sase-blocker-1".to_owned();
    let issues = &mut input.project_beads[0].issues;
    issues.push(blocker);
    issues[0]
        .dependencies
        .push(super::super::super::wire::DependencyWire {
            issue_id: "sase-task-1".to_owned(),
            depends_on_id: "sase-blocker-1".to_owned(),
            created_at: String::new(),
            created_by: String::new(),
        });
}

#[test]
fn refusal_retires_each_outstanding_attempt() {
    assert_decision(&refused_input(), Verdict::Retire, Reason::LaunchRefused);

    // A lost acknowledgement leaves the row reserved with its planned proc.
    let mut lost_ack = refused_input();
    lost_ack.reservations = vec![ReservationWire {
        acked_at: None,
        ..reservation(ReservationStateWire::Reserved)
    }];
    assert_decision(&lost_ack, Verdict::Retire, Reason::LaunchRefused);

    // A reused proc is acknowledged from the preparing phase.
    let mut reused = refused_input();
    reused.reservations[0].submit_phase = Some(SubmitPhaseWire::Preparing);
    assert_decision(&reused, Verdict::Retire, Reason::LaunchRefused);

    // A settlement that crashed after its release still has to retire.
    let mut released = refused_input();
    released.reservations = vec![reservation(ReservationStateWire::Released)];
    assert_decision(&released, Verdict::Retire, Reason::LaunchRefused);
}

#[test]
fn refusal_settles_before_blockers_sources_and_caps() {
    type Change = fn(&mut AdmissionEvaluationInputWire);
    let changes: [Change; 6] = [
        add_blocker,
        |input| input.source_reports.clear(),
        |input| input.source_reports[0].intake = SourceIntakeWire::Off,
        |input| input.source_reports[0].unreviewed = 8,
        |input| input.daily_admitted = 12,
        |input| input.tick_admitted = 5,
    ];
    for change in changes {
        let mut input = refused_input();
        change(&mut input);
        assert_decision(&input, Verdict::Retire, Reason::LaunchRefused);
        // Without the fact the same input still waits.
        input.launch_refusals.clear();
        assert_ne!(decision(&input, NOW).verdict, Verdict::Retire);
    }
}

#[test]
fn pause_and_a_missing_bead_still_hold_a_refused_attempt() {
    let mut paused = refused_input();
    paused.paused = true;
    assert_decision(&paused, Verdict::Hold, Reason::Paused);

    let mut missing = refused_input();
    missing.project_beads.clear();
    assert_decision(&missing, Verdict::Hold, Reason::BeadUnknown);
}

#[test]
fn every_launch_proof_wins_over_a_refusal() {
    let mut in_progress = refused_input();
    in_progress.project_beads[0].issues[0].status = StatusWire::InProgress;
    assert_decision(&in_progress, Verdict::Retire, Reason::LaunchProven);

    for (live, done) in [(true, false), (false, true)] {
        let mut proven = refused_input();
        proven.launch_proofs = vec![LaunchProofWire {
            project: "sase".to_owned(),
            bead_id: "sase-task-1".to_owned(),
            live_agent_named_bead: live,
            done_marker_exists: done,
        }];
        assert_decision(&proven, Verdict::Retire, Reason::LaunchProven);
    }

    let mut marked = refused_input();
    marked.reservations = vec![reservation(ReservationStateWire::Launched)];
    assert_decision(&marked, Verdict::Retire, Reason::LaunchProven);
}

#[test]
fn only_the_exact_attempt_is_refused() {
    type Change = fn(&mut LaunchRefusalWire);
    let changes: [Change; 4] = [
        |refusal| refusal.project = "other".to_owned(),
        |refusal| refusal.request_id = "request-2".to_owned(),
        |refusal| refusal.bead_id = "sase-task-2".to_owned(),
        |refusal| refusal.proc_id = "proc-2".to_owned(),
    ];
    for change in changes {
        let mut input = refused_input();
        change(&mut input.launch_refusals[0]);
        assert_decision(&input, Verdict::Hold, Reason::LaunchUnproven);
    }

    for proc_id in [None, Some(String::new()), Some(" ".to_owned())] {
        let mut input = refused_input();
        input.launch_refusals[0].proc_id = proc_id.clone().unwrap_or_default();
        input.reservations[0].proc_id = proc_id;
        assert_decision(&input, Verdict::Hold, Reason::LaunchUnproven);
    }

    let mut unknown_phase = refused_input();
    unknown_phase.reservations = vec![ReservationWire {
        submit_phase: None,
        ..reservation(ReservationStateWire::Reserved)
    }];
    assert_decision(&unknown_phase, Verdict::Hold, Reason::LaunchUnproven);
}

#[test]
fn settled_grants_and_closed_beads_keep_their_reason() {
    let mut retired = refused_input();
    retired.grants[0].state = LaunchGrantStateWire::Retired;
    assert_decision(&retired, Verdict::Retire, Reason::Retired);

    let mut closed = refused_input();
    closed.project_beads[0].issues[0].status = StatusWire::Closed;
    assert_decision(&closed, Verdict::Retire, Reason::BeadNotOpen);
}

#[test]
fn input_without_refusals_still_parses() {
    let mut value = serde_json::to_value(refused_input()).unwrap();
    value.as_object_mut().unwrap().remove("launch_refusals");
    let input: AdmissionEvaluationInputWire =
        serde_json::from_value(value).unwrap();
    assert!(input.launch_refusals.is_empty());
    assert_decision(&input, Verdict::Hold, Reason::LaunchUnproven);
}

#[test]
fn settling_a_refusal_releases_then_retires_with_one_debit() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    approved_launch_grant(&path, &grant()).unwrap();
    approved_launch_reserve(&path, "sase", "request-1", "sase-task-1", NOW)
        .unwrap();
    approved_launch_mark_submitting(&path, "sase", "request-1", "proc-1")
        .unwrap();
    approved_launch_release(&path, "sase", "request-1").unwrap();

    let status = approved_launch_status(&path).unwrap();
    let mut input = refused_input();
    input.grants = status.grants;
    input.reservations = status.reservations;
    assert_decision(&input, Verdict::Retire, Reason::LaunchRefused);

    approved_launch_retire(&path, "sase", "request-1").unwrap();
    let status = approved_launch_status(&path).unwrap();
    assert_eq!(status.grants[0].state, LaunchGrantStateWire::Retired);
    assert_eq!(status.daily_counts[0].count, 1);
    assert!(approved_launch_reserve(
        &path,
        "sase",
        "request-1",
        "sase-task-1",
        NOW
    )
    .is_err());
}
