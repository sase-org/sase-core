//! Submit progress: the v1 migration, phase transitions, and resumption.

use std::path::PathBuf;
use std::sync::{Arc, Barrier};

use super::*;

/// The version 1 journal schema, frozen as released.
const V1_SCHEMA: &str = "
    CREATE TABLE grants (
        project TEXT NOT NULL,
        bead_id TEXT NOT NULL,
        request_id TEXT NOT NULL,
        generation INTEGER NOT NULL,
        via TEXT NOT NULL,
        by_identity TEXT NOT NULL,
        granted_at INTEGER NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('granted','admitted','retired','revoked')),
        PRIMARY KEY(project, request_id)
    );
    CREATE INDEX grants_order ON grants(granted_at);
    CREATE TABLE source_reports (
        via TEXT PRIMARY KEY,
        intake TEXT NOT NULL CHECK (intake IN ('on','off','tripped')),
        unreviewed INTEGER NOT NULL,
        observed_at INTEGER NOT NULL
    );
    CREATE TABLE reservations (
        project TEXT NOT NULL,
        request_id TEXT NOT NULL,
        bead_id TEXT NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('reserved','submitted','launched','released')),
        proc_id TEXT,
        acked_at INTEGER,
        reserved_at INTEGER NOT NULL,
        admitted_day TEXT NOT NULL,
        PRIMARY KEY(project, request_id),
        FOREIGN KEY(project, request_id) REFERENCES grants(project, request_id)
    );
    CREATE TABLE pause_state (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        paused INTEGER NOT NULL CHECK (paused IN (0,1)),
        updated_at INTEGER NOT NULL
    );
    CREATE TABLE daily_counts (
        day TEXT PRIMARY KEY,
        count INTEGER NOT NULL CHECK (count >= 0)
    );
    PRAGMA user_version = 1;";

/// Requests 1-4 hold one reservation per state; request 5 is only granted.
const V1_ROWS: &str = "
    INSERT INTO grants VALUES
        ('sase','sase-task-1','request-1',1,'bob-tag','bridge:bob_sase',1766000001,'admitted'),
        ('sase','sase-task-2','request-2',1,'bob-tag','bridge:bob_sase',1766000002,'admitted'),
        ('sase','sase-task-3','request-3',2,'bob-tag','bridge:bob_sase',1766000003,'retired'),
        ('sase','sase-task-4','request-4',1,'bob-tag','bridge:bob_sase',1766000004,'revoked'),
        ('sase','sase-task-5','request-5',1,'manual','human:bryan',1766000005,'granted');
    INSERT INTO source_reports VALUES ('bob-tag','on',3,1766000006);
    INSERT INTO reservations VALUES
        ('sase','request-1','sase-task-1','reserved',NULL,NULL,1766000011,'2025-12-17'),
        ('sase','request-2','sase-task-2','submitted','proc-2',1766000022,1766000012,'2025-12-17'),
        ('sase','request-3','sase-task-3','launched','proc-3',1766000023,1766000013,'2025-12-17'),
        ('sase','request-4','sase-task-4','released',NULL,NULL,1766000014,'2025-12-17');
    INSERT INTO pause_state VALUES (1,0,1766000007);
    INSERT INTO daily_counts VALUES ('2025-12-17',4);";

fn write_v1_journal(path: &Path) {
    let conn = Connection::open(path).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    conn.execute_batch(V1_SCHEMA).unwrap();
    conn.execute_batch(V1_ROWS).unwrap();
}

fn user_version(path: &Path) -> u32 {
    Connection::open(path)
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap()
}

/// A temporary journal with one granted request.
fn granted_journal() -> (tempfile::TempDir, PathBuf) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    approved_launch_grant(&path, &grant()).unwrap();
    (dir, path)
}

fn reserve(path: &Path) -> ReservationWire {
    approved_launch_reserve(path, "sase", "request-1", "sase-task-1", NOW)
        .unwrap()
}

fn mark_submitting(
    path: &Path,
    proc_id: &str,
) -> Result<ReservationWire, ApprovedLaunchError> {
    approved_launch_mark_submitting(path, "sase", "request-1", proc_id)
}

fn mark_submitted(
    path: &Path,
    proc_id: &str,
) -> Result<ReservationWire, ApprovedLaunchError> {
    approved_launch_mark_submitted(path, "sase", "request-1", proc_id, NOW + 9)
}

fn stored_reservation(path: &Path) -> ReservationWire {
    approved_launch_status(path).unwrap().reservations.remove(0)
}

/// Evaluator input for a launch killed right after it was reserved at `NOW`.
fn resumable_input() -> AdmissionEvaluationInputWire {
    let mut input = eval_input();
    input.grants[0].state = LaunchGrantStateWire::Admitted;
    input.reservations = vec![ReservationWire {
        submit_phase: Some(SubmitPhaseWire::Preparing),
        proc_id: None,
        acked_at: None,
        ..reservation(ReservationStateWire::Reserved)
    }];
    input.daily_admitted = 1;
    input
}

fn proof(live: bool, done: bool) -> LaunchProofWire {
    LaunchProofWire {
        project: "sase".to_owned(),
        bead_id: "sase-task-1".to_owned(),
        live_agent_named_bead: live,
        done_marker_exists: done,
    }
}

#[track_caller]
fn assert_decision(
    input: &AdmissionEvaluationInputWire,
    now: i64,
    verdict: AdmissionVerdictWire,
    reason_code: AdmissionReasonCodeWire,
) {
    let got = decision(input, now);
    assert_eq!((got.verdict, got.reason_code), (verdict, reason_code));
}

#[test]
fn v1_journal_migrates_in_place_and_keeps_every_row() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    write_v1_journal(&path);

    let status = approved_launch_status(&path).unwrap();
    assert_eq!(status.schema_version, 2);
    assert_eq!(user_version(&path), 2);
    assert!(!status.paused);
    assert_eq!(
        status
            .grants
            .iter()
            .map(|grant| (grant.request_id.as_str(), grant.state.clone()))
            .collect::<Vec<_>>(),
        vec![
            ("request-1", LaunchGrantStateWire::Admitted),
            ("request-2", LaunchGrantStateWire::Admitted),
            ("request-3", LaunchGrantStateWire::Retired),
            ("request-4", LaunchGrantStateWire::Revoked),
            ("request-5", LaunchGrantStateWire::Granted),
        ]
    );
    assert_eq!(status.source_reports[0].unreviewed, 3);
    assert_eq!(status.daily_counts[0].count, 4);
    let expected =
        |number: i64, state, proc_id: Option<&str>, acked_at| ReservationWire {
            project: "sase".to_owned(),
            request_id: format!("request-{number}"),
            bead_id: format!("sase-task-{number}"),
            state,
            submit_phase: None,
            proc_id: proc_id.map(str::to_owned),
            acked_at,
            reserved_at: NOW + 10 + number,
            admitted_day: "2025-12-17".to_owned(),
        };
    assert_eq!(
        status.reservations,
        vec![
            expected(1, ReservationStateWire::Reserved, None, None),
            expected(
                2,
                ReservationStateWire::Submitted,
                Some("proc-2"),
                Some(NOW + 22)
            ),
            expected(
                3,
                ReservationStateWire::Launched,
                Some("proc-3"),
                Some(NOW + 23)
            ),
            expected(4, ReservationStateWire::Released, None, None),
        ]
    );

    // Reopening does not migrate again, and new reservations get a phase.
    assert_eq!(approved_launch_status(&path).unwrap(), status);
    let fresh = approved_launch_reserve(
        &path,
        "sase",
        "request-5",
        "sase-task-5",
        NOW + 30,
    )
    .unwrap();
    assert_eq!(fresh.submit_phase, Some(SubmitPhaseWire::Preparing));
}

#[test]
fn migrated_reservation_stays_sticky_but_accepts_an_acknowledgement() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    write_v1_journal(&path);

    // Replaying the reserve must not invent a phase for the old row.
    let replayed = reserve(&path);
    assert_eq!(replayed.submit_phase, None);
    assert!(matches!(
        mark_submitting(&path, "proc-1"),
        Err(ApprovedLaunchError::Transition(_))
    ));
    assert_eq!(stored_reservation(&path), replayed);

    let mut input = resumable_input();
    input.reservations = vec![replayed];
    assert_decision(
        &input,
        NOW + 12,
        AdmissionVerdictWire::Hold,
        AdmissionReasonCodeWire::LaunchUnproven,
    );

    let submitted = mark_submitted(&path, "proc-1").unwrap();
    assert_eq!(submitted.state, ReservationStateWire::Submitted);
    assert_eq!(submitted.submit_phase, None);
}

#[test]
fn concurrent_openers_migrate_a_v1_journal_once() {
    for _ in 0..20 {
        let dir = tempdir().unwrap();
        let path = dir.path().join("approved-launch.sqlite");
        write_v1_journal(&path);
        let barrier = Arc::new(Barrier::new(2));
        let openers: Vec<_> = (0..2)
            .map(|_| {
                let (path, barrier) = (path.clone(), Arc::clone(&barrier));
                std::thread::spawn(move || {
                    barrier.wait();
                    approved_launch_status(&path)
                })
            })
            .collect();
        for opener in openers {
            let status = opener.join().unwrap().unwrap();
            assert_eq!(status.reservations.len(), 4);
        }
        assert_eq!(user_version(&path), 2);
    }
}

#[test]
fn opener_that_waited_for_the_migration_rechecks_the_version() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("approved-launch.sqlite");
    write_v1_journal(&path);

    // Hold the write lock so the opener reads version 1, then waits.
    let migrator = Connection::open(&path).unwrap();
    migrator.execute_batch("BEGIN IMMEDIATE").unwrap();
    let opener = {
        let path = path.clone();
        std::thread::spawn(move || approved_launch_status(&path))
    };
    std::thread::sleep(Duration::from_millis(200));
    migrator
        .execute_batch(
            "ALTER TABLE reservations ADD COLUMN submit_phase TEXT;
             PRAGMA user_version = 2;
             COMMIT;",
        )
        .unwrap();
    let status = opener.join().unwrap().unwrap();
    assert_eq!(status.reservations.len(), 4);
}

#[test]
fn newer_journal_is_refused_and_left_alone() {
    let (_dir, path) = granted_journal();
    Connection::open(&path)
        .unwrap()
        .pragma_update(None, "user_version", 3)
        .unwrap();
    assert!(matches!(
        approved_launch_reserve(&path, "sase", "request-1", "sase-task-1", NOW),
        Err(ApprovedLaunchError::UnsupportedSchema(3))
    ));
    assert_eq!(user_version(&path), 3);
}

#[test]
fn submit_phase_advances_once_and_replays_are_no_ops() {
    let (_dir, path) = granted_journal();
    let reserved = reserve(&path);
    assert_eq!(reserved.submit_phase, Some(SubmitPhaseWire::Preparing));
    assert_eq!(reserved.proc_id, None);
    assert_eq!(stored_reservation(&path), reserved);

    let submitting = mark_submitting(&path, "proc-1").unwrap();
    assert_eq!(
        submitting,
        ReservationWire {
            submit_phase: Some(SubmitPhaseWire::Submitting),
            proc_id: Some("proc-1".to_owned()),
            ..reserved
        }
    );
    assert_eq!(mark_submitting(&path, "proc-1").unwrap(), submitting);
    assert_eq!(stored_reservation(&path), submitting);

    // Replaying the reserve neither rewinds the phase nor debits again.
    assert_eq!(reserve(&path), submitting);
    assert_eq!(
        approved_launch_status(&path).unwrap().daily_counts[0].count,
        1
    );

    let submitted = mark_submitted(&path, "proc-1").unwrap();
    assert_eq!(submitted.state, ReservationStateWire::Submitted);
    assert_eq!(submitted.submit_phase, Some(SubmitPhaseWire::Submitting));
    assert_eq!(submitted.acked_at, Some(NOW + 9));
    assert_eq!(mark_submitted(&path, "proc-1").unwrap(), submitted);
}

#[test]
fn another_proc_id_is_refused_once_a_submit_is_recorded() {
    let (_dir, path) = granted_journal();
    reserve(&path);
    let submitting = mark_submitting(&path, "proc-1").unwrap();
    assert!(matches!(
        mark_submitting(&path, "proc-2"),
        Err(ApprovedLaunchError::Transition(_))
    ));
    assert!(matches!(
        mark_submitted(&path, "proc-2"),
        Err(ApprovedLaunchError::Transition(_))
    ));
    assert_eq!(stored_reservation(&path), submitting);
}

#[test]
fn reused_launch_is_acknowledged_without_a_submit() {
    let (_dir, path) = granted_journal();
    reserve(&path);
    let submitted = mark_submitted(&path, "proc-active").unwrap();
    assert_eq!(submitted.state, ReservationStateWire::Submitted);
    assert_eq!(submitted.submit_phase, Some(SubmitPhaseWire::Preparing));
    assert_eq!(submitted.proc_id.as_deref(), Some("proc-active"));
}

#[test]
fn mark_submitting_is_refused_while_paused_even_as_a_replay() {
    let (_dir, path) = granted_journal();
    let reserved = reserve(&path);
    approved_launch_pause(&path, NOW + 1).unwrap();
    assert!(matches!(
        mark_submitting(&path, "proc-1"),
        Err(ApprovedLaunchError::Paused)
    ));
    assert_eq!(stored_reservation(&path), reserved);

    approved_launch_resume(&path, NOW + 2).unwrap();
    let submitting = mark_submitting(&path, "proc-1").unwrap();
    approved_launch_pause(&path, NOW + 3).unwrap();
    assert!(matches!(
        mark_submitting(&path, "proc-1"),
        Err(ApprovedLaunchError::Paused)
    ));
    assert_eq!(stored_reservation(&path), submitting);
}

#[test]
fn mark_submitting_needs_a_reservation_and_a_valid_proc_id() {
    let (_dir, path) = granted_journal();
    assert!(matches!(
        mark_submitting(&path, "proc-1"),
        Err(ApprovedLaunchError::ReservationNotFound { .. })
    ));
    reserve(&path);
    assert!(matches!(
        mark_submitting(&path, " "),
        Err(ApprovedLaunchError::Validation(_))
    ));
}

#[test]
fn mark_submitting_is_refused_once_the_reservation_left_reserved() {
    type Settle = fn(&Path);
    let cases: [(&str, Settle); 3] = [
        ("submitted", |path| {
            mark_submitting(path, "proc-1").unwrap();
            mark_submitted(path, "proc-1").unwrap();
        }),
        ("launched", |path| {
            approved_launch_mark_launched(
                path,
                "sase",
                "request-1",
                Some("proc-1"),
                None,
            )
            .unwrap();
        }),
        ("released", |path| {
            approved_launch_release(path, "sase", "request-1").unwrap();
        }),
    ];
    for (state, settle) in cases {
        let (_dir, path) = granted_journal();
        reserve(&path);
        settle(&path);
        let before = stored_reservation(&path);
        assert_eq!(before.state.as_str(), state);
        assert!(
            matches!(
                mark_submitting(&path, "proc-1"),
                Err(ApprovedLaunchError::Transition(_))
            ),
            "{state}"
        );
        assert_eq!(stored_reservation(&path), before, "{state}");
    }
}

#[test]
fn mark_submitting_is_refused_when_the_grant_is_not_active() {
    for state in ["retired", "revoked"] {
        let (_dir, path) = granted_journal();
        let reserved = reserve(&path);
        // The API refuses to settle a grant under an open reservation, so
        // write the state directly to prove the check stands on its own.
        Connection::open(&path)
            .unwrap()
            .execute("UPDATE grants SET state = ?1", params![state])
            .unwrap();
        assert!(
            matches!(
                mark_submitting(&path, "proc-1"),
                Err(ApprovedLaunchError::Transition(_))
            ),
            "{state}"
        );
        assert_eq!(stored_reservation(&path), reserved, "{state}");
    }
}

#[test]
fn interrupted_launch_resumes_only_inside_the_window() {
    let mut input = resumable_input();
    for (age, resumes) in [
        (-1, false),
        (0, true),
        (65, true),
        (RESUMABLE_SUBMIT_WINDOW_SECONDS, true),
        (RESUMABLE_SUBMIT_WINDOW_SECONDS + 1, false),
    ] {
        let now = NOW + age;
        input.source_reports[0].observed_at = now;
        let got = decision(&input, now);
        let want = if resumes {
            (
                AdmissionVerdictWire::Admit,
                AdmissionReasonCodeWire::SubmitResumable,
            )
        } else {
            (
                AdmissionVerdictWire::Hold,
                AdmissionReasonCodeWire::LaunchUnproven,
            )
        };
        assert_eq!((got.verdict, got.reason_code), want, "age {age}");
    }
    assert_eq!(RESUMABLE_SUBMIT_WINDOW_SECONDS, 900);
}

#[test]
fn only_a_matching_preparing_reservation_resumes() {
    let hold = |change: fn(&mut ReservationWire)| {
        let mut input = resumable_input();
        change(&mut input.reservations[0]);
        assert_decision(
            &input,
            NOW,
            AdmissionVerdictWire::Hold,
            AdmissionReasonCodeWire::LaunchUnproven,
        );
    };
    hold(|reservation| {
        reservation.submit_phase = Some(SubmitPhaseWire::Submitting);
        reservation.proc_id = Some("proc-1".to_owned());
    });
    hold(|reservation| reservation.submit_phase = None);
    hold(|reservation| reservation.state = ReservationStateWire::Submitted);
    hold(|reservation| reservation.bead_id = "sase-task-9".to_owned());
    // Without its own reservation an admitted grant is simply unproven.
    hold(|reservation| reservation.request_id = "request-9".to_owned());
    hold(|reservation| reservation.project = "other".to_owned());

    let mut input = resumable_input();
    input.reservations[0].state = ReservationStateWire::Released;
    assert_decision(
        &input,
        NOW,
        AdmissionVerdictWire::Retire,
        AdmissionReasonCodeWire::ReservationReleased,
    );
}

#[test]
fn launch_proof_wins_over_resuming() {
    for (live, done) in [(true, false), (false, true)] {
        let mut input = resumable_input();
        input.launch_proofs = vec![proof(live, done)];
        assert_decision(
            &input,
            NOW,
            AdmissionVerdictWire::Retire,
            AdmissionReasonCodeWire::LaunchProven,
        );
    }

    // A proof row that proves nothing, or names another project, does not.
    let mut input = resumable_input();
    input.launch_proofs = vec![proof(false, false)];
    input.launch_proofs.push(LaunchProofWire {
        project: "other".to_owned(),
        ..proof(true, true)
    });
    assert_decision(
        &input,
        NOW,
        AdmissionVerdictWire::Admit,
        AdmissionReasonCodeWire::SubmitResumable,
    );
}

#[test]
fn resuming_skips_the_daily_cap_but_not_the_tick_cap() {
    let mut input = resumable_input();
    input.daily_admitted = input.config.daily_cap;
    assert_decision(
        &input,
        NOW,
        AdmissionVerdictWire::Admit,
        AdmissionReasonCodeWire::SubmitResumable,
    );

    input.tick_admitted = input.config.tick_cap;
    assert_decision(
        &input,
        NOW,
        AdmissionVerdictWire::Defer,
        AdmissionReasonCodeWire::TickCap,
    );

    // Any other reservation still meets the daily cap first.
    input.tick_admitted = 0;
    input.reservations[0].submit_phase = Some(SubmitPhaseWire::Submitting);
    assert_decision(
        &input,
        NOW,
        AdmissionVerdictWire::Hold,
        AdmissionReasonCodeWire::DailyCap,
    );
}

#[test]
fn every_earlier_predicate_wins_over_resuming() {
    use AdmissionReasonCodeWire as Reason;
    use AdmissionVerdictWire as Verdict;

    type Change = fn(&mut AdmissionEvaluationInputWire);
    let cases: [(Change, Verdict, Reason); 13] = [
        (
            |input| input.grants[0].state = LaunchGrantStateWire::Revoked,
            Verdict::Retire,
            Reason::Revoked,
        ),
        (
            |input| input.grants[0].state = LaunchGrantStateWire::Retired,
            Verdict::Retire,
            Reason::Retired,
        ),
        (|input| input.paused = true, Verdict::Hold, Reason::Paused),
        (
            |input| input.project_beads.clear(),
            Verdict::Hold,
            Reason::BeadUnknown,
        ),
        (
            |input| {
                input.project_beads[0].issues[0].status = StatusWire::InProgress
            },
            Verdict::Retire,
            Reason::LaunchProven,
        ),
        (
            |input| {
                input.project_beads[0].issues[0].status = StatusWire::Closed
            },
            Verdict::Retire,
            Reason::BeadNotOpen,
        ),
        (
            |input| input.project_beads[0].issues[0].status = StatusWire::Ready,
            Verdict::Retire,
            Reason::BeadNotOpen,
        ),
        (
            |input| {
                let mut blocker = issue("open");
                blocker.id = "sase-blocker-1".to_owned();
                let issues = &mut input.project_beads[0].issues;
                issues.push(blocker);
                issues[0].dependencies.push(
                    super::super::super::wire::DependencyWire {
                        issue_id: "sase-task-1".to_owned(),
                        depends_on_id: "sase-blocker-1".to_owned(),
                        created_at: String::new(),
                        created_by: String::new(),
                    },
                );
            },
            Verdict::Hold,
            Reason::Blocked,
        ),
        (
            |input| input.source_reports.clear(),
            Verdict::Hold,
            Reason::SourceUnknown,
        ),
        (
            |input| input.source_reports[0].observed_at = NOW - 601,
            Verdict::Hold,
            Reason::SourceUnknown,
        ),
        (
            |input| input.source_reports[0].intake = SourceIntakeWire::Off,
            Verdict::Hold,
            Reason::SourcePaused,
        ),
        (
            |input| input.source_reports[0].intake = SourceIntakeWire::Tripped,
            Verdict::Hold,
            Reason::SourceTripped,
        ),
        (
            |input| input.source_reports[0].unreviewed = 8,
            Verdict::Hold,
            Reason::ReviewBacklog,
        ),
    ];
    for (change, verdict, reason_code) in cases {
        let mut input = resumable_input();
        change(&mut input);
        assert_decision(&input, NOW, verdict, reason_code);
    }
}

#[test]
fn killed_launch_resumes_from_the_journal_and_debits_one_day_slot() {
    let (_dir, path) = granted_journal();
    reserve(&path);

    let evaluate = |now: i64| {
        let status = approved_launch_status(&path).unwrap();
        let mut input = eval_input();
        input.grants = status.grants;
        input.reservations = status.reservations;
        input.daily_admitted = status.daily_counts[0].count;
        input.source_reports[0].observed_at = now;
        decision(&input, now).reason_code
    };
    let later = NOW + 65;
    assert_eq!(evaluate(later), AdmissionReasonCodeWire::SubmitResumable);

    // The resumed pass replays the reserve, then marks and submits. Killing
    // it after the marker leaves an uncertain launch, which never resumes.
    let replayed = approved_launch_reserve(
        &path,
        "sase",
        "request-1",
        "sase-task-1",
        later,
    )
    .unwrap();
    assert_eq!(replayed.reserved_at, NOW);
    mark_submitting(&path, "proc-2").unwrap();
    assert_eq!(evaluate(later), AdmissionReasonCodeWire::LaunchUnproven);
    assert_eq!(
        approved_launch_status(&path).unwrap().daily_counts[0].count,
        1
    );
}
