use super::*;
use RestartAfterWire as After;
use RestartHowWire as How;
use RestartReasonWire as Reason;

type Row = (RestartAgentFactsWire, After, Option<How>, Reason);

fn request(agents: Vec<RestartAgentFactsWire>) -> RestartAfterRequestWire {
    RestartAfterRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        current_boot_id: NEW_BOOT.to_string(),
        ended_boot_ids: vec![OLD_BOOT.to_string()],
        repeated: false,
        recovery_off: false,
        continue_after_unplanned: false,
        agents,
    }
}

fn judge(facts: RestartAgentFactsWire) -> RestartAfterVerdictWire {
    machine_restart_after(&request(vec![facts]))
        .unwrap()
        .remove(0)
}

fn check(rows: Vec<Row>) {
    for (facts, verdict, how, reason) in rows {
        let answer = judge(facts.clone());
        assert_eq!(
            (answer.verdict, answer.how, answer.reason),
            (verdict, how, reason),
            "{facts:?}"
        );
        assert!(!answer.text.is_empty());
        assert_eq!(answer.missing_fact, None);
    }
}

/// The rows of the plan's table that every kind of restart shares.
fn shared_rows() -> Vec<Row> {
    vec![
        (
            dead(stopped(working("a"))),
            After::StayStopped,
            None,
            Reason::StopRequested,
        ),
        (
            dead(stopped(waiting("a"))),
            After::StayStopped,
            None,
            Reason::StopRequested,
        ),
        (
            dead(stopped(command("a"))),
            After::StayStopped,
            None,
            Reason::StopRequested,
        ),
        (
            dead(canceled(waiting("a"))),
            After::StayStopped,
            None,
            Reason::BeadCanceled,
        ),
        (
            dead(canceled(working("a"))),
            After::StayStopped,
            None,
            Reason::BeadCanceled,
        ),
        (
            dead(canceled(command("a"))),
            After::StayStopped,
            None,
            Reason::BeadCanceled,
        ),
        (
            dead(waiting("a")),
            After::Start,
            Some(How::Start),
            Reason::NotStarted,
        ),
        (
            dead(finishing("a")),
            After::Hold,
            Some(How::Continue),
            Reason::Finishing,
        ),
        (
            dead(command("a")),
            After::HandOver,
            Some(How::HandOver),
            Reason::CommandCutOff,
        ),
        (
            dead(committing_check("a")),
            After::NeedsUser,
            None,
            Reason::CommitsOnSuccess,
        ),
        (
            question("a"),
            After::Unchanged,
            None,
            Reason::WaitingForAnswer,
        ),
        (dead(sleep("a")), After::Unchanged, None, Reason::PlainSleep),
        (
            dead(homeless("a")),
            After::NeedsUser,
            None,
            Reason::NoWorkspace,
        ),
        // Nothing was paused, so nothing was agreed for this one.
        (
            dead(working("a")),
            After::Hold,
            Some(How::Continue),
            Reason::Working,
        ),
    ]
}

#[test]
fn after_sase_reboot() {
    let mut rows = shared_rows();
    rows.push((
        paused(working("a"), true),
        After::Continue,
        Some(How::Continue),
        Reason::Working,
    ));
    // Its commit ended before the machine went down.
    rows.push((
        RestartAgentFactsWire {
            finished: Some(true),
            ..dead(finishing("a"))
        },
        After::Unchanged,
        None,
        Reason::Finished,
    ));
    check(rows);
}

#[test]
fn after_a_plain_reboot() {
    let mut rows = shared_rows();
    // The startup step put it on hold; nobody agreed to continue it.
    rows.push((
        paused(working("a"), false),
        After::Hold,
        Some(How::Continue),
        Reason::Working,
    ));
    // The command's result was saved before the signal arrived.
    rows.push((
        RestartAgentFactsWire {
            finished: Some(true),
            ..dead(command("a"))
        },
        After::Unchanged,
        None,
        Reason::Finished,
    ));
    check(rows);
}

#[test]
fn after_a_crash_in_the_middle_of_sase_reboot() {
    let mut rows = shared_rows();
    // Paused in time.
    rows.push((
        paused(working("a"), true),
        After::Continue,
        Some(How::Continue),
        Reason::Working,
    ));
    // Paused, but the power failed before the snapshot was read back.
    rows.push((
        RestartAgentFactsWire {
            work_saved: Some(false),
            ..paused(working("a"), true)
        },
        After::Hold,
        Some(How::Continue),
        Reason::WorkNotSaved,
    ));
    check(rows);
}

#[test]
fn the_restart_leaves_these_alone() {
    let elsewhere = |boot: &str| RestartAgentFactsWire {
        boot_id: Some(boot.to_string()),
        ..dead(working("a"))
    };
    check(vec![
        (
            RestartAgentFactsWire {
                remote: Some(true),
                ..dead(waiting("a"))
            },
            After::Unchanged,
            None,
            Reason::Remote,
        ),
        (working("a"), After::Unchanged, None, Reason::StillRunning),
        (
            elsewhere(NEW_BOOT),
            After::Unchanged,
            None,
            Reason::EndedThisBoot,
        ),
        (
            elsewhere("boot-long-ago"),
            After::StayStopped,
            None,
            Reason::EarlierRestart,
        ),
        (
            RestartAgentFactsWire {
                pause: RestartPauseWire::Person,
                ..dead(working("a"))
            },
            After::StayStopped,
            None,
            Reason::PausedByPerson,
        ),
        (
            RestartAgentFactsWire {
                follow_up: Some(false),
                ..dead(command("a"))
            },
            After::NeedsUser,
            None,
            Reason::NoFollowUp,
        ),
        (
            RestartAgentFactsWire {
                start_saved: Some(false),
                ..dead(waiting("a"))
            },
            After::NeedsUser,
            None,
            Reason::NoSavedStart,
        ),
    ]);
}

#[test]
fn a_first_recovery_brings_back_nobody() {
    let answers = machine_restart_after(&RestartAfterRequestWire {
        ended_boot_ids: Vec::new(),
        ..request(vec![
            dead(waiting("a")),
            dead(working("b")),
            dead(command("c")),
        ])
    })
    .unwrap();
    for answer in answers {
        assert_eq!(answer.verdict, After::StayStopped);
        assert_eq!(answer.reason, Reason::EarlierRestart);
    }
}

#[test]
fn a_paused_agent_waits_for_its_answer_in_any_boot() {
    for boot in [NEW_BOOT, "boot-long-ago"] {
        let facts = RestartAgentFactsWire {
            boot_id: Some(boot.to_string()),
            ..paused(working("a"), true)
        };
        // The same boot means that `sase reboot` was canceled.
        assert_eq!(judge(facts.clone()).verdict, After::Continue);
        assert_eq!(judge(canceled(facts.clone())).verdict, After::StayStopped);
        assert_eq!(judge(stopped(facts)).verdict, After::StayStopped);
    }
}

#[test]
fn the_setting_continues_working_agents_but_never_finishing_ones() {
    let answers = machine_restart_after(&RestartAfterRequestWire {
        continue_after_unplanned: true,
        ..request(vec![
            dead(working("cut-off")),
            paused(working("held"), false),
            dead(finishing("committing")),
            paused(finishing("held-committing"), true),
            RestartAgentFactsWire {
                work_saved: Some(false),
                ..paused(working("unsaved"), false)
            },
            dead(homeless("homeless")),
        ])
    })
    .unwrap();
    let verdicts: Vec<_> = answers.iter().map(|a| a.verdict).collect();
    assert_eq!(
        verdicts,
        [
            After::Continue,
            After::Continue,
            After::Hold,
            After::Hold,
            After::Hold,
            After::NeedsUser,
        ]
    );
}

#[test]
fn a_repeated_restart_holds_everything_that_would_come_back() {
    let answers = machine_restart_after(&RestartAfterRequestWire {
        repeated: true,
        continue_after_unplanned: true,
        ..request(vec![
            dead(waiting("waiting")),
            paused(working("paused"), true),
            dead(command("command")),
            dead(finishing("committing")),
            dead(committing_check("check")),
            dead(stopped(waiting("stopped"))),
            question("question"),
        ])
    })
    .unwrap();
    let seen: Vec<_> = answers
        .iter()
        .map(|answer| (answer.verdict, answer.how, answer.reason))
        .collect();
    assert_eq!(
        seen,
        [
            (After::Hold, Some(How::Start), Reason::RepeatedRestart),
            (After::Hold, Some(How::Continue), Reason::RepeatedRestart),
            (After::Hold, Some(How::HandOver), Reason::RepeatedRestart),
            (After::Hold, Some(How::Continue), Reason::Finishing),
            (After::NeedsUser, None, Reason::CommitsOnSuccess),
            (After::StayStopped, None, Reason::StopRequested),
            (After::Unchanged, None, Reason::WaitingForAnswer),
        ]
    );
}

#[test]
fn nothing_comes_back_while_recovery_is_off() {
    for repeated in [false, true] {
        let left = RestartAgentFactsWire {
            left_to_user: true,
            ..dead(waiting("left"))
        };
        let answers = machine_restart_after(&RestartAfterRequestWire {
            repeated,
            recovery_off: true,
            continue_after_unplanned: true,
            ..request(vec![
                dead(waiting("waiting")),
                left,
                paused(working("paused"), true),
                dead(command("command")),
                dead(finishing("committing")),
                dead(stopped(waiting("stopped"))),
                question("question"),
            ])
        })
        .unwrap();
        let seen: Vec<_> = answers
            .iter()
            .map(|answer| (answer.verdict, answer.how, answer.reason))
            .collect();
        assert_eq!(
            seen,
            [
                // It has no work, so nothing is kept for it.
                (After::StayStopped, None, Reason::RecoveryOff),
                // The user can still continue what already waits for them.
                (After::Hold, Some(How::Start), Reason::LeftToUser),
                (After::Hold, Some(How::Continue), Reason::RecoveryOff),
                (After::Hold, Some(How::HandOver), Reason::RecoveryOff),
                (After::Hold, Some(How::Continue), Reason::Finishing),
                (After::StayStopped, None, Reason::StopRequested),
                (After::Unchanged, None, Reason::WaitingForAnswer),
            ]
        );
    }
}

#[test]
fn an_agent_that_was_left_to_the_user_stays_there() {
    for repeated in [false, true] {
        let left = |facts: RestartAgentFactsWire| RestartAgentFactsWire {
            left_to_user: true,
            ..facts
        };
        let answers = machine_restart_after(&RestartAfterRequestWire {
            repeated,
            continue_after_unplanned: true,
            ..request(vec![
                left(dead(waiting("waiting"))),
                left(paused(working("paused"), true)),
                left(dead(command("command"))),
                left(dead(finishing("committing"))),
                // What happened to it since then counts first.
                left(dead(stopped(waiting("stopped")))),
                left(dead(canceled(waiting("canceled")))),
                left(working("continued-by-hand")),
            ])
        })
        .unwrap();
        let seen: Vec<_> = answers
            .iter()
            .map(|answer| (answer.verdict, answer.how, answer.reason))
            .collect();
        assert_eq!(
            seen,
            [
                (After::Hold, Some(How::Start), Reason::LeftToUser),
                (After::Hold, Some(How::Continue), Reason::LeftToUser),
                (After::Hold, Some(How::HandOver), Reason::LeftToUser),
                (After::Hold, Some(How::Continue), Reason::Finishing),
                (After::StayStopped, None, Reason::StopRequested),
                (After::StayStopped, None, Reason::BeadCanceled),
                (After::Unchanged, None, Reason::StillRunning),
            ]
        );
    }
}

#[test]
fn an_unreadable_fact_never_starts_anything() {
    let mut rows: Vec<(RestartAgentFactsWire, RestartFactWire)> = Vec::new();
    for facts in [
        dead(working("a")),
        dead(waiting("a")),
        dead(command("a")),
        paused(working("a"), true),
    ] {
        for (fact, forget) in forget_shared_facts() {
            let mut facts = facts.clone();
            forget(&mut facts);
            rows.push((facts, fact));
        }
    }
    let mut lose = |facts: RestartAgentFactsWire, fact, forget: Forget| {
        let mut facts = facts;
        forget(&mut facts);
        rows.push((facts, fact));
    };
    for facts in [working("a"), waiting("a"), command("a")] {
        lose(dead(facts), RestartFactWire::BootId, |f| f.boot_id = None);
    }
    for facts in [working("a"), waiting("a")] {
        lose(dead(facts), RestartFactWire::Started, |f| f.started = None);
    }
    lose(dead(working("a")), RestartFactWire::OwnWorkspace, |f| {
        f.own_workspace = None;
    });
    lose(dead(working("a")), RestartFactWire::TurnPhase, |f| {
        f.turn_phase = None;
    });
    lose(dead(waiting("a")), RestartFactWire::StartSaved, |f| {
        f.start_saved = None;
    });
    lose(dead(command("a")), RestartFactWire::FollowUp, |f| {
        f.follow_up = None;
    });
    lose(dead(command("a")), RestartFactWire::CommitsOnSuccess, |f| {
        f.commits_on_success = None;
    });
    let agreed = || paused(working("a"), true);
    lose(agreed(), RestartFactWire::ContinueAgreed, |f| {
        f.continue_agreed = None;
    });
    lose(agreed(), RestartFactWire::WorkSaved, |f| {
        f.work_saved = None;
    });
    lose(agreed(), RestartFactWire::TurnPhase, |f| {
        f.turn_phase = None;
    });

    for (facts, fact) in rows {
        let answers = machine_restart_after(&RestartAfterRequestWire {
            continue_after_unplanned: true,
            ..request(vec![facts.clone()])
        })
        .unwrap();
        assert_eq!(answers[0].verdict, After::NeedsUser, "{facts:?}");
        assert_eq!(answers[0].how, None);
        assert_eq!(answers[0].reason, Reason::MissingFact);
        assert_eq!(answers[0].missing_fact, Some(fact), "{facts:?}");
    }

    // An agent of which only the key is known.
    let nothing_known = RestartAgentFactsWire {
        key: "a".to_string(),
        ..RestartAgentFactsWire::default()
    };
    assert_eq!(judge(nothing_known).verdict, After::NeedsUser);
}

#[test]
fn ambiguous_keys_start_nothing() {
    let answers = machine_restart_after(&request(vec![
        dead(waiting("twice")),
        dead(waiting("once")),
        dead(waiting("twice")),
        dead(waiting("")),
    ]))
    .unwrap();
    let verdicts: Vec<_> = answers.iter().map(|a| a.verdict).collect();
    assert_eq!(
        verdicts,
        [
            After::NeedsUser,
            After::Start,
            After::NeedsUser,
            After::NeedsUser,
        ]
    );
    assert_eq!(answers[0].reason, Reason::AmbiguousKey);
}

#[test]
fn the_request_must_say_which_boot_runs_and_whether_it_repeats() {
    let blank = RestartAfterRequestWire {
        current_boot_id: " ".to_string(),
        ..request(vec![dead(waiting("a"))])
    };
    assert_eq!(
        machine_restart_after(&blank),
        Err(MachineRestartError::MissingField("current_boot_id"))
    );
    for field in ["current_boot_id", "ended_boot_ids", "repeated"] {
        let mut value = serde_json::to_value(request(Vec::new())).unwrap();
        value.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<RestartAfterRequestWire>(value).is_err(),
            "{field}"
        );
    }
}
