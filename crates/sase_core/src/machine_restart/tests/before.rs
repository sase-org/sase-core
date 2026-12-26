use super::*;
use RestartBeforeWire as Before;
use RestartReasonWire as Reason;

fn judge(facts: RestartAgentFactsWire) -> RestartBeforeVerdictWire {
    let request = RestartBeforeRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        agents: vec![facts],
    };
    machine_restart_before(&request).unwrap().remove(0)
}

#[test]
fn every_kind_of_agent_gets_its_preview_group() {
    let rows = [
        (working("a"), Before::Pause, Reason::Working),
        (waiting("a"), Before::KeepPlace, Reason::NotStarted),
        (finishing("a"), Before::FinishFirst, Reason::Finishing),
        (command("a"), Before::HandOver, Reason::CommandCutOff),
        (
            committing_check("a"),
            Before::NeedsUser,
            Reason::CommitsOnSuccess,
        ),
        (homeless("a"), Before::NeedsUser, Reason::NoWorkspace),
        (question("a"), Before::Unchanged, Reason::WaitingForAnswer),
        (sleep("a"), Before::Unchanged, Reason::PlainSleep),
        (
            stopped(working("a")),
            Before::StayStopped,
            Reason::StopRequested,
        ),
        (
            canceled(working("a")),
            Before::StayStopped,
            Reason::BeadCanceled,
        ),
        (
            canceled(command("a")),
            Before::StayStopped,
            Reason::BeadCanceled,
        ),
        (
            RestartAgentFactsWire {
                pause: RestartPauseWire::Person,
                ..dead(working("a"))
            },
            Before::StayStopped,
            Reason::PausedByPerson,
        ),
        (
            paused(working("a"), false),
            Before::Unchanged,
            Reason::AlreadyPaused,
        ),
        (
            RestartAgentFactsWire {
                remote: Some(true),
                ..working("a")
            },
            Before::Unchanged,
            Reason::Remote,
        ),
        (
            RestartAgentFactsWire {
                finished: Some(true),
                ..working("a")
            },
            Before::Unchanged,
            Reason::Finished,
        ),
        (dead(working("a")), Before::Unchanged, Reason::NotRunning),
        (
            RestartAgentFactsWire {
                follow_up: Some(false),
                ..command("a")
            },
            Before::NeedsUser,
            Reason::NoFollowUp,
        ),
        (
            RestartAgentFactsWire {
                start_saved: Some(false),
                ..waiting("a")
            },
            Before::NeedsUser,
            Reason::NoSavedStart,
        ),
    ];
    for (facts, verdict, reason) in rows {
        let answer = judge(facts.clone());
        assert_eq!(
            (answer.verdict, answer.reason),
            (verdict, reason),
            "{facts:?}"
        );
        assert!(!answer.text.is_empty());
        assert_eq!(answer.missing_fact, None);
    }
}

#[test]
fn a_canceled_bead_still_lets_a_commit_finish() {
    let answer = judge(canceled(finishing("a")));
    assert_eq!(answer.verdict, Before::FinishFirst);
}

#[test]
fn an_unreadable_fact_is_named_and_listed_for_the_user() {
    let mut rows: Vec<(RestartAgentFactsWire, RestartFactWire)> = Vec::new();
    for facts in [working("a"), waiting("a"), command("a")] {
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
    lose(working("a"), RestartFactWire::Started, |f| f.started = None);
    lose(working("a"), RestartFactWire::OwnWorkspace, |f| {
        f.own_workspace = None;
    });
    lose(working("a"), RestartFactWire::TurnPhase, |f| {
        f.turn_phase = Some(" ".to_string());
    });
    lose(waiting("a"), RestartFactWire::StartSaved, |f| {
        f.start_saved = None;
    });
    lose(command("a"), RestartFactWire::FollowUp, |f| {
        f.follow_up = None;
    });
    lose(command("a"), RestartFactWire::CommitsOnSuccess, |f| {
        f.commits_on_success = None;
    });
    for (facts, fact) in rows {
        let answer = judge(facts.clone());
        assert_eq!(answer.verdict, Before::NeedsUser, "{facts:?}");
        assert_eq!(answer.reason, Reason::MissingFact);
        assert_eq!(answer.missing_fact, Some(fact), "{facts:?}");
    }
}

#[test]
fn answers_keep_the_request_order_and_refuse_ambiguous_keys() {
    let request = RestartBeforeRequestWire {
        schema_version: MACHINE_RESTART_WIRE_SCHEMA_VERSION,
        agents: vec![
            waiting("b"),
            working("twice"),
            question("a"),
            waiting(" twice "),
            working("  "),
        ],
    };
    let answers = machine_restart_before(&request).unwrap();
    let seen: Vec<_> = answers
        .iter()
        .map(|answer| (answer.key.as_str(), answer.verdict, answer.reason))
        .collect();
    assert_eq!(
        seen,
        [
            ("b", Before::KeepPlace, Reason::NotStarted),
            ("twice", Before::NeedsUser, Reason::AmbiguousKey),
            ("a", Before::Unchanged, Reason::WaitingForAnswer),
            (" twice ", Before::NeedsUser, Reason::AmbiguousKey),
            ("  ", Before::NeedsUser, Reason::AmbiguousKey),
        ]
    );
}

#[test]
fn another_schema_version_is_refused() {
    let request = RestartBeforeRequestWire {
        schema_version: 2,
        agents: Vec::new(),
    };
    assert_eq!(
        machine_restart_before(&request),
        Err(MachineRestartError::UnsupportedSchema {
            found: 2,
            expected: 1
        })
    );
}
