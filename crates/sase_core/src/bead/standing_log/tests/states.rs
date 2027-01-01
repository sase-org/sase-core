//! What a task is doing, and what it needs from a person.

use super::support::*;
use crate::bead::events::BeadEventOriginWire as Origin;
use crate::bead::standing_log::{
    standing_log, StandingLogAnswerWire as Answer, StandingLogLiveAgentWire,
    StandingLogNeedKindWire as Need, StandingLogOpenRunWire,
    StandingLogPhaseWire as Phase, StandingLogRunStateWire as RunState,
    StandingLogStateWire as State, StandingLogTaskWire,
};
use serde_json::{json, Value};

const NOW: &str = "2027-01-01T12:00:00Z";
const STARTED: &str = "2027-01-01T11:00:00Z";

fn summary(
    beads: &[Value],
    change: impl Fn(&mut crate::bead::standing_log::StandingLogSourceWire),
) -> StandingLogTaskWire {
    let store = Store::new(beads, true);
    let mut request = store.request(NOW);
    change(&mut request.sources[0]);
    standing_log(&request).unwrap().tasks.remove(0)
}

fn host(run_id: &str, phase: Phase) -> Option<StandingLogOpenRunWire> {
    Some(StandingLogOpenRunWire {
        run_id: run_id.into(),
        phase: Some(phase),
        ..Default::default()
    })
}

fn missed(id: &str, at: &str, items: &str) -> Value {
    run(id, at, items, "9 lines").settle("missed", at, "still 9 lines")
}

#[test]
fn an_idle_task_says_what_the_last_check_said() {
    let with = |answer, items: &'static [&str]| {
        summary(&[task()], |source| {
            source.last_check = check(answer, items);
            let check = source.last_check.as_mut().unwrap();
            check.reason = Some("57 commits observed".into());
        })
    };
    assert_eq!(with(Answer::True, &[]).state, State::True);
    assert_eq!(with(Answer::True, &[]).reason, None);
    assert_eq!(with(Answer::False, &["a.rs"]).state, State::Open);
    assert_eq!(with(Answer::Unknown, &[]).state, State::Open);
    let not_due = with(Answer::NotDue, &[]);
    assert_eq!(not_due.state, State::Open);
    assert_eq!(not_due.reason.as_deref(), Some("57 commits observed"));
    let error = with(Answer::Error, &[]);
    assert_eq!(error.state, State::Error);
    assert_eq!(error.needs_you[0].kind, Need::Error);
    assert_eq!(
        error.needs_you[0].command,
        format!("sase standing check {TASK}")
    );
    // A machine that never checked it knows only that it is open.
    let other = summary(&[task()], |_| {});
    assert_eq!((other.state, other.checked), (State::Open, None));
}

#[test]
fn the_first_state_that_fits_wins() {
    let open = run("r-1", STARTED, "a.rs", "9 lines");
    let failed =
        |source: &mut crate::bead::standing_log::StandingLogSourceWire| {
            source.last_check = check(Answer::Error, &[]);
            source.open_run = host("r-1", Phase::Checking);
        };
    let beads = [task(), open];
    assert_eq!(summary(&beads, failed).state, State::Error);

    let store = Store::new(&beads, true);
    store.pause("Wait", NOW, Origin::Human);
    let mut request = store.request(NOW);
    failed(&mut request.sources[0]);
    let paused = standing_log(&request).unwrap().tasks.remove(0);
    assert_eq!(paused.state, State::Paused);
    assert_eq!(paused.needs_you[0].kind, Need::Paused);

    let closed = [task().close("done", NOW, "Not needed"), beads[1].clone()];
    let closed = summary(&closed, failed);
    assert_eq!(closed.state, State::Closed);
    assert!(closed.needs_you.is_empty());
}

#[test]
fn the_host_says_how_an_open_run_is_doing() {
    let beads = [task(), run("r-1", STARTED, "a.rs", "9 lines")];
    for (phase, state) in [
        (Phase::Waiting, State::Waiting),
        (Phase::Running, State::Running),
        (Phase::Checking, State::Checking),
    ] {
        let task = summary(&beads, |s| s.open_run = host("r-1", phase));
        assert_eq!(task.state, state);
        assert_eq!(task.run_id.as_deref(), Some("r-1"));
        assert!(task.needs_you.is_empty());
    }
    // Facts about another run say nothing about this one.
    let other = summary(&beads, |s| s.open_run = host("r-9", Phase::Waiting));
    assert_eq!(other.state, State::Running);
}

#[test]
fn a_late_run_needs_a_person_once_the_notice_is_due() {
    let beads = [task(), run("r-1", STARTED, "a.rs", "9 lines")];
    let late = |phase, notice_at: &str| {
        summary(&beads, |source| {
            source.open_run = host("r-1", phase);
            let run = source.open_run.as_mut().unwrap();
            run.notice_at = Some(notice_at.into());
            run.question = Some("The checkout is old".into());
            run.waits_for = vec!["a runner".into(), "a model".into()];
        })
    };
    let early = late(Phase::Checking, "2027-01-01T12:00:01Z");
    assert!(early.needs_you.is_empty());
    assert_eq!(early.reason.as_deref(), Some("The checkout is old"));

    let checking = late(Phase::Checking, NOW).needs_you.remove(0);
    assert_eq!(checking.kind, Need::Overdue);
    assert_eq!(checking.reason, "The checkout is old");
    assert!(checking.command.contains("sase bead close r-1 -R canceled"));

    let waiting = late(Phase::Waiting, NOW).needs_you.remove(0);
    assert_eq!(waiting.reason, "a runner · a model");
    assert!(late(Phase::Running, NOW).needs_you.is_empty());
}

#[test]
fn a_request_waits_for_approval_and_is_no_run_yet() {
    let mut request = run("r-2", STARTED, "a.rs", "9 lines");
    request["status"] = json!("ready");
    request["creation_reason"] = json!("The refactoring landed");
    let store = Store::new(&[task(), request], true);
    let log = standing_log(&store.request(NOW)).unwrap();
    let task = &log.tasks[0];
    assert_eq!(task.state, State::Open);
    assert!(task.results.is_empty());
    assert_eq!(task.today.as_ref().unwrap().started, 0);
    assert_eq!(task.needs_you[0].kind, Need::Request);
    assert_eq!(task.needs_you[0].command, "sase bead work r-2");
    assert_eq!(log.now[0].state, RunState::Requested);
    assert_eq!(log.now[0].waits_for, ["The refactoring landed"]);
    assert_eq!(log.now[0].attempt, None);
}

#[test]
fn a_reviewed_run_goes_from_its_agent_to_a_person_to_the_check() {
    let bead = || reviewed("b-1", STARTED);
    let state = |bead: Value| summary(&[task(), bead], |_| {});
    let mut unstarted = bead();
    unstarted["status"] = json!("open");
    unstarted["assignee"] = json!("");
    assert_eq!(state(unstarted).state, State::Waiting);
    assert_eq!(state(bead()).state, State::Running);
    // A follower that ended says nothing about the work itself.
    let followed = bead().agent("helper", "done", None);
    assert_eq!(state(followed).state, State::Running);

    let in_review = state(bead().agent("b-1", "done", None));
    assert_eq!(in_review.state, State::InReview);
    assert_eq!(in_review.needs_you[0].kind, Need::Review);
    assert_eq!(in_review.needs_you[0].command, "sase bead show b-1");

    let closed = bead().close("done", "2027-01-01T11:40:00Z", "");
    assert_eq!(state(closed.clone()).state, State::Checking);
    assert_eq!(state(closed.clone().judge("fixed", "a")).state, State::Open);
    let canceled = bead().close("canceled", "2027-01-01T11:40:00Z", "No");
    assert_eq!(state(canceled).state, State::Open);

    // A resume goes on without the verdict.
    let store = Store::new(&[task(), closed], true);
    store.resume("2027-01-01T11:50:00Z");
    let log = standing_log(&store.request(NOW)).unwrap();
    assert_eq!(log.tasks[0].state, State::Open);
    assert_eq!(all_runs(&log)[0].state, RunState::Unjudged);
}

#[test]
fn an_agent_that_works_again_replaces_its_earlier_ending() {
    let bead = reviewed("b-1", STARTED).agent("b-1", "done", None);
    let store = Store::new(&[task(), bead], true);
    let mut request = store.request(NOW);
    request.sources[0].open_run = Some(StandingLogOpenRunWire {
        run_id: "b-1".into(),
        agents: vec![StandingLogLiveAgentWire {
            agent: "me.athena.b-1".into(),
            ..Default::default()
        }],
        items: vec!["release".into()],
        evidence: Some("no release for 3 days".into()),
        ..Default::default()
    });
    let log = standing_log(&request).unwrap();
    assert_eq!(log.tasks[0].state, State::Running);
    let run = &log.now[0];
    assert_eq!(run.agents.len(), 1);
    assert_eq!(run.items[0].item, "release");
    assert_eq!(
        run.items[0].before.as_deref(),
        Some("no release for 3 days")
    );
}

#[test]
fn a_set_aside_item_stops_the_task_only_when_nothing_else_is_left() {
    let beads = [
        task(),
        missed("r-1", "2026-12-30T10:00:00Z", "a.rs"),
        missed("r-2", "2026-12-31T10:00:00Z", "a.rs"),
    ];
    let found = |items: &'static [&str]| {
        summary(&beads, |s| s.last_check = check(Answer::False, items))
    };
    let stuck = found(&["a.rs"]);
    assert_eq!(stuck.state, State::SetAside);
    assert_eq!(stuck.reason.as_deref(), Some("Missed twice"));
    assert_eq!(stuck.until.as_deref(), Some("2027-01-07T10:00:00Z"));
    let other = found(&["a.rs", "b.rs"]);
    assert_eq!(other.state, State::Open);
    assert_eq!(other.set_aside.len(), 1);
    assert!(other.needs_you.is_empty());

    let store = Store::new(&beads, true);
    store.resume("2026-12-31T11:00:00Z");
    let mut request = store.request(NOW);
    request.sources[0].last_check = check(Answer::False, &["a.rs"]);
    let log = standing_log(&request).unwrap();
    assert_eq!(log.tasks[0].state, State::Open);
    assert!(log.tasks[0].set_aside.is_empty());
    // It still happened.
    assert_eq!(log.tasks[0].totals.set_asides, 1);
}

#[test]
fn a_run_on_several_items_tells_them_apart() {
    let mut partly =
        run("r-1", STARTED, "a.rs\nb.rs", "a.rs: 9 lines\nb.rs: 8 lines")
            .settle(
                "missed",
                "2027-01-01T11:30:00Z",
                "1 of 2 no longer found; b.rs: 8 → 7 lines",
            );
    partly["task_type_fields"]["missed_items"] = json!("b.rs");
    let store = Store::new(&[task(), partly], true);
    let log = standing_log(&store.request(NOW)).unwrap();
    let run = all_runs(&log)[0];
    let items: Vec<_> = run
        .items
        .iter()
        .map(|i| (i.before.as_deref(), i.after.as_deref(), i.gone))
        .collect();
    assert_eq!(
        items,
        [
            (Some("9 lines"), None, Some(true)),
            (Some("8 lines"), Some("7 lines"), Some(false)),
        ]
    );
    // Nobody saved how its agents ended, so nobody claims to know why.
    assert_eq!(run.cause, None);
}

#[test]
fn a_cause_names_the_most_telling_agent_and_survives_new_kinds() {
    let cause = |bead: Value| {
        let store = Store::new(&[task(), bead], true);
        let log = standing_log(&store.request(NOW)).unwrap();
        all_runs(&log)[0].cause.clone().map(|cause| cause.text)
    };
    let miss = || missed("r-1", STARTED, "a.rs");
    assert_eq!(
        cause(
            miss()
                .agent("one", "done", None)
                .agent("two", "stopped", Some("stopped"))
                .agent("three", "failed", Some("crashed_before_reply"))
        )
        .as_deref(),
        Some("SASE crashed before the agent replied")
    );
    assert_eq!(
        cause(miss().agent("one", "failed", Some("ran_out_of_luck")))
            .as_deref(),
        Some("ran out of luck")
    );
    // Records from before causes existed.
    assert_eq!(
        cause(miss().agent("one", "failed", None)).as_deref(),
        Some("The agent failed")
    );
    let canceled = run("r-1", STARTED, "a.rs", "9 lines").close(
        "canceled",
        NOW,
        "Not needed\nany more",
    );
    assert_eq!(cause(canceled).as_deref(), Some("Not needed"));
}
