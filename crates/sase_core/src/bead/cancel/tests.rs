//! Cancel-rule tests over plain facts, and fact reads over real stores.

use std::path::{Path, PathBuf};

use super::*;
use crate::bead::events::{BeadEventOriginWire, BeadEventRecordWire};
use crate::bead::jsonl::read_event_store;
use crate::bead::mutation::*;
use crate::bead::wire::{
    BeadResolutionWire, BeadTierWire, IssueTypeWire, PhaseSizeWire,
};
use BeadCancelLeaveReasonWire::{
    Hijacked, KeepAgents, LaunchedAfterCancel, NotCanceledByPerson, Settled,
};
use BeadCancelVerdictKindWire::{LeaveAlone, LetFinish, NotCovered, Stop};
use BeadEventOriginWire::{Agent, Bridge, Host, Human};
use BeadResolutionWire::{Canceled, Done, Superseded};

type Outcome = (BeadCancelVerdictKindWire, Option<BeadCancelLeaveReasonWire>);

const STOPPED: Outcome = (Stop, None);
const UNTOUCHED: Outcome = (NotCovered, None);

fn left(reason: BeadCancelLeaveReasonWire) -> Outcome {
    (LeaveAlone, Some(reason))
}

fn open(id: &str, parent: Option<&str>) -> BeadCancelBeadWire {
    BeadCancelBeadWire {
        issue_id: id.to_string(),
        parent_id: parent.map(str::to_string),
        close: None,
    }
}

fn closed(
    id: &str,
    parent: Option<&str>,
    event: &str,
    resolution: BeadResolutionWire,
    origin: Option<BeadEventOriginWire>,
) -> BeadCancelBeadWire {
    BeadCancelBeadWire {
        close: Some(BeadCancelCloseWire {
            event_id: event.to_string(),
            resolution: Some(resolution),
            origin,
            keep_agents: false,
        }),
        ..open(id, parent)
    }
}

/// A bead a person canceled.
fn canceled(id: &str, parent: Option<&str>, event: &str) -> BeadCancelBeadWire {
    closed(id, parent, event, Canceled, Some(Human))
}

fn kept(mut bead: BeadCancelBeadWire) -> BeadCancelBeadWire {
    bead.close.as_mut().unwrap().keep_agents = true;
    bead
}

fn launched_for(bead: &str) -> BeadCancelAgentWire {
    BeadCancelAgentWire {
        key: "/runs/agent".to_string(),
        launch_bead_id: Some(bead.to_string()),
        ..Default::default()
    }
}

fn knowing(mut agent: BeadCancelAgentWire, event: &str) -> BeadCancelAgentWire {
    agent.launch_bead_close_event = Some(event.to_string());
    agent
}

/// A turn from before launch beads were recorded.
fn older(
    key: &str,
    bead: Option<&str>,
    clan: Option<(&str, &str)>,
) -> BeadCancelAgentWire {
    BeadCancelAgentWire {
        key: key.to_string(),
        bead_id: bead.map(str::to_string),
        agent_clan: clan.map(|(name, _)| name.to_string()),
        agent_clan_generation: clan
            .map(|(_, generation)| generation.to_string()),
        ..Default::default()
    }
}

fn judge(
    beads: &[BeadCancelBeadWire],
    agents: &[BeadCancelAgentWire],
) -> Vec<BeadCancelVerdictWire> {
    bead_cancel_verdicts(&BeadCancelRequestWire {
        beads: beads.to_vec(),
        agents: agents.to_vec(),
    })
}

fn outcomes(
    beads: &[BeadCancelBeadWire],
    agents: &[BeadCancelAgentWire],
) -> Vec<Outcome> {
    judge(beads, agents)
        .iter()
        .map(|verdict| (verdict.verdict, verdict.reason))
        .collect()
}

fn outcome(
    beads: &[BeadCancelBeadWire],
    agent: BeadCancelAgentWire,
) -> Outcome {
    outcomes(beads, &[agent])[0]
}

#[test]
fn only_a_person_cancels_the_agents_of_a_bead() {
    for (origin, expected) in [
        (Some(Human), STOPPED),
        (Some(Bridge), STOPPED),
        (Some(Agent), left(NotCanceledByPerson)),
        (Some(Host), left(NotCanceledByPerson)),
        (None, left(NotCanceledByPerson)),
    ] {
        let bead = closed("s-1", None, "e1", Canceled, origin);
        assert_eq!(
            outcome(&[bead], launched_for("s-1")),
            expected,
            "{origin:?}"
        );
    }
}

#[test]
fn only_a_cancel_stops_agents() {
    for resolution in [Done, Superseded] {
        let bead = closed("s-1", None, "e1", resolution, Some(Human));
        assert_eq!(outcome(&[bead], launched_for("s-1")), UNTOUCHED);
    }
    // An open bead covers nobody, whether or not it was ever closed.
    assert_eq!(
        outcome(&[open("s-1", None)], launched_for("s-1")),
        UNTOUCHED
    );
}

#[test]
fn a_verdict_names_the_bead_and_the_close_behind_it() {
    let beads = [canceled("s-1", None, "e1"), open("s-1.1", Some("s-1"))];
    assert_eq!(
        judge(&beads, &[launched_for("s-1.1")]),
        vec![BeadCancelVerdictWire {
            key: "/runs/agent".to_string(),
            verdict: Stop,
            reason: None,
            bead_id: Some("s-1.1".to_string()),
            canceled_bead_id: Some("s-1".to_string()),
            close_event_id: Some("e1".to_string()),
        }]
    );
}

#[test]
fn a_canceled_ancestor_covers_every_bead_below_it() {
    let beads = [
        canceled("s-1", None, "e1"),
        // Created after the cancel, so nothing closed it.
        open("s-1.1", Some("s-1")),
        open("s-1.1.1", Some("s-1.1")),
        // Finished before the cancel; its agent may still be running.
        closed("s-1.1.2", Some("s-1.1"), "e0", Done, Some(Agent)),
        // An agent dropped this phase itself, then a person canceled it all.
        closed("s-1.1.3", Some("s-1.1"), "e0b", Canceled, Some(Agent)),
    ];
    for bead in ["s-1", "s-1.1", "s-1.1.1", "s-1.1.2", "s-1.1.3"] {
        assert_eq!(outcome(&beads, launched_for(bead)), STOPPED, "{bead}");
    }
}

#[test]
fn a_canceled_child_leaves_its_parent_and_siblings_running() {
    let beads = [
        open("s-1", None),
        canceled("s-1.1", Some("s-1"), "e1"),
        open("s-1.2", Some("s-1")),
        // Not a child of s-1.1, however alike the IDs look.
        open("s-1.10", Some("s-1")),
        open("s-11", None),
    ];
    for bead in ["s-1", "s-1.2", "s-1.10", "s-11"] {
        assert_eq!(outcome(&beads, launched_for(bead)), UNTOUCHED, "{bead}");
    }
}

#[test]
fn keeping_the_agents_lasts_until_another_cancel_covers_them() {
    let phase = kept(canceled("s-1.1", Some("s-1"), "e1"));
    let agent = launched_for("s-1.1");
    assert_eq!(
        outcome(&[open("s-1", None), phase.clone()], agent.clone()),
        left(KeepAgents)
    );
    assert_eq!(
        outcome(
            &[kept(canceled("s-1", None, "e2")), phase.clone()],
            agent.clone()
        ),
        left(KeepAgents)
    );
    assert_eq!(
        outcome(&[canceled("s-1", None, "e2"), phase], agent),
        STOPPED
    );
}

#[test]
fn a_launch_knows_the_cancels_that_came_before_it() {
    let agent = knowing(launched_for("s-1"), "e1");
    assert_eq!(
        outcome(&[canceled("s-1", None, "e1")], agent.clone()),
        left(LaunchedAfterCancel)
    );
    // Reopened, then canceled again.
    assert_eq!(outcome(&[open("s-1", None)], agent.clone()), UNTOUCHED);
    assert_eq!(
        outcome(&[canceled("s-1", None, "e2")], agent),
        STOPPED,
        "a different event is a new cancel"
    );
}

#[test]
fn a_launch_under_a_canceled_tree_knows_every_close_in_it() {
    let tree = [
        canceled("s-1", None, "e3"),
        canceled("s-1.1", Some("s-1"), "e2"),
        canceled("s-1.1.1", Some("s-1.1"), "e1"),
    ];
    let agent = knowing(launched_for("s-1.1.1"), "e3");
    assert_eq!(outcome(&tree, agent), left(LaunchedAfterCancel));

    // Launched on a finished phase, before its epic was canceled.
    let epic = [
        canceled("s-1", None, "e9"),
        closed("s-1.1", Some("s-1"), "e1", Done, Some(Agent)),
    ];
    assert_eq!(
        outcome(&epic, knowing(launched_for("s-1.1"), "e1")),
        STOPPED
    );
}

#[test]
fn a_covered_turn_that_is_hijacked_ended_or_finishing_is_not_stopped() {
    let beads = [canceled("s-1", None, "e1")];
    let turn = |change: fn(&mut BeadCancelAgentWire)| {
        let mut agent = launched_for("s-1");
        change(&mut agent);
        outcome(&beads, agent)
    };
    assert_eq!(turn(|agent| agent.hijacked = true), left(Hijacked));
    assert_eq!(turn(|agent| agent.settled = true), left(Settled));
    // A hijack settles its turn and still holds the workspace.
    assert_eq!(
        turn(|agent| {
            agent.hijacked = true;
            agent.settled = true;
        }),
        left(Hijacked)
    );
    for phase in ["provider_done", "finalizing", "HANDOFF"] {
        let mut agent = launched_for("s-1");
        agent.turn_phase = Some(phase.to_string());
        assert_eq!(outcome(&beads, agent), (LetFinish, None), "{phase}");
    }
    assert_eq!(
        turn(|agent| agent.finalizer_phase = Some("executing".to_string())),
        (LetFinish, None)
    );
    assert_eq!(
        turn(|agent| agent.turn_phase = Some("provider_running".to_string())),
        STOPPED
    );
}

#[test]
fn an_unknown_or_blank_bead_covers_nobody() {
    let beads = [canceled("s-1", None, "e1")];
    assert_eq!(outcome(&beads, launched_for("s-2")), UNTOUCHED);
    assert_eq!(outcome(&beads, launched_for("  ")), UNTOUCHED);
    let verdict = &judge(&beads, &[older("/runs/s-1", None, None)])[0];
    assert_eq!(verdict.verdict, NotCovered);
    assert_eq!(verdict.bead_id, None);
}

#[test]
fn a_parent_cycle_ends() {
    let beads = [open("s-1", Some("s-2")), open("s-2", Some("s-1"))];
    assert_eq!(outcome(&beads, launched_for("s-1")), UNTOUCHED);
}

#[test]
fn older_swarm_members_follow_the_member_that_holds_the_bead() {
    let beads = [canceled("s-1", None, "e1")];
    let clan = Some(("research.s-1", "g1"));
    let agents = [
        older("/runs/plan", Some("s-1"), clan),
        older("/runs/researcher", None, clan),
        // The same names, launched again later or for another bead.
        older("/runs/next-generation", None, Some(("research.s-1", "g2"))),
        older("/runs/similar-clan", None, Some(("research.s-10", "g1"))),
        older("/runs/no-clan", None, None),
        BeadCancelAgentWire {
            agent_clan: Some("research.s-1".to_string()),
            ..older("/runs/no-generation", None, None)
        },
    ];
    assert_eq!(
        outcomes(&beads, &agents),
        vec![STOPPED, STOPPED, UNTOUCHED, UNTOUCHED, UNTOUCHED, UNTOUCHED]
    );
    assert_eq!(
        judge(&beads, &agents)[1].bead_id.as_deref(),
        Some("s-1"),
        "the verdict names the clan's bead"
    );

    // The member that names the bead may have ended already.
    let mut planner = older("/runs/plan", Some("s-1"), clan);
    planner.settled = true;
    assert_eq!(
        outcomes(&beads, &[older("/runs/researcher", None, clan), planner]),
        vec![STOPPED, left(Settled)]
    );
}

#[test]
fn a_clan_that_records_launch_beads_vouches_for_nobody() {
    let clan = Some(("research.s-1", "g1"));
    let planner = BeadCancelAgentWire {
        launch_bead_id: Some("s-1".to_string()),
        ..older("/runs/plan", Some("s-1"), clan)
    };
    let guest = older("/runs/guest", None, clan);
    assert_eq!(
        outcomes(&[canceled("s-1", None, "e1")], &[planner, guest]),
        vec![STOPPED, UNTOUCHED]
    );
}

#[test]
fn older_epic_members_follow_their_own_phase() {
    let clan = Some(("s-1", "g1"));
    let worker = |key: &str, bead: &str| BeadCancelAgentWire {
        epic_bead_id: Some("s-1".to_string()),
        ..older(key, Some(bead), clan)
    };
    let agents = [
        worker("/runs/one", "s-1.1"),
        worker("/runs/two", "s-1.2"),
        worker("/runs/land", "s-1"),
        older("/runs/helper", None, clan),
    ];
    let phase_canceled = [
        open("s-1", None),
        canceled("s-1.1", Some("s-1"), "e1"),
        open("s-1.2", Some("s-1")),
    ];
    assert_eq!(
        outcomes(&phase_canceled, &agents),
        vec![STOPPED, UNTOUCHED, UNTOUCHED, UNTOUCHED]
    );
    let epic_canceled = [
        canceled("s-1", None, "e3"),
        canceled("s-1.1", Some("s-1"), "e1"),
        canceled("s-1.2", Some("s-1"), "e2"),
    ];
    assert_eq!(outcomes(&epic_canceled, &agents), vec![STOPPED; 4]);
}

#[test]
fn an_older_clan_that_works_on_two_beads_belongs_to_neither() {
    let clan = Some(("mixed", "g1"));
    let agents = [
        older("/runs/a", Some("s-1"), clan),
        older("/runs/b", Some("s-2"), clan),
        older("/runs/c", None, clan),
    ];
    assert_eq!(
        outcomes(&[canceled("s-1", None, "e1"), open("s-2", None)], &agents),
        vec![STOPPED, UNTOUCHED, UNTOUCHED]
    );
}

// --- Facts read from real stores -----------------------------------------

struct Store {
    _temp: tempfile::TempDir,
    dir: PathBuf,
    task: String,
    epic: String,
    phases: Vec<String>,
}

fn at(minute: u32) -> Option<String> {
    Some(format!("2026-01-02T00:{minute:02}:00Z"))
}

fn create(
    dir: &Path,
    issue_type: IssueTypeWire,
    parent_id: Option<&str>,
) -> String {
    let task = issue_type == IssueTypeWire::Task;
    let plan = issue_type == IssueTypeWire::Plan;
    create_issue(
        dir,
        BeadCreateRequestWire {
            title: "Worked bead".to_string(),
            tier: plan.then_some(BeadTierWire::Epic),
            size: (!plan).then_some(PhaseSizeWire::Small),
            task_type: task.then(|| "bug".to_string()),
            issue_type,
            parent_id: parent_id.map(str::to_string),
            now: at(0),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
    .id
}

/// A task that sponsors an epic with two phases.
fn store() -> Store {
    let temp = tempfile::tempdir().unwrap();
    init_store(temp.path(), "beads", "s", "owner@example.com").unwrap();
    let dir = temp.path().join("beads");
    let task = create(&dir, IssueTypeWire::Task, None);
    let epic = create(&dir, IssueTypeWire::Plan, Some(&task));
    let phases = (0..2)
        .map(|_| create(&dir, IssueTypeWire::Phase, Some(&epic)))
        .collect();
    Store {
        _temp: temp,
        dir,
        task,
        epic,
        phases,
    }
}

impl Store {
    fn close(
        &self,
        id: &str,
        resolution: BeadResolutionWire,
        origin: Option<BeadEventOriginWire>,
        keep_agents: bool,
        minute: u32,
    ) {
        let force = resolution != Done;
        with_mutation_origin(origin, || {
            close_issues_with_note_and_provenance(
                &self.dir,
                &[id.to_string()],
                Some("Not needed".to_string()),
                Some(resolution),
                force,
                None,
                None,
                at(minute),
                None,
                None,
                keep_agents,
            )
        })
        .unwrap();
    }

    fn reopen(&self, id: &str, minute: u32) {
        open_issue(&self.dir, id, at(minute)).unwrap();
    }

    fn facts(&self, id: &str) -> Vec<BeadCancelBeadWire> {
        bead_cancel_facts(&self.dir, &[id.to_string()]).unwrap()
    }

    fn launch(&self, id: &str) -> BeadCancelAgentWire {
        let ids = [id.to_string()];
        BeadCancelAgentWire {
            launch_bead_close_event: bead_launch_close_events(&self.dir, &ids)
                .unwrap()
                .remove(id),
            ..launched_for(id)
        }
    }

    fn outcome(&self, agent: &BeadCancelAgentWire) -> Outcome {
        let bead = agent.launch_bead_id.as_deref().unwrap();
        outcome(&self.facts(bead), agent.clone())
    }

    fn close_event(&self, id: &str) -> BeadEventRecordWire {
        let (_manifest, streams) = read_event_store(&self.dir).unwrap();
        streams
            .into_iter()
            .flat_map(|stream| stream.events)
            .rfind(|event| event.issue_id == id)
            .unwrap()
    }
}

#[test]
fn facts_carry_the_lineage_and_leave_out_unknown_beads() {
    let store = store();
    let phase = &store.phases[0];
    let facts = bead_cancel_facts(
        &store.dir,
        &["s-missing".to_string(), phase.clone()],
    )
    .unwrap();
    assert_eq!(
        facts,
        vec![
            open(&store.task, None),
            open(&store.epic, Some(&store.task)),
            open(phase, Some(&store.epic)),
        ]
    );
    assert_eq!(
        bead_launch_close_events(&store.dir, std::slice::from_ref(phase))
            .unwrap(),
        Default::default()
    );
}

#[test]
fn canceling_a_task_covers_its_epic_and_every_phase() {
    let store = store();
    let beads: Vec<&String> = [&store.task, &store.epic]
        .into_iter()
        .chain(&store.phases)
        .collect();
    let agents: Vec<_> = beads.iter().map(|id| store.launch(id)).collect();
    store.close(&store.task, Canceled, Some(Bridge), false, 1);
    for agent in &agents {
        assert_eq!(store.outcome(agent), STOPPED);
    }

    // A launch on any of the canceled beads now is on purpose.
    for id in &beads {
        let agent = store.launch(id);
        assert_eq!(
            agent.launch_bead_close_event.as_deref(),
            Some(store.close_event(&store.task).event_id.as_str())
        );
        assert_eq!(store.outcome(&agent), left(LaunchedAfterCancel));
    }

    // Beads created under the canceled task are covered from the start.
    let late = create(&store.dir, IssueTypeWire::Plan, Some(&store.task));
    let agent = store.launch(&late);
    assert_eq!(agent.launch_bead_close_event, None);
    assert_eq!(store.outcome(&agent), STOPPED);

    // Reopening a phase reopens everything above it.
    store.reopen(&store.phases[0], 2);
    assert_eq!(store.outcome(&agents[2]), UNTOUCHED);
    store.close(&store.phases[0], Canceled, Some(Human), false, 3);
    assert_eq!(store.outcome(&agents[2]), STOPPED);
}

#[test]
fn keep_agents_is_saved_on_every_close_and_absent_by_default() {
    let store = store();
    let agent = store.launch(&store.phases[0]);
    store.close(&store.epic, Canceled, Some(Human), true, 1);
    for id in [&store.epic, &store.phases[0], &store.phases[1]] {
        let event = serde_json::to_value(store.close_event(id)).unwrap();
        assert_eq!(event["payload"]["keep_agents"], true, "{id}");
    }
    assert_eq!(store.outcome(&agent), left(KeepAgents));

    store.close(&store.task, Canceled, Some(Human), false, 2);
    let event = serde_json::to_value(store.close_event(&store.task)).unwrap();
    assert!(event["payload"].get("keep_agents").is_none());
    assert_eq!(store.outcome(&agent), STOPPED);
}

#[test]
fn an_update_that_closes_or_cancels_a_bead_counts_as_its_close() {
    let store = store();
    let agent = store.launch(&store.phases[0]);
    let update = |resolution, minute| {
        with_mutation_origin(Some(Human), || {
            update_issue(
                &store.dir,
                &store.phases[0],
                BeadUpdateFieldsWire {
                    status: Some("closed".to_string()),
                    closed_at: Some(at(minute)),
                    resolution: Some(Some(resolution)),
                    now: at(minute),
                    ..Default::default()
                },
            )
        })
        .unwrap()
    };
    update(Done, 1);
    let done = store.launch(&store.phases[0]);
    assert!(done.launch_bead_close_event.is_some());
    assert_eq!(store.outcome(&agent), UNTOUCHED);

    // Turning a finished bead into a canceled one is a new decision.
    update(Canceled, 2);
    assert_eq!(store.outcome(&agent), STOPPED);
    assert_eq!(store.outcome(&done), STOPPED);
}

#[test]
fn an_agents_own_cancel_and_an_unmarked_one_stop_nobody() {
    for origin in [Some(Agent), None] {
        let store = store();
        let agent = store.launch(&store.phases[1]);
        store.close(&store.task, Canceled, origin, false, 1);
        assert_eq!(store.outcome(&agent), left(NotCanceledByPerson));
    }
}
