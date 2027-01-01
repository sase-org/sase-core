//! Unread-change tests over real mutations, merges, and older events.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use super::unread::unread_changes_from_streams;
use super::*;
use crate::artifact_link::{ArtifactLinkOriginWire, BeadLinkDirectionWire};
use crate::bead::contribution::BeadContributionOutcomeWire;
use crate::bead::events::{
    merge_bead_event_streams, BeadEventOriginWire, BeadEventStreamWire,
};
use crate::bead::jsonl::read_event_store;
use crate::bead::mutation::*;
use crate::bead::touch_member_query::{
    BeadTouchMemberQueryWire, TouchMemberWire, TouchOwnerWire,
};
use crate::bead::wire::{
    BeadError, BeadResolutionWire, BeadReturnOutcomeWire, BeadTierWire,
    IssueTypeWire, PhaseSizeWire,
};
use BeadChangeKindWire::{
    Canceled, Closed, FieldsEdited, NoteAdded, NoteEdited, NoteRemoved,
    Reopened,
};
use BeadEventOriginWire::{Agent, Bridge, Host, Human};

const ME: &str = "bryan.athena.worker";
const OTHER: &str = "bryan.athena.reviewer";
const OWNER: &str = "owner@example.com";

struct Store {
    _temp: tempfile::TempDir,
    dir: PathBuf,
    id: String,
}

fn at(minute: u32) -> Option<String> {
    Some(format!("2026-01-02T00:{minute:02}:00Z"))
}

fn create(dir: &Path, created_by: &str, issue_type: IssueTypeWire) -> String {
    let task = issue_type == IssueTypeWire::Task;
    create_issue(
        dir,
        BeadCreateRequestWire {
            title: "Worked bead".to_string(),
            tier: (!task).then_some(BeadTierWire::Epic),
            size: task.then_some(PhaseSizeWire::Small),
            task_type: task.then(|| "bug".to_string()),
            issue_type,
            created_by: Some(created_by.to_string()),
            now: at(0),
            ..Default::default()
        },
    )
    .unwrap()
    .issue
    .unwrap()
    .id
}

fn store(created_by: &str) -> Store {
    let temp = tempfile::tempdir().unwrap();
    init_store(temp.path(), "beads", "sase", OWNER).unwrap();
    let dir = temp.path().join("beads");
    let id = create(&dir, created_by, IssueTypeWire::Task);
    Store {
        _temp: temp,
        dir,
        id,
    }
}

fn request() -> BeadUnreadChangesRequestWire {
    BeadUnreadChangesRequestWire {
        seen_ids: BTreeSet::new(),
        session: BeadTouchMemberQueryWire {
            members: vec![TouchMemberWire {
                globalized_name: ME.to_string(),
                local_name: Some("worker".to_string()),
            }],
            owner: Some(TouchOwnerWire {
                username: "bryan".to_string(),
                machine_name: "athena".to_string(),
            }),
            known_owner_roots: Vec::new(),
        },
        other_agents: true,
    }
}

fn unread(store: &Store) -> Vec<BeadChangeWire> {
    unread_bead_changes(&store.dir, &store.id, &request())
        .unwrap()
        .changes
}

fn kinds(store: &Store) -> Vec<BeadChangeKindWire> {
    unread(store).iter().map(|change| change.kind).collect()
}

fn stream(store: &Store) -> BeadEventStreamWire {
    let (_manifest, streams) = read_event_store(&store.dir).unwrap();
    streams
        .into_iter()
        .find(|stream| stream.stream_id == store.id)
        .unwrap()
}

fn note(
    store: &Store,
    origin: Option<BeadEventOriginWire>,
    author: &str,
    text: &str,
    minute: u32,
) {
    with_mutation_origin(origin, || {
        append_issue_note(
            &store.dir,
            &store.id,
            text,
            Some(author.to_string()),
            at(minute),
            None,
        )
    })
    .unwrap();
}

fn update(
    store: &Store,
    origin: Option<BeadEventOriginWire>,
    actor: Option<&str>,
    fields: BeadUpdateFieldsWire,
) {
    with_mutation_origin(origin, || {
        update_issue(
            &store.dir,
            &store.id,
            BeadUpdateFieldsWire {
                actor: actor.map(str::to_string),
                now: at(5),
                ..fields
            },
        )
    })
    .unwrap();
}

fn describe(text: &str) -> BeadUpdateFieldsWire {
    BeadUpdateFieldsWire {
        description: Some(text.to_string()),
        ..Default::default()
    }
}

fn close(
    store: &Store,
    origin: Option<BeadEventOriginWire>,
    actor: &str,
    resolution: Option<BeadResolutionWire>,
    minute: u32,
) {
    with_mutation_origin(origin, || {
        close_issues_with_note(
            &store.dir,
            std::slice::from_ref(&store.id),
            None,
            resolution,
            false,
            None,
            Some(actor.to_string()),
            at(minute),
            None,
        )
    })
    .unwrap();
}

fn reopen(store: &Store, origin: Option<BeadEventOriginWire>, minute: u32) {
    with_mutation_origin(origin, || {
        open_issue_with_actor(
            &store.dir,
            &store.id,
            Some(OWNER.to_string()),
            at(minute),
        )
    })
    .unwrap();
}

#[test]
fn notes_must_be_read_when_added_edited_or_removed() {
    let store = store(OTHER);
    note(&store, Some(Human), OWNER, "Keep the JSON shape.", 1);
    let note_id = stream(&store).events.last().unwrap().event_id.clone();
    with_mutation_origin(Some(Bridge), || {
        edit_issue_note(
            &store.dir,
            &store.id,
            &note_id,
            "Keep it exactly.",
            Some(OWNER.to_string()),
            at(2),
            None,
        )
        .unwrap();
        remove_issue_note(
            &store.dir,
            &store.id,
            &note_id,
            Some(OWNER.to_string()),
            at(3),
        )
        .unwrap();
    });

    assert_eq!(kinds(&store), [NoteAdded, NoteEdited, NoteRemoved]);
    let changes = unread(&store);
    assert_eq!(changes[0].event_id, note_id);
    assert_eq!(changes[0].actor.as_deref(), Some(OWNER));
    assert_eq!(changes[0].timestamp, "2026-01-02T00:01:00Z");
    assert_eq!(
        changes
            .iter()
            .map(|change| change.origin)
            .collect::<Vec<_>>(),
        [Human, Bridge, Bridge]
    );
}

#[test]
fn text_edits_name_only_the_fields_that_changed() {
    let store = store(OTHER);
    update(
        &store,
        Some(Human),
        None,
        BeadUpdateFieldsWire {
            // Sent but unchanged, so it must not be reported.
            title: Some("Worked bead".to_string()),
            description: Some("New scope".to_string()),
            design: Some("plan:202601/new.md".to_string()),
            task_type_fields: Some(
                [("target".to_string(), "core".to_string())].into(),
            ),
            assignee: Some("someone".to_string()),
            ..Default::default()
        },
    );
    update(
        &store,
        Some(Human),
        None,
        BeadUpdateFieldsWire {
            title: Some("Renamed".to_string()),
            ..Default::default()
        },
    );

    let changes = unread(&store);
    assert_eq!(kinds(&store), [FieldsEdited, FieldsEdited]);
    assert_eq!(
        changes[0].fields,
        ["description", "design", "task_type_fields"]
    );
    assert_eq!(changes[1].fields, ["title"]);
    // The store owner made the edit, not the agent that created the bead.
    assert_eq!(changes[0].actor.as_deref(), Some(OWNER));
}

#[test]
fn closing_canceling_and_reopening_must_be_read() {
    let store = store(OTHER);
    close(&store, Some(Human), OWNER, None, 1);
    reopen(&store, Some(Human), 2);
    close(
        &store,
        Some(Human),
        OWNER,
        Some(BeadResolutionWire::Canceled),
        3,
    );
    update(
        &store,
        Some(Human),
        None,
        BeadUpdateFieldsWire {
            status: Some("in_progress".to_string()),
            title: Some("Renamed on reopen".to_string()),
            ..Default::default()
        },
    );
    close(
        &store,
        Some(Human),
        OWNER,
        Some(BeadResolutionWire::Superseded),
        6,
    );

    assert_eq!(
        kinds(&store),
        [Closed, Reopened, Canceled, Reopened, Closed]
    );
    // One event that reopened and edited the bead stays one change.
    assert_eq!(unread(&store)[3].fields, ["title"]);
}

#[test]
fn moving_a_claimed_bead_back_to_open_is_not_a_reopen() {
    let store = store(OTHER);
    update(
        &store,
        Some(Human),
        None,
        BeadUpdateFieldsWire {
            status: Some("in_progress".to_string()),
            ..Default::default()
        },
    );
    reopen(&store, Some(Human), 6);

    assert_eq!(kinds(&store), []);
}

#[test]
fn bookkeeping_never_notifies_even_from_a_person() {
    let store = store(OTHER);
    let epic = create(&store.dir, OWNER, IssueTypeWire::Plan);
    let (dir, id) = (store.dir.as_path(), store.id.as_str());
    let now = at(9);
    with_mutation_origin(Some(Human), || -> Result<(), BeadError> {
        let reference = ["plan:202601/x.md".to_string()];
        add_bead_references(dir, id, &reference, now.clone())?;
        remove_bead_references(dir, id, &reference, now.clone())?;
        add_dependency(dir, id, &epic, now.clone())?;
        remove_dependencies(dir, id, std::slice::from_ref(&epic), now.clone())?;
        add_bead_link(
            dir,
            id,
            "plan:202601/x.md",
            "related",
            "Background for the fix.",
            ArtifactLinkOriginWire::Manual,
            BeadLinkDirectionWire::Out,
            1,
            now.clone(),
            None,
        )?;
        update_issue(
            dir,
            id,
            BeadUpdateFieldsWire {
                assignee: Some("someone".to_string()),
                size: Some(PhaseSizeWire::Large),
                model: Some("claude/opus".to_string()),
                now: now.clone(),
                ..Default::default()
            },
        )?;
        snooze_task(
            dir,
            id,
            "2026-02-01T00:00:00Z",
            Some(1),
            "later",
            OWNER,
            now.clone(),
        )?;
        cancel_task_snooze(dir, id, OWNER, now.clone())?;
        snooze_task(
            dir,
            id,
            "2026-02-01T00:00:00Z",
            Some(1),
            "later",
            OWNER,
            now.clone(),
        )?;
        // The +1 also wakes the snooze, which writes its own note.
        add_task_plus_one(
            dir,
            id,
            "bryan.athena.reporter",
            "saw it too",
            &[],
            now.clone(),
            None,
            None,
        )?;
        claim_for_agent_launch(
            dir,
            id,
            ME,
            now.clone(),
            &BeadLaunchClaimContextWire::default(),
        )?;
        record_bead_return(
            dir,
            id,
            BeadRecordReturnRequestWire {
                outcome: BeadReturnOutcomeWire::Done,
                summary: "Fixed.".to_string(),
                verify: "Ran the tests.".to_string(),
                no_evidence: Some("No artifact.".to_string()),
                now: now.clone(),
                ..Default::default()
            },
        )?;
        record_bead_contribution(dir, id, contribution(OTHER, now.clone()))?;
        mark_ready_to_work(dir, &epic, now.clone())?;
        unmark_ready_to_work(dir, &epic, now.clone())?;
        Ok(())
    })
    .unwrap();

    assert_eq!(unread(&store), []);
    let on_epic = unread_bead_changes(&store.dir, &epic, &request()).unwrap();
    assert_eq!(on_epic.changes, []);
    // The snooze and wake notes were written, just never as changes.
    let notes = stream(&store)
        .events
        .iter()
        .filter(|event| event.event_id.contains(":note_appended:"))
        .count();
    assert_eq!(notes, 3);
    // A note after a snooze is still a note.
    note(&store, Some(Human), OWNER, "One more thing.", 10);
    assert_eq!(kinds(&store), [NoteAdded]);
}

fn contribution(
    agent: &str,
    now: Option<String>,
) -> BeadRecordContributionRequestWire {
    BeadRecordContributionRequestWire {
        agent: agent.to_string(),
        outcome: BeadContributionOutcomeWire::Done,
        cause: None,
        summary: Some("Order by creation date".to_string()),
        model: None,
        started_at: None,
        finished_at: None,
        tries: 1,
        refs: Vec::new(),
        more_refs: 0,
        unread: Vec::new(),
        recorded_by: None,
        now,
    }
}

#[test]
fn a_contribution_is_never_a_change_whoever_saves_it() {
    for origin in [None, Some(Human), Some(Bridge), Some(Agent), Some(Host)] {
        let store = store(OTHER);
        with_mutation_origin(origin, || {
            record_bead_contribution(
                &store.dir,
                &store.id,
                BeadRecordContributionRequestWire {
                    recorded_by: Some(OWNER.to_string()),
                    ..contribution(OTHER, at(1))
                },
            )
        })
        .unwrap();
        assert_eq!(unread(&store), [], "{origin:?}");
    }
}

#[test]
fn host_writes_never_notify_whoever_they_name() {
    let store = store(OTHER);
    note(&store, Some(Host), OTHER, "STITCH FAILED: retrying", 1);
    update(&store, Some(Host), None, describe("Rewritten by a repair"));
    close(&store, Some(Host), OTHER, None, 6);

    assert_eq!(kinds(&store), []);
}

#[test]
fn a_session_never_has_to_read_its_own_changes() {
    let store = store(OTHER);
    note(&store, Some(Agent), ME, "Found the cause.", 1);
    note(&store, Some(Agent), "worker", "Recorded by local name.", 2);
    update(&store, Some(Agent), Some(ME), describe("Clarified scope"));
    close(&store, Some(Agent), ME, None, 6);

    assert_eq!(kinds(&store), []);
}

#[test]
fn another_agents_changes_follow_the_callers_policy() {
    let store = store(OTHER);
    note(&store, Some(Agent), OTHER, "Your change broke CI.", 1);
    close(&store, Some(Agent), OTHER, None, 2);
    note(&store, Some(Human), OWNER, "Please fix that.", 3);

    assert_eq!(kinds(&store), [NoteAdded, Closed, NoteAdded]);
    let without_agents = BeadUnreadChangesRequestWire {
        other_agents: false,
        ..request()
    };
    let changes = unread_bead_changes(&store.dir, &store.id, &without_agents)
        .unwrap()
        .changes;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].origin, Human);
}

#[test]
fn edits_by_others_are_unread_on_a_bead_the_session_created() {
    let store = store(ME);
    update(&store, Some(Human), None, describe("Edited by a person"));
    update(&store, Some(Agent), Some(OTHER), describe("By an agent"));
    // A person's change stays theirs even if it carries the agent's name.
    note(&store, Some(Human), ME, "Typed in the agent's shell.", 6);
    // An older writer recorded only the creator, so this may be anyone's.
    update(&store, None, None, describe("By an older version"));

    let changes = unread(&store);
    assert_eq!(
        kinds(&store),
        [FieldsEdited, FieldsEdited, NoteAdded, FieldsEdited]
    );
    assert_eq!(
        changes
            .iter()
            .map(|change| change.actor.as_deref())
            .collect::<Vec<_>>(),
        [Some(OWNER), Some(OTHER), Some(ME), None]
    );
}

#[test]
fn events_without_an_origin_are_classified_by_actor_name() {
    let store = store(OTHER);
    note(&store, None, OWNER, "From an older sase.", 1);
    note(&store, None, OTHER, "From an older agent.", 2);
    note(&store, None, ME, "From this agent.", 3);

    let changes = unread(&store);
    assert_eq!(
        changes
            .iter()
            .map(|change| (change.origin, change.actor.as_deref()))
            .collect::<Vec<_>>(),
        [(Human, Some(OWNER)), (Agent, Some(OTHER))]
    );
}

#[test]
fn seen_events_stay_read_and_new_ones_do_not() {
    let store = store(OTHER);
    note(&store, Some(Human), OWNER, "First.", 1);
    let first = unread_bead_changes(&store.dir, &store.id, &request()).unwrap();
    assert_eq!(first.changes.len(), 1);
    assert_eq!(first.event_ids.len(), 2);
    note(&store, Some(Human), OWNER, "Second.", 2);

    let seen = BeadUnreadChangesRequestWire {
        seen_ids: first.event_ids.into_iter().collect(),
        ..request()
    };
    let changes = unread_bead_changes(&store.dir, &store.id, &seen)
        .unwrap()
        .changes;
    assert_eq!(changes.len(), 1);
    assert_eq!(changes[0].timestamp, "2026-01-02T00:02:00Z");
}

#[test]
fn an_event_merged_in_late_with_an_old_timestamp_is_unread() {
    let store = store(OTHER);
    let base = stream(&store);
    note(&store, Some(Human), OWNER, "Written first, elsewhere.", 1);
    let mut theirs = stream(&store);
    let late = theirs.events.pop().unwrap();
    note(&store, Some(Human), OWNER, "Written later, here.", 30);
    // `ours` is this clone before the sync: it never had the early note.
    let mut ours = stream(&store);
    ours.events.retain(|event| event != &late);
    theirs.events.push(late.clone());

    let before =
        unread_changes_from_streams(&[ours.clone()], &store.id, &request())
            .unwrap();
    let seen = BeadUnreadChangesRequestWire {
        seen_ids: before.event_ids.iter().cloned().collect(),
        ..request()
    };
    let merged = merge_bead_event_streams(&base, &ours, &theirs).unwrap();
    let after =
        unread_changes_from_streams(&[merged], &store.id, &seen).unwrap();

    assert_eq!(before.changes.len(), 1);
    assert_eq!(after.changes.len(), 1);
    assert_eq!(after.changes[0].event_id, late.event_id);
    assert!(after.changes[0].timestamp < before.changes[0].timestamp);
}

#[test]
fn a_removed_bead_has_nothing_to_read_and_an_unknown_one_errors() {
    let store = store(OTHER);
    note(&store, Some(Human), OWNER, "Never mind.", 1);
    remove_issue(&store.dir, &store.id).unwrap();
    assert_eq!(kinds(&store), []);

    let error =
        unread_bead_changes(&store.dir, "sase-404", &request()).unwrap_err();
    assert_eq!(error.message, "Issue not found: sase-404");
}

#[test]
fn an_answer_never_carries_note_or_field_text() {
    let store = store(OTHER);
    note(&store, Some(Human), OWNER, "SECRET note", 1);
    update(&store, Some(Human), None, describe("SECRET description"));

    let answer =
        unread_bead_changes(&store.dir, &store.id, &request()).unwrap();
    assert_eq!(answer.changes.len(), 2);
    assert!(!serde_json::to_string(&answer).unwrap().contains("SECRET"));
}

#[test]
fn the_caller_must_state_its_policy_on_other_agents() {
    let error = serde_json::from_value::<BeadUnreadChangesRequestWire>(
        serde_json::json!({"seen_ids": []}),
    )
    .unwrap_err();
    assert!(error.to_string().contains("other_agents"), "{error}");
}
