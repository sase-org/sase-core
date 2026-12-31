//! Merge tests, covering `super::super::merge`: three-way plus-one
//! merges and concurrent-mint relocation.

use std::collections::BTreeSet;

use crate::bead::wire::{
    IssueTypeWire, IssueWire, PhaseSizeWire, StatusWire,
    TaskPlusOneEvidenceWire,
};
use crate::bead::works_on::{BeadWorksOnWire, BEAD_WORKS_ON_CLOSE_WHEN_DONE};

use super::super::import::PendingEvent;
use super::super::*;
use super::support::*;

fn task_issue() -> IssueWire {
    let mut issue = issue_with_refs(Vec::new());
    issue.id = "sase-task".to_string();
    issue.title = "Task".to_string();
    issue.issue_type = IssueTypeWire::Task;
    issue.tier = None;
    issue.created_by = "creator-agent".to_string();
    issue.size = Some(PhaseSizeWire::Small);
    issue
}

fn plus_one_event(event_id: &str, reporter: &str) -> BeadEventRecordWire {
    let evidence = TaskPlusOneEvidenceWire {
        timestamp: "2026-01-02T00:00:00Z".to_string(),
        observed_since: None,
        reporter: reporter.to_string(),
        note: "independent reproduction".to_string(),
        refs: Vec::new(),
        attachments: Vec::new(),
    };
    BeadEventRecordWire {
        schema_version: BEAD_EVENT_SCHEMA_VERSION,
        event_id: event_id.to_string(),
        timestamp: evidence.timestamp.clone(),
        actor: reporter.to_string(),
        origin: None,
        operation: BeadEventOperationWire::TaskPlusOneRecorded,
        issue_id: "sase-task".to_string(),
        payload: BeadEventPayloadWire::TaskPlusOneRecorded { evidence },
    }
}

#[test]
fn three_way_merge_preserves_independent_plus_ones_and_deduplicates_reporter() {
    let created = PendingEvent::created(&task_issue())
        .into_record("sase-task", 1)
        .unwrap();
    let base = BeadEventStreamWire {
        stream_id: "sase-task".to_string(),
        root_issue_id: "sase-task".to_string(),
        events: vec![created],
    };
    let mut ours = base.clone();
    ours.events.push(plus_one_event("ours-a", "agent-a"));
    ours.events.push(plus_one_event("ours-a-retry", "agent-a"));
    let mut theirs = base.clone();
    theirs.events.push(plus_one_event("theirs-b", "agent-b"));

    let merged = merge_bead_event_streams(&base, &ours, &theirs).unwrap();
    let issues = reduce_event_streams(&[merged]).unwrap();

    assert_eq!(issues[0].plus_one_count(), 2);
    assert_eq!(issues[0].status, StatusWire::Ready);
    assert_eq!(
        issues[0]
            .plus_one_evidence
            .iter()
            .map(|evidence| evidence.reporter.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["agent-a", "agent-b"])
    );
}

fn contribution_event(
    event_id: &str,
    agent: &str,
    summary: &str,
    timestamp: &str,
) -> BeadEventRecordWire {
    BeadEventRecordWire {
        schema_version: BEAD_EVENT_SCHEMA_VERSION,
        event_id: event_id.to_string(),
        timestamp: timestamp.to_string(),
        actor: agent.to_string(),
        origin: None,
        operation: BeadEventOperationWire::ContributionRecorded,
        issue_id: "sase-task".to_string(),
        payload: serde_json::from_value(serde_json::json!({
            "kind": "contribution_recorded",
            "contribution": {
                "agent": agent, "outcome": "done", "summary": summary,
            },
        }))
        .unwrap(),
    }
}

#[test]
fn contributions_from_two_machines_are_all_kept_and_the_latest_wins() {
    let created = PendingEvent::created(&task_issue())
        .into_record("sase-task", 1)
        .unwrap();
    let base = BeadEventStreamWire {
        stream_id: "sase-task".to_string(),
        root_issue_id: "sase-task".to_string(),
        events: vec![created],
    };
    let mut ours = base.clone();
    ours.events.push(contribution_event(
        "ours-a",
        "agent-a",
        "first",
        "2026-01-02T00:00:00Z",
    ));
    ours.events.push(contribution_event(
        "ours-shared",
        "agent-shared",
        "newer",
        "2026-01-02T00:05:00Z",
    ));
    let mut theirs = base.clone();
    theirs.events.push(contribution_event(
        "theirs-shared",
        "agent-shared",
        "older",
        "2026-01-02T00:01:00Z",
    ));
    theirs.events.push(contribution_event(
        "theirs-b",
        "agent-b",
        "second",
        "2026-01-02T00:02:00Z",
    ));

    // Whichever machine merges, both reach the same bead.
    for (left, right) in [(&ours, &theirs), (&theirs, &ours)] {
        let merged = merge_bead_event_streams(&base, left, right).unwrap();
        let issues = reduce_event_streams(&[merged]).unwrap();
        let rows = issues[0]
            .contributions
            .iter()
            .map(|row| (row.agent.as_str(), row.summary.as_deref().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(
            rows,
            [
                ("agent-a", "first"),
                ("agent-shared", "newer"),
                ("agent-b", "second"),
            ]
        );
        assert_eq!(issues[0].updated_at, task_issue().updated_at);
    }
}

/// Build one side of a concurrent mint: same id, different bead.
fn colliding_stream(
    issue_id: &str,
    title: &str,
    created_at: &str,
) -> BeadEventStreamWire {
    let created = root_created_event(issue_id, title, created_at, 1);
    BeadEventStreamWire {
        stream_id: issue_id.to_string(),
        root_issue_id: issue_id.to_string(),
        events: vec![created],
    }
}

fn root_created_event(
    issue_id: &str,
    title: &str,
    created_at: &str,
    ordinal: usize,
) -> BeadEventRecordWire {
    let mut issue = issue_with_refs(Vec::new());
    issue.id = issue_id.to_string();
    issue.title = title.to_string();
    issue.created_at = created_at.to_string();
    issue.updated_at = created_at.to_string();
    PendingEvent::created(&issue)
        .into_record(issue_id, ordinal)
        .unwrap()
}

fn empty_stream(stream_id: &str) -> BeadEventStreamWire {
    BeadEventStreamWire {
        stream_id: stream_id.to_string(),
        root_issue_id: stream_id.to_string(),
        events: Vec::new(),
    }
}

fn issue_removed_event(
    stream_id: &str,
    issue_id: &str,
    removed_ids: &[&str],
    timestamp: &str,
    ordinal: usize,
) -> BeadEventRecordWire {
    let payload = BeadEventPayloadWire::IssueRemoved {
        cascade_removed_issue_ids: removed_ids
            .iter()
            .map(|id| (*id).to_string())
            .collect(),
    };
    let actor = "owner@example.com";
    let event_id = mint_bead_event_id(
        stream_id,
        ordinal,
        timestamp,
        actor,
        BeadEventOperationWire::IssueRemoved,
        issue_id,
        &payload,
    )
    .unwrap();
    BeadEventRecordWire {
        schema_version: BEAD_EVENT_SCHEMA_VERSION,
        event_id,
        timestamp: timestamp.to_string(),
        actor: actor.to_string(),
        origin: None,
        operation: BeadEventOperationWire::IssueRemoved,
        issue_id: issue_id.to_string(),
        payload,
    }
}

#[test]
fn concurrently_minted_bead_id_relocates_instead_of_wedging_the_store() {
    let base = empty_stream("sase-ey");
    let ours = colliding_stream("sase-ey", "Ours", "2026-08-03T11:00:00Z");
    let theirs = colliding_stream("sase-ey", "Theirs", "2026-08-03T11:00:01Z");

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    assert_eq!(
        outcome.relocations,
        vec![("sase-ey".to_string(), "sase-ez".to_string())]
    );
    assert_eq!(
        outcome.relocation_records,
        vec![BeadIdRelocationWire {
            old_id: "sase-ey".to_string(),
            new_id: "sase-ez".to_string(),
            kind: BeadIdRelocationKindWire::TopLevelDuplicate,
        }]
    );
    let serialized = serde_json::to_value(&outcome).unwrap();
    assert_eq!(
        serialized["relocation_records"][0]["kind"],
        serde_json::json!("top_level_duplicate")
    );
    let relocated = outcome.relocated.clone().unwrap();
    assert_eq!(relocated.stream_id, "sase-ez");
    // Both beads survive: the published upstream creation keeps the contested
    // id, and the local creation relocates.
    let issues =
        reduce_event_streams(&[outcome.merged.clone(), relocated]).unwrap();
    assert_eq!(
        issues
            .iter()
            .map(|issue| (issue.id.as_str(), issue.title.as_str()))
            .collect::<Vec<_>>(),
        vec![("sase-ey", "Theirs"), ("sase-ez", "Ours")]
    );
}

#[test]
fn upstream_creation_keeps_the_id_when_local_is_older() {
    let base = empty_stream("sase-ey");
    let ours = colliding_stream("sase-ey", "Ours", "2026-08-03T11:00:00Z");
    let theirs = colliding_stream("sase-ey", "Theirs", "2026-08-03T11:00:01Z");

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    let issues =
        reduce_event_streams(&[outcome.merged, outcome.relocated.unwrap()])
            .unwrap();
    assert_eq!(
        issues
            .iter()
            .map(|issue| (issue.id.as_str(), issue.title.as_str()))
            .collect::<Vec<_>>(),
        vec![("sase-ey", "Theirs"), ("sase-ez", "Ours")]
    );
}

#[test]
fn upstream_creation_keeps_the_id_when_local_is_newer() {
    let base = empty_stream("sase-ey");
    let ours = colliding_stream("sase-ey", "Ours", "2026-08-03T11:00:01Z");
    let theirs = colliding_stream("sase-ey", "Theirs", "2026-08-03T11:00:00Z");

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    let issues =
        reduce_event_streams(&[outcome.merged, outcome.relocated.unwrap()])
            .unwrap();
    assert_eq!(
        issues
            .iter()
            .map(|issue| (issue.id.as_str(), issue.title.as_str()))
            .collect::<Vec<_>>(),
        vec![("sase-ey", "Theirs"), ("sase-ez", "Ours")]
    );
}

#[test]
fn relocated_events_are_reminted_onto_their_new_stream() {
    let base = empty_stream("sase-ey");
    let ours = colliding_stream("sase-ey", "Ours", "2026-08-03T11:00:00Z");
    let theirs = colliding_stream("sase-ey", "Theirs", "2026-08-03T11:00:01Z");

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    let relocated = outcome.relocated.unwrap();
    let event = &relocated.events[0];
    assert_eq!(event.issue_id, "sase-ez");
    assert!(event.event_id.starts_with("sase-ez:000001:"));
    // The relocated stream carries the local creation; upstream kept the id.
    let BeadEventPayloadWire::IssueCreated { issue } = &event.payload else {
        panic!("relocated event must be the local issue_created");
    };
    assert_eq!(issue.title.as_str(), "Ours");
    assert!(outcome
        .merged
        .events
        .iter()
        .all(|kept| kept.event_id != event.event_id));
}

/// `works_on` of the relocated copy of a colliding run that named `bead_id`.
fn relocated_works_on(bead_id: &str) -> String {
    let base = empty_stream("sase-ey");
    let theirs = colliding_stream("sase-ey", "Theirs", "2026-08-03T11:00:01Z");
    let mut run = task_issue();
    run.id = "sase-ey".to_string();
    run.works_on = Some(BeadWorksOnWire {
        bead_id: bead_id.to_string(),
        close: BEAD_WORKS_ON_CLOSE_WHEN_DONE.to_string(),
    });
    let mut ours = empty_stream("sase-ey");
    ours.events.push(
        PendingEvent::created(&run)
            .into_record("sase-ey", 1)
            .unwrap(),
    );

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();
    let issues =
        reduce_event_streams(&[outcome.merged, outcome.relocated.unwrap()])
            .unwrap();
    assert!(issues[0].works_on.is_none());
    assert_eq!(issues[1].id, "sase-ez");
    issues[1].works_on.clone().unwrap().bead_id
}

#[test]
fn a_relocated_run_still_works_on_the_same_bead() {
    assert_eq!(relocated_works_on("sase-lk"), "sase-lk");
    // Not a child of the relocated ID, only a longer ID.
    assert_eq!(relocated_works_on("sase-ey1"), "sase-ey1");
}

#[test]
fn relocation_rewrites_a_works_on_that_names_a_moved_bead() {
    assert_eq!(relocated_works_on("sase-ey.2"), "sase-ez.2");
}

#[test]
fn merging_without_a_relocation_id_still_reports_the_duplicate() {
    let base = empty_stream("sase-ey");
    let ours = colliding_stream("sase-ey", "Ours", "2026-08-03T11:00:00Z");
    let theirs = colliding_stream("sase-ey", "Theirs", "2026-08-03T11:00:01Z");

    assert_eq!(
        merge_bead_event_streams(&base, &ours, &theirs)
            .unwrap_err()
            .message,
        "duplicate issue_created event for sase-ey"
    );
}

#[test]
fn concurrently_minted_child_id_renumbers_to_a_free_sibling() {
    let base = colliding_stream("sase-ey", "Epic", "2026-08-03T11:00:00Z");
    let mut ours = base.clone();
    ours.events.push(child_created(
        "sase-ey",
        "sase-ey.1",
        "Phase ours",
        "2026-08-03T11:01:00Z",
        2,
    ));
    let mut theirs = base.clone();
    theirs.events.push(child_created(
        "sase-ey",
        "sase-ey.1",
        "Phase theirs",
        "2026-08-03T11:01:01Z",
        2,
    ));

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    assert!(outcome.relocated.is_none());
    assert_eq!(
        outcome.relocations,
        vec![("sase-ey.1".to_string(), "sase-ey.2".to_string())]
    );
    assert_eq!(
        outcome.relocation_records,
        vec![BeadIdRelocationWire {
            old_id: "sase-ey.1".to_string(),
            new_id: "sase-ey.2".to_string(),
            kind: BeadIdRelocationKindWire::ChildDuplicate,
        }]
    );
    let issues = reduce_event_streams(&[outcome.merged]).unwrap();
    assert_eq!(
        issues
            .iter()
            .map(|issue| (issue.id.as_str(), issue.title.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("sase-ey", "Epic"),
            ("sase-ey.1", "Phase theirs"),
            ("sase-ey.2", "Phase ours"),
        ]
    );
}

fn child_created(
    stream_id: &str,
    issue_id: &str,
    title: &str,
    created_at: &str,
    ordinal: usize,
) -> BeadEventRecordWire {
    let mut issue = issue_with_refs(Vec::new());
    issue.id = issue_id.to_string();
    issue.title = title.to_string();
    issue.issue_type = IssueTypeWire::Phase;
    issue.tier = None;
    issue.parent_id = Some(stream_id.to_string());
    issue.size = Some(PhaseSizeWire::Small);
    issue.created_at = created_at.to_string();
    issue.updated_at = created_at.to_string();
    PendingEvent::created(&issue)
        .into_record(stream_id, ordinal)
        .unwrap()
}

#[test]
fn published_create_remove_create_relocates_local_subtree() {
    let base = empty_stream("sase-ey");
    let mut ours =
        colliding_stream("sase-ey", "Local epic", "2026-08-03T11:00:00Z");
    ours.events.push(child_created(
        "sase-ey",
        "sase-ey.1",
        "Local phase",
        "2026-08-03T11:00:01Z",
        2,
    ));

    let mut theirs = colliding_stream(
        "sase-ey",
        "Published first epic",
        "2026-08-03T11:01:00Z",
    );
    theirs.events.push(child_created(
        "sase-ey",
        "sase-ey.1",
        "Published first phase",
        "2026-08-03T11:01:01Z",
        2,
    ));
    theirs.events.push(issue_removed_event(
        "sase-ey",
        "sase-ey",
        &["sase-ey.1"],
        "2026-08-03T11:01:02Z",
        3,
    ));
    theirs.events.push(root_created_event(
        "sase-ey",
        "Published latest epic",
        "2026-08-03T11:01:03Z",
        4,
    ));
    theirs.events.push(child_created(
        "sase-ey",
        "sase-ey.1",
        "Published latest phase",
        "2026-08-03T11:01:04Z",
        5,
    ));

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    assert_eq!(
        outcome.relocations,
        vec![("sase-ey".to_string(), "sase-ez".to_string())]
    );
    assert_eq!(outcome.merged.events.len(), theirs.events.len());
    let relocated = outcome.relocated.unwrap();
    assert_eq!(relocated.stream_id, "sase-ez");
    let issues = reduce_event_streams(&[outcome.merged, relocated]).unwrap();
    for (issue_id, title) in [
        ("sase-ey", "Published latest epic"),
        ("sase-ey.1", "Published latest phase"),
        ("sase-ez", "Local epic"),
        ("sase-ez.1", "Local phase"),
    ] {
        assert_eq!(
            issues
                .iter()
                .find(|issue| issue.id == issue_id)
                .map(|issue| issue.title.as_str()),
            Some(title)
        );
    }
}

#[test]
fn published_recreation_without_local_creation_is_not_a_collision() {
    let mut base =
        colliding_stream("sase-ey", "Original epic", "2026-08-03T11:00:00Z");
    base.events.push(issue_removed_event(
        "sase-ey",
        "sase-ey",
        &[],
        "2026-08-03T11:00:01Z",
        2,
    ));
    let mut ours = base.clone();
    let mut note = note_event("ours-note", "2026-08-03T11:00:04Z", "local");
    note.issue_id = "sase-ey".to_string();
    ours.events.push(note);
    let mut theirs = base.clone();
    theirs.events.push(root_created_event(
        "sase-ey",
        "Recreated epic",
        "2026-08-03T11:00:03Z",
        3,
    ));

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    assert!(outcome.relocated.is_none());
    assert!(outcome.relocations.is_empty());
    let issues = reduce_event_streams(&[outcome.merged]).unwrap();
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0].id, "sase-ey");
    assert_eq!(issues[0].title, "Recreated epic");
}

#[test]
fn local_recreation_of_published_tombstone_relocates() {
    let mut base =
        colliding_stream("sase-ey", "Original epic", "2026-08-03T11:00:00Z");
    base.events.push(issue_removed_event(
        "sase-ey",
        "sase-ey",
        &[],
        "2026-08-03T11:00:01Z",
        2,
    ));
    let mut ours = base.clone();
    ours.events.push(root_created_event(
        "sase-ey",
        "Unpublished recreation",
        "2026-08-03T11:00:03Z",
        3,
    ));
    let mut theirs = base.clone();
    let mut note = note_event("theirs-note", "2026-08-03T11:00:02Z", "remote");
    note.issue_id = "sase-ey".to_string();
    theirs.events.push(note);

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    assert_eq!(
        outcome.relocations,
        vec![("sase-ey".to_string(), "sase-ez".to_string())]
    );
    assert!(outcome.relocated.is_some());
}

#[test]
fn local_actions_on_published_incarnation_stay_when_recreation_moves() {
    let base =
        colliding_stream("sase-ey", "Original epic", "2026-08-03T11:00:00Z");
    let mut ours = base.clone();
    let mut old_note =
        note_event("ours-old-note", "2026-08-03T11:00:01Z", "old");
    old_note.issue_id = "sase-ey".to_string();
    ours.events.push(old_note.clone());
    let old_removal = issue_removed_event(
        "sase-ey",
        "sase-ey",
        &[],
        "2026-08-03T11:00:02Z",
        3,
    );
    ours.events.push(old_removal.clone());
    ours.events.push(root_created_event(
        "sase-ey",
        "New local incarnation",
        "2026-08-03T11:00:03Z",
        4,
    ));
    let theirs = base.clone();

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    assert!(outcome
        .merged
        .events
        .iter()
        .any(|event| event.event_id == old_note.event_id));
    assert!(outcome
        .merged
        .events
        .iter()
        .any(|event| event.event_id == old_removal.event_id));
    let relocated = outcome.relocated.unwrap();
    assert_eq!(relocated.events.len(), 1);
    assert_eq!(
        relocated.events[0].operation,
        BeadEventOperationWire::IssueCreated
    );
}

#[test]
fn ours_only_create_remove_create_history_is_not_a_collision() {
    let base = empty_stream("sase-ey");
    let mut ours = colliding_stream(
        "sase-ey",
        "First local incarnation",
        "2026-08-03T11:00:00Z",
    );
    ours.events.push(issue_removed_event(
        "sase-ey",
        "sase-ey",
        &[],
        "2026-08-03T11:00:01Z",
        2,
    ));
    ours.events.push(root_created_event(
        "sase-ey",
        "Latest local incarnation",
        "2026-08-03T11:00:02Z",
        3,
    ));

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &base,
        Some("sase-ez"),
    )
    .unwrap();

    assert!(outcome.relocated.is_none());
    assert!(outcome.relocations.is_empty());
    let issues = reduce_event_streams(&[outcome.merged]).unwrap();
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0].id, "sase-ey");
    assert_eq!(issues[0].title, "Latest local incarnation");
}

#[test]
fn recreation_of_tombstoned_child_uses_next_sibling() {
    let mut base = colliding_stream("sase-ey", "Epic", "2026-08-03T11:00:00Z");
    base.events.push(child_created(
        "sase-ey",
        "sase-ey.1",
        "Original phase",
        "2026-08-03T11:00:01Z",
        2,
    ));
    base.events.push(issue_removed_event(
        "sase-ey",
        "sase-ey.1",
        &[],
        "2026-08-03T11:00:02Z",
        3,
    ));
    let mut ours = base.clone();
    ours.events.push(child_created(
        "sase-ey",
        "sase-ey.1",
        "Local phase recreation",
        "2026-08-03T11:00:04Z",
        4,
    ));
    let mut theirs = base.clone();
    let mut note = note_event("theirs-note", "2026-08-03T11:00:03Z", "remote");
    note.issue_id = "sase-ey".to_string();
    theirs.events.push(note);

    let outcome = merge_bead_event_streams_with_relocation(
        &base,
        &ours,
        &theirs,
        Some("sase-ez"),
    )
    .unwrap();

    assert_eq!(
        outcome.relocations,
        vec![("sase-ey.1".to_string(), "sase-ey.2".to_string())]
    );
    assert!(outcome.relocated.is_none());
    let issues = reduce_event_streams(&[outcome.merged]).unwrap();
    assert!(issues.iter().all(|issue| issue.id != "sase-ey.1"));
    assert_eq!(
        issues
            .iter()
            .find(|issue| issue.id == "sase-ey.2")
            .map(|issue| issue.title.as_str()),
        Some("Local phase recreation")
    );
}

fn note_event(
    event_id: &str,
    timestamp: &str,
    entry: &str,
) -> BeadEventRecordWire {
    BeadEventRecordWire {
        schema_version: BEAD_EVENT_SCHEMA_VERSION,
        event_id: event_id.to_string(),
        timestamp: timestamp.to_string(),
        actor: "owner@example.com".to_string(),
        origin: None,
        operation: BeadEventOperationWire::NoteAppended,
        issue_id: "sase-165".to_string(),
        payload: BeadEventPayloadWire::NoteAppended {
            entry: entry.to_string(),
            attachments: Vec::new(),
        },
    }
}

fn incident_base() -> BeadEventStreamWire {
    let created = PendingEvent::created(&task_issue())
        .into_record("sase-task", 1)
        .unwrap();
    BeadEventStreamWire {
        stream_id: "sase-task".to_string(),
        root_issue_id: "sase-task".to_string(),
        events: vec![created],
    }
}

/// Incident shape: upstream appends with non-monotonic timestamps, local
/// appends a later note. The merge must keep upstream's recorded order so
/// the result stays append-only relative to upstream.
#[test]
fn non_monotonic_upstream_plus_local_note_keeps_upstream_order() {
    let base = incident_base();
    let mut upstream = base.clone();
    upstream.events.extend([
        note_event("e38", "2026-09-22T13:55:00Z", "close"),
        note_event("e39", "2026-09-22T13:13:00Z", "link-a"),
        note_event("e40", "2026-09-22T13:14:00Z", "link-b"),
    ]);
    // Retarget the helper's issue id onto this stream's id.
    for event in upstream.events.iter_mut().skip(1) {
        event.issue_id = "sase-task".to_string();
    }
    let mut local = base.clone();
    let mut note = note_event("note", "2026-09-22T14:00:00Z", "local");
    note.issue_id = "sase-task".to_string();
    local.events.push(note);

    let merged = merge_bead_event_streams(&base, &local, &upstream).unwrap();

    let entries: Vec<&str> = merged
        .events
        .iter()
        .skip(1)
        .map(|event| match &event.payload {
            BeadEventPayloadWire::NoteAppended { entry, .. } => entry.as_str(),
            _ => "<other>",
        })
        .collect();
    assert_eq!(entries, vec!["close", "link-a", "link-b", "local"]);
    assert_eq!(&merged.events[..upstream.events.len()], &upstream.events);
}

/// A branch holding every base event exactly once in a different order (as
/// written by the old timestamp-sorting merge) heals to base order plus its
/// genuine additions.
#[test]
fn pure_reorder_branch_canonicalizes_to_base_order() {
    let mut first = note_event("a", "2026-01-01T00:01:00Z", "a");
    let mut second = note_event("b", "2026-01-01T00:02:00Z", "b");
    let mut addition = note_event("c", "2026-01-01T00:03:00Z", "c");
    first.issue_id = "sase-task".to_string();
    second.issue_id = "sase-task".to_string();
    addition.issue_id = "sase-task".to_string();
    let mut base = incident_base();
    base.events.push(first.clone());
    base.events.push(second.clone());
    // Wedged shape: base events reordered plus one genuine addition.
    let mut wedged = incident_base();
    wedged.events.push(second);
    wedged.events.push(first);
    wedged.events.push(addition);

    let merged = merge_bead_event_streams(&base, &wedged, &base).unwrap();
    let entries: Vec<&str> = merged
        .events
        .iter()
        .skip(1)
        .map(|event| match &event.payload {
            BeadEventPayloadWire::NoteAppended { entry, .. } => entry.as_str(),
            _ => "<other>",
        })
        .collect();
    assert_eq!(entries, vec!["a", "b", "c"]);
    assert_eq!(&merged.events[..base.events.len()], &base.events);
}

/// Missing, rewritten, and duplicated base events are still rejected.
#[test]
fn reordered_validation_still_rejects_missing_rewritten_duplicated() {
    let base = incident_base();
    let mut extra = note_event("x", "2026-01-01T00:01:00Z", "x");
    extra.issue_id = "sase-task".to_string();
    let mut full = base.clone();
    full.events.push(extra.clone());

    let mut missing = full.clone();
    missing.events.remove(0);
    let missing_err =
        merge_bead_event_streams(&full, &missing, &full).unwrap_err();
    assert!(missing_err.message.contains("missing base event 1"));

    let mut rewritten = full.clone();
    rewritten.events[0].actor = "rewriter@example.com".to_string();
    let rewritten_err =
        merge_bead_event_streams(&full, &full, &rewritten).unwrap_err();
    assert!(rewritten_err.message.contains("rewrote base event 1"));

    let mut duplicated = full.clone();
    duplicated.events.push(full.events[0].clone());
    let duplicated_err =
        merge_bead_event_streams(&full, &duplicated, &full).unwrap_err();
    assert!(duplicated_err.message.contains("duplicate base event 1"));
}

/// When both sides share additions in conflicting orders, upstream
/// (`theirs`) wins.
#[test]
fn conflicting_shared_order_prefers_upstream() {
    let base = incident_base();
    let mut first = note_event("a", "2026-01-01T00:01:00Z", "a");
    let mut second = note_event("b", "2026-01-01T00:02:00Z", "b");
    first.issue_id = "sase-task".to_string();
    second.issue_id = "sase-task".to_string();
    let mut ours = base.clone();
    ours.events.push(first.clone());
    ours.events.push(second.clone());
    let mut theirs = base.clone();
    theirs.events.push(second);
    theirs.events.push(first);

    let merged = merge_bead_event_streams(&base, &ours, &theirs).unwrap();
    assert_eq!(&merged.events[..theirs.events.len()], &theirs.events);
}

#[test]
fn merging_and_relocating_keep_each_events_origin() {
    let created = |title: &str, origin| {
        let mut issue = task_issue();
        issue.title = title.to_string();
        let mut event = PendingEvent::created(&issue)
            .into_record("sase-task", 1)
            .unwrap();
        event.origin = origin;
        event
    };
    let stream = |events| BeadEventStreamWire {
        stream_id: "sase-task".to_string(),
        root_issue_id: "sase-task".to_string(),
        events,
    };
    let base = stream(vec![created("Task", None)]);
    let mut ours = base.clone();
    ours.events.push(BeadEventRecordWire {
        origin: Some(BeadEventOriginWire::Agent),
        ..plus_one_event("ours", "agent-a")
    });
    let mut theirs = base.clone();
    theirs.events.push(BeadEventRecordWire {
        origin: Some(BeadEventOriginWire::Bridge),
        ..plus_one_event("theirs", "agent-b")
    });
    let merged = merge_bead_event_streams(&base, &ours, &theirs).unwrap();
    assert_eq!(
        merged
            .events
            .iter()
            .map(|event| (event.event_id.as_str(), event.origin))
            .skip(1)
            .collect::<Vec<_>>(),
        [
            ("ours", Some(BeadEventOriginWire::Agent)),
            ("theirs", Some(BeadEventOriginWire::Bridge)),
        ]
    );

    // Two clones minted the same ID: the local bead moves, origin intact.
    let outcome = merge_bead_event_streams_with_relocation(
        &stream(Vec::new()),
        &stream(vec![created("Mine", Some(BeadEventOriginWire::Human))]),
        &stream(vec![created("Theirs", Some(BeadEventOriginWire::Host))]),
        Some("sase-moved"),
    )
    .unwrap();
    assert_eq!(
        outcome.relocated.unwrap().events[0].origin,
        Some(BeadEventOriginWire::Human)
    );
    assert_eq!(
        outcome.merged.events[0].origin,
        Some(BeadEventOriginWire::Host)
    );
}
