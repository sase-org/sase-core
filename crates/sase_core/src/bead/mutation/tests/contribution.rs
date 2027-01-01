//! Saving followers' contributions, on both backings.

use super::super::*;
use super::support::*;
use crate::bead::contribution::BeadContributionOutcomeWire as Outcome;
use crate::bead::contribution_cause::BeadContributionCauseWire as Cause;
use crate::bead::history::bead_history;
use crate::bead::jsonl::read_event_store;
use crate::bead::wire::BeadReturnOutcomeWire;
use crate::bead::wire::IssueWire;
use crate::bead::wire::StatusWire;
use serde_json::json;
use std::path::Path;

const CDX: &str = "bryan.athena.demo.cdx";
const CLD: &str = "bryan.athena.demo.cld";

fn request(agent: &str, minute: u32) -> BeadRecordContributionRequestWire {
    BeadRecordContributionRequestWire {
        agent: agent.to_string(),
        outcome: Outcome::Done,
        summary: Some(" Order by creation date ".to_string()),
        cause: None,
        model: Some("gpt".to_string()),
        started_at: Some("2026-01-02T00:00:00-05:00".to_string()),
        finished_at: Some("2026-01-02T00:06:00-05:00".to_string()),
        tries: 1,
        refs: vec![
            "research:202612/demo/demo__cdx.md".to_string(),
            "abc1234567890".to_string(),
        ],
        more_refs: 0,
        unread: vec!["demo-7:000004:note_appended".to_string()],
        recorded_by: None,
        now: Some(format!("2026-01-02T00:{minute:02}:00Z")),
    }
}

fn save(
    beads_dir: &Path,
    id: &str,
    request: BeadRecordContributionRequestWire,
) -> BeadMutationOutcomeWire {
    record_bead_contribution(beads_dir, id, request).unwrap()
}

fn event_count(beads_dir: &Path) -> usize {
    let (_manifest, streams) = read_event_store(beads_dir).unwrap();
    streams.iter().map(|stream| stream.events.len()).sum()
}

fn agents(issue: &IssueWire) -> Vec<&str> {
    issue
        .contributions
        .iter()
        .map(|row| row.agent.as_str())
        .collect()
}

#[test]
fn contributions_round_trip_with_one_row_per_agent() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir, id) = task_plus_one_fixture(StatusWire::Open);
        let first = save(&beads_dir, &id, request(CDX, 1));
        assert!(first.changed);
        assert_eq!(
            serde_json::to_value(first.issue.unwrap()).unwrap()
                ["contributions"],
            json!([{
                "schema_version": 1,
                "agent": CDX,
                "outcome": "done",
                "summary": "Order by creation date",
                "model": "gpt",
                "started_at": "2026-01-02T00:00:00-05:00",
                "finished_at": "2026-01-02T00:06:00-05:00",
                "tries": 1,
                "refs": ["research:202612/demo/demo__cdx.md", "abc1234567890"],
                "unread": ["demo-7:000004:note_appended"],
            }])
        );
        save(&beads_dir, &id, request(CLD, 2));

        // The retry replaces the whole row and keeps its place.
        let retried = save(
            &beads_dir,
            &id,
            BeadRecordContributionRequestWire {
                outcome: Outcome::Failed,
                summary: Some("  ".to_string()),
                tries: 2,
                refs: Vec::new(),
                unread: Vec::new(),
                ..request(CDX, 3)
            },
        )
        .issue
        .unwrap();
        assert_eq!(agents(&retried), [CDX, CLD]);
        let row = &retried.contributions[0];
        assert_eq!((row.outcome, row.tries), (Outcome::Failed, 2));
        assert_eq!(row.summary, None);
        assert!(row.refs.is_empty() && row.unread.is_empty());

        assert_eq!(reduces_to_store(&beads_dir), [retried]);
        assert_reprojection_byte_stable(&beads_dir, "contributions");
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn saving_the_same_contribution_twice_writes_one_event() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir, id) = task_plus_one_fixture(StatusWire::Open);
        save(&beads_dir, &id, request(CDX, 1));
        let before = event_count(&beads_dir);
        // Another saver, later: still the same facts.
        let again = save(
            &beads_dir,
            &id,
            BeadRecordContributionRequestWire {
                recorded_by: Some("bryan.athena.demo.plan".to_string()),
                ..request(CDX, 9)
            },
        );
        assert!(!again.changed);
        assert_eq!(agents(&again.issue.unwrap()), [CDX]);
        assert_eq!(event_count(&beads_dir), before);
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_closed_bead_takes_a_contribution_and_changes_nothing_else() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir, id) = task_plus_one_fixture(StatusWire::Open);
        record_bead_return(
            &beads_dir,
            &id,
            BeadRecordReturnRequestWire {
                outcome: BeadReturnOutcomeWire::Done,
                summary: "Did it".to_string(),
                verify: "Look".to_string(),
                no_evidence: Some("none".to_string()),
                now: Some("2026-01-01T00:01:00Z".to_string()),
                ..Default::default()
            },
        )
        .unwrap();
        close_issues(
            &beads_dir,
            std::slice::from_ref(&id),
            None,
            None,
            false,
            Some("2026-01-01T00:02:00Z".to_string()),
        )
        .unwrap();
        let mut before = reduces_to_store(&beads_dir).remove(0);
        assert_eq!(before.status, StatusWire::Closed);

        let after = save(&beads_dir, &id, request(CDX, 1)).issue.unwrap();
        assert_eq!(agents(&after), [CDX]);
        before.contributions = after.contributions.clone();
        assert_eq!(after, before);

        let history = bead_history(&beads_dir, &id).unwrap();
        let entry = history.entries.last().unwrap();
        assert_eq!(entry.actor, CDX);
        assert_eq!(
            entry
                .changes
                .iter()
                .map(|change| change.field.as_str())
                .collect::<Vec<_>>(),
            ["contributions"]
        );
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn a_cause_is_cleaned_and_keeps_a_kind_from_a_later_version() {
    run_dual_mode_test(|_mode| {
        let (_temp, beads_dir, id) = task_plus_one_fixture(StatusWire::Open);
        let failed = |kind: &str, text: Option<&str>| {
            BeadRecordContributionRequestWire {
                outcome: Outcome::Failed,
                cause: Some(Cause {
                    kind: kind.to_string(),
                    text: text.map(str::to_string),
                }),
                ..request(CDX, 1)
            }
        };
        let text = " no /home/bryan/.sase/runs/live_reply.md in ~/work ";
        let first =
            save(&beads_dir, &id, failed("from_the_future", Some(text)));
        assert!(first.changed);
        let row = serde_json::to_value(&first.issue.unwrap().contributions[0])
            .unwrap();
        assert_eq!(row["schema_version"], 1);
        assert_eq!(
            row["cause"],
            json!({
                "kind": "from_the_future",
                "text": "no live_reply.md in work",
            })
        );
        // The uncleaned text again is still the same cause.
        let again =
            save(&beads_dir, &id, failed("from_the_future", Some(text)));
        assert!(!again.changed);
        // Another agent's row rewrites the bead and keeps the cause.
        save(&beads_dir, &id, request(CLD, 2));
        let issue = reduces_to_store(&beads_dir).remove(0);
        assert_eq!(serde_json::to_value(&issue.contributions[0]).unwrap(), row);
        assert_reprojection_byte_stable(&beads_dir, "contribution cause");

        // A kind can say enough on its own.
        let bare = save(&beads_dir, &id, failed("stopped", Some("  ")));
        assert_eq!(
            serde_json::to_value(&bare.issue.unwrap().contributions[0])
                .unwrap()["cause"],
            json!({"kind": "stopped"})
        );
        assert_dual_mode_parity_for_current_mode();
    });
}

#[test]
fn refs_past_the_limit_are_counted_and_duplicates_are_not() {
    let (_temp, beads_dir, id) = task_plus_one_fixture(StatusWire::Open);
    let mut refs = (0..15)
        .map(|index| format!("research:202612/demo/{index:02}.md"))
        .collect::<Vec<_>>();
    refs.push(refs[0].clone());
    let issue = save(
        &beads_dir,
        &id,
        BeadRecordContributionRequestWire {
            refs: refs.clone(),
            more_refs: 2,
            ..request(CDX, 1)
        },
    )
    .issue
    .unwrap();
    assert_eq!(issue.contributions[0].refs, refs[..12]);
    assert_eq!(issue.contributions[0].more_refs, 5);
}

#[test]
fn a_bad_contribution_is_refused_and_writes_nothing() {
    let (_temp, beads_dir, id) = task_plus_one_fixture(StatusWire::Open);
    let before = event_count(&beads_dir);
    let base = || request(CDX, 1);
    let cause = |kind: &str, text: &str| BeadRecordContributionRequestWire {
        cause: Some(Cause {
            kind: kind.to_string(),
            text: Some(text.to_string()),
        }),
        ..base()
    };
    let cases = [
        (cause("failed", "two\nlines"), "cause text must be one line"),
        (cause("failed", "two\u{2028}lines"), "must be one line"),
        (cause("failed", &"é".repeat(161)), "at most 160 characters"),
        (cause(" ", "text"), "cause kind must be a non-empty"),
        (
            cause("/home/bryan", "text"),
            "cause kind must be a non-empty",
        ),
        (
            BeadRecordContributionRequestWire {
                agent: "someone@example.com".to_string(),
                ..base()
            },
            "full agent name",
        ),
        (
            BeadRecordContributionRequestWire {
                summary: Some("two\nlines".to_string()),
                ..base()
            },
            "one line",
        ),
        (
            BeadRecordContributionRequestWire {
                summary: Some("é".repeat(161)),
                ..base()
            },
            "at most 160 characters",
        ),
        (
            BeadRecordContributionRequestWire {
                refs: vec!["http://example.com/x".to_string()],
                ..base()
            },
            "bead contribution URL must use https://",
        ),
        (
            BeadRecordContributionRequestWire {
                refs: vec!["not a ref".to_string()],
                ..base()
            },
            "bead contribution ref must be a commit SHA",
        ),
        (
            BeadRecordContributionRequestWire {
                finished_at: Some("yesterday".to_string()),
                ..base()
            },
            "finished_at must be an RFC-3339 timestamp",
        ),
        (
            BeadRecordContributionRequestWire { tries: 0, ..base() },
            "tries must be at least 1",
        ),
    ];
    for (request, expected) in cases {
        let error =
            record_bead_contribution(&beads_dir, &id, request).unwrap_err();
        assert!(error.message.contains(expected), "{}", error.message);
    }
    assert_eq!(event_count(&beads_dir), before);
}
