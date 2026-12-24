//! Wire tests, covering `super::super::wire`: update-fields
//! encoding round trips.

use std::collections::BTreeMap;

use serde_json;

use crate::bead::wire::{
    BeadResolutionWire, BeadTierWire, PhaseSizeWire, StatusWire,
};

use super::super::*;

#[test]
fn issue_update_event_fields_resolution_round_trips_all_three_encodings() {
    let base = BeadIssueUpdateEventFieldsWire::default();

    let omitted = serde_json::to_value(&base).unwrap();
    assert!(omitted.get("resolution").is_none());
    let decoded: BeadIssueUpdateEventFieldsWire =
        serde_json::from_value(omitted.clone()).unwrap();
    assert_eq!(decoded, base);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), omitted);

    let cleared = BeadIssueUpdateEventFieldsWire {
        resolution: Some(None),
        ..base.clone()
    };
    let cleared_json = serde_json::to_value(&cleared).unwrap();
    assert_eq!(cleared_json["resolution"], serde_json::Value::Null);
    let decoded: BeadIssueUpdateEventFieldsWire =
        serde_json::from_value(cleared_json.clone()).unwrap();
    assert_eq!(decoded, cleared);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), cleared_json);

    let set = BeadIssueUpdateEventFieldsWire {
        resolution: Some(Some(BeadResolutionWire::Done)),
        ..base
    };
    let set_json = serde_json::to_value(&set).unwrap();
    assert_eq!(set_json["resolution"], serde_json::json!("done"));
    let decoded: BeadIssueUpdateEventFieldsWire =
        serde_json::from_value(set_json.clone()).unwrap();
    assert_eq!(decoded, set);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), set_json);
}

#[test]
fn issue_update_event_fields_round_trip_every_field() {
    let fixtures: Vec<BeadIssueUpdateEventFieldsWire> = vec![
        BeadIssueUpdateEventFieldsWire::default(),
        BeadIssueUpdateEventFieldsWire {
            title: Some("New title".to_string()),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            status: Some(StatusWire::Closed),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            assignee: Some("agent@example.com".to_string()),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            description: Some("desc".to_string()),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            notes: Some("notes".to_string()),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            design: Some("design".to_string()),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            model: Some("model".to_string()),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            size: Some(PhaseSizeWire::Small),
            ..Default::default()
        },
        // closed_at and close_reason have no skip_serializing_if, so
        // Some(None) and None both serialize to an explicit `null` and
        // are indistinguishable on decode; that pre-existing collapse
        // is what keeps their *bytes* stable and is out of scope for
        // this fix (see the tale this test guards). Only their
        // Some(Some(_)) state is exercised here.
        BeadIssueUpdateEventFieldsWire {
            closed_at: Some(Some("2026-01-01T00:00:00Z".to_string())),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            close_reason: Some(Some("done early".to_string())),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            resolution: Some(None),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            resolution: Some(Some(BeadResolutionWire::Canceled)),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            changespec_name: Some("cs".to_string()),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            changespec_bug_id: Some("bug-1".to_string()),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            external_ref: Some("ext".to_string()),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            tier: Some(BeadTierWire::Plan),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            is_ready_to_work: Some(true),
            ..Default::default()
        },
        BeadIssueUpdateEventFieldsWire {
            task_type_fields: Some(BTreeMap::from([(
                "remove_by_date".to_string(),
                "2026-12-15".to_string(),
            )])),
            ..Default::default()
        },
    ];

    for fixture in fixtures {
        let encoded = serde_json::to_value(&fixture).unwrap();
        let decoded: BeadIssueUpdateEventFieldsWire =
            serde_json::from_value(encoded.clone()).unwrap();
        assert_eq!(
            decoded, fixture,
            "decode(encode(x)) == x failed for {encoded}"
        );
        let re_encoded = serde_json::to_value(&decoded).unwrap();
        assert_eq!(
            re_encoded, encoded,
            "encode(decode(json)) == json failed for {encoded}"
        );
    }
}

#[test]
fn issue_closed_without_closed_by_round_trips_byte_identically() {
    let payload = BeadEventPayloadWire::IssueClosed {
        close_reason: Some("done".to_string()),
        resolution: None,
        forced_descendant_ids: Vec::new(),
        closed_by: None,
        close_provenance: None,
        keep_agents: false,
    };
    let json = serde_json::to_value(&payload).unwrap();
    assert!(json.get("closed_by").is_none());
    let decoded: BeadEventPayloadWire =
        serde_json::from_value(json.clone()).unwrap();
    assert_eq!(decoded, payload);
    assert_eq!(serde_json::to_value(&decoded).unwrap(), json);

    // A legacy record validates as-is.
    let record = BeadEventRecordWire {
        schema_version: BEAD_EVENT_SCHEMA_VERSION,
        event_id: "e-1".to_string(),
        timestamp: "2026-01-01T00:00:00Z".to_string(),
        actor: "creator-agent".to_string(),
        origin: None,
        operation: BeadEventOperationWire::IssueClosed,
        issue_id: "sase-1".to_string(),
        payload,
    };
    record.validate().unwrap();
}

#[test]
fn issue_closed_rejects_a_blank_closed_by() {
    let record = BeadEventRecordWire {
        schema_version: BEAD_EVENT_SCHEMA_VERSION,
        event_id: "e-1".to_string(),
        timestamp: "2026-01-01T00:00:00Z".to_string(),
        actor: "closer-agent".to_string(),
        origin: None,
        operation: BeadEventOperationWire::IssueClosed,
        issue_id: "sase-1".to_string(),
        payload: BeadEventPayloadWire::IssueClosed {
            close_reason: None,
            resolution: None,
            forced_descendant_ids: Vec::new(),
            closed_by: Some("   ".to_string()),
            close_provenance: None,
            keep_agents: false,
        },
    };
    let error = record.validate().unwrap_err();
    assert_eq!(error.kind, "validation");
    assert!(error.message.contains("closed_by"));
}

#[test]
fn issue_created_events_carry_the_phase_commit_opt_out_and_default_old_ones() {
    let event = |issue: serde_json::Value| {
        serde_json::json!({
            "schema_version": BEAD_EVENT_SCHEMA_VERSION,
            "event_id": "e-1",
            "timestamp": "2026-01-01T00:00:00Z",
            "actor": "creator-agent",
            "operation": "issue_created",
            "issue_id": "sase-1.1",
            "payload": {"kind": "issue_created", "issue": issue}
        })
    };
    let phase = serde_json::json!({
        "id": "sase-1.1",
        "title": "Verify only",
        "status": "open",
        "issue_type": "phase",
        "parent_id": "sase-1",
    });
    let created = |value: serde_json::Value| {
        let record: BeadEventRecordWire =
            serde_json::from_value(value).unwrap();
        record.validate().unwrap();
        match record.payload {
            BeadEventPayloadWire::IssueCreated { issue } => issue,
            other => panic!("unexpected payload {other:?}"),
        }
    };

    // An event written before the field existed keeps the expectation.
    assert!(created(event(phase.clone())).expect_commit);

    let mut opted_out = phase;
    opted_out["expect_commit"] = serde_json::json!(false);
    let issue = created(event(opted_out));
    assert!(!issue.expect_commit);
    let reencoded = serde_json::to_value(&issue).unwrap();
    assert_eq!(reencoded["expect_commit"], serde_json::json!(false));
}

#[test]
fn an_origin_is_omitted_when_absent_and_ignored_when_unknown() {
    let stamped = serde_json::json!({
        "schema_version": BEAD_EVENT_SCHEMA_VERSION,
        "event_id": "sase-1:000002:issue_opened:sase-1:hash",
        "timestamp": "2026-01-02T00:00:00Z",
        "actor": "owner@example.com",
        "origin": "human",
        "operation": "issue_opened",
        "issue_id": "sase-1",
        "payload": {"kind": "issue_opened"},
    });
    let event: BeadEventRecordWire =
        serde_json::from_value(stamped.clone()).unwrap();
    assert_eq!(event.origin, Some(BeadEventOriginWire::Human));
    assert_eq!(serde_json::to_value(&event).unwrap(), stamped);

    let mut unstamped = stamped.clone();
    unstamped.as_object_mut().unwrap().remove("origin");
    let event: BeadEventRecordWire =
        serde_json::from_value(unstamped.clone()).unwrap();
    assert_eq!(event.origin, None);
    assert_eq!(serde_json::to_value(&event).unwrap(), unstamped);

    // A later version's origin must not make the store unreadable here.
    for unknown in [serde_json::json!("satellite"), serde_json::json!(7)] {
        let mut later = stamped.clone();
        later["origin"] = unknown;
        let event: BeadEventRecordWire = serde_json::from_value(later).unwrap();
        assert_eq!(event.origin, None);
        event.validate().unwrap();
    }
}

#[test]
fn issue_closed_keep_agents_is_absent_unless_set() {
    let close = |payload: serde_json::Value| {
        serde_json::from_value::<BeadEventPayloadWire>(payload)
    };
    let old = serde_json::json!({
        "kind": "issue_closed",
        "close_reason": "Not needed",
        "resolution": "canceled",
    });
    let decoded = close(old.clone()).unwrap();
    assert!(matches!(
        decoded,
        BeadEventPayloadWire::IssueClosed {
            keep_agents: false,
            ..
        }
    ));
    assert_eq!(serde_json::to_value(&decoded).unwrap(), old);

    let mut kept = old;
    kept["keep_agents"] = serde_json::json!(true);
    let decoded = close(kept.clone()).unwrap();
    assert_eq!(serde_json::to_value(&decoded).unwrap(), kept);

    // Readers skip close fields they do not know, so a core from before this
    // flag loads a store that has it.
    kept["added_later"] = serde_json::json!("ignored");
    assert_eq!(close(kept).unwrap(), decoded);
}
