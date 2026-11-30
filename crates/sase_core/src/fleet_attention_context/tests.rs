use std::collections::BTreeMap;

use serde_json::{json, Value as JsonValue};

use super::{
    compare_fleet_attention_semantics, decide_fleet_attention_inbox_activity,
    decide_fleet_attention_inbox_policies, evaluate_local_identity_coverage,
    project_fleet_attention_context, validate_fleet_attention_context,
    validate_fleet_attention_context_read_request,
    validate_fleet_attention_context_read_response,
    FleetAttentionBeadActionWire, FleetAttentionContextFactsWire,
    FleetAttentionContextReadItemWire, FleetAttentionContextReadOutcomeWire,
    FleetAttentionContextReadRequestWire,
    FleetAttentionContextReadResponseWire, FleetAttentionContextReadResultWire,
    FleetAttentionIdentityCoverageWire, FleetAttentionInboxActivityRequestWire,
    FleetAttentionInboxPolicyItemWire, FleetAttentionInboxPolicyRequestWire,
    FleetAttentionLocalCoverageDecisionWire,
    FleetAttentionLocalCoverageRequestWire, FleetAttentionSemanticChangeWire,
    FleetAttentionSemanticCompareRequestWire,
    FLEET_ATTENTION_CONTEXT_MAX_TARGETS,
    FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
    FLEET_ATTENTION_INBOX_PANEL_ATTENTION, FLEET_ATTENTION_INBOX_PANEL_BEADS,
};
use crate::fleet_attention::{
    project_fleet_attention, FleetAttentionKindWire,
    FleetAttentionNotificationRowWire, FleetAttentionStateWire,
};
use crate::fleet_contract::FLEET_CONTRACT_SCHEMA_VERSION;
use crate::notifications::mobile::MobileActionStateWire;
use crate::notifications::wire::NotificationWire;

fn installation() -> String {
    format!(
        "{}{}",
        crate::fleet_contract::FLEET_INSTALLATION_ID_PREFIX,
        "a".repeat(64)
    )
}

fn request_key(
    request_id: &str,
) -> crate::fleet_attention::FleetAttentionRequestKeyWire {
    crate::fleet_attention::FleetAttentionRequestKeyWire {
        schema_version: FLEET_CONTRACT_SCHEMA_VERSION,
        origin_installation_id: installation(),
        request_id: request_id.to_string(),
        pending_action_prefix: request_id[..request_id.len().min(8)]
            .to_string(),
    }
}

fn fixture(name: &str) -> JsonValue {
    let raw = match name {
        "task_triage_v3" => {
            include_str!("fixtures/task_triage_v3.json")
        }
        "task_triage_v2" => {
            include_str!("fixtures/task_triage_v2.json")
        }
        "bead_snooze_v3" => {
            include_str!("fixtures/bead_snooze_v3.json")
        }
        "flag_triage_v3" => {
            include_str!("fixtures/flag_triage_v3.json")
        }
        "bead_stale_cleanup_complete" => {
            include_str!("fixtures/bead_stale_cleanup_complete.json")
        }
        other => panic!("unknown fixture {other}"),
    };
    serde_json::from_str(raw).expect("fixture json")
}

fn facts(
    action: &str,
    title: &str,
    envelope: JsonValue,
) -> FleetAttentionContextFactsWire {
    FleetAttentionContextFactsWire {
        schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
        request_key: request_key("notif-1"),
        raw_revision: 42,
        source_action: action.to_string(),
        title: title.to_string(),
        authored_description: "Do the work.".to_string(),
        authored_notes: "See the preview.".to_string(),
        envelope,
    }
}

fn project(
    action: &str,
    title: &str,
    envelope: JsonValue,
) -> super::FleetAttentionContextWire {
    project_fleet_attention_context(&facts(action, title, envelope)).unwrap()
}

#[test]
fn task_triage_projects_complete_identity_and_excludes_plus_ones() {
    let envelope = fixture("task_triage_v3");
    let context = project(
        "TaskTriage",
        "sase-1abc — Fix the inbox echo",
        envelope.clone(),
    );
    assert_eq!(
        context.source_action,
        FleetAttentionBeadActionWire::TaskTriage
    );
    assert_eq!(
        context.identity_coverage,
        FleetAttentionIdentityCoverageWire::Complete
    );
    assert_eq!(context.targets.len(), 1);
    assert_eq!(context.targets[0].project_id, "sase");
    assert_eq!(context.targets[0].bead_id, "sase-1abc");
    assert_eq!(context.raw_revision, 42);
    assert!(serde_json::to_value(&context)
        .unwrap()
        .get("envelope")
        .is_none());
    assert!(serde_json::to_value(&context)
        .unwrap()
        .to_string()
        .contains("sase-1abc"));
    assert!(!serde_json::to_value(&context)
        .unwrap()
        .to_string()
        .contains("still broken"));

    let mut plus_one = envelope.clone();
    plus_one["payload"]["plus_one_count"] = json!(9);
    plus_one["payload"]["plus_one_evidence"] = json!([
        {
            "timestamp": "2026-11-09T12:00:00Z",
            "reporter": "zoe",
            "note": "another +1",
            "refs": []
        }
    ]);
    let plus_one_context =
        project("TaskTriage", "sase-1abc — Fix the inbox echo", plus_one);
    assert_eq!(
        plus_one_context.semantic_revision,
        context.semantic_revision
    );

    let mut edited = envelope;
    edited["payload"]["title"] = json!("A real edit");
    let edited_context =
        project("TaskTriage", "sase-1abc — A real edit", edited);
    assert_ne!(edited_context.semantic_revision, context.semantic_revision);
}

#[test]
fn older_pending_envelope_projects_the_same_identity() {
    let v3 = project(
        "TaskTriage",
        "sase-1abc — Fix the inbox echo",
        fixture("task_triage_v3"),
    );
    let v2 = project(
        "task_triage",
        "sase-1abc — Fix the inbox echo",
        fixture("task_triage_v2"),
    );
    assert_eq!(v2.targets, v3.targets);
    assert_eq!(v2.identity_coverage, v3.identity_coverage);
    assert_eq!(v2.source_action, v3.source_action);
}

#[test]
fn bead_snooze_digest_keeps_wake_conditions_and_drops_baseline() {
    let envelope = fixture("bead_snooze_v3");
    let context = project(
        "BeadSnooze",
        "sase-1abc — Fix the inbox echo",
        envelope.clone(),
    );
    assert_eq!(
        context.source_action,
        FleetAttentionBeadActionWire::BeadSnooze
    );

    let mut baseline = envelope.clone();
    baseline["payload"]["snooze"]["plus_one_baseline"] = json!(99);
    baseline["payload"]["snooze"]["snoozed_at"] = json!("2026-11-28T00:00:00Z");
    baseline["payload"]["plus_one_count"] = json!(8);
    let quiet =
        project("BeadSnooze", "sase-1abc — Fix the inbox echo", baseline);
    assert_eq!(quiet.semantic_revision, context.semantic_revision);

    let mut until = envelope;
    until["payload"]["snooze"]["until"] = json!("2026-12-15T00:00:00Z");
    let changed =
        project("BeadSnooze", "sase-1abc — Fix the inbox echo", until);
    assert_ne!(changed.semantic_revision, context.semantic_revision);
}

#[test]
fn flag_triage_excludes_due_as_of_and_keeps_due_state() {
    let envelope = fixture("flag_triage_v3");
    let context = project("FlagTriage", "Remove sunset flag", envelope.clone());
    assert_eq!(
        context.source_action,
        FleetAttentionBeadActionWire::FlagTriage
    );
    assert_eq!(context.targets[0].bead_id, "sase-1flg");
    let exported = serde_json::to_string(&context).unwrap();
    assert!(!exported.contains("src/sase/parser.py"));
    assert!(!exported.contains("due_as_of"));

    let mut observed = envelope.clone();
    observed["payload"]["due_as_of"] = json!("2026-11-30T12:00:00Z");
    let quiet = project("FlagTriage", "Remove sunset flag", observed);
    assert_eq!(quiet.semantic_revision, context.semantic_revision);

    let mut due = envelope;
    due["payload"]["due_state"] = json!("soon");
    let changed = project("FlagTriage", "Remove sunset flag", due);
    assert_ne!(changed.semantic_revision, context.semantic_revision);
}

#[test]
fn cleanup_complete_mixed_and_omitted_membership() {
    let complete = project(
        "BeadStaleCleanup",
        "Stale task cleanup",
        fixture("bead_stale_cleanup_complete"),
    );
    assert_eq!(
        complete.identity_coverage,
        FleetAttentionIdentityCoverageWire::Complete
    );
    assert_eq!(complete.targets.len(), 2);
    assert_eq!(complete.omitted_target_count, 0);
    assert_eq!(complete.targets[0].project_id, "sase");
    assert_eq!(complete.targets[1].project_id, "bob-cli");

    let mut omitted = fixture("bead_stale_cleanup_complete");
    omitted["payload"]["omitted_count"] = json!(4);
    let omitted_context =
        project("BeadStaleCleanup", "Stale task cleanup", omitted.clone());
    assert_eq!(
        omitted_context.identity_coverage,
        FleetAttentionIdentityCoverageWire::Incomplete
    );
    assert_eq!(omitted_context.omitted_target_count, 4);
    assert_ne!(
        omitted_context.semantic_revision,
        complete.semantic_revision
    );

    let mut plus_ones = fixture("bead_stale_cleanup_complete");
    plus_ones["payload"]["beads"][0]["plus_one_count"] = json!(99);
    plus_ones["payload"]["stale_as_of"] = json!("2026-12-01T00:00:00Z");
    let quiet = project("BeadStaleCleanup", "Stale task cleanup", plus_ones);
    assert_eq!(quiet.semantic_revision, complete.semantic_revision);

    let mut mixed_member = fixture("bead_stale_cleanup_complete");
    mixed_member["payload"]["beads"][1]["bead_id"] = json!("bob-cli-9zzz");
    let changed =
        project("BeadStaleCleanup", "Stale task cleanup", mixed_member);
    assert_ne!(changed.semantic_revision, complete.semantic_revision);
}

#[test]
fn same_basename_projects_stay_distinct_and_path_ids_are_unknown() {
    let mut envelope = fixture("bead_stale_cleanup_complete");
    envelope["payload"]["beads"][1]["project"] = json!("sase-core");
    let context = project("BeadStaleCleanup", "Stale task cleanup", envelope);
    assert_eq!(context.targets[0].project_id, "sase");
    assert_eq!(context.targets[1].project_id, "sase-core");
    let local = evaluate_local_identity_coverage(
        &FleetAttentionLocalCoverageRequestWire {
            schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
            context: context.clone(),
            local_project_ids: vec!["sase".to_string()],
            inventory_complete: true,
        },
    )
    .unwrap();
    assert_eq!(local, FleetAttentionLocalCoverageDecisionWire::Mixed);

    let mut path_like = fixture("task_triage_v3");
    path_like["payload"]["project"] = json!("/home/bryan/projects/sase");
    let unknown =
        project("TaskTriage", "sase-1abc — Fix the inbox echo", path_like);
    assert_eq!(
        unknown.identity_coverage,
        FleetAttentionIdentityCoverageWire::Unknown
    );
    assert!(unknown.targets.is_empty());
}

#[test]
fn invalid_identities_and_bounded_output() {
    let mut empty_id = fixture("task_triage_v3");
    empty_id["payload"]["bead_id"] = json!("");
    let unknown =
        project("TaskTriage", "sase-1abc — Fix the inbox echo", empty_id);
    assert_eq!(
        unknown.identity_coverage,
        FleetAttentionIdentityCoverageWire::Unknown
    );

    let mut huge_title =
        facts("TaskTriage", &"x".repeat(201), fixture("task_triage_v3"));
    huge_title.title = "x".repeat(201);
    let error = project_fleet_attention_context(&huge_title).unwrap_err();
    assert_eq!(error.field, "title");

    let mut too_many = fixture("bead_stale_cleanup_complete");
    let extra = json!({
        "project": "sase",
        "bead_id": "sase-extra",
        "title": "extra",
        "created_at": "2026-01-01T00:00:00Z",
        "plus_one_count": 1,
        "size": "small"
    });
    let mut beads = Vec::new();
    for index in 0..=FLEET_ATTENTION_CONTEXT_MAX_TARGETS {
        let mut bead = extra.clone();
        bead["bead_id"] = json!(format!("sase-extra-{index}"));
        beads.push(bead);
    }
    too_many["payload"]["beads"] = JsonValue::Array(beads);
    let error = project_fleet_attention_context(&facts(
        "BeadStaleCleanup",
        "Stale task cleanup",
        too_many,
    ))
    .unwrap_err();
    assert_eq!(error.field, "envelope.payload.beads");
}

#[test]
fn answer_contract_changes_are_semantic() {
    let envelope = fixture("task_triage_v3");
    let context = project(
        "TaskTriage",
        "sase-1abc — Fix the inbox echo",
        envelope.clone(),
    );
    let mut tty = envelope.clone();
    tty["options"][0]["requires_tty"] = json!(true);
    let tty_context =
        project("TaskTriage", "sase-1abc — Fix the inbox echo", tty);
    assert_ne!(tty_context.semantic_revision, context.semantic_revision);

    let mut feedback = envelope;
    feedback["options"][1]["feedback"] = json!("optional");
    let feedback_context =
        project("TaskTriage", "sase-1abc — Fix the inbox echo", feedback);
    assert_ne!(
        feedback_context.semantic_revision,
        context.semantic_revision
    );
}

#[test]
fn semantic_compare_and_local_coverage_policy() {
    let context = project(
        "BeadStaleCleanup",
        "Stale task cleanup",
        fixture("bead_stale_cleanup_complete"),
    );
    let unchanged = compare_fleet_attention_semantics(
        &FleetAttentionSemanticCompareRequestWire {
            schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
            left: context.semantic_revision.clone(),
            right: context.semantic_revision.clone(),
        },
    )
    .unwrap();
    assert_eq!(unchanged, FleetAttentionSemanticChangeWire::Unchanged);

    let other = project(
        "TaskTriage",
        "sase-1abc — Fix the inbox echo",
        fixture("task_triage_v3"),
    );
    let changed = compare_fleet_attention_semantics(
        &FleetAttentionSemanticCompareRequestWire {
            schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
            left: context.semantic_revision.clone(),
            right: other.semantic_revision.clone(),
        },
    )
    .unwrap();
    assert_eq!(changed, FleetAttentionSemanticChangeWire::Changed);

    let covered = evaluate_local_identity_coverage(
        &FleetAttentionLocalCoverageRequestWire {
            schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
            context: context.clone(),
            local_project_ids: vec!["sase".into(), "bob-cli".into()],
            inventory_complete: true,
        },
    )
    .unwrap();
    assert_eq!(covered, FleetAttentionLocalCoverageDecisionWire::Covered);

    let uncovered = evaluate_local_identity_coverage(
        &FleetAttentionLocalCoverageRequestWire {
            schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
            context: context.clone(),
            local_project_ids: vec!["roost".into()],
            inventory_complete: true,
        },
    )
    .unwrap();
    assert_eq!(
        uncovered,
        FleetAttentionLocalCoverageDecisionWire::Uncovered
    );

    let unknown_inventory = evaluate_local_identity_coverage(
        &FleetAttentionLocalCoverageRequestWire {
            schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
            context,
            local_project_ids: vec!["sase".into(), "bob-cli".into()],
            inventory_complete: false,
        },
    )
    .unwrap();
    assert_eq!(
        unknown_inventory,
        FleetAttentionLocalCoverageDecisionWire::Unknown
    );
}

#[test]
fn non_bead_actions_are_unsupported() {
    let error = project_fleet_attention_context(&facts(
        "UserQuestion",
        "Need a decision",
        fixture("task_triage_v3"),
    ))
    .unwrap_err();
    assert_eq!(error.code, super::FLEET_ATTENTION_CONTEXT_CODE_UNSUPPORTED);
}

#[test]
fn validate_round_trips_projected_context() {
    let context = project(
        "TaskTriage",
        "sase-1abc — Fix the inbox echo",
        fixture("task_triage_v3"),
    );
    let validated = validate_fleet_attention_context(&context).unwrap();
    assert_eq!(validated, context);
}

#[test]
fn context_read_request_and_response_bind_context_to_observed_entry() {
    let context = project(
        "TaskTriage",
        "sase-1abc — Fix the inbox echo",
        fixture("task_triage_v3"),
    );
    let request = FleetAttentionContextReadRequestWire {
        schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
        items: vec![FleetAttentionContextReadItemWire {
            request_key: context.request_key.clone(),
            raw_revision: context.raw_revision,
        }],
    };
    assert_eq!(
        validate_fleet_attention_context_read_request(&request).unwrap(),
        request
    );
    let response = FleetAttentionContextReadResponseWire {
        schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
        observed_at_unix: 1_800_000_000.0,
        items: vec![FleetAttentionContextReadResultWire {
            request_key: context.request_key.clone(),
            raw_revision: context.raw_revision,
            outcome: FleetAttentionContextReadOutcomeWire::Available,
            context: Some(context.clone()),
        }],
    };
    assert_eq!(
        validate_fleet_attention_context_read_response(&response).unwrap(),
        response
    );

    let mut raced = response;
    raced.items[0].raw_revision += 1;
    assert!(validate_fleet_attention_context_read_response(&raced).is_err());
}

#[test]
fn context_read_request_rejects_duplicates_and_oversized_batches() {
    let item = FleetAttentionContextReadItemWire {
        request_key: request_key("notif-1"),
        raw_revision: 7,
    };
    let duplicate = FleetAttentionContextReadRequestWire {
        schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
        items: vec![item.clone(), item.clone()],
    };
    assert!(validate_fleet_attention_context_read_request(&duplicate).is_err());

    let oversized = FleetAttentionContextReadRequestWire {
        schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
        items: vec![item; super::FLEET_ATTENTION_CONTEXT_MAX_READ_ITEMS + 1],
    };
    assert!(validate_fleet_attention_context_read_request(&oversized).is_err());
}

#[test]
fn legacy_raw_revision_and_serialized_entry_match_pre_change_fixture() {
    let mut action_data = BTreeMap::new();
    action_data.insert("origin_agent".to_string(), "athena.worker".to_string());
    let row = FleetAttentionNotificationRowWire {
        schema_version: FLEET_CONTRACT_SCHEMA_VERSION,
        notification: NotificationWire {
            id: "task-triage-notif-1".to_string(),
            timestamp: "2026-09-07T00:00:00Z".to_string(),
            sender: "bead".to_string(),
            notes: vec!["sase-1abc [+2] — Fix the inbox echo".to_string()],
            action: Some("TaskTriage".to_string()),
            action_data,
            ..Default::default()
        },
        state: MobileActionStateWire::Available,
    };
    let snapshot = project_fleet_attention(
        &installation(),
        std::slice::from_ref(&row),
        &[],
        100.0,
    )
    .unwrap();
    assert_eq!(snapshot.entries.len(), 1);
    let entry = &snapshot.entries[0];
    assert_eq!(entry.kind, FleetAttentionKindWire::Gate);
    assert_eq!(entry.state, FleetAttentionStateWire::Pending);
    assert_eq!(entry.title, "Task triage");
    assert_eq!(entry.summary, "sase-1abc [+2] — Fix the inbox echo");
    assert!(entry.options.is_empty());
    assert!(!entry.feedback_required);

    let actual = serde_json::to_value(entry).unwrap();
    let expected: JsonValue = serde_json::from_str(include_str!(
        "fixtures/legacy_task_triage_entry.json"
    ))
    .unwrap();
    assert_eq!(actual, expected);

    let mut corroboration = row.clone();
    corroboration.notification.notes =
        vec!["sase-1abc [+9] — Fix the inbox echo".to_string()];
    let corroboration_snapshot =
        project_fleet_attention(&installation(), &[corroboration], &[], 100.0)
            .unwrap();
    assert_ne!(
        corroboration_snapshot.entries[0].revision, entry.revision,
        "legacy raw revision still hashes summary text, including +1 badges"
    );
    let serialized = serde_json::to_vec(&actual).unwrap();
    let deserialized: JsonValue = serde_json::from_slice(&serialized).unwrap();
    assert_eq!(deserialized, actual);
}

fn policy_item(
    context: Option<super::FleetAttentionContextWire>,
) -> FleetAttentionInboxPolicyItemWire {
    let (origin, request_id, raw_revision) = match &context {
        Some(context) => (
            context.request_key.origin_installation_id.clone(),
            context.request_key.request_id.clone(),
            context.raw_revision,
        ),
        None => (installation(), "notif-1".to_string(), 1),
    };
    FleetAttentionInboxPolicyItemWire {
        origin_installation_id: origin,
        request_id,
        raw_revision,
        context: context.map(|value| serde_json::to_value(value).unwrap()),
    }
}

fn policy_request(
    local_project_ids: Vec<&str>,
    inventory_complete: bool,
    items: Vec<FleetAttentionInboxPolicyItemWire>,
) -> FleetAttentionInboxPolicyRequestWire {
    FleetAttentionInboxPolicyRequestWire {
        schema_version: FLEET_ATTENTION_CONTEXT_SCHEMA_VERSION,
        local_project_ids: local_project_ids
            .into_iter()
            .map(str::to_string)
            .collect(),
        inventory_complete,
        items,
    }
}

#[test]
fn covered_echo_is_suppressed() {
    let context = project(
        "TaskTriage",
        "sase-1abc — Fix the inbox echo",
        fixture("task_triage_v3"),
    );
    let decisions = decide_fleet_attention_inbox_policies(&policy_request(
        vec!["sase"],
        true,
        vec![policy_item(Some(context))],
    ))
    .unwrap();
    assert_eq!(decisions.len(), 1);
    assert!(decisions[0].suppress);
    assert_eq!(decisions[0].panel, FLEET_ATTENTION_INBOX_PANEL_BEADS);
    assert_eq!(
        decisions[0].coverage,
        Some(FleetAttentionLocalCoverageDecisionWire::Covered)
    );
}

#[test]
fn unregistered_disabled_mixed_incomplete_and_failed_coverage_are_retained() {
    let single = project(
        "TaskTriage",
        "sase-1abc — Fix the inbox echo",
        fixture("task_triage_v3"),
    );
    let cleanup = project(
        "BeadStaleCleanup",
        "Stale task cleanup",
        fixture("bead_stale_cleanup_complete"),
    );
    let mut omitted = fixture("bead_stale_cleanup_complete");
    omitted["payload"]["omitted_count"] = json!(4);
    let incomplete = project("BeadStaleCleanup", "Stale task cleanup", omitted);

    let uncovered = &decide_fleet_attention_inbox_policies(&policy_request(
        vec!["roost"],
        true,
        vec![policy_item(Some(single.clone()))],
    ))
    .unwrap()[0];
    assert!(!uncovered.suppress);
    assert_eq!(uncovered.panel, FLEET_ATTENTION_INBOX_PANEL_BEADS);
    assert_eq!(
        uncovered.coverage,
        Some(FleetAttentionLocalCoverageDecisionWire::Uncovered)
    );

    let unknown = &decide_fleet_attention_inbox_policies(&policy_request(
        vec!["sase"],
        false,
        vec![policy_item(Some(single))],
    ))
    .unwrap()[0];
    assert!(!unknown.suppress);
    assert_eq!(
        unknown.coverage,
        Some(FleetAttentionLocalCoverageDecisionWire::Unknown)
    );

    let mixed = &decide_fleet_attention_inbox_policies(&policy_request(
        vec!["sase"],
        true,
        vec![policy_item(Some(cleanup))],
    ))
    .unwrap()[0];
    assert!(!mixed.suppress);
    assert_eq!(
        mixed.coverage,
        Some(FleetAttentionLocalCoverageDecisionWire::Mixed)
    );

    let incomplete = &decide_fleet_attention_inbox_policies(&policy_request(
        vec!["sase", "bob-cli"],
        true,
        vec![policy_item(Some(incomplete))],
    ))
    .unwrap()[0];
    assert!(!incomplete.suppress);
    assert_eq!(
        incomplete.coverage,
        Some(FleetAttentionLocalCoverageDecisionWire::Incomplete)
    );
}

#[test]
fn missing_or_invalid_context_keeps_legacy_attention_panel() {
    let missing = &decide_fleet_attention_inbox_policies(&policy_request(
        vec!["sase"],
        true,
        vec![policy_item(None)],
    ))
    .unwrap()[0];
    assert!(!missing.suppress);
    assert_eq!(missing.panel, FLEET_ATTENTION_INBOX_PANEL_ATTENTION);
    assert!(missing.semantic_digest.is_none());

    let invalid = FleetAttentionInboxPolicyItemWire {
        origin_installation_id: installation(),
        request_id: "notif-1".to_string(),
        raw_revision: 1,
        context: Some(json!({"not": "a context"})),
    };
    let invalid = &decide_fleet_attention_inbox_policies(&policy_request(
        vec!["sase"],
        true,
        vec![invalid],
    ))
    .unwrap()[0];
    assert!(!invalid.suppress);
    assert_eq!(invalid.panel, FLEET_ATTENTION_INBOX_PANEL_ATTENTION);
}

#[test]
fn inbox_activity_binding_matches_leaf_policy() {
    let quiet = decide_fleet_attention_inbox_activity(
        &FleetAttentionInboxActivityRequestWire {
            on_disk_semantic: Some("abc".to_string()),
            incoming_semantic: Some("abc".to_string()),
            raw_revision_changed: true,
            on_disk_entry_json: None,
            incoming_entry_json: None,
        },
    );
    assert_eq!(
        quiet,
        crate::remote_attention_activity::RemoteAttentionActivity::Quiet
    );
}
