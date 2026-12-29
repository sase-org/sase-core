use serde_json::{json, Value};

use crate::axe_chop::{
    evaluate_chop_decision, validate_axe_config,
    AxeConfigValidationRequestWire, ChopCheckpointPolicyWire, ChopDecisionWire,
};

const UNCHANGED: &str = "2026-07-19T11:59:30Z";

/// Decide with the last fire on token `tok-1` at `fired_at`.
fn decide(observation: Value, fired_at: &str) -> ChopDecisionWire {
    let mut request = json!({
        "schema_version": 1,
        "trigger": {"provider": "process_exit", "max_quiet": "60s"},
        "checkpoint": {"schema_version": 1, "entries": {
            "process_exit": {"cursor": "tok-1", "updated_at": fired_at}
        }},
        "now": "2026-07-19T12:00:00Z"
    });
    if !observation.is_null() {
        request["process_exit"] = observation;
    }
    evaluate_chop_decision(&serde_json::from_value(request).unwrap()).unwrap()
}

fn diagnostics(trigger: Value) -> Vec<(String, String)> {
    let request: AxeConfigValidationRequestWire =
        serde_json::from_value(json!({
            "schema_version": 1,
            "config": {"axe": {"lumberjacks": {"hooks": {
                "description": "Run hook checks",
                "chops": {"cleanup": {
                    "description": "Clean up",
                    "trigger": trigger
                }}
            }}}}
        }))
        .unwrap();
    validate_axe_config(&request)
        .unwrap()
        .into_iter()
        .map(|item| (item.code, item.path.unwrap_or_default()))
        .collect()
}

#[test]
fn first_observation_fires_and_records_a_baseline() {
    let request = serde_json::from_value(json!({
        "schema_version": 1,
        "trigger": {"provider": "process_exit", "max_quiet": "60s"},
        "process_exit": {"token": "tok-1"},
        "now": "2026-07-19T12:00:00Z"
    }))
    .unwrap();
    let decision = evaluate_chop_decision(&request).unwrap();
    assert_eq!(decision.outcome, "fire");
    assert_eq!(decision.provider.as_deref(), Some("process_exit"));
    assert_eq!(decision.checkpoint_key.as_deref(), Some("process_exit"));
    assert_eq!(decision.checkpoint_cursor.as_deref(), Some("tok-1"));
    assert_eq!(
        decision.checkpoint_policy,
        Some(ChopCheckpointPolicyWire::OnObservation)
    );
}

#[test]
fn unchanged_token_skips_until_max_quiet() {
    let quiet = decide(json!({"token": "tok-1"}), UNCHANGED);
    assert_eq!(quiet.outcome, "skip");
    assert_eq!(quiet.checkpoint_key, None);

    let elapsed = decide(json!({"token": "tok-1"}), "2026-07-19T11:59:00Z");
    assert_eq!(elapsed.outcome, "fire");
    assert_eq!(elapsed.checkpoint_cursor.as_deref(), Some("tok-1"));
    assert!(elapsed.reason.contains("max_quiet"));
}

#[test]
fn changed_token_fires() {
    let decision = decide(json!({"token": "tok-2"}), UNCHANGED);
    assert_eq!(decision.outcome, "fire");
    assert_eq!(decision.checkpoint_cursor.as_deref(), Some("tok-2"));
    assert!(decision.reason.contains("changed"));
}

#[test]
fn settling_work_fires_with_an_unchanged_token() {
    let decision =
        decide(json!({"token": "tok-1", "settling": true}), UNCHANGED);
    assert_eq!(decision.outcome, "fire");
    assert_eq!(decision.checkpoint_cursor.as_deref(), Some("tok-1"));
    assert!(decision.reason.contains("settling"));
}

#[test]
fn missing_or_failed_observation_fires_without_a_checkpoint() {
    for (observation, reason) in [
        (Value::Null, "no process_exit observation"),
        (json!({"settling": true}), "no process_exit observation"),
        (
            json!({"token": "tok-1", "error": "permission denied"}),
            "permission denied",
        ),
    ] {
        let decision = decide(observation, UNCHANGED);
        assert_eq!(decision.outcome, "fire");
        assert_eq!(decision.checkpoint_key, None);
        assert!(decision.reason.contains(reason), "{}", decision.reason);
    }
}

#[test]
fn config_requires_a_valid_max_quiet_and_nothing_else() {
    let path = "axe.lumberjacks.hooks.chops.cleanup.trigger";
    assert_eq!(
        diagnostics(json!({"provider": "process_exit", "max_quiet": "60s"})),
        vec![]
    );
    assert_eq!(
        diagnostics(json!({"process_exit": {"max_quiet": "60s"}})),
        vec![]
    );
    assert_eq!(
        diagnostics(json!({"provider": "process_exit"})),
        vec![("required_missing".into(), format!("{path}.max_quiet"))]
    );
    assert_eq!(
        diagnostics(
            json!({"provider": "process_exit", "max_quiet": "60s", "paths": []})
        )
        .into_iter()
        .map(|(_, path)| path)
        .collect::<Vec<_>>(),
        vec![format!("{path}.paths")]
    );
    assert_eq!(
        diagnostics(json!({"provider": "process_exit", "max_quiet": "soon"}))
            .len(),
        1
    );
}
