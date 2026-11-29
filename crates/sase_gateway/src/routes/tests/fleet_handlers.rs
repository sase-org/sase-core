use std::sync::{Arc, Mutex};
use std::time::Duration as StdDuration;

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode};

use crate::fleet_auth::{
    current_unix_time, FLEET_SCOPE_HELLO, FLEET_SCOPE_LAUNCH,
    FLEET_SCOPE_MUTATE, FLEET_SCOPE_REVOKE, FLEET_SCOPE_ROTATE,
    FLEET_SCOPE_SUMMARY_READ,
};

use crate::wire::{
    EventPayloadWire, FleetHelloResponseWire, FLEET_API_WIRE_SCHEMA_VERSION,
    FLEET_PROTOCOL_VERSION, GATEWAY_WIRE_SCHEMA_VERSION,
};

use axum::http::Request;

use chrono::Duration;

use serde_json::{json, Value};

use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use super::super::state::{GatewayState, FLEET_PROTOCOL_VERSIONS_HEADER};

use super::support::*;

#[tokio::test]
async fn fleet_enrollment_and_hello_return_identity_and_capabilities() {
    let tmp = temp_home();
    let state = state_for_tmp(&tmp, Duration::minutes(5));
    let bootstrap = fleet_bootstrap(&state, &[], None);
    let (status, enrolled) = json_response_with_state(
        state.clone(),
        fleet_enroll_request(fleet_enroll_body(
            &bootstrap,
            &[FLEET_SCOPE_HELLO, FLEET_SCOPE_ROTATE, FLEET_SCOPE_REVOKE],
            vec![99, FLEET_PROTOCOL_VERSION],
        )),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(enrolled["outcome"], "enrolled");
    assert_eq!(enrolled["protocol_version"], FLEET_PROTOCOL_VERSION);
    assert_eq!(enrolled["machine_selector"], "test-host");
    assert_eq!(
        enrolled["installation"]["installation_id"],
        bootstrap.pinned_installation_id
    );
    assert_eq!(enrolled["token_type"], "bearer");
    let token = enrolled["token"].as_str().unwrap().to_string();
    assert!(token.starts_with("sase_fleet_"));
    assert_eq!(
        enrolled["capabilities"]["host"],
        json!([FLEET_SCOPE_REVOKE, FLEET_SCOPE_ROTATE, FLEET_SCOPE_HELLO])
    );

    let (hello_status, hello) = json_response_with_state(
        state,
        Request::builder()
            .uri("/api/fleet/v1/hello")
            .header("authorization", format!("Bearer {token}"))
            .header(
                FLEET_PROTOCOL_VERSIONS_HEADER,
                format!(
                    "{}, {FLEET_PROTOCOL_VERSION}",
                    FLEET_PROTOCOL_VERSION + 1
                ),
            )
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(hello_status, StatusCode::OK);
    assert_eq!(hello["protocol_version"], FLEET_PROTOCOL_VERSION);
    assert_eq!(hello["schema_version"], GATEWAY_WIRE_SCHEMA_VERSION);
    assert_eq!(
        hello["capabilities"]["schema_version"],
        FLEET_API_WIRE_SCHEMA_VERSION
    );
    assert_eq!(
        hello["fleet_contract_schema_version"],
        sase_core::FLEET_CONTRACT_SCHEMA_VERSION
    );
    assert_ne!(
        hello["capabilities"]["schema_version"],
        hello["fleet_contract_schema_version"]
    );
    assert_eq!(
        hello["gateway_version"],
        json!({
            "service": "sase-gateway",
            "package_version": env!("CARGO_PKG_VERSION")
        })
    );
    assert_eq!(
        hello["installation"]["installation_id"],
        bootstrap.pinned_installation_id
    );
    assert_eq!(hello["credential"]["controller_id"], "controller-a");
    assert_eq!(
        hello["cursor"]["schema_version"],
        sase_core::FLEET_CONTRACT_SCHEMA_VERSION
    );
    assert_eq!(
        hello["counts"]["schema_version"],
        sase_core::FLEET_CONTRACT_SCHEMA_VERSION
    );
    assert!(hello["counts"]["logical_agent_total"].is_u64());
    assert_eq!(
        hello["freshness"]["schema_version"],
        sase_core::FLEET_CONTRACT_SCHEMA_VERSION
    );

    let mut old_hello = hello.clone();
    old_hello
        .as_object_mut()
        .expect("hello response is an object")
        .remove("fleet_contract_schema_version");
    let parsed: FleetHelloResponseWire =
        serde_json::from_value(old_hello).unwrap();
    assert_eq!(parsed.fleet_contract_schema_version, None);
    assert_eq!(
        parsed.capabilities.schema_version,
        FLEET_API_WIRE_SCHEMA_VERSION
    );
    assert_eq!(parsed.schema_version, GATEWAY_WIRE_SCHEMA_VERSION);
}

#[test]
fn attention_context_capability_requires_attention_read_scope() {
    let without_scope = crate::fleet_auth::fleet_capabilities(&[]);
    assert!(without_scope.resource.is_empty());
    let with_scope = crate::fleet_auth::fleet_capabilities(&[
        crate::fleet_auth::FLEET_SCOPE_ATTENTION_READ.to_string(),
    ]);
    assert_eq!(
        with_scope.resource,
        vec![
            sase_core::fleet_attention_context::FLEET_ATTENTION_CONTEXT_CAPABILITY_READ
                .to_string()
        ]
    );
}

#[tokio::test]
async fn fleet_enrollment_rejects_replayed_and_expired_bootstrap_secrets() {
    let tmp = temp_home();
    let state = state_for_tmp(&tmp, Duration::minutes(5));
    let bootstrap = fleet_bootstrap(&state, &[], None);
    let body = fleet_enroll_body(&bootstrap, &[], vec![FLEET_PROTOCOL_VERSION]);
    let (first_status, _first) = json_response_with_state(
        state.clone(),
        fleet_enroll_request(body.clone()),
    )
    .await;
    assert_eq!(first_status, StatusCode::OK);

    let (replay_status, replay) =
        json_response_with_state(state.clone(), fleet_enroll_request(body))
            .await;
    assert_eq!(replay_status, StatusCode::CONFLICT);
    assert_eq!(replay["code"], "bootstrap_consumed");

    let expired = fleet_bootstrap_at(&state, 2.0, 1.0);
    let (expired_status, expired_response) = json_response_with_state(
        state,
        fleet_enroll_request(fleet_enroll_body(
            &expired,
            &[],
            vec![FLEET_PROTOCOL_VERSION],
        )),
    )
    .await;
    assert_eq!(expired_status, StatusCode::BAD_REQUEST);
    assert_eq!(expired_response["code"], "bootstrap_expired");
}

#[tokio::test]
async fn fleet_routes_enforce_declared_scopes() {
    let tmp = temp_home();
    let state = state_for_tmp(&tmp, Duration::minutes(5));
    let bootstrap = fleet_bootstrap(&state, &[FLEET_SCOPE_HELLO], None);
    let (enroll_status, enrolled) = json_response_with_state(
        state.clone(),
        fleet_enroll_request(fleet_enroll_body(
            &bootstrap,
            &[FLEET_SCOPE_HELLO],
            vec![FLEET_PROTOCOL_VERSION],
        )),
    )
    .await;
    assert_eq!(enroll_status, StatusCode::OK);
    let token = enrolled["token"].as_str().unwrap();

    let (summary_status, summary) = json_response_with_state(
        state.clone(),
        fleet_json_request("GET", "/api/fleet/v1/summary", Some(token), None),
    )
    .await;
    assert_eq!(summary_status, StatusCode::FORBIDDEN);
    assert_eq!(summary["code"], "scope_denied");
    assert_eq!(summary["target"], FLEET_SCOPE_SUMMARY_READ);
    assert_eq!(state.fleet_reads().refresh_count_for_test(), 0);

    let (rotate_status, rotate) = json_response_with_state(
        state,
        fleet_json_request(
            "POST",
            "/api/fleet/v1/credential/rotate",
            Some(token),
            Some(json!({
                "schema_version": GATEWAY_WIRE_SCHEMA_VERSION,
                "supported_protocol_versions": [FLEET_PROTOCOL_VERSION]
            })),
        ),
    )
    .await;
    assert_eq!(rotate_status, StatusCode::FORBIDDEN);
    assert_eq!(rotate["code"], "scope_denied");
    assert_eq!(rotate["target"], FLEET_SCOPE_ROTATE);
}

#[tokio::test]
async fn fleet_launch_accepts_scoped_request_and_returns_receipt() {
    let tmp = temp_home();
    let state = state_for_agent_bridge(&tmp);
    let bootstrap = fleet_bootstrap(&state, &[FLEET_SCOPE_LAUNCH], None);
    let (enroll_status, enrolled) = json_response_with_state(
        state.clone(),
        fleet_enroll_request(fleet_enroll_body(
            &bootstrap,
            &[FLEET_SCOPE_LAUNCH],
            vec![FLEET_PROTOCOL_VERSION],
        )),
    )
    .await;
    assert_eq!(enroll_status, StatusCode::OK);
    let token = enrolled["token"].as_str().unwrap();

    let body = sample_fleet_launch_body(
        &bootstrap.pinned_installation_id,
        "dispatch-request-1",
    );
    let (status, launch) =
        post_fleet_launch(state.clone(), token, body.clone()).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(launch["decision"], "accept_new");
    assert_eq!(launch["reason"], "unseen_in_window");
    assert_eq!(launch["receipt"]["state"], "pending");
    assert_eq!(
        launch["receipt"]["target_installation_id"],
        bootstrap.pinned_installation_id
    );

    let settled =
        wait_for_launch_receipt_state(&state, token, &body, "settled").await;
    assert_eq!(settled["decision"], "return_original_receipt");
    assert_eq!(settled["receipt"]["message"], "mobile-demo");
    assert_eq!(
        settled["receipt"]["logical_locator"]["agent_id"],
        "mobile-demo"
    );

    wait_for_agents_changed(&state, "fleet_launch", "mobile-demo").await;
    let events = state
        .event_hub
        .replay_after("0000000000000000")
        .unwrap()
        .unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayloadWire::AgentsChanged {
            reason,
            agent_name: Some(name),
            timestamp: Some(_),
        } if reason == "fleet_launch" && name == "mobile-demo"
    )));
}

#[tokio::test]
async fn fleet_launch_omits_bridge_name_when_prompt_has_id() {
    let tmp = temp_home();
    let launches = Arc::new(Mutex::new(Vec::new()));
    let state = state_for_custom_agent_bridge(
        &tmp,
        Arc::new(CapturingLaunchBridge {
            home: tmp.path().to_path_buf(),
            launches: launches.clone(),
        }),
    );
    let bootstrap = fleet_bootstrap(&state, &[FLEET_SCOPE_LAUNCH], None);
    let (enroll_status, enrolled) = json_response_with_state(
        state.clone(),
        fleet_enroll_request(fleet_enroll_body(
            &bootstrap,
            &[FLEET_SCOPE_LAUNCH],
            vec![FLEET_PROTOCOL_VERSION],
        )),
    )
    .await;
    assert_eq!(enroll_status, StatusCode::OK);
    let token = enrolled["token"].as_str().unwrap();

    let mut body = sample_fleet_launch_body(
        &bootstrap.pinned_installation_id,
        "dispatch-named-1",
    );
    body["intent"]["prompt"] = json!("%id:observer\n#gh:sase Watch Apollo");
    body["intent"]["name"] = json!("dispatch-named-1");
    let intent: sase_core::FleetLaunchIntentWire =
        serde_json::from_value(body["intent"].clone()).unwrap();
    body["payload_fingerprint"] = serde_json::to_value(
        sase_core::fleet_launch_payload_fingerprint(&intent).unwrap(),
    )
    .unwrap();

    let (status, launch) =
        post_fleet_launch(state.clone(), token, body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(launch["decision"], "accept_new");
    let _settled =
        wait_for_launch_receipt_state(&state, token, &body, "settled").await;
    let captured = launches.lock().expect("launch capture lock");
    assert_eq!(captured.len(), 1);
    assert!(
        captured[0].name.is_none(),
        "gateway must not duplicate an identity already in the prompt: {:?}",
        captured[0].name
    );
    assert!(captured[0].prompt.contains("%id:observer"));
}

#[tokio::test]
async fn fleet_launch_replays_delayed_launch_and_reconciles_visible_row() {
    let tmp = temp_home();
    let launch_count = Arc::new(AtomicUsize::new(0));
    let state = state_for_custom_agent_bridge(
        &tmp,
        Arc::new(DelayedLaunchBridge {
            home: tmp.path().to_path_buf(),
            launch_count: launch_count.clone(),
            delay: StdDuration::from_millis(80),
        }),
    );
    let bootstrap = fleet_bootstrap(
        &state,
        &[FLEET_SCOPE_LAUNCH, FLEET_SCOPE_MUTATE],
        None,
    );
    let (enroll_status, enrolled) = json_response_with_state(
        state.clone(),
        fleet_enroll_request(fleet_enroll_body(
            &bootstrap,
            &[FLEET_SCOPE_LAUNCH, FLEET_SCOPE_MUTATE],
            vec![FLEET_PROTOCOL_VERSION],
        )),
    )
    .await;
    assert_eq!(enroll_status, StatusCode::OK);
    let token = enrolled["token"].as_str().unwrap();

    let empty = state
        .fleet_reads
        .catalog(sase_core::FleetCatalogQueryWire {
            schema_version: 1,
            scope: sase_core::FleetCatalogScopeWire::Presentation,
            snapshot_id: None,
            cursor: None,
            limit: Some(10),
            project_ids: Vec::new(),
            query: None,
            status_buckets: Vec::new(),
            include_terminal: true,
        })
        .await
        .unwrap();
    assert!(empty.page.rows.is_empty());

    let body = sample_fleet_launch_body(
        &bootstrap.pinned_installation_id,
        "dispatch-request-delayed",
    );
    let (first_status, first) =
        post_fleet_launch(state.clone(), token, body.clone()).await;
    assert_eq!(first_status, StatusCode::OK);
    assert_eq!(first["decision"], "accept_new");
    assert_eq!(first["receipt"]["state"], "pending");

    let (replay_status, replay) =
        post_fleet_launch(state.clone(), token, body.clone()).await;
    assert_eq!(replay_status, StatusCode::OK);
    assert_eq!(replay["decision"], "return_original_receipt");
    assert_eq!(replay["receipt"]["state"], "pending");

    let settled =
        wait_for_launch_receipt_state(&state, token, &body, "settled").await;
    assert_eq!(
        settled["receipt"]["logical_locator"]["agent_id"],
        "mobile-demo"
    );
    assert!(settled["receipt"]["instance_locator"].is_object());
    assert_eq!(launch_count.load(AtomicOrdering::SeqCst), 1);

    let page = state
        .fleet_reads
        .catalog(sase_core::FleetCatalogQueryWire {
            schema_version: 1,
            scope: sase_core::FleetCatalogScopeWire::Presentation,
            snapshot_id: None,
            cursor: None,
            limit: Some(10),
            project_ids: Vec::new(),
            query: None,
            status_buckets: Vec::new(),
            include_terminal: true,
        })
        .await
        .unwrap();
    assert!(page
        .page
        .rows
        .iter()
        .any(|row| row.logical_locator.agent_id == "mobile-demo"));

    let summary = first_summary(&state).await;
    let (stop_status, stop) = post_mutate(
        state,
        token,
        mutation_body(
            &summary,
            &bootstrap.pinned_installation_id,
            "stop",
            "op-stop-launched",
            json!({}),
        ),
    )
    .await;
    assert_eq!(stop_status, StatusCode::OK);
    assert_eq!(stop["receipt"]["state"], "settled");
    assert_eq!(
        stop["receipt"]["target"]["logical"]["agent_id"],
        "mobile-demo"
    );
}

#[tokio::test]
async fn fleet_launch_failure_settles_failed_without_raw_bridge_output() {
    let tmp = temp_home();
    let launch_count = Arc::new(AtomicUsize::new(0));
    let state = state_for_custom_agent_bridge(
        &tmp,
        Arc::new(FailingLaunchBridge {
            launch_count: launch_count.clone(),
        }),
    );
    let bootstrap = fleet_bootstrap(&state, &[FLEET_SCOPE_LAUNCH], None);
    let (enroll_status, enrolled) = json_response_with_state(
        state.clone(),
        fleet_enroll_request(fleet_enroll_body(
            &bootstrap,
            &[FLEET_SCOPE_LAUNCH],
            vec![FLEET_PROTOCOL_VERSION],
        )),
    )
    .await;
    assert_eq!(enroll_status, StatusCode::OK);
    let token = enrolled["token"].as_str().unwrap();
    let body = sample_fleet_launch_body(
        &bootstrap.pinned_installation_id,
        "dispatch-request-failed",
    );

    let (first_status, first) =
        post_fleet_launch(state.clone(), token, body.clone()).await;
    assert_eq!(first_status, StatusCode::OK);
    assert_eq!(first["receipt"]["state"], "pending");

    let failed =
        wait_for_launch_receipt_state(&state, token, &body, "failed").await;
    assert_eq!(failed["decision"], "return_original_receipt");
    assert_eq!(
        failed["receipt"]["message"],
        "launch_failed: agent_bridge:launch-text:invalid-request"
    );
    assert_eq!(launch_count.load(AtomicOrdering::SeqCst), 1);
}

#[tokio::test]
async fn fleet_launch_recovers_pending_reservation_after_gateway_restart() {
    let tmp = temp_home();
    let first_state = state_for_agent_bridge(&tmp);
    let bootstrap = fleet_bootstrap(&first_state, &[FLEET_SCOPE_LAUNCH], None);
    let (enroll_status, enrolled) = json_response_with_state(
        first_state.clone(),
        fleet_enroll_request(fleet_enroll_body(
            &bootstrap,
            &[FLEET_SCOPE_LAUNCH],
            vec![FLEET_PROTOCOL_VERSION],
        )),
    )
    .await;
    assert_eq!(enroll_status, StatusCode::OK);
    let token = enrolled["token"].as_str().unwrap();
    let body = sample_fleet_launch_body(
        &bootstrap.pinned_installation_id,
        "dispatch-request-restart",
    );
    let request: sase_core::FleetLaunchRequestWire =
        serde_json::from_value(body.clone()).unwrap();
    let admission = first_state
        .fleet_launches
        .reserve(
            &request,
            &bootstrap.pinned_installation_id,
            current_unix_time(),
        )
        .unwrap();
    assert_eq!(
        admission.decision,
        sase_core::OperationDecisionKindWire::AcceptNew
    );
    assert_eq!(
        admission.receipt.state,
        sase_core::OperationReceiptStateWire::Pending
    );
    assert!(admission.should_launch);
    seed_fleet_agent(tmp.path(), "mobile-demo", true, false);

    let launch_count = Arc::new(AtomicUsize::new(0));
    let restarted_state = state_for_custom_agent_bridge(
        &tmp,
        Arc::new(FailingLaunchBridge {
            launch_count: launch_count.clone(),
        }),
    );

    let (status, recovered) =
        post_fleet_launch(restarted_state, token, body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(recovered["decision"], "return_original_receipt");
    assert_eq!(recovered["receipt"]["state"], "settled");
    assert_eq!(
        recovered["receipt"]["logical_locator"]["agent_id"],
        "mobile-demo"
    );
    assert!(recovered["receipt"]["instance_locator"].is_object());
    assert_eq!(launch_count.load(AtomicOrdering::SeqCst), 0);
}

fn mutation_body(
    summary: &sase_core::ResolvedAgentSummaryWire,
    installation_id: &str,
    kind: &str,
    operation_id: &str,
    extra: serde_json::Value,
) -> Value {
    let mut intent = json!({
        "schema_version": 1,
        "kind": kind,
        "target": summary.exact_locator.clone().expect("exact locator"),
        "row_revision": summary.row_revision.clone(),
        "reason": extra.get("reason").cloned().unwrap_or(Value::Null),
        "fork_prompt": extra.get("fork_prompt").cloned().unwrap_or(Value::Null),
        "kill_source_first": extra.get("kill_source_first").cloned().unwrap_or(Value::Null),
        "follow": extra.get("follow").and_then(Value::as_bool).unwrap_or(false)
    });
    if extra.get("run_id").is_some() {
        intent["target"]["run_id"] = extra["run_id"].clone();
    }
    if extra.get("revision").is_some() {
        intent["row_revision"]["revision"] = extra["revision"].clone();
    }
    let intent_wire: sase_core::FleetMutationIntentWire =
        serde_json::from_value(intent.clone()).unwrap();
    let fingerprint =
        sase_core::fleet_mutation_payload_fingerprint(&intent_wire).unwrap();
    json!({
        "schema_version": 1,
        "key": {
            "schema_version": 1,
            "controller_id": "controller-a",
            "operation_id": operation_id
        },
        "target_installation_id": installation_id,
        "intent": intent,
        "payload_fingerprint": fingerprint,
        "acceptance_window_seconds": 30.0
    })
}

async fn post_mutate(
    state: GatewayState,
    token: &str,
    body: Value,
) -> (StatusCode, Value) {
    let mut request = fleet_json_request(
        "POST",
        "/api/fleet/v1/mutate",
        Some(token),
        Some(body),
    );
    request.headers_mut().insert(
        FLEET_PROTOCOL_VERSIONS_HEADER,
        HeaderValue::from(FLEET_PROTOCOL_VERSION),
    );
    json_response_with_state(state, request).await
}

async fn post_fleet_launch(
    state: GatewayState,
    token: &str,
    body: Value,
) -> (StatusCode, Value) {
    let mut request = fleet_json_request(
        "POST",
        "/api/fleet/v1/launch",
        Some(token),
        Some(body),
    );
    request.headers_mut().insert(
        FLEET_PROTOCOL_VERSIONS_HEADER,
        HeaderValue::from(FLEET_PROTOCOL_VERSION),
    );
    json_response_with_state(state, request).await
}

async fn wait_for_launch_receipt_state(
    state: &GatewayState,
    token: &str,
    body: &Value,
    expected: &str,
) -> Value {
    for _ in 0..250 {
        let (status, value) =
            post_fleet_launch(state.clone(), token, body.clone()).await;
        assert_eq!(status, StatusCode::OK);
        if value["receipt"]["state"] == expected {
            return value;
        }
        tokio::time::sleep(StdDuration::from_millis(20)).await;
    }
    panic!("fleet launch receipt never reached state {expected}");
}

async fn wait_for_agents_changed(
    state: &GatewayState,
    reason: &str,
    agent_name: &str,
) {
    for _ in 0..50 {
        let Some(events) =
            state.event_hub.replay_after("0000000000000000").unwrap()
        else {
            tokio::time::sleep(StdDuration::from_millis(20)).await;
            continue;
        };
        if events.iter().any(|event| {
            matches!(
                &event.payload,
                EventPayloadWire::AgentsChanged {
                    reason: event_reason,
                    agent_name: Some(name),
                    timestamp: Some(_),
                } if event_reason == reason && name == agent_name
            )
        }) {
            return;
        }
        tokio::time::sleep(StdDuration::from_millis(20)).await;
    }
    panic!("agents_changed event {reason}/{agent_name} was not published");
}

#[tokio::test]
async fn fleet_mutate_denies_missing_scope() {
    let tmp = temp_home();
    seed_fleet_agent(tmp.path(), "mobile-demo", true, false);
    let state = state_for_agent_bridge(&tmp);
    let (token, installation_id) =
        enroll_mutate(&state, &[FLEET_SCOPE_HELLO]).await;
    let summary = first_summary(&state).await;
    let (status, body) = post_mutate(
        state,
        &token,
        mutation_body(&summary, &installation_id, "stop", "op-stop", json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["code"], "scope_denied");
    assert_eq!(body["target"], FLEET_SCOPE_MUTATE);
}

#[tokio::test]
async fn fleet_mutate_stop_settles_and_replays() {
    let tmp = temp_home();
    seed_fleet_agent(tmp.path(), "mobile-demo", true, false);
    let state = state_for_agent_bridge(&tmp);
    let (token, installation_id) =
        enroll_mutate(&state, &[FLEET_SCOPE_MUTATE]).await;
    let summary = first_summary(&state).await;
    let body = mutation_body(
        &summary,
        &installation_id,
        "stop",
        "op-stop",
        json!({"reason": "user-stop"}),
    );
    let (status, mutate) =
        post_mutate(state.clone(), &token, body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(mutate["decision"], "accept_new");
    assert_eq!(mutate["receipt"]["state"], "settled");
    assert_eq!(mutate["receipt"]["outcome"], "applied");
    let (replay_status, replay) =
        post_mutate(state.clone(), &token, body).await;
    assert_eq!(replay_status, StatusCode::OK);
    assert_eq!(replay["decision"], "return_original_receipt");
    assert_eq!(replay["receipt"], mutate["receipt"]);
    let events = state
        .event_hub
        .replay_after("0000000000000000")
        .unwrap()
        .unwrap();
    assert!(events.iter().any(|event| matches!(
        &event.payload,
        EventPayloadWire::AgentsChanged {
            reason,
            agent_name: Some(name),
            timestamp: Some(_),
        } if reason == "fleet_mutate" && name == "mobile-demo"
    )));
}

#[tokio::test]
async fn fleet_mutate_changed_payload_conflicts() {
    let tmp = temp_home();
    seed_fleet_agent(tmp.path(), "mobile-demo", true, false);
    let state = state_for_agent_bridge(&tmp);
    let (token, installation_id) =
        enroll_mutate(&state, &[FLEET_SCOPE_MUTATE]).await;
    let summary = first_summary(&state).await;
    let first = mutation_body(
        &summary,
        &installation_id,
        "stop",
        "op-stop",
        json!({"reason": "first"}),
    );
    let (status, _) = post_mutate(state.clone(), &token, first).await;
    assert_eq!(status, StatusCode::OK);
    let second = mutation_body(
        &summary,
        &installation_id,
        "stop",
        "op-stop",
        json!({"reason": "second"}),
    );
    let (status, _body) = post_mutate(state, &token, second).await;
    assert_eq!(status, StatusCode::CONFLICT);
}

#[tokio::test]
async fn fleet_mutate_refuses_stale_revision_and_superseded_instance() {
    let tmp = temp_home();
    let old_artifact = seed_fleet_agent(tmp.path(), "mobile-demo", true, false);
    let old_state = state_for_agent_bridge(&tmp);
    let (_, installation_id) =
        enroll_mutate(&old_state, &[FLEET_SCOPE_MUTATE]).await;
    // Capture the real old exact locator from the running fixture before
    // the instance is replaced.
    let old_summary = first_summary(&old_state).await;
    let old_locator = old_summary.exact_locator.clone().expect("exact locator");

    // Replace the fixture instance under the same logical key: remove the
    // old artifact and seed a successor in a new timestamp bucket so its
    // run_id genuinely differs from the captured locator.
    std::fs::remove_dir_all(&old_artifact).unwrap();
    let prior_bucket = chrono::Utc::now().format("%Y%m%d%H%M%S").to_string();
    while chrono::Utc::now().format("%Y%m%d%H%M%S").to_string() == prior_bucket
    {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let artifact = seed_fleet_agent(tmp.path(), "mobile-demo", true, false);
    let running_path = artifact.join("running.json");
    let running_before = std::fs::read(&running_path).unwrap();
    let state = state_for_agent_bridge(&tmp);
    let (token, replacement_installation_id) =
        enroll_mutate(&state, &[FLEET_SCOPE_MUTATE]).await;
    assert_eq!(replacement_installation_id, installation_id);
    let summary = first_summary(&state).await;
    let new_locator = summary.exact_locator.clone().expect("exact locator");
    assert_eq!(
        summary.logical_key, old_summary.logical_key,
        "the replacement must keep the same logical row so the captured \
         locator is a genuinely superseded instance of it",
    );
    assert_ne!(
        new_locator.run_id, old_locator.run_id,
        "the replacement instance must carry a genuinely different run_id \
         than the captured old locator",
    );
    let stale = mutation_body(
        &summary,
        &installation_id,
        "stop",
        "op-stale",
        json!({"revision": 99, "reason": "stale"}),
    );
    let (status, body) = post_mutate(state.clone(), &token, stale).await;
    assert_eq!(status, StatusCode::GONE);
    assert_eq!(body["code"], "gone_stale");
    // The captured old locator reuses the replacement's logical key but
    // names the superseded run_id, so it must be rejected as an instance
    // mismatch with zero side effects.
    let superseded = mutation_body(
        &old_summary,
        &installation_id,
        "stop",
        "op-instance",
        json!({"reason": "old"}),
    );
    let (status, body) = post_mutate(state.clone(), &token, superseded).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "conflict_already_handled");

    // Zero lifecycle side effects on the replacement: the rejected old-
    // instance mutations must not have touched the real (current) agent's
    // on-disk state, and the real instance's own exact locator must still
    // be mutable normally afterward, proving nothing about its mutation
    // path was consumed, locked, or corrupted by the rejected attempts.
    let running_after = std::fs::read(&running_path).unwrap();
    assert_eq!(
        running_before, running_after,
        "a rejected mutation against a superseded instance must not \
         modify the real replacement's on-disk lifecycle state",
    );
    let accepted = mutation_body(
        &summary,
        &installation_id,
        "stop",
        "op-real",
        json!({"reason": "real"}),
    );
    let (status, body) = post_mutate(state, &token, accepted).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "the real replacement instance must still accept a mutation \
         against its own current exact locator: {body}",
    );
}

#[tokio::test]
async fn fleet_mutate_refuses_terminal_missing_capability_and_bridge_failure() {
    let tmp = temp_home();
    seed_fleet_agent(tmp.path(), "mobile-demo", false, false);
    let state = state_for_agent_bridge(&tmp);
    let (token, installation_id) =
        enroll_mutate(&state, &[FLEET_SCOPE_MUTATE]).await;
    let summary = first_summary(&state).await;
    let (status, body) = post_mutate(
        state,
        &token,
        mutation_body(
            &summary,
            &installation_id,
            "stop",
            "op-term",
            json!({"reason": "late"}),
        ),
    )
    .await;
    assert!(
        status == StatusCode::FORBIDDEN || status == StatusCode::CONFLICT,
        "{status} {body}"
    );

    let tmp = temp_home();
    seed_fleet_agent(tmp.path(), "mobile-demo", true, true);
    let state = state_for_agent_bridge(&tmp);
    let (token, installation_id) =
        enroll_mutate(&state, &[FLEET_SCOPE_MUTATE]).await;
    let summary = first_summary(&state).await;
    let (status, body) = post_mutate(
        state,
        &token,
        mutation_body(
            &summary,
            &installation_id,
            "stop",
            "op-cap",
            json!({"reason": "nope"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["code"], "unsupported_action");

    let tmp = temp_home();
    seed_fleet_agent(tmp.path(), "mobile-demo", true, false);
    let state = state_for_tmp(&tmp, Duration::minutes(5));
    let (token, installation_id) =
        enroll_mutate(&state, &[FLEET_SCOPE_MUTATE]).await;
    let summary = first_summary(&state).await;
    let (status, body) = post_mutate(
        state,
        &token,
        mutation_body(
            &summary,
            &installation_id,
            "stop",
            "op-bridge",
            json!({"reason": "bridge"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "bridge_unavailable");
}

#[tokio::test]
async fn fleet_mutate_same_key_returns_settled_after_terminal() {
    let tmp = temp_home();
    let artifact = seed_fleet_agent(tmp.path(), "mobile-demo", true, false);
    let state = state_for_agent_bridge(&tmp);
    let (token, installation_id) =
        enroll_mutate(&state, &[FLEET_SCOPE_MUTATE]).await;
    let summary = first_summary(&state).await;
    let body = mutation_body(
        &summary,
        &installation_id,
        "stop",
        "op-terminal-replay",
        json!({"reason": "user-stop"}),
    );
    let (status, first) =
        post_mutate(state.clone(), &token, body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["receipt"]["state"], "settled");
    std::fs::remove_file(artifact.join("running.json")).ok();
    std::fs::write(
        artifact.join("done.json"),
        serde_json::to_vec(&serde_json::json!({
            "name": "mobile-demo",
            "status": "completed"
        }))
        .unwrap(),
    )
    .unwrap();
    sase_core::rebuild_agent_artifact_index(
        &tmp.path().join("agent_artifact_index.sqlite"),
        &tmp.path().join("projects"),
        sase_core::agent_scan::AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    let (status, second) =
        post_mutate(state.clone(), &token, body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second["decision"], "return_original_receipt");
    assert_eq!(second["receipt"], first["receipt"]);
    assert_eq!(second["receipt"]["state"], "settled");
}

#[tokio::test]
async fn fleet_stop_retains_row_with_retry_and_fork() {
    use crate::host_bridge::{AgentHostBridge, HostBridgeError};
    use crate::wire::{
        MobileAgentKillRequestWire, MobileAgentKillResultWire,
        GATEWAY_WIRE_SCHEMA_VERSION,
    };
    use std::sync::{Arc, Mutex};

    #[derive(Debug)]
    struct CapturingKillBridge {
        kills: Arc<Mutex<Vec<MobileAgentKillRequestWire>>>,
    }

    impl AgentHostBridge for CapturingKillBridge {
        fn launch_text(
            &self,
            _request: &crate::wire::MobileAgentTextLaunchRequestWire,
        ) -> Result<crate::wire::MobileAgentLaunchResultWire, HostBridgeError>
        {
            Ok(super::support::sample_launch_result("mobile-demo"))
        }

        fn kill_agent(
            &self,
            name: &str,
            request: &MobileAgentKillRequestWire,
        ) -> Result<MobileAgentKillResultWire, HostBridgeError> {
            self.kills.lock().unwrap().push(request.clone());
            Ok(MobileAgentKillResultWire {
                schema_version: GATEWAY_WIRE_SCHEMA_VERSION,
                name: name.to_string(),
                status: "killed".to_string(),
                pid: Some(4242),
                changed: true,
                message: None,
            })
        }
    }

    let tmp = temp_home();
    seed_fleet_agent(tmp.path(), "mobile-demo", true, false);
    let kills = Arc::new(Mutex::new(Vec::new()));
    let state = super::support::state_for_custom_agent_bridge(
        &tmp,
        Arc::new(CapturingKillBridge {
            kills: kills.clone(),
        }),
    );
    let (token, installation_id) =
        enroll_mutate(&state, &[FLEET_SCOPE_MUTATE]).await;
    let summary = first_summary(&state).await;
    let (status, mutate) = post_mutate(
        state.clone(),
        &token,
        mutation_body(
            &summary,
            &installation_id,
            "stop",
            "op-retain",
            json!({"reason": "user-stop"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(mutate["receipt"]["state"], "settled");
    {
        let captured = kills.lock().unwrap();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].retain_for_retry, Some(true));
    }
    let page = state
        .fleet_reads
        .catalog(sase_core::FleetCatalogQueryWire {
            schema_version: 1,
            scope: sase_core::FleetCatalogScopeWire::Presentation,
            snapshot_id: None,
            cursor: None,
            limit: Some(10),
            project_ids: Vec::new(),
            query: None,
            status_buckets: Vec::new(),
            include_terminal: true,
        })
        .await
        .unwrap();
    let row = page
        .page
        .rows
        .iter()
        .find(|row| row.logical_locator.agent_id == "mobile-demo")
        .expect("fleet stop must keep the row served");
    assert!(row
        .capabilities
        .resource
        .contains(&"lifecycle.retry".to_string()));
    assert!(row
        .capabilities
        .resource
        .contains(&"lifecycle.fork".to_string()));
}

#[tokio::test]
async fn fleet_catalog_overlay_serves_fresh_launch_before_rebuild() {
    let tmp = temp_home();
    seed_fleet_agent(tmp.path(), "alpha", true, false);
    let state = state_for_agent_bridge(&tmp);
    let initial = state
        .fleet_reads
        .catalog(sase_core::FleetCatalogQueryWire {
            schema_version: 1,
            scope: sase_core::FleetCatalogScopeWire::Presentation,
            snapshot_id: None,
            cursor: None,
            limit: Some(10),
            project_ids: Vec::new(),
            query: None,
            status_buckets: Vec::new(),
            include_terminal: true,
        })
        .await
        .unwrap();
    assert!(initial
        .page
        .rows
        .iter()
        .any(|row| row.logical_locator.agent_id == "alpha"));
    let _beta_artifact =
        seed_fleet_agent(tmp.path(), "overlay-new", true, false);
    let fresh =
        crate::fleet_reads::FleetReadService::new(tmp.path().to_path_buf());
    let fresh_page = fresh
        .catalog(sase_core::FleetCatalogQueryWire {
            schema_version: 1,
            scope: sase_core::FleetCatalogScopeWire::Presentation,
            snapshot_id: None,
            cursor: None,
            limit: Some(10),
            project_ids: Vec::new(),
            query: None,
            status_buckets: Vec::new(),
            include_terminal: true,
        })
        .await
        .unwrap();
    let beta = fresh_page
        .page
        .rows
        .iter()
        .find(|row| row.logical_locator.agent_id == "overlay-new")
        .expect("fresh index must contain the new row")
        .clone();
    let installation =
        state.fleet_store.ensure_installation_identity().unwrap();
    let launch_body = super::support::sample_fleet_launch_body(
        &installation.installation_id,
        "overlay-launch-1",
    );
    let launch_request: sase_core::FleetLaunchRequestWire =
        serde_json::from_value(launch_body).unwrap();
    let admission = state
        .fleet_launches
        .reserve(
            &launch_request,
            &installation.installation_id,
            crate::fleet_auth::current_unix_time(),
        )
        .unwrap();
    let settled = state
        .fleet_launches
        .settle_recovered(
            &admission.receipt,
            Some(beta.logical_locator.clone()),
            beta.exact_locator.clone(),
            Some("overlay-new".to_string()),
        )
        .unwrap();
    assert_eq!(settled.state, sase_core::OperationReceiptStateWire::Settled);
    let overlaid = state
        .fleet_reads
        .catalog(sase_core::FleetCatalogQueryWire {
            schema_version: 1,
            scope: sase_core::FleetCatalogScopeWire::Presentation,
            snapshot_id: None,
            cursor: None,
            limit: Some(10),
            project_ids: Vec::new(),
            query: None,
            status_buckets: Vec::new(),
            include_terminal: true,
        })
        .await
        .unwrap();
    let row = overlaid
        .page
        .rows
        .iter()
        .find(|row| row.logical_key == beta.logical_key)
        .expect("overlay must serve the fresh row from the cached snapshot");
    assert!(row
        .capabilities
        .resource
        .contains(&"lifecycle.stop".to_string()));
    let detail = state
        .fleet_reads
        .detail(sase_core::FleetDetailRequestWire {
            schema_version: sase_core::FLEET_CONTRACT_SCHEMA_VERSION,
            logical_key: beta.logical_key.clone(),
        })
        .await
        .unwrap();
    assert_eq!(detail.detail.summary.logical_key, beta.logical_key);
    assert!(detail
        .detail
        .summary
        .capabilities
        .resource
        .contains(&"lifecycle.stop".to_string()));
    let missing = state
        .fleet_reads
        .detail(sase_core::FleetDetailRequestWire {
            schema_version: sase_core::FLEET_CONTRACT_SCHEMA_VERSION,
            logical_key: "missing-logical-key".to_string(),
        })
        .await;
    assert!(missing.is_err());
}
