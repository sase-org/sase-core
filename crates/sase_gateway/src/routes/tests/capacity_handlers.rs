use std::path::Path;
use std::time::Duration as StdDuration;

use axum::body::Body;
use axum::http::{Request, StatusCode};

use chrono::Duration;

use serde_json::{json, Value};

use tempfile::TempDir;

use crate::capacity::{
    read_machine_capacity_days, MachineCapacityError,
    MACHINE_CAPACITY_DAYS_FILE, MACHINE_CAPACITY_FILE,
    MACHINE_CAPACITY_MAX_BYTES,
};
use crate::fleet_auth::current_unix_time;
use crate::push::PushConfig;

use super::super::state::{
    GatewayState, GatewayStateOptions, DEFAULT_EVENT_BUFFER_CAPACITY,
    DEFAULT_MAX_ATTACHMENT_BYTES,
};
use super::super::support::default_attachment_token_ttl;

use super::support::*;

const OWNER: &str = "owner@example.com";
const LOGIN: &str = "Tailscale-User-Login";
const CAPACITY: &str = "/api/v1/capacity";
const DAYS: &str = "/api/v1/capacity/days";

fn state_with_logins(tmp: &TempDir, logins: &[&str]) -> GatewayState {
    state_for_tmp(tmp, Duration::minutes(5)).with_capacity_logins(
        logins.iter().map(|login| login.to_string()).collect(),
    )
}

fn get(uri: &str, headers: &[(&str, &str)]) -> Request<Body> {
    let mut builder = Request::builder().uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder.body(Body::empty()).unwrap()
}

fn capacity_get(headers: &[(&str, &str)]) -> Request<Body> {
    get(CAPACITY, headers)
}

fn days_get(headers: &[(&str, &str)]) -> Request<Body> {
    get(DAYS, headers)
}

fn day_json(day: &str, finished: bool) -> Value {
    json!({
        "day": day,
        "finished": finished,
        "day_seconds": 86400,
        "measured_seconds": 85910.25,
        "used_unit_seconds": 1824000.5,
        "limit_unit_seconds": 2749120.0,
        "queued": 44,
        "queue_wait_seconds": 460800.75
    })
}

fn days_json(computed_at: f64) -> Value {
    json!({
        "schema_version": 1,
        "computed_at": computed_at,
        "timezone": "America/New_York",
        "days": [
            day_json("2026-12-30", true),
            day_json("2026-12-31", false)
        ]
    })
}

fn write_days(home: &Path, contents: impl AsRef<[u8]>) {
    std::fs::write(home.join(MACHINE_CAPACITY_DAYS_FILE), contents).unwrap();
}

fn write_both_fresh(home: &Path) {
    write_fresh_capacity(home);
    write_days(home, days_json(current_unix_time()).to_string());
}

fn capacity_json(computed_at: f64) -> Value {
    json!({
        "schema_version": 1,
        "computed_at": computed_at,
        "state": "tight",
        "used": 4.25,
        "limit": 5,
        "free": 0.75,
        "room": 0,
        "queued": 2,
        "summary": "0.75 unit free — a default-weight agent would queue",
        "warnings": [{"code": "example", "message": "An example"}]
    })
}

fn write_capacity(home: &Path, contents: impl AsRef<[u8]>) {
    std::fs::write(home.join(MACHINE_CAPACITY_FILE), contents).unwrap();
}

fn write_fresh_capacity(home: &Path) {
    write_capacity(home, capacity_json(current_unix_time()).to_string());
}

fn audit_lines(home: &Path) -> Vec<Value> {
    std::fs::read_to_string(home.join("mobile_gateway").join("audit.jsonl"))
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

async fn assert_refused(state: GatewayState, request: Request<Body>) {
    let endpoint = request.uri().path().to_string();
    let home = state.sase_home.clone();
    let before = audit_lines(&home).len();
    let (status, body) = json_response_with_state(state, request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body["code"], "unauthorized");
    let audit = audit_lines(&home);
    assert_eq!(audit.len(), before + 1);
    let entry = audit.last().unwrap();
    assert_eq!(entry["endpoint"], endpoint.as_str());
    assert_eq!(entry["outcome"], "unauthorized");
    assert!(!entry.to_string().contains("@example.com"));
}

async fn assert_unavailable(state: GatewayState) {
    assert_route_unavailable(state, CAPACITY).await;
}

async fn assert_route_unavailable(state: GatewayState, uri: &str) {
    let (status, body) =
        json_response_with_state(state, get(uri, &[(LOGIN, OWNER)])).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}");
    assert_eq!(body["code"], "capacity_unavailable", "{uri}");
    assert_eq!(body["target"], "machine_capacity", "{uri}");
}

#[tokio::test]
async fn capacity_allowed_login_reads_the_file_without_an_audit_line() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &["other@example.com", OWNER]);
    write_capacity(
        tmp.path(),
        capacity_json(current_unix_time() - 600.0).to_string(),
    );

    let (status, mut body) =
        json_response_with_state(state, capacity_get(&[(LOGIN, OWNER)])).await;

    assert_eq!(status, StatusCode::OK);
    let age = body
        .as_object_mut()
        .unwrap()
        .remove("age_seconds")
        .and_then(|age| age.as_f64())
        .unwrap();
    assert!((600.0..660.0).contains(&age), "unexpected age {age}");
    let mut expected = capacity_json(0.0);
    expected.as_object_mut().unwrap().remove("computed_at");
    assert_eq!(body, expected);
    assert!(audit_lines(tmp.path()).is_empty());
}

#[tokio::test]
async fn capacity_keeps_null_and_negative_numbers() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    let mut file = capacity_json(current_unix_time());
    file["state"] = json!("blocked");
    file["free"] = Value::Null;
    file["room"] = Value::Null;
    write_capacity(tmp.path(), file.to_string());
    let (status, body) = json_response_with_state(
        state.clone(),
        capacity_get(&[(LOGIN, OWNER)]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["state"], "blocked");
    assert!(body.as_object().unwrap()["room"].is_null());
    assert!(body.as_object().unwrap()["free"].is_null());

    file["state"] = json!("over");
    file["free"] = json!(-1.5);
    file["room"] = json!(0);
    write_capacity(tmp.path(), file.to_string());
    let (_, body) =
        json_response_with_state(state, capacity_get(&[(LOGIN, OWNER)])).await;
    assert_eq!(body["free"], -1.5);
    assert_eq!(body["room"], 0);
}

#[tokio::test]
async fn capacity_refuses_requests_the_login_rule_does_not_cover() {
    let tmp = temp_home();
    write_both_fresh(tmp.path());
    let state = state_with_logins(&tmp, &[OWNER]);
    let cases: [&[(&str, &str)]; 8] = [
        &[],
        &[(LOGIN, "stranger@example.com")],
        &[(LOGIN, "")],
        &[(LOGIN, "OWNER@example.com")],
        &[(LOGIN, "owner@example.com, owner@example.com")],
        &[(LOGIN, OWNER), (LOGIN, OWNER)],
        &[(LOGIN, OWNER), ("Tailscale-Funnel-Request", "?1")],
        &[
            (LOGIN, "stranger@example.com"),
            ("authorization", "Bearer x"),
        ],
    ];
    for uri in [CAPACITY, DAYS] {
        for headers in cases {
            assert_refused(state.clone(), get(uri, headers)).await;
        }
        assert_refused(
            state_with_logins(&tmp, &[]),
            get(uri, &[(LOGIN, OWNER)]),
        )
        .await;
    }
}

#[tokio::test]
async fn capacity_login_needs_a_loopback_listener() {
    let tmp = temp_home();
    write_both_fresh(tmp.path());
    for bind_addr in ["0.0.0.0:7629", "192.0.2.10:7629", "not-an-address"] {
        let state = GatewayState::new_with_options(GatewayStateOptions {
            bind_addr: bind_addr.to_string(),
            sase_home: tmp.path().to_path_buf(),
            host_label: "test-host".to_string(),
            event_buffer_capacity: DEFAULT_EVENT_BUFFER_CAPACITY,
            heartbeat_interval: StdDuration::from_secs(60),
            attachment_token_ttl: default_attachment_token_ttl(),
            max_attachment_bytes: DEFAULT_MAX_ATTACHMENT_BYTES,
            push_config: PushConfig::default(),
        })
        .with_capacity_logins(vec![OWNER.to_string()]);
        assert_refused(state.clone(), capacity_get(&[(LOGIN, OWNER)])).await;
        assert_refused(state, days_get(&[(LOGIN, OWNER)])).await;
    }
}

#[tokio::test]
async fn capacity_accepts_a_device_token_without_a_login() {
    let tmp = temp_home();
    write_both_fresh(tmp.path());
    let state = state_with_logins(&tmp, &[]);
    let (_, _, token, _) = pair_device(state.clone()).await;
    let bearer = format!("Bearer {token}");
    let before = audit_lines(tmp.path()).len();

    let (status, body) = json_response_with_state(
        state.clone(),
        capacity_get(&[("authorization", &bearer)]),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["room"], 0);
    let audit = audit_lines(tmp.path());
    assert_eq!(audit.len(), before + 1);
    assert_eq!(audit.last().unwrap()["outcome"], "success");

    let (status, body) = json_response_with_state(
        state,
        days_get(&[("authorization", &bearer)]),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["days"][0]["queued"], 44);
    let audit = audit_lines(tmp.path());
    assert_eq!(audit.len(), before + 2);
    assert_eq!(audit.last().unwrap()["endpoint"], DAYS);
    assert_eq!(audit.last().unwrap()["outcome"], "success");
}

#[tokio::test]
async fn capacity_login_opens_no_other_route() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    for uri in [
        "/api/v1/agents",
        "/api/v1/session",
        "/api/v1/notifications",
        "/api/v1/events",
    ] {
        let (status, body) = json_response_with_state(
            state.clone(),
            get(uri, &[(LOGIN, OWNER)]),
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{uri}");
        assert_eq!(body["code"], "unauthorized", "{uri}");
    }
}

#[tokio::test]
async fn capacity_is_unavailable_without_a_usable_file() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    assert_unavailable(state.clone()).await;

    let now = current_unix_time();
    let mut future_schema = capacity_json(now);
    future_schema["schema_version"] = json!(2);
    let mut wrong_type = capacity_json(now);
    wrong_type["room"] = json!("many");
    let mut no_timestamp = capacity_json(now);
    no_timestamp.as_object_mut().unwrap().remove("computed_at");
    for contents in [
        String::new(),
        "{\"schema_version\": 1".to_string(),
        "[]".to_string(),
        future_schema.to_string(),
        wrong_type.to_string(),
        no_timestamp.to_string(),
        capacity_json(now + 3600.0).to_string(),
    ] {
        write_capacity(tmp.path(), contents);
        assert_unavailable(state.clone()).await;
    }

    std::fs::remove_file(tmp.path().join(MACHINE_CAPACITY_FILE)).unwrap();
    std::fs::create_dir(tmp.path().join(MACHINE_CAPACITY_FILE)).unwrap();
    assert_unavailable(state).await;
    assert!(audit_lines(tmp.path()).is_empty());
}

#[tokio::test]
async fn capacity_file_size_limit_is_64_kib() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    let mut contents = capacity_json(current_unix_time()).to_string();
    let padding = MACHINE_CAPACITY_MAX_BYTES as usize - contents.len();
    contents.push_str(&" ".repeat(padding));
    write_capacity(tmp.path(), &contents);
    let (status, _) = json_response_with_state(
        state.clone(),
        capacity_get(&[(LOGIN, OWNER)]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    contents.push(' ');
    write_capacity(tmp.path(), &contents);
    assert_unavailable(state).await;
}

#[tokio::test]
async fn capacity_small_clock_skew_reads_as_zero_age() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    write_capacity(
        tmp.path(),
        capacity_json(current_unix_time() + 30.0).to_string(),
    );
    let (status, body) =
        json_response_with_state(state, capacity_get(&[(LOGIN, OWNER)])).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["age_seconds"], 0.0);
}

#[tokio::test]
async fn capacity_days_allowed_login_reads_the_file_without_an_audit_line() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    let mut file = days_json(current_unix_time() - 600.0);
    file["days"][0]["run_ids"] = json!(["stays-on-this-machine"]);
    write_days(tmp.path(), file.to_string());

    let (status, mut body) =
        json_response_with_state(state, days_get(&[(LOGIN, OWNER)])).await;

    assert_eq!(status, StatusCode::OK);
    let age = body
        .as_object_mut()
        .unwrap()
        .remove("age_seconds")
        .and_then(|age| age.as_f64())
        .unwrap();
    assert!((600.0..660.0).contains(&age), "unexpected age {age}");
    let mut expected = days_json(0.0);
    expected.as_object_mut().unwrap().remove("computed_at");
    assert_eq!(body, expected);
    assert!(audit_lines(tmp.path()).is_empty());
}

#[tokio::test]
async fn capacity_days_allows_60_seconds_of_clock_skew() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    write_days(
        tmp.path(),
        days_json(current_unix_time() + 50.0).to_string(),
    );
    let (status, body) =
        json_response_with_state(state.clone(), days_get(&[(LOGIN, OWNER)]))
            .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["age_seconds"], 0.0);

    write_days(
        tmp.path(),
        days_json(current_unix_time() + 70.0).to_string(),
    );
    assert_route_unavailable(state, DAYS).await;

    // The exact boundary, with the clock held still.
    let computed_at = 1_798_748_488.0;
    write_days(tmp.path(), days_json(computed_at).to_string());
    let at_limit =
        read_machine_capacity_days(tmp.path(), computed_at - 60.0).unwrap();
    assert_eq!(at_limit.age_seconds, 0.0);
    assert!(matches!(
        read_machine_capacity_days(tmp.path(), computed_at - 60.5),
        Err(MachineCapacityError::FutureTimestamp)
    ));
}

#[tokio::test]
async fn capacity_days_is_unavailable_without_a_usable_file() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    // The current reading does not stand in for a missing days file.
    write_fresh_capacity(tmp.path());
    assert_route_unavailable(state.clone(), DAYS).await;

    let now = current_unix_time();
    let mut future_schema = days_json(now);
    future_schema["schema_version"] = json!(2);
    let mut wrong_type = days_json(now);
    wrong_type["days"][0]["queued"] = json!("many");
    let mut unknown_queue = days_json(now);
    unknown_queue["days"][0]["queued"] = Value::Null;
    let mut no_timestamp = days_json(now);
    no_timestamp.as_object_mut().unwrap().remove("computed_at");
    let mut no_days = days_json(now);
    no_days.as_object_mut().unwrap().remove("days");
    for contents in [
        String::new(),
        "{\"schema_version\": 1".to_string(),
        "[]".to_string(),
        future_schema.to_string(),
        wrong_type.to_string(),
        unknown_queue.to_string(),
        no_timestamp.to_string(),
        no_days.to_string(),
    ] {
        write_days(tmp.path(), contents);
        assert_route_unavailable(state.clone(), DAYS).await;
    }

    std::fs::remove_file(tmp.path().join(MACHINE_CAPACITY_DAYS_FILE)).unwrap();
    std::fs::create_dir(tmp.path().join(MACHINE_CAPACITY_DAYS_FILE)).unwrap();
    assert_route_unavailable(state, DAYS).await;
    assert!(audit_lines(tmp.path()).is_empty());
}

#[tokio::test]
async fn capacity_days_file_size_limit_is_64_kib() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    let mut contents = days_json(current_unix_time()).to_string();
    let padding = MACHINE_CAPACITY_MAX_BYTES as usize - contents.len();
    contents.push_str(&" ".repeat(padding));
    write_days(tmp.path(), &contents);
    let (status, _) =
        json_response_with_state(state.clone(), days_get(&[(LOGIN, OWNER)]))
            .await;
    assert_eq!(status, StatusCode::OK);

    contents.push(' ');
    write_days(tmp.path(), &contents);
    assert_route_unavailable(state, DAYS).await;
}

#[tokio::test]
async fn capacity_days_holds_62_full_days_well_inside_the_limit() {
    let tmp = temp_home();
    let state = state_with_logins(&tmp, &[OWNER]);
    let first = chrono::NaiveDate::from_ymd_opt(2026, 10, 31).unwrap();
    let days: Vec<Value> = (0..62)
        .map(|offset| {
            let day = (first + Duration::days(offset)).to_string();
            let mut entry = day_json(&day, offset < 61);
            for (field, value) in [
                ("day_seconds", 90000.0),
                ("measured_seconds", 89999.123456),
                ("used_unit_seconds", 12_345_678.123456),
                ("limit_unit_seconds", 23_456_789.123456),
                ("queue_wait_seconds", 1_234_567.123456),
            ] {
                entry[field] = json!(value);
            }
            entry["queued"] = json!(100_000);
            entry
        })
        .collect();
    let mut file = days_json(current_unix_time());
    file["days"] = Value::Array(days);
    // Indented, which is the roomiest way the publisher could write it.
    let contents = serde_json::to_string_pretty(&file).unwrap();
    assert!(
        (contents.len() as u64) < MACHINE_CAPACITY_MAX_BYTES / 2,
        "62 days take {} bytes",
        contents.len()
    );
    write_days(tmp.path(), contents);

    let (status, body) =
        json_response_with_state(state, days_get(&[(LOGIN, OWNER)])).await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["days"], file["days"]);
}
