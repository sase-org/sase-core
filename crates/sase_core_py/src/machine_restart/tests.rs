use super::*;
use crate::json_bridge::json_value_to_py;
use serde_json::{json, Value};

fn call(
    py: Python<'_>,
    module: &Bound<'_, PyModule>,
    name: &str,
    args: &[Value],
) -> PyResult<Value> {
    let args: Vec<PyObject> = args
        .iter()
        .map(|arg| json_value_to_py(py, arg).unwrap())
        .collect();
    let out = module
        .getattr(name)?
        .call1(pyo3::types::PyTuple::new_bound(py, args))?;
    py_to_json_value(&out)
}

fn with_module(test: impl FnOnce(Python<'_>, &Bound<'_, PyModule>)) {
    pyo3::prepare_freethreaded_python();
    Python::with_gil(|py| {
        let module = PyModule::new_bound(py, "sase_core_rs").unwrap();
        register_machine_restart(&module).unwrap();
        test(py, &module);
    });
}

fn waiting_agent() -> Value {
    json!({
        "key": "/artifacts/a",
        "work": "agent",
        "remote": false,
        "liveness": "dead",
        "finished": false,
        "boot_id": "boot-old",
        "stop_requested": false,
        "bead_canceled": false,
        "pause": "not_paused",
        "started": false,
        "start_saved": true,
    })
}

#[test]
fn an_agent_goes_from_facts_to_back_through_the_bindings() {
    with_module(|py, module| {
        let version =
            call(py, module, "machine_restart_wire_schema_version", &[]);
        assert_eq!(version.unwrap(), json!(1));

        let boot = json!({
            "restart_id": "r1",
            "host": "athena",
            "boot_id": "boot-new",
            "booted_at": 1000.0,
            "at": 1020,
        });
        let boot = call(py, module, "machine_restart_boot", &[boot]).unwrap();
        assert_eq!(boot["outcome"], "created");
        assert_eq!(boot["superseded"], Value::Null);
        let record = boot["record"].clone();

        let request = json!({
            "current_boot_id": "boot-new",
            "ended_boot_ids": ["boot-old"],
            "repeated": record["repeated"],
            "agents": [waiting_agent()],
        });
        let verdicts =
            call(py, module, "machine_restart_after", &[request]).unwrap();
        assert_eq!(
            verdicts,
            json!([{
                "key": "/artifacts/a",
                "verdict": "start",
                "how": "start",
                "reason": "not_started",
                "missing_fact": null,
                "text": "had not started work",
            }])
        );

        let events = json!([
            {"event": "agent_decided", "verdict": verdicts[0], "name": "a"},
            {"event": "agent_starting", "key": "/artifacts/a", "launch_id": "l"},
        ]);
        let args = [record, events, json!(1030.5)];
        let record =
            call(py, module, "machine_restart_advance", &args).unwrap();
        let outstanding = |record: &Value| {
            let record = std::slice::from_ref(record);
            call(py, module, "machine_restart_outstanding", record).unwrap()
        };
        assert_eq!(outstanding(&record), json!(["/artifacts/a"]));

        let events = json!([
            {"event": "agent_back", "key": "/artifacts/a", "launch_id": "l"},
        ]);
        let args = [record, events, json!(1030.5)];
        let record =
            call(py, module, "machine_restart_advance", &args).unwrap();
        assert_eq!(outstanding(&record), json!([]));
        assert_eq!(record["agents"]["/artifacts/a"]["state"], "back");
        assert_eq!(record["agents"]["/artifacts/a"]["name"], "a");
        assert_eq!(record["revision"], 4);
        let active = call(
            py,
            module,
            "machine_restart_is_active",
            std::slice::from_ref(&record),
        );
        assert_eq!(active.unwrap(), json!(true));

        let args = [record, json!([{"event": "settled"}]), json!(1040.0)];
        let record =
            call(py, module, "machine_restart_advance", &args).unwrap();
        let active = call(
            py,
            module,
            "machine_restart_is_active",
            std::slice::from_ref(&record),
        );
        assert_eq!(active.unwrap(), json!(false));

        let begin = json!({
            "restart_id": "r2",
            "boot_id": "boot-new",
            "at": 1050.0,
            "previous": record,
        });
        let planned =
            call(py, module, "machine_restart_begin", &[begin]).unwrap();
        assert_eq!(planned["state"], "preparing");
        assert_eq!(planned["last_recovery_at"], 1030.5);
    });
}

#[test]
fn the_preview_binding_judges_agents() {
    with_module(|py, module| {
        let mut agent = waiting_agent();
        agent["liveness"] = json!("alive");
        let request = json!({"agents": [agent, {"key": "b"}]});
        let verdicts =
            call(py, module, "machine_restart_before", &[request]).unwrap();
        assert_eq!(verdicts[0]["verdict"], "keep_place");
        assert_eq!(verdicts[1]["verdict"], "needs_user");
        assert_eq!(verdicts[1]["missing_fact"], "remote");
    });
}

#[test]
fn an_agent_left_to_the_user_is_held_again() {
    with_module(|py, module| {
        let mut agent = waiting_agent();
        agent["left_to_user"] = json!(true);
        let request = json!({
            "current_boot_id": "boot-new",
            "ended_boot_ids": ["boot-old"],
            "repeated": false,
            "agents": [agent],
        });
        let verdicts =
            call(py, module, "machine_restart_after", &[request]).unwrap();
        assert_eq!(verdicts[0]["verdict"], "hold");
        assert_eq!(verdicts[0]["how"], "start");
        assert_eq!(verdicts[0]["reason"], "left_to_user");
    });
}

#[test]
fn an_agent_stays_down_while_recovery_is_off() {
    with_module(|py, module| {
        let request = json!({
            "current_boot_id": "boot-new",
            "ended_boot_ids": ["boot-old"],
            "repeated": false,
            "recovery_off": true,
            "agents": [waiting_agent()],
        });
        let verdicts =
            call(py, module, "machine_restart_after", &[request]).unwrap();
        assert_eq!(verdicts[0]["verdict"], "stay_stopped");
        assert_eq!(verdicts[0]["how"], Value::Null);
        assert_eq!(verdicts[0]["reason"], "recovery_off");
    });
}

#[test]
fn bad_requests_raise_value_error() {
    with_module(|py, module| {
        let refused = |name: &str, args: &[Value], text: &str| {
            let error = call(py, module, name, args).unwrap_err();
            assert!(error.is_instance_of::<PyValueError>(py), "{error}");
            assert!(error.to_string().contains(text), "{error}");
        };
        refused(
            "machine_restart_after",
            &[json!({"current_boot_id": "b", "ended_boot_ids": []})],
            "missing field `repeated`",
        );
        refused(
            "machine_restart_before",
            &[json!({"agents": [{"key": "a", "wrong": true}]})],
            "unknown field `wrong`",
        );
        let begin = json!({"restart_id": "r", "boot_id": "b", "at": 1.0});
        let record =
            call(py, module, "machine_restart_begin", &[begin]).unwrap();
        refused(
            "machine_restart_begin",
            &[json!({
                "restart_id": "r2",
                "boot_id": "b",
                "at": 1.0,
                "previous": record,
            })],
            "restart r is already active (preparing)",
        );
        refused(
            "machine_restart_advance",
            &[record, json!([{"event": "settled"}]), json!(2.0)],
            "illegal restart change: preparing + settled",
        );
    });
}

#[test]
fn the_claims_of_a_dead_turn_get_an_owner_through_the_binding() {
    with_module(|py, module| {
        let request = json!({
            "current_boot_id": "boot-new",
            "unhandled_boot_ids": ["boot-old"],
            "turns": [
                {"boot_id": "boot-old"},
                {"boot_id": "boot-older"},
                {
                    "boot_id": "boot-older",
                    "same_process": true,
                    "agent": {
                        "state": "held",
                        "how": "start",
                        "reason": "repeated_restart",
                        "updated_at": 1.5,
                    },
                },
            ],
        });
        let owners = call(py, module, "machine_restart_claims", &[request]);
        assert_eq!(owners.unwrap(), json!(["restart", "nobody", "user"]));

        let unknown = json!({"current_boot_id": "boot-new", "surprise": 1});
        let error = call(py, module, "machine_restart_claims", &[unknown]);
        assert!(error.unwrap_err().to_string().contains("surprise"));
    });
}

#[test]
fn a_hold_is_bound_to_the_pausing_turn_through_the_binding() {
    with_module(|py, module| {
        let boot = call(
            py,
            module,
            "machine_restart_boot",
            &[json!({
                "restart_id":"r", "boot_id":"new", "booted_at":10, "at":20,
            })],
        )
        .unwrap();
        let record = call(
            py,
            module,
            "machine_restart_advance",
            &[
                boot["record"].clone(),
                json!([{"event":"agent_pausing","key":"/artifacts/a"}]),
                json!(21),
            ],
        )
        .unwrap();
        let turn = json!({
            "turn_dir":"/artifacts/a","artifacts_dir":"/runs/20261226121512",
            "project_file":"/project","pid":42,"process_identity":"boot-old:22",
            "claim":"#7 | 42 | run | demo | 20261226121512", "turn_phase":"provider_running"
        });
        let mut agent = waiting_agent();
        agent["started"] = json!(true);
        agent["own_workspace"] = json!(true);
        agent["pause"] = json!("restart");
        let request = json!({
            "agent":agent, "turn":turn, "pinned_claim":"#7 | 42 | run | demo | 20261226121512 | PINNED",
            "hijack":{"schema_version":1,"hijack_id":"h","revision":3,"state":"held","origin":"reboot",
                "restart_id":"r","project_file":"/project","artifacts_dir":"/artifacts/a",
                "expected_claim_owner_pid":42,"workspace_num":7,"interrupted_turn":turn,
                "save_result":{"state":"verified"}}
        });
        let check = |row, facts| {
            call(py, module, "machine_restart_hold", &[row, facts]).unwrap()
        };
        let decision = check(record.clone(), request.clone());
        assert_eq!(decision["eligible"], false);
        let record = call(py,module,"machine_restart_advance",&[
            record,json!([{"event":"agent_decided","verdict":decision["verdict"]}]),json!(22),
        ]).unwrap();
        assert_eq!(check(record.clone(), request.clone())["eligible"], true);
        let advance = |record, events| {
            call(
                py,
                module,
                "machine_restart_advance",
                &[record, events, json!(23)],
            )
            .unwrap()
        };
        let resumed = advance(
            record,
            json!([{"event":"agent_resumed","key":"/artifacts/a","observation":request}]),
        );
        let verdict =
            check(resumed.clone(), request.clone())["verdict"].clone();
        let starting = advance(
            resumed,
            json!([
                {"event":"agent_decided","verdict":verdict},
                {"event":"agent_starting","key":"/artifacts/a","hold":verdict["hold"],"launch_id":"l"}
            ]),
        );
        let mut retry = request;
        retry["hijack"]["revision"] = json!(6);
        retry["hijack"]["failed_launch_identity"] = json!("l");
        let pending = advance(
            starting,
            json!([
                {"event":"agent_not_started","key":"/artifacts/a","launch_id":"l","note":"not sent","hijack":retry["hijack"]}
            ]),
        );
        assert_eq!(check(pending, retry)["resume_requested"], true);
    });
}

#[test]
fn the_registered_next_step_accepts_preview_verdicts_and_the_saved_record() {
    with_module(|py, module| {
        let record = call(
            py,
            module,
            "machine_restart_begin",
            &[json!({
                "restart_id":"r", "boot_id":"boot-old", "at":1.0
            })],
        )
        .unwrap();
        let mut agent = waiting_agent();
        agent["liveness"] = json!("alive");
        agent["started"] = json!(true);
        agent["turn_phase"] = json!("running");
        agent["own_workspace"] = json!(true);
        let before = call(
            py,
            module,
            "machine_restart_before",
            &[json!({"agents":[agent]})],
        )
        .unwrap();
        let request = json!({
            "agents":[{"turn":{"turn_dir":"/artifacts/a", "artifacts_dir":"/artifacts/a",
            "project_file":"/project", "pid":42, "process_identity":"boot-old:22"},
            "verdict":before[0]}], "interactive":false,"canceled":false,"rescanned":false,
        });
        let next = call(py, module, "machine_restart_next", &[record, request])
            .unwrap();
        assert_eq!(next, json!({"action":"pause","keys":["/artifacts/a"]}));
    });
}
