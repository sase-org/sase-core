use super::*;
use serde_json::json;
use RestartEventWire as Event;
use RestartNextWire::*;

fn candidate(facts: RestartAgentFactsWire) -> RestartCandidateWire {
    let verdict = machine_restart_before(&RestartBeforeRequestWire {
        schema_version: 1,
        agents: vec![facts],
    })
    .unwrap()
    .remove(0);
    serde_json::from_value(json!({
        "turn": { "turn_dir": verdict.key, "artifacts_dir": "/launch",
            "project_file": "/project", "process_identity": "boot-old:55", "pid": 42 },
        "verdict": verdict,
    })).unwrap()
}

pub(super) fn planned() -> RestartRecordWire {
    machine_restart_begin(&RestartBeginRequestWire {
        schema_version: 1,
        restart_id: "r1".into(),
        host: "athena".into(),
        boot_id: OLD_BOOT.into(),
        previous: None,
        at: NOW,
    })
    .unwrap()
}

pub(super) fn request() -> RestartNextRequestWire {
    serde_json::from_value(json!({
        "agents": [], "interactive": true, "canceled": false, "rescanned": false,
    })).unwrap()
}

#[test]
fn workers_have_one_budget_and_each_finisher_gets_its_full_interval() {
    let r = planned();
    let mut q = request();
    let next =
        |q: &RestartNextRequestWire| machine_restart_next(&r, q).unwrap();
    q.worker_wait_seconds = 300.0;
    q.worker_elapsed_seconds = 299.5;
    q.agents.push(candidate(working("a")));
    assert_eq!(next(&q), Wait { seconds: 0.5 });
    q.worker_elapsed_seconds = 300.0;
    assert_eq!(
        next(&q),
        Pause {
            keys: vec!["a".into()]
        }
    );
    q.agents.push(candidate(finishing("b")));
    assert_eq!(next(&q), Wait { seconds: 180.0 });
    q.agents[1].finishing_seconds = 179.5;
    q.agents.push(candidate(finishing("c")));
    assert_eq!(next(&q), Wait { seconds: 0.5 });
    q.confirmed = q.agents.clone(); // The preview cannot waive the deadline.
    q.agents[1].finishing_seconds = 180.0;
    let expired = AskFinishers {
        keys: vec!["b".into()],
    };
    assert_eq!(next(&q), expired);
    q.interactive = false;
    assert_eq!(next(&q), Cancel);
    q.interactive = true;
    q.confirmed = q.agents.clone();
    assert_eq!(next(&q), Wait { seconds: 180.0 });
    q.agents[1].turn.process_identity.push('1');
    assert_eq!(next(&q), expired);
    q.agents[1].finishing_seconds = 0.0;
    assert_eq!(next(&q), Wait { seconds: 180.0 });
    q.canceled = true;
    assert_eq!(next(&q), Cancel);
    q.canceled = false;
    q.worker_elapsed_seconds = f64::NAN;
    assert!(machine_restart_next(&r, &q).is_err());
}

#[test]
fn only_live_workers_are_paused_and_new_risks_need_an_answer() {
    let mut q = request();
    q.agents = vec![
        waiting("w"),
        command("m"),
        question("g"),
        stopped(working("s")),
        homeless("h"),
    ]
    .into_iter()
    .map(candidate)
    .collect();
    let r = planned();
    let risks = AskRisks {
        keys: vec!["h".into()],
    };
    assert_eq!(machine_restart_next(&r, &q).unwrap(), risks);
    q.confirmed = q.agents.clone();
    assert_eq!(
        machine_restart_next(&r, &q).unwrap(),
        Pause { keys: vec![] }
    );
    let r = machine_restart_advance(&r, &[Event::PausingBegan], NOW).unwrap();
    let next =
        |q: &RestartNextRequestWire| machine_restart_next(&r, q).unwrap();
    assert_eq!(next(&q), Rescan);
    q.rescanned = true;
    assert_eq!(next(&q), ReadyToOrder);
    q.agents[4].turn.claim = Some("different".into());
    assert_eq!(next(&q), risks);
    q.interactive = false;
    assert_eq!(next(&q), Cancel);
    q.agents[4] = candidate(working("new"));
    assert_eq!(
        next(&q),
        Pause {
            keys: vec!["new".into()]
        }
    );
    q.churn_limit_reached = true;
    assert_eq!(next(&q), Cancel);
    q.interactive = true;
    assert_eq!(next(&q), AskRetry);
    q.agents.clear();
    assert_eq!(next(&q), ReadyToOrder);
    q.canceled = true;
    assert_eq!(next(&q), Cancel);
}
