//! Benchmark for `sase_core::bead::standing_log` on a task with many runs.
//!
//! It writes a store in a temporary directory: one standing task that depended
//! on each of its runs for a while, and runs with an agent each. Then it times
//! the log as a warm caller sees it. The goal is 300 ms for 5,000 runs.
//!
//! ```bash
//! cargo run --release --example bench_standing_log
//! cargo run --release --example bench_standing_log -- 20000
//! ```

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use sase_core::bead::events::{
    import_issues_to_event_streams, BeadEventOperationWire as Op,
    BeadEventPayloadWire as Payload, BeadEventRecordWire,
};
use sase_core::bead::jsonl::write_event_store;
use sase_core::bead::mutation::init_store;
use sase_core::bead::standing_log::{
    standing_log, StandingLogModeWire as Mode, StandingLogRequestWire,
    StandingLogSourceWire,
};
use sase_core::bead::wire::{DependencyWire, IssueWire};
use serde_json::json;
use std::time::Instant;

const ROUNDS: usize = 20;
const TASK: &str = "acme-1";

fn text(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn bead(value: serde_json::Value) -> IssueWire {
    serde_json::from_value(value).expect("a valid bead")
}

fn run(
    id: &str,
    n: usize,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
) -> IssueWire {
    let (verdict, outcome, summary) = match n % 7 {
        0 => ("missed", "partial", "888 → 892 lines"),
        _ => ("fixed", "done", "no longer found, was 888 lines"),
    };
    bead(json!({
        "id": id, "title": format!("Split src/package/module_{n}.py"),
        "status": "closed", "issue_type": "task", "size": "small",
        "task_type": "run", "resolution": "done", "closed_at": text(to),
        "task_type_fields": {
            "item": format!("src/package/module_{}.py", n % 900),
            "evidence": "888 lines", "verdict": verdict
        },
        "external_ref": format!("job-run:often/files/{n}"),
        "works_on": {"bead_id": TASK, "close": "never"},
        "owner": "owner@example.com", "created_by": "owner@example.com",
        "created_at": text(from), "updated_at": text(to),
        "return": {
            "outcome": outcome, "summary": summary,
            "verify": "Check again with sase axe job run 'files' -L often -n.",
            "evidence": ["383e8c0aa11bb22cc33dd44ee55ff66778899aab"],
            "recorded_by": "often/files", "recorded_at": text(to)
        },
        "contributions": [{
            "schema_version": 1, "agent": format!("me.athena.split-{n}"),
            "outcome": "done", "model": "claude/opus", "tries": 1,
            "summary": "Split the module by area and kept its public names",
            "started_at": text(from), "finished_at": text(to),
            "refs": ["383e8c0aa11bb22cc33dd44ee55ff66778899aab"]
        }]
    }))
}

fn main() {
    let count: usize = std::env::args()
        .nth(1)
        .map_or(5_000, |arg| arg.parse().expect("a number of runs"));
    let temp = tempfile::tempdir().expect("a temporary directory");
    // The read model lives in the git directory.
    std::fs::create_dir_all(temp.path().join(".git")).unwrap();
    init_store(temp.path(), "beads", "acme", "owner@example.com").unwrap();
    let dir = temp.path().join("beads");

    let now: DateTime<Utc> = "2027-01-01T12:00:00Z".parse().unwrap();
    let oldest = now - TimeDelta::hours(2 * count as i64);
    let mut issues = vec![bead(json!({
        "id": TASK, "title": "Files fit", "status": "open",
        "issue_type": "task", "size": "small", "task_type": "standing",
        "external_ref": "standing:files", "owner": "owner@example.com",
        "created_by": "owner@example.com",
        "created_at": text(oldest), "updated_at": text(oldest),
    }))];
    let mut holds = Vec::new();
    for n in 0..count {
        let id = format!("acme-r{n}");
        let from = oldest + TimeDelta::hours(2 * n as i64);
        let to = from + TimeDelta::minutes(50);
        issues.push(run(&id, n, from, to));
        let dependency = DependencyWire {
            issue_id: TASK.into(),
            depends_on_id: id,
            created_at: text(from),
            created_by: "owner@example.com".into(),
        };
        let held = Payload::DependencyAdded {
            dependency: dependency.clone(),
        };
        let freed = Payload::DependencyRemoved { dependency };
        holds.push((Op::DependencyAdded, from + TimeDelta::minutes(1), held));
        holds.push((Op::DependencyRemoved, to, freed));
    }
    let mut streams = import_issues_to_event_streams(&issues).unwrap();
    let stream = streams.iter_mut().find(|s| s.stream_id == TASK).unwrap();
    for (n, (operation, at, payload)) in holds.into_iter().enumerate() {
        stream.events.push(BeadEventRecordWire {
            schema_version: 1,
            event_id: format!("{TASK}:{:06}:hold", n + 2),
            timestamp: text(at),
            actor: "owner@example.com".into(),
            origin: None,
            operation,
            issue_id: TASK.into(),
            payload,
        });
    }
    write_event_store(&dir, &streams).unwrap();

    let mut request = StandingLogRequestWire {
        now: text(now),
        timezone: "America/New_York".into(),
        sources: vec![StandingLogSourceWire {
            beads_dir: dir.to_str().unwrap().into(),
            task_id: TASK.into(),
            project_key: "gh_acme__acme".into(),
            project_name: "acme".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let first = Instant::now();
    let log = standing_log(&request).unwrap();
    println!(
        "{count} runs; first call, which builds the read model: {:?}",
        first.elapsed()
    );
    assert_eq!(log.tasks[0].totals.runs, count);
    for (name, mode, before) in [
        ("task", Mode::Task, None),
        (
            "last page",
            Mode::Task,
            Some(format!("acme-r{}", count.min(40))),
        ),
        ("summary", Mode::Summary, None),
        ("page", Mode::Page, None),
    ] {
        request.mode = mode;
        request.before = before;
        let mut times: Vec<_> = (0..ROUNDS)
            .map(|_| {
                let start = Instant::now();
                standing_log(&request).unwrap();
                start.elapsed()
            })
            .collect();
        times.sort();
        println!(
            "{name:<10} median {:>8.1?}  worst {:>8.1?}",
            times[ROUNDS / 2],
            times[ROUNDS - 1]
        );
    }
}
