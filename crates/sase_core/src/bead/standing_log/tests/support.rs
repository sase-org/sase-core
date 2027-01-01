//! Stores with standing tasks and runs, written as the events they come from.

use crate::bead::events::{
    import_issues_to_event_streams, BeadEventOriginWire as Origin,
};
use crate::bead::jsonl::write_event_store;
use crate::bead::mutation::{
    init_store, pause_standing_task, resume_standing_task, with_mutation_origin,
};
use crate::bead::standing_log::*;
use crate::bead::wire::IssueWire;
use serde_json::{json, Value};
use std::path::PathBuf;

pub const TASK: &str = "acme-1";
pub const KEY: &str = "gh_acme__docs";
pub const ZONE: &str = "America/New_York";

pub struct Store {
    _temp: tempfile::TempDir,
    pub dir: PathBuf,
}

impl Store {
    /// Write `beads`. With `cached`, reads go through the read model.
    pub fn new(beads: &[Value], cached: bool) -> Self {
        let temp = tempfile::tempdir().unwrap();
        if cached {
            std::fs::create_dir_all(temp.path().join(".git")).unwrap();
        }
        init_store(temp.path(), "beads", "acme", "owner@example.com").unwrap();
        let dir = temp.path().join("beads");
        let issues: Vec<IssueWire> = beads
            .iter()
            .map(|bead| serde_json::from_value(bead.clone()).unwrap())
            .collect();
        let streams = import_issues_to_event_streams(&issues).unwrap();
        write_event_store(&dir, &streams).unwrap();
        Self { _temp: temp, dir }
    }

    pub fn pause(&self, reason: &str, at: &str, origin: Origin) {
        with_mutation_origin(Some(origin), || {
            pause_standing_task(&self.dir, TASK, reason, Some(at.into()))
        })
        .unwrap();
    }

    pub fn resume(&self, at: &str) {
        with_mutation_origin(Some(Origin::Human), || {
            resume_standing_task(&self.dir, TASK, Some(at.into()))
        })
        .unwrap();
    }

    pub fn source(&self) -> StandingLogSourceWire {
        StandingLogSourceWire {
            beads_dir: self.dir.to_str().unwrap().into(),
            task_id: TASK.into(),
            project_key: KEY.into(),
            project_name: "docs".into(),
            per_day: Some(12),
            ..Default::default()
        }
    }

    pub fn request(&self, now: &str) -> StandingLogRequestWire {
        request(now, vec![self.source()])
    }
}

/// Run `test` on a store that replays its events and on one with a read model.
pub fn on_both_backings(beads: &[Value], test: impl Fn(&Store)) {
    for cached in [false, true] {
        test(&Store::new(beads, cached));
    }
}

pub fn request(
    now: &str,
    sources: Vec<StandingLogSourceWire>,
) -> StandingLogRequestWire {
    StandingLogRequestWire {
        now: now.into(),
        timezone: ZONE.into(),
        sources,
        ..Default::default()
    }
}

pub fn check(
    answer: StandingLogAnswerWire,
    items: &[&str],
) -> Option<StandingLogCheckWire> {
    Some(StandingLogCheckWire {
        at: "2027-01-01T19:26:00Z".into(),
        machine: "athena".into(),
        answer,
        items: items.iter().map(|item| item.to_string()).collect(),
        reason: None,
    })
}

pub fn task() -> Value {
    named_task(TASK)
}

pub fn named_task(id: &str) -> Value {
    json!({
        "id": id, "title": "Files fit", "status": "open",
        "issue_type": "task", "size": "small", "task_type": "standing",
        "external_ref": format!("standing:{id}"), "owner": "owner@example.com",
        "created_by": "owner@example.com",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
    })
}

/// A run that is open. `items` has one per line.
pub fn run(id: &str, started: &str, items: &str, evidence: &str) -> Value {
    json!({
        "id": id, "title": format!("Fix {id}"), "status": "open",
        "issue_type": "task", "size": "small", "task_type": "run",
        "task_type_fields": {"item": items, "evidence": evidence},
        "external_ref": format!("job-run:often/files/{id}"),
        "works_on": {"bead_id": TASK, "close": "never"},
        "owner": "owner@example.com", "created_by": "owner@example.com",
        "created_at": started, "updated_at": started,
    })
}

/// A bead of a review plugin that works on the task.
pub fn reviewed(id: &str, started: &str) -> Value {
    let mut bead = run(id, started, "", "");
    bead["task_type"] = json!("bob");
    bead["task_type_fields"] = json!({"text": "Repair it"});
    bead["external_ref"] = json!(format!("bob:{id}"));
    bead["status"] = json!("in_progress");
    bead["assignee"] = json!(id);
    bead
}

pub trait Bead: Sized {
    fn settle(self, verdict: &str, at: &str, summary: &str) -> Self;
    fn close(self, resolution: &str, at: &str, reason: &str) -> Self;
    fn judge(self, verdict: &str, items: &str) -> Self;
    fn agent(self, name: &str, outcome: &str, cause: Option<&str>) -> Self;
}

impl Bead for Value {
    fn settle(self, verdict: &str, at: &str, summary: &str) -> Self {
        let (outcome, resolution) = match verdict {
            "fixed" => ("done", "done"),
            "missed" => ("partial", "done"),
            _ => ("declined", "canceled"),
        };
        let mut bead = self.close(resolution, at, "");
        bead["task_type_fields"]["verdict"] = json!(verdict);
        bead["return"] = json!({
            "outcome": outcome, "summary": summary, "verify": "Check again",
            "no_evidence": "No commit", "recorded_by": "job",
            "recorded_at": at,
        });
        bead
    }

    fn close(mut self, resolution: &str, at: &str, reason: &str) -> Self {
        self["status"] = json!("closed");
        self["closed_at"] = json!(at);
        self["updated_at"] = json!(at);
        self["resolution"] = json!(resolution);
        if !reason.is_empty() {
            self["close_reason"] = json!(reason);
        }
        self
    }

    /// Store the host's verdict on a closed reviewed bead.
    fn judge(mut self, verdict: &str, items: &str) -> Self {
        let closed_at = self["closed_at"].clone();
        let fields = &mut self["task_type_fields"];
        fields["run_verdict"] = json!(verdict);
        fields["run_item"] = json!(items);
        fields["run_verdict_closed_at"] = closed_at;
        if verdict == "missed" {
            fields["run_missed_items"] = json!(items);
        }
        self
    }

    fn agent(mut self, name: &str, outcome: &str, cause: Option<&str>) -> Self {
        let started = self["created_at"].clone();
        let mut ended = json!({
            "schema_version": 1, "agent": format!("me.athena.{name}"),
            "outcome": outcome, "model": "opus", "tries": 1,
            "finished_at": self["closed_at"],
        });
        if cause != Some("never_started") {
            ended["started_at"] = started;
        }
        if let Some(kind) = cause {
            ended["cause"] = json!({"kind": kind});
        }
        match self["contributions"].as_array_mut() {
            Some(list) => list.push(ended),
            None => self["contributions"] = json!([ended]),
        }
        self
    }
}

/// The IDs of the runs in one period, newest first.
pub fn run_ids(period: &StandingLogPeriodWire) -> Vec<&str> {
    runs_in(period)
        .iter()
        .map(|run| run.run_id.as_str())
        .collect()
}

pub fn runs_in(period: &StandingLogPeriodWire) -> Vec<&StandingLogRunWire> {
    period
        .entries
        .iter()
        .filter_map(|entry| match entry {
            StandingLogEntryWire::Run(run) => Some(run.as_ref()),
            _ => None,
        })
        .collect()
}

pub fn all_runs(log: &StandingLogWire) -> Vec<&StandingLogRunWire> {
    let listed = log.periods.iter().flat_map(runs_in);
    log.now.iter().chain(&log.unsolved).chain(listed).collect()
}
