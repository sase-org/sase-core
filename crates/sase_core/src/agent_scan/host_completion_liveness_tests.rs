use super::*;
use crate::agent_scan::wire::{
    AgentArtifactRecordShapeWire, AgentMetaWire, DoneMarkerWire,
    WaitingMarkerWire, WorkflowStateWire,
};
use crate::host_liveness::{
    HostProcessObservation, RecordIdentityMatch, RecordIdentityProbe,
};
use serde_json::json;

struct FixedIdentity(RecordIdentityMatch);

impl RecordIdentityProbe for FixedIdentity {
    fn match_identity(
        &self,
        _record: &AgentArtifactRecordWire,
        _pid: i64,
    ) -> RecordIdentityMatch {
        self.0
    }
}

fn live_project_record(timestamp: &str, name: &str) -> AgentArtifactRecordWire {
    serde_json::from_value(json!({
        "project_name": "sase",
        "project_dir": "/tmp/sase",
        "project_file": "/tmp/sase/sase.sase",
        "workflow_dir_name": "ace-run",
        "artifact_dir": format!("/tmp/sase/artifacts/ace-run/{timestamp}"),
        "timestamp": timestamp,
        "agent_meta": {
            "name": name,
            "pid": 4242,
            "process_identity": "boot:4242",
            "workspace_num": 7
        },
        "has_done_marker": false
    }))
    .unwrap()
}

fn verdict(
    records: &[AgentArtifactRecordWire],
    process: HostProcessObservation,
    identity: RecordIdentityMatch,
) -> HostCompletionWire {
    host_completion_verdict_with_probes(
        records,
        &move |_| process,
        &FixedIdentity(identity),
    )
}

#[test]
fn live_project_ace_run_without_running_marker_is_running() {
    let record = live_project_record("20261219082151", "sase-20v");
    assert!(record.running.is_none());
    assert!(record.done.is_none());
    assert!(record.waiting.is_none());
    let result = verdict(
        &[record],
        HostProcessObservation::LiveAgent,
        RecordIdentityMatch::Matches,
    );
    assert_eq!(result.verdict, HostCompletionVerdictWire::Running);
    assert_eq!(result.latest_turn.as_deref(), Some("sase-20v"));
    assert!(!result.waiting);
}

#[test]
fn successor_after_a_gate_uses_latest_live_owner() {
    let mut gated = live_project_record("20261219082151", "sase-20v");
    gated.done = Some(DoneMarkerWire {
        outcome: Some("gated".into()),
        ..Default::default()
    });
    gated.has_done_marker = true;
    let successor = live_project_record("20261219082550", "sase-20v--1");
    let result = verdict(
        &[gated, successor],
        HostProcessObservation::LiveAgent,
        RecordIdentityMatch::Matches,
    );
    assert_eq!(result.verdict, HostCompletionVerdictWire::Running);
    assert_eq!(result.latest_turn.as_deref(), Some("sase-20v--1"));
}

#[test]
fn waiting_and_gate_markers_keep_precedence_over_liveness() {
    let mut waiting = live_project_record("20261219082151", "sase-20v");
    waiting.waiting = Some(WaitingMarkerWire::default());
    let result = verdict(
        &[waiting],
        HostProcessObservation::LiveAgent,
        RecordIdentityMatch::Matches,
    );
    assert_eq!(result.verdict, HostCompletionVerdictWire::Unknown);
    assert!(result.waiting);

    let mut gated = live_project_record("20261219082151", "sase-20v");
    gated.done = Some(DoneMarkerWire {
        outcome: Some("gated".into()),
        ..Default::default()
    });
    gated.has_done_marker = true;
    let result = verdict(
        &[gated],
        HostProcessObservation::LiveAgent,
        RecordIdentityMatch::Matches,
    );
    assert_eq!(result.verdict, HostCompletionVerdictWire::NeedsYou);
}

#[test]
fn incomplete_history_stays_unknown_even_when_the_owner_is_live() {
    let mut record = live_project_record("20261219082151", "sase-20v");
    record.record_shape = AgentArtifactRecordShapeWire::List;
    let result = verdict(
        &[record],
        HostProcessObservation::LiveAgent,
        RecordIdentityMatch::Matches,
    );
    assert_eq!(result.verdict, HostCompletionVerdictWire::Unknown);
}

#[test]
fn existing_running_marker_stays_running_without_liveness() {
    let mut record = live_project_record("20261219082151", "sase-20v");
    record.running = Some(Default::default());
    let result = verdict(
        &[record],
        HostProcessObservation::Missing,
        RecordIdentityMatch::Mismatch,
    );
    assert_eq!(result.verdict, HostCompletionVerdictWire::Running);
}

#[test]
fn rejected_owner_observations_stay_unknown() {
    let record = live_project_record("20261219082151", "sase-20v");
    for (process, identity) in [
        (
            HostProcessObservation::Missing,
            RecordIdentityMatch::Matches,
        ),
        (HostProcessObservation::Zombie, RecordIdentityMatch::Matches),
        (
            HostProcessObservation::WrongCommand,
            RecordIdentityMatch::Matches,
        ),
        (
            HostProcessObservation::LiveAgent,
            RecordIdentityMatch::Mismatch,
        ),
        (
            HostProcessObservation::LiveAgent,
            RecordIdentityMatch::NotApplicable,
        ),
    ] {
        let result = verdict(std::slice::from_ref(&record), process, identity);
        assert_eq!(
            result.verdict,
            HostCompletionVerdictWire::Unknown,
            "{process:?} {identity:?}"
        );
    }

    let mut stopped = record.clone();
    stopped.agent_meta.as_mut().unwrap().stopped_at =
        Some("2026-12-19T13:26:16Z".into());
    let result = verdict(
        &[stopped],
        HostProcessObservation::LiveAgent,
        RecordIdentityMatch::Matches,
    );
    assert_eq!(result.verdict, HostCompletionVerdictWire::Unknown);
}

#[test]
fn workflow_status_or_bare_pid_is_not_running() {
    let mut workflow = live_project_record("20261219082151", "sase-20v");
    workflow.agent_meta.as_mut().unwrap().pid = None;
    workflow.agent_meta.as_mut().unwrap().process_identity = None;
    workflow.workflow_state = Some(WorkflowStateWire {
        workflow_name: "ace-run".into(),
        status: "running".into(),
        pid: Some(4242),
        appears_as_agent: true,
        ..Default::default()
    });
    let result = verdict(
        &[workflow],
        HostProcessObservation::LiveAgent,
        RecordIdentityMatch::Matches,
    );
    assert_eq!(result.verdict, HostCompletionVerdictWire::Unknown);

    let mut bare = live_project_record("20261219082151", "sase-20v");
    bare.agent_meta = Some(AgentMetaWire {
        name: Some("sase-20v".into()),
        pid: Some(4242),
        ..Default::default()
    });
    let result = verdict(
        &[bare],
        HostProcessObservation::LiveAgent,
        RecordIdentityMatch::NotApplicable,
    );
    assert_eq!(result.verdict, HostCompletionVerdictWire::Unknown);
}
