use super::super::candidates::session_name_pushdown_predicate;
use super::super::*;
use super::support::{artifact, query_timestamps, rebuild_index, write_json};
use crate::agent_scan::wire::AgentArtifactScanOptionsWire;
use rusqlite::Connection;
use serde_json::json;
use tempfile::tempdir;

fn launch_bead_filter(value: &str) -> AgentArtifactCandidateFilterWire {
    AgentArtifactCandidateFilterWire::Equals {
        field: AgentArtifactCandidateFieldWire::LaunchBead,
        value: value.to_string(),
    }
}

fn launch_bead_query(value: &str) -> AgentArtifactIndexQueryWire {
    AgentArtifactIndexQueryWire {
        include_active: true,
        include_recent_completed: true,
        recent_completed_limit: None,
        include_hidden: true,
        candidate_filter: Some(launch_bead_filter(value)),
        ..AgentArtifactIndexQueryWire::default()
    }
}

#[test]
fn turns_are_found_by_the_bead_they_were_launched_for() {
    let tmp = tempdir().unwrap();
    let projects = tmp.path().join("projects");
    for (timestamp, meta) in [
        // A swarm member that is not assigned to the bead.
        (
            "20261223100000",
            json!({"name": "r.s-1.cld", "launch_bead_id": "s-1"}),
        ),
        (
            "20261223100100",
            json!({"name": "s-1--mon", "bead_id": "s-1", "launch_bead_id": "s-1"}),
        ),
        (
            "20261223100200",
            json!({"name": "s-1.1", "launch_bead_id": "s-1.1"}),
        ),
        ("20261223100300", json!({"name": "s-1", "bead_id": "s-1"})),
    ] {
        write_json(
            &artifact(&projects, timestamp).join("agent_meta.json"),
            meta,
        );
    }
    let index = rebuild_index(tmp.path(), &projects);
    assert_eq!(
        query_timestamps(&index, &projects, launch_bead_query("s-1")),
        ["20261223100000", "20261223100100"]
            .map(str::to_string)
            .into()
    );
    assert!(
        query_timestamps(&index, &projects, launch_bead_query("s-9"))
            .is_empty()
    );
    let (predicate, params) =
        session_name_pushdown_predicate(Some(&launch_bead_filter("s-1")))
            .unwrap();
    assert_eq!(predicate, "(launch_bead_id COLLATE NOCASE = ?)");
    assert_eq!(params, vec!["s-1".to_string()]);
}

#[test]
fn schema_v41_projects_running_turns_an_older_core_indexed() {
    let tmp = tempdir().unwrap();
    let projects = tmp.path().join("projects");
    let running = artifact(&projects, "20261223110000");
    let plain = artifact(&projects, "20261223110100");
    write_json(
        &running.join("agent_meta.json"),
        json!({
            "name": "running",
            "launch_bead_id": "s-1",
            "launch_bead_close_event": "e-1"
        }),
    );
    write_json(&plain.join("agent_meta.json"), json!({"name": "plain"}));
    let index = rebuild_index(tmp.path(), &projects);

    // Model a v40 index: no column, and a cached record without the fields.
    let conn = Connection::open(&index).unwrap();
    conn.execute_batch(
        "DROP INDEX idx_agent_artifacts_launch_bead_nocase;
         ALTER TABLE agent_artifacts DROP COLUMN launch_bead_id;
         UPDATE agent_artifacts SET record_json = json_remove(
             record_json,
             '$.agent_meta.launch_bead_id',
             '$.agent_meta.launch_bead_close_event');
         UPDATE meta SET value = '40' WHERE key = 'schema_version';",
    )
    .unwrap();
    drop(conn);

    let cached = AgentArtifactIndexQueryWire {
        freshness: AgentArtifactIndexFreshnessWire::Cached,
        ..launch_bead_query("s-1")
    };
    let found = query_agent_artifact_index(
        &index,
        &projects,
        cached,
        AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    assert_eq!(found.records.len(), 1);
    let meta = found.records[0].agent_meta.as_ref().unwrap();
    assert_eq!(meta.launch_bead_id.as_deref(), Some("s-1"));
    assert_eq!(meta.launch_bead_close_event.as_deref(), Some("e-1"));
}
