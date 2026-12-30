//! A stored row must describe the files its signatures name, whatever its
//! runner writes while a slower reader scans, waits, or holds an old record.

use super::super::maintenance::{
    repair_abandoned_agent_artifact_index_rows, upsert_record,
};
use super::super::observation::{
    observe_artifact_dir, still_missing_dirs, with_after_observe_hook,
};
use super::super::record_summary::MarkerSignatures;
use super::super::storage::{open_index, with_index_busy_timeout};
use super::super::*;
use super::support::{
    alias_query, artifact, full_history_revalidate_query, rebuild_index,
    write_json,
};
use super::terminalization::{dead_process_witnesses, terminalize_with};
use crate::agent_scan::wire::{
    decode_agent_artifact_record_json, AgentArtifactRecordWire,
    AgentArtifactScanOptionsWire, AgentArtifactScanWire,
};
use rusqlite::Connection;
use serde_json::json;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tempfile::{tempdir, TempDir};

const SESSION: &str = "dev-3w.1.2";

struct Fixture {
    _tmp: TempDir,
    projects: PathBuf,
    run: PathBuf,
    index: PathBuf,
}

/// One indexed run that is still booting under its provisional name.
fn booting_run() -> Fixture {
    let tmp = tempdir().unwrap();
    let projects = tmp.path().join("projects");
    let run = artifact(&projects, "20261229133504");
    write_json(&run.join("agent_meta.json"), json!({"name": "run"}));
    let index = rebuild_index(tmp.path(), &projects);
    Fixture {
        _tmp: tmp,
        projects,
        run,
        index,
    }
}

/// The marker writes of a runner that joins its session and parks.
fn park(run: &Path) {
    write_json(
        &run.join("agent_meta.json"),
        json!({"name": format!("{SESSION}--1"), "agent_session": SESSION}),
    );
    write_json(
        &run.join("waiting.json"),
        json!({"slot_requested_at": "2026-12-29T13:35:10-05:00"}),
    );
}

fn upsert(index: &Path, projects: &Path, run: &Path) {
    let update = upsert_agent_artifact_index_row(
        index,
        projects,
        run,
        AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    assert_eq!(update.rows_indexed, 1);
}

/// A hook that parks the run once and stores the runner's own row.
fn park_and_upsert_once(fixture: &Fixture) -> impl FnMut(&Path) + 'static {
    let (index, projects, run) = (
        fixture.index.clone(),
        fixture.projects.clone(),
        fixture.run.clone(),
    );
    let mut parked = false;
    move |_| {
        if !std::mem::replace(&mut parked, true) {
            park(&run);
            upsert(&index, &projects, &run);
        }
    }
}

fn session_query() -> AgentArtifactIndexQueryWire {
    AgentArtifactIndexQueryWire {
        candidate_filter: Some(AgentArtifactCandidateFilterWire::Equals {
            field: AgentArtifactCandidateFieldWire::AgentSession,
            value: SESSION.to_string(),
        }),
        ..full_history_revalidate_query()
    }
}

fn query(
    fixture: &Fixture,
    query: AgentArtifactIndexQueryWire,
    options: AgentArtifactScanOptionsWire,
) -> Result<AgentArtifactScanWire, String> {
    query_agent_artifact_index(
        &fixture.index,
        &fixture.projects,
        query,
        options,
    )
}

fn stored_record(index: &Path, run: &Path) -> AgentArtifactRecordWire {
    let json: String = open_index(index)
        .unwrap()
        .query_row(
            "SELECT record_json FROM agent_artifacts WHERE artifact_dir = ?1",
            [run.to_string_lossy()],
            |row| row.get(0),
        )
        .unwrap();
    decode_agent_artifact_record_json(&json).unwrap()
}

fn stored_signatures(index: &Path, run: &Path) -> [Option<String>; 3] {
    open_index(index)
        .unwrap()
        .query_row(
            "SELECT agent_meta_sig, waiting_sig, done_sig \
             FROM agent_artifacts WHERE artifact_dir = ?1",
            [run.to_string_lossy()],
            |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?]),
        )
        .unwrap()
}

fn disk_signatures(run: &Path) -> [Option<String>; 3] {
    let current = MarkerSignatures::from_artifact_dir(&run.to_string_lossy());
    [current.agent_meta, current.waiting, current.done]
}

/// The stored row, before any repair, is the parked run, and every later
/// scoped query finds it.
fn assert_parked_row(fixture: &Fixture) {
    let stored = stored_record(&fixture.index, &fixture.run);
    let meta = stored.agent_meta.unwrap();
    assert_eq!(meta.agent_session.as_deref(), Some(SESSION));
    assert!(stored.waiting.is_some());
    assert_eq!(
        stored_signatures(&fixture.index, &fixture.run),
        disk_signatures(&fixture.run)
    );
    for _ in 0..3 {
        let options = AgentArtifactScanOptionsWire {
            only_workflow_dirs: vec!["ace-run".to_string()],
            ..AgentArtifactScanOptionsWire::default()
        };
        let found = query(fixture, session_query(), options).unwrap();
        assert_eq!(found.records.len(), 1);
        assert!(found.records[0].waiting.is_some());
    }
}

#[test]
fn slow_upsert_does_not_replace_the_parked_run() {
    let fixture = booting_run();
    with_after_observe_hook(park_and_upsert_once(&fixture), || {
        upsert(&fixture.index, &fixture.projects, &fixture.run)
    });
    assert_parked_row(&fixture);
}

#[test]
fn slow_reconcile_does_not_replace_the_parked_run() {
    let fixture = booting_run();
    // Something for the pass to repair, so it scans the directory.
    write_json(
        &fixture.run.join("agent_meta.json"),
        json!({"name": "run-2"}),
    );
    with_after_observe_hook(park_and_upsert_once(&fixture), || {
        query(
            &fixture,
            full_history_revalidate_query(),
            AgentArtifactScanOptionsWire::default(),
        )
        .unwrap()
    });
    assert_parked_row(&fixture);
}

#[test]
fn slow_rebuild_keeps_the_parked_run_and_a_run_it_never_walked() {
    let fixture = booting_run();
    let late = artifact(&fixture.projects, "20261229133900");
    let mut park_run = park_and_upsert_once(&fixture);
    let (index, projects, late_run) = (
        fixture.index.clone(),
        fixture.projects.clone(),
        late.clone(),
    );
    with_after_observe_hook(
        move |path| {
            // The rebuild reports its finished walk with the projects root.
            if path == projects {
                park_run(path);
                write_json(
                    &late_run.join("agent_meta.json"),
                    json!({"name": "late"}),
                );
                upsert(&index, &projects, &late_run);
            }
        },
        || {
            rebuild_agent_artifact_index(
                &fixture.index,
                &fixture.projects,
                AgentArtifactScanOptionsWire::default(),
            )
            .unwrap()
        },
    );
    assert_parked_row(&fixture);
    let late_meta = stored_record(&fixture.index, &late).agent_meta.unwrap();
    assert_eq!(late_meta.name.as_deref(), Some("late"));
}

#[test]
fn a_change_during_the_retry_leaves_a_row_the_next_query_repairs() {
    let fixture = booting_run();
    let run = fixture.run.clone();
    let mut calls = 0;
    with_after_observe_hook(
        move |_| {
            calls += 1;
            match calls {
                1 => write_json(
                    &run.join("agent_meta.json"),
                    json!({"name": "second", "agent_session": SESSION}),
                ),
                2 => park(&run),
                _ => {}
            }
        },
        || upsert(&fixture.index, &fixture.projects, &fixture.run),
    );
    // The retried record is stored with the signatures from before its scan.
    let stored = stored_record(&fixture.index, &fixture.run);
    assert_eq!(stored.agent_meta.unwrap().name.as_deref(), Some("second"));
    assert!(stored.waiting.is_none());
    assert_ne!(
        stored_signatures(&fixture.index, &fixture.run),
        disk_signatures(&fixture.run)
    );
    query(
        &fixture,
        session_query(),
        AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    assert_parked_row(&fixture);
}

#[test]
fn a_vanished_directory_is_not_written() {
    let fixture = booting_run();
    let gone = artifact(&fixture.projects, "20261229140000");
    write_json(&gone.join("agent_meta.json"), json!({"name": "gone"}));
    let doomed = gone.clone();
    let update = with_after_observe_hook(
        move |_| {
            let _ = fs::remove_dir_all(&doomed);
        },
        || {
            upsert_agent_artifact_index_row(
                &fixture.index,
                &fixture.projects,
                &gone,
                AgentArtifactScanOptionsWire::default(),
            )
            .unwrap()
        },
    );
    assert_eq!((update.rows_indexed, update.rows_skipped), (0, 1));
}

#[test]
fn a_directory_that_is_back_is_not_deleted_as_missing() {
    let fixture = booting_run();
    let options = AgentArtifactScanOptionsWire::default();
    let gone = artifact(&fixture.projects, "20261229140000");
    let row = |path: &Path| {
        (
            fixture.projects.clone(),
            path.to_string_lossy().into_owned(),
        )
    };
    assert_eq!(
        still_missing_dirs([row(&fixture.run), row(&gone)], &options),
        vec![gone.to_string_lossy().into_owned()]
    );
}

/// The options of a caller that only wants live names, like
/// `bead/work_liveness.py`.
fn narrow_options() -> AgentArtifactScanOptionsWire {
    AgentArtifactScanOptionsWire {
        include_waiting: false,
        include_done_markers: false,
        include_workflow_state: false,
        include_prompt_step_markers: false,
        ..AgentArtifactScanOptionsWire::default()
    }
}

#[test]
fn a_narrow_refresh_stores_the_markers_its_caller_omits() {
    let fixture = booting_run();
    park(&fixture.run);
    let result = query(
        &fixture,
        AgentArtifactIndexQueryWire {
            include_active: true,
            include_recent_completed: false,
            include_full_history: false,
            candidate_filter: None,
            ..full_history_revalidate_query()
        },
        narrow_options(),
    )
    .unwrap();
    assert_eq!(result.records.len(), 1);
    assert!(result.records[0].waiting.is_none());
    assert_parked_row(&fixture);
}

#[test]
fn a_narrow_terminalization_pass_does_not_abandon_a_parked_run() {
    let fixture = booting_run();
    park(&fixture.run);
    let update = super::super::maintenance::
        terminalize_stale_active_agent_artifact_index_rows_with(
            &fixture.index,
            &fixture.projects,
            narrow_options(),
            0,
            None,
            &dead_process_witnesses(),
        )
        .unwrap();
    assert_eq!(update.terminalization_synthesized_rows, 0);
    assert_eq!(update.terminalization_skipped_live, 1);
}

#[test]
fn terminalization_skips_a_run_that_changed_after_it_was_judged_dead() {
    let fixture = booting_run();
    write_json(
        &fixture.run.join("agent_meta.json"),
        json!({"name": "run", "pid": 4242, "process_identity": "boot-a:1"}),
    );
    upsert(&fixture.index, &fixture.projects, &fixture.run);
    let run = fixture.run.clone();
    let mut witnesses = dead_process_witnesses();
    witnesses.on_after_observe = Some(Box::new(move || park(&run)));
    let update = terminalize_with(
        &fixture.index,
        &fixture.projects,
        0,
        None,
        &witnesses,
    );
    assert_eq!(update.terminalization_skipped_race, 1);
    assert!(stored_record(&fixture.index, &fixture.run).done.is_none());
}

#[test]
fn abandoned_row_repair_keeps_the_stored_signatures() {
    let fixture = booting_run();
    let options = AgentArtifactScanOptionsWire::default();
    let mut observed =
        observe_artifact_dir(&fixture.projects, &fixture.run, &options)
            .unwrap();
    observed.record.has_done_marker = true;
    observed.record.done = Some(crate::agent_scan::wire::DoneMarkerWire {
        outcome: Some("abandoned".to_string()),
        ..Default::default()
    });
    observed.stamp.observed_at = "2026-01-02 03:04:05".to_string();
    let mut conn = open_index(&fixture.index).unwrap();
    upsert_record(&conn, &observed).unwrap();
    let before = stored_signatures(&fixture.index, &fixture.run);
    park(&fixture.run);

    let repaired =
        repair_abandoned_agent_artifact_index_rows(&mut conn).unwrap();
    assert_eq!(repaired, 1);
    assert_eq!(stored_signatures(&fixture.index, &fixture.run), before);
    let indexed_at: String = conn
        .query_row("SELECT indexed_at FROM agent_artifacts", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(indexed_at, "2026-01-02 03:04:05");
}

/// Hold the index write lock from a second connection.
fn hold_write_lock(index: &Path) -> Connection {
    let holder = open_index(index).unwrap();
    holder.execute_batch("BEGIN IMMEDIATE").unwrap();
    holder
}

#[test]
fn an_upsert_waits_for_a_busy_writer() {
    let fixture = booting_run();
    park(&fixture.run);
    let index = fixture.index.clone();
    let (ready, locked) = std::sync::mpsc::channel();
    let holder = std::thread::spawn(move || {
        let conn = hold_write_lock(&index);
        ready.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        // A real change, so a reader that began earlier has a stale snapshot.
        conn.execute_batch(
            "INSERT OR REPLACE INTO meta(key, value) VALUES ('k', 'v'); COMMIT",
        )
        .unwrap();
    });
    locked.recv().unwrap();
    let started = Instant::now();
    upsert(&fixture.index, &fixture.projects, &fixture.run);
    assert!(started.elapsed() >= Duration::from_millis(100));
    holder.join().unwrap();
    assert_parked_row(&fixture);
}

fn with_lock_held<T>(fixture: &Fixture, body: impl FnOnce() -> T) -> T {
    let holder = hold_write_lock(&fixture.index);
    let result = with_index_busy_timeout(Duration::from_millis(20), body);
    holder.execute_batch("ROLLBACK").unwrap();
    result
}

#[test]
fn a_busy_reconcile_still_finds_a_session_only_the_rescan_knows() {
    let fixture = booting_run();
    park(&fixture.run);
    let options = AgentArtifactScanOptionsWire::default();
    let found = with_lock_held(&fixture, || {
        query(&fixture, session_query(), options.clone())
    })
    .unwrap();
    assert_eq!(found.records.len(), 1);
    assert!(found.records[0].waiting.is_some());
    assert_eq!(found.stats.rows_repaired, 0);
    let completeness = found.index_completeness.unwrap();
    assert!(!completeness.source_reconciled);
    assert!(!completeness.complete_history);

    // The row still has its old name, and a name query does not return it.
    let old_name = AgentArtifactIndexQueryWire {
        candidate_filter: Some(AgentArtifactCandidateFilterWire::Equals {
            field: AgentArtifactCandidateFieldWire::AgentName,
            value: "run".to_string(),
        }),
        ..full_history_revalidate_query()
    };
    let stale =
        with_lock_held(&fixture, || query(&fixture, old_name, options.clone()))
            .unwrap();
    assert!(stale.records.is_empty());

    // Nothing from the busy pass was cached or stamped as complete.
    let retried = query(&fixture, session_query(), options).unwrap();
    assert_eq!(retried.stats.rows_repaired, 1);
    assert!(retried.index_completeness.unwrap().source_reconciled);
    assert_parked_row(&fixture);
}

#[test]
fn a_busy_selection_returns_what_it_read() {
    let fixture = booting_run();
    park(&fixture.run);
    let active = AgentArtifactIndexQueryWire {
        include_active: true,
        include_recent_completed: false,
        include_full_history: false,
        ..full_history_revalidate_query()
    };
    let found = with_lock_held(&fixture, || {
        query(&fixture, active, AgentArtifactScanOptionsWire::default())
    })
    .unwrap();
    assert_eq!(found.records.len(), 1);
    assert!(found.records[0].waiting.is_some());
    assert!(stored_record(&fixture.index, &fixture.run)
        .waiting
        .is_none());
}

#[test]
fn a_busy_stale_row_refresh_shows_a_run_that_is_no_longer_hidden() {
    let fixture = booting_run();
    let meta = fixture.run.join("agent_meta.json");
    write_json(&meta, json!({"name": "run", "hidden": true}));
    upsert(&fixture.index, &fixture.projects, &fixture.run);
    park(&fixture.run);
    let visible = AgentArtifactIndexQueryWire {
        include_active: true,
        include_recent_completed: false,
        include_full_history: false,
        include_hidden: false,
        ..full_history_revalidate_query()
    };
    let found = with_lock_held(&fixture, || {
        query(&fixture, visible, AgentArtifactScanOptionsWire::default())
    })
    .unwrap();
    assert_eq!(found.records.len(), 1);
}

#[test]
fn a_busy_required_discovery_is_an_error() {
    let fixture = booting_run();
    let found = artifact(&fixture.projects, "20261229140000");
    write_json(&found.join("agent_meta.json"), json!({"name": "found"}));
    let error = with_lock_held(&fixture, || {
        query(
            &fixture,
            session_query(),
            AgentArtifactScanOptionsWire::default(),
        )
    })
    .unwrap_err();
    assert!(error.contains("locked"), "{error}");
}

#[test]
fn a_busy_alias_history_answers_from_stored_rows() {
    let fixture = booting_run();
    let meta = fixture.run.join("agent_meta.json");
    write_json(&meta, json!({"name": "run", "model_alias": "xlarge"}));
    upsert(&fixture.index, &fixture.projects, &fixture.run);
    write_json(&meta, json!({"name": "renamed", "model_alias": "xlarge"}));
    let history = |fixture: &Fixture| {
        let mut wire = alias_query(&["xlarge"]);
        wire.freshness = AgentArtifactIndexFreshnessWire::Revalidate;
        let history = query_agent_alias_history(&fixture.index, wire).unwrap();
        history.groups[0].runs[0].agent_name.clone()
    };
    let busy = with_lock_held(&fixture, || history(&fixture));
    assert_eq!(busy.as_deref(), Some("run"));
    assert_eq!(history(&fixture).as_deref(), Some("renamed"));
}
