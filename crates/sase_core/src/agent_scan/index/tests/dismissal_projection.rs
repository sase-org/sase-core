use super::super::dismissal::load_dismissed_identity_set;
use super::super::storage::open_index;
use super::super::*;
use super::support::{artifact, count_sql, rebuild_index, write_json};
use crate::agent_cleanup::AgentCleanupIdentityWire as Identity;
use crate::agent_scan::wire::AgentArtifactScanOptionsWire;
use serde_json::json;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Barrier;
use tempfile::tempdir;
use AgentArtifactIndexDismissalRequestWire as Request;
use AgentArtifactIndexDismissalResultWire as ResultWire;

const ROOT: &str = "20261201090000";
const CHILD: &str = "20261201090100";
const RETRY: &str = "20261201090200";
const OTHER: &str = "20261201090300";

fn id(name: &str, suffix: &str) -> Identity {
    Identity {
        agent_type: "run".into(),
        cl_name: name.into(),
        raw_suffix: Some(suffix.into()),
    }
}

fn done(dir: &Path, meta: serde_json::Value) {
    write_json(&dir.join("agent_meta.json"), meta);
    write_json(&dir.join("done.json"), json!({"outcome":"completed"}));
}

fn rows(index: &Path) -> BTreeSet<Identity> {
    load_dismissed_identity_set(&open_index(index).unwrap()).unwrap()
}

fn state(index: &Path) -> ResultWire {
    update_agent_artifact_index_dismissals(index, Request::State).unwrap()
}

fn sync(
    index: &Path,
    generation: &str,
    direct: &[Identity],
    complete: bool,
) -> ResultWire {
    update_agent_artifact_index_dismissals(
        index,
        Request::Sync {
            expected_generation: generation.into(),
            identities: direct.iter().cloned().collect(),
            complete,
            projection: Some("verified".into()),
            force: false,
        },
    )
    .unwrap()
}

fn initialize(index: &Path, direct: &[Identity]) -> ResultWire {
    let result = sync(index, &state(index).generation, direct, true);
    assert!(result.baseline_ready && !result.conflict);
    result
}

fn delta(added: &[Identity], removed: &[Identity]) -> Request {
    Request::Update {
        added: added.iter().cloned().collect(),
        removed: removed.iter().cloned().collect(),
        expected_generation: None,
    }
}

fn update(
    index: &Path,
    added: &[Identity],
    removed: &[Identity],
) -> ResultWire {
    let result =
        update_agent_artifact_index_dismissals(index, delta(added, removed))
            .unwrap();
    assert!(
        !result.needs_full_sync && !result.conflict && result.baseline_ready
    );
    assert!(result.projection.is_none());
    result
}

/// Compare both exact identity membership and what an ordinary reader
/// sees against an independent, freshly rebuilt two-step projection.
fn compare(index: &Path, projects: &Path, direct: &[Identity]) {
    let reference = index.with_file_name("reference.sqlite");
    rebuild_agent_artifact_index(
        &reference,
        projects,
        AgentArtifactScanOptionsWire::default(),
    )
    .unwrap();
    replace_agent_artifact_index_dismissed_agents(&reference, direct).unwrap();
    reconcile_agent_artifact_index_dismissed_agent_session_members(
        &reference, false,
    )
    .unwrap();
    assert_eq!(rows(index), rows(&reference));
    assert_eq!(
        count_sql(index, "SELECT count(*) FROM dismissed_agents"),
        rows(&reference).len() as i64
    );
    let query = |path: &Path| {
        query_agent_artifact_index(
            path,
            projects,
            AgentArtifactIndexQueryWire {
                include_active: false,
                include_recent_completed: false,
                include_full_history: true,
                include_hidden: false,
                freshness: AgentArtifactIndexFreshnessWire::Cached,
                ..Default::default()
            },
            AgentArtifactScanOptionsWire::default(),
        )
        .unwrap()
    };
    let result = query(index);
    let expected = query(&reference);
    assert_eq!(result.records, expected.records);
    assert_eq!(result.clan_context, expected.clan_context);
}

#[test]
fn updates_match_full_visibility_across_sessions_retries_and_clans() {
    let tmp = tempdir().unwrap();
    let projects = tmp.path().join("projects");
    done(
        &artifact(&projects, ROOT),
        json!({
            "name":"s", "cl_name":"s", "agent_session":"s", "agent_clan":"group",
            "agent_clan_generation":"one", "clan_summary":"summary", "clan_tribe":"chop",
            "retried_as_timestamp": RETRY
        }),
    );
    done(
        &artifact(&projects, CHILD),
        json!({
            "cl_name":"child", "parent_timestamp": ROOT
        }),
    );
    // The retry only has a forward link from its root.
    done(
        &artifact(&projects, RETRY),
        json!({
            "cl_name":"retry", "parent_timestamp":"unknown"
        }),
    );
    done(
        &artifact(&projects, OTHER),
        json!({
            "cl_name":"fallback", "agent_session":"s", "parent_timestamp":"detached"
        }),
    );
    done(
        &artifact(&projects, "20261201090400"),
        json!({
            "cl_name":"joiner", "agent_clan":"group", "agent_clan_generation":"one"
        }),
    );
    // Same session name, other project. Session fallback cannot cross the boundary.
    done(
        &projects.join("elsewhere/artifacts/ace-run/20261201090500"),
        json!({
            "cl_name":"unrelated", "agent_session":"s", "parent_timestamp":"another"
        }),
    );
    for (ts, meta) in [
        (
            "20261201090600",
            json!({"cl_name":"live", "pid":std::process::id(), "parent_timestamp":ROOT}),
        ),
        (
            "20261201090700",
            json!({"cl_name":"unknown", "parent_timestamp":ROOT}),
        ),
    ] {
        write_json(&artifact(&projects, ts).join("agent_meta.json"), meta);
    }
    let waiting = artifact(&projects, "20261201090800");
    done(
        &waiting,
        json!({"cl_name":"waiting", "parent_timestamp":ROOT}),
    );
    write_json(
        &waiting.join("waiting.json"),
        json!({"waiting_for":["one"]}),
    );
    let index = rebuild_index(tmp.path(), &projects);
    let bundle = id("bundle", "20251112090000");
    let root = id("s", ROOT);
    let child = id("child", CHILD);
    initialize(&index, std::slice::from_ref(&bundle));
    let result = update(&index, std::slice::from_ref(&root), &[]);
    let report = result.reconcile.unwrap();
    assert_eq!(report.rows_backfilled, 3);
    assert_eq!(report.rows_skipped_live_or_unknown, 3);
    assert_eq!(report.candidate_rows, 6);
    compare(&index, &projects, &[root.clone(), bundle.clone()]);

    // Promoting a backfill to direct evidence does not change visibility.
    assert!(!update(&index, std::slice::from_ref(&child), &[]).changed);
    update(&index, &[], &[root]);
    compare(&index, &projects, &[child, bundle]);
}

#[test]
fn absent_root_and_shared_suffixes_preserve_every_remaining_reason() {
    let tmp = tempdir().unwrap();
    let projects = tmp.path().join("projects");
    done(
        &artifact(&projects, CHILD),
        json!({
            "cl_name":"child", "parent_timestamp":ROOT, "retry_of_timestamp":OTHER
        }),
    );
    done(
        &projects.join("other/artifacts/fix-hook").join(RETRY),
        json!({
            "cl_name":"retry", "retry_chain_root_timestamp": ROOT
        }),
    );
    done(
        &projects.join("other/artifacts/ace-run/20261201090400"),
        json!({
            "cl_name":"previous", "retry_of_timestamp":ROOT
        }),
    );
    let index = rebuild_index(tmp.path(), &projects);
    let root = id("s", ROOT);
    let shared = Identity {
        agent_type: "workflow".into(),
        ..id("another", ROOT)
    };
    let other = id("other", OTHER);
    initialize(&index, &[]);
    let result =
        update(&index, &[root.clone(), shared.clone(), other.clone()], &[]);
    assert_eq!(result.reconcile.unwrap().rows_backfilled, 3);
    compare(
        &index,
        &projects,
        &[root.clone(), shared.clone(), other.clone()],
    );
    update(&index, &[], &[root]);
    compare(&index, &projects, &[shared.clone(), other.clone()]);
    update(&index, &[], &[shared]);
    compare(&index, &projects, std::slice::from_ref(&other));
    assert!(rows(&index).contains(&id("child", CHILD)));
    update(&index, &[], &[other]);
    compare(&index, &projects, &[]);
    assert!(rows(&index).is_empty());
}

#[test]
fn old_backfill_witness_survives_loss_of_session_root() {
    let tmp = tempdir().unwrap();
    let projects = tmp.path().join("projects");
    let dir = artifact(&projects, ROOT);
    done(&dir, json!({"cl_name":"s", "agent_session":"s"}));
    done(
        &artifact(&projects, CHILD),
        json!({
            "cl_name":"child", "agent_session":"s", "parent_timestamp":"missing"
        }),
    );
    let index = rebuild_index(tmp.path(), &projects);
    let root = id("s", ROOT);
    let child = id("child", CHILD);
    initialize(&index, &[root.clone(), child.clone()]);
    // Removing a direct identity should immediately restore its justified backfill.
    assert!(!update(&index, &[], &[child]).changed);
    compare(&index, &projects, std::slice::from_ref(&root));
    std::fs::remove_dir_all(&dir).unwrap();
    delete_agent_artifact_index_row(&index, &dir).unwrap();
    update(&index, &[], &[root]);
    compare(&index, &projects, &[]);
}

#[test]
fn updates_are_idempotent_for_null_and_absent_identities_and_signal_only_net_changes(
) {
    let tmp = tempdir().unwrap();
    let index = tmp.path().join("index.sqlite");
    let null = Identity {
        raw_suffix: None,
        ..id("no-suffix", "")
    };
    let missing = id("absent", OTHER);
    let initial = initialize(&index, &[]);
    let epoch = read_agent_artifact_index_meta(&index, "index_epoch")
        .unwrap()
        .unwrap();
    let first = update(&index, &[null.clone(), null.clone()], &[]);
    assert!(first.changed);
    assert_ne!(first.generation, initial.generation);
    let repeat = update(&index, std::slice::from_ref(&null), &[missing]);
    assert!(!repeat.changed);
    assert_eq!(
        count_sql(&index, "SELECT COUNT(*) FROM dismissed_agents"),
        1
    );
    let changes = changes_since(&index, &epoch, 0, 257).unwrap();
    assert!(changes.dismissed_changed);
    assert_eq!(changes.head, 1);
    assert!(!initialize(&index, std::slice::from_ref(&null)).changed);
    assert!(update(&index, &[], std::slice::from_ref(&null)).changed);
    assert!(!update(&index, &[], &[null]).changed);
    assert!(rows(&index).is_empty());
    assert_eq!(changes_since(&index, &epoch, 1, 257).unwrap().head, 2);
}

#[test]
fn incomplete_baselines_and_ambiguous_requests_require_full_sync() {
    let tmp = tempdir().unwrap();
    let index = tmp.path().join("index.sqlite");
    let root = id("s", ROOT);
    let attempt = || {
        update_agent_artifact_index_dismissals(
            &index,
            delta(std::slice::from_ref(&root), &[]),
        )
        .unwrap()
    };
    assert!(attempt().needs_full_sync);
    let partial = sync(&index, &state(&index).generation, &[], false);
    assert!(!partial.baseline_ready);
    assert!(attempt().needs_full_sync);
    assert!(rows(&index).is_empty());
    initialize(&index, &[]);
    let overlap = update_agent_artifact_index_dismissals(
        &index,
        delta(std::slice::from_ref(&root), std::slice::from_ref(&root)),
    )
    .unwrap();
    assert!(overlap.needs_full_sync);
    assert!(!overlap.baseline_ready);
    assert!(overlap.projection.is_none());
    let initialized = initialize(&index, &[]);
    replace_agent_artifact_index_dismissed_agents(&index, &[]).unwrap();
    assert!(attempt().needs_full_sync);
    assert!(sync(&index, &initialized.generation, &[], true).conflict);
}

#[test]
fn paused_sync_cannot_overwrite_a_cleanup_a_wipe_or_its_proof() {
    let tmp = tempdir().unwrap();
    let projects = tmp.path().join("projects");
    done(
        &artifact(&projects, CHILD),
        json!({"cl_name":"child","parent_timestamp":ROOT}),
    );
    let index = rebuild_index(tmp.path(), &projects);
    let root = id("s", ROOT);
    initialize(&index, &[]);
    for wipe in [false, true] {
        let barrier = Barrier::new(2);
        std::thread::scope(|scope| {
            let stale = scope.spawn(|| {
                let snapshot = state(&index);
                let direct = if wipe { vec![root.clone()] } else { vec![] };
                barrier.wait();
                barrier.wait();
                sync(&index, &snapshot.generation, &direct, true)
            });
            barrier.wait();
            let batch = std::slice::from_ref(&root);
            let applied = if wipe {
                update(&index, &[], batch)
            } else {
                update(&index, batch, &[])
            };
            barrier.wait();
            let conflict = stale.join().unwrap();
            assert!(conflict.conflict && conflict.reconcile.is_none());
            assert_eq!(conflict.generation, applied.generation);
        });
        assert!(state(&index).projection.is_none());
        assert_eq!(rows(&index).len(), if wipe { 0 } else { 2 });
    }
}

#[test]
fn independent_writers_merge_and_failed_publication_rolls_back_backfill() {
    let tmp = tempdir().unwrap();
    let projects = tmp.path().join("projects");
    done(
        &artifact(&projects, CHILD),
        json!({"cl_name":"child","parent_timestamp":ROOT}),
    );
    let index = rebuild_index(tmp.path(), &projects);
    let baseline = initialize(&index, &[]);
    let root = id("s", ROOT);
    let other = id("other", OTHER);
    let conn = open_index(&index).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER fail_publish BEFORE DELETE ON meta WHEN OLD.key='dismissed_projection'
         BEGIN SELECT RAISE(ABORT, 'test publication failure'); END;"
    ).unwrap();
    let failed = update_agent_artifact_index_dismissals(
        &index,
        delta(std::slice::from_ref(&root), &[]),
    );
    assert!(failed.unwrap_err().contains("test publication failure"));
    assert!(rows(&index).is_empty());
    assert_eq!(
        count_sql(&index, "SELECT COUNT(*) FROM dismissed_agent_backfills"),
        0
    );
    assert_eq!(state(&index).generation, baseline.generation);
    assert_eq!(state(&index).projection, baseline.projection);
    conn.execute_batch("DROP TRIGGER fail_publish").unwrap();
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            barrier.wait();
            update(&index, std::slice::from_ref(&root), &[]);
        });
        barrier.wait();
        update(&index, std::slice::from_ref(&other), &[]);
    });
    compare(&index, &projects, &[root, other]);
}
