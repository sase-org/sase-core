//! Whose memory a read touched, and every read of one project's memory.
//!
//! A memory read is filed once, in the log of the project whose agent made
//! it. When the memory belongs to another project the row names that owner in
//! `target_project`, so finding every read of one project's memory means
//! looking in all project logs. Which reads count is decided here, so every
//! frontend agrees.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{self, File};
use std::io::{BufRead, BufReader, ErrorKind};
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::audit_query::{
    memory_row_from_mapping, AuditQueryError, MemoryReadWire,
};

/// Project key that owns home memory, and the scope that marks a home target.
pub const HOME_MEMORY_OWNER: &str = "home";

const MEMORY_READ_LOG_FILENAME: &str = "memory_reads.jsonl";

/// Which project's memory to find reads of.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryTargetReadsRequestWire {
    /// Every key the target is known by. A renamed project has more than one,
    /// because its older rows stay under the old project directory.
    #[serde(default)]
    pub keys: Vec<String>,
    /// Also return reads of home memory, whichever log holds them.
    #[serde(default)]
    pub home: bool,
    /// Keep only reads made by this agent.
    #[serde(default)]
    pub agent_name: Option<String>,
    /// Keep only reads that requested this memory file.
    #[serde(default)]
    pub path: Option<String>,
    /// Return the summaries without the rows behind them, which spares a
    /// binding from converting every event.
    #[serde(default)]
    pub summary_only: bool,
}

/// One read plus the project directory key of the log it was filed in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryTargetReadWire {
    pub event: MemoryReadWire,
    pub log_key: String,
    /// Project key that owns `targets`.
    pub owner: String,
    /// The requested files that made the read count here, in read order. A
    /// batch can also request files of another owner, which are left out.
    pub targets: Vec<String>,
    /// Whether another project's agent made the read.
    pub foreign: bool,
}

/// Reads made by one project's agents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryReaderCountWire {
    pub project: String,
    pub read_count: u64,
}

/// Read counts and the latest read of one memory file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryTargetPathSummaryWire {
    pub owner: String,
    pub canonical_path: String,
    pub read_count: u64,
    pub distinct_agent_count: u64,
    pub last_read_at: String,
    pub last_agent: String,
    pub last_reason: String,
    /// Project key of the agent that made the latest read.
    pub last_reader_project: String,
    /// How many of the reads other projects' agents made.
    pub foreign_read_count: u64,
    /// Those reads per project, most reads first.
    pub foreign_readers: Vec<MemoryReaderCountWire>,
}

/// Every read of the target's memory, newest first, once per event id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryTargetReadsResultWire {
    pub rows: Vec<MemoryTargetReadWire>,
    /// One entry per file in `rows`, ordered by path.
    pub summaries: Vec<MemoryTargetPathSummaryWire>,
    /// Reads of memory the target does not own, made by its own agents.
    pub outgoing_rows: Vec<MemoryTargetReadWire>,
    /// One entry per owner and file in `outgoing_rows`, ordered by both.
    pub outgoing_summaries: Vec<MemoryTargetPathSummaryWire>,
}

/// Return the project key that owns `target`, one target of a read filed in
/// the `log_key` project's log.
pub fn memory_read_owner<'a>(
    log_key: &'a str,
    target_project: Option<&'a str>,
    target: &str,
    scope_origin: &[[String; 2]],
) -> &'a str {
    if let Some(target_project) = target_project {
        return target_project;
    }
    if is_home_target(target, scope_origin) {
        return HOME_MEMORY_OWNER;
    }
    log_key
}

/// Return every read of one project's memory by any project's agents, and the
/// reads its own agents made of other memory.
///
/// - The target's own logs give every row that names no other target, less the
///   home notes it requested. Rows older than the target fields and scopes are
///   therefore all credited to the log's project, as they always were.
/// - Any other log gives the rows whose `target_project` is one of the keys.
/// - With `home` on, any log also gives the rows that requested a home note.
/// - What the target's own logs hold beyond that is `outgoing`. A batch of
///   project and home notes appears on both sides, each with its own targets.
///
/// An id found twice keeps the row from the target's own log. Malformed rows
/// and missing logs are skipped; a log that exists but cannot be read is an
/// error, because its reads would otherwise go missing without a trace.
pub fn query_memory_target_reads(
    projects_dir: &Path,
    request: &MemoryTargetReadsRequestWire,
) -> Result<MemoryTargetReadsResultWire, AuditQueryError> {
    let keys: HashSet<&str> = request
        .keys
        .iter()
        .map(String::as_str)
        .filter(|key| !key.is_empty())
        .collect();
    if keys.is_empty() && !request.home {
        return Ok(MemoryTargetReadsResultWire::default());
    }

    let mut log_keys = project_log_keys(projects_dir)?;
    log_keys.sort_by_key(|key| (!keys.contains(key.as_str()), key.clone()));

    let mut rows = Vec::new();
    let mut outgoing_rows = Vec::new();
    let mut seen_ids = HashSet::new();
    for log_key in log_keys {
        let own_log = keys.contains(log_key.as_str());
        let log_path =
            projects_dir.join(&log_key).join(MEMORY_READ_LOG_FILENAME);
        scan_log(&log_path, |line| {
            if !own_log && !may_name_target(line, request.home) {
                return;
            }
            let Some(event) = memory_row_from_bytes(line) else {
                return;
            };
            if request
                .agent_name
                .as_ref()
                .is_some_and(|name| *name != event.agent_name)
            {
                return;
            }
            let is_owned = |owner: &str| {
                if event.target_project.is_some() {
                    keys.contains(owner)
                } else if owner == log_key {
                    own_log
                } else {
                    request.home
                }
            };
            let mut found = Vec::new();
            let mut outgoing = Vec::new();
            for (owner, targets) in targets_by_owner(&event, &log_key) {
                if request
                    .path
                    .as_ref()
                    .is_some_and(|path| !targets.contains(path))
                {
                    continue;
                }
                let side = if is_owned(&owner) {
                    &mut found
                } else if own_log {
                    &mut outgoing
                } else {
                    continue;
                };
                side.push(MemoryTargetReadWire {
                    event: event.clone(),
                    log_key: log_key.clone(),
                    owner,
                    targets,
                    foreign: !own_log,
                });
            }
            if (found.is_empty() && outgoing.is_empty())
                || !seen_ids.insert(event.id.clone())
            {
                return;
            }
            merge_same_read(&mut found);
            rows.append(&mut found);
            outgoing_rows.append(&mut outgoing);
        })?;
    }
    for side in [&mut rows, &mut outgoing_rows] {
        side.sort_by(|a, b| b.event.timestamp.cmp(&a.event.timestamp));
    }
    let path = request.path.as_deref();
    let mut result = MemoryTargetReadsResultWire {
        summaries: summarize_by_path(&rows, path, |_| ""),
        outgoing_summaries: summarize_by_path(&outgoing_rows, path, |row| {
            &row.owner
        }),
        rows,
        outgoing_rows,
    };
    if request.summary_only {
        result.rows.clear();
        result.outgoing_rows.clear();
    }
    Ok(result)
}

/// The files one read requested, grouped by the project that owns them. A read
/// that names no file keeps one group with no targets.
fn targets_by_owner(
    event: &MemoryReadWire,
    log_key: &str,
) -> Vec<(String, Vec<String>)> {
    let owner_of = |target: &str| {
        memory_read_owner(
            log_key,
            event.target_project.as_deref(),
            target,
            &event.scope_origin,
        )
        .to_string()
    };
    let requested = if event.resolved_targets.is_empty() {
        std::slice::from_ref(&event.canonical_path)
    } else {
        &event.resolved_targets
    };
    let mut groups: Vec<(String, Vec<String>)> = Vec::new();
    for target in requested {
        if target.is_empty() {
            continue;
        }
        let owner = owner_of(target);
        match groups.iter_mut().find(|(known, _)| *known == owner) {
            Some((_, targets)) if targets.contains(target) => {}
            Some((_, targets)) => targets.push(target.clone()),
            None => groups.push((owner, vec![target.clone()])),
        }
    }
    if groups.is_empty() {
        groups.push((owner_of(""), Vec::new()));
    }
    groups
}

/// Fold the groups of one read into its first row, so a query for a project
/// and home together still returns the read once.
fn merge_same_read(rows: &mut Vec<MemoryTargetReadWire>) {
    let extra: Vec<String> = rows
        .drain(1.min(rows.len())..)
        .flat_map(|row| row.targets)
        .collect();
    if let Some(first) = rows.first_mut() {
        first.targets.extend(extra);
    }
}

/// Summarize rows that are ordered newest first, per `owner_group` and file.
fn summarize_by_path<'a>(
    rows: &'a [MemoryTargetReadWire],
    path: Option<&str>,
    owner_group: impl Fn(&'a MemoryTargetReadWire) -> &'a str,
) -> Vec<MemoryTargetPathSummaryWire> {
    let mut grouped =
        BTreeMap::<(&str, &str), Vec<&'a MemoryTargetReadWire>>::new();
    for row in rows {
        for target in &row.targets {
            if path.is_none_or(|path| path == target) {
                grouped
                    .entry((owner_group(row), target))
                    .or_default()
                    .push(row);
            }
        }
    }
    grouped
        .into_iter()
        .map(|((_, target), reads)| summarize_path(target, &reads))
        .collect()
}

/// `reads` is never empty and is ordered newest first.
fn summarize_path(
    canonical_path: &str,
    reads: &[&MemoryTargetReadWire],
) -> MemoryTargetPathSummaryWire {
    let latest = reads[0];
    let agents: BTreeSet<&str> = reads
        .iter()
        .map(|read| read.event.agent_name.as_str())
        .collect();
    let mut foreign_counts = BTreeMap::<&str, u64>::new();
    for read in reads.iter().filter(|read| read.foreign) {
        *foreign_counts.entry(&read.log_key).or_default() += 1;
    }
    let mut foreign_readers: Vec<MemoryReaderCountWire> = foreign_counts
        .into_iter()
        .map(|(project, read_count)| MemoryReaderCountWire {
            project: project.to_string(),
            read_count,
        })
        .collect();
    foreign_readers.sort_by_key(|reader| std::cmp::Reverse(reader.read_count));
    MemoryTargetPathSummaryWire {
        owner: latest.owner.clone(),
        canonical_path: canonical_path.to_string(),
        read_count: reads.len() as u64,
        distinct_agent_count: agents.len() as u64,
        last_read_at: latest.event.timestamp.clone(),
        last_agent: latest.event.agent_name.clone(),
        last_reason: latest.event.reason.clone(),
        last_reader_project: latest.log_key.clone(),
        foreign_read_count: foreign_readers
            .iter()
            .map(|reader| reader.read_count)
            .sum(),
        foreign_readers,
    }
}

fn is_home_target(target: &str, scope_origin: &[[String; 2]]) -> bool {
    scope_origin
        .iter()
        .any(|[name, scope]| name == target && scope == HOME_MEMORY_OWNER)
}

/// Cheap test on the raw line that rules out nearly every row of the other
/// projects' logs before any JSON is parsed. It may pass a row that does not
/// match, and never rejects one that does.
fn may_name_target(line: &[u8], home: bool) -> bool {
    let Ok(line) = std::str::from_utf8(line) else {
        return false;
    };
    line.contains("\"target_project\"") || (home && line.contains("\"home\""))
}

fn memory_row_from_bytes(line: &[u8]) -> Option<MemoryReadWire> {
    let value = serde_json::from_slice::<Value>(line).ok()?;
    memory_row_from_mapping(value.as_object()?)
}

fn project_log_keys(
    projects_dir: &Path,
) -> Result<Vec<String>, AuditQueryError> {
    let entries = match fs::read_dir(projects_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok(Vec::new());
        }
        Err(error) => return Err(error.into()),
    };
    let mut keys = Vec::new();
    for entry in entries {
        let entry = entry?;
        if !entry.path().is_dir() {
            continue;
        }
        if let Ok(key) = entry.file_name().into_string() {
            keys.push(key);
        }
    }
    Ok(keys)
}

fn scan_log(
    log_path: &Path,
    mut on_line: impl FnMut(&[u8]),
) -> Result<(), AuditQueryError> {
    let file = match File::open(log_path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    while reader.read_until(b'\n', &mut line)? > 0 {
        on_line(&line);
        line.clear();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tempfile::{tempdir, TempDir};

    /// A minimal row; `minute` orders the rows in time.
    fn row(id: &str, minute: u32, extra: Value) -> Value {
        let mut row = json!({
            "schema_version": 3,
            "id": id,
            "timestamp": format!("2026-12-29T10:{minute:02}:00+00:00"),
            "project": "reader",
            "cwd": "/tmp/demo",
            "canonical_path": "docs.md",
            "resolved_path": "/tmp/demo/memory/docs.md",
            "agent_name": "alpha",
            "agent_source": "SASE_AGENT_NAME",
            "artifacts_dir": null,
            "reason": "Need docs",
            "byte_count": 42,
            "frontmatter_stripped": false,
        });
        row.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        row
    }

    fn write_log(projects: &TempDir, key: &str, rows: &[Value]) {
        let lines: Vec<String> = rows.iter().map(Value::to_string).collect();
        write_raw_log(projects, key, lines.join("\n").as_bytes());
    }

    fn write_raw_log(projects: &TempDir, key: &str, content: &[u8]) {
        let dir = projects.path().join(key);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(MEMORY_READ_LOG_FILENAME), content).unwrap();
    }

    /// `(id, log_key)` of every returned row, in order.
    fn reads(
        projects: &TempDir,
        keys: &[&str],
        home: bool,
    ) -> Vec<(String, String)> {
        let request = MemoryTargetReadsRequestWire {
            keys: keys.iter().map(|key| key.to_string()).collect(),
            home,
            ..Default::default()
        };
        query_memory_target_reads(projects.path(), &request)
            .unwrap()
            .rows
            .into_iter()
            .map(|row| (row.event.id, row.log_key))
            .collect()
    }

    fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
        expected
            .iter()
            .map(|(id, key)| (id.to_string(), key.to_string()))
            .collect()
    }

    #[test]
    fn finds_own_and_foreign_reads_newest_first() {
        let projects = tempdir().unwrap();
        write_log(
            &projects,
            "bob",
            &[
                row(
                    "v1",
                    1,
                    json!({"schema_version": 1, "resolved_targets": []}),
                ),
                row("v2", 2, json!({"schema_version": 2})),
                row("v3", 5, json!({})),
                row("names-itself", 6, json!({"target_project": "bob"})),
                row("reads-sase", 7, json!({"target_project": "sase"})),
            ],
        );
        write_log(
            &projects,
            "dev",
            &[
                row("own", 3, json!({})),
                row("foreign", 4, json!({"target_project": "bob"})),
                row("elsewhere", 8, json!({"target_project": "bob-plugins"})),
            ],
        );
        assert_eq!(
            reads(&projects, &["bob"], false),
            pairs(&[
                ("names-itself", "bob"),
                ("v3", "bob"),
                ("foreign", "dev"),
                ("v2", "bob"),
                ("v1", "bob"),
            ])
        );
    }

    #[test]
    fn every_key_of_a_renamed_project_counts() {
        let projects = tempdir().unwrap();
        write_log(&projects, "fleet", &[row("old-log", 1, json!({}))]);
        write_log(
            &projects,
            "gh_x__fleet",
            &[
                row("new-log", 2, json!({})),
                row("between-keys", 3, json!({"target_project": "fleet"})),
            ],
        );
        write_log(
            &projects,
            "dev",
            &[
                row("by-old-key", 4, json!({"target_project": "fleet"})),
                row("by-new-key", 5, json!({"target_project": "gh_x__fleet"})),
            ],
        );
        assert_eq!(
            reads(&projects, &["gh_x__fleet", "fleet"], false),
            pairs(&[
                ("by-new-key", "dev"),
                ("by-old-key", "dev"),
                ("between-keys", "gh_x__fleet"),
                ("new-log", "gh_x__fleet"),
                ("old-log", "fleet"),
            ])
        );
    }

    #[test]
    fn home_reads_come_from_any_log_when_a_requested_note_is_home() {
        let projects = tempdir().unwrap();
        let home_row = |id: &str, minute, requested: &[&str]| {
            row(
                id,
                minute,
                json!({
                    "resolved_targets": requested,
                    "scope_origin": [
                        ["docs.md", "project"], ["tailnet.md", "home"]
                    ],
                }),
            )
        };
        write_log(&projects, "home", &[row("home-log", 1, json!({}))]);
        write_log(
            &projects,
            "dev",
            &[
                home_row("home-note", 2, &["tailnet.md"]),
                home_row("mixed", 3, &["docs.md", "tailnet.md"]),
                home_row("only-linked", 4, &["docs.md"]),
                row("mentions-home", 5, json!({"reason": "home"})),
            ],
        );
        let home_reads = pairs(&[("mixed", "dev"), ("home-note", "dev")]);
        assert_eq!(reads(&projects, &[], true), home_reads);
        assert_eq!(
            reads(&projects, &["home"], true),
            [home_reads, pairs(&[("home-log", "home")])].concat()
        );
        assert_eq!(
            reads(&projects, &["home"], false),
            pairs(&[("home-log", "home")])
        );
    }

    #[test]
    fn a_repeated_id_keeps_the_row_from_the_targets_own_log() {
        let projects = tempdir().unwrap();
        let foreign = row("dup", 1, json!({"target_project": "zed"}));
        write_log(&projects, "alpha", &[foreign.clone(), foreign]);
        write_log(
            &projects,
            "zed",
            &[row("dup", 2, json!({})), row("dup", 3, json!({}))],
        );
        let request = MemoryTargetReadsRequestWire {
            keys: vec!["zed".to_string()],
            ..Default::default()
        };
        let rows = query_memory_target_reads(projects.path(), &request)
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].log_key, "zed");
        assert_eq!(rows[0].event.timestamp, "2026-12-29T10:02:00+00:00");
    }

    #[test]
    fn damaged_rows_are_skipped_without_losing_their_neighbours() {
        let projects = tempdir().unwrap();
        let mut content = b"{\"target_project\": \xff}\n\n{broken\n".to_vec();
        for value in [
            row("bad-target", 1, json!({"target_project": ["bob"]})),
            row("bad-kind", 2, json!({"kind": "future"})),
            row(
                "later-target-kind",
                3,
                json!({"target_project": "bob", "target_kind": "future"}),
            ),
        ] {
            content.extend(value.to_string().into_bytes());
            content.push(b'\n');
        }
        write_raw_log(&projects, "bob", &content);
        write_raw_log(&projects, "dev", &content.repeat(2));
        assert_eq!(
            reads(&projects, &["bob"], false),
            pairs(&[("later-target-kind", "bob")])
        );
    }

    #[test]
    fn missing_logs_and_empty_requests_return_nothing() {
        let projects = tempdir().unwrap();
        fs::create_dir_all(projects.path().join("bob")).unwrap();
        fs::write(projects.path().join("stray-file"), "x").unwrap();
        assert!(reads(&projects, &["bob"], true).is_empty());
        write_log(&projects, "dev", &[row("own", 1, json!({}))]);
        assert!(reads(&projects, &[], false).is_empty());
        assert!(reads(&projects, &[""], false).is_empty());

        let missing = projects.path().join("absent");
        let request = MemoryTargetReadsRequestWire {
            keys: vec!["bob".to_string()],
            home: true,
            ..Default::default()
        };
        let result = query_memory_target_reads(&missing, &request).unwrap();
        assert!(result.rows.is_empty());
    }

    #[test]
    fn owner_is_the_target_then_home_then_the_log() {
        let scopes = [
            ["tailnet.md".to_string(), "home".to_string()],
            ["docs.md".to_string(), "project".to_string()],
        ];
        let owner = |target_project, target| {
            memory_read_owner("dev", target_project, target, &scopes)
        };
        assert_eq!(owner(None, "docs.md"), "dev");
        assert_eq!(owner(None, "unlisted.md"), "dev");
        assert_eq!(owner(None, "tailnet.md"), "home");
        assert_eq!(owner(Some("bob"), "tailnet.md"), "bob");
    }

    /// `(owner, targets, foreign)` of each row.
    fn sides(rows: &[MemoryTargetReadWire]) -> Vec<(&str, Vec<&str>, bool)> {
        rows.iter()
            .map(|row| {
                (
                    row.owner.as_str(),
                    row.targets.iter().map(String::as_str).collect(),
                    row.foreign,
                )
            })
            .collect()
    }

    fn two_project_logs() -> TempDir {
        let projects = tempdir().unwrap();
        write_log(
            &projects,
            "bob",
            &[
                row("own", 1, json!({})),
                row(
                    "mixed",
                    2,
                    json!({
                        "agent_name": "beta",
                        "canonical_path": "docs.md",
                        "resolved_targets": ["docs.md", "home.md", "docs.md"],
                        "scope_origin": [["home.md", "home"]],
                    }),
                ),
                row("away", 3, json!({"target_project": "sase"})),
            ],
        );
        for (key, minutes) in [("dev", vec![4]), ("sase", vec![5, 6])] {
            let rows: Vec<Value> = minutes
                .into_iter()
                .map(|minute| {
                    row(
                        &format!("{key}-{minute}"),
                        minute,
                        json!({
                            "target_project": "bob",
                            "reason": format!("From {key} {minute}"),
                        }),
                    )
                })
                .collect();
            write_log(&projects, key, &rows);
        }
        projects
    }

    #[test]
    fn a_projects_own_reads_of_other_memory_are_outgoing() {
        let projects = two_project_logs();
        let request = MemoryTargetReadsRequestWire {
            keys: vec!["bob".to_string()],
            ..Default::default()
        };
        let result =
            query_memory_target_reads(projects.path(), &request).unwrap();
        assert_eq!(
            sides(&result.rows),
            vec![
                ("bob", vec!["docs.md"], true),
                ("bob", vec!["docs.md"], true),
                ("bob", vec!["docs.md"], true),
                ("bob", vec!["docs.md"], false),
                ("bob", vec!["docs.md"], false),
            ]
        );
        assert_eq!(
            sides(&result.outgoing_rows),
            vec![
                ("sase", vec!["docs.md"], false),
                ("home", vec!["home.md"], false),
            ]
        );
        let outgoing: Vec<(&str, &str, u64)> = result
            .outgoing_summaries
            .iter()
            .map(|summary| {
                (
                    summary.owner.as_str(),
                    summary.canonical_path.as_str(),
                    summary.read_count,
                )
            })
            .collect();
        assert_eq!(
            outgoing,
            vec![("home", "home.md", 1), ("sase", "docs.md", 1)]
        );

        let with_home = MemoryTargetReadsRequestWire {
            home: true,
            ..request
        };
        let result =
            query_memory_target_reads(projects.path(), &with_home).unwrap();
        assert_eq!(result.rows.len(), 5);
        assert_eq!(result.rows[3].targets, vec!["docs.md", "home.md"]);
        assert_eq!(sides(&result.outgoing_rows).len(), 1);
    }

    #[test]
    fn summaries_count_foreign_reads_per_reading_project() {
        let projects = two_project_logs();
        let request = MemoryTargetReadsRequestWire {
            keys: vec!["bob".to_string()],
            summary_only: true,
            ..Default::default()
        };
        let result =
            query_memory_target_reads(projects.path(), &request).unwrap();
        assert!(result.rows.is_empty());
        assert!(result.outgoing_rows.is_empty());
        let count = |project: &str, read_count| MemoryReaderCountWire {
            project: project.to_string(),
            read_count,
        };
        assert_eq!(
            result.summaries,
            vec![MemoryTargetPathSummaryWire {
                owner: "bob".to_string(),
                canonical_path: "docs.md".to_string(),
                read_count: 5,
                distinct_agent_count: 2,
                last_read_at: "2026-12-29T10:06:00+00:00".to_string(),
                last_agent: "alpha".to_string(),
                last_reason: "From sase 6".to_string(),
                last_reader_project: "sase".to_string(),
                foreign_read_count: 3,
                foreign_readers: vec![count("sase", 2), count("dev", 1)],
            }]
        );
    }

    #[test]
    fn a_row_without_resolved_targets_counts_its_canonical_path() {
        let projects = tempdir().unwrap();
        write_log(
            &projects,
            "bob",
            &[
                row("listless", 1, json!({"resolved_targets": []})),
                row("pathless", 2, json!({"canonical_path": ""})),
            ],
        );
        let request = MemoryTargetReadsRequestWire {
            keys: vec!["bob".to_string()],
            ..Default::default()
        };
        let result =
            query_memory_target_reads(projects.path(), &request).unwrap();
        assert_eq!(
            sides(&result.rows),
            vec![("bob", vec![], false), ("bob", vec!["docs.md"], false)]
        );
        assert_eq!(result.summaries.len(), 1);
    }

    #[test]
    fn agent_and_path_filters_apply_to_rows_and_summaries() {
        let projects = two_project_logs();
        let filtered = |agent: Option<&str>, path: Option<&str>| {
            let request = MemoryTargetReadsRequestWire {
                keys: vec!["bob".to_string()],
                agent_name: agent.map(str::to_string),
                path: path.map(str::to_string),
                ..Default::default()
            };
            let result =
                query_memory_target_reads(projects.path(), &request).unwrap();
            (
                result.rows.len(),
                result.summaries.len(),
                result.outgoing_rows.len(),
                result.outgoing_summaries.len(),
            )
        };
        assert_eq!(filtered(Some("beta"), None), (1, 1, 1, 1));
        assert_eq!(filtered(None, Some("home.md")), (0, 0, 1, 1));
        assert_eq!(filtered(Some("alpha"), Some("docs.md")), (4, 1, 1, 1));
        assert_eq!(filtered(Some("nobody"), None), (0, 0, 0, 0));
    }
}
