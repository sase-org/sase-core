//! Whose memory a read touched, and every read of one project's memory.
//!
//! A memory read is filed once, in the log of the project whose agent made
//! it. When the memory belongs to another project the row names that owner in
//! `target_project`, so finding every read of one project's memory means
//! looking in all project logs. Which reads count is decided here, so every
//! frontend agrees.

use std::collections::HashSet;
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
}

/// One read plus the project directory key of the log it was filed in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryTargetReadWire {
    pub event: MemoryReadWire,
    pub log_key: String,
}

/// Every read of the target's memory, newest first, once per event id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemoryTargetReadsResultWire {
    pub rows: Vec<MemoryTargetReadWire>,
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

/// Return every read of one project's memory by any project's agents.
///
/// - The target's own logs give every row that names no other target. Rows
///   older than the target fields are therefore all credited to the log's
///   project, as they always were.
/// - Any other log gives the rows whose `target_project` is one of the keys.
/// - With `home` on, any log also gives the rows that requested a home note.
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
            let is_match = match event.target_project.as_deref() {
                Some(target) => keys.contains(target),
                None => own_log,
            } || (request.home && requested_home_note(&event));
            if is_match && seen_ids.insert(event.id.clone()) {
                rows.push(MemoryTargetReadWire {
                    event,
                    log_key: log_key.clone(),
                });
            }
        })?;
    }
    rows.sort_by(|a, b| b.event.timestamp.cmp(&a.event.timestamp));
    Ok(MemoryTargetReadsResultWire { rows })
}

fn is_home_target(target: &str, scope_origin: &[[String; 2]]) -> bool {
    scope_origin
        .iter()
        .any(|[name, scope]| name == target && scope == HOME_MEMORY_OWNER)
}

/// `scope_origin` also lists notes that were only pulled in by a link, which
/// do not make the read a home read.
fn requested_home_note(event: &MemoryReadWire) -> bool {
    event
        .resolved_targets
        .iter()
        .any(|target| is_home_target(target, &event.scope_origin))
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
                row("v1", 1, json!({"schema_version": 1})),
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
            home: false,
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
}
