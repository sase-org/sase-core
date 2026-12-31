use std::fs::{self, DirEntry};
use std::path::{Path, PathBuf};

use crate::agent_scan::collect_workflow_artifact_candidates;

use super::files::{absent, observe};
use super::wire::{
    AgentNameArtifactWire, AgentNameSourcesRequestWire as Request,
    AgentNameSourcesWire as Scan,
};

pub(super) fn discover(request: &Request) -> Scan {
    let mut scan = Scan::default();
    artifacts(request, &mut scan);
    bundles(request, &mut scan);
    scan
}

/// Preserve readdir order, as in Path.iterdir(). An absent root is normal,
/// but a directory disappearing partway through the walk is a failed walk.
fn entries(
    path: &Path,
    optional: bool,
    errors: &mut Vec<String>,
) -> Vec<DirEntry> {
    let listing = match fs::read_dir(path) {
        Ok(listing) => listing,
        Err(e) if optional && absent(path, &e) => return Vec::new(),
        Err(e) => {
            errors.push(format!("{}: {e}", path.display()));
            return Vec::new();
        }
    };
    listing
        .filter_map(|entry| match entry {
            Ok(entry) if entry.file_name().to_str().is_some() => Some(entry),
            Ok(entry) => {
                errors.push(format!(
                    "non-UTF-8 path: {}",
                    entry.path().display()
                ));
                None
            }
            Err(e) => {
                errors.push(format!("{}: {e}", path.display()));
                None
            }
        })
        .collect()
}

fn directories(
    path: &Path,
    optional: bool,
    errors: &mut Vec<String>,
) -> Vec<String> {
    entries(path, optional, errors)
        .into_iter()
        .filter_map(|entry| match fs::metadata(entry.path()) {
            Ok(m) if m.is_dir() => entry.file_name().into_string().ok(),
            Ok(_) => None,
            Err(e) => {
                errors.push(format!("{}: {e}", entry.path().display()));
                None
            }
        })
        .collect()
}

fn artifacts(request: &Request, scan: &mut Scan) {
    let root = request.sase_home.join("projects");
    for project in directories(&root, true, &mut scan.walk_errors) {
        let workflows = root.join(&project).join("artifacts");
        let canonical =
            request.project_aliases.get(&project).unwrap_or(&project);
        for workflow in directories(&workflows, true, &mut scan.walk_errors) {
            let dir = root.join(canonical).join("artifacts").join(&workflow);
            let found =
                collect_workflow_artifact_candidates(&dir, &workflow, false);
            if found.os_errors != 0 {
                scan.walk_errors.push(format!(
                    "{}: {} artifact walk errors",
                    dir.display(),
                    found.os_errors
                ));
            }
            for candidate in found.candidates {
                let artifact_dir = candidate.artifact_dir;
                if artifact_dir.to_str().is_none() {
                    scan.walk_errors.push(format!(
                        "non-UTF-8 path: {}",
                        artifact_dir.display()
                    ));
                    continue;
                }
                scan.artifacts.push(AgentNameArtifactWire {
                    project_name: project.clone(),
                    workflow_dir: workflow.clone(),
                    meta: observe(artifact_dir.join("agent_meta.json"), true),
                    done: observe(artifact_dir.join("done.json"), true),
                    artifact_dir,
                });
            }
        }
    }
}

// Path.rglob("*.json") emits matches in the root and then in each
// immediate subdirectory before descending into their subtrees. It
// follows symlinks to files but never descends through directory links.
fn bundles(request: &Request, scan: &mut Scan) {
    let root = request.sase_home.join("dismissed_bundles");
    let mut stack = vec![vec![root.clone()]];
    while let Some(siblings) = stack.pop() {
        let start = stack.len();
        for dir in siblings {
            let mut children = Vec::<PathBuf>::new();
            for entry in entries(&dir, dir == root, &mut scan.walk_errors) {
                let path = entry.path();
                let kind = match entry.file_type() {
                    Ok(kind) => kind,
                    Err(e) => {
                        scan.walk_errors
                            .push(format!("{}: {e}", path.display()));
                        continue;
                    }
                };
                if kind.is_dir() {
                    children.push(path);
                } else if entry
                    .file_name()
                    .as_encoded_bytes()
                    .ends_with(b".json")
                    && (kind.is_file() || kind.is_symlink())
                {
                    if kind.is_symlink() && path.is_dir() {
                        continue;
                    }
                    scan.bundles.push(observe(path, false));
                }
            }
            if !children.is_empty() {
                stack.push(children);
            }
        }
        if request.pathlib_312 {
            stack[start..].reverse();
        }
    }
}
