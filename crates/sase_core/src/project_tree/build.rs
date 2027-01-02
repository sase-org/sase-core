//! Resolve declared parents into one ordered tree.

use std::collections::{BTreeMap, BTreeSet};

use thiserror::Error;

use super::wire::{
    ProjectTreeAddressWire, ProjectTreeInputWire, ProjectTreeNodeWire,
    ProjectTreeProblemKindWire as Kind, ProjectTreeProblemWire,
    ProjectTreeRepoTypeWire as RepoType, ProjectTreeRepoWire,
    ProjectTreeSeverityWire as Severity, ProjectTreeWire,
    PROJECT_TREE_WIRE_SCHEMA_VERSION,
};

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ProjectTreeError {
    #[error(
        "unsupported project tree schema_version {actual}; expected {expected}"
    )]
    UnsupportedSchema { actual: u32, expected: u32 },
    #[error("two project tree repos have the key {0:?}")]
    DuplicateKey(String),
}

/// Build the tree from every repo the host knows.
///
/// The result doesn't depend on the input order: siblings and roots sort by
/// name. A repo in a loop is treated as having no parent. Repos below the loop
/// keep theirs.
pub fn build_project_tree(
    input: &ProjectTreeInputWire,
) -> Result<ProjectTreeWire, ProjectTreeError> {
    if input.schema_version != PROJECT_TREE_WIRE_SCHEMA_VERSION {
        return Err(ProjectTreeError::UnsupportedSchema {
            actual: input.schema_version,
            expected: PROJECT_TREE_WIRE_SCHEMA_VERSION,
        });
    }
    let mut repos = input.repos.clone();
    let mut keys = BTreeSet::new();
    for repo in &repos {
        if !keys.insert(repo.key.clone()) {
            return Err(ProjectTreeError::DuplicateKey(repo.key.clone()));
        }
    }
    add_stand_ins(&mut repos);
    repos.sort_by(|a, b| sort_key(a).cmp(&sort_key(b)));

    let mut parents = resolve_parents(&repos);
    let loops = find_loops(&parents);
    for &index in loops.iter().flatten() {
        parents[index] = None;
    }
    let mut children = vec![Vec::new(); repos.len()];
    for (index, parent) in parents.iter().enumerate() {
        if let Some(parent) = parent {
            children[*parent].push(index);
        }
    }
    infer_stand_in_types(&mut repos, &children);

    let roots: Vec<usize> = (0..repos.len())
        .filter(|&index| parents[index].is_none())
        .collect();
    let problems = find_problems(&repos, &parents, &loops);
    let in_loop: BTreeSet<usize> = loops.into_iter().flatten().collect();

    let id = |index: usize| repos[index].key.clone();
    let mut nodes = Vec::with_capacity(repos.len());
    let mut stack: Vec<(usize, Vec<String>)> =
        roots.iter().rev().map(|&root| (root, Vec::new())).collect();
    while let Some((index, mut lineage)) = stack.pop() {
        lineage.push(id(index));
        for &child in children[index].iter().rev() {
            stack.push((child, lineage.clone()));
        }
        let repo = &repos[index];
        let child_identities: BTreeSet<&str> = children[index]
            .iter()
            .filter_map(|&child| identity(&repos[child]))
            .collect();
        nodes.push(ProjectTreeNodeWire {
            id: id(index),
            name: repo.name.clone(),
            repo: repo.repo.clone(),
            repo_type: repo.repo_type,
            summary: repo.summary.clone(),
            on_machine: repo.on_machine,
            enabled: repo.enabled,
            parent: parents[index].map(id),
            lineage,
            children: children[index].iter().map(|&child| id(child)).collect(),
            // A linked repo that is also a child project is listed once.
            linked_children: repo
                .linked_children
                .iter()
                .filter(|linked| {
                    !linked.repo.as_ref().is_some_and(|repo| {
                        child_identities.contains(repo.identity.as_str())
                    })
                })
                .cloned()
                .collect(),
            in_loop: in_loop.contains(&index),
        });
    }
    Ok(ProjectTreeWire {
        schema_version: PROJECT_TREE_WIRE_SCHEMA_VERSION,
        nodes,
        roots: roots.into_iter().map(id).collect(),
        problems,
    })
}

fn sort_key(repo: &ProjectTreeRepoWire) -> (String, &str, &str) {
    (repo.name.to_lowercase(), &repo.name, &repo.key)
}

fn identity(repo: &ProjectTreeRepoWire) -> Option<&str> {
    repo.repo.as_ref().map(|address| address.identity.as_str())
}

/// Add one record for each parent that no known repo matches.
fn add_stand_ins(repos: &mut Vec<ProjectTreeRepoWire>) {
    let known: BTreeSet<&str> = repos.iter().filter_map(identity).collect();
    let mut missing: BTreeMap<String, ProjectTreeAddressWire> = BTreeMap::new();
    for parent in repos.iter().filter_map(|repo| repo.parent.as_ref()) {
        if known.contains(parent.identity.as_str()) {
            continue;
        }
        missing
            .entry(parent.identity.clone())
            .and_modify(|found| {
                // One repo can have two spellings. Pick the same one each time.
                if parent.address < found.address {
                    *found = parent.clone();
                }
            })
            .or_insert_with(|| parent.clone());
    }
    repos.extend(missing.into_iter().map(|(identity, address)| {
        ProjectTreeRepoWire {
            key: identity,
            name: address.name.clone(),
            repo: Some(address),
            repo_type: None,
            parent: None,
            summary: String::new(),
            on_machine: false,
            enabled: true,
            linked_children: Vec::new(),
            config_error: String::new(),
        }
    }));
}

/// Point each repo at its parent's index. When two projects share the parent's
/// address, prefer one that is on this machine, then one that is enabled.
fn resolve_parents(repos: &[ProjectTreeRepoWire]) -> Vec<Option<usize>> {
    let mut by_identity: BTreeMap<&str, usize> = BTreeMap::new();
    let rank = |index: usize| {
        let repo = &repos[index];
        (!repo.on_machine, !repo.enabled, index)
    };
    for (index, repo) in repos.iter().enumerate() {
        if let Some(identity) = identity(repo) {
            by_identity
                .entry(identity)
                .and_modify(|best| {
                    if rank(index) < rank(*best) {
                        *best = index;
                    }
                })
                .or_insert(index);
        }
    }
    repos
        .iter()
        .map(|repo| {
            let parent = repo.parent.as_ref()?;
            by_identity.get(parent.identity.as_str()).copied()
        })
        .collect()
}

/// Return each loop once, starting from its first repo in name order.
fn find_loops(parents: &[Option<usize>]) -> Vec<Vec<usize>> {
    let mut visited = vec![false; parents.len()];
    let mut loops = Vec::new();
    for start in 0..parents.len() {
        let mut path = Vec::new();
        let mut next = Some(start);
        while let Some(index) = next {
            if visited[index] {
                if let Some(at) = path.iter().position(|&seen| seen == index) {
                    let mut found = path.split_off(at);
                    let first = (0..found.len())
                        .min_by_key(|&position| found[position])
                        .unwrap_or(0);
                    found.rotate_left(first);
                    loops.push(found);
                }
                break;
            }
            visited[index] = true;
            path.push(index);
            next = parents[index];
        }
    }
    loops.sort();
    loops
}

fn infer_stand_in_types(
    repos: &mut [ProjectTreeRepoWire],
    children: &[Vec<usize>],
) {
    for index in 0..repos.len() {
        if !repos[index].on_machine
            && repos[index].repo_type.is_none()
            && children[index]
                .iter()
                .any(|&child| repos[child].repo_type == Some(RepoType::Area))
        {
            repos[index].repo_type = Some(RepoType::Area);
        }
    }
}

/// List what is wrong, errors first, then the remarks.
fn find_problems(
    repos: &[ProjectTreeRepoWire],
    parents: &[Option<usize>],
    loops: &[Vec<usize>],
) -> Vec<ProjectTreeProblemWire> {
    let problem = |kind, severity, indexes: &[usize], message, fix| {
        ProjectTreeProblemWire {
            kind,
            severity,
            repos: indexes.iter().map(|&i| repos[i].key.clone()).collect(),
            message,
            fix,
        }
    };
    let name = |index: usize| repos[index].name.as_str();
    let mut problems = Vec::new();

    for (index, repo) in repos.iter().enumerate() {
        if !repo.config_error.is_empty() {
            problems.push(problem(
                Kind::BadConfig,
                Severity::Error,
                &[index],
                format!("{}: {}", repo.name, repo.config_error),
                format!("Correct sase/sase.yml in {}.", repo.name),
            ));
        }
    }
    for found in loops {
        let (message, fix) = if let [only] = found.as_slice() {
            (
                format!("{} names itself as its parent.", name(*only)),
                format!(
                    "Change or remove `parent` in {}'s sase/sase.yml.",
                    name(*only)
                ),
            )
        } else {
            let path: Vec<&str> = found
                .iter()
                .chain(found.first())
                .map(|&index| name(index))
                .collect();
            (
                format!("These parents form a loop: {}.", path.join(" → ")),
                "Change or remove `parent` in one of their sase/sase.yml files."
                    .to_string(),
            )
        };
        problems.push(problem(
            Kind::Loop,
            Severity::Error,
            found,
            message,
            fix,
        ));
    }
    for (index, parent) in parents.iter().enumerate() {
        let Some(parent) = *parent else { continue };
        if repos[index].repo_type == Some(RepoType::Area)
            && repos[parent].repo_type == Some(RepoType::Project)
        {
            problems.push(problem(
                Kind::AreaUnderProject,
                Severity::Error,
                &[index, parent],
                format!(
                    "{} is an area, but its parent {} is a project.",
                    name(index),
                    name(parent)
                ),
                format!(
                    "Set `repo_type: project` in {}, or give it an area as its \
                     parent.",
                    name(index)
                ),
            ));
        }
    }
    problems.extend(duplicate_addresses(repos).into_iter().map(
        |(address, indexes)| {
            let names: Vec<&str> =
                indexes.iter().map(|&index| name(index)).collect();
            problem(
                Kind::DuplicateAddress,
                Severity::Error,
                &indexes,
                format!("{} share the address {address}.", names.join(", ")),
                "Keep one, and run `sase project disable NAME` for each of the \
                 others."
                    .to_string(),
            )
        },
    ));

    let in_loop: BTreeSet<usize> = loops.iter().flatten().copied().collect();
    for (index, repo) in repos.iter().enumerate() {
        if parents[index].is_none()
            && repo.on_machine
            && repo.enabled
            && repo.repo_type != Some(RepoType::Area)
            && repo.config_error.is_empty()
            && !in_loop.contains(&index)
        {
            problems.push(problem(
                Kind::NoParent,
                Severity::Remark,
                &[index],
                format!("{} has no parent.", repo.name),
                format!(
                    "To give it one, set `parent` in {}'s sase/sase.yml.",
                    repo.name
                ),
            ));
        }
    }
    problems
}

/// Group enabled projects by address. A disabled one is out of use already.
fn duplicate_addresses(
    repos: &[ProjectTreeRepoWire],
) -> Vec<(String, Vec<usize>)> {
    let mut groups: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (index, repo) in repos.iter().enumerate() {
        if let (Some(identity), true) = (identity(repo), repo.enabled) {
            groups.entry(identity).or_default().push(index);
        }
    }
    groups
        .into_values()
        .filter(|indexes| indexes.len() > 1)
        .filter_map(|indexes| {
            let address = repos[indexes[0]].repo.as_ref()?.address.clone();
            Some((address, indexes))
        })
        .collect()
}
