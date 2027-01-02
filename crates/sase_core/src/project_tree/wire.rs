//! Versioned wire contract for the project tree.

use serde::{Deserialize, Serialize};

pub const PROJECT_TREE_WIRE_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectTreeRepoTypeWire {
    Area,
    Project,
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ProjectTreeVisibilityWire {
    Public,
    Private,
    #[default]
    Unknown,
}

/// A repo address that the host's workspace provider has already resolved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTreeAddressWire {
    /// Canonical provider identity. Two addresses are the same repo exactly
    /// when their identities are equal.
    pub identity: String,
    /// What a person types, such as `gh:owner/name`.
    pub address: String,
    /// The repo's own name, used when this machine doesn't have the project.
    pub name: String,
    #[serde(default)]
    pub visibility: ProjectTreeVisibilityWire,
}

/// A repo declared with `relation: child` that isn't a SASE project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTreeLinkedWire {
    pub name: String,
    #[serde(default)]
    pub repo: Option<ProjectTreeAddressWire>,
}

/// What the host knows about one repo.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTreeRepoWire {
    /// Unique, opaque id chosen by the host. Never shown to people.
    pub key: String,
    pub name: String,
    /// Absent when the repo has no readable origin.
    #[serde(default)]
    pub repo: Option<ProjectTreeAddressWire>,
    #[serde(default)]
    pub repo_type: Option<ProjectTreeRepoTypeWire>,
    #[serde(default)]
    pub parent: Option<ProjectTreeAddressWire>,
    #[serde(default)]
    pub summary: String,
    #[serde(default = "default_true")]
    pub on_machine: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub linked_children: Vec<ProjectTreeLinkedWire>,
    /// Why the host couldn't use this repo's settings; empty when it could.
    #[serde(default)]
    pub config_error: String,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTreeInputWire {
    pub schema_version: u32,
    pub repos: Vec<ProjectTreeRepoWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTreeNodeWire {
    /// The repo's input `key`, or the identity of a stand-in parent.
    pub id: String,
    pub name: String,
    pub repo: Option<ProjectTreeAddressWire>,
    /// Inferred for a stand-in: only an area can be the parent of an area.
    pub repo_type: Option<ProjectTreeRepoTypeWire>,
    pub summary: String,
    pub on_machine: bool,
    pub enabled: bool,
    /// Absent for a root and for every repo in a loop.
    pub parent: Option<String>,
    /// Ids from the root down to this repo, which comes last.
    pub lineage: Vec<String>,
    pub children: Vec<String>,
    pub linked_children: Vec<ProjectTreeLinkedWire>,
    pub in_loop: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectTreeProblemKindWire {
    BadConfig,
    Loop,
    AreaUnderProject,
    DuplicateAddress,
    NoParent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectTreeSeverityWire {
    Error,
    /// Worth a mention, but nothing is wrong.
    Remark,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTreeProblemWire {
    pub kind: ProjectTreeProblemKindWire,
    pub severity: ProjectTreeSeverityWire,
    /// Node ids, in the order the message names them.
    pub repos: Vec<String>,
    pub message: String,
    pub fix: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTreeWire {
    pub schema_version: u32,
    /// Every repo after its parent: each root, then everything below it.
    pub nodes: Vec<ProjectTreeNodeWire>,
    pub roots: Vec<String>,
    pub problems: Vec<ProjectTreeProblemWire>,
}
