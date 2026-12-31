use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentNameSourcesRequestWire {
    pub sase_home: PathBuf,
    /// The caller's load_project_alias_map(projects_root) snapshot.
    pub project_aliases: BTreeMap<String, String>,
    /// Top-level keys. Each selected value includes its whole subtree.
    pub fields: Vec<String>,
    /// pathlib changed the order in which it descends sibling subtrees
    /// in 3.13. The binding selects this from the running interpreter.
    #[serde(default)]
    pub pathlib_312: bool,
}

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct AgentNameSourcesWire {
    pub artifacts: Vec<AgentNameArtifactWire>,
    pub bundles: Vec<AgentNameSourceWire>,
    pub walk_errors: Vec<String>,
    /// Counts read_error and unstable sources. Unparsed files still need
    /// the caller's decoder, with a version check after that read.
    pub read_errors: usize,
    pub parsed_files: usize,
    pub reused_files: usize,
    /// Compare with a fresh agent_name_sources_signature before publishing.
    /// None on incomplete walks/reads or unavailable file identity.
    pub signature: Option<String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentNameArtifactWire {
    /// Keep the owner from the directory walk even when an alias maps
    /// the physical artifact directory to a different project.
    pub project_name: String,
    pub workflow_dir: String,
    pub artifact_dir: PathBuf,
    pub meta: AgentNameSourceWire,
    pub done: AgentNameSourceWire,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct AgentNameSourceWire {
    pub path: PathBuf,
    pub version: Option<AgentNameSourceVersionWire>,
    #[serde(flatten)]
    pub state: AgentNameSourceStateWire,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum AgentNameSourceStateWire {
    Missing,
    Object {
        /// Truthiness before projection, for expressions like meta or done.
        nonempty: bool,
        fields: Map<String, Value>,
    },
    NonObject,
    Unparsed,
    ReadError {
        message: String,
    },
    Unstable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentNameSourceVersionWire {
    pub dev: Option<u64>,
    pub ino: Option<u64>,
    pub size: u64,
    pub mtime_ns: Option<i64>,
    pub ctime_ns: Option<i64>,
}
