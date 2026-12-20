//! Versioned request/result wires for clone admission, lenders, store keys,
//! and whole-store retirement.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION: u32 = 1;

/// Whole-store retirement requires this many idle days of positive evidence.
pub const GIT_OBJECT_STORE_RETIREMENT_IDLE_DAYS: u64 = 7;

pub const ADMISSION_REASON_REUSE: &str = "reuse";
pub const ADMISSION_REASON_FLOOR_DISABLED: &str = "floor_disabled";
pub const ADMISSION_REASON_SUFFICIENT_SPACE: &str = "sufficient_space";
pub const ADMISSION_REASON_BELOW_FLOOR: &str = "below_floor";
pub const ADMISSION_REASON_MISSING_READING: &str = "missing_reading";
pub const ADMISSION_REASON_PROBE_ERROR: &str = "probe_error";

pub const LENDER_MODE_NONE: &str = "none";
pub const LENDER_MODE_PRIMARY: &str = "primary_lender";
pub const LENDER_MODE_PROTECTED_STORE: &str = "protected_store";

pub const LENDER_REASON_SHARING_DISABLED: &str = "sharing_disabled";
pub const LENDER_REASON_PRIMARY_WORKSPACE: &str = "primary_workspace";
pub const LENDER_REASON_UNKNOWN_ROLE: &str = "unknown_role";
pub const LENDER_REASON_INELIGIBLE_ROLE: &str = "ineligible_role";
pub const LENDER_REASON_PROTECTED_STORE: &str = "protected_store";
pub const LENDER_REASON_VERIFIED_PRIMARY: &str = "verified_primary";
pub const LENDER_REASON_MISSING_LENDER: &str = "missing_lender";
pub const LENDER_REASON_SELF: &str = "self";
pub const LENDER_REASON_UNTRUSTED_PATH: &str = "untrusted_path";
pub const LENDER_REASON_WORKSPACE_LOCAL: &str = "workspace_local";
pub const LENDER_REASON_SASE_REPOS: &str = "sase_repos_lender";
pub const LENDER_REASON_ALTERNATE_CHAIN: &str = "alternate_chain";
pub const LENDER_REASON_REDIRECTED_OBJECT_DIR: &str = "redirected_object_dir";
pub const LENDER_REASON_INCOMPLETE_EVIDENCE: &str = "incomplete_evidence";
pub const LENDER_REASON_FOREIGN_ALTERNATES: &str = "foreign_alternates";

pub const STORE_IDENTITY_REMOTE: &str = "remote";
pub const STORE_IDENTITY_LOCAL: &str = "local";

pub const RETIRE_REASON_READY: &str = "ready";
pub const RETIRE_REASON_IDLE_WINDOW: &str = "idle_window";
pub const RETIRE_REASON_MANIFEST: &str = "manifest";
pub const RETIRE_REASON_PIN: &str = "pin";
pub const RETIRE_REASON_RESERVATIONS: &str = "reservations";
pub const RETIRE_REASON_INVENTORY: &str = "inventory";
pub const RETIRE_REASON_REFERENCES: &str = "references";
pub const RETIRE_REASON_MISSING_PATH: &str = "missing_path";
pub const RETIRE_REASON_UNCONTAINED: &str = "uncontained";
pub const RETIRE_REASON_BUSY: &str = "busy";
pub const RETIRE_REASON_NEWLY_USED: &str = "newly_used";
pub const RETIRE_REASON_AMBIGUOUS: &str = "ambiguous";
pub const RETIRE_REASON_PRIMARY: &str = "primary";
pub const RETIRE_REASON_FACTS_CHANGED: &str = "facts_changed";
pub const RETIRE_REASON_INCOMPLETE_EVIDENCE: &str = "incomplete_evidence";

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum GitObjectSharingPolicyError {
    #[error(
        "git object sharing policy requires schema_version {expected}, got {actual}"
    )]
    Schema { expected: u32, actual: u32 },
    #[error("{0}")]
    Invalid(String),
}

impl GitObjectSharingPolicyError {
    pub(crate) fn invalid(message: impl Into<String>) -> Self {
        Self::Invalid(message.into())
    }
}

pub(crate) fn require_policy_schema(
    actual: u32,
) -> Result<(), GitObjectSharingPolicyError> {
    if actual == GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION {
        Ok(())
    } else {
        Err(GitObjectSharingPolicyError::Schema {
            expected: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
            actual,
        })
    }
}

fn default_policy_schema_version() -> u32 {
    GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloneAdmissionFilesystemWire {
    pub path: String,
    #[serde(default)]
    pub available_bytes: Option<u64>,
    #[serde(default)]
    pub probe_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CloneAdmissionRequestWire {
    #[serde(default = "default_policy_schema_version")]
    pub schema_version: u32,
    pub floor_bytes: u64,
    #[serde(default)]
    pub is_reuse: bool,
    #[serde(default)]
    pub filesystems: Vec<CloneAdmissionFilesystemWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloneAdmissionDecisionWire {
    pub schema_version: u32,
    pub admitted: bool,
    pub reason: String,
    pub required_bytes: u64,
    #[serde(default)]
    pub destination: Option<String>,
    #[serde(default)]
    pub available_bytes: Option<u64>,
    pub detail: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitObjectLenderCandidateWire {
    #[serde(default)]
    pub checkout_dir: String,
    #[serde(default)]
    pub object_dir: String,
    #[serde(default)]
    pub common_git_dir: String,
    #[serde(default)]
    pub alternates_file: String,
    #[serde(default)]
    pub alternates: Vec<String>,
    #[serde(default)]
    pub alternates_observed: bool,
    #[serde(default)]
    pub checkout_exists: bool,
    #[serde(default)]
    pub object_dir_exists: bool,
    #[serde(default)]
    pub trusted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitObjectLenderRequestWire {
    #[serde(default = "default_policy_schema_version")]
    pub schema_version: u32,
    pub share_git_objects: bool,
    pub workspace_num: i64,
    pub repo_role: String,
    #[serde(default)]
    pub target_checkout_dir: String,
    #[serde(default)]
    pub workspace_root: String,
    #[serde(default)]
    pub managed_checkout_dir: String,
    #[serde(default)]
    pub trusted_roots: Vec<String>,
    #[serde(default)]
    pub sase_repos_roots: Vec<String>,
    #[serde(default)]
    pub primary_under_sase_repos: bool,
    #[serde(default)]
    pub candidate: Option<GitObjectLenderCandidateWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitObjectLenderDecisionWire {
    pub schema_version: u32,
    pub share: bool,
    pub mode: String,
    pub reason: String,
    pub detail: String,
    #[serde(default)]
    pub lender_checkout_dir: Option<String>,
    #[serde(default)]
    pub lender_object_dir: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitObjectStoreKeyRequestWire {
    #[serde(default = "default_policy_schema_version")]
    pub schema_version: u32,
    pub effective_user: String,
    pub host: String,
    pub provider: String,
    #[serde(default)]
    pub remote_urls: Vec<String>,
    #[serde(default)]
    pub remote_host: String,
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub repo: String,
    #[serde(default)]
    pub local_canonical_path: String,
    /// Callers may echo a workspace number; it never participates in the key.
    #[serde(default)]
    pub workspace_num: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitObjectStoreKeyDecisionWire {
    pub schema_version: u32,
    pub key: String,
    pub identity_kind: String,
    pub provider: String,
    pub remote_host: String,
    #[serde(default)]
    pub owner: Option<String>,
    #[serde(default)]
    pub repo: Option<String>,
    pub canonical: String,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitObjectStoreRetirementRequestWire {
    #[serde(default = "default_policy_schema_version")]
    pub schema_version: u32,
    pub idle_days: u64,
    pub manifest_intact: bool,
    #[serde(default)]
    pub pin_link_count: Option<u64>,
    pub has_reservations: bool,
    pub inventory_scan: String,
    pub borrower_references: u64,
    pub store_path_exists: bool,
    pub store_contained: bool,
    pub busy: bool,
    pub newly_used: bool,
    pub ambiguous: bool,
    pub is_primary: bool,
    pub facts_changed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitObjectStoreRetirementDecisionWire {
    pub schema_version: u32,
    pub retire: bool,
    pub reason: String,
    pub detail: String,
}
