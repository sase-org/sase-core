//! Versioned request/result wires for clone admission, mirror keys and eviction.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION: u32 = 1;

pub const ADMISSION_REASON_REUSE: &str = "reuse";
pub const ADMISSION_REASON_FLOOR_DISABLED: &str = "floor_disabled";
pub const ADMISSION_REASON_SUFFICIENT_SPACE: &str = "sufficient_space";
pub const ADMISSION_REASON_BELOW_FLOOR: &str = "below_floor";
pub const ADMISSION_REASON_MISSING_READING: &str = "missing_reading";
pub const ADMISSION_REASON_PROBE_ERROR: &str = "probe_error";

pub const STORE_IDENTITY_REMOTE: &str = "remote";
pub const STORE_IDENTITY_LOCAL: &str = "local";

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitObjectStoreKeyRequestWire {
    #[serde(default = "default_policy_schema_version")]
    pub schema_version: u32,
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
pub struct GitMirrorEntryWire {
    pub key: String,
    pub physical_bytes: u64,
    /// Physical bytes with just one link, reclaimable on deletion.
    pub exclusive_bytes: u64,
    /// Unix seconds of last use, if the stamp was observed.
    #[serde(default)]
    pub last_used: Option<u64>,
    pub busy: bool,
    pub contained: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitMirrorEvictionRequestWire {
    #[serde(default = "default_policy_schema_version")]
    pub schema_version: u32,
    /// Current Unix time in seconds.
    pub now: u64,
    /// Zero disables the physical size limit.
    pub cap_bytes: u64,
    /// Zero disables expiry.
    pub idle_ttl_seconds: u64,
    /// Pressure applies only when both free-space readings are supplied.
    #[serde(default)]
    pub available_bytes: Option<u64>,
    #[serde(default)]
    pub target_available_bytes: Option<u64>,
    pub entries: Vec<GitMirrorEntryWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitMirrorEvictionDecisionWire {
    pub key: String,
    pub evict: bool,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GitMirrorEvictionResultWire {
    pub schema_version: u32,
    pub decisions: Vec<GitMirrorEvictionDecisionWire>,
}
