//! Narrow trusted-host decision for verified Bob task-image imports.
//!
//! A SASE host importing one verified task image with owner authorization
//! asks here; ordinary stdin and vault-media paths keep going through
//! [`super::attachment_audience_decision`], which normally fails them
//! private, and an agent caller can never widen through this table either.
//! Python gathers facts; core decides so every frontend agrees. Missing or
//! unknown facts refuse. Reasons stay generic and never carry a path, a
//! pattern, or a value.

use serde::{Deserialize, Serialize};

use super::extensions::AttachmentClassWire;
use super::manifest::attachment_sensitive_path_reason;
use super::scanner::AttachmentScanOutcomeWire;
use super::scanner::AttachmentScanWire;
use super::zones::is_sase_secret_file;

/// Who is asking to import the task image.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskImageImportCallerWire {
    Host,
    #[default]
    Agent,
}

/// Verified destination for the imported image bytes.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskImageImportDestinationWire {
    Public,
    Private,
    #[default]
    Unknown,
}

/// Policy outcome for one task-image import.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskImageImportOutcomeWire {
    Public,
    Private,
    Refuse,
}

/// First-match rule that produced the outcome.
///
/// Every variant names this table explicitly so a reader can tell a
/// trusted-host import from the generic attachment audience decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskImageImportRuleWire {
    AgentCaller,
    UnknownDestination,
    MissingWriter,
    MissingAuthorization,
    SensitivePath,
    ScanHit,
    UnreadableObject,
    InvalidImage,
    NonImageMedia,
    OverCap,
    PrivateDestination,
    ApprovedPublicImport,
}

impl TaskImageImportRuleWire {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AgentCaller => "task_image_import_agent_caller",
            Self::UnknownDestination => "task_image_import_unknown_destination",
            Self::MissingWriter => "task_image_import_missing_writer",
            Self::MissingAuthorization => {
                "task_image_import_missing_authorization"
            }
            Self::SensitivePath => "task_image_import_sensitive_path",
            Self::ScanHit => "task_image_import_scan_hit",
            Self::UnreadableObject => "task_image_import_unreadable_object",
            Self::InvalidImage => "task_image_import_invalid_image",
            Self::NonImageMedia => "task_image_import_non_image_media",
            Self::OverCap => "task_image_import_over_cap",
            Self::PrivateDestination => "task_image_import_private_destination",
            Self::ApprovedPublicImport => {
                "task_image_import_approved_public_import"
            }
        }
    }
}

/// Facts Python gathers for one trusted-host task-image import.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TaskImageImportFactsWire {
    #[serde(default)]
    pub caller: TaskImageImportCallerWire,
    #[serde(default)]
    pub destination: TaskImageImportDestinationWire,
    /// Owner authorization (the `bob_sase.public_ok` enrollment on the
    /// dispatch host). Required even for private destinations.
    #[serde(default)]
    pub owner_authorized: bool,
    /// Trusted host writer identity (the configured dispatch writer).
    /// Blank means the writer facts are missing.
    #[serde(default)]
    pub writer: String,
    /// Resolved absolute source path, when known. Used only for the
    /// sensitive-path check; never echoed in the reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default)]
    pub home: String,
    #[serde(default)]
    pub sase_home: String,
    #[serde(default)]
    pub extra_sensitive_patterns: Vec<String>,
    pub size_bytes: u64,
    pub public_max_bytes: u64,
    /// Probed media class. An extension alone never proves an image: the
    /// caller must also set `image_probed`.
    #[serde(default)]
    pub class: AttachmentClassWire,
    /// True only when the bytes were probed as an image (magic or decoded
    /// dimensions), not merely named `*.png`.
    #[serde(default)]
    pub image_probed: bool,
    /// True only when the attachment descriptor itself validated (sanitized
    /// name, digest shape, MIME shape, positive dimensions).
    #[serde(default)]
    pub descriptor_valid: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan: Option<AttachmentScanWire>,
    /// True when the source object could not be read at all. A scanner
    /// `skipped` outcome on readable binary image bytes is normal and does
    /// not set this; only an unreadable object does.
    #[serde(default)]
    pub unreadable: bool,
}

/// Decision returned to Python.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskImageImportDecisionWire {
    pub outcome: TaskImageImportOutcomeWire,
    pub rule: TaskImageImportRuleWire,
    pub reason: String,
}

fn decide(
    outcome: TaskImageImportOutcomeWire,
    rule: TaskImageImportRuleWire,
    reason: &str,
) -> TaskImageImportDecisionWire {
    TaskImageImportDecisionWire {
        outcome,
        rule,
        reason: reason.to_string(),
    }
}

fn sensitive_hit(facts: &TaskImageImportFactsWire, path: &str) -> bool {
    if attachment_sensitive_path_reason(
        path,
        &facts.home,
        &facts.extra_sensitive_patterns,
    )
    .is_some()
    {
        return true;
    }
    is_sase_secret_file(path, &facts.sase_home)
}

/// First-match rules for one trusted-host task-image import.
///
/// Never returns a secret value in `reason`. A private destination can only
/// ever use private storage, even with owner authorization and a verified
/// image.
pub fn task_image_import_audience_decision(
    facts: &TaskImageImportFactsWire,
) -> TaskImageImportDecisionWire {
    // Only the trusted host may use this table; an agent caller refuses
    // before any other fact is considered.
    if facts.caller != TaskImageImportCallerWire::Host {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::AgentCaller,
            "agent caller cannot import a task image",
        );
    }

    if facts.destination == TaskImageImportDestinationWire::Unknown {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::UnknownDestination,
            "unknown destination",
        );
    }

    if facts.writer.trim().is_empty() {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::MissingWriter,
            "missing writer",
        );
    }

    if !facts.owner_authorized {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::MissingAuthorization,
            "missing owner authorization",
        );
    }

    if let Some(path) = facts.path.as_deref() {
        if !path.trim().is_empty() && sensitive_hit(facts, path) {
            return decide(
                TaskImageImportOutcomeWire::Refuse,
                TaskImageImportRuleWire::SensitivePath,
                "sensitive path",
            );
        }
    }

    if facts
        .scan
        .as_ref()
        .is_some_and(|scan| scan.outcome == AttachmentScanOutcomeWire::Hit)
    {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::ScanHit,
            "scanner hit",
        );
    }

    // An unreadable object refuses even though a scanner `skipped` outcome
    // on readable binary image bytes is normal and continues below.
    if facts.unreadable {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::UnreadableObject,
            "unreadable object",
        );
    }

    if !facts.descriptor_valid {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::InvalidImage,
            "invalid image descriptor",
        );
    }

    // An extension alone never proves an image; the bytes must probe as one.
    if !facts.image_probed {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::InvalidImage,
            "image not verified",
        );
    }
    if facts.class != AttachmentClassWire::Image {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::NonImageMedia,
            "not image media",
        );
    }

    if facts.destination == TaskImageImportDestinationWire::Public
        && facts.size_bytes > facts.public_max_bytes
    {
        return decide(
            TaskImageImportOutcomeWire::Refuse,
            TaskImageImportRuleWire::OverCap,
            "exceeds public size cap",
        );
    }

    if facts.destination == TaskImageImportDestinationWire::Private {
        return decide(
            TaskImageImportOutcomeWire::Private,
            TaskImageImportRuleWire::PrivateDestination,
            "destination is private",
        );
    }

    decide(
        TaskImageImportOutcomeWire::Public,
        TaskImageImportRuleWire::ApprovedPublicImport,
        "verified task image with owner authorization",
    )
}
