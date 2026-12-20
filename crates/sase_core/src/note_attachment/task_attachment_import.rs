//! Audience policy for verified task mirrors. This purpose admits agent
//! claims as well as host dispatches, independently of trusted image imports.

use serde::{Deserialize, Serialize};

use super::extensions::AttachmentClassWire;
use super::manifest::attachment_sensitive_path_reason;
use super::scanner::{AttachmentScanOutcomeWire, AttachmentScanWire};
use super::zones::is_sase_secret_file;

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskAttachmentImportCallerWire {
    #[default]
    Host,
    Agent,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskAttachmentImportPurposeWire {
    TaskMirror,
    #[default]
    #[serde(other)]
    Unknown,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum TaskAttachmentImportDestinationWire {
    Public,
    Private,
    #[default]
    #[serde(other)]
    Unknown,
}

/// Provenance and verification supplied by the importer for one object.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct TaskAttachmentImportFactsWire {
    pub caller: TaskAttachmentImportCallerWire,
    #[serde(default)]
    pub purpose: TaskAttachmentImportPurposeWire,
    #[serde(default)]
    pub destination: TaskAttachmentImportDestinationWire,
    #[serde(default)]
    pub owner_authorized: bool,
    #[serde(default)]
    pub writer: String,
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
    #[serde(default)]
    pub class: AttachmentClassWire,
    /// Descriptor MIME distinguishes SVG from other verified images.
    #[serde(default)]
    pub mime_type: String,
    /// The bytes passed verification for the expected media class.
    #[serde(default)]
    pub content_verified: bool,
    #[serde(default)]
    pub descriptor_valid: bool,
    #[serde(default)]
    pub unreadable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan: Option<AttachmentScanWire>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskAttachmentImportOutcomeWire {
    Public,
    Private,
    Refuse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskAttachmentImportRuleWire {
    UnknownPurpose,
    UnknownDestination,
    MissingWriter,
    MissingAuthorization,
    SensitivePath,
    ScanHit,
    UnreadableObject,
    InvalidDescriptor,
    UnsupportedMedia,
    UnverifiedContent,
    CleanScanRequired,
    OverCap,
    PrivateDestination,
    ApprovedPublicMirrorImport,
}

impl TaskAttachmentImportRuleWire {
    /// Qualified name for audit records, as in the task-image table.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnknownPurpose => "task_attachment_import_unknown_purpose",
            Self::UnknownDestination => {
                "task_attachment_import_unknown_destination"
            }
            Self::MissingWriter => "task_attachment_import_missing_writer",
            Self::MissingAuthorization => {
                "task_attachment_import_missing_authorization"
            }
            Self::SensitivePath => "task_attachment_import_sensitive_path",
            Self::ScanHit => "task_attachment_import_scan_hit",
            Self::UnreadableObject => {
                "task_attachment_import_unreadable_object"
            }
            Self::InvalidDescriptor => {
                "task_attachment_import_invalid_descriptor"
            }
            Self::UnsupportedMedia => {
                "task_attachment_import_unsupported_media"
            }
            Self::UnverifiedContent => {
                "task_attachment_import_unverified_content"
            }
            Self::CleanScanRequired => {
                "task_attachment_import_clean_scan_required"
            }
            Self::OverCap => "task_attachment_import_over_cap",
            Self::PrivateDestination => {
                "task_attachment_import_private_destination"
            }
            Self::ApprovedPublicMirrorImport => {
                "task_attachment_import_approved_public_mirror_import"
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskAttachmentImportDecisionWire {
    pub outcome: TaskAttachmentImportOutcomeWire,
    pub rule: TaskAttachmentImportRuleWire,
    pub reason: String,
}

fn refuse(
    rule: TaskAttachmentImportRuleWire,
    reason: &'static str,
) -> TaskAttachmentImportDecisionWire {
    TaskAttachmentImportDecisionWire {
        outcome: TaskAttachmentImportOutcomeWire::Refuse,
        rule,
        reason: reason.into(),
    }
}

/// First match wins. A refusal holds the import even if a private store
/// exists. Reasons never expose the source path, scanner evidence or values.
pub fn task_attachment_import_audience_decision(
    facts: &TaskAttachmentImportFactsWire,
) -> TaskAttachmentImportDecisionWire {
    use AttachmentClassWire::{Audio, Image, Pdf, Text, Video};
    use TaskAttachmentImportDestinationWire::{Private, Public, Unknown};
    use TaskAttachmentImportRuleWire as Rule;

    if facts.purpose != TaskAttachmentImportPurposeWire::TaskMirror {
        return refuse(Rule::UnknownPurpose, "unknown purpose");
    }
    if facts.destination == Unknown {
        return refuse(Rule::UnknownDestination, "unknown destination");
    }
    if facts.writer.trim().is_empty() {
        return refuse(Rule::MissingWriter, "missing writer");
    }
    if !facts.owner_authorized
        && (facts.caller == TaskAttachmentImportCallerWire::Host
            || facts.destination == Public)
    {
        return refuse(
            Rule::MissingAuthorization,
            "missing owner authorization",
        );
    }
    if facts.path.as_deref().is_some_and(|path| {
        attachment_sensitive_path_reason(
            path,
            &facts.home,
            &facts.extra_sensitive_patterns,
        )
        .is_some()
            || is_sase_secret_file(path, &facts.sase_home)
    }) {
        return refuse(Rule::SensitivePath, "sensitive path");
    }
    let scan = facts.scan.as_ref().map(|scan| scan.outcome);
    if scan == Some(AttachmentScanOutcomeWire::Hit) {
        return refuse(Rule::ScanHit, "scanner hit");
    }
    if facts.unreadable {
        return refuse(Rule::UnreadableObject, "unreadable object");
    }
    if !facts.descriptor_valid {
        return refuse(
            Rule::InvalidDescriptor,
            "invalid attachment descriptor",
        );
    }
    if !matches!(facts.class, Image | Video | Audio | Pdf | Text) {
        return refuse(Rule::UnsupportedMedia, "unsupported media");
    }
    if !facts.content_verified {
        return refuse(Rule::UnverifiedContent, "content not verified");
    }
    // Without an image MIME we cannot rule out SVG. A skipped binary
    // scan suffices only when the importer can make that distinction.
    let mime = facts.mime_type.trim();
    let needs_scan = facts.class == Text
        || mime.eq_ignore_ascii_case("image/svg+xml")
        || (facts.class == Image && mime.is_empty());
    if needs_scan && scan != Some(AttachmentScanOutcomeWire::Clean) {
        return refuse(Rule::CleanScanRequired, "clean scan required");
    }
    if facts.destination == Public && facts.size_bytes > facts.public_max_bytes
    {
        return refuse(Rule::OverCap, "exceeds public size cap");
    }
    if facts.destination == Private {
        return TaskAttachmentImportDecisionWire {
            outcome: TaskAttachmentImportOutcomeWire::Private,
            rule: Rule::PrivateDestination,
            reason: "destination is private".into(),
        };
    }
    TaskAttachmentImportDecisionWire {
        outcome: TaskAttachmentImportOutcomeWire::Public,
        rule: Rule::ApprovedPublicMirrorImport,
        reason: "verified task mirror with owner authorization".into(),
    }
}
