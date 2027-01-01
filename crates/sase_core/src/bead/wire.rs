//! Bead wire records matching `sase_100/src/sase/bead/model.py`.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, FixedOffset, NaiveDate};
use serde::{de, Deserialize, Deserializer, Serialize};
use thiserror::Error;

use super::contribution::{validate_contributions, BeadContributionWire};
use super::works_on::BeadWorksOnWire;
use crate::artifact_ref::normalize_artifact_ref_list;

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StatusWire {
    #[default]
    Open,
    Claimed,
    Ready,
    Snoozed,
    InProgress,
    Closed,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueTypeWire {
    Plan,
    #[default]
    Phase,
    Task,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadTierWire {
    Plan,
    #[default]
    Epic,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadResolutionWire {
    Done,
    Canceled,
    Superseded,
}

impl BeadResolutionWire {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Canceled => "canceled",
            Self::Superseded => "superseded",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PhaseSizeWire {
    Xsmall,
    Small,
    Medium,
    Large,
    Xlarge,
}

impl PhaseSizeWire {
    pub const NAMES: [&'static str; 5] =
        ["xsmall", "small", "medium", "large", "xlarge"];

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Xsmall => "xsmall",
            Self::Small => "small",
            Self::Medium => "medium",
            Self::Large => "large",
            Self::Xlarge => "xlarge",
        }
    }

    pub fn from_name(value: &str) -> Option<Self> {
        match value {
            "xsmall" => Some(Self::Xsmall),
            "small" => Some(Self::Small),
            "medium" => Some(Self::Medium),
            "large" => Some(Self::Large),
            "xlarge" => Some(Self::Xlarge),
            _ => None,
        }
    }
}

/// Schema version for [`BeadReturnWire`].
pub const BEAD_RETURN_WIRE_SCHEMA_VERSION: u64 = 1;

/// Bounds for the bead return record, in Unicode scalar values (`char`s).
pub const BEAD_RETURN_SUMMARY_MAX_CHARS: usize = 160;
pub const BEAD_RETURN_VERIFY_MAX_CHARS: usize = 240;
pub const BEAD_RETURN_EVIDENCE_MAX_REFS: usize = 12;
pub const BEAD_RETURN_EVIDENCE_REF_MAX_CHARS: usize = 200;
pub const BEAD_RETURN_NO_EVIDENCE_MAX_CHARS: usize = 160;

/// Error code for a `done` close refused for a missing return.
pub const BEAD_CLOSE_REQUIRES_RETURN_CODE: &str = "close_requires_return";

/// Error code for a `done` close refused for a missing answer receipt.
pub const BEAD_CLOSE_REQUIRES_ANSWER_CODE: &str = "close_requires_answer";

const BEAD_ANSWER_DIGEST_PREFIX: &str = "sha256:";
const BEAD_ANSWER_DIGEST_HEX_CHARS: usize = 64;

fn default_bead_return_schema_version() -> u64 {
    BEAD_RETURN_WIRE_SCHEMA_VERSION
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadReturnOutcomeWire {
    #[default]
    Done,
    Partial,
    Declined,
}

impl BeadReturnOutcomeWire {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Done => "done",
            Self::Partial => "partial",
            Self::Declined => "declined",
        }
    }

    pub fn from_name(value: &str) -> Option<Self> {
        match value {
            "done" => Some(Self::Done),
            "partial" => Some(Self::Partial),
            "declined" => Some(Self::Declined),
            _ => None,
        }
    }
}

/// The bead return record: what the worker did, how to verify it, and
/// where the evidence lives (or why there is none).
///
/// Stored on the bead as `return` (`return_record` in Rust, since `return`
/// is a keyword). It can be replaced while the bead is open and is
/// immutable once the bead closes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadReturnWire {
    #[serde(default = "default_bead_return_schema_version")]
    pub schema_version: u64,
    pub outcome: BeadReturnOutcomeWire,
    pub summary: String,
    pub verify: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_evidence: Option<String>,
    /// Answer receipt: the `sha256:` digest of an answer kept somewhere
    /// else. It proves the answer exists and never holds its text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_digest: Option<String>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub recorded_by: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub recorded_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<String>,
}

impl BeadReturnWire {
    /// Keep the receipt of the return this one replaces, unless this one
    /// carries its own. A later return (a land agent's, for example) must
    /// not erase the proof that an answer was written.
    pub(crate) fn keep_answer_from(
        &mut self,
        previous: Option<&BeadReturnWire>,
    ) {
        if self.answer_digest.is_none() {
            self.answer_digest =
                previous.and_then(|record| record.answer_digest.clone());
        }
    }

    pub fn validate(&self) -> Result<(), BeadError> {
        if self.schema_version != BEAD_RETURN_WIRE_SCHEMA_VERSION {
            return Err(BeadError::validation(format!(
                "unsupported bead return schema_version {}; expected {}",
                self.schema_version, BEAD_RETURN_WIRE_SCHEMA_VERSION
            )));
        }
        let summary = self.summary.trim();
        if summary.is_empty() {
            return Err(BeadError::validation(
                "bead return summary cannot be empty or blank",
            ));
        }
        if summary.chars().count() > BEAD_RETURN_SUMMARY_MAX_CHARS {
            return Err(BeadError::validation(format!(
                "bead return summary must be at most {} characters: got {}",
                BEAD_RETURN_SUMMARY_MAX_CHARS,
                summary.chars().count()
            )));
        }
        let verify = self.verify.trim();
        if verify.is_empty() {
            return Err(BeadError::validation(
                "bead return verify cannot be empty or blank",
            ));
        }
        if verify.chars().count() > BEAD_RETURN_VERIFY_MAX_CHARS {
            return Err(BeadError::validation(format!(
                "bead return verify must be at most {} characters: got {}",
                BEAD_RETURN_VERIFY_MAX_CHARS,
                verify.chars().count()
            )));
        }
        if self
            .no_evidence
            .as_deref()
            .is_some_and(|value| value.trim().is_empty())
        {
            return Err(BeadError::validation(
                "bead return no_evidence cannot be empty or blank",
            ));
        }
        let has_evidence = !self.evidence.is_empty();
        let has_no_evidence = self.no_evidence.is_some();
        if has_evidence == has_no_evidence {
            return Err(BeadError::validation(
                "bead return needs exactly one of evidence (1-12 refs) or no_evidence (a reason)",
            ));
        }
        if has_evidence {
            if self.evidence.len() > BEAD_RETURN_EVIDENCE_MAX_REFS {
                return Err(BeadError::validation(format!(
                    "bead return evidence must hold at most {} refs: got {}",
                    BEAD_RETURN_EVIDENCE_MAX_REFS,
                    self.evidence.len()
                )));
            }
            for reference in &self.evidence {
                validate_bead_return_ref(reference)?;
            }
        }
        if let Some(reason) = &self.no_evidence {
            let reason = reason.trim();
            if reason.chars().count() > BEAD_RETURN_NO_EVIDENCE_MAX_CHARS {
                return Err(BeadError::validation(format!(
                    "bead return no_evidence must be at most {} characters: got {}",
                    BEAD_RETURN_NO_EVIDENCE_MAX_CHARS,
                    reason.chars().count()
                )));
            }
        }
        if let Some(digest) = &self.answer_digest {
            validate_bead_answer_digest(digest)?;
        }
        if self.recorded_by.trim().is_empty() {
            return Err(BeadError::validation(
                "bead return recorded_by cannot be empty or blank",
            ));
        }
        if self.recorded_at.trim().is_empty() {
            return Err(BeadError::validation(
                "bead return recorded_at cannot be empty or blank",
            ));
        }
        DateTime::parse_from_rfc3339(self.recorded_at.trim()).map_err(
            |error| {
                BeadError::validation(format!(
                    "bead return recorded_at must be an RFC-3339 timestamp: {:?} ({error})",
                    self.recorded_at
                ))
            },
        )?;
        if let Some(run) = &self.run {
            if run.trim().is_empty() {
                return Err(BeadError::validation(
                    "bead return run cannot be empty or blank",
                ));
            }
        }
        Ok(())
    }
}

/// Validate one bead return evidence ref.
///
/// Evidence refs are commit SHAs, SASE refs, or `https://` URLs: no
/// whitespace, each at most 200 characters. The shape check stays
/// deliberately permissive so future ref kinds keep loading.
pub fn validate_bead_return_ref(value: &str) -> Result<(), BeadError> {
    validate_evidence_ref("bead return evidence", value)
}

/// Check one evidence ref's shape. `owner` names the record in errors.
pub(crate) fn validate_evidence_ref(
    owner: &str,
    value: &str,
) -> Result<(), BeadError> {
    if value.is_empty() || value.trim() != value {
        return Err(BeadError::validation(format!(
            "{owner} ref must not be empty or padded with whitespace: {value:?}"
        )));
    }
    if value.chars().any(char::is_whitespace) {
        return Err(BeadError::validation(format!(
            "{owner} ref must not contain whitespace: {value:?}"
        )));
    }
    let len = value.chars().count();
    if len > BEAD_RETURN_EVIDENCE_REF_MAX_CHARS {
        return Err(BeadError::validation(format!(
            "{owner} ref must be at most {BEAD_RETURN_EVIDENCE_REF_MAX_CHARS} characters: got {len}"
        )));
    }
    Ok(())
}

/// Validate an answer receipt: `sha256:` plus 64 lowercase hex digits.
///
/// The exact shape is what keeps an answer's text out of the bead, so the
/// error does not repeat the refused value.
fn validate_bead_answer_digest(value: &str) -> Result<(), BeadError> {
    let is_digest =
        value
            .strip_prefix(BEAD_ANSWER_DIGEST_PREFIX)
            .is_some_and(|hex| {
                hex.len() == BEAD_ANSWER_DIGEST_HEX_CHARS
                    && hex.bytes().all(|byte| {
                        byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
                    })
            });
    if is_digest {
        return Ok(());
    }
    Err(BeadError::validation(format!(
        "bead return answer_digest must be {BEAD_ANSWER_DIGEST_PREFIX} followed by {BEAD_ANSWER_DIGEST_HEX_CHARS} lowercase hex digits; send a digest of the answer, never its text"
    )))
}

/// Teaching error for a `done` close refused for a missing answer receipt.
///
/// Core does not know where answers live, so it points at the command the
/// bead's creator put in the description.
pub fn close_requires_answer_error(bead_id: &str) -> BeadError {
    BeadError {
        kind: BEAD_CLOSE_REQUIRES_ANSWER_CODE.to_string(),
        message: format!(
            "cannot done-close {bead_id} without an answer: {}",
            missing_answer_remedy(bead_id)
        ),
    }
}

/// How to give a bead the answer it requires, or say there is none.
pub(crate) fn missing_answer_remedy(bead_id: &str) -> String {
    format!(
        "run the answer command in its description (`sase bead read {bead_id} -r \"<why>\"`), or if you could not find an answer, record that with `sase bead return {bead_id} --outcome partial|declined --summary <text> --verify <text> [--evidence <ref> ... | --no-evidence <reason>]`"
    )
}

/// Teaching error for a `done` close refused for a missing return.
pub fn close_requires_return_error(bead_id: &str) -> BeadError {
    BeadError {
        kind: BEAD_CLOSE_REQUIRES_RETURN_CODE.to_string(),
        message: format!(
            "cannot done-close {bead_id} without a return: record one with `sase bead return {bead_id} --outcome done|partial|declined --summary <text> --verify <text> [--evidence <ref> ... | --no-evidence <reason>]`"
        ),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{kind}: {message}")]
pub struct BeadError {
    pub kind: String,
    pub message: String,
}

impl BeadError {
    pub fn validation(message: impl Into<String>) -> Self {
        Self {
            kind: "validation".to_string(),
            message: message.into(),
        }
    }

    pub fn io(message: impl Into<String>) -> Self {
        Self {
            kind: "io".to_string(),
            message: message.into(),
        }
    }

    /// A cache fault on the mutation warm path: the cache disappeared or
    /// was invalidated between admission and this read. The runner falls
    /// back to the replay backing before any durable write instead of
    /// failing the mutation. Never constructed after a durable write.
    pub fn cache_fault(message: impl Into<String>) -> Self {
        Self {
            kind: "cache_fault".to_string(),
            message: message.into(),
        }
    }

    pub fn json(message: impl Into<String>) -> Self {
        Self {
            kind: "json".to_string(),
            message: message.into(),
        }
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self {
            kind: "conflict".to_string(),
            message: message.into(),
        }
    }
}

impl From<std::io::Error> for BeadError {
    fn from(error: std::io::Error) -> Self {
        Self::io(error.to_string())
    }
}

impl From<serde_json::Error> for BeadError {
    fn from(error: serde_json::Error) -> Self {
        Self::json(error.to_string())
    }
}

fn empty_string() -> String {
    String::new()
}

fn false_value() -> bool {
    false
}

fn true_value() -> bool {
    true
}

/// Serde skip predicate for fields whose absent wire form means `true`.
fn is_true(value: &bool) -> bool {
    *value
}

/// Serde skip predicate for fields whose absent wire form means `false`.
fn is_false(value: &bool) -> bool {
    !*value
}

/// Read an optional boolean whose absent or `null` form means `true`.
///
/// Every event, JSONL row, and read-model blob written before
/// `expect_commit` existed omits it; those must keep the default commit
/// expectation rather than fail to load or silently opt out.
fn deserialize_bool_default_true<'de, D>(
    deserializer: D,
) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<bool>::deserialize(deserializer)?.unwrap_or(true))
}

fn deserialize_string_default_empty<'de, D>(
    deserializer: D,
) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

pub fn validate_model_value(model: &str) -> Result<(), BeadError> {
    if model.chars().any(char::is_control) {
        return Err(BeadError::validation(
            "model cannot contain control characters",
        ));
    }
    Ok(())
}

/// Bound on a bead creation reason, in Unicode scalar values (`char`s).
///
/// A reason is one or two sentences explaining why the bead was filed, not
/// an essay: file-backed reasons (`@<path>`) stay well under this, while a
/// pasted design doc does not belong here.
pub const CREATION_REASON_MAX_LEN: usize = 2000;

/// Normalize an explicitly supplied bead creation reason.
///
/// `None` is the historical empty-reason state: beads filed before the
/// reason existed, and requests from released clients whose wire predates
/// the field, carry no reason and must keep loading. A supplied reason is
/// trimmed and must be non-blank and within [`CREATION_REASON_MAX_LEN`].
/// Stored issues are not re-validated here so pre-feature rows always load;
/// the creation mutation is the single gate.
pub fn normalize_creation_reason(
    value: Option<&str>,
) -> Result<String, BeadError> {
    let Some(value) = value else {
        return Ok(String::new());
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(BeadError::validation(
            "bead creation_reason cannot be empty or blank",
        ));
    }
    let len = trimmed.chars().count();
    if len > CREATION_REASON_MAX_LEN {
        return Err(BeadError::validation(format!(
            "bead creation_reason must be at most {CREATION_REASON_MAX_LEN} characters: got {len}"
        )));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn deserialize_option_non_empty_string<'de, D>(
    deserializer: D,
) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    Ok(value.filter(|s| !s.is_empty()))
}

pub(crate) fn deserialize_option_phase_size<'de, D>(
    deserializer: D,
) -> Result<Option<PhaseSizeWire>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<String>::deserialize(deserializer)?;
    match value.as_deref() {
        None | Some("") => Ok(None),
        Some(value) => {
            PhaseSizeWire::from_name(value).map(Some).ok_or_else(|| {
                de::Error::unknown_variant(value, &PhaseSizeWire::NAMES)
            })
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DependencyWire {
    pub issue_id: String,
    pub depends_on_id: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub created_at: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub created_by: String,
}

/// One independently attributed corroboration of an existing task bead.
///
/// The collection on [`IssueWire`] is the source of truth for the visible
/// `+N` count.  Keeping the evidence structured and append-only prevents the
/// count from drifting away from the reports that justify it.
///
/// Each entry owns the attachment manifest for its own note text, exactly
/// like a bead note does: `attachments` is empty-omitted so evidence
/// written before attachments existed stays byte-identical.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskPlusOneEvidenceWire {
    pub timestamp: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_since: Option<String>,
    pub reporter: String,
    pub note: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refs: Vec<String>,
    /// Content-addressed attachment descriptors for `note`. Absent (never
    /// `null`) on every evidence written before attachments existed, and
    /// on evidence without attachments, so existing projections stay
    /// byte-identical.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<crate::note_attachment::BeadNoteAttachmentWire>,
}

impl TaskPlusOneEvidenceWire {
    pub fn validate(&self) -> Result<(), BeadError> {
        if self.timestamp.trim().is_empty() {
            return Err(BeadError::validation(
                "task +1 evidence timestamp cannot be empty or blank",
            ));
        }
        if let Some(observed_since) = &self.observed_since {
            parse_task_plus_one_observed_since(observed_since)?;
        }
        if self.reporter.trim().is_empty() {
            return Err(BeadError::validation(
                "task +1 reporter cannot be empty or blank",
            ));
        }
        if self.note.trim().is_empty() {
            return Err(BeadError::validation(
                "task +1 note cannot be empty or blank",
            ));
        }
        let normalized =
            normalize_artifact_ref_list(&self.refs).map_err(|error| {
                BeadError {
                    kind: error.kind,
                    message: error.message,
                }
            })?;
        if normalized != self.refs {
            return Err(BeadError::validation(
                "task +1 evidence refs must be normalized and deduplicated",
            ));
        }
        crate::note_attachment::validate_note_attachment_manifest(
            &self.attachments,
            &self.note,
        )
        .map_err(|error| BeadError::validation(error.to_string()))?;
        Ok(())
    }
}

const LEGACY_NOTE_ID_PREFIX: &str = "__legacy_note__";

/// One timestamped, attributed note in a bead's append-only work log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadNoteWire {
    pub id: String,
    pub timestamp: String,
    pub author: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edited_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub edited_by: Option<String>,
    /// Content-addressed attachment descriptors. Absent (never `null`) on
    /// every note written before attachments existed, and on notes without
    /// attachments, so existing projections stay byte-identical.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<crate::note_attachment::BeadNoteAttachmentWire>,
}

impl BeadNoteWire {
    pub fn validate(&self) -> Result<(), BeadError> {
        if self.id.trim().is_empty() {
            return Err(BeadError::validation(
                "bead note id cannot be empty or blank",
            ));
        }
        if self.timestamp.trim().is_empty() {
            return Err(BeadError::validation(
                "bead note timestamp cannot be empty or blank",
            ));
        }
        if self.author.trim().is_empty() {
            return Err(BeadError::validation(
                "bead note author cannot be empty or blank",
            ));
        }
        if self.text.trim().is_empty() {
            return Err(BeadError::validation(
                "bead note text cannot be empty or blank",
            ));
        }
        match (&self.edited_at, &self.edited_by) {
            (None, None) => {}
            (Some(edited_at), Some(edited_by)) => {
                if edited_at.trim().is_empty() {
                    return Err(BeadError::validation(
                        "bead note edited_at cannot be empty or blank",
                    ));
                }
                if edited_by.trim().is_empty() {
                    return Err(BeadError::validation(
                        "bead note edited_by cannot be empty or blank",
                    ));
                }
            }
            _ => {
                return Err(BeadError::validation(
                    "bead note edited_at and edited_by must both be present or both be absent",
                ));
            }
        }
        if let Err(error) =
            crate::note_attachment::validate_note_attachment_manifest(
                &self.attachments,
                &self.text,
            )
        {
            return Err(BeadError::validation(error.to_string()));
        }
        Ok(())
    }

    pub(crate) fn from_event(
        event_id: &str,
        timestamp: &str,
        actor: &str,
        text: &str,
        attachments: Vec<crate::note_attachment::BeadNoteAttachmentWire>,
    ) -> Option<Self> {
        let text = text.trim();
        if text.is_empty() {
            return None;
        }
        Some(Self {
            id: event_id.to_string(),
            timestamp: note_fallback_value(timestamp),
            author: note_fallback_value(actor),
            text: text.to_string(),
            edited_at: None,
            edited_by: None,
            attachments,
        })
    }
}

pub fn notes_text(notes: &[BeadNoteWire]) -> String {
    notes
        .iter()
        .map(|note| {
            format!(
                "[{} · {}] {}",
                note.timestamp,
                note.author,
                note.text.trim()
            )
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

pub(crate) fn parse_legacy_note_blob(
    text: &str,
    event_id: &str,
    timestamp: &str,
    actor: &str,
) -> Vec<BeadNoteWire> {
    let fallback_timestamp = note_fallback_value(timestamp);
    let fallback_actor = note_fallback_value(actor);
    let mut records = Vec::new();
    let mut current: Option<BeadNoteWire> = None;

    for paragraph in legacy_note_paragraphs(text) {
        if let Some((header_timestamp, header_actor, body)) =
            legacy_note_header(&paragraph)
        {
            if let Some(record) = current.take() {
                records.push(record);
            }
            current = Some(BeadNoteWire {
                id: legacy_note_id(event_id, records.len() + 1),
                timestamp: header_timestamp,
                author: header_actor,
                text: body,
                edited_at: None,
                edited_by: None,
                attachments: Vec::new(),
            });
            continue;
        }

        let paragraph = paragraph.trim();
        if paragraph.is_empty() {
            continue;
        }
        if let Some(record) = current.as_mut() {
            if !record.text.is_empty() {
                record.text.push_str("\n\n");
            }
            record.text.push_str(paragraph);
        } else {
            current = Some(BeadNoteWire {
                id: legacy_note_id(event_id, records.len() + 1),
                timestamp: fallback_timestamp.clone(),
                author: fallback_actor.clone(),
                text: paragraph.to_string(),
                edited_at: None,
                edited_by: None,
                attachments: Vec::new(),
            });
        }
    }

    if let Some(record) = current {
        records.push(record);
    }
    records
}

pub(crate) fn rekey_legacy_note_ids(
    notes: &mut [BeadNoteWire],
    event_id: &str,
) {
    for (index, note) in notes.iter_mut().enumerate() {
        if note.id.starts_with(LEGACY_NOTE_ID_PREFIX) {
            note.id = legacy_note_id(event_id, index + 1);
        }
    }
}

fn legacy_note_id(event_id: &str, index: usize) -> String {
    format!("{event_id}#{index}")
}

fn note_fallback_value(value: &str) -> String {
    let value = value.trim();
    if value.is_empty() {
        "unknown".to_string()
    } else {
        value.to_string()
    }
}

fn legacy_note_paragraphs(text: &str) -> Vec<String> {
    let mut paragraphs = Vec::new();
    let mut current = Vec::new();
    let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
    for line in normalized.lines() {
        if line.trim().is_empty() {
            if !current.is_empty() {
                paragraphs.push(current.join("\n"));
                current.clear();
            }
        } else {
            current.push(line);
        }
    }
    if !current.is_empty() {
        paragraphs.push(current.join("\n"));
    }
    paragraphs
}

fn legacy_note_header(paragraph: &str) -> Option<(String, String, String)> {
    let rest = paragraph.strip_prefix('[')?;
    let (header, body) = rest.split_once("] ")?;
    let (timestamp, actor) = header.split_once(" · ")?;
    DateTime::parse_from_rfc3339(timestamp.trim()).ok()?;
    let actor = actor.trim();
    let body = body.trim();
    if actor.is_empty() || body.is_empty() {
        return None;
    }
    Some((
        timestamp.trim().to_string(),
        actor.to_string(),
        body.to_string(),
    ))
}

pub(crate) fn parse_task_plus_one_observed_since(
    value: &str,
) -> Result<DateTime<FixedOffset>, BeadError> {
    DateTime::parse_from_rfc3339(value.trim()).map_err(|error| {
        BeadError::validation(format!(
            "task +1 evidence observed_since must be an RFC-3339 timestamp with an offset: {value:?} ({error})"
        ))
    })
}

/// Why a close was undone.
///
/// One variant per reducer branch that reopens a bead, so an archived record
/// can say what brought the bead back without the reader having to correlate
/// timestamps against the event log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeadReopenCauseWire {
    PlusOne,
    Open,
    Update,
    EpicPreclaim,
    CompletionFailure,
}

impl BeadReopenCauseWire {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PlusOne => "plus_one",
            Self::Open => "open",
            Self::Update => "update",
            Self::EpicPreclaim => "epic_preclaim",
            Self::CompletionFailure => "completion_failure",
        }
    }
}

/// Stable host identity attached to a close made during an agent run.
///
/// Legacy and human closes omit this record and are never inferred to belong
/// to a run from timestamps or assignees.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadCloseProvenanceWire {
    pub run_id: String,
    pub agent_name: String,
    pub artifact_dir: String,
}

impl BeadCloseProvenanceWire {
    pub fn validate(&self) -> Result<(), BeadError> {
        for (field, value) in [
            ("run_id", &self.run_id),
            ("agent_name", &self.agent_name),
            ("artifact_dir", &self.artifact_dir),
        ] {
            if value.trim().is_empty() {
                return Err(BeadError::validation(format!(
                    "close provenance {field} cannot be empty or blank"
                )));
            }
        }
        Ok(())
    }
}

/// Durable, structured evidence that host completion failed after a close.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadCompletionFailureWire {
    pub close_event_id: String,
    pub run_id: String,
    pub agent_name: String,
    pub artifact_dir: String,
    pub failed_at: String,
    #[serde(default)]
    pub evidence_locations: Vec<String>,
    pub failure_code: String,
}

impl BeadCompletionFailureWire {
    pub fn validate(&self) -> Result<(), BeadError> {
        for (field, value) in [
            ("close_event_id", &self.close_event_id),
            ("run_id", &self.run_id),
            ("agent_name", &self.agent_name),
            ("artifact_dir", &self.artifact_dir),
            ("failure_code", &self.failure_code),
        ] {
            if value.trim().is_empty() {
                return Err(BeadError::validation(format!(
                    "completion failure {field} cannot be empty or blank"
                )));
            }
        }
        DateTime::parse_from_rfc3339(self.failed_at.trim()).map_err(|error| {
            BeadError::validation(format!(
                "completion failure failed_at must be an RFC-3339 timestamp: {:?} ({error})",
                self.failed_at
            ))
        })?;
        if self
            .evidence_locations
            .iter()
            .any(|value| value.trim().is_empty())
        {
            return Err(BeadError::validation(
                "completion failure evidence locations cannot be empty or blank",
            ));
        }
        Ok(())
    }
}

/// One close episode that has since been undone.
///
/// The flat `closed_at` / `close_reason` / `resolution` fields on
/// [`IssueWire`] always describe the *current* close; this record is strictly
/// the past.  Every record carries a `reopened_at`, because a record only
/// comes into existence once the close is undone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadCloseRecordWire {
    pub closed_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<BeadResolutionWire>,
    pub reopened_at: String,
    pub reopened_via: BeadReopenCauseWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reopened_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_provenance: Option<BeadCloseProvenanceWire>,
}

impl BeadCloseRecordWire {
    pub fn validate(&self) -> Result<(), BeadError> {
        if self.closed_at.trim().is_empty() {
            return Err(BeadError::validation(
                "close history closed_at cannot be empty or blank",
            ));
        }
        if self.reopened_at.trim().is_empty() {
            return Err(BeadError::validation(
                "close history reopened_at cannot be empty or blank",
            ));
        }
        if self
            .reopened_by
            .as_ref()
            .is_some_and(|value| value.trim().is_empty())
        {
            return Err(BeadError::validation(
                "close history reopened_by cannot be empty or blank",
            ));
        }
        if self
            .close_event_id
            .as_ref()
            .is_some_and(|value| value.trim().is_empty())
        {
            return Err(BeadError::validation(
                "close history close_event_id cannot be empty or blank",
            ));
        }
        if let Some(provenance) = &self.close_provenance {
            provenance.validate()?;
        }
        Ok(())
    }
}

/// The wake conditions a snoozed task bead is currently waiting on.
///
/// One embedded record, present exactly while the status is `snoozed` and
/// cleared on wake, is deliberate: no flat field can drift out of sync with
/// the status, and `sase bead history` replays the event stream when past
/// snoozes matter, so no separate history list is needed here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadSnoozeWire {
    /// Wake time, ISO-8601 with an offset.
    pub until: String,
    pub snoozed_at: String,
    pub snoozed_by: String,
    /// Absolute total +1 count that wakes the bead early.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plus_one_target: Option<u32>,
    /// +1 count when this snooze started, so surfaces can render progress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plus_one_baseline: Option<u32>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub reason: String,
}

impl BeadSnoozeWire {
    pub fn validate(&self) -> Result<(), BeadError> {
        if self.snoozed_at.trim().is_empty() {
            return Err(BeadError::validation(
                "bead snooze snoozed_at cannot be empty or blank",
            ));
        }
        if self.snoozed_by.trim().is_empty() {
            return Err(BeadError::validation(
                "bead snooze snoozed_by cannot be empty or blank",
            ));
        }
        parse_snooze_timestamp(&self.until, "until")?;
        if let Some(target) = self.plus_one_target {
            let baseline = self.plus_one_baseline.unwrap_or(0);
            if target <= baseline {
                return Err(BeadError::validation(format!(
                    "bead snooze plus_one_target must exceed plus_one_baseline: {target} <= {baseline}"
                )));
            }
        }
        Ok(())
    }

    /// Return the wake time as an absolute instant.
    ///
    /// Validation already rejects an unparsable `until`, so every stored
    /// record answers this; the `Result` keeps decoded-from-disk callers
    /// honest about a record written by something that skipped validation.
    pub fn until_datetime(&self) -> Result<DateTime<FixedOffset>, BeadError> {
        parse_snooze_timestamp(&self.until, "until")
    }
}

/// Parse one snooze timestamp, requiring an explicit UTC offset.
///
/// A snooze is compared against wall-clock time on several surfaces, so an
/// offset-less timestamp is rejected at write time rather than silently
/// meaning different instants to different readers.
pub fn parse_snooze_timestamp(
    value: &str,
    field: &str,
) -> Result<DateTime<FixedOffset>, BeadError> {
    DateTime::parse_from_rfc3339(value.trim()).map_err(|error| {
        BeadError::validation(format!(
            "bead snooze {field} must be an RFC-3339 timestamp with an offset: {value:?} ({error})"
        ))
    })
}

/// Return whether a flag task bead's calendar and release thresholds are both
/// reached.
///
/// Thresholds now live on `task_type_fields` of a `task` bead whose
/// `task_type` is `flag`. Unparseable values are not due.
pub fn flag_thresholds_due(
    remove_by_date: &str,
    remove_by_release: &str,
    today: NaiveDate,
    release: &str,
) -> bool {
    let Ok(remove_by_date) =
        NaiveDate::parse_from_str(remove_by_date.trim(), "%Y-%m-%d")
    else {
        return false;
    };
    let Some(current_release) = release_tuple(release) else {
        return false;
    };
    let Some(remove_by_release) = release_tuple(remove_by_release) else {
        return false;
    };
    today >= remove_by_date && current_release >= remove_by_release
}

fn release_tuple(value: &str) -> Option<(u64, u64, u64)> {
    let core = value.trim().split(['-', '+']).next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next()?.parse().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some((major, minor, patch))
}

const TASK_TYPE_SLUG_MAX_LEN: usize = 32;
const TASK_TYPE_FIELD_NAME_MAX_LEN: usize = 64;

fn validate_task_type_metadata(
    issue_type: &IssueTypeWire,
    task_type: Option<&str>,
    task_type_fields: &BTreeMap<String, String>,
) -> Result<(), BeadError> {
    if *issue_type != IssueTypeWire::Task {
        if task_type.is_some() || !task_type_fields.is_empty() {
            return Err(BeadError::validation(
                "Only task issues can carry task_type metadata",
            ));
        }
        return Ok(());
    }
    if task_type.is_none() && !task_type_fields.is_empty() {
        return Err(BeadError::validation(
            "task_type_fields requires task_type",
        ));
    }
    if let Some(task_type) = task_type {
        validate_snake_case_slug(
            task_type,
            "task_type",
            TASK_TYPE_SLUG_MAX_LEN,
        )?;
    }
    for key in task_type_fields.keys() {
        validate_snake_case_slug(
            key,
            "task_type_fields key",
            TASK_TYPE_FIELD_NAME_MAX_LEN,
        )?;
    }
    Ok(())
}

pub(crate) fn validate_snake_case_slug(
    value: &str,
    what: &str,
    max_len: usize,
) -> Result<(), BeadError> {
    if value.len() <= max_len && is_snake_case_key(value) {
        Ok(())
    } else {
        Err(BeadError::validation(format!(
            "{what} must be a non-empty snake_case slug at most {max_len} characters: {value:?}"
        )))
    }
}

fn is_snake_case_key(value: &str) -> bool {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_lowercase() {
        return false;
    }
    let mut prev_underscore = false;
    for character in chars {
        if character == '_' {
            if prev_underscore {
                return false;
            }
            prev_underscore = true;
        } else if character.is_ascii_lowercase() || character.is_ascii_digit() {
            prev_underscore = false;
        } else {
            return false;
        }
    }
    !prev_underscore
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct IssueWire {
    pub id: String,
    pub title: String,
    pub status: StatusWire,
    pub issue_type: IssueTypeWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<BeadTierWire>,
    #[serde(default, deserialize_with = "deserialize_option_non_empty_string")]
    pub parent_id: Option<String>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub owner: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub assignee: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub created_at: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub created_by: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub updated_at: String,
    #[serde(default, deserialize_with = "deserialize_option_non_empty_string")]
    pub closed_at: Option<String>,
    #[serde(default, deserialize_with = "deserialize_option_non_empty_string")]
    pub close_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_event_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_provenance: Option<BeadCloseProvenanceWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<BeadResolutionWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion_failure: Option<BeadCompletionFailureWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub close_history: Vec<BeadCloseRecordWire>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub description: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<BeadNoteWire>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub design: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<crate::artifact_link::BeadLinkWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub plus_one_evidence: Vec<TaskPlusOneEvidenceWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snooze: Option<BeadSnoozeWire>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub model: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_phase_size"
    )]
    pub size: Option<PhaseSizeWire>,
    /// Whether the agent working this bead is expected to land a commit.
    /// Only an epic plan's `expect_commit: false` phase clears it; absent on
    /// the wire (every pre-feature record) means `true`.
    #[serde(
        default = "true_value",
        skip_serializing_if = "is_true",
        deserialize_with = "deserialize_bool_default_true"
    )]
    pub expect_commit: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_option_non_empty_string"
    )]
    pub task_type: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub task_type_fields: BTreeMap<String, String>,
    #[serde(default = "false_value")]
    pub is_ready_to_work: bool,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub changespec_name: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub changespec_bug_id: String,
    #[serde(
        default = "empty_string",
        skip_serializing_if = "String::is_empty",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub external_ref: String,
    /// Why this bead was filed. Immutable: no update request carries it.
    /// Empty on pre-feature beads; never fabricated from title/description.
    #[serde(
        default = "empty_string",
        skip_serializing_if = "String::is_empty",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub creation_reason: String,
    /// The bead return record, serialized as `return`. Absent until a worker
    /// records one; replaceable while open, immutable once closed.
    #[serde(
        rename = "return",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub return_record: Option<BeadReturnWire>,
    /// What each follower did, one record per agent. Unlike the return, it
    /// can still change after the bead closes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contributions: Vec<BeadContributionWire>,
    /// Close-policy stamp: true when the bead's task type required evidence
    /// at create. Immutable after create; every close path enforces it.
    #[serde(default = "false_value", skip_serializing_if = "is_false")]
    pub close_requires_return: bool,
    /// Close-policy stamp set by the bead's creator: true when a `done`
    /// close needs an answer receipt, or a return that says there is no
    /// answer. Immutable after create; every close path enforces it.
    #[serde(default = "false_value", skip_serializing_if = "is_false")]
    pub close_requires_answer: bool,
    /// Opt-in for closing this task when its delegated plan children settle.
    /// Immutable after create; absent on historical beads.
    #[serde(default = "false_value", skip_serializing_if = "is_false")]
    pub close_on_delegated_child: bool,
    /// The bead this one works on, when it is a run. Immutable after create.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub works_on: Option<BeadWorksOnWire>,
    #[serde(default)]
    pub dependencies: Vec<DependencyWire>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum IssueNotesInput {
    Records(Vec<BeadNoteWire>),
    LegacyText(String),
}

#[derive(Deserialize)]
struct IssueWireRaw {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub status: StatusWire,
    #[serde(default)]
    pub issue_type: IssueTypeWire,
    #[serde(default)]
    pub tier: Option<BeadTierWire>,
    #[serde(default, deserialize_with = "deserialize_option_non_empty_string")]
    pub parent_id: Option<String>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub owner: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub assignee: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub created_at: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub created_by: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub updated_at: String,
    #[serde(default, deserialize_with = "deserialize_option_non_empty_string")]
    pub closed_at: Option<String>,
    #[serde(default, deserialize_with = "deserialize_option_non_empty_string")]
    pub close_reason: Option<String>,
    #[serde(default)]
    pub close_event_id: Option<String>,
    #[serde(default)]
    pub close_provenance: Option<BeadCloseProvenanceWire>,
    #[serde(default)]
    pub resolution: Option<BeadResolutionWire>,
    #[serde(default)]
    pub completion_failure: Option<BeadCompletionFailureWire>,
    #[serde(default)]
    pub close_history: Vec<BeadCloseRecordWire>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub description: String,
    #[serde(default)]
    pub notes: Option<IssueNotesInput>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub design: String,
    #[serde(default)]
    pub refs: Vec<String>,
    #[serde(default)]
    pub links: Vec<crate::artifact_link::BeadLinkWire>,
    #[serde(default)]
    pub plus_one_evidence: Vec<TaskPlusOneEvidenceWire>,
    #[serde(default)]
    pub snooze: Option<BeadSnoozeWire>,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub model: String,
    #[serde(default, deserialize_with = "deserialize_option_phase_size")]
    pub size: Option<PhaseSizeWire>,
    #[serde(
        default = "true_value",
        deserialize_with = "deserialize_bool_default_true"
    )]
    pub expect_commit: bool,
    #[serde(default, deserialize_with = "deserialize_option_non_empty_string")]
    pub task_type: Option<String>,
    #[serde(default)]
    pub task_type_fields: BTreeMap<String, String>,
    #[serde(default = "false_value")]
    pub is_ready_to_work: bool,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub changespec_name: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub changespec_bug_id: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub external_ref: String,
    #[serde(
        default = "empty_string",
        deserialize_with = "deserialize_string_default_empty"
    )]
    pub creation_reason: String,
    #[serde(rename = "return", default)]
    pub return_record: Option<BeadReturnWire>,
    #[serde(default)]
    pub contributions: Vec<BeadContributionWire>,
    #[serde(default = "false_value")]
    pub close_requires_return: bool,
    #[serde(default = "false_value")]
    pub close_requires_answer: bool,
    #[serde(default = "false_value")]
    pub close_on_delegated_child: bool,
    #[serde(default)]
    pub works_on: Option<BeadWorksOnWire>,
    #[serde(default)]
    pub dependencies: Vec<DependencyWire>,
}

impl<'de> Deserialize<'de> for IssueWire {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = IssueWireRaw::deserialize(deserializer)?;
        let notes = match raw.notes {
            Some(IssueNotesInput::Records(notes)) => notes,
            Some(IssueNotesInput::LegacyText(text)) => parse_legacy_note_blob(
                &text,
                LEGACY_NOTE_ID_PREFIX,
                &raw.created_at,
                &raw.created_by,
            ),
            None => Vec::new(),
        };
        Ok(Self {
            id: raw.id,
            title: raw.title,
            status: raw.status,
            issue_type: raw.issue_type,
            tier: raw.tier,
            parent_id: raw.parent_id,
            owner: raw.owner,
            assignee: raw.assignee,
            created_at: raw.created_at,
            created_by: raw.created_by,
            updated_at: raw.updated_at,
            closed_at: raw.closed_at,
            close_reason: raw.close_reason,
            close_event_id: raw.close_event_id,
            close_provenance: raw.close_provenance,
            resolution: raw.resolution,
            completion_failure: raw.completion_failure,
            close_history: raw.close_history,
            description: raw.description,
            notes,
            design: raw.design,
            refs: raw.refs,
            links: raw.links,
            plus_one_evidence: raw.plus_one_evidence,
            snooze: raw.snooze,
            model: raw.model,
            size: raw.size,
            expect_commit: raw.expect_commit,
            task_type: raw.task_type,
            task_type_fields: raw.task_type_fields,
            is_ready_to_work: raw.is_ready_to_work,
            changespec_name: raw.changespec_name,
            changespec_bug_id: raw.changespec_bug_id,
            external_ref: raw.external_ref,
            creation_reason: raw.creation_reason,
            return_record: raw.return_record,
            contributions: raw.contributions,
            close_requires_return: raw.close_requires_return,
            close_requires_answer: raw.close_requires_answer,
            close_on_delegated_child: raw.close_on_delegated_child,
            works_on: raw.works_on,
            dependencies: raw.dependencies,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadSearchMatchWire {
    pub issue: IssueWire,
    pub matched_fields: Vec<String>,
}

impl IssueWire {
    pub fn plus_one_count(&self) -> usize {
        self.plus_one_evidence.len()
    }

    pub fn is_flag_task(&self) -> bool {
        self.issue_type == IssueTypeWire::Task
            && self.task_type.as_deref() == Some("flag")
    }

    pub fn flag_is_due(&self, today: NaiveDate, release: &str) -> bool {
        if !self.is_flag_task() {
            return false;
        }
        let Some(remove_by_date) = self.task_type_fields.get("remove_by_date")
        else {
            return false;
        };
        let Some(remove_by_release) =
            self.task_type_fields.get("remove_by_release")
        else {
            return false;
        };
        flag_thresholds_due(remove_by_date, remove_by_release, today, release)
    }

    pub fn validate(&self) -> Result<(), BeadError> {
        if self.issue_type == IssueTypeWire::Phase && self.parent_id.is_none() {
            return Err(BeadError::validation(
                "Phase issues must have a parent_id",
            ));
        }
        if self.issue_type == IssueTypeWire::Phase && self.tier.is_some() {
            return Err(BeadError::validation(
                "Phase issues cannot carry plan tier metadata",
            ));
        }
        if self.issue_type == IssueTypeWire::Task && self.parent_id.is_some() {
            return Err(BeadError::validation(
                "Task issues cannot have a parent_id",
            ));
        }
        if self.issue_type == IssueTypeWire::Task && self.tier.is_some() {
            return Err(BeadError::validation(
                "Task issues cannot carry plan tier metadata",
            ));
        }
        if self.issue_type != IssueTypeWire::Task && self.works_on.is_some() {
            return Err(BeadError::validation(
                "Only task issues can work on another bead",
            ));
        }
        if self.issue_type != IssueTypeWire::Task
            && !self.plus_one_evidence.is_empty()
        {
            return Err(BeadError::validation(
                "Only task issues can carry +1 evidence",
            ));
        }
        let mut reporters = BTreeSet::new();
        for evidence in &self.plus_one_evidence {
            evidence.validate()?;
            if !reporters.insert(evidence.reporter.as_str()) {
                return Err(BeadError::validation(format!(
                    "duplicate task +1 reporter: {}",
                    evidence.reporter
                )));
            }
        }
        if self.issue_type != IssueTypeWire::Plan && self.is_ready_to_work {
            return Err(BeadError::validation(
                "Only plan issues can be marked is_ready_to_work",
            ));
        }
        if self.issue_type == IssueTypeWire::Plan && self.size.is_some() {
            return Err(BeadError::validation(
                "Only phase and task issues can carry size metadata",
            ));
        }
        if !self.expect_commit && self.issue_type != IssueTypeWire::Phase {
            return Err(BeadError::validation(
                "Only phase issues can opt out of the commit expectation",
            ));
        }
        validate_task_type_metadata(
            &self.issue_type,
            self.task_type.as_deref(),
            &self.task_type_fields,
        )?;
        if self.issue_type != IssueTypeWire::Plan
            && (!self.changespec_name.is_empty()
                || !self.changespec_bug_id.is_empty())
        {
            return Err(BeadError::validation(
                "Only plan issues can carry Patch metadata",
            ));
        }
        if self.status == StatusWire::Ready
            && self.issue_type != IssueTypeWire::Task
        {
            return Err(BeadError::validation(
                "Only task issues can have ready status",
            ));
        }
        if self.status == StatusWire::Snoozed
            && self.issue_type != IssueTypeWire::Task
        {
            return Err(BeadError::validation(
                "Only task issues can have snoozed status",
            ));
        }
        match (&self.status, &self.snooze) {
            (StatusWire::Snoozed, None) => {
                return Err(BeadError::validation(
                    "snoozed issues must carry snooze metadata",
                ));
            }
            (status, Some(_)) if *status != StatusWire::Snoozed => {
                return Err(BeadError::validation(
                    "Only snoozed issues can carry snooze metadata",
                ));
            }
            _ => {}
        }
        if let Some(snooze) = &self.snooze {
            snooze.validate()?;
        }
        if !self.changespec_bug_id.is_empty() && self.changespec_name.is_empty()
        {
            return Err(BeadError::validation(
                "changespec_bug_id requires changespec_name",
            ));
        }
        if self.status != StatusWire::Closed && self.resolution.is_some() {
            return Err(BeadError::validation(
                "Only closed issues can carry resolution metadata",
            ));
        }
        if self
            .close_event_id
            .as_ref()
            .is_some_and(|value| value.trim().is_empty())
        {
            return Err(BeadError::validation(
                "close_event_id cannot be empty or blank",
            ));
        }
        if let Some(provenance) = &self.close_provenance {
            provenance.validate()?;
        }
        if let Some(failure) = &self.completion_failure {
            failure.validate()?;
        }
        for record in &self.close_history {
            record.validate()?;
        }
        for note in &self.notes {
            note.validate()?;
        }
        if let Some(return_record) = &self.return_record {
            return_record.validate()?;
        }
        validate_contributions(&self.contributions)?;
        validate_model_value(&self.model)?;
        Ok(())
    }
}

pub(crate) fn deserialize_valid_issue(
    value: serde_json::Value,
) -> Result<IssueWire, BeadError> {
    let issue: IssueWire = serde_json::from_value(value)?;
    issue.validate()?;
    Ok(issue)
}

pub(crate) fn validate_unique_external_refs(
    issues: &[IssueWire],
) -> Result<(), BeadError> {
    // One hash lookup per issue instead of a linear scan: the old
    // `BTreeSet::find` made this quadratic in the issue count on every load.
    // The first duplicate in slice order still wins, so the error is
    // unchanged.
    let mut owner_by_ref: HashMap<&str, &str> =
        HashMap::with_capacity(issues.len());
    for issue in issues {
        let external_ref = issue.external_ref.trim();
        if external_ref.is_empty() {
            continue;
        }
        if let Some(existing_id) =
            owner_by_ref.insert(external_ref, issue.id.as_str())
        {
            return Err(BeadError::conflict(format!(
                "external_ref {external_ref} already belongs to {existing_id}; cannot also assign it to {}",
                issue.id
            )));
        }
    }
    Ok(())
}

pub(crate) fn invalid_record_error<E: std::fmt::Display>(
    error: E,
) -> de::value::Error {
    de::Error::custom(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn phase(parent_id: Option<&str>) -> IssueWire {
        IssueWire {
            id: "test-1".to_string(),
            title: "A phase".to_string(),
            status: StatusWire::Open,
            issue_type: IssueTypeWire::Phase,
            tier: None,
            parent_id: parent_id.map(str::to_string),
            owner: String::new(),
            assignee: String::new(),
            created_at: String::new(),
            created_by: String::new(),
            updated_at: String::new(),
            closed_at: None,
            close_reason: None,
            close_event_id: None,
            close_provenance: None,
            resolution: None,
            completion_failure: None,
            close_history: Vec::new(),
            description: String::new(),
            notes: Vec::new(),
            design: String::new(),
            refs: Vec::new(),
            links: Vec::new(),
            plus_one_evidence: Vec::new(),
            snooze: None,
            model: String::new(),
            size: None,
            expect_commit: true,
            task_type: None,
            task_type_fields: BTreeMap::new(),
            is_ready_to_work: false,
            changespec_name: String::new(),
            changespec_bug_id: String::new(),
            external_ref: String::new(),
            creation_reason: String::new(),
            return_record: None,
            contributions: Vec::new(),
            close_requires_return: false,
            close_requires_answer: false,
            close_on_delegated_child: false,
            works_on: None,
            dependencies: vec![],
        }
    }

    fn close_record() -> BeadCloseRecordWire {
        BeadCloseRecordWire {
            closed_at: "2026-07-30T09:12:04Z".to_string(),
            close_reason: Some("Not reproducible on main.".to_string()),
            resolution: Some(BeadResolutionWire::Canceled),
            reopened_at: "2026-08-05T17:04:11Z".to_string(),
            reopened_via: BeadReopenCauseWire::PlusOne,
            reopened_by: Some("claude.probe".to_string()),
            close_event_id: None,
            close_provenance: None,
        }
    }

    #[test]
    fn close_history_round_trips_and_stays_absent_when_empty() {
        let mut issue = phase(Some("test-0"));
        assert!(issue.close_history.is_empty());
        let without_history = serde_json::to_value(&issue).unwrap();
        assert!(without_history.get("close_history").is_none());

        issue.close_history.push(close_record());
        issue.validate().unwrap();
        let encoded = serde_json::to_value(&issue).unwrap();
        assert_eq!(
            encoded["close_history"],
            json!([{
                "closed_at": "2026-07-30T09:12:04Z",
                "close_reason": "Not reproducible on main.",
                "resolution": "canceled",
                "reopened_at": "2026-08-05T17:04:11Z",
                "reopened_via": "plus_one",
                "reopened_by": "claude.probe",
            }])
        );
        let decoded: IssueWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, issue);

        // A row written before this change carries no key at all.
        let legacy =
            serde_json::from_value::<IssueWire>(without_history).unwrap();
        assert!(legacy.close_history.is_empty());
    }

    #[test]
    fn close_history_omits_absent_reason_and_resolution() {
        let record = BeadCloseRecordWire {
            close_reason: None,
            resolution: None,
            reopened_via: BeadReopenCauseWire::Open,
            reopened_by: None,
            ..close_record()
        };
        assert_eq!(
            serde_json::to_value(&record).unwrap(),
            json!({
                "closed_at": "2026-07-30T09:12:04Z",
                "reopened_at": "2026-08-05T17:04:11Z",
                "reopened_via": "open",
            })
        );
    }

    #[test]
    fn close_history_validation_rejects_blank_fields() {
        let mut issue = phase(Some("test-0"));

        issue.close_history = vec![BeadCloseRecordWire {
            closed_at: "  ".to_string(),
            ..close_record()
        }];
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("closed_at cannot be empty"));

        issue.close_history = vec![BeadCloseRecordWire {
            reopened_at: String::new(),
            ..close_record()
        }];
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("reopened_at cannot be empty"));

        issue.close_history = vec![BeadCloseRecordWire {
            reopened_by: Some(" ".to_string()),
            ..close_record()
        }];
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("reopened_by cannot be empty"));

        issue.close_history = vec![close_record()];
        issue.validate().unwrap();
    }

    #[test]
    fn close_history_is_allowed_on_every_issue_type() {
        for (issue_type, parent_id, tier) in [
            (IssueTypeWire::Phase, Some("test-0"), None),
            (IssueTypeWire::Plan, None, Some(BeadTierWire::Epic)),
            (IssueTypeWire::Task, None, None),
        ] {
            let mut issue = phase(parent_id);
            issue.issue_type = issue_type.clone();
            issue.parent_id = parent_id.map(str::to_string);
            issue.tier = tier;
            issue.close_history = vec![close_record()];
            issue.validate().unwrap();
        }
    }

    #[test]
    fn phase_requires_parent() {
        let issue = phase(None);
        let error = issue.validate().unwrap_err();
        assert_eq!(error.message, "Phase issues must have a parent_id");
    }

    #[test]
    fn phase_rejects_plan_only_fields() {
        let mut issue = phase(Some("test-0"));
        issue.is_ready_to_work = true;
        assert!(issue.validate().unwrap_err().message.contains("Only plan"));

        issue.is_ready_to_work = false;
        issue.changespec_name = "feature_epic".to_string();
        assert!(issue.validate().unwrap_err().message.contains("Only plan"));
    }

    #[test]
    fn bug_id_requires_changespec_name() {
        let mut issue = phase(Some("test-0"));
        issue.issue_type = IssueTypeWire::Plan;
        issue.parent_id = None;
        issue.changespec_bug_id = "BUG-1".to_string();
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("requires changespec_name"));
    }

    #[test]
    fn legacy_defaults_match_python_jsonl_loader() {
        let issue: IssueWire = serde_json::from_value(json!({
            "id": "legacy-1",
            "title": "Legacy",
            "status": "open",
            "issue_type": "plan",
            "parent_id": null,
            "created_at": null,
            "updated_at": "2026-01-01T00:00:00Z",
            "dependencies": [{
                "issue_id": "legacy-1",
                "depends_on_id": "legacy-0"
            }]
        }))
        .unwrap();

        assert_eq!(issue.created_at, "");
        assert!(!issue.is_ready_to_work);
        assert_eq!(issue.model, "");
        assert_eq!(issue.size, None);
        assert!(issue.plus_one_evidence.is_empty());
        assert_eq!(issue.changespec_name, "");
        assert_eq!(issue.external_ref, "");
        assert_eq!(issue.creation_reason, "");
        assert_eq!(issue.dependencies[0].created_at, "");
    }

    #[test]
    fn external_ref_round_trips_when_non_empty() {
        let mut issue = phase(None);
        issue.issue_type = IssueTypeWire::Task;
        issue.external_ref = "bug:sase#42".to_string();

        let encoded = serde_json::to_value(&issue).unwrap();
        assert_eq!(encoded["external_ref"], "bug:sase#42");

        let decoded: IssueWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.external_ref, "bug:sase#42");
        decoded.validate().unwrap();
    }

    #[test]
    fn creation_reason_round_trips_and_stays_absent_when_empty() {
        let mut issue = phase(Some("test-0"));
        assert!(issue.creation_reason.is_empty());
        let without_reason = serde_json::to_value(&issue).unwrap();
        assert!(without_reason.get("creation_reason").is_none());

        issue.creation_reason =
            "A second agent reproduced dropped retries".to_string();
        issue.validate().unwrap();
        let encoded = serde_json::to_value(&issue).unwrap();
        assert_eq!(
            encoded["creation_reason"],
            "A second agent reproduced dropped retries"
        );
        let decoded: IssueWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, issue);

        // A row written before this change carries no key at all.
        let legacy =
            serde_json::from_value::<IssueWire>(without_reason).unwrap();
        assert!(legacy.creation_reason.is_empty());
        legacy.validate().unwrap();
    }

    #[test]
    fn expect_commit_defaults_true_and_only_the_phase_opt_out_is_written() {
        let mut issue = phase(Some("test-0"));
        assert!(issue.expect_commit);
        let default = serde_json::to_value(&issue).unwrap();
        assert!(default.get("expect_commit").is_none());

        // Every pre-feature record omits the key; a null reads the same.
        let legacy =
            serde_json::from_value::<IssueWire>(default.clone()).unwrap();
        assert!(legacy.expect_commit);
        let mut null = default.clone();
        null["expect_commit"] = json!(null);
        assert!(
            serde_json::from_value::<IssueWire>(null)
                .unwrap()
                .expect_commit
        );
        let mut explicit = default;
        explicit["expect_commit"] = json!(true);
        assert!(
            serde_json::from_value::<IssueWire>(explicit)
                .unwrap()
                .expect_commit
        );

        issue.expect_commit = false;
        issue.validate().unwrap();
        let encoded = serde_json::to_value(&issue).unwrap();
        assert_eq!(encoded["expect_commit"], json!(false));
        let decoded: IssueWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, issue);

        let mut not_bool = serde_json::to_value(&issue).unwrap();
        not_bool["expect_commit"] = json!("false");
        assert!(serde_json::from_value::<IssueWire>(not_bool).is_err());
    }

    #[test]
    fn expect_commit_opt_out_is_rejected_off_phases() {
        let mut plan = phase(None);
        plan.issue_type = IssueTypeWire::Plan;
        plan.expect_commit = false;
        let mut task = phase(None);
        task.issue_type = IssueTypeWire::Task;
        task.size = Some(PhaseSizeWire::Small);
        task.task_type = Some("bug".to_string());
        task.expect_commit = false;
        for issue in [plan, task] {
            assert_eq!(
                issue.validate().unwrap_err().message,
                "Only phase issues can opt out of the commit expectation"
            );
        }
    }

    #[test]
    fn normalize_creation_reason_keeps_history_readable_but_gates_writes() {
        assert_eq!(normalize_creation_reason(None).unwrap(), "");
        assert_eq!(normalize_creation_reason(Some("  why  ")).unwrap(), "why");
        for blank in ["", "   ", "\n\t "] {
            let error = normalize_creation_reason(Some(blank)).unwrap_err();
            assert_eq!(error.kind, "validation");
            assert!(error.message.contains("cannot be empty or blank"));
        }
        let exact = "x".repeat(CREATION_REASON_MAX_LEN);
        assert_eq!(normalize_creation_reason(Some(&exact)).unwrap(), exact);
        let overlong = "y".repeat(CREATION_REASON_MAX_LEN + 1);
        let error = normalize_creation_reason(Some(&overlong)).unwrap_err();
        assert_eq!(error.kind, "validation");
        assert!(error.message.contains("at most 2000 characters"));
    }

    #[test]
    fn task_plus_one_evidence_validates_structure_and_reporter_uniqueness() {
        let mut issue = phase(None);
        issue.issue_type = IssueTypeWire::Task;
        issue.size = Some(PhaseSizeWire::Small);
        issue.plus_one_evidence = vec![TaskPlusOneEvidenceWire {
            timestamp: "2026-01-01T00:00:00Z".to_string(),
            observed_since: None,
            reporter: "agent-a".to_string(),
            note: "reproduced".to_string(),
            refs: vec!["research:202608/repro.md".to_string()],
            attachments: Vec::new(),
        }];
        issue.validate().unwrap();
        assert_eq!(issue.plus_one_count(), 1);

        issue
            .plus_one_evidence
            .push(issue.plus_one_evidence[0].clone());
        assert_eq!(
            issue.validate().unwrap_err().message,
            "duplicate task +1 reporter: agent-a"
        );

        issue.plus_one_evidence.truncate(1);
        issue.plus_one_evidence[0].note = "   ".to_string();
        assert!(issue.validate().unwrap_err().message.contains("note"));

        issue.plus_one_evidence[0].note = "reproduced".to_string();
        issue.plus_one_evidence[0].observed_since =
            Some("not-a-timestamp".to_string());
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("observed_since"));

        issue.plus_one_evidence[0].observed_since = None;
        issue.issue_type = IssueTypeWire::Plan;
        assert_eq!(
            issue.validate().unwrap_err().message,
            "Only task issues can carry +1 evidence"
        );
    }

    #[test]
    fn model_rejects_control_characters() {
        let mut issue = phase(Some("test-0"));
        issue.model = "codex/gpt-5.5\n%tag:bad".to_string();

        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("model cannot contain"));
    }

    #[test]
    fn phase_size_round_trips_all_enum_values_and_rejects_plan_usage() {
        for (size, expected) in [
            (PhaseSizeWire::Xsmall, "xsmall"),
            (PhaseSizeWire::Small, "small"),
            (PhaseSizeWire::Medium, "medium"),
            (PhaseSizeWire::Large, "large"),
            (PhaseSizeWire::Xlarge, "xlarge"),
        ] {
            let mut issue = phase(Some("test-0"));
            issue.size = Some(size.clone());
            issue.validate().unwrap();

            let value = serde_json::to_value(&issue).unwrap();
            assert_eq!(value["size"], expected);
            let round_tripped: IssueWire =
                serde_json::from_value(value).unwrap();
            assert_eq!(round_tripped.size, Some(size));
        }

        let mut issue = phase(Some("test-0"));
        issue.size = Some(PhaseSizeWire::Xlarge);
        issue.issue_type = IssueTypeWire::Plan;
        issue.parent_id = None;
        let error = issue.validate().unwrap_err();
        assert_eq!(
            error.message,
            "Only phase and task issues can carry size metadata"
        );
    }

    #[test]
    fn task_validation_allows_size_and_ready_but_rejects_plan_fields() {
        let mut issue = phase(None);
        issue.issue_type = IssueTypeWire::Task;
        issue.status = StatusWire::Ready;
        issue.size = Some(PhaseSizeWire::Medium);
        issue.validate().unwrap();

        issue.parent_id = Some("test-0".to_string());
        assert_eq!(
            issue.validate().unwrap_err().message,
            "Task issues cannot have a parent_id"
        );
        issue.parent_id = None;
        issue.tier = Some(BeadTierWire::Plan);
        assert_eq!(
            issue.validate().unwrap_err().message,
            "Task issues cannot carry plan tier metadata"
        );
        issue.tier = None;
        issue.is_ready_to_work = true;
        assert_eq!(
            issue.validate().unwrap_err().message,
            "Only plan issues can be marked is_ready_to_work"
        );
        issue.is_ready_to_work = false;
        issue.changespec_name = "not_allowed".to_string();
        assert_eq!(
            issue.validate().unwrap_err().message,
            "Only plan issues can carry Patch metadata"
        );
    }

    #[test]
    fn ready_status_requires_task_type() {
        let mut issue = phase(Some("test-0"));
        issue.status = StatusWire::Ready;

        assert_eq!(
            issue.validate().unwrap_err().message,
            "Only task issues can have ready status"
        );
    }

    fn snoozed_task(snooze: BeadSnoozeWire) -> IssueWire {
        let mut issue = phase(None);
        issue.issue_type = IssueTypeWire::Task;
        issue.status = StatusWire::Snoozed;
        issue.snooze = Some(snooze);
        issue
    }

    fn snooze_record() -> BeadSnoozeWire {
        BeadSnoozeWire {
            until: "2026-08-09T09:00:00-04:00".to_string(),
            snoozed_at: "2026-08-06T09:00:00-04:00".to_string(),
            snoozed_by: "bryanbugyi34@gmail.com".to_string(),
            plus_one_target: None,
            plus_one_baseline: None,
            reason: String::new(),
        }
    }

    #[test]
    fn snoozed_status_round_trips_with_its_record() {
        let issue = snoozed_task(BeadSnoozeWire {
            plus_one_target: Some(3),
            plus_one_baseline: Some(1),
            reason: "waiting on upstream".to_string(),
            ..snooze_record()
        });
        issue.validate().unwrap();

        let value = serde_json::to_value(&issue).unwrap();
        assert_eq!(value["status"], "snoozed");
        assert_eq!(
            value["snooze"],
            json!({
                "until": "2026-08-09T09:00:00-04:00",
                "snoozed_at": "2026-08-06T09:00:00-04:00",
                "snoozed_by": "bryanbugyi34@gmail.com",
                "plus_one_target": 3,
                "plus_one_baseline": 1,
                "reason": "waiting on upstream",
            })
        );
        let round_tripped: IssueWire = serde_json::from_value(value).unwrap();
        assert_eq!(round_tripped, issue);
    }

    #[test]
    fn snooze_key_is_absent_when_the_bead_is_not_snoozed() {
        let issue = phase(Some("test-0"));
        let value = serde_json::to_value(&issue).unwrap();
        assert!(value.get("snooze").is_none());
        let decoded: IssueWire = serde_json::from_value(value).unwrap();
        assert_eq!(decoded.snooze, None);
    }

    #[test]
    fn snoozed_status_requires_a_task_and_a_record() {
        let mut issue = snoozed_task(snooze_record());
        issue.issue_type = IssueTypeWire::Phase;
        issue.parent_id = Some("test-0".to_string());
        assert_eq!(
            issue.validate().unwrap_err().message,
            "Only task issues can have snoozed status"
        );

        let mut issue = snoozed_task(snooze_record());
        issue.snooze = None;
        assert_eq!(
            issue.validate().unwrap_err().message,
            "snoozed issues must carry snooze metadata"
        );
    }

    #[test]
    fn snooze_metadata_requires_snoozed_status() {
        let mut issue = snoozed_task(snooze_record());
        issue.status = StatusWire::Ready;
        assert_eq!(
            issue.validate().unwrap_err().message,
            "Only snoozed issues can carry snooze metadata"
        );
    }

    #[test]
    fn snooze_record_validates_its_own_fields() {
        let issue = snoozed_task(BeadSnoozeWire {
            snoozed_at: "  ".to_string(),
            ..snooze_record()
        });
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("snoozed_at cannot be empty"));

        let issue = snoozed_task(BeadSnoozeWire {
            snoozed_by: String::new(),
            ..snooze_record()
        });
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("snoozed_by cannot be empty"));

        // Offset-less and non-timestamp wake times are both rejected.
        for until in ["2026-08-09T09:00:00", "soon", ""] {
            let issue = snoozed_task(BeadSnoozeWire {
                until: until.to_string(),
                ..snooze_record()
            });
            assert!(issue
                .validate()
                .unwrap_err()
                .message
                .contains("until must be an RFC-3339 timestamp"));
        }

        let issue = snoozed_task(BeadSnoozeWire {
            plus_one_target: Some(2),
            plus_one_baseline: Some(2),
            ..snooze_record()
        });
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("plus_one_target must exceed plus_one_baseline"));

        let issue = snoozed_task(BeadSnoozeWire {
            plus_one_target: Some(1),
            plus_one_baseline: None,
            ..snooze_record()
        });
        issue.validate().unwrap();
        assert_eq!(
            issue.snooze.unwrap().until_datetime().unwrap().to_rfc3339(),
            "2026-08-09T09:00:00-04:00"
        );
    }

    #[test]
    fn claimed_status_round_trips_through_serde() {
        let mut issue = phase(Some("test-0"));
        issue.status = StatusWire::Claimed;

        let value = serde_json::to_value(&issue).unwrap();
        assert_eq!(value["status"], "claimed");
        let round_tripped: IssueWire = serde_json::from_value(value).unwrap();
        assert_eq!(round_tripped.status, StatusWire::Claimed);
    }

    #[test]
    fn empty_phase_size_normalizes_to_none_and_invalid_values_fail() {
        let mut value = serde_json::to_value(phase(Some("test-0"))).unwrap();
        value["size"] = json!("");
        let issue: IssueWire = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(issue.size, None);

        value["size"] = json!("huge");
        let error = serde_json::from_value::<IssueWire>(value).unwrap_err();
        assert!(error.to_string().contains("unknown variant `huge`"));
    }

    #[test]
    fn empty_optional_strings_normalize_to_none() {
        let issue: IssueWire = serde_json::from_value(json!({
            "id": "legacy-1",
            "title": "Legacy",
            "status": "open",
            "issue_type": "plan",
            "parent_id": "",
            "closed_at": "",
            "close_reason": "",
            "created_at": "",
            "updated_at": "",
            "dependencies": []
        }))
        .unwrap();

        assert_eq!(issue.parent_id, None);
        assert_eq!(issue.closed_at, None);
        assert_eq!(issue.close_reason, None);
        assert_eq!(issue.resolution, None);
    }

    #[test]
    fn resolution_round_trips_and_requires_closed_status() {
        for (resolution, expected) in [
            (BeadResolutionWire::Done, "done"),
            (BeadResolutionWire::Canceled, "canceled"),
            (BeadResolutionWire::Superseded, "superseded"),
        ] {
            let mut issue = phase(Some("test-0"));
            issue.status = StatusWire::Closed;
            issue.resolution = Some(resolution.clone());
            issue.validate().unwrap();

            let value = serde_json::to_value(&issue).unwrap();
            assert_eq!(value["resolution"], expected);
            let round_tripped: IssueWire =
                serde_json::from_value(value).unwrap();
            assert_eq!(round_tripped.resolution, Some(resolution));
        }

        let mut issue = phase(Some("test-0"));
        issue.resolution = Some(BeadResolutionWire::Done);
        let error = issue.validate().unwrap_err();
        assert_eq!(
            error.message,
            "Only closed issues can carry resolution metadata"
        );
    }

    fn typed_task(
        task_type: Option<&str>,
        fields: BTreeMap<String, String>,
    ) -> IssueWire {
        let mut issue = phase(None);
        issue.issue_type = IssueTypeWire::Task;
        issue.task_type = task_type.map(str::to_string);
        issue.task_type_fields = fields;
        issue
    }

    #[test]
    fn task_type_round_trips_and_stays_absent_when_empty() {
        let mut fields = BTreeMap::new();
        fields.insert(
            "node_id".to_string(),
            "tests/foo.py::test_bar".to_string(),
        );
        fields.insert("evidence".to_string(), "failed then passed".to_string());
        let issue = typed_task(Some("flake"), fields);
        issue.validate().unwrap();

        let encoded = serde_json::to_value(&issue).unwrap();
        assert_eq!(encoded["task_type"], "flake");
        assert_eq!(
            encoded["task_type_fields"],
            json!({
                "evidence": "failed then passed",
                "node_id": "tests/foo.py::test_bar",
            })
        );
        let decoded: IssueWire = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, issue);

        let untyped = typed_task(None, BTreeMap::new());
        untyped.validate().unwrap();
        let without_type = serde_json::to_value(&untyped).unwrap();
        assert!(without_type.get("task_type").is_none());
        assert!(without_type.get("task_type_fields").is_none());
        let legacy = serde_json::from_value::<IssueWire>(without_type).unwrap();
        assert_eq!(legacy.task_type, None);
        assert!(legacy.task_type_fields.is_empty());
    }

    #[test]
    fn empty_task_type_normalizes_to_none() {
        let mut value =
            serde_json::to_value(typed_task(None, BTreeMap::new())).unwrap();
        value["task_type"] = json!("");
        let issue: IssueWire = serde_json::from_value(value).unwrap();
        assert_eq!(issue.task_type, None);
        issue.validate().unwrap();
    }

    #[test]
    fn task_type_is_rejected_on_non_task_issues() {
        for (issue_type, parent_id, tier) in [
            (IssueTypeWire::Phase, Some("test-0"), None),
            (IssueTypeWire::Plan, None, Some(BeadTierWire::Epic)),
        ] {
            let mut issue = phase(parent_id);
            issue.issue_type = issue_type;
            issue.parent_id = parent_id.map(str::to_string);
            issue.tier = tier;
            issue.task_type = Some("flake".to_string());
            assert_eq!(
                issue.validate().unwrap_err().message,
                "Only task issues can carry task_type metadata"
            );

            issue.task_type = None;
            issue
                .task_type_fields
                .insert("node_id".to_string(), "x".to_string());
            assert_eq!(
                issue.validate().unwrap_err().message,
                "Only task issues can carry task_type metadata"
            );
        }
    }

    #[test]
    fn task_type_fields_require_task_type() {
        let mut fields = BTreeMap::new();
        fields.insert(
            "node_id".to_string(),
            "tests/foo.py::test_bar".to_string(),
        );
        let issue = typed_task(None, fields);
        assert_eq!(
            issue.validate().unwrap_err().message,
            "task_type_fields requires task_type"
        );
    }

    #[test]
    fn task_type_and_field_keys_must_be_bounded_snake_case() {
        let issue = typed_task(Some("Not_Snake"), BTreeMap::new());
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("task_type must be a non-empty snake_case slug"));

        let issue = typed_task(Some(&"a".repeat(33)), BTreeMap::new());
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("at most 32 characters"));

        let issue = typed_task(Some("flake"), BTreeMap::new());
        issue.validate().unwrap();

        let mut fields = BTreeMap::new();
        fields.insert("Node-Id".to_string(), "x".to_string());
        let issue = typed_task(Some("flake"), fields);
        assert!(issue.validate().unwrap_err().message.contains(
            "task_type_fields key must be a non-empty snake_case slug"
        ));

        let mut fields = BTreeMap::new();
        fields.insert("a".repeat(65), "x".to_string());
        let issue = typed_task(Some("flake"), fields);
        assert!(issue
            .validate()
            .unwrap_err()
            .message
            .contains("at most 64 characters"));

        let mut fields = BTreeMap::new();
        fields.insert("node_id".to_string(), String::new());
        typed_task(Some("github"), fields).validate().unwrap();
    }
}
