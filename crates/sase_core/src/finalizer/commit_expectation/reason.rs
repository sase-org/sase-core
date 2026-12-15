//! `NO_COMMIT_REASON` parsing and validation.
//!
//! The reserved output variable carries `<kind>: <detail>`. The kind must be
//! one of [`NoCommitReasonKindWire::ALL`]; the detail must say concretely why
//! no commit was made, so placeholders and very short text are rejected.

use thiserror::Error;

use super::wire::{
    NoCommitReasonCheckWire, NoCommitReasonKindWire, NoCommitReasonWire,
    NO_COMMIT_REASON_MAX_DETAIL_CHARS, NO_COMMIT_REASON_MIN_DETAIL_CHARS,
};

/// Normalized detail texts that never explain anything.
pub const NO_COMMIT_REASON_PLACEHOLDERS: &[&str] = &[
    "-",
    "...",
    "already done",
    "as above",
    "complete",
    "completed",
    "done",
    "fixed",
    "n.a.",
    "n/a",
    "na",
    "nil",
    "no change",
    "no change needed",
    "no changes",
    "no changes needed",
    "no commit",
    "no commit needed",
    "no reason",
    "none",
    "not applicable",
    "nothing",
    "nothing changed",
    "nothing to commit",
    "nothing to do",
    "null",
    "ok",
    "same as above",
    "see above",
    "see below",
    "task complete",
    "task completed",
    "tbd",
    "todo",
    "unknown",
    "work complete",
];

/// Why a raw `NO_COMMIT_REASON` value is not acceptable.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum NoCommitReasonError {
    #[error("NO_COMMIT_REASON is empty; expected '<kind>: <detail>'")]
    Empty,
    #[error(
        "NO_COMMIT_REASON has no ':' separator; expected '<kind>: <detail>'"
    )]
    MissingSeparator,
    #[error(
        "unknown NO_COMMIT_REASON kind {kind:?}; expected one of: {}",
        known_kinds_text()
    )]
    UnknownKind { kind: String },
    #[error(
        "NO_COMMIT_REASON detail {detail:?} is a placeholder; say concretely why no commit was needed"
    )]
    PlaceholderDetail { detail: String },
    #[error(
        "NO_COMMIT_REASON detail is {chars} characters; it needs at least {min}"
    )]
    ShortDetail { chars: usize, min: usize },
    #[error(
        "NO_COMMIT_REASON detail is {chars} characters; keep it to at most {max}"
    )]
    LongDetail { chars: usize, max: usize },
}

impl NoCommitReasonError {
    /// Stable machine-readable error code.
    pub fn code(&self) -> &'static str {
        match self {
            Self::Empty => "empty",
            Self::MissingSeparator => "missing_separator",
            Self::UnknownKind { .. } => "unknown_kind",
            Self::PlaceholderDetail { .. } => "placeholder_detail",
            Self::ShortDetail { .. } => "short_detail",
            Self::LongDetail { .. } => "long_detail",
        }
    }
}

/// Parse and validate a raw `NO_COMMIT_REASON` value.
///
/// The kind is matched case-insensitively, with `-` or spaces accepted for
/// `_`. The detail is trimmed and its whitespace runs collapsed before the
/// placeholder and length checks.
pub fn parse_no_commit_reason(
    raw: &str,
) -> Result<NoCommitReasonWire, NoCommitReasonError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(NoCommitReasonError::Empty);
    }
    let Some((kind_text, detail_text)) = trimmed.split_once(':') else {
        return Err(NoCommitReasonError::MissingSeparator);
    };
    let kind_text = kind_text.trim();
    let kind = NoCommitReasonKindWire::from_name(&normalize_kind(kind_text))
        .ok_or_else(|| NoCommitReasonError::UnknownKind {
            kind: kind_text.to_string(),
        })?;
    let detail = collapse_whitespace(detail_text);
    if is_placeholder_detail(&detail, kind) {
        return Err(NoCommitReasonError::PlaceholderDetail { detail });
    }
    let chars = detail.chars().count();
    if chars < NO_COMMIT_REASON_MIN_DETAIL_CHARS {
        return Err(NoCommitReasonError::ShortDetail {
            chars,
            min: NO_COMMIT_REASON_MIN_DETAIL_CHARS,
        });
    }
    if chars > NO_COMMIT_REASON_MAX_DETAIL_CHARS {
        return Err(NoCommitReasonError::LongDetail {
            chars,
            max: NO_COMMIT_REASON_MAX_DETAIL_CHARS,
        });
    }
    Ok(NoCommitReasonWire { kind, detail })
}

/// Check a raw `NO_COMMIT_REASON` value and report the verdict as a wire.
pub fn check_no_commit_reason(raw: &str) -> NoCommitReasonCheckWire {
    match parse_no_commit_reason(raw) {
        Ok(reason) => NoCommitReasonCheckWire {
            valid: true,
            kind: Some(reason.kind),
            detail: Some(reason.detail),
            error_code: None,
            error: None,
        },
        Err(error) => NoCommitReasonCheckWire {
            valid: false,
            kind: None,
            detail: None,
            error_code: Some(error.code().to_string()),
            error: Some(error.to_string()),
        },
    }
}

fn known_kinds_text() -> String {
    NoCommitReasonKindWire::ALL
        .iter()
        .map(|kind| kind.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

fn normalize_kind(kind: &str) -> String {
    kind.to_ascii_lowercase()
        .chars()
        .map(|ch| if ch == '-' || ch == ' ' { '_' } else { ch })
        .collect()
}

fn collapse_whitespace(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn is_placeholder_detail(detail: &str, kind: NoCommitReasonKindWire) -> bool {
    if detail.is_empty() {
        // An empty detail is reported as too short, not as a placeholder.
        return false;
    }
    if !detail.chars().any(char::is_alphanumeric) {
        return true;
    }
    if detail.starts_with('<') && detail.ends_with('>') {
        // An unfilled template such as `<detail>`.
        return true;
    }
    let normalized = detail
        .trim_matches(|ch: char| {
            ch.is_whitespace()
                || matches!(ch, '.' | '!' | ',' | ';' | ':' | '"' | '\'' | '`')
        })
        .to_lowercase();
    if NO_COMMIT_REASON_PLACEHOLDERS.contains(&normalized.as_str()) {
        return true;
    }
    normalized == kind.as_str() || normalized == kind.as_str().replace('_', " ")
}
