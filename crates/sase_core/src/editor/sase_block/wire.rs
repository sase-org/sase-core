//! Versioned source-scan wires for a SASE block interior.
//!
//! Offsets are UTF-8 byte indexes into the scanned text. Editor diagnostics
//! also carry UTF-16 [`EditorRange`] values so LSP clients can map them.

use serde::{Deserialize, Serialize};

use crate::editor::alternation::AlternationScanWire;
use crate::editor::wire::{EditorDiagnostic, EditorRange};

/// Schema version for [`SaseBlockScanWire`].
pub const SASE_BLOCK_SCAN_WIRE_SCHEMA_VERSION: u32 = 1;

/// Ordered source scan of one SASE block interior.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockScanWire {
    pub schema_version: u32,
    pub project_refs: Vec<SaseBlockProjectRefWire>,
    pub calls: Vec<SaseBlockCallWire>,
    pub directives: Vec<SaseBlockDirectiveWire>,
    pub segments: Vec<SaseBlockSegmentWire>,
    pub separators: Vec<SaseBlockSeparatorWire>,
    pub alternations: Vec<AlternationScanWire>,
    pub command_substitutions: Vec<SaseBlockCommandSubstitutionWire>,
    pub has_command_substitution: bool,
    pub diagnostics: Vec<EditorDiagnostic>,
}

/// How a project reference was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SaseBlockProjectFormWire {
    PlusTag,
    Workspace,
}

/// One `+project` tag or `#gh:` / `#git:` workspace form.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockProjectRefWire {
    pub form: SaseBlockProjectFormWire,
    /// Tag name without `+`, or the workflow name (`gh`, `git`).
    pub name: String,
    /// Workspace workflow (`gh`, `git`). Absent for `+` tags.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow: Option<String>,
    /// Tag name or workspace target. Unknown targets stay visible.
    pub target: String,
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
    /// True when the ref is the first word of its segment or follows
    /// another leading ref.
    pub leading: bool,
    pub nested: bool,
}

/// Surface syntax of one `#` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SaseBlockCallSyntaxWire {
    None,
    Plus,
    Colon,
    DoubleColon,
    Parenthesized,
    Malformed,
}

/// One top-level or nested `#` macro/workspace-style call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockCallWire {
    pub name: String,
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
    pub name_start: usize,
    pub name_end: usize,
    pub syntax: SaseBlockCallSyntaxWire,
    pub args: Vec<SaseBlockArgWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub framing: Option<SaseBlockFramingWire>,
    pub nested: bool,
    pub is_open: bool,
}

/// One positional or named argument span.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockArgWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub value: String,
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
    /// True when the source is an unresolved `{{ ... }}` Jinja span.
    pub unresolved: bool,
}

/// `::` (or `: `) line-payload span belonging to a call.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockFramingWire {
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
    pub text: String,
}

/// One `%` directive with its canonical name and original alias.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockDirectiveWire {
    pub raw_name: String,
    pub canonical_name: String,
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
    pub args: Vec<SaseBlockArgWire>,
    pub nested: bool,
    pub is_open: bool,
}

/// One fence-aware `---` body range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockSegmentWire {
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
}

/// One raw `---` separator line that is not inside a fence or disabled
/// region.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockSeparatorWire {
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
}

/// One unescaped balanced `$(...)` span.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockCommandSubstitutionWire {
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
    pub command: String,
}
