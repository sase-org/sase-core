//! Versioned source-scan wires for a SASE block interior.
//!
//! Offsets are UTF-8 byte indexes into the scanned text. Editor diagnostics
//! also carry UTF-16 [`EditorRange`] values so LSP clients can map them.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::editor::alternation::AlternationScanWire;
use crate::editor::wire::{EditorDiagnostic, EditorRange, MacroAssistEntry};
use crate::macro_catalog::TaskDispatchWire;
use crate::project_tag::ProjectTagTargetWire;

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

/// One step: the text between two step lines, as launch splits it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockSegmentWire {
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
}

/// One `---` step line. A pair that launch reads as frontmatter has none.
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

/// Schema version for [`SaseBlockAnalysisWire`].
pub const SASE_BLOCK_ANALYSIS_WIRE_SCHEMA_VERSION: u32 = 1;

/// Caller-supplied catalogs for [`super::analyze_sase_block`].
///
/// An empty `macros` list is a discovery pass: project refs and syntax
/// facts are still reported, and unknown-macro diagnostics are skipped
/// until the caller supplies the effective project's catalog.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockCatalogsWire {
    #[serde(default)]
    pub project_targets: Vec<ProjectTagTargetWire>,
    #[serde(default)]
    pub macros: Vec<MacroAssistEntry>,
    /// Macro bodies by called name, aliases included. They decide which calls
    /// set the worker's model; without them no call is known to.
    #[serde(default)]
    pub macro_bodies: BTreeMap<String, String>,
}

/// Request dict for the PyO3 `analyze_sase_block` binding.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockAnalyzeRequestWire {
    pub text: String,
    /// Opt in only when the caller can plan and launch task swarms.
    #[serde(default)]
    pub allow_swarms: bool,
    #[serde(default)]
    pub project_targets: Vec<ProjectTagTargetWire>,
    #[serde(default)]
    pub macros: Vec<MacroAssistEntry>,
    /// Macro bodies by called name, aliases included. They decide which calls
    /// set the worker's model; without them no call is known to.
    #[serde(default)]
    pub macro_bodies: BTreeMap<String, String>,
}

impl SaseBlockAnalyzeRequestWire {
    /// Catalog snapshots from this request.
    pub fn catalogs(&self) -> SaseBlockCatalogsWire {
        SaseBlockCatalogsWire {
            project_targets: self.project_targets.clone(),
            macros: self.macros.clone(),
            macro_bodies: self.macro_bodies.clone(),
        }
    }
}

/// Semantic analysis of one SASE block interior.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockAnalysisWire {
    pub schema_version: u32,
    /// Nonblank source steps, including additional steps in known macro bodies.
    /// Counts describe syntax before rendering, static omission or planning.
    #[serde(default)]
    pub step_count: usize,
    /// Outermost multi-branch alternations, including those in known bodies.
    #[serde(default)]
    pub fork_count: usize,
    pub project_refs: Vec<SaseBlockResolvedProjectRefWire>,
    pub macros: Vec<SaseBlockResolvedMacroWire>,
    pub directives: Vec<SaseBlockResolvedDirectiveWire>,
    pub has_command_substitution: bool,
    pub diagnostics: Vec<EditorDiagnostic>,
    /// True when a top-level `%model`/`%m`, or a called macro whose body
    /// holds one, sets the worker's model.
    #[serde(default)]
    pub sets_model: bool,
}

/// One project reference with identity resolution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockResolvedProjectRefWire {
    pub form: SaseBlockProjectFormWire,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow: Option<String>,
    pub target: String,
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
    pub leading: bool,
    pub nested: bool,
    /// Canonical project key when the catalog resolved this ref.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<String>,
    pub resolved: bool,
    pub disabled: bool,
    pub ambiguous: bool,
}

/// One top-level `#` call with catalog facts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockResolvedMacroWire {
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
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_dispatch: Option<TaskDispatchWire>,
    pub is_worker: bool,
    pub is_planning_marker: bool,
    pub is_dispatch: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_requested: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linker_requested: Option<bool>,
    /// True when the called body, or a body it calls, sets the model.
    pub sets_model: bool,
    /// True when the declared dispatch prompt input was not supplied.
    pub prompt_omitted: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_name: Option<String>,
}

/// One top-level `%` directive with role facts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SaseBlockResolvedDirectiveWire {
    pub raw_name: String,
    pub canonical_name: String,
    pub start: usize,
    pub end: usize,
    pub range: EditorRange,
    pub args: Vec<SaseBlockArgWire>,
    pub nested: bool,
    pub is_open: bool,
    pub is_identity: bool,
    pub sets_model: bool,
}
