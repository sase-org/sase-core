//! Resolve scanned SASE-block syntax against caller-supplied catalogs.

use crate::editor::alternation::AlternationScanWire;
use crate::editor::diagnostics::{
    macro_arg_value_unresolvable, validate_macro_call_args,
};
use crate::editor::macro_args::{
    find_matching_paren_for_args, MacroArgSyntax, ParsedMacroArg,
    ParsedMacroArgName, ParsedMacroCall,
};
use crate::editor::token::DocumentSnapshot;
use crate::editor::wire::{
    directive_snippet_recipes_with_flags, DiagnosticSeverity, EditorDiagnostic,
    EditorRange, MacroAssistEntry,
};
use crate::fenced_code::{scan_directive_owned_fences, CodeDirectiveScanWire};
use crate::macro_catalog::TaskDispatchWire;
use crate::macro_input_types::parse_bool_input;
use crate::project_tag::{
    resolve_project_tag, ProjectTagResolutionWire, ProjectTagTargetWire,
};

use super::model_facts::{
    has_jinja_statement, is_conditional, BlockShape, MacroModelFacts,
    MacroModelIndex,
};
use super::scan::scan_sase_block;
use super::wire::{
    SaseBlockAnalysisWire, SaseBlockAnalyzeRequestWire, SaseBlockArgWire,
    SaseBlockCallSyntaxWire, SaseBlockCallWire, SaseBlockCatalogsWire,
    SaseBlockDirectiveWire, SaseBlockProjectFormWire, SaseBlockProjectRefWire,
    SaseBlockResolvedDirectiveWire, SaseBlockResolvedMacroWire,
    SaseBlockResolvedProjectRefWire, SaseBlockScanWire,
    SASE_BLOCK_ANALYSIS_WIRE_SCHEMA_VERSION,
};

const PLANNING_MARKERS: &[&str] = &["plan", "tale", "epic", "if_so_plan"];
const BOB_WORKFLOW: &str = "bob";
const WORK_TASK_TAG: &str = "work_task_bead";
const IDENTITY_DIRECTIVES: &[&str] = &["id", "clan"];
const MODEL_DIRECTIVES: &[&str] = &["model"];

/// Resolve a SASE block against caller-supplied catalog snapshots.
///
/// Empty `macros` is a discovery pass: project refs and syntax remain
/// visible so the caller can choose the effective project's catalog.
pub fn analyze_sase_block(
    text: &str,
    catalogs: &SaseBlockCatalogsWire,
) -> SaseBlockAnalysisWire {
    analyze_sase_block_with_options(text, catalogs, false)
}

/// Enable swarm syntax only for callers that can handle multi-agent blocks.
pub fn analyze_sase_block_with_options(
    text: &str,
    catalogs: &SaseBlockCatalogsWire,
    allow_swarms: bool,
) -> SaseBlockAnalysisWire {
    let document = DocumentSnapshot::new(text.to_string());
    let scanned = scan_sase_block(text);
    let has_catalog = !catalogs.macros.is_empty();
    let has_targets = !catalogs.project_targets.is_empty();

    let project_refs = scanned
        .project_refs
        .iter()
        .map(|project| {
            resolve_project_ref(project, &catalogs.project_targets, has_targets)
        })
        .collect::<Vec<_>>();
    let mut model_index =
        MacroModelIndex::new(&catalogs.macro_bodies, allow_swarms);
    let (macros, model_facts): (Vec<_>, Vec<_>) = scanned
        .calls
        .iter()
        .filter(|call| !call.nested)
        .map(|call| {
            let facts = model_index.facts(&call.name);
            let resolved = resolve_macro(
                call,
                &catalogs.macros,
                has_catalog,
                facts.sets_model,
            );
            (resolved, facts)
        })
        .unzip();
    let directives = scanned
        .directives
        .iter()
        .filter(|directive| !directive.nested)
        .map(resolve_directive)
        .collect::<Vec<_>>();

    let sets_model = directives.iter().any(|directive| directive.sets_model)
        || macros.iter().any(|macro_call| macro_call.sets_model);

    let mut shape = BlockShape::from_scan(text, &scanned);
    let mut has_other_agents = shape.is_swarm();
    for (call, facts) in macros.iter().zip(&model_facts) {
        has_other_agents |= !call.is_dispatch && facts.shape.is_swarm();
        shape.include_call(facts.shape);
    }
    let mut diagnostics = Vec::new();
    push_project_diagnostics(&mut diagnostics, &project_refs, has_targets);
    push_macro_diagnostics(
        &mut diagnostics,
        &document,
        &macros,
        &model_facts,
        &catalogs.macros,
        allow_swarms,
    );
    push_directive_diagnostics(
        &mut diagnostics,
        &document,
        text,
        &scanned.directives,
        allow_swarms,
    );
    push_owner_diagnostics(
        &mut diagnostics,
        &macros,
        allow_swarms && has_other_agents,
    );
    if allow_swarms || !is_conditional(text, &scanned) {
        push_model_diagnostics(
            &mut diagnostics,
            &directives,
            &macros,
            &model_facts,
            text,
            allow_swarms.then_some(&scanned),
        );
    }
    if !allow_swarms {
        push_fan_out_diagnostics(&mut diagnostics, &document, text, &scanned);
    }
    diagnostics.extend(scanned.diagnostics);
    diagnostics.sort_by_key(|diagnostic| {
        (
            diagnostic.range.start.line,
            diagnostic.range.start.character,
            diagnostic.code.clone(),
        )
    });

    SaseBlockAnalysisWire {
        schema_version: SASE_BLOCK_ANALYSIS_WIRE_SCHEMA_VERSION,
        step_count: shape.step_count,
        fork_count: shape.fork_count,
        project_refs,
        macros,
        directives,
        has_command_substitution: scanned.has_command_substitution,
        diagnostics,
        sets_model,
    }
}

/// Analyze from the PyO3 request dict shape.
pub fn analyze_sase_block_request(
    request: &SaseBlockAnalyzeRequestWire,
) -> SaseBlockAnalysisWire {
    analyze_sase_block_with_options(
        &request.text,
        &request.catalogs(),
        request.allow_swarms,
    )
}

fn resolve_project_ref(
    project: &SaseBlockProjectRefWire,
    targets: &[ProjectTagTargetWire],
    has_targets: bool,
) -> SaseBlockResolvedProjectRefWire {
    let mut resolved = SaseBlockResolvedProjectRefWire {
        form: project.form,
        name: project.name.clone(),
        workflow: project.workflow.clone(),
        target: project.target.clone(),
        start: project.start,
        end: project.end,
        range: project.range,
        leading: project.leading,
        nested: project.nested,
        identity: None,
        resolved: false,
        disabled: false,
        ambiguous: false,
    };
    if !has_targets {
        resolved.identity = Some(raw_identity(project));
        return resolved;
    }
    match lookup_project(project, targets) {
        ProjectTagResolutionWire::Resolved { target_index } => {
            if let Some(target) = targets.get(target_index) {
                resolved.identity = Some(target.key.clone());
                resolved.resolved = true;
                resolved.disabled = target.state.as_deref() == Some("disabled");
            }
        }
        ProjectTagResolutionWire::Ambiguous { .. } => {
            resolved.ambiguous = true;
            resolved.identity = Some(raw_identity(project));
        }
        ProjectTagResolutionWire::Unknown { .. } => {
            resolved.identity = Some(raw_identity(project));
        }
    }
    resolved
}

fn lookup_project(
    project: &SaseBlockProjectRefWire,
    targets: &[ProjectTagTargetWire],
) -> ProjectTagResolutionWire {
    match project.form {
        SaseBlockProjectFormWire::PlusTag => {
            resolve_project_tag(&project.target, targets)
        }
        SaseBlockProjectFormWire::Workspace => {
            let Some(workflow) = project.workflow.as_deref() else {
                return ProjectTagResolutionWire::Unknown {
                    suggestions: Vec::new(),
                };
            };
            resolve_workspace_form(workflow, &project.target, targets)
        }
    }
}

fn resolve_workspace_form(
    workflow: &str,
    target: &str,
    targets: &[ProjectTagTargetWire],
) -> ProjectTagResolutionWire {
    let exact = matching_workspace(workflow, target, targets, false);
    if exact.len() == 1 {
        return ProjectTagResolutionWire::Resolved {
            target_index: exact[0],
        };
    }
    if exact.len() > 1 {
        return ProjectTagResolutionWire::Ambiguous { candidates: exact };
    }
    let folded = matching_workspace(workflow, target, targets, true);
    if folded.len() == 1 {
        return ProjectTagResolutionWire::Resolved {
            target_index: folded[0],
        };
    }
    if folded.len() > 1 {
        return ProjectTagResolutionWire::Ambiguous { candidates: folded };
    }
    ProjectTagResolutionWire::Unknown {
        suggestions: Vec::new(),
    }
}

fn matching_workspace(
    workflow: &str,
    target: &str,
    targets: &[ProjectTagTargetWire],
    fold_case: bool,
) -> Vec<usize> {
    let needle = if fold_case {
        target.to_lowercase()
    } else {
        target.to_string()
    };
    let workflow_needle = if fold_case {
        workflow.to_lowercase()
    } else {
        workflow.to_string()
    };
    targets
        .iter()
        .enumerate()
        .filter(|(_, candidate)| {
            let Some(kind) = candidate.workflow_type.as_deref() else {
                return false;
            };
            let kind_ok = if fold_case {
                kind.to_lowercase() == workflow_needle
            } else {
                kind == workflow
            };
            if !kind_ok {
                return false;
            }
            std::iter::once(candidate.key.as_str())
                .chain(std::iter::once(candidate.name.as_str()))
                .chain(candidate.aliases.iter().map(String::as_str))
                .any(|spelling| {
                    if fold_case {
                        spelling.to_lowercase() == needle
                    } else {
                        spelling == target
                    }
                })
        })
        .map(|(index, _)| index)
        .collect()
}

fn raw_identity(project: &SaseBlockProjectRefWire) -> String {
    match project.form {
        SaseBlockProjectFormWire::PlusTag => {
            format!("+:{}", project.target.to_lowercase())
        }
        SaseBlockProjectFormWire::Workspace => format!(
            "{}:{}",
            project.workflow.as_deref().unwrap_or("").to_lowercase(),
            project.target.to_lowercase()
        ),
    }
}

fn resolve_macro(
    call: &SaseBlockCallWire,
    catalog: &[MacroAssistEntry],
    has_catalog: bool,
    sets_model: bool,
) -> SaseBlockResolvedMacroWire {
    let entry = catalog.iter().find(|entry| entry.name == call.name);
    let is_planning_marker = PLANNING_MARKERS.contains(&call.name.as_str());
    let is_worker = is_worker(entry, &call.name, has_catalog);
    let task_dispatch = entry.and_then(|entry| entry.task_dispatch.clone());
    let is_dispatch = task_dispatch.is_some();
    let tags = entry.map(|entry| entry.tags.clone()).unwrap_or_default();
    let (plan_requested, linker_requested, prompt_omitted) = match entry {
        Some(entry) => dispatch_facts(call, entry, task_dispatch.as_ref()),
        None => (None, None, true),
    };
    SaseBlockResolvedMacroWire {
        name: call.name.clone(),
        start: call.start,
        end: call.end,
        range: call.range,
        name_start: call.name_start,
        name_end: call.name_end,
        syntax: call.syntax,
        args: call.args.clone(),
        framing: call.framing.clone(),
        nested: call.nested,
        is_open: call.is_open,
        tags,
        task_dispatch,
        is_worker,
        is_planning_marker,
        is_dispatch,
        plan_requested: if is_planning_marker {
            Some(true)
        } else {
            plan_requested
        },
        linker_requested,
        sets_model,
        prompt_omitted,
        resolved_name: entry
            .filter(|_| has_catalog)
            .map(|entry| entry.name.clone()),
    }
}

fn is_worker(
    entry: Option<&MacroAssistEntry>,
    name: &str,
    has_catalog: bool,
) -> bool {
    if name == BOB_WORKFLOW {
        if !has_catalog {
            return true;
        }
        return entry.is_some();
    }
    entry.is_some_and(|entry| entry.tags.iter().any(|tag| tag == WORK_TASK_TAG))
}

fn dispatch_facts(
    call: &SaseBlockCallWire,
    entry: &MacroAssistEntry,
    dispatch: Option<&TaskDispatchWire>,
) -> (Option<bool>, Option<bool>, bool) {
    let Some(dispatch) = dispatch else {
        return (None, None, true);
    };
    let prompt_omitted = supplied_arg(call, entry, &dispatch.prompt_input)
        .is_none()
        && !framing_supplies_input(call, entry, &dispatch.prompt_input);
    let plan_requested = infer_bool_arg(call, entry, &dispatch.plan_arg);
    let linker_flags = dispatch
        .linker_args
        .iter()
        .map(|name| infer_bool_arg(call, entry, name))
        .collect::<Vec<_>>();
    let linker_requested = combine_bool_flags(&linker_flags);
    (plan_requested, linker_requested, prompt_omitted)
}

fn combine_bool_flags(flags: &[Option<bool>]) -> Option<bool> {
    if flags.contains(&Some(true)) {
        return Some(true);
    }
    if flags.contains(&None) {
        return None;
    }
    Some(false)
}

fn infer_bool_arg(
    call: &SaseBlockCallWire,
    entry: &MacroAssistEntry,
    name: &str,
) -> Option<bool> {
    match supplied_arg(call, entry, name) {
        Some(arg) => {
            if macro_arg_value_unresolvable(&arg.value) {
                None
            } else {
                parse_bool_input(strip_quotes(&arg.value))
            }
        }
        None => entry
            .inputs
            .iter()
            .find(|input| input.name == name)
            .and_then(|input| input.default_display.as_deref())
            .and_then(|raw| {
                if raw == "null" {
                    Some(false)
                } else {
                    parse_bool_input(raw)
                }
            })
            .or(Some(false)),
    }
}

fn strip_quotes(value: &str) -> &str {
    let bytes = value.as_bytes();
    if bytes.len() >= 2
        && matches!(
            (bytes[0], bytes[bytes.len() - 1]),
            (b'"', b'"') | (b'\'', b'\'')
        )
    {
        &value[1..value.len() - 1]
    } else {
        value
    }
}

fn supplied_arg<'a>(
    call: &'a SaseBlockCallWire,
    entry: &MacroAssistEntry,
    name: &str,
) -> Option<&'a SaseBlockArgWire> {
    if let Some(named) = call
        .args
        .iter()
        .find(|arg| arg.name.as_deref() == Some(name))
    {
        return Some(named);
    }
    let mut positional = 0usize;
    for arg in &call.args {
        if arg.name.is_some() {
            continue;
        }
        let input = entry
            .inputs
            .iter()
            .filter(|input| !input.keyword_only)
            .nth(positional);
        positional += 1;
        if input.is_some_and(|input| input.name == name) {
            return Some(arg);
        }
    }
    None
}

fn framing_supplies_input(
    call: &SaseBlockCallWire,
    entry: &MacroAssistEntry,
    name: &str,
) -> bool {
    if call.framing.is_none() {
        return false;
    }
    let positional = call.args.iter().filter(|arg| arg.name.is_none()).count();
    entry
        .inputs
        .iter()
        .filter(|input| !input.keyword_only)
        .nth(positional)
        .is_some_and(|input| input.name == name)
}

fn resolve_directive(
    directive: &SaseBlockDirectiveWire,
) -> SaseBlockResolvedDirectiveWire {
    let canonical = directive.canonical_name.as_str();
    SaseBlockResolvedDirectiveWire {
        raw_name: directive.raw_name.clone(),
        canonical_name: directive.canonical_name.clone(),
        start: directive.start,
        end: directive.end,
        range: directive.range,
        args: directive.args.clone(),
        nested: directive.nested,
        is_open: directive.is_open,
        is_identity: IDENTITY_DIRECTIVES.contains(&canonical),
        sets_model: MODEL_DIRECTIVES.contains(&canonical),
    }
}

fn push_project_diagnostics(
    diagnostics: &mut Vec<EditorDiagnostic>,
    projects: &[SaseBlockResolvedProjectRefWire],
    has_targets: bool,
) {
    let top_level = projects
        .iter()
        .filter(|project| !project.nested)
        .collect::<Vec<_>>();
    let mut identities = Vec::new();
    for project in &top_level {
        let identity = project
            .identity
            .clone()
            .unwrap_or_else(|| format!("raw:{}", project.target));
        if !identities.contains(&identity) {
            identities.push(identity);
        }
    }
    if identities.len() > 1 {
        if let Some(project) = top_level.first() {
            diagnostics.push(EditorDiagnostic::new(
                project.range,
                DiagnosticSeverity::Error,
                "multiple_projects_in_sase_block",
                "This SASE block names more than one project. Use a single leading `+project` override.",
            ));
        }
    }
    let leading = top_level
        .iter()
        .filter(|project| project.leading)
        .collect::<Vec<_>>();
    for project in leading.iter().skip(1) {
        diagnostics.push(EditorDiagnostic::new(
            project.range,
            DiagnosticSeverity::Error,
            "multiple_leading_overrides",
            "A SASE block may have at most one leading project override.",
        ));
    }
    for project in top_level {
        if !project.leading {
            diagnostics.push(EditorDiagnostic::new(
                project.range,
                DiagnosticSeverity::Error,
                "misplaced_project_override",
                "Project overrides must be the leading `+project` (or workspace) of the block.",
            ));
        }
        if !has_targets {
            continue;
        }
        if project.ambiguous {
            diagnostics.push(EditorDiagnostic::new(
                project.range,
                DiagnosticSeverity::Error,
                "ambiguous_project_override",
                format!(
                    "Project `{}` matches more than one catalog target.",
                    display_project(project)
                ),
            ));
        } else if project.disabled {
            diagnostics.push(EditorDiagnostic::new(
                project.range,
                DiagnosticSeverity::Error,
                "disabled_project_override",
                format!(
                    "Project `{}` is disabled and cannot override routing.",
                    display_project(project)
                ),
            ));
        } else if !project.resolved {
            diagnostics.push(EditorDiagnostic::new(
                project.range,
                DiagnosticSeverity::Error,
                "unresolved_project_override",
                format!("Unknown project `{}`.", display_project(project)),
            ));
        }
    }
}

fn display_project(project: &SaseBlockResolvedProjectRefWire) -> String {
    match project.form {
        SaseBlockProjectFormWire::PlusTag => format!("+{}", project.target),
        SaseBlockProjectFormWire::Workspace => format!(
            "#{}:{}",
            project.workflow.as_deref().unwrap_or(""),
            project.target
        ),
    }
}

fn push_macro_diagnostics(
    diagnostics: &mut Vec<EditorDiagnostic>,
    document: &DocumentSnapshot,
    macros: &[SaseBlockResolvedMacroWire],
    model_facts: &[MacroModelFacts],
    catalog: &[MacroAssistEntry],
    allow_swarms: bool,
) {
    if catalog.is_empty() {
        return;
    }
    for (macro_call, facts) in macros.iter().zip(model_facts) {
        let known = PLANNING_MARKERS.contains(&macro_call.name.as_str())
            || macro_call.resolved_name.is_some();
        if !known {
            diagnostics.push(EditorDiagnostic::new(
                macro_call.range,
                DiagnosticSeverity::Warning,
                "unknown_macro",
                format!("Unknown macro `{}`", macro_call.name),
            ));
            continue;
        }
        let Some(entry) =
            catalog.iter().find(|entry| entry.name == macro_call.name)
        else {
            continue;
        };
        if !allow_swarms
            && facts.shape.is_swarm()
            && entry.task_dispatch.is_none()
        {
            diagnostics.push(EditorDiagnostic::new(
                macro_call.range,
                DiagnosticSeverity::Error,
                "missing_task_dispatch",
                format!(
                    "Macro `{}` expands to more than one agent but has no `task_dispatch` declaration. Use a declared swarm or add `task_dispatch` before running it in a SASE block.",
                    macro_call.name
                ),
            ));
        }
        for &reason in &facts.restrictions {
            // Declared swarms manage their own identity and clan. Legacy
            // callers only reserved identity directives in the block itself.
            if reason == BlockRestriction::Identity
                && (entry.task_dispatch.is_some() || !allow_swarms)
            {
                continue;
            }
            diagnostics.push(reason.diagnostic(
                macro_call.range,
                Some(&macro_call.name),
                allow_swarms,
            ));
        }
        if matches!(macro_call.syntax, SaseBlockCallSyntaxWire::Malformed)
            || macro_call.is_open
        {
            continue;
        }
        let relaxed = entry_for_validation(entry);
        let parsed = parsed_call(macro_call);
        for validation in validate_macro_call_args(&relaxed, &parsed) {
            let Some(range) = document
                .byte_range_to_range(validation.span.0, validation.span.1)
            else {
                continue;
            };
            diagnostics.push(EditorDiagnostic {
                range,
                severity: validation.severity,
                code: validation.code.to_string(),
                message: validation.message,
                data: None,
            });
        }
    }
}

fn entry_for_validation(entry: &MacroAssistEntry) -> MacroAssistEntry {
    let Some(dispatch) = &entry.task_dispatch else {
        return entry.clone();
    };
    let mut relaxed = entry.clone();
    for input in &mut relaxed.inputs {
        if input.name == dispatch.prompt_input {
            input.required = false;
        }
    }
    relaxed
}

fn parsed_call(call: &SaseBlockResolvedMacroWire) -> ParsedMacroCall {
    let mut args: Vec<ParsedMacroArg> = call
        .args
        .iter()
        .map(|arg| ParsedMacroArg {
            name: arg.name.as_ref().map(|name| ParsedMacroArgName {
                value: name.clone(),
                // The wire carries only the value span, so name diagnostics
                // fall back to it where a distinct name span is unavailable.
                span: (arg.start, arg.end),
            }),
            value: arg.value.clone(),
            value_span: (arg.start, arg.end),
        })
        .collect();
    if let Some(framing) = &call.framing {
        args.push(ParsedMacroArg {
            name: None,
            value: framing.text.clone(),
            value_span: (framing.start, framing.end),
        });
    }
    ParsedMacroCall {
        name: call.name.clone(),
        name_span: (call.name_start, call.name_end),
        args,
        syntax: match call.syntax {
            SaseBlockCallSyntaxWire::None => MacroArgSyntax::None,
            SaseBlockCallSyntaxWire::Plus => MacroArgSyntax::Plus,
            SaseBlockCallSyntaxWire::Colon => MacroArgSyntax::Colon,
            SaseBlockCallSyntaxWire::DoubleColon => {
                MacroArgSyntax::DoubleColonText
            }
            SaseBlockCallSyntaxWire::Parenthesized => {
                MacroArgSyntax::Parenthesized
            }
            SaseBlockCallSyntaxWire::Malformed => MacroArgSyntax::Malformed,
        },
        is_open: call.is_open,
        malformed_span: matches!(
            call.syntax,
            SaseBlockCallSyntaxWire::Malformed
        )
        .then_some((call.start, call.end)),
    }
}

/// Whether a `%if` or `%proc` token has directive-like punctuation rather
/// than appearing as bare prose (such as `"%if is plain text"` or
/// `"stop un-admitted %if/%proc units"`).
fn is_directive_like_typed_token(
    text: &str,
    start: usize,
    raw_name: &str,
) -> bool {
    let suffix_start = start + 1 + raw_name.len();
    let Some(after_name) = text.get(suffix_start..) else {
        return false;
    };
    after_name.starts_with('(')
        || after_name.starts_with('+')
        || after_name.starts_with("::")
        || (after_name.starts_with(':')
            && after_name[1..]
                .chars()
                .next()
                .is_some_and(|ch| !ch.is_whitespace()))
}

/// Whether a `%if` directive uses the legal static `%if(should_run=...)`
/// form rather than a script guard (`%if::`) or another unsupported form.
fn is_static_if_directive(
    text: &str,
    start: usize,
    raw_name: &str,
    args: &[SaseBlockArgWire],
    is_open: bool,
) -> bool {
    let suffix_start = start + 1 + raw_name.len();
    let Some(after_name) = text.get(suffix_start..) else {
        return false;
    };
    if !after_name.starts_with('(') {
        return false;
    }
    if is_open {
        return args.is_empty()
            || args
                .iter()
                .all(|arg| arg.name.as_deref() == Some("should_run"));
    }
    let Some(close_idx) = find_matching_paren_for_args(text, suffix_start)
    else {
        return false;
    };
    if text
        .get(close_idx + 1..)
        .is_some_and(|tail| tail.starts_with(':'))
    {
        return false;
    }
    args.len() == 1 && args[0].name.as_deref() == Some("should_run")
}

/// Shared by top-level directives and the recursive macro body scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum BlockRestriction {
    Identity,
    Repeat,
    Dispatch,
    ScriptIf,
    Proc,
}

impl BlockRestriction {
    fn diagnostic(
        self,
        range: EditorRange,
        caller: Option<&str>,
        allow_swarms: bool,
    ) -> EditorDiagnostic {
        let (code, message) = match self {
            Self::Identity if allow_swarms => (
                "user_identity_directive",
                "SASE manages the clan and session. Name a step with `%id:name` only.",
            ),
            Self::Identity => (
                "user_identity_directive",
                "SASE manages agent identities. Remove identity directives from the SASE block.",
            ),
            Self::Repeat => (
                "unsupported_repeat_directive",
                "Remove `%repeat` from the SASE block or run it through `sase run`.",
            ),
            Self::Dispatch => (
                "unsupported_dispatch_directive",
                "Remove `%dispatch` to run locally or use `sase run` for remote launches.",
            ),
            Self::ScriptIf => (
                "unsupported_if_directive",
                "Script guard `%if::` is not supported in a SASE block. Use `%if(should_run=...)` for static omission or run `%if::` through `sase run`.",
            ),
            Self::Proc => (
                "unsupported_proc_directive",
                "The `%proc` directive is not supported in a SASE block. Run commands inside an agent prompt or use `sase run` instead.",
            ),
        };
        let message = match caller {
            Some(name) => format!(
                "Macro `#{name}` uses a restricted directive. {message}"
            ),
            None => message.to_owned(),
        };
        EditorDiagnostic::new(range, DiagnosticSeverity::Error, code, message)
    }
}

pub(super) fn restriction(
    text: &str,
    directive: &SaseBlockDirectiveWire,
    allow_swarms: bool,
) -> Option<BlockRestriction> {
    match directive.canonical_name.as_str() {
        "id" if allow_swarms
            && matches!(&directive.args[..], [arg] if arg.name.is_none() && !arg.value.trim().is_empty()) =>
        {
            None
        }
        "id" | "clan" => Some(BlockRestriction::Identity),
        "repeat" => Some(BlockRestriction::Repeat),
        "dispatch" => Some(BlockRestriction::Dispatch),
        "if" | "proc"
            if !is_directive_like_typed_token(
                text,
                directive.start,
                &directive.raw_name,
            ) =>
        {
            None
        }
        "proc" => Some(BlockRestriction::Proc),
        "if" if !is_static_if_directive(
            text,
            directive.start,
            &directive.raw_name,
            &directive.args,
            directive.is_open,
        ) =>
        {
            Some(BlockRestriction::ScriptIf)
        }
        _ => None,
    }
}

/// Whether a SASE block that holds `text` is refused for a directive in it.
pub fn sase_block_refuses(text: &str) -> bool {
    scan_sase_block(text)
        .directives
        .iter()
        .any(|directive| restriction(text, directive, true).is_some())
}

/// Whether a SASE block refuses every documented form of `%name`.
///
/// An editor leaves such a directive out of a recipe's `%` menu. `%if` stays,
/// because `%if(should_run=...)` works.
pub fn sase_block_refuses_directive(name: &str) -> bool {
    let recipes = directive_snippet_recipes_with_flags(name, &[]);
    !recipes.is_empty()
        && recipes
            .iter()
            .all(|recipe| sase_block_refuses(&recipe.plain_text))
}

fn typed_directive_range(
    document: &DocumentSnapshot,
    text: &str,
    directive: &SaseBlockDirectiveWire,
    owned_fences: &CodeDirectiveScanWire,
) -> EditorRange {
    if let Some(owned) = owned_fences.directives.iter().find(|entry| {
        entry.name == directive.canonical_name
            && entry.span[0] <= directive.start
            && directive.start < entry.span[1]
    }) {
        if let Some(range) =
            document.byte_range_to_range(owned.span[0], owned.span[1])
        {
            return range;
        }
    }
    let suffix_start = directive.start + 1 + directive.raw_name.len();
    if let Some(after_name) = text.get(suffix_start..) {
        if after_name.starts_with("::") {
            if let Some(range) =
                document.byte_range_to_range(directive.start, suffix_start + 2)
            {
                return range;
            }
        } else if after_name.starts_with('(') {
            if let Some(close_idx) =
                find_matching_paren_for_args(text, suffix_start)
            {
                let end = if text
                    .get(close_idx + 1..)
                    .is_some_and(|tail| tail.starts_with("::"))
                {
                    close_idx + 3
                } else {
                    close_idx + 1
                };
                if let Some(range) =
                    document.byte_range_to_range(directive.start, end)
                {
                    return range;
                }
            }
        }
    }
    directive.range
}

fn push_directive_diagnostics(
    diagnostics: &mut Vec<EditorDiagnostic>,
    document: &DocumentSnapshot,
    text: &str,
    directives: &[SaseBlockDirectiveWire],
    allow_swarms: bool,
) {
    let needs_fence_scan = directives.iter().any(|directive| {
        matches!(directive.canonical_name.as_str(), "if" | "proc")
    });
    let owned_fences = if needs_fence_scan {
        scan_directive_owned_fences(text)
    } else {
        CodeDirectiveScanWire {
            schema_version: 1,
            directives: Vec::new(),
            diagnostics: Vec::new(),
        }
    };
    for directive in directives.iter().filter(|d| !d.nested) {
        if crate::editor::canonical_directive_name(&directive.raw_name)
            .is_none()
        {
            diagnostics.push(EditorDiagnostic::new(
                directive.range,
                DiagnosticSeverity::Information,
                "unknown_directive",
                format!("Unknown directive `%{}`", directive.raw_name),
            ));
        }
        if let Some(reason) = restriction(text, directive, allow_swarms) {
            let range = match reason {
                BlockRestriction::ScriptIf | BlockRestriction::Proc => {
                    typed_directive_range(
                        document,
                        text,
                        directive,
                        &owned_fences,
                    )
                }
                _ => directive.range,
            };
            diagnostics.push(reason.diagnostic(range, None, allow_swarms));
        }
    }
}

fn push_owner_diagnostics(
    diagnostics: &mut Vec<EditorDiagnostic>,
    macros: &[SaseBlockResolvedMacroWire],
    has_other_agents: bool,
) {
    let workers = macros
        .iter()
        .filter(|macro_call| macro_call.is_worker)
        .collect::<Vec<_>>();
    if workers.len() > 1 {
        if let Some(second) = workers.get(1) {
            diagnostics.push(EditorDiagnostic::new(
                second.range,
                DiagnosticSeverity::Error,
                "competing_workers",
                "This SASE block names more than one work entrypoint.",
            ));
        }
    }
    let dispatches = macros
        .iter()
        .filter(|macro_call| macro_call.is_dispatch)
        .collect::<Vec<_>>();
    if let Some(dispatch) = dispatches.first() {
        if has_other_agents || dispatches.len() > 1 {
            diagnostics.push(EditorDiagnostic::new(
                dispatch.range,
                DiagnosticSeverity::Error,
                "competing_workers",
                "A declared swarm already has an owner. Run it in its own SASE block.",
            ));
        }
    }
    if !dispatches.is_empty() && !workers.is_empty() {
        if let Some(worker) = workers.first() {
            diagnostics.push(EditorDiagnostic::new(
                worker.range,
                DiagnosticSeverity::Error,
                "competing_workers",
                "A declared swarm cannot share a SASE block with an explicit worker.",
            ));
        }
    }
    let planners = macros
        .iter()
        .filter(|macro_call| macro_call.is_planning_marker)
        .collect::<Vec<_>>();
    if !dispatches.is_empty() {
        if let Some(planner) = planners.first() {
            diagnostics.push(EditorDiagnostic::new(
                planner.range,
                DiagnosticSeverity::Error,
                "planner_with_dispatch_macro",
                format!(
                    "A separate `#{}` cannot combine with a dispatch macro. Pass `plan=true` on the declared swarm instead.",
                    planner.name
                ),
            ));
        }
    }
}

/// Report the first conflicting setter in each step. Legacy callers still
/// check a single worker for the entire block.
fn push_model_diagnostics(
    diagnostics: &mut Vec<EditorDiagnostic>,
    directives: &[SaseBlockResolvedDirectiveWire],
    macros: &[SaseBlockResolvedMacroWire],
    model_facts: &[MacroModelFacts],
    text: &str,
    swarm: Option<&SaseBlockScanWire>,
) {
    let mut setters = directives
        .iter()
        .filter(|directive| directive.sets_model)
        .map(|directive| (directive.start, directive.range, 1, false))
        .chain(macros.iter().zip(model_facts).map(|(macro_call, facts)| {
            (
                macro_call.start,
                macro_call.range,
                facts.certain_setters,
                facts.member_conflict,
            )
        }))
        // Launch drops a call in frontmatter along with the text around it.
        .filter(|(start, ..)| {
            swarm.is_none_or(|scan| scan.segments[0].start <= *start)
        })
        .collect::<Vec<_>>();
    setters.sort_by_key(|(start, ..)| *start);
    let step_at = |start| {
        swarm.map_or(0, |scan| {
            scan.separators
                .partition_point(|separator| separator.end <= start)
        })
    };
    for step in setters.chunk_by(|a, b| step_at(a.0) == step_at(b.0)) {
        if let Some(scan) = swarm {
            let segment = &scan.segments[step_at(step[0].0)];
            if has_jinja_statement(&text[segment.start..segment.end]) {
                continue;
            }
        }
        let mut previous = Vec::new();
        for &(start, range, count, member_conflict) in step {
            if count == 0 && !member_conflict {
                continue;
            }
            // A setter outside a fork is shared. Setters in different
            // branches of the same fork never reach the same worker.
            let conflict = previous.iter().any(|&earlier| {
                swarm.is_none_or(|scan| {
                    same_variant(&scan.alternations, earlier, start)
                })
            });
            if count == 1 && !member_conflict && !conflict {
                previous.push(start);
                continue;
            }
            diagnostics.push(EditorDiagnostic::new(
                range,
                DiagnosticSeverity::Error,
                "multiple_models_in_sase_block",
                "This SASE block sets one worker's model twice. Keep one `%model` directive or one model-setting macro.",
            ));
            break;
        }
    }
}

fn same_variant(
    alternations: &[AlternationScanWire],
    earlier: usize,
    later: usize,
) -> bool {
    !alternations.iter().any(|alt| {
        alt.opener_end <= earlier
            && alt.close.is_some_and(|close| later < close)
            && alt.separators.partition_point(|&sep| sep < earlier)
                != alt.separators.partition_point(|&sep| sep < later)
    })
}

fn push_fan_out_diagnostics(
    diagnostics: &mut Vec<EditorDiagnostic>,
    document: &DocumentSnapshot,
    text: &str,
    scanned: &SaseBlockScanWire,
) {
    // A single-worker launch puts the block after other text, where even a
    // frontmatter pair would split it.
    let body_start = scanned.segments[0].start;
    let first_end = text.find('\n').map_or(text.len(), |end| end + 1);
    let last_start = text[..body_start]
        .trim_end_matches('\n')
        .rfind('\n')
        .map_or(0, |newline| newline + 1);
    let frontmatter_lines = [(0, first_end), (last_start, body_start)]
        .into_iter()
        .filter(|_| body_start > 0)
        .filter_map(|(start, end)| document.byte_range_to_range(start, end));
    let step_lines = scanned.separators.iter().map(|line| line.range);
    for range in frontmatter_lines.chain(step_lines) {
        diagnostics.push(EditorDiagnostic::new(
            range,
            DiagnosticSeverity::Error,
            "raw_segment_separator",
            "Raw top-level `---` fan-out is unsafe in a SASE block. Use a declared swarm so each segment has a deterministic owner.",
        ));
    }
    for record in scanned.alternations.iter().filter(|r| r.depth == 0) {
        let end = record.close.map(|close| close + 1).unwrap_or(text.len());
        let Some(range) =
            document.byte_range_to_range(record.marker_start, end)
        else {
            continue;
        };
        diagnostics.push(EditorDiagnostic::new(
            range,
            DiagnosticSeverity::Error,
            "raw_fan_out",
            "Raw `%{...|...}` alternation is unsafe in a SASE block. Use a declared swarm or its `plan=true` option.",
        ));
    }
}
