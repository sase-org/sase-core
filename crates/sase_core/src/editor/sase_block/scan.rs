//! Pure source scan of a SASE block interior.
//!
//! The walk reuses project-tag, macro-argument, directive, alternation,
//! launch-segment, literal-zone, and command-substitution scanners. It never
//! runs commands, renders Jinja, opens projects, or allocates names.

use regex::Regex;
use std::sync::OnceLock;

use crate::agent_launch::{
    launch_directive_ignored_ranges, split_prompt_steps, PromptSteps,
};
use crate::editor::alternation::{
    alternation_branch_values, scan_alternations_with_ignored,
    AlternationScanWire,
};
use crate::editor::directive::canonical_directive_name;
use crate::editor::exclusion::{jinja_tag_ranges, position_in_ranges};
use crate::editor::macro_args::{
    double_colon_payload_start, find_matching_paren_for_args, macro_ref_re,
    parse_macro_calls, parse_macro_like_call_at, MacroArgSyntax,
    ParsedMacroArg, ParsedMacroCall,
};
use crate::editor::token::DocumentSnapshot;
use crate::editor::wire::{
    DiagnosticSeverity, EditorDiagnostic, EditorPosition, EditorRange,
};
use crate::project_tag::{parse_tag_at, scan_project_tags};
use crate::prompt_command_substitution::scan_prompt_command_spans;
use crate::prompt_literal_zone_ranges;

use super::messages::{
    push_dropped_step, push_empty_branches, push_unclosed_forks,
};
use super::wire::{
    SaseBlockArgWire, SaseBlockCallSyntaxWire, SaseBlockCallWire,
    SaseBlockCommandSubstitutionWire, SaseBlockDirectiveWire,
    SaseBlockFramingWire, SaseBlockProjectFormWire, SaseBlockProjectRefWire,
    SaseBlockScanWire, SaseBlockSegmentWire, SaseBlockSeparatorWire,
    SASE_BLOCK_SCAN_WIRE_SCHEMA_VERSION,
};

const WORKSPACE_WORKFLOWS: &[&str] = &["gh", "git"];

pub(super) type Utf8Span = (usize, usize);

struct ScannedCall {
    parsed: ParsedMacroCall,
    marker_start: usize,
    end: usize,
    nested: bool,
    payload: Option<(usize, usize)>,
}

struct ScannedDirective {
    parsed: ParsedMacroCall,
    raw_name: String,
    canonical_name: String,
    marker_start: usize,
    end: usize,
    nested: bool,
}

struct WorkspaceForm {
    workflow: String,
    target: String,
    start: usize,
    end: usize,
}

/// Scan executable SASE-block syntax and return ordered half-open UTF-8
/// ranges (plus UTF-16 editor ranges on diagnostics and spans).
pub fn scan_sase_block(text: &str) -> SaseBlockScanWire {
    let document = DocumentSnapshot::new(text.to_string());
    let steps = split_prompt_steps(text);
    let frontmatter = (0, steps.body_start);
    let literal_zones = prompt_literal_zone_ranges(text);
    let mut ignored = literal_zones.clone();
    ignored.extend(jinja_tag_ranges(text));
    let mut directive_ignored = launch_directive_ignored_ranges(text);
    directive_ignored.extend(jinja_tag_ranges(text));
    directive_ignored.push(frontmatter);

    let alternations = scan_step_alternations(text, &steps, &ignored);
    let mut branches = alternations
        .iter()
        .filter_map(|alt| {
            alt.close
                .map(|close| alternation_branch_values(text, alt, close))
        })
        .flatten()
        .collect::<Vec<_>>();
    if !steps.lines.is_empty() {
        // Launch parses each step alone, so arguments end with their step.
        branches.extend_from_slice(&steps.steps);
    }
    // Calls in frontmatter stay visible, so a caller can still check them.
    let mut calls = collect_calls(text, &ignored, &branches);
    clip_payloads(text, &mut calls);
    ignored.push(frontmatter);

    let mut directives =
        collect_directives(text, &directive_ignored, &branches);
    let mut project_refs =
        collect_project_refs(text, &document, &steps.steps, &ignored, &calls);
    mark_nested(&calls, &mut directives, &mut project_refs);
    mark_nested_calls(&mut calls);

    let command_spans = scan_prompt_command_spans(text, &literal_zones);
    let diagnostics = collect_diagnostics(
        &document,
        text,
        &calls,
        &directives,
        &alternations,
        &steps,
    );

    let calls_wire = calls
        .into_iter()
        .filter(|call| !is_workspace_name(&call.parsed.name))
        .map(|call| call_wire(&document, text, call))
        .collect::<Vec<_>>();
    let command_substitutions = command_spans
        .into_iter()
        .map(|span| SaseBlockCommandSubstitutionWire {
            start: span.start as usize,
            end: span.end as usize,
            range: utf16_range(
                &document,
                span.start as usize,
                span.end as usize,
            ),
            command: span.command,
        })
        .collect::<Vec<_>>();
    let has_command_substitution = !command_substitutions.is_empty();

    SaseBlockScanWire {
        schema_version: SASE_BLOCK_SCAN_WIRE_SCHEMA_VERSION,
        project_refs,
        calls: calls_wire,
        directives: directives
            .into_iter()
            .map(|directive| directive_wire(&document, directive))
            .collect(),
        segments: steps
            .steps
            .iter()
            .map(|(start, end)| SaseBlockSegmentWire {
                start: *start,
                end: *end,
                range: utf16_range(&document, *start, *end),
            })
            .collect(),
        separators: steps
            .lines
            .iter()
            .map(|(start, end)| SaseBlockSeparatorWire {
                start: *start,
                end: *end,
                range: utf16_range(&document, *start, *end),
            })
            .collect(),
        alternations,
        command_substitutions,
        has_command_substitution,
        diagnostics,
    }
}

// Launch trims each branch before parsing. Treat its start as a token
// boundary even after `|` or `name=`, and keep a colon argument from eating
// the next branch or closing delimiter. Prefix slices preserve byte offsets.
fn branch_prefix<'a>(
    text: &'a str,
    branches: &[Utf8Span],
    marker: usize,
) -> &'a str {
    let end = branches
        .iter()
        .filter(|&&(start, end)| start <= marker && marker < end)
        .map(|&(_, end)| end)
        .min()
        .unwrap_or(text.len());
    &text[..end]
}

fn marker_starts(
    text: &str,
    pattern: &Regex,
    sigil: char,
    branches: &[Utf8Span],
) -> Vec<usize> {
    let mut markers = pattern
        .captures_iter(text)
        .filter_map(|caps| caps.name("marker").map(|m| m.start()))
        .collect::<Vec<_>>();
    if !branches.is_empty() {
        markers.extend(branches.iter().filter_map(|&(start, end)| {
            text[start..end].starts_with(sigil).then_some(start)
        }));
        markers.sort_unstable();
        markers.dedup();
    }
    markers
}

fn collect_calls(
    text: &str,
    ignored: &[Utf8Span],
    branches: &[Utf8Span],
) -> Vec<ScannedCall> {
    let parsed_calls = if branches.is_empty() {
        parse_macro_calls(text)
    } else {
        marker_starts(text, macro_ref_re(), '#', branches)
            .into_iter()
            .filter_map(|start| {
                let local_text = branch_prefix(text, branches, start);
                let marker_len = if local_text[start..].starts_with("#!") {
                    2
                } else {
                    1
                };
                parse_macro_like_call_at(local_text, start, marker_len, true)
            })
            .collect()
    };
    let mut calls = Vec::new();
    for parsed in parsed_calls {
        let marker_start = macro_marker_start(text, &parsed);
        if position_in_ranges(marker_start, ignored) {
            continue;
        }
        let local_text = branch_prefix(text, branches, marker_start);
        let end = call_full_end(local_text, &parsed);
        let payload = payload_span(local_text, &parsed);
        calls.push(ScannedCall {
            parsed,
            marker_start,
            end,
            nested: false,
            payload,
        });
    }
    calls
}

fn collect_directives(
    text: &str,
    ignored: &[Utf8Span],
    branches: &[Utf8Span],
) -> Vec<ScannedDirective> {
    let mut directives = Vec::new();
    for marker_start in marker_starts(text, directive_re(), '%', branches) {
        if position_in_ranges(marker_start, ignored) {
            continue;
        }
        let text = branch_prefix(text, branches, marker_start);
        let Some(parsed) =
            parse_macro_like_call_at(text, marker_start, 1, false)
        else {
            continue;
        };
        let raw_name = parsed.name.clone();
        let canonical_name = canonical_directive_name(&raw_name)
            .map(str::to_string)
            .unwrap_or_else(|| raw_name.clone());
        let end = call_full_end(text, &parsed);
        directives.push(ScannedDirective {
            parsed,
            raw_name,
            canonical_name,
            marker_start,
            end,
            nested: false,
        });
    }
    directives
}

fn collect_project_refs(
    text: &str,
    document: &DocumentSnapshot,
    segments: &[Utf8Span],
    ignored: &[(usize, usize)],
    calls: &[ScannedCall],
) -> Vec<SaseBlockProjectRefWire> {
    let mut refs = Vec::new();
    for (segment_start, segment_end) in segments {
        let slice = &text[*segment_start..*segment_end];
        for tag in scan_project_tags(slice) {
            let start = segment_start + tag.start;
            let end = segment_start + tag.end;
            if position_in_ranges(start, ignored) {
                continue;
            }
            refs.push(SaseBlockProjectRefWire {
                form: SaseBlockProjectFormWire::PlusTag,
                name: tag.name.clone(),
                workflow: None,
                target: tag.name,
                start,
                end,
                range: utf16_range(document, start, end),
                leading: tag.anchored,
                nested: false,
            });
        }
    }

    for form in scan_workspace_forms(text, ignored) {
        refs.push(SaseBlockProjectRefWire {
            form: SaseBlockProjectFormWire::Workspace,
            name: form.workflow.clone(),
            workflow: Some(form.workflow),
            target: form.target,
            start: form.start,
            end: form.end,
            range: utf16_range(document, form.start, form.end),
            leading: false,
            nested: false,
        });
    }

    refs.sort_by_key(|project| (project.start, project.end));
    mark_leading_refs(text, segments, &mut refs);

    let call_spans = calls
        .iter()
        .map(|call| (call.marker_start, call.end))
        .collect::<Vec<_>>();
    for project in &mut refs {
        project.nested = call_spans.iter().any(|(start, end)| {
            contained((*start, *end), (project.start, project.end))
                && (*start, *end) != (project.start, project.end)
        });
    }
    refs
}

fn clip_payloads(text: &str, calls: &mut [ScannedCall]) {
    for call in calls.iter_mut() {
        let Some((payload_start, payload_end)) = call.payload else {
            continue;
        };
        let clipped = clip_payload_end(text, payload_start, payload_end);
        let trimmed = trim_end_ascii_ws(text, payload_start, clipped);
        if trimmed == payload_end {
            continue;
        }
        if let Some(arg) = call.parsed.args.last_mut() {
            if arg.value_span.0 == payload_start {
                arg.value_span.1 = trimmed;
                arg.value =
                    text.get(payload_start..trimmed).unwrap_or("").to_string();
            }
        }
        if trimmed > payload_start {
            call.end = call.end.min(trimmed);
            call.payload = Some((payload_start, trimmed));
        } else {
            call.end = call.end.min(payload_start);
            call.payload = None;
        }
    }
}

fn mark_nested_calls(calls: &mut [ScannedCall]) {
    let spans = calls
        .iter()
        .map(|call| (call.marker_start, call.end))
        .collect::<Vec<_>>();
    for (index, call) in calls.iter_mut().enumerate() {
        let inner = (call.marker_start, call.parsed.name_span.1);
        call.nested = spans
            .iter()
            .enumerate()
            .any(|(other, span)| other != index && contained(*span, inner));
    }
}

fn mark_nested(
    calls: &[ScannedCall],
    directives: &mut [ScannedDirective],
    project_refs: &mut [SaseBlockProjectRefWire],
) {
    let call_spans = calls
        .iter()
        .map(|call| (call.marker_start, call.end))
        .collect::<Vec<_>>();
    for directive in directives.iter_mut() {
        let inner = (directive.marker_start, directive.end);
        directive.nested = call_spans
            .iter()
            .any(|span| contained(*span, inner) && *span != inner);
    }
    for project in project_refs.iter_mut() {
        let inner = (project.start, project.end);
        if project.nested {
            continue;
        }
        project.nested = call_spans
            .iter()
            .any(|span| contained(*span, inner) && *span != inner);
    }
}

fn collect_diagnostics(
    document: &DocumentSnapshot,
    text: &str,
    calls: &[ScannedCall],
    directives: &[ScannedDirective],
    alternations: &[AlternationScanWire],
    steps: &PromptSteps,
) -> Vec<EditorDiagnostic> {
    let mut diagnostics = Vec::new();
    for call in calls {
        if is_workspace_name(&call.parsed.name) {
            continue;
        }
        if call.parsed.syntax == MacroArgSyntax::Malformed {
            let span = call
                .parsed
                .malformed_span
                .unwrap_or((call.marker_start, call.end));
            diagnostics.push(EditorDiagnostic::new(
                utf16_range(document, span.0, span.1),
                DiagnosticSeverity::Error,
                "malformed_macro_call",
                format!("Malformed arguments on `#{}`.", call.parsed.name),
            ));
        } else if call.parsed.is_open {
            diagnostics.push(EditorDiagnostic::new(
                utf16_range(document, call.marker_start, call.end),
                DiagnosticSeverity::Error,
                "unclosed_macro_call",
                format!("Unclosed `#{}` call.", call.parsed.name),
            ));
        }
    }
    for directive in directives {
        if directive.parsed.is_open {
            diagnostics.push(EditorDiagnostic::new(
                utf16_range(document, directive.marker_start, directive.end),
                DiagnosticSeverity::Error,
                "unclosed_directive",
                format!("Unclosed `%{}` directive.", directive.raw_name),
            ));
        }
    }
    push_unclosed_forks(&mut diagnostics, document, text, alternations, steps);
    push_empty_branches(&mut diagnostics, document, text, alternations);
    push_dropped_step(&mut diagnostics, document, text, steps);
    diagnostics.sort_by_key(|diagnostic| {
        (
            diagnostic.range.start.line,
            diagnostic.range.start.character,
            diagnostic.code.clone(),
        )
    });
    diagnostics
}

fn call_wire(
    document: &DocumentSnapshot,
    text: &str,
    call: ScannedCall,
) -> SaseBlockCallWire {
    let framing =
        call.payload
            .filter(|(start, end)| start < end)
            .map(|(start, end)| SaseBlockFramingWire {
                start,
                end,
                range: utf16_range(document, start, end),
                text: text.get(start..end).unwrap_or("").to_string(),
            });
    let args = call
        .parsed
        .args
        .iter()
        .filter(|arg| {
            call.payload
                .is_none_or(|(start, _)| arg.value_span.0 != start)
        })
        .map(|arg| arg_wire(document, arg))
        .collect();
    SaseBlockCallWire {
        name: call.parsed.name,
        start: call.marker_start,
        end: call.end,
        range: utf16_range(document, call.marker_start, call.end),
        name_start: call.parsed.name_span.0,
        name_end: call.parsed.name_span.1,
        syntax: syntax_wire(call.parsed.syntax),
        args,
        framing,
        nested: call.nested,
        is_open: call.parsed.is_open,
    }
}

fn directive_wire(
    document: &DocumentSnapshot,
    directive: ScannedDirective,
) -> SaseBlockDirectiveWire {
    SaseBlockDirectiveWire {
        raw_name: directive.raw_name,
        canonical_name: directive.canonical_name,
        start: directive.marker_start,
        end: directive.end,
        range: utf16_range(document, directive.marker_start, directive.end),
        args: directive
            .parsed
            .args
            .iter()
            .map(|arg| arg_wire(document, arg))
            .collect(),
        nested: directive.nested,
        is_open: directive.parsed.is_open,
    }
}

fn arg_wire(
    document: &DocumentSnapshot,
    arg: &ParsedMacroArg,
) -> SaseBlockArgWire {
    SaseBlockArgWire {
        name: arg.name.as_ref().map(|name| name.value.clone()),
        value: arg.value.clone(),
        start: arg.value_span.0,
        end: arg.value_span.1,
        range: utf16_range(document, arg.value_span.0, arg.value_span.1),
        unresolved: arg.value.starts_with("{{"),
    }
}

fn syntax_wire(syntax: MacroArgSyntax) -> SaseBlockCallSyntaxWire {
    match syntax {
        MacroArgSyntax::None => SaseBlockCallSyntaxWire::None,
        MacroArgSyntax::Plus => SaseBlockCallSyntaxWire::Plus,
        MacroArgSyntax::Colon => SaseBlockCallSyntaxWire::Colon,
        MacroArgSyntax::DoubleColonText => SaseBlockCallSyntaxWire::DoubleColon,
        MacroArgSyntax::Parenthesized => SaseBlockCallSyntaxWire::Parenthesized,
        MacroArgSyntax::Malformed => SaseBlockCallSyntaxWire::Malformed,
    }
}

/// Scan each step's forks alone, because launch cuts a fork at a step line.
fn scan_step_alternations(
    text: &str,
    steps: &PromptSteps,
    ignored: &[Utf8Span],
) -> Vec<AlternationScanWire> {
    let mut records = Vec::new();
    for &(start, end) in &steps.steps {
        let step_ignored = ignored
            .iter()
            .filter(|range| start < range.1 && range.0 < end)
            .map(|range| (range.0.saturating_sub(start), range.1 - start))
            .collect::<Vec<_>>();
        let step = &text[start..end];
        for mut record in scan_alternations_with_ignored(step, &step_ignored) {
            record.marker_start += start;
            record.opener_end += start;
            record.close = record.close.map(|close| close + start);
            for separator in &mut record.separators {
                *separator += start;
            }
            for name in &mut record.branch_names {
                *name = (name.0 + start, name.1 + start);
            }
            records.push(record);
        }
    }
    records
}

fn call_full_end(text: &str, call: &ParsedMacroCall) -> usize {
    let suffix_start = call_suffix_start(text, call);
    match call.syntax {
        MacroArgSyntax::None => suffix_start,
        MacroArgSyntax::Plus => suffix_start + 1,
        MacroArgSyntax::Parenthesized => {
            let close = find_matching_paren_for_args(text, suffix_start)
                .map(|index| index + 1)
                .unwrap_or(text.len());
            call.args
                .last()
                .map(|arg| arg.value_span.1.max(close))
                .unwrap_or(close)
        }
        MacroArgSyntax::Colon | MacroArgSyntax::DoubleColonText => call
            .args
            .last()
            .map(|arg| arg.value_span.1)
            .unwrap_or(suffix_start + 1),
        MacroArgSyntax::Malformed => call
            .malformed_span
            .map(|span| span.1)
            .unwrap_or(call.name_span.1),
    }
}

fn payload_span(text: &str, call: &ParsedMacroCall) -> Option<(usize, usize)> {
    let suffix = call_suffix_start(text, call);
    if let Some(start) = double_colon_payload_start(text, suffix) {
        return Some((start, arg_end_or(call, start)));
    }
    if text
        .get(suffix..)
        .is_some_and(|tail| tail.starts_with(": "))
    {
        let start = suffix + 2;
        return Some((start, arg_end_or(call, start)));
    }
    if call.syntax == MacroArgSyntax::Parenthesized {
        let close = find_matching_paren_for_args(text, suffix)?;
        let after = close + 1;
        if let Some(start) = double_colon_payload_start(text, after) {
            return Some((start, arg_end_or(call, start)));
        }
        if text.get(after..).is_some_and(|tail| tail.starts_with(": ")) {
            let start = after + 2;
            return Some((start, arg_end_or(call, start)));
        }
    }
    None
}

fn arg_end_or(call: &ParsedMacroCall, start: usize) -> usize {
    call.args
        .last()
        .map(|arg| arg.value_span.1.max(start))
        .unwrap_or(start)
}

fn clip_payload_end(text: &str, start: usize, end: usize) -> usize {
    let bytes = text.as_bytes();
    let mut index = start;
    let mut at_line_start = start == 0 || text[..start].ends_with('\n');
    while index < end {
        if at_line_start && is_line_action(text, index) {
            return index;
        }
        if bytes[index] == b'\n' {
            at_line_start = true;
            index += 1;
            continue;
        }
        at_line_start = false;
        index += 1;
    }
    end
}

fn is_line_action(text: &str, line_start: usize) -> bool {
    let rest = text.get(line_start..).unwrap_or("");
    let ws = rest
        .bytes()
        .take_while(|byte| matches!(byte, b' ' | b'\t'))
        .count();
    let offset = line_start + ws;
    let token = text.get(offset..).unwrap_or("");
    if token.strip_prefix("---").is_some_and(|tail| {
        tail.chars()
            .next()
            .is_none_or(|ch| matches!(ch, ' ' | '\t' | '\n' | '\r'))
    }) {
        return true;
    }
    if token.starts_with('#')
        && parse_macro_like_call_at(text, offset, 1, true).is_some()
    {
        return true;
    }
    if token.starts_with('%')
        && parse_macro_like_call_at(text, offset, 1, false).is_some()
    {
        return true;
    }
    if !token.starts_with('+') {
        return false;
    }
    parse_tag_at(text, offset).is_some()
}

fn macro_marker_start(text: &str, call: &ParsedMacroCall) -> usize {
    if call.name_span.0 >= 2
        && text.get(call.name_span.0 - 2..call.name_span.0) == Some("#!")
    {
        call.name_span.0 - 2
    } else {
        call.name_span.0.saturating_sub(1)
    }
}

fn call_suffix_start(text: &str, call: &ParsedMacroCall) -> usize {
    let mut start = call.name_span.1;
    if text
        .get(start..start + 2)
        .is_some_and(|suffix| suffix == "!!" || suffix == "??")
    {
        start += 2;
    }
    start
}

fn scan_workspace_forms(
    text: &str,
    ignored: &[(usize, usize)],
) -> Vec<WorkspaceForm> {
    let mut forms = Vec::new();
    let bytes = text.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] != b'#' {
            index += 1;
            continue;
        }
        if position_in_ranges(index, ignored) {
            index += 1;
            continue;
        }
        if let Some(form) = workspace_form_at(text, index) {
            index = form.end.max(index + 1);
            forms.push(form);
            continue;
        }
        index += 1;
    }
    forms
}

fn workspace_form_at(text: &str, hash: usize) -> Option<WorkspaceForm> {
    let body = text.get(hash..)?.strip_prefix('#')?;
    for workflow in WORKSPACE_WORKFLOWS {
        let Some(after) = body.strip_prefix(workflow) else {
            continue;
        };
        if !workspace_name_boundary(after) {
            continue;
        }
        let mut cursor = hash + 1 + workflow.len();
        if text.get(cursor..).is_some_and(|tail| {
            tail.starts_with("!!") || tail.starts_with("??")
        }) {
            cursor += 2;
        }
        let (target, end) = match text.as_bytes().get(cursor) {
            Some(b':') => {
                let target_start = cursor + 1;
                let end = workspace_target_end(text, target_start);
                (text.get(target_start..end).unwrap_or("").to_string(), end)
            }
            Some(b'(') => match find_matching_paren_for_args(text, cursor) {
                Some(close) => (
                    text.get(cursor + 1..close).unwrap_or("").to_string(),
                    close + 1,
                ),
                None => (
                    text.get(cursor + 1..).unwrap_or("").to_string(),
                    text.len(),
                ),
            },
            Some(b'+') => (String::new(), cursor + 1),
            _ => (String::new(), cursor),
        };
        return Some(WorkspaceForm {
            workflow: (*workflow).to_string(),
            target,
            start: hash,
            end,
        });
    }
    None
}

fn workspace_name_boundary(after: &str) -> bool {
    after.is_empty()
        || after.starts_with(':')
        || after.starts_with('(')
        || after.starts_with('+')
        || after.starts_with("!!")
        || after.starts_with("??")
        || after.chars().next().is_some_and(is_workspace_delimiter)
}

fn is_workspace_delimiter(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, ',' | ')' | ']' | '}')
}

fn workspace_target_end(text: &str, start: usize) -> usize {
    text.get(start..)
        .and_then(|tail| {
            tail.char_indices()
                .find(|(_, ch)| is_workspace_delimiter(*ch))
                .map(|(offset, _)| start + offset)
        })
        .unwrap_or(text.len())
}

/// Mark the project refs that open the block. A ref that opens a later step
/// is misplaced: it would otherwise move every step to its project.
fn mark_leading_refs(
    text: &str,
    segments: &[Utf8Span],
    refs: &mut [SaseBlockProjectRefWire],
) {
    let (first_start, first_end) = segments
        .iter()
        .copied()
        .find(|(start, end)| !text[*start..*end].trim().is_empty())
        .unwrap_or_default();
    let mut previous_end = first_start;
    let mut opens = true;
    for project in refs {
        if project.start < first_start || project.start >= first_end {
            project.leading = false;
            continue;
        }
        opens = opens
            && text
                .get(previous_end..project.start)
                .is_some_and(|gap| gap.trim().is_empty());
        if opens {
            project.leading = true;
            previous_end = project.end;
        }
    }
}

fn trim_end_ascii_ws(text: &str, start: usize, end: usize) -> usize {
    let mut trimmed = end.min(text.len());
    while start < trimmed && text.as_bytes()[trimmed - 1].is_ascii_whitespace()
    {
        trimmed -= 1;
    }
    trimmed
}

fn is_workspace_name(name: &str) -> bool {
    WORKSPACE_WORKFLOWS.contains(&name)
}

fn contained(outer: (usize, usize), inner: (usize, usize)) -> bool {
    outer.0 <= inner.0 && inner.1 <= outer.1
}

pub(super) fn utf16_range(
    document: &DocumentSnapshot,
    start: usize,
    end: usize,
) -> EditorRange {
    document
        .byte_range_to_range(start, end)
        .unwrap_or(EditorRange {
            start: EditorPosition {
                line: 0,
                character: 0,
            },
            end: EditorPosition {
                line: 0,
                character: 0,
            },
        })
}

fn directive_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r#"(?m)(?:^|[\s\(\[\{"'])(?P<marker>%(?P<name>[A-Za-z_][A-Za-z0-9_]*))"#,
        )
        .unwrap()
    })
}
