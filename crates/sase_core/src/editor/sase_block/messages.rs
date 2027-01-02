//! Messages for forks and step lines that launch would misread.

use crate::agent_launch::PromptSteps;
use crate::editor::alternation::{
    alternation_branch_values, AlternationFormWire, AlternationScanWire,
};
use crate::editor::directive::canonical_directive_name;
use crate::editor::frontmatter::is_macro_property;
use crate::editor::token::DocumentSnapshot;
use crate::editor::wire::{DiagnosticSeverity, EditorDiagnostic};

use super::scan::{utf16_range, Utf8Span};

/// Report each unclosed fork, naming the step line that cuts it if one does.
///
/// `alternations` come from a scan of each step alone.
pub(super) fn push_unclosed_forks(
    diagnostics: &mut Vec<EditorDiagnostic>,
    document: &DocumentSnapshot,
    text: &str,
    alternations: &[AlternationScanWire],
    steps: &PromptSteps,
) {
    for record in alternations.iter().filter(|r| r.close.is_none()) {
        let marker = record.marker_start;
        let step = steps
            .steps
            .partition_point(|(start, _)| *start <= marker)
            .saturating_sub(1);
        let (step_start, step_end) = steps.steps[step];
        let mut around = alternations.iter().filter(|outer| {
            step_start <= outer.marker_start
                && outer.marker_start < marker
                && outer.close.is_none_or(|close| marker < close)
        });
        // Inside a closed fork, the step line isn't what leaves this one open.
        let in_closed_fork = around.clone().any(|outer| outer.close.is_some());
        let cut = steps.lines.get(step).filter(|_| !in_closed_fork);
        let Some(&line) = cut else {
            diagnostics.push(EditorDiagnostic::new(
                utf16_range(document, marker, step_end),
                DiagnosticSeverity::Error,
                "unclosed_alternation",
                "Unclosed alternation.",
            ));
            continue;
        };
        if around.next().is_some() {
            // The fork around this one already names the step line.
            continue;
        }
        let close = match record.form {
            AlternationFormWire::Brace => '}',
            AlternationFormWire::Paren => ')',
        };
        // The range ends on the step line, so both of its ends show the error.
        let (_, end) = trimmed(text, line);
        diagnostics.push(EditorDiagnostic::new(
            utf16_range(document, marker, end),
            DiagnosticSeverity::Error,
            "fork_cut_by_step",
            format!(
                "`---` starts a new step, so it cuts this fork in two. Close it with `{close}` first."
            ),
        ));
    }
}

/// Warn about each branch without text.
///
/// The range touches every caret position in the branch, so an editor can hold
/// the warning back while the caret is there.
pub(super) fn push_empty_branches(
    diagnostics: &mut Vec<EditorDiagnostic>,
    document: &DocumentSnapshot,
    text: &str,
    alternations: &[AlternationScanWire],
) {
    for record in alternations {
        let Some(close) = record.close else {
            continue;
        };
        let values = alternation_branch_values(text, record, close);
        let starts = std::iter::once(record.opener_end)
            .chain(record.separators.iter().map(|separator| separator + 1));
        let ends = record.separators.iter().copied().chain([close]);
        for ((value_start, value_end), (start, end)) in
            values.into_iter().zip(starts.zip(ends))
        {
            if value_start < value_end {
                continue;
            }
            // A branch without even a space shows on the mark before it.
            let start = if start == end { start - 1 } else { start };
            // Launch leaves a fork without any text as it is.
            let directive = valued_directive(text, record.marker_start)
                .filter(|_| !record.separators.is_empty());
            let message = match directive {
                Some(value) => format!(
                    "This branch is empty, so the next word on the line becomes the {value}."
                ),
                None => "This branch is empty.".to_string(),
            };
            diagnostics.push(EditorDiagnostic::new(
                utf16_range(document, start, end),
                DiagnosticSeverity::Warning,
                "empty_fork_branch",
                message,
            ));
        }
    }
}

/// What a fork at `marker` supplies when it is a directive's value, as in
/// `%m:%{opus | sonnet}`.
fn valued_directive(text: &str, marker: usize) -> Option<String> {
    let head = text[..marker].strip_suffix(':')?;
    let name_start = head
        .rfind(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
        .filter(|index| head[*index..].starts_with('%'))?;
    let name = canonical_directive_name(&head[name_start + 1..])?;
    Some(match name {
        "model" | "effort" => name.to_string(),
        _ => format!("`%{name}` value"),
    })
}

/// Report a first step that launch drops as frontmatter.
pub(super) fn push_dropped_step(
    diagnostics: &mut Vec<EditorDiagnostic>,
    document: &DocumentSnapshot,
    text: &str,
    steps: &PromptSteps,
) {
    let mut lines = text[..steps.body_start].lines();
    let Some(first) = lines.next() else {
        return;
    };
    lines.next_back();
    if is_real_frontmatter(lines) {
        return;
    }
    let (start, end) = trimmed(text, (0, first.len()));
    diagnostics.push(EditorDiagnostic::new(
        utf16_range(document, start, end),
        DiagnosticSeverity::Error,
        "step_read_as_frontmatter",
        "This `---` pair is read as frontmatter, so your first step won't run. Delete the first `---`.",
    ));
}

/// Whether every top-level line of a `---` pair belongs to a macro property.
///
/// Reading lines, not YAML, keeps half-typed frontmatter quiet too.
fn is_real_frontmatter<'a>(lines: impl Iterator<Item = &'a str>) -> bool {
    let mut has_property = false;
    for line in lines {
        let nested = line.starts_with([' ', '\t', '-', ']', '}']);
        if line.trim().is_empty()
            || line.starts_with('#')
            || (nested && has_property)
        {
            continue;
        }
        let key = line.split_once(':').map(|(key, _)| key.trim());
        if !key.is_some_and(|key| is_macro_property(unquoted(key))) {
            return false;
        }
        has_property = true;
    }
    has_property
}

fn unquoted(key: &str) -> &str {
    ['"', '\'']
        .into_iter()
        .find_map(|quote| key.strip_prefix(quote)?.strip_suffix(quote))
        .unwrap_or(key)
}

fn trimmed(text: &str, (start, end): Utf8Span) -> Utf8Span {
    let line = &text[start..end];
    let lead = line.len() - line.trim_start().len();
    (start + lead, start + line.trim_end().len())
}
