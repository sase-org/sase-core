//! The one prompt-start scanner: where a prompt's leading directives end.
//!
//! Anchoring, cluster detection, and the accept planner's leading insertion
//! point all ask the same question: what is the first word of this prompt
//! (or segment, branch, or line) that is not a launch directive? The answer
//! comes from the launch directive grammar in [`crate::agent_launch`], so it
//! never drifts from what launch strips.

use crate::agent_launch::{
    clan_double_colon_payload_start, disabled_region_ranges,
    find_matching_delimiter, is_prompt_item_start, AltDelimiter,
};
use crate::editor::directive::canonical_directive_name;
use crate::fenced_code::{fenced_block_ranges, scan_directive_owned_fences};

use super::scan::{leading_frontmatter_len, parse_tag_at};

/// Whole-text facts the prompt-start scan needs, computed once per text.
#[derive(Debug, Clone)]
pub(crate) struct PromptStartContext {
    frontmatter_end: usize,
    fences: Vec<(usize, usize)>,
    disabled_regions: Vec<(usize, usize)>,
    /// `%if::` / `%proc::` directives together with the fence they own.
    code_directives: Vec<(usize, usize)>,
}

/// Where a prompt's leading directives end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PromptStart {
    /// First byte that is neither whitespace nor part of a leading directive
    /// or whole `%{…}` group.
    pub(crate) body: usize,
    /// Like `body`, but stopping before the first whole `%{…}` group. Text
    /// inserted here never lands behind prose alternatives.
    pub(crate) before_groups: usize,
}

pub(crate) fn prompt_start_context(text: &str) -> PromptStartContext {
    PromptStartContext {
        frontmatter_end: leading_frontmatter_len(text),
        fences: fenced_block_ranges(text),
        disabled_regions: disabled_region_ranges(text),
        code_directives: scan_directive_owned_fences(text)
            .directives
            .into_iter()
            .map(|directive| (directive.span[0], directive.span[1]))
            .collect(),
    }
}

/// Byte ranges of the prompt's `---` segments, after any frontmatter.
///
/// A separator line inside a fence or a disabled region is content, not a
/// boundary, matching Python's `split_prompt_segments`.
pub(crate) fn prompt_segments(
    text: &str,
    context: &PromptStartContext,
) -> Vec<(usize, usize)> {
    let mut segments = Vec::new();
    let mut segment_start = context.frontmatter_end;
    let mut line_start = segment_start;
    for line in text[segment_start..].split_inclusive('\n') {
        let line_end = line_start + line.len();
        if is_segment_separator(context, line, line_start) {
            segments.push((segment_start, line_start));
            segment_start = line_end;
        }
        line_start = line_end;
    }
    segments.push((segment_start, text.len()));
    segments
}

/// Whether `line` (with its newline) at `line_start` is a `---` separator
/// rather than content of a fence or a disabled region.
pub(crate) fn is_segment_separator(
    context: &PromptStartContext,
    line: &str,
    line_start: usize,
) -> bool {
    let content = line.trim_end_matches(['\r', '\n']);
    content
        .strip_prefix("---")
        .is_some_and(|tail| tail.chars().all(|ch| matches!(ch, ' ' | '\t')))
        && !context
            .fences
            .iter()
            .chain(&context.disabled_regions)
            .any(|(start, end)| *start <= line_start && line_start < *end)
}

/// Scan `text[from..end]` past whitespace and leading directives.
///
/// Skipped items are directives in every launch spelling (bare, `+`, colon,
/// backtick, and parenthesized, including arguments that wrap across lines),
/// a `%if::`/`%proc::` directive's own fence, a `%clan(…)::` summary, value
/// alternations such as `%m:%{opus | sonnet}`, whole `%{…}` groups, and
/// disabled regions. Each item must be followed by whitespace; an item glued
/// to other text is ordinary prose and ends the scan.
pub(crate) fn prompt_start(
    text: &str,
    context: &PromptStartContext,
    from: usize,
    end: usize,
) -> PromptStart {
    let head = &text[..end];
    let mut pos = skip_whitespace(head, from);
    let mut before_groups = None;
    while pos < end {
        let (item_end, is_group) = match group_run_end(head, pos) {
            Some(group_end) => (group_end, true),
            None => match leading_directive_end(head, context, pos) {
                Some(directive_end) => (directive_end, false),
                None => break,
            },
        };
        let after = skip_whitespace(head, item_end);
        if after == item_end && !head[..item_end].ends_with('\n') {
            break;
        }
        if is_group {
            before_groups.get_or_insert(pos);
        }
        pos = after;
    }
    PromptStart {
        body: pos,
        before_groups: before_groups.unwrap_or(pos),
    }
}

pub(crate) fn skip_whitespace(text: &str, pos: usize) -> usize {
    text.len() - text[pos..].trim_start().len()
}

/// End of the directive (or disabled region) that starts at `pos`.
fn leading_directive_end(
    head: &str,
    context: &PromptStartContext,
    pos: usize,
) -> Option<usize> {
    if let Some((_, region_end)) = context
        .disabled_regions
        .iter()
        .find(|(start, end)| *start <= pos && pos < *end)
    {
        return (*region_end <= head.len()).then_some(*region_end);
    }
    if !head[pos..].starts_with('%') {
        return None;
    }
    // The scan reports `%if::`/`%proc::` from their line start.
    if let Some((_, directive_end)) =
        context.code_directives.iter().find(|(start, end)| {
            *start <= pos && pos < *end && head[*start..pos].trim().is_empty()
        })
    {
        return (*directive_end <= head.len()).then_some(*directive_end);
    }
    let name_start = pos + 1;
    let name_len = directive_name_len(&head[name_start..])?;
    let name = &head[name_start..name_start + name_len];
    let suffix = name_start + name_len;
    let is_clan = canonical_directive_name(name) == Some("clan");
    let directive_end = match head[suffix..].chars().next() {
        None => suffix,
        Some(ch) if ch.is_whitespace() => suffix,
        Some('+') => suffix + 1,
        Some('(') => find_matching_delimiter(head, suffix, '(', ')')? + 1,
        Some(':') => {
            let value_end = colon_value_end(head, suffix + 1)?;
            match head[suffix + 1..value_end].find("::") {
                Some(offset) if is_clan => suffix + 1 + offset,
                _ => value_end,
            }
        }
        Some(_) => return None,
    };
    if is_clan {
        if let Some(payload) =
            clan_double_colon_payload_start(head, directive_end)
        {
            return Some(clan_summary_end(head, payload));
        }
    }
    Some(directive_end)
}

fn directive_name_len(rest: &str) -> Option<usize> {
    let first = rest.bytes().next()?;
    (first.is_ascii_alphabetic() || first == b'_').then(|| {
        rest.bytes()
            .take_while(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
            .count()
    })
}

/// End of a colon argument: everything up to whitespace, except that
/// backtick literals and alternations keep the whitespace inside them.
pub(crate) fn colon_value_end(head: &str, start: usize) -> Option<usize> {
    let mut pos = start;
    while let Some(ch) = head[pos..].chars().next() {
        if ch.is_whitespace() {
            break;
        }
        if ch == '`' {
            if let Some(close) = head[pos + 1..].find('`') {
                pos += close + 2;
                continue;
            }
        }
        if let Some((open, delimiter)) = alternation_opener(head, pos) {
            pos = find_matching_delimiter(
                head,
                open,
                delimiter.open(),
                delimiter.close(),
            )? + 1;
            continue;
        }
        pos += ch.len_utf8();
    }
    Some(pos)
}

/// End of the whole-alternation group at `pos`, including groups glued
/// directly behind it, as in `%{a | b}%{c | d}`.
fn group_run_end(head: &str, pos: usize) -> Option<usize> {
    let mut end = None;
    let mut next = pos;
    while let Some((open, delimiter)) = alternation_opener(head, next) {
        let Some(close) = find_matching_delimiter(
            head,
            open,
            delimiter.open(),
            delimiter.close(),
        ) else {
            break;
        };
        next = close + 1;
        end = Some(next);
    }
    end
}

/// The opening delimiter of an alternation whose `%` sits at `pos`.
fn alternation_opener(text: &str, pos: usize) -> Option<(usize, AltDelimiter)> {
    let tail = &text[pos..];
    if tail.starts_with("%{") {
        Some((pos + 1, AltDelimiter::Brace))
    } else if tail.starts_with("%(") {
        Some((pos + 1, AltDelimiter::Paren))
    } else if tail.starts_with("%alt(") {
        Some((pos + 4, AltDelimiter::Paren))
    } else {
        None
    }
}

/// End of a `%clan(…)::` summary whose text starts at `payload`.
///
/// Launch ends the summary at the next line that opens a directive or a `#`
/// ref. Tags become refs (and clusters become groups of refs) before launch
/// reads the summary, so a line opening with either ends it here too.
fn clan_summary_end(head: &str, payload: usize) -> usize {
    head[payload..]
        .match_indices('\n')
        .map(|(offset, _)| payload + offset + 1)
        .find(|line| {
            is_prompt_item_start(&head[*line..])
                || alternation_opener(head, *line).is_some()
                || parse_tag_at(head, *line).is_some()
        })
        .unwrap_or(head.len())
}
