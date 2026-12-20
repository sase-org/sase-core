//! Project tag lexer: D1 grammar, literal-zone skipping, anchoring.

use crate::prompt_literal_zone_ranges;

use super::prompt_start::{
    prompt_segments, prompt_start, prompt_start_context, PromptStartContext,
};
use super::wire::ProjectTagSpanWire;

/// Scan `text` for lexically valid project tags.
///
/// A tag is `+` immediately followed by a name matching
/// `[A-Za-z](?:[A-Za-z0-9_.-]*[A-Za-z0-9_])?`. The `+` must sit at the start
/// of the text or directly after whitespace, `{`, or `|`, and the name must
/// be followed by the end of the text, whitespace, `|`, or `}`. Spans inside
/// fenced code, inline code, `%xprompts_enabled:false … :true` regions, or
/// the leading YAML frontmatter block are inert and skipped.
///
/// Scanning is purely lexical: whether the name resolves to a project is
/// decided by [`crate::project_tag::resolve_project_tag`].
pub fn scan_project_tags(text: &str) -> Vec<ProjectTagSpanWire> {
    scan_prompt(text).map_or_else(Vec::new, |scan| scan.tags)
}

/// A prompt's tags plus the segment layout they were anchored against.
#[derive(Debug, Clone)]
pub(crate) struct PromptScan {
    pub(crate) tags: Vec<ProjectTagSpanWire>,
    pub(crate) context: PromptStartContext,
    pub(crate) segments: Vec<ScannedSegment>,
}

/// One `---` segment and the offset where its leading directives end.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ScannedSegment {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) body: usize,
}

/// Scan tags and segments together, or `None` when `text` has no `+`.
pub(crate) fn scan_prompt(text: &str) -> Option<PromptScan> {
    if !text.contains('+') {
        return None;
    }
    let mut tags = lexical_tags(text);
    let context = prompt_start_context(text);
    let segments = prompt_segments(text, &context)
        .into_iter()
        .map(|(start, end)| ScannedSegment {
            start,
            end,
            body: prompt_start(text, &context, start, end).body,
        })
        .collect::<Vec<_>>();
    mark_anchored(text, &context, &segments, &mut tags);
    Some(PromptScan {
        tags,
        context,
        segments,
    })
}

fn lexical_tags(text: &str) -> Vec<ProjectTagSpanWire> {
    let zones = project_tag_literal_zones(text);
    let bytes = text.as_bytes();
    let mut spans = Vec::new();
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] != b'+' {
            idx += next_boundary(text, idx);
            continue;
        }
        match parse_tag_at(text, idx) {
            Some((name_end, name)) => {
                // `name` is the run with trailing `.`/`-` trimmed; the span
                // ends at the trimmed name while scanning resumes past the
                // full run.
                let end = idx + 1 + name.len();
                if !span_in_zones(idx, end, &zones) {
                    spans.push(ProjectTagSpanWire {
                        start: idx,
                        end,
                        name_start: idx + 1,
                        name,
                        anchored: false,
                    });
                }
                idx = name_end;
            }
            None => {
                idx += next_boundary(text, idx);
            }
        }
    }
    spans
}

/// Mark each tag that must resolve.
///
/// A tag is anchored when it is the first word of its segment or of its
/// line (leading directives don't count, matching `extract_vcs_workflow_tag`
/// and Telegram's `%i:a +sase …`), or when it directly follows an anchored
/// tag, so one typo in a run of tags is never mistaken for prose.
fn mark_anchored(
    text: &str,
    context: &PromptStartContext,
    segments: &[ScannedSegment],
    tags: &mut [ProjectTagSpanWire],
) {
    let mut previous_anchored_end = None;
    for tag in tags {
        let follows_anchored = previous_anchored_end
            .is_some_and(|end: usize| text[end..tag.start].trim().is_empty());
        tag.anchored = follows_anchored
            || segments
                .iter()
                .find(|segment| {
                    segment.start <= tag.start && tag.start < segment.end
                })
                .is_some_and(|segment| {
                    segment.body == tag.start
                        || line_body(text, context, segment, tag.start)
                            == tag.start
                });
        previous_anchored_end = tag.anchored.then_some(tag.end);
    }
}

/// First word of the line holding `offset`, past that line's directives.
fn line_body(
    text: &str,
    context: &PromptStartContext,
    segment: &ScannedSegment,
    offset: usize,
) -> usize {
    let line_start = text[..offset].rfind('\n').map_or(0, |pos| pos + 1);
    prompt_start(text, context, line_start.max(segment.start), segment.end).body
}

/// Whether `name` can be written as a project tag name.
pub fn is_tag_name(name: &str) -> bool {
    let mut chars = name.chars();
    if !chars.next().is_some_and(|ch| ch.is_ascii_alphabetic()) {
        return false;
    }
    if !name.bytes().all(|byte| {
        byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-')
    }) {
        return false;
    }
    !matches!(name.as_bytes().last(), Some(b'.' | b'-'))
}

/// Parse a tag starting at the `+` at byte offset `plus`.
///
/// Returns the one-past-the-name byte offset and the trimmed name, or `None`
/// when the left, shape, or right boundary fails.
pub(crate) fn parse_tag_at(text: &str, plus: usize) -> Option<(usize, String)> {
    if plus >= text.len() {
        return None;
    }
    if text.as_bytes().get(plus) != Some(&b'+') {
        return None;
    }
    if !is_left_boundary(text, plus) {
        return None;
    }
    let rest = &text[plus + 1..];
    let run_len: usize = rest
        .bytes()
        .take_while(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-')
        })
        .count();
    let mut name = &rest[..run_len];
    while name.ends_with(['.', '-']) {
        name = &name[..name.len() - 1];
    }
    if !is_tag_name(name) {
        return None;
    }
    let end = plus + 1 + name.len();
    if !is_right_boundary(text, end) {
        return None;
    }
    Some((plus + 1 + run_len, name.to_string()))
}

pub(crate) fn is_left_boundary(text: &str, plus: usize) -> bool {
    if plus == 0 {
        return true;
    }
    let Some(prefix) = text.get(..plus) else {
        return false;
    };
    prefix
        .chars()
        .next_back()
        .is_some_and(|ch| ch.is_whitespace() || ch == '{' || ch == '|')
}

fn is_right_boundary(text: &str, end: usize) -> bool {
    if end >= text.len() {
        return true;
    }
    text[end..]
        .chars()
        .next()
        .is_some_and(|ch| ch.is_whitespace() || ch == '|' || ch == '}')
}

/// Literal zones where tags are inert: the shared launch literal zones plus
/// the leading YAML frontmatter block.
pub(crate) fn project_tag_literal_zones(text: &str) -> Vec<(usize, usize)> {
    let mut zones = prompt_literal_zone_ranges(text);
    let frontmatter = leading_frontmatter_len(text);
    if frontmatter > 0 {
        zones.push((0, frontmatter));
    }
    zones
}

/// Byte length of a leading YAML frontmatter block (`---` … `---`), or 0.
pub(crate) fn leading_frontmatter_len(text: &str) -> usize {
    let mut lines = text.split_inclusive('\n');
    let Some(first) = lines.next() else {
        return 0;
    };
    if first.trim_end_matches(['\r', '\n']) != "---" {
        return 0;
    }
    let mut consumed = first.len();
    for line in lines {
        consumed += line.len();
        if line.trim_end_matches(['\r', '\n']) == "---" {
            return consumed;
        }
    }
    0
}

pub(crate) fn span_in_zones(
    start: usize,
    end: usize,
    zones: &[(usize, usize)],
) -> bool {
    zones.iter().any(|(s, e)| start < *e && *s < end)
}

fn next_boundary(text: &str, idx: usize) -> usize {
    text[idx..].chars().next().map_or(1, |ch| ch.len_utf8())
}
