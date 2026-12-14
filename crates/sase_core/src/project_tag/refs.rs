//! `#<workflow>:<ref>` workspace refs, the other spelling of a target.

use regex::Regex;

/// Workspace ref cores in `text`, matching the Python one-target guard
/// (`find_vcs_workflow_tag_span`).
///
/// A ref starts at text start or after whitespace (the embedded-tag rule),
/// so mid-line refs like `fix in #gh:foo now` count. The span covers the ref
/// itself, never the trailing boundary whitespace, so a ref at end of line
/// keeps its newline. Callers scope to a segment and skip literal zones.
pub(crate) fn workspace_ref_spans(
    text: &str,
    pattern: &Regex,
) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos <= text.len() {
        let Some(caps) = pattern.captures_at(text, pos) else {
            break;
        };
        let whole = caps.get(0).expect("pattern always matches");
        let start = whole.start();
        // Group 1 is the ref itself; the trailing `(?:\s|$)` only proves
        // the ref ends at a token boundary and is never part of the span.
        let end = caps.get(1).map_or(whole.end(), |span| span.end());
        // A rejected glued match can swallow a valid ref inside it (the
        // left boundary is checked after matching because the `regex`
        // crate has no lookbehind), so resume at the next byte instead of
        // skipping the whole match. Matches always start at the ASCII
        // `#`, so `start + 1` is a character boundary.
        if !is_ref_left_boundary(text, start) {
            pos = start + 1;
            continue;
        }
        pos = whole.end().max(start + 1);
        if start < end {
            out.push((start, end));
        }
    }
    out
}

/// The pattern behind [`workspace_ref_spans`].
///
/// Mirrors Python `get_embedded_vcs_tag_pattern`: the `#` must sit at text
/// start or after whitespace. The regex itself matches from the `#`; the
/// left boundary is enforced in [`workspace_ref_spans`] because the `regex`
/// crate has no lookbehind. Group 1 covers the ref itself, while the
/// trailing `(?:\s|$)` only checks the right boundary. Returns `None` when
/// `workflow_names` is empty so an empty alternation can never match
/// `# Heading`.
pub(crate) fn workspace_ref_regex(workflow_names: &[String]) -> Option<Regex> {
    let mut names: Vec<&str> = workflow_names
        .iter()
        .map(String::as_str)
        .filter(|name| !name.is_empty())
        .collect();
    if names.is_empty() {
        return None;
    }
    names.sort_unstable();
    let alternation = names
        .iter()
        .map(|name| regex::escape(name))
        .collect::<Vec<_>>()
        .join("|");
    let pattern = format!(
        r"#((?:{alternation})(?:!!|\?\?)?(?:\([^)]*\)|\+|[_:][^\s]*|))(?:\s|$)"
    );
    Some(Regex::new(&pattern).expect("valid workspace target pattern"))
}

/// Whether a `#` ref at byte offset `hash` sits at text start or directly
/// after whitespace, mirroring Python `(?:^|(?<=\s))`.
fn is_ref_left_boundary(text: &str, hash: usize) -> bool {
    text[..hash]
        .chars()
        .next_back()
        .is_none_or(char::is_whitespace)
}
