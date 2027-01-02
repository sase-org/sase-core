//! Where a prompt's `---` lines split it into steps.
//!
//! The launch planner owns these rules. Recipe analysis reads the same spans,
//! so an editor never counts a step that launch doesn't.

use super::directive_scan::position_in_ranges;
use crate::fenced_code::fenced_block_ranges;

const STEP_LINE: &str = "---";

/// Byte spans of a prompt's steps and of the lines between them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PromptSteps {
    /// End of the leading frontmatter, which launch drops, or 0.
    pub(crate) body_start: usize,
    /// Every step, blank ones included. There is always at least one.
    pub(crate) steps: Vec<(usize, usize)>,
    /// Each step line with its newline. `lines[i]` ends `steps[i]`.
    pub(crate) lines: Vec<(usize, usize)>,
}

/// Split `prompt` at its step lines.
///
/// A step line holds only `---`, whitespace aside, outside fenced code.
pub(crate) fn split_prompt_steps(prompt: &str) -> PromptSteps {
    let body_start = prompt_body_start_after_frontmatter(prompt);
    let body = &prompt[body_start..];
    let fenced_ranges = fenced_block_ranges(body);
    let mut steps = Vec::new();
    let mut lines = Vec::new();
    let mut step_start = body_start;
    let mut line_start = body_start;
    for line in body.split_inclusive('\n') {
        let line_end = line_start + line.len();
        if is_step_line(line)
            && !position_in_ranges(line_start - body_start, &fenced_ranges)
        {
            steps.push((step_start, line_start));
            lines.push((line_start, line_end));
            step_start = line_end;
        }
        line_start = line_end;
    }
    steps.push((step_start, prompt.len()));
    PromptSteps {
        body_start,
        steps,
        lines,
    }
}

/// End of the leading `---` pair when launch reads it as frontmatter, or 0.
///
/// Launch takes the pair for frontmatter when a line inside it has a colon.
fn prompt_body_start_after_frontmatter(prompt: &str) -> usize {
    let mut lines = prompt.split_inclusive('\n');
    let Some(first) = lines.next().filter(|line| is_step_line(line)) else {
        return 0;
    };
    let mut yaml_like = false;
    let mut offset = first.len();
    for line in lines {
        offset += line.len();
        if is_step_line(line) {
            return if yaml_like { offset } else { 0 };
        }
        yaml_like |= line.contains(':');
    }
    0
}

fn is_step_line(line: &str) -> bool {
    line.trim() == STEP_LINE
}
