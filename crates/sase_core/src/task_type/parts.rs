//! Splits the text of a headed section field into its titled parts.
//!
//! The writer joins parts with a blank line. The first part opens with the
//! title and has no heading. Each later one is `Heading:` and then its text.
//! A heading is therefore a line in column one, right after a blank line, that
//! ends in a colon. Code can hold such lines too, so code blocks are matched
//! first.
//!
//! The writer fences code with at least three backticks and more than any run
//! in the body, and repeats the bare fence at the same indent to close it. The
//! info string follows the opening fence directly and may itself start with
//! backticks, so an opener can fit closers of several lengths. The reading
//! that leaves the fewest fence lines unmatched wins, then the longest fence.
//!
//! An info string can also hold a run as long as the opening one, and then the
//! line looks like prose that starts with an inline code span. It opens a block
//! only when that leaves fewer fence lines unmatched than reading it as prose.

const MIN_FENCE_LEN: usize = 3;

struct Line<'a> {
    text: &'a str,
    /// Byte offset of the line in the whole value.
    start: usize,
    longest_run: usize,
    fence: Option<Fence<'a>>,
}

/// A line that could open a code block, or close one when `info` is empty.
struct Fence<'a> {
    indent: &'a str,
    ticks: usize,
    info: &'a str,
    /// An equal run follows on the line, so this may be an inline code span.
    maybe_span: bool,
}

/// Split `value` into `(heading, text)` parts, in order.
///
/// There is always a first part, and it never has a heading. A value without
/// headings is that one part.
pub(super) fn split_headed(value: &str) -> Vec<(Option<&str>, &str)> {
    let lines = scan_lines(value);
    let text = |first: usize, end: usize| {
        if first >= end {
            return "";
        }
        let last = &lines[end - 1];
        &value[lines[first].start..last.start + last.text.len()]
    };
    let mut parts = Vec::new();
    let mut heading = None;
    let mut first = 0;
    for (index, title) in headings(&lines) {
        // The blank line above a heading belongs to neither part.
        parts.push((heading, text(first, index - 1)));
        heading = Some(title);
        first = index + 1;
    }
    parts.push((heading, text(first, lines.len())));
    parts
}

fn scan_lines(value: &str) -> Vec<Line<'_>> {
    let mut start = 0;
    value
        .split('\n')
        .map(|text| {
            let line = Line {
                text,
                start,
                longest_run: backtick_runs(text).max().unwrap_or(0),
                fence: fence(text),
            };
            start += text.len() + 1;
            line
        })
        .collect()
}

fn backtick_runs(text: &str) -> impl Iterator<Item = usize> + '_ {
    text.split(|ch| ch != '`')
        .map(str::len)
        .filter(|length| *length > 0)
}

fn fence(line: &str) -> Option<Fence<'_>> {
    let body = line.trim_start_matches(' ');
    let info = body.trim_start_matches('`');
    let ticks = body.len() - info.len();
    (ticks >= MIN_FENCE_LEN).then(|| Fence {
        indent: &line[..line.len() - body.len()],
        ticks,
        info,
        maybe_span: backtick_runs(info).any(|run| run == ticks),
    })
}

/// The heading at `index`, for a line outside code.
///
/// The first line is title text, so it is never a heading nor the blank line
/// above one.
fn heading<'a>(lines: &[Line<'a>], index: usize) -> Option<&'a str> {
    if index < 2 || !lines[index - 1].text.is_empty() {
        return None;
    }
    let title = lines[index].text.strip_suffix(':')?;
    (!title.is_empty() && !title.starts_with(char::is_whitespace))
        .then_some(title)
}

/// Every line that could close a block opened at `opener`, shortest fence first.
fn closers(lines: &[Line<'_>], opener: usize) -> Vec<usize> {
    let mut found = Vec::new();
    let Some(open) = &lines[opener].fence else {
        return found;
    };
    let mut longest = 0;
    for (index, line) in lines.iter().enumerate().skip(opener + 1) {
        if let Some(close) = &line.fence {
            if close.info.is_empty()
                && close.indent == open.indent
                && close.ticks > longest
                && close.ticks <= open.ticks
            {
                found.push(index);
            }
        }
        longest = longest.max(line.longest_run);
        if longest >= open.ticks {
            break;
        }
    }
    found
}

/// The headings outside code, as line indexes with their titles.
fn headings<'a>(lines: &[Line<'a>]) -> Vec<(usize, &'a str)> {
    // For each line outside code, the fewest unmatched fences from there on,
    // and the next line outside code in the reading that has them.
    let mut best = vec![(0, lines.len()); lines.len() + 1];
    for index in (1..lines.len()).rev() {
        let mut choice = (best[index + 1].0, index + 1);
        let fence = lines[index].fence.as_ref();
        if let Some(open) = fence.filter(|_| heading(lines, index).is_none()) {
            // Prose can start with backticks when more follow on the line.
            choice.0 += usize::from(!open.info.contains('`'));
            // Of equally good closers, the last one has the longest fence.
            let block = closers(lines, index)
                .into_iter()
                .map(|closer| (best[closer + 1].0, closer + 1))
                .reduce(
                    |kept, next| if next.0 <= kept.0 { next } else { kept },
                );
            if let Some(block) = block {
                // On a tie, only a possible inline span stays prose.
                if block.0 + usize::from(open.maybe_span) <= choice.0 {
                    choice = block;
                }
            }
        }
        best[index] = choice;
    }

    let mut found = Vec::new();
    let mut index = 1;
    while index < lines.len() {
        if let Some(title) = heading(lines, index) {
            found.push((index, title));
        }
        index = best[index].1;
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    type Parts<'a> = Vec<(Option<&'a str>, &'a str)>;

    /// Join parts as the writer does.
    fn join(parts: &[(Option<&str>, &str)]) -> String {
        parts
            .iter()
            .map(|(heading, text)| match heading {
                None => (*text).to_string(),
                Some(heading) if text.is_empty() => format!("{heading}:"),
                Some(heading) => format!("{heading}:\n{text}"),
            })
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    /// Fence code as the writer does, with every line at the same indent.
    fn code(indent: &str, info: &str, body: &str) -> String {
        let longest = backtick_runs(body).max().unwrap_or(0);
        let fence = "`".repeat(MIN_FENCE_LEN.max(longest + 1));
        format!("{fence}{info}\n{body}\n{fence}")
            .split('\n')
            .map(|line| format!("{indent}{line}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[track_caller]
    fn assert_round_trip(parts: Parts<'_>) {
        let value = join(&parts);
        assert_eq!(split_headed(&value), parts, "{value}");
    }

    #[test]
    fn splits_the_title_block_and_each_heading() {
        assert_round_trip(vec![
            (
                None,
                "Snooze chip\nTask: a.md#^b · in a\nCreated: 2026-12-26",
            ),
            (Some("Requirements"), "1. [ ] Move the chip\n  - note"),
            (Some("Notes"), "- Think hard"),
            (Some("The Goal"), "- One line\n- All badges"),
        ]);
    }

    #[test]
    fn a_value_without_headings_is_one_part() {
        for value in [
            "",
            "Title",
            "Title:",
            "Title\nNotes:\n- x",
            "\nNotes:",
            "Title\n\n Notes:",
            "Title\n\nNotes: ",
            "Title\n\nNotes",
            "Title\n\n:",
            "Title\n \nNotes:",
        ] {
            assert_eq!(split_headed(value), [(None, value)], "{value:?}");
        }
    }

    #[test]
    fn any_title_can_be_a_heading() {
        for title in [
            "One two three four five six",
            "follow-ups",
            "What's next?",
            "🎯 aim",
            "Ends in a colon:",
            "::",
            "`code` first",
            "```sh",
            "```make``` first",
            "- dash",
        ] {
            assert_round_trip(vec![
                (None, "Title"),
                (Some(title), "- a"),
                (Some("Notes"), "- b"),
            ]);
        }
    }

    #[test]
    fn the_first_line_is_always_title_text() {
        for title in ["Ship it:", "```sh", "````", "```make``` it:"] {
            assert_round_trip(vec![
                (None, title),
                (Some("Notes"), "```\ncode\n```\n- b"),
            ]);
        }
    }

    #[test]
    fn empty_sections_keep_their_place() {
        assert_round_trip(vec![
            (None, "Title"),
            (Some("Notes"), ""),
            (Some("The Goal"), ""),
            (Some("Next"), "- a"),
            (Some("Last"), ""),
        ]);
    }

    #[test]
    fn only_a_heading_after_a_blank_line_outside_code_counts() {
        let value = "Title\n\nThe Goal:\n```sh\nls\n\nNotes:\n- x\n```\nNotes:\n- y\n\nNotes:\n- z";
        assert_eq!(
            split_headed(value),
            [
                (None, "Title"),
                (
                    Some("The Goal"),
                    "```sh\nls\n\nNotes:\n- x\n```\nNotes:\n- y"
                ),
                (Some("Notes"), "- z"),
            ]
        );
    }

    #[test]
    fn code_hides_headings_whatever_its_fence() {
        let decoy = "a\n\nNotes:\n- x";
        let nested = "````md\n```\na\n```\n\nNotes:\n````\n\nNotes:";
        for body in [decoy, nested, "", "\n\nNotes:", "```\n\nNotes:\n```"] {
            for info in [
                "",
                "sh",
                "sh:",
                "x`y",
                "`",
                "`x",
                "```",
                "foo```bar",
                "foo```bar```",
                "`x````y",
                "a````b`````c",
            ] {
                for indent in ["", "  ", "    "] {
                    let block = code(indent, info, body);
                    let adjacent = format!("{block}\n{block}");
                    for text in [&block, &adjacent] {
                        assert_round_trip(vec![
                            (None, "Title"),
                            (Some("The Goal"), text),
                            (Some("Notes"), "- real"),
                        ]);
                    }
                }
            }
        }
    }

    #[test]
    fn unmatched_fences_and_inline_spans_are_prose() {
        for text in [
            "```sh\nnever closed",
            "```sh\nclosed deeper\n  ```",
            "  ```sh\nclosed shallower\n```",
            "```\ntoo long\n````",
            "```sh\ntrailing space\n``` ",
            "```make``` runs it",
            "````a``` b",
            "``\nshort\n``",
        ] {
            assert_round_trip(vec![
                (None, "Title"),
                (Some("The Goal"), text),
                (Some("Notes"), "- real"),
            ]);
        }
    }

    #[test]
    fn an_opener_that_fits_two_closers_leaves_no_fence_unmatched() {
        // Read as a longer fence, each first line would swallow the heading.
        for first in ["````a``` b", "````x\n\n```"] {
            assert_round_trip(vec![
                (None, "Title"),
                (Some("The Goal"), first),
                (Some("Notes"), &code("", "", "a\n```\n\nb\n```")),
                (Some("Last"), "- real"),
            ]);
        }
    }

    #[test]
    fn a_language_that_looks_like_an_inline_span_still_opens_a_block() {
        let body = "bar a\n\nNotes: b\n\nNotes:\n- decoy\n";
        for info in ["sh", "`x", "x`y", "foo```bar"] {
            for indent in ["", "  "] {
                let block = code(indent, info, body);
                assert_round_trip(vec![
                    (None, "Line up the badges"),
                    (Some("Notes"), &format!("- Look\n{block}")),
                    (Some("The Goal"), "- One line"),
                ]);
                // Adjacent blocks, and sections without text around them.
                assert_round_trip(vec![
                    (None, "Line up the badges"),
                    (Some("Notes"), ""),
                    (Some("The Goal"), &format!("{block}\n{block}\n{block}")),
                    (Some("Later"), ""),
                    (Some("Last"), &block),
                ]);
            }
        }
    }

    #[test]
    fn an_inline_span_stays_prose_above_another_block() {
        let block = "a\n\nNotes:\n- decoy";
        for prose in ["```make``` runs it", "````a```` and ```b```"] {
            for info in ["", "sh", "`x", "foo```bar"] {
                for (above, below) in [("", ""), ("", "  "), ("  ", "")] {
                    let text =
                        format!("{above}{prose}\n{}", code(below, info, block));
                    assert_round_trip(vec![
                        (None, "Title"),
                        (Some("The Goal"), &text),
                        (Some("Notes"), "- real"),
                    ]);
                }
            }
        }
    }

    #[test]
    fn a_possible_span_needs_a_closer_that_fits() {
        // No closer, one at another indent, one too long, and one no longer
        // than a run in the body: each leaves the line prose.
        for text in [
            "```foo```bar\nnever closed",
            "```foo```bar\nclosed deeper\n  ```",
            "```foo```bar\ntoo long\n````",
            "```foo```bar\na ``` run\n```",
        ] {
            assert_round_trip(vec![
                (None, "Title"),
                (Some("Notes"), text),
                (Some("The Goal"), "- real"),
            ]);
        }
    }

    #[test]
    fn a_possible_span_is_prose_when_both_readings_fit() {
        // Either reading leaves one fence unmatched: `sh` when the first line
        // opens a block, and the last line when it does not.
        let rest = "````\n```sh\n````\nx\n````";
        let split = |first: &str| {
            let value =
                format!("Title\n\nNotes:\n{first}\n\nThe Goal:\n{rest}");
            split_headed(&value).len()
        };
        assert_eq!(split("````foo````bar"), 3);
        // This one is no inline span, so the block wins and hides the heading.
        assert_eq!(split("````foo```bar"), 2);
    }

    #[test]
    fn every_mix_of_rows_splits_as_it_was_joined() {
        let rows = [
            "- note".to_string(),
            "ends in a colon:".to_string(),
            "```make``` runs it".to_string(),
            "````a``` b".to_string(),
            code("", "", ""),
            code("", "", "\n\nNotes:\n"),
            code("", "sh", "```\n\nNotes:\n```"),
            code("  ", "", "```\n\nNotes:\n```"),
            code("  ", "x`y", "a\n\nThe Goal:"),
            code("", "`x", "a\n\nThe Goal:"),
            code("", "```", "````\n\nThe Goal:"),
            code("", "foo```bar", "a\n\nThe Goal:"),
        ];
        for first in &rows {
            for second in &rows {
                for third in &rows {
                    for fourth in &rows {
                        let above = format!("{first}\n{second}");
                        assert_round_trip(vec![
                            (None, "Title"),
                            (Some("Notes"), &above),
                            (Some("```js"), third),
                            (Some("The Goal"), fourth),
                        ]);
                    }
                }
            }
        }
    }

    #[test]
    fn a_long_value_of_open_fences_splits_quickly() {
        let mut value = "Title".to_string();
        for ticks in (3..400).rev() {
            value.push_str(&format!("\n{}sh", "`".repeat(ticks)));
        }
        value.push_str(&"\n- row".repeat(20_000));
        value.push_str("\n\nNotes:\n- real");
        let parts = split_headed(&value);
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[1], (Some("Notes"), "- real"));
        assert_eq!(join(&parts), value);
    }
}
