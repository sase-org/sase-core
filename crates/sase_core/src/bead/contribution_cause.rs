//! Why a contribution did not end as done: a kind, and one public line.
//!
//! A bead store can be public, so the text never holds a full path.

use serde::{Deserialize, Serialize};

use super::wire::{validate_snake_case_slug, BeadError};

/// Longest cause text, in Unicode scalar values (`char`s).
pub const BEAD_CONTRIBUTION_CAUSE_TEXT_MAX_CHARS: usize = 160;
const KIND_MAX_LEN: usize = 64;

/// Why an agent's work ended the way it did.
///
/// `kind` is plain text on purpose: a kind that a later version adds still
/// loads here and survives a rewrite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadContributionCauseWire {
    pub kind: String,
    /// The detail, when the kind alone does not say enough.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
}

impl BeadContributionCauseWire {
    /// Return the cause as it is stored: trimmed, and without full paths.
    pub(crate) fn cleaned(&self) -> Result<Self, BeadError> {
        let kind = self.kind.trim().to_string();
        validate_snake_case_slug(
            &kind,
            "bead contribution cause kind",
            KIND_MAX_LEN,
        )?;
        let text = self
            .text
            .as_deref()
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .map(shorten_paths);
        Ok(Self { kind, text })
    }

    pub(crate) fn validate(&self) -> Result<(), BeadError> {
        if self.kind.trim().is_empty() {
            return Err(BeadError::validation(
                "bead contribution cause kind cannot be empty or blank",
            ));
        }
        let Some(text) = &self.text else {
            return Ok(());
        };
        if text.trim().is_empty() {
            return Err(BeadError::validation(
                "bead contribution cause text cannot be empty or blank",
            ));
        }
        if text.contains(is_line_break) {
            return Err(BeadError::validation(
                "bead contribution cause text must be one line",
            ));
        }
        let len = text.chars().count();
        if len > BEAD_CONTRIBUTION_CAUSE_TEXT_MAX_CHARS {
            return Err(BeadError::validation(format!(
                "bead contribution cause text must be at most {BEAD_CONTRIBUTION_CAUSE_TEXT_MAX_CHARS} characters: got {len}"
            )));
        }
        Ok(())
    }
}

/// Every character at which Python's `str.splitlines` starts a new line.
fn is_line_break(c: char) -> bool {
    matches!(
        c,
        '\n' | '\r' | '\u{b}' | '\u{c}' | '\u{1c}'
            ..='\u{1e}' | '\u{85}' | '\u{2028}' | '\u{2029}'
    )
}

/// Replace each absolute or home path with its last part.
///
/// Relative paths and web addresses stay as they are.
fn shorten_paths(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(c) = rest.chars().next() {
        // A slash inside a word, as in `src/lib.rs`, starts no path.
        let starts_word = !out.ends_with(|previous: char| {
            previous.is_alphanumeric() || "_-./~".contains(previous)
        });
        if let Some(path) = starts_word
            .then(|| path_at(rest, out.ends_with(':')))
            .flatten()
        {
            let name = path.split('/').rfind(|part| !part.is_empty());
            out.push_str(name.unwrap_or(path));
            rest = &rest[path.len()..];
        } else {
            out.push(c);
            rest = &rest[c.len_utf8()..];
        }
    }
    out
}

/// Return the absolute or home path at the start of *text*.
fn path_at(text: &str, after_colon: bool) -> Option<&str> {
    let home = home_len(text);
    let below = &text[home..];
    let slashes = below.len() - below.trim_start_matches('/').len();
    // `https://host`: these two slashes belong to a web address.
    if slashes == 0 || (home == 0 && after_colon && slashes == 2) {
        return None;
    }
    let end = below
        .find(|c: char| c.is_whitespace() || "'\"`<>()[]{}|,;:".contains(c))
        .unwrap_or(below.len());
    (end > slashes).then(|| &text[..home + end])
}

/// Length of a leading `~`, `~user`, `$HOME` or `${HOME}`.
fn home_len(text: &str) -> usize {
    for variable in ["$HOME", "${HOME}"] {
        if text.starts_with(variable) {
            return variable.len();
        }
    }
    let Some(user) = text.strip_prefix('~') else {
        return 0;
    };
    // `~3/4 done` is a number, not somebody's home.
    if user.starts_with(|c: char| c.is_ascii_digit()) {
        return 0;
    }
    let end = user
        .find(|c: char| !(c.is_alphanumeric() || "_-.".contains(c)))
        .unwrap_or(user.len());
    1 + end
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_paths_keep_only_their_last_part() {
        for (text, expected) in [
            (
                "/home/bryan/.sase/live_reply.md: No such file",
                "live_reply.md: No such file",
            ),
            (
                "can't open '/home/bryan/a b.md'",
                // Only the quotes tell that the blank is part of the path.
                "can't open 'a b.md'",
            ),
            ("read ~/notes/todo.md, then", "read todo.md, then"),
            ("~bryan/notes/todo.md", "todo.md"),
            ("$HOME/x/y.py and ${HOME}/z.py", "y.py and z.py"),
            ("cwd=/srv/work/", "cwd=work"),
            ("(/tmp/a.py:12)", "(a.py:12)"),
            ("PATH=/usr/bin:/usr/local/bin", "PATH=bin:bin"),
            ("file:///home/bryan/x.py", "file:x.py"),
            ("at //srv/share/x", "at x"),
            ("/données/é.txt", "é.txt"),
            ("/home/bryan/a.py/home/bryan/b.py", "b.py"),
        ] {
            assert_eq!(shorten_paths(text), expected);
            assert_eq!(shorten_paths(expected), expected, "not stable");
        }
    }

    #[test]
    fn other_slashes_and_tildes_stay() {
        for text in [
            "src/sase/axe/standing.py failed",
            "./run and ../other/run",
            "see https://example.com/a/b?c=d",
            "either / or",
            "and/or, 3/4, ~3/4 done",
            "~ and ~bryan",
            "$HOMEPAGE",
            "//",
            "",
        ] {
            assert_eq!(shorten_paths(text), text);
        }
    }
}
