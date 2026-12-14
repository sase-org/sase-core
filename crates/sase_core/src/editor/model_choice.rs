//! Which models a prompt segment picks, and how one more joins them.
//!
//! The launch planner is the judge here. A directive or `%{…}` group can take
//! another model only when planning it alone gives one plain model per run,
//! and an addition counts only when planning the result gives the same models
//! plus the new one. Aliases, efforts, and quoting are therefore right
//! whenever they are right at launch.

use crate::agent_launch::{
    directive_occurrences, plan_agent_launch_fanout, split_named_directive_arg,
    split_top_level_arg_ranges, DirectiveOccurrence,
};
use crate::project_tag::{colon_value_end, ranges_overlap};
use crate::prompt_literal_zone_ranges;

use super::alternation::{
    alternation_body_ranges, alternation_branch_values, scan_alternations,
    AlternationFormWire, AlternationScanWire,
};
use super::exclusion::{
    excluded_literal_and_definition_ranges, position_in_ranges,
};

/// Longest source quoted verbatim in a message.
const MAX_QUOTED_LEN: usize = 60;

/// One `%model`/`%m` directive outside every alternation, with all of its
/// value: `%m:%{opus | sonnet}` is one directive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ModelDirective {
    pub(crate) start: usize,
    pub(crate) end: usize,
    /// The value between `:` or the parentheses; empty when it names none.
    value: (usize, usize),
    is_paren: bool,
    is_backtick_literal: bool,
}

/// The standalone model directives of one segment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SegmentModels {
    pub(crate) directives: Vec<ModelDirective>,
    /// Whether some directive's value has no certain end, such as an
    /// unclosed `%m:%{opus |` or a `%m:{{ model }}` template.
    has_unreadable: bool,
}

/// What adding a model to a segment takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ModelAddition {
    /// The segment picks no model yet, so adding is replacing.
    NoModel,
    /// The segment already runs this model.
    AlreadyPresent,
    /// `text[start..end]` becomes `new_text`.
    Rewrite {
        start: usize,
        end: usize,
        new_text: String,
    },
    Refused {
        reason: String,
    },
}

/// Find the standalone model directives in `segment`.
///
/// Directives inside alternation bodies, literal zones, frontmatter, and
/// Jinja tags are not standalone, and neither is anything overlapping the
/// typed `trigger`.
pub(crate) fn segment_models(
    text: &str,
    segment: (usize, usize),
    trigger: (usize, usize),
) -> SegmentModels {
    let ignored = excluded_literal_and_definition_ranges(text);
    let bodies = alternation_body_ranges(text);
    let mut models = SegmentModels::default();
    for occurrence in directive_occurrences(text).unwrap_or_default() {
        if occurrence.canonical_name != "model"
            || occurrence.start < segment.0
            || occurrence.start >= segment.1
            || position_in_ranges(occurrence.start, &ignored)
            || position_in_ranges(occurrence.start, &bodies)
        {
            continue;
        }
        let directive =
            model_directive(text, &occurrence, &bodies).filter(|directive| {
                directive.end <= segment.1
                    && !ignored.iter().chain([&trigger]).any(|(low, high)| {
                        ranges_overlap(
                            directive.start,
                            directive.end,
                            *low,
                            *high,
                        )
                    })
            });
        match directive {
            Some(directive) => models.directives.push(directive),
            None => models.has_unreadable = true,
        }
    }
    models
}

/// Read one occurrence with its whole value, or `None` when the value has no
/// certain end.
fn model_directive(
    text: &str,
    occurrence: &DirectiveOccurrence,
    bodies: &[(usize, usize)],
) -> Option<ModelDirective> {
    let start = occurrence.start;
    let value_start = value_start(text, occurrence);
    let (value, end) = if occurrence.has_paren_form {
        if !occurrence.paren_closed {
            return None;
        }
        ((value_start, occurrence.end - 1), occurrence.end)
    } else if occurrence.has_plus_suffix || !text[..value_start].ends_with(':')
    {
        ((occurrence.end, occurrence.end), occurrence.end)
    } else {
        // The launch grammar ends a colon value at the first character a
        // model id cannot hold, which is right for `%m:opus.` in prose. An
        // alternation is part of the value, though, so it extends the span.
        let whole_end = colon_value_end(text, value_start)?;
        let wraps_alternation = bodies
            .iter()
            .any(|(body, _)| value_start <= *body && *body < whole_end);
        let end = if occurrence.is_bare || wraps_alternation {
            whole_end
        } else {
            occurrence.end
        };
        ((value_start, end), end)
    };
    Some(ModelDirective {
        start,
        end,
        value,
        is_paren: occurrence.has_paren_form,
        is_backtick_literal: occurrence.from_backtick_literal,
    })
}

/// Byte offset one past the directive's `:` or `(`, or past its name when it
/// has neither.
fn value_start(text: &str, occurrence: &DirectiveOccurrence) -> usize {
    let name_start = occurrence.start + 1;
    let name_end = name_start
        + text[name_start..]
            .bytes()
            .take_while(|byte| byte.is_ascii_alphanumeric() || *byte == b'_')
            .count();
    match text.as_bytes().get(name_end) {
        Some(b':' | b'(') => name_end + 1,
        _ => name_end,
    }
}

/// Whether `pos` sits inside an alternation that is a model directive's
/// value, as in `%m:%{opus | =so}`. A model written there is a bare value.
///
/// An unclosed `%m:%{opus | =so` counts up to the end of its line, because
/// that is what the prompt looks like while the value is being typed.
pub(crate) fn position_in_model_value(text: &str, pos: usize) -> bool {
    let enclosing: Vec<usize> = scan_alternations(text)
        .iter()
        .filter(|record| {
            record.opener_end <= pos
                && match record.close {
                    Some(close) => pos < close,
                    None => !text[record.opener_end..pos].contains('\n'),
                }
        })
        .map(|record| record.marker_start)
        .collect();
    !enclosing.is_empty()
        && directive_occurrences(text).unwrap_or_default().iter().any(
            |occurrence| {
                occurrence.canonical_name == "model"
                    && enclosing.contains(&value_start(text, occurrence))
            },
        )
}

/// Plan adding `value` to the models `segment` already picks.
///
/// `same_model` decides whether two spellings name one model.
pub(crate) fn plan_model_addition(
    text: &str,
    segment: (usize, usize),
    trigger: (usize, usize),
    value: &str,
    same_model: impl Fn(&str, &str) -> bool,
) -> ModelAddition {
    let models = segment_models(text, segment, trigger);
    if models.has_unreadable {
        return refuse(
            "The model directive here is not finished, so no other model can \
             join it",
        );
    }
    let groups = model_groups(text, segment, &models.directives);
    let directives: Vec<&ModelDirective> = models
        .directives
        .iter()
        .filter(|directive| !names_no_model(text, directive))
        .collect();
    let source =
        match (directives.as_slice(), groups.as_slice()) {
            ([], []) => return ModelAddition::NoModel,
            ([directive], []) => match directive_source(text, directive) {
                Ok(source) => source,
                Err(reason) => return refuse(reason),
            },
            ([], [group]) => AdditionSource {
                start: group.marker_start,
                end: group.close.map_or(group.opener_end, |close| close + 1),
                shape: SourceShape::Group(group.clone()),
            },
            _ => return refuse(
                "The prompt sets its model in more than one place. Keep one, \
                 then add another",
            ),
        };
    add_to_source(text, &source, value, same_model)
}

/// The one directive or group that a new model joins.
#[derive(Debug, Clone)]
struct AdditionSource {
    start: usize,
    end: usize,
    shape: SourceShape,
}

#[derive(Debug, Clone)]
enum SourceShape {
    /// `%m:opus`: wrapping turns the value into an alternation.
    Single,
    /// `` %m:`opus@high` ``: the backticks must stay around the directive
    /// value, so each model gets its own directive.
    Literal,
    /// `%m:%{opus | sonnet}`: branches are bare model values.
    Wrapped(AlternationScanWire),
    /// `%{%m:opus | %m:sonnet}`: branches are whole model directives.
    Group(AlternationScanWire),
}

fn directive_source(
    text: &str,
    directive: &ModelDirective,
) -> Result<AdditionSource, String> {
    let quoted = quote(&text[directive.start..directive.end]);
    let (value_start, value_end) = directive.value;
    let mut value = (value_start, value_end);
    if directive.is_paren {
        let inner = &text[value_start..value_end];
        let arguments: Vec<(usize, usize)> =
            split_top_level_arg_ranges(inner, ',')
                .0
                .into_iter()
                .map(|(start, end)| {
                    trimmed_span(text, value_start + start, value_start + end)
                })
                .filter(|(start, end)| start < end)
                .collect();
        if arguments.iter().any(|(start, end)| {
            split_named_directive_arg(&text[*start..*end]).0.is_some()
        }) {
            return Err(format!(
                "{quoted} has keyword arguments, so no other model can join \
                 it"
            ));
        }
        let [argument] = arguments.as_slice() else {
            return Err(format!(
                "{quoted} lists several models in a way that no longer \
                 launches, so no other model can join it"
            ));
        };
        value = *argument;
    }
    let shape = if directive.is_backtick_literal {
        SourceShape::Literal
    } else {
        let inside: Vec<AlternationScanWire> = scan_alternations(text)
            .into_iter()
            .filter(|record| {
                value.0 <= record.marker_start && record.marker_start < value.1
            })
            .collect();
        match inside.first() {
            None => SourceShape::Single,
            Some(record)
                if record.marker_start == value.0
                    && record.close.map(|close| close + 1) == Some(value.1) =>
            {
                SourceShape::Wrapped(record.clone())
            }
            Some(_) => {
                return Err(format!(
                    "{quoted} mixes a model name with alternatives, so no \
                     other model can join it"
                ))
            }
        }
    };
    Ok(AdditionSource {
        start: directive.start,
        end: directive.end,
        shape,
    })
}

fn add_to_source(
    text: &str,
    source: &AdditionSource,
    value: &str,
    same_model: impl Fn(&str, &str) -> bool,
) -> ModelAddition {
    let current = &text[source.start..source.end];
    let quoted = quote(current);
    if let SourceShape::Wrapped(record) | SourceShape::Group(record) =
        &source.shape
    {
        if !record.branch_names.is_empty() {
            return refuse(format!(
                "The branches of {quoted} are named, so add the model there \
                 by hand"
            ));
        }
    }
    // An empty model run is what launch makes of a one-branch `%m:%{opus}`;
    // adding a second branch is exactly the fix for it.
    let allow_empty = matches!(source.shape, SourceShape::Wrapped(_));
    let Some(models) = launch_models(current, allow_empty) else {
        return refuse(match source.shape {
            SourceShape::Single | SourceShape::Literal => format!(
                "{quoted} is not a plain model name, so no other model can \
                 join it"
            ),
            SourceShape::Wrapped(_) | SourceShape::Group(_) => format!(
                "{quoted} does not hold just one model in each branch, so \
                 add the model there by hand"
            ),
        });
    };
    if models.iter().any(|model| {
        !(model.is_literal && model.value.contains('@'))
            && same_model(&model.value, value)
    }) {
        return ModelAddition::AlreadyPresent;
    }

    let new_text = match &source.shape {
        SourceShape::Single => {
            let name = current
                .trim_start_matches('%')
                .split([':', '('])
                .next()
                .unwrap_or("m");
            let first = models.first().map_or("", |model| &model.value);
            format!("%{name}:%{{{first} | {value}}}")
        }
        SourceShape::Literal => {
            format!("%{{{current} | %m:{value}}}")
        }
        SourceShape::Wrapped(record) => {
            append_branch(text, source, record, value)
        }
        SourceShape::Group(record) => {
            append_branch(text, source, record, &format!("%m:{value}"))
        }
    };
    let mut expected = models;
    expected.push(LaunchModel {
        value: value.to_string(),
        is_literal: false,
    });
    if launch_models(&new_text, false).as_ref() != Some(&expected) {
        return refuse(format!(
            "`{value}` cannot be listed next to {quoted}, so add the model \
             by hand"
        ));
    }
    ModelAddition::Rewrite {
        start: source.start,
        end: source.end,
        new_text,
    }
}

/// `source` with one more branch after its last non-blank one.
///
/// Blank branches after that are dropped: launch ignores them, and in
/// `%m:%{opus | }` the blank is where the next model was going to go.
fn append_branch(
    text: &str,
    source: &AdditionSource,
    record: &AlternationScanWire,
    branch: &str,
) -> String {
    let close = record.close.unwrap_or(source.end);
    let branches = alternation_branch_values(text, record, close);
    let last_filled = branches.iter().rposition(|(start, end)| start < end);
    let (insert_at, separator, resume_at) = match last_filled {
        None => (record.opener_end, "", close),
        Some(index) => {
            let insert_at = branches[index].1;
            let is_last = index + 1 == branches.len();
            let separator = match record.form {
                AlternationFormWire::Brace => " | ",
                AlternationFormWire::Paren => ", ",
            };
            (
                insert_at,
                separator,
                if is_last { insert_at } else { close },
            )
        }
    };
    format!(
        "{}{separator}{branch}{}",
        &text[source.start..insert_at],
        &text[resume_at..source.end],
    )
}

/// One model a launch of a directive or group would run.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LaunchModel {
    /// The value as launch reads it, with any `@effort`.
    value: String,
    is_literal: bool,
}

/// The models launch plans for `source`, in order.
///
/// `None` unless every run is exactly one model directive with one plain
/// value; `allow_empty` also skips runs whose directive names no model.
fn launch_models(source: &str, allow_empty: bool) -> Option<Vec<LaunchModel>> {
    let plan = plan_agent_launch_fanout(source, Some("model")).ok()?;
    let prompts: Vec<&str> = if plan.slots.is_empty() {
        vec![source]
    } else {
        plan.slots.iter().map(|slot| slot.prompt.as_str()).collect()
    };
    let mut models = Vec::new();
    for prompt in prompts {
        let prompt = prompt.trim();
        let occurrences = directive_occurrences(prompt).ok()?;
        let [occurrence] = occurrences.as_slice() else {
            return None;
        };
        if occurrence.canonical_name != "model" || occurrence.start != 0 {
            return None;
        }
        let values: Vec<&String> = occurrence
            .args
            .iter()
            .filter(|arg| !arg.is_empty())
            .collect();
        if allow_empty
            && values.is_empty()
            && matches!(&prompt[occurrence.end..], "" | ":")
        {
            continue;
        }
        let [value] = values.as_slice() else {
            return None;
        };
        let is_plain = !value.contains(|ch: char| {
            ch.is_whitespace() || matches!(ch, '(' | ')' | ',' | '=')
        });
        if occurrence.end != prompt.len() || !is_plain {
            return None;
        }
        models.push(LaunchModel {
            value: (*value).clone(),
            is_literal: occurrence.from_backtick_literal,
        });
    }
    Some(models)
}

/// Outermost alternations of `segment` that pick a model in some branch.
/// Those that are a standalone directive's own value do not count.
fn model_groups(
    text: &str,
    segment: (usize, usize),
    directives: &[ModelDirective],
) -> Vec<AlternationScanWire> {
    scan_alternations(text)
        .into_iter()
        .filter(|record| {
            record.depth == 0
                && segment.0 <= record.marker_start
                && record.marker_start < segment.1
                && !directives.iter().any(|directive| {
                    directive.start <= record.marker_start
                        && record.marker_start < directive.end
                })
                && picks_model(text, record)
        })
        .collect()
}

/// Whether some branch of `record` holds a model directive.
///
/// Each branch value is scanned on its own, which gives a labeled
/// `name=%m:opus` the same left boundary it has once launch renders it.
fn picks_model(text: &str, record: &AlternationScanWire) -> bool {
    let Some(close) = record.close else {
        return false;
    };
    alternation_branch_values(text, record, close)
        .into_iter()
        .map(|(start, end)| &text[start..end])
        .any(|branch| {
            let zones = prompt_literal_zone_ranges(branch);
            directive_occurrences(branch)
                .unwrap_or_default()
                .iter()
                .any(|occurrence| {
                    occurrence.canonical_name == "model"
                        && !position_in_ranges(occurrence.start, &zones)
                })
                || scan_alternations(branch)
                    .iter()
                    .any(|nested| picks_model(branch, nested))
        })
}

fn names_no_model(text: &str, directive: &ModelDirective) -> bool {
    let value = text[directive.value.0..directive.value.1].trim();
    value.is_empty()
        || value == "``"
        || scan_alternations(value).first().is_some_and(|record| {
            record.marker_start == 0
                && record.close.is_some_and(|close| {
                    close + 1 == value.len()
                        && alternation_branch_values(value, record, close)
                            .iter()
                            .all(|(start, end)| start == end)
                })
        })
}

fn trimmed_span(text: &str, start: usize, end: usize) -> (usize, usize) {
    let value = &text[start..end];
    let lead = value.len() - value.trim_start().len();
    let trimmed = value.trim().len();
    (start + lead, start + lead + trimmed)
}

fn quote(source: &str) -> String {
    if source.len() > MAX_QUOTED_LEN || source.contains('\n') {
        "the model setting".to_string()
    } else {
        format!("`{source}`")
    }
}

fn refuse(reason: impl Into<String>) -> ModelAddition {
    ModelAddition::Refused {
        reason: reason.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::editor::{
        model_shortcut_edit_with_mode, CompletionAcceptModeWire,
        CompletionAcceptStatusWire, DocumentSnapshot, EditorTextEdit,
        ModelShortcutEditWire,
    };
    use crate::model_completion::ModelCompletionEntryWire;

    fn entry(
        value: &str,
        kind: &str,
        provider: &str,
    ) -> ModelCompletionEntryWire {
        ModelCompletionEntryWire {
            value: value.to_string(),
            kind: kind.to_string(),
            provider: provider.to_string(),
            ..ModelCompletionEntryWire::default()
        }
    }

    fn catalog() -> Vec<ModelCompletionEntryWire> {
        vec![
            entry("opus", "model", "claude"),
            entry("sonnet", "model", "claude"),
            entry("haiku", "model", "claude"),
            entry("shared", "model", "claude"),
            entry("shared", "model", "agy"),
            entry("openai/gpt-5", "model", "opencode"),
            entry("odd+name", "model", "codex"),
            entry("claude/", "provider", "claude"),
            entry("@small", "implicit_alias", ""),
            entry("@large", "user_alias", ""),
        ]
    }

    /// Plan accepting `selected` at the `‸` marker.
    fn plan(
        marked: &str,
        selected: &str,
        mode: CompletionAcceptModeWire,
    ) -> (String, ModelShortcutEditWire) {
        let cursor = marked.find('‸').unwrap();
        let text = marked.replace('‸', "");
        let position = DocumentSnapshot::new(&text)
            .byte_offset_to_position(cursor)
            .unwrap();
        let planned = model_shortcut_edit_with_mode(
            &text,
            position,
            &catalog(),
            selected,
            mode,
        )
        .unwrap_or_else(|| panic!("expected a plan for {marked:?}"));
        (text, planned)
    }

    /// The edited prompt with the planned caret marked as `‸`.
    fn applied(text: &str, planned: &ModelShortcutEditWire) -> String {
        let document = DocumentSnapshot::new(text);
        let offset =
            |position| document.position_to_byte_offset(position).unwrap();
        let mut edits: Vec<&EditorTextEdit> = std::iter::once(&planned.edit)
            .chain(&planned.additional_edits)
            .collect();
        edits.sort_by_key(|edit| offset(edit.range.start));
        let mut out = String::new();
        let mut pos = 0;
        for edit in edits {
            let start = offset(edit.range.start);
            assert!(pos <= start, "edits overlap in {text:?}");
            out.push_str(&text[pos..start]);
            out.push_str(&edit.new_text);
            pos = offset(edit.range.end);
        }
        out.push_str(&text[pos..]);
        let caret = DocumentSnapshot::new(&out)
            .position_to_byte_offset(planned.caret)
            .unwrap();
        out.insert(caret, '‸');
        out
    }

    fn add(marked: &str, selected: &str) -> String {
        let (text, planned) =
            plan(marked, selected, CompletionAcceptModeWire::Add);
        assert_eq!(
            (planned.status, &planned.message),
            (CompletionAcceptStatusWire::Applied, &None),
            "{marked:?}"
        );
        applied(&text, &planned)
    }

    fn refusal(marked: &str, selected: &str) -> String {
        let (text, planned) =
            plan(marked, selected, CompletionAcceptModeWire::Add);
        assert_eq!(
            planned.status,
            CompletionAcceptStatusWire::Refused,
            "{marked:?}"
        );
        assert_eq!(applied(&text, &planned), marked, "changed {marked:?}");
        planned.message.unwrap()
    }

    #[test]
    fn add_wraps_a_lone_value() {
        for (marked, selected, expected) in [
            ("%m:opus Fix ==ha‸", "haiku", "%m:%{opus | haiku} ‸Fix "),
            ("%m:opus ==ha‸ Fix", "haiku", "%m:%{opus | haiku} ‸Fix"),
            ("%m:opus ==ha‸", "haiku", "%m:%{opus | haiku} ‸"),
            ("Fix ==ha‸ %m:opus", "haiku", "Fix %m:%{opus | haiku} ‸"),
            ("%m:opus\nFix ==ha‸", "haiku", "%m:%{opus | haiku} ‸\nFix "),
            (
                "%model:opus Fix ==ha‸",
                "haiku",
                "%model:%{opus | haiku} ‸Fix ",
            ),
            ("%m(opus) Fix ==ha‸", "haiku", "%m:%{opus | haiku} ‸Fix "),
            (
                "%m(\"opus\") Fix ==ha‸",
                "haiku",
                "%m:%{opus | haiku} ‸Fix ",
            ),
            ("Use %m:opus. ==ha‸", "haiku", "Use %m:%{opus | haiku}‸. "),
            ("é %m:opus Füx ==ha‸", "haiku", "é %m:%{opus | haiku} ‸Füx "),
            // Aliases, efforts, and provider-qualified ids survive.
            ("%m:@small Fix ==ha‸", "haiku", "%m:%{@small | haiku} ‸Fix "),
            (
                "%m:opus@high Fix =la‸",
                "@large",
                "%m:%{opus@high | @large} ‸Fix ",
            ),
            (
                "%m:openai/gpt-5 Fix ==claude/op‸",
                "claude/opus",
                "%m:%{openai/gpt-5 | claude/opus} ‸Fix ",
            ),
            // A literal keeps its backticks around the directive value.
            (
                "%m:`odd@high` Fix ==ha‸",
                "haiku",
                "%{%m:`odd@high` | %m:haiku} ‸Fix ",
            ),
        ] {
            assert_eq!(add(marked, selected), expected, "{marked:?}");
        }
    }

    #[test]
    fn add_appends_to_a_wrapped_value() {
        for (marked, expected) in [
            (
                "%m:%{opus | sonnet} Fix ==ha‸",
                "%m:%{opus | sonnet | haiku} ‸Fix ",
            ),
            ("%m:%{opus|sonnet} ==ha‸", "%m:%{opus|sonnet | haiku} ‸"),
            (
                "%m:%{ opus | sonnet } ==ha‸",
                "%m:%{ opus | sonnet | haiku } ‸",
            ),
            ("%m:%(opus, sonnet) ==ha‸", "%m:%(opus, sonnet, haiku) ‸"),
            (
                "%m:%alt(opus, sonnet) ==ha‸",
                "%m:%alt(opus, sonnet, haiku) ‸",
            ),
            (
                "%m(%{opus | sonnet}) ==ha‸",
                "%m(%{opus | sonnet | haiku}) ‸",
            ),
            (
                "%m:%{@small | opus@high} ==ha‸",
                "%m:%{@small | opus@high | haiku} ‸",
            ),
            // A blank branch is where the next model was going to go.
            ("%m:%{opus | } ==ha‸", "%m:%{opus | haiku} ‸"),
            ("%m:%{opus} ==ha‸", "%m:%{opus | haiku} ‸"),
        ] {
            assert_eq!(add(marked, "haiku"), expected, "{marked:?}");
        }
    }

    #[test]
    fn add_appends_to_a_group_of_model_directives() {
        for (marked, expected) in [
            (
                "%{%m:opus | %m:sonnet} Fix ==ha‸",
                "%{%m:opus | %m:sonnet | %m:haiku} ‸Fix ",
            ),
            (
                "%alt(%m:opus, %model:sonnet) Fix ==ha‸",
                "%alt(%m:opus, %model:sonnet, %m:haiku) ‸Fix ",
            ),
            (
                "%{\n  %m:opus |\n  %m:sonnet\n} Fix ==ha‸",
                "%{\n  %m:opus |\n  %m:sonnet | %m:haiku\n} ‸Fix ",
            ),
            // An unrelated group is not a model choice.
            (
                "%{%m:opus | %m:sonnet} %{Fix | Add} it ==ha‸",
                "%{%m:opus | %m:sonnet | %m:haiku} ‸%{Fix | Add} it ",
            ),
            (
                "%{+bob-cli | +sase} %m:opus Fix ==ha‸",
                "%{+bob-cli | +sase} %m:%{opus | haiku} ‸Fix ",
            ),
        ] {
            assert_eq!(add(marked, "haiku"), expected, "{marked:?}");
        }
    }

    #[test]
    fn add_without_a_model_is_a_replace() {
        for marked in [
            "Fix ==ha‸",
            "Fix ==ha‸ now",
            "%m Fix ==ha‸",
            "%m: Fix ==ha‸",
            "%m:%{} Fix ==ha‸",
            "%{Fix | Add} it ==ha‸",
            "`%m:opus` is quoted ==ha‸",
            "%{say `%m:opus` | nothing} ==ha‸",
            "%m:opus\n---\nFix ==ha‸",
            // Inside a branch, the branch is the edit boundary.
            "%{Use ==ha‸ | other} %m:opus",
            "%m:%{opus | ==ha‸}",
        ] {
            let (text, replace) =
                plan(marked, "haiku", CompletionAcceptModeWire::Replace);
            let (_, added) =
                plan(marked, "haiku", CompletionAcceptModeWire::Add);
            assert_eq!(added, replace, "{marked:?}");
            assert_eq!(added.status, CompletionAcceptStatusWire::Applied);
            assert!(applied(&text, &added).contains("haiku"), "{marked:?}");
        }
    }

    #[test]
    fn add_reports_a_model_that_is_already_there() {
        for (marked, selected, expected) in [
            ("%m:haiku Fix ==ha‸", "haiku", "%m:haiku Fix ‸"),
            ("%m:haiku ==ha‸ Fix", "haiku", "%m:haiku ‸Fix"),
            (
                "%m:%{opus | haiku} Fix ==ha‸",
                "haiku",
                "%m:%{opus | haiku} Fix ‸",
            ),
            (
                "%{%m:opus | %m:haiku} Fix ==ha‸",
                "haiku",
                "%{%m:opus | %m:haiku} Fix ‸",
            ),
            ("%m:@small Fix =sm‸", "@small", "%m:@small Fix ‸"),
            // Only one provider lists `opus`, so both spellings name it.
            ("%m:opus Fix ==claude/op‸", "claude/opus", "%m:opus Fix ‸"),
            ("%m:claude/opus Fix ==op‸", "opus", "%m:claude/opus Fix ‸"),
        ] {
            let (text, planned) =
                plan(marked, selected, CompletionAcceptModeWire::Add);
            assert_eq!(
                planned.status,
                CompletionAcceptStatusWire::AlreadyPresent,
                "{marked:?}"
            );
            assert_eq!(
                planned.message,
                Some(format!("{selected} is already included"))
            );
            assert_eq!(applied(&text, &planned), expected, "{marked:?}");
        }
    }

    #[test]
    fn add_keeps_distinct_runs_of_related_models() {
        for (marked, selected, expected) in [
            ("%m:haiku@high ==ha‸", "haiku", "%m:%{haiku@high | haiku} ‸"),
            (
                "%m:shared ==claude/sh‸",
                "claude/shared",
                "%m:%{shared | claude/shared} ‸",
            ),
        ] {
            assert_eq!(add(marked, selected), expected, "{marked:?}");
        }
    }

    #[test]
    fn add_refuses_what_it_cannot_extend() {
        for (marked, reason) in [
            ("%m(opus, small=haiku) Fix ==ha‸", "keyword arguments"),
            ("%m(small=opus) Fix ==ha‸", "keyword arguments"),
            ("%m(opus, sonnet) Fix ==ha‸", "several models"),
            ("%{%m:opus quickly | %m:sonnet} ==ha‸", "just one model"),
            ("%{%m:opus | no model} ==ha‸", "just one model"),
            ("%{%m:opus %auto | %m:sonnet} ==ha‸", "just one model"),
            ("%{%m:opus} ==ha‸", "just one model"),
            (
                "%{%m(opus, small=haiku) | %m:sonnet} ==ha‸",
                "just one model",
            ),
            ("%m:%{opus now | sonnet} ==ha‸", "just one model"),
            ("%m:claude/%{opus | sonnet} ==ha‸", "mixes a model name"),
            ("%m:%{a=opus | b=sonnet} ==ha‸", "named"),
            ("%{a=%m:opus | b=%m:sonnet} ==ha‸", "named"),
            ("%m:opus Fix %m:sonnet ==ha‸", "more than one place"),
            (
                "%m:opus %{%m:opus | %m:sonnet} ==ha‸",
                "more than one place",
            ),
            (
                "%{%m:opus | %m:sonnet} %{%m:a | %m:b} ==ha‸",
                "more than one",
            ),
            ("%m:{{ model }} Fix ==ha‸", "not finished"),
            ("%m:%{opus | sonnet\nFix ==ha‸", "not finished"),
        ] {
            let message = refusal(marked, "haiku");
            assert!(message.contains(reason), "{marked:?}: {message}");
        }
        // Launch reads `%m:odd+name` as `odd`, so wrapping it would lie.
        let message = refusal("%m:opus Fix ==odd‸", "odd+name");
        assert!(message.contains("`odd+name` cannot be listed"), "{message}");
    }

    #[test]
    fn added_models_plan_to_the_right_agents() {
        for (marked, selected, expected) in [
            ("%m:@small Fix ==ha‸", "haiku", vec!["@small", "haiku"]),
            ("%m:opus@high Fix =la‸", "@large", vec!["opus", "@large"]),
            (
                "%m:%{@small | opus@high} Fix ==ha‸",
                "haiku",
                vec!["@small", "opus", "haiku"],
            ),
            (
                "%m:`odd@high` Fix ==ha‸",
                "haiku",
                vec!["odd@high", "haiku"],
            ),
            (
                "%{%m:opus | %m:sonnet} Fix ==ha‸",
                "haiku",
                vec!["opus", "sonnet", "haiku"],
            ),
        ] {
            let prompt = add(marked, selected).replace('‸', "");
            let plan = plan_agent_launch_fanout(&prompt, None).unwrap();
            let models: Vec<&str> = plan
                .slots
                .iter()
                .map(|slot| slot.model.as_deref().unwrap())
                .collect();
            assert_eq!(models, expected, "{marked:?}");
        }
        // Efforts stay on the directive that each agent launches with.
        let prompt = add("%m:opus@high Fix ==ha‸", "haiku").replace('‸', "");
        let plan = plan_agent_launch_fanout(&prompt, None).unwrap();
        assert!(plan.slots[0].prompt.starts_with("%m:opus@high Fix"));
        assert!(plan.slots[1].prompt.starts_with("%m:haiku Fix"));
    }
}
