//! Project tag completion in Add mode: one more project, not another one.
//!
//! Adding writes the side-by-side spelling (`+bob-cli +sase`) and nothing
//! else. Whether the result can launch is not decided here: the launch target
//! check judges the new prompt, so the add key never writes a prompt that the
//! launch then rejects, and both explain a problem in the same words.

use crate::editor::alternation::position_in_alternation;
use crate::editor::CompletionAcceptStatusWire;

use super::accept::{
    apply_project_tag_selection, refused_selection, segment_containing,
    segment_leading_insert_offset, trigger_strip_region, valid_trigger_span,
};
use super::check::{names_workspace_target, project_tag_errors};
use super::cluster::leading_tag_run;
use super::prompt_start::{prompt_start, prompt_start_context};
use super::resolve::resolve_project_tag;
use super::scan::{is_tag_name, scan_project_tags};
use super::wire::{
    ProjectTagApplyWire, ProjectTagResolutionWire, ProjectTagTargetWire,
};

/// Accept a completion row by adding its project to the prompt.
///
/// Takes the same arguments as [`apply_project_tag_selection`]. The typed
/// `+query` goes away and the new tag lands after the last tag at the start
/// of the trigger's `---` segment, or where a replace would put it when the
/// segment has no target. A project the segment already names is reported as
/// already present. Prompts whose targets could not launch with one more
/// project are refused and left alone.
///
/// A row that is not a tag, such as a PR, cannot join a project. It is refused
/// beside one, and is an ordinary replace in a segment with no target.
///
/// A trigger inside an alternation branch completes in place, as in a
/// replace: the branch is its own edit boundary.
pub fn add_project_tag_selection(
    text: &str,
    trigger_span: (usize, usize),
    insertion: &str,
    workflow_names: &[String],
    targets: &[ProjectTagTargetWire],
) -> ProjectTagApplyWire {
    let (trigger_start, trigger_end) = trigger_span;
    if !valid_trigger_span(text, trigger_start, trigger_end)
        || position_in_alternation(text, trigger_start)
    {
        return apply_project_tag_selection(
            text,
            trigger_span,
            insertion,
            workflow_names,
            targets,
        );
    }
    let (delete_start, delete_end) =
        trigger_strip_region(text, trigger_start, trigger_end);
    let base = format!("{}{}", &text[..delete_start], &text[delete_end..]);
    let (segment_start, segment_end) = segment_containing(&base, delete_start);
    let row = insertion.trim_end();
    let Some(name) = row.strip_prefix('+').filter(|name| is_tag_name(name))
    else {
        if !names_workspace_target(
            &base[segment_start..segment_end],
            targets,
            workflow_names,
        ) {
            return apply_project_tag_selection(
                text,
                trigger_span,
                insertion,
                workflow_names,
                targets,
            );
        }
        return refused_selection(
            text,
            trigger_end,
            format!(
                "`{row}` is not a project tag, so it can replace the current \
                 project but not join it"
            ),
        );
    };

    let tags = scan_project_tags(&base);
    if let Some(present) = tags.iter().find(|tag| {
        segment_start <= tag.start
            && tag.end <= segment_end
            && names_same_project(&tag.name, name, targets)
    }) {
        let spelling = if present.name.eq_ignore_ascii_case(name) {
            String::new()
        } else {
            format!(" as +{}", present.name)
        };
        return ProjectTagApplyWire {
            text: base,
            cursor: delete_start,
            status: CompletionAcceptStatusWire::AlreadyPresent,
            message: Some(format!("+{name} is already included{spelling}")),
        };
    }

    let context = prompt_start_context(&base);
    let body = prompt_start(&base, &context, segment_start, segment_end).body;
    let last_tag_end = leading_tag_run(&base, &tags, body, segment_end)
        .last()
        .map(|tag| tag.end);
    let (insert_at, lead) = match last_tag_end {
        None => (
            segment_leading_insert_offset(&base, segment_start, segment_end),
            "",
        ),
        // The query was typed right after the last tag: complete it there.
        Some(end)
            if end < delete_start
                && base[end..delete_start].trim().is_empty() =>
        {
            (delete_start, "")
        }
        Some(end) if base[end..].starts_with([' ', '\t']) => (end + 1, ""),
        Some(end) => (end, " "),
    };
    let cursor = insert_at + lead.len() + insertion.len();
    let added = format!(
        "{}{lead}{insertion}{}",
        &base[..insert_at],
        &base[insert_at..]
    );

    let (added_start, added_end) = segment_containing(&added, insert_at);
    if let Some(error) = project_tag_errors(&added, targets, workflow_names)
        .into_iter()
        .find(|error| added_start <= error.start && error.start < added_end)
    {
        return refused_selection(text, trigger_end, error.message);
    }
    ProjectTagApplyWire {
        text: added,
        cursor,
        status: CompletionAcceptStatusWire::Applied,
        message: None,
    }
}

fn names_same_project(
    left: &str,
    right: &str,
    targets: &[ProjectTagTargetWire],
) -> bool {
    match (
        resolve_project_tag(left, targets),
        resolve_project_tag(right, targets),
    ) {
        (
            ProjectTagResolutionWire::Resolved { target_index: left },
            ProjectTagResolutionWire::Resolved {
                target_index: right,
            },
        ) => left == right,
        _ => left.eq_ignore_ascii_case(right),
    }
}
