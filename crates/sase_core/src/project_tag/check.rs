//! Structured errors for prompts whose workspace targets cannot launch.
//!
//! Every final agent runs in exactly one workspace. Each `---` segment, and
//! each branch of a `%{…}` group inside it, is checked as one unit: it may
//! name one target, or open with one cluster. Unknown, ambiguous, disabled,
//! and provider-less tags are reported per tag by the callers, so nothing
//! here repeats them.

use regex::Regex;

use crate::editor::alternation::{scan_alternations, AlternationScanWire};

use super::cluster::{comma_joined_run, leading_tag_run};
use super::prompt_start::{prompt_start, skip_whitespace};
use super::refs::{workspace_ref_regex, workspace_ref_spans};
use super::resolve::resolve_project_tag;
use super::scan::{
    project_tag_literal_zones, scan_prompt, span_in_zones, PromptScan,
};
use super::wire::{
    ProjectTagErrorCodeWire, ProjectTagErrorWire, ProjectTagResolutionWire,
    ProjectTagTargetWire,
};

/// Longest group source quoted verbatim in a message.
const MAX_QUOTED_GROUP_LEN: usize = 60;

/// Report every workspace-target problem in `text`, ordered by position.
///
/// Prompts without a resolvable tag never report anything: `#` refs on their
/// own keep their existing launch behavior.
pub fn project_tag_errors(
    text: &str,
    targets: &[ProjectTagTargetWire],
    workflow_names: &[String],
) -> Vec<ProjectTagErrorWire> {
    let Some(layout) = scan_prompt(text) else {
        return Vec::new();
    };
    let refs = workspace_ref_regex(workflow_names);
    let mut errors = Vec::new();
    for segment in &layout.segments {
        let source = &text[segment.start..segment.end];
        let Some(scan) = scan_prompt(source) else {
            continue;
        };
        let mut check = UnitCheck {
            text: source,
            scan: &scan,
            groups: closed_groups(source),
            zones: project_tag_literal_zones(source),
            targets,
            refs: refs.as_ref(),
            errors: Vec::new(),
        };
        check.unit(0, source.len(), false);
        errors.extend(check.errors.into_iter().map(|mut error| {
            error.start += segment.start;
            error.end += segment.start;
            error
        }));
    }
    errors.sort_by_key(|error| (error.start, error.end));
    errors
}

/// One workspace target a unit names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Target {
    start: usize,
    end: usize,
    /// A `+tag` rather than a `#` ref.
    is_tag: bool,
}

/// One closed alternation: its whole span and each branch's trimmed value.
#[derive(Debug, Clone)]
struct Group {
    start: usize,
    end: usize,
    branches: Vec<(usize, usize)>,
}

struct UnitCheck<'a> {
    text: &'a str,
    scan: &'a PromptScan,
    groups: Vec<Group>,
    zones: Vec<(usize, usize)>,
    targets: &'a [ProjectTagTargetWire],
    refs: Option<&'a Regex>,
    errors: Vec<ProjectTagErrorWire>,
}

impl UnitCheck<'_> {
    /// Check one unit and return every target in it, nested ones included.
    fn unit(
        &mut self,
        start: usize,
        end: usize,
        is_branch: bool,
    ) -> Vec<Target> {
        let groups = self.outermost_groups(start, end);
        let direct = self.direct_targets(start, end, &groups);
        self.check_direct(start, end, is_branch, &direct);

        let mut all = direct.clone();
        for group in groups {
            let mut inside = Vec::new();
            for (branch_start, branch_end) in &group.branches {
                inside.extend(self.unit(*branch_start, *branch_end, true));
            }
            if let Some(outside) = direct.first() {
                if !inside.is_empty()
                    && direct.iter().chain(&inside).any(|target| target.is_tag)
                {
                    self.report(
                        ProjectTagErrorCodeWire::TargetInsideAndOutsideGroup,
                        outside.start,
                        outside.end,
                        format!(
                            "{} picks a workspace outside {}, which picks \
                             one too. Use one form, not both",
                            self.quote(outside.start, outside.end),
                            self.quote_group(&group),
                        ),
                    );
                }
            }
            all.extend(inside);
        }
        all
    }

    /// Check the targets a unit names outside its groups.
    fn check_direct(
        &mut self,
        start: usize,
        end: usize,
        is_branch: bool,
        direct: &[Target],
    ) {
        if !direct.iter().any(|target| target.is_tag)
            && !self.text.contains(',')
        {
            return;
        }
        let body = prompt_start(self.text, &self.scan.context, start, end).body;
        let opening_end = self
            .check_comma_run(body, end)
            .or_else(|| self.check_ref_beside_tag(body, direct))
            .or_else(|| self.check_cluster(body, end, is_branch));
        let opening_end = opening_end.unwrap_or(body);
        let Some(primary) = direct.first() else {
            return;
        };
        if !direct.iter().any(|target| target.is_tag) {
            return;
        }
        for extra in direct
            .iter()
            .filter(|target| target.start >= opening_end)
            .filter(|target| *target != primary)
        {
            let message = if primary.is_tag && extra.is_tag {
                format!(
                    "Found {} after {}. Put project tags side by side at \
                     the start of the prompt to run it once in each, or use \
                     backticks to mention a project",
                    self.quote(extra.start, extra.end),
                    self.quote(primary.start, primary.end),
                )
            } else {
                format!(
                    "Only one workspace target is allowed per agent, found \
                     {} and {}. Use backticks to mention one without \
                     targeting it",
                    self.quote(primary.start, primary.end),
                    self.quote(extra.start, extra.end),
                )
            };
            self.report(
                ProjectTagErrorCodeWire::ExtraWorkspaceTarget,
                extra.start,
                extra.end,
                message,
            );
        }
    }

    /// `+bob-cli, +sase`: returns the end of the reported run.
    fn check_comma_run(&mut self, body: usize, end: usize) -> Option<usize> {
        let run = comma_joined_run(self.text, body, end)?;
        if !run.iter().any(|tag| self.resolves(&tag.name)) {
            return None;
        }
        let (first, last) = (run.first()?, run.last()?);
        let fixed = run
            .iter()
            .map(|tag| format!("+{}", tag.name))
            .collect::<Vec<_>>()
            .join(" ");
        self.report(
            ProjectTagErrorCodeWire::CommaJoinedProjectTags,
            first.start,
            last.end,
            format!("Separate project tags with spaces, not commas: `{fixed}`"),
        );
        Some(last.end)
    }

    /// `+sase #gh:my_pr`: returns the end of the reported run.
    fn check_ref_beside_tag(
        &mut self,
        body: usize,
        direct: &[Target],
    ) -> Option<usize> {
        let first = direct.iter().position(|target| target.start == body)?;
        let mut run = vec![direct[first]];
        for target in &direct[first + 1..] {
            let previous = run.last()?;
            if skip_whitespace(self.text, previous.end) != target.start {
                break;
            }
            run.push(*target);
        }
        if !run.iter().any(|target| target.is_tag)
            || run.iter().all(|target| target.is_tag)
        {
            return None;
        }
        let (first, last) = (run.first()?, run.last()?);
        let branches = run
            .iter()
            .map(|target| &self.text[target.start..target.end])
            .collect::<Vec<_>>()
            .join(" | ");
        self.report(
            ProjectTagErrorCodeWire::WorkspaceRefBesideTag,
            first.start,
            last.end,
            format!(
                "A `#` ref cannot sit beside a project tag. To run the \
                 prompt once in each, use `%{{{branches}}}`"
            ),
        );
        Some(last.end)
    }

    /// `+a +b`: checks the run itself and returns its end.
    fn check_cluster(
        &mut self,
        body: usize,
        end: usize,
        is_branch: bool,
    ) -> Option<usize> {
        let run = leading_tag_run(self.text, &self.scan.tags, body, end);
        let (first, last) = (run.first()?, run.last()?);
        if run.len() < 2 {
            return None;
        }
        if is_branch {
            if !run.iter().any(|tag| self.resolves(&tag.name)) {
                return None;
            }
            let branches = run
                .iter()
                .map(|tag| format!("+{}", tag.name))
                .collect::<Vec<_>>()
                .join(" | ");
            self.report(
                ProjectTagErrorCodeWire::AdjacentTagsInBranch,
                first.start,
                last.end,
                format!(
                    "Project tags cannot sit side by side inside a branch. \
                     Give each project its own branch: `{branches}`"
                ),
            );
            return Some(last.end);
        }
        let mut seen: Vec<(usize, &str, usize)> = Vec::new();
        for tag in run {
            let ProjectTagResolutionWire::Resolved { target_index } =
                resolve_project_tag(&tag.name, self.targets)
            else {
                continue;
            };
            let Some(entry) =
                seen.iter_mut().find(|(index, _, _)| *index == target_index)
            else {
                seen.push((target_index, &tag.name, 1));
                continue;
            };
            entry.2 += 1;
            let message = format!(
                "`+{}` names the same project as `+{}`. List each project \
                 once; `%repeat:{}` runs it {} times",
                tag.name, entry.1, entry.2, entry.2,
            );
            self.report(
                ProjectTagErrorCodeWire::DuplicateProjectTag,
                tag.start,
                tag.end,
                message,
            );
        }
        Some(last.end)
    }

    fn outermost_groups(&self, start: usize, end: usize) -> Vec<Group> {
        let mut outermost: Vec<Group> = Vec::new();
        for group in &self.groups {
            if group.start >= start
                && group.end <= end
                && outermost.last().is_none_or(|last| group.start >= last.end)
            {
                outermost.push(group.clone());
            }
        }
        outermost
    }

    /// Tags that name a project plus `#` refs, outside `groups`, in order.
    /// Unknown tags are plain text or another check's error.
    fn direct_targets(
        &self,
        start: usize,
        end: usize,
        groups: &[Group],
    ) -> Vec<Target> {
        let mut found = Vec::new();
        for tag in &self.scan.tags {
            if self.resolves(&tag.name) {
                found.push(Target {
                    start: tag.start,
                    end: tag.end,
                    is_tag: true,
                });
            }
        }
        if let Some(pattern) = self.refs {
            // Scanning the unit's own slice gives a branch's first ref the
            // text-start boundary it has once launch renders the branch.
            for (ref_start, ref_end) in
                workspace_ref_spans(&self.text[start..end], pattern)
            {
                let (ref_start, ref_end) = (start + ref_start, start + ref_end);
                if !span_in_zones(ref_start, ref_end, &self.zones) {
                    found.push(Target {
                        start: ref_start,
                        end: ref_end,
                        is_tag: false,
                    });
                }
            }
        }
        found.retain(|target| {
            target.start >= start
                && target.end <= end
                && !groups.iter().any(|group| {
                    target.start < group.end && group.start < target.end
                })
        });
        found.sort_by_key(|target| target.start);
        found
    }

    fn resolves(&self, name: &str) -> bool {
        !matches!(
            resolve_project_tag(name, self.targets),
            ProjectTagResolutionWire::Unknown { .. }
        )
    }

    fn quote(&self, start: usize, end: usize) -> String {
        format!("`{}`", &self.text[start..end])
    }

    fn quote_group(&self, group: &Group) -> String {
        let source = &self.text[group.start..group.end];
        if source.len() > MAX_QUOTED_GROUP_LEN || source.contains('\n') {
            "a `%{…}` group".to_string()
        } else {
            format!("`{source}`")
        }
    }

    fn report(
        &mut self,
        code: ProjectTagErrorCodeWire,
        start: usize,
        end: usize,
        message: String,
    ) {
        self.errors.push(ProjectTagErrorWire {
            code,
            start,
            end,
            message,
        });
    }
}

fn closed_groups(text: &str) -> Vec<Group> {
    scan_alternations(text)
        .iter()
        .filter_map(|record| {
            let close = record.close?;
            Some(Group {
                start: record.marker_start,
                end: close + 1,
                branches: branch_values(text, record, close),
            })
        })
        .collect()
}

/// Trimmed branch values, past any `name=` label.
fn branch_values(
    text: &str,
    record: &AlternationScanWire,
    close: usize,
) -> Vec<(usize, usize)> {
    let mut starts = vec![record.opener_end];
    starts.extend(record.separators.iter().map(|separator| separator + 1));
    let ends = record.separators.iter().copied().chain([close]);
    starts
        .into_iter()
        .zip(ends)
        .map(|(start, end)| {
            let label_end = record
                .branch_names
                .iter()
                .find(|(name_start, name_end)| {
                    start <= *name_start && *name_end <= end
                })
                .and_then(|(_, name_end)| {
                    text[*name_end..end].find('=').map(|eq| name_end + eq + 1)
                });
            let start = label_end.unwrap_or(start);
            let value = &text[start..end];
            let lead = value.len() - value.trim_start().len();
            (start + lead, start + lead + value.trim().len())
        })
        .collect()
}
