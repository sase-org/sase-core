//! Structured errors for prompts whose workspace targets cannot launch.
//!
//! Every final agent runs in exactly one workspace. Each `---` segment, and
//! each branch of a `%{…}` group inside it, is checked as one unit: it may
//! name one target, or open with one cluster. Unknown, ambiguous, disabled,
//! and provider-less tags are reported per tag by the callers, so nothing
//! here repeats them.

use regex::Regex;

use crate::editor::alternation::{
    alternation_branch_values, scan_alternations,
};

use super::cluster::{comma_joined_run, leading_tag_run};
use super::prompt_start::{prompt_start, skip_whitespace};
use super::refs::{workspace_ref_regex, workspace_ref_spans};
use super::resolve::resolve_project_tag;
use super::scan::{
    project_tag_literal_zones, scan_project_tags, scan_prompt, span_in_zones,
    PromptScan,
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

/// Whether `segment` names a workspace target, in its text or in a branch.
///
/// Unlike [`project_tag_errors`], this also sees a segment without any tag.
pub(crate) fn names_workspace_target(
    segment: &str,
    targets: &[ProjectTagTargetWire],
    workflow_names: &[String],
) -> bool {
    if scan_project_tags(segment)
        .iter()
        .any(|tag| names_project(&tag.name, targets))
    {
        return true;
    }
    let Some(pattern) = workspace_ref_regex(workflow_names) else {
        return false;
    };
    let zones = project_tag_literal_zones(segment);
    closed_groups(segment)
        .iter()
        .flat_map(|group| &group.branches)
        .map(|branch| (branch.start, branch.end))
        .chain([(0, segment.len())])
        .any(|(start, end)| {
            !live_refs(segment, start, end, &pattern, &zones).is_empty()
        })
}

/// One workspace target a unit names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Target {
    start: usize,
    end: usize,
    /// A `+tag` rather than a `#` ref.
    is_tag: bool,
}

/// One closed alternation: its whole span and its branches.
#[derive(Debug, Clone)]
struct Group {
    start: usize,
    end: usize,
    branches: Vec<Branch>,
}

/// One branch: its authored `name=`, if any, and the span of its trimmed value.
#[derive(Debug, Clone)]
struct Branch {
    name: Option<String>,
    start: usize,
    end: usize,
}

/// The targets one group names, per branch.
struct GroupTargets {
    group: Group,
    by_branch: Vec<Vec<Target>>,
}

impl GroupTargets {
    fn all(&self) -> impl Iterator<Item = &Target> {
        self.by_branch.iter().flatten()
    }

    /// Whether some agent renders a target from this group and from `other`.
    ///
    /// `linked` says that the two groups vary together. Only branches that
    /// share a name then reach the same agent.
    fn meets(&self, other: &Self, linked: bool) -> bool {
        self.targeted_branches().any(|left| {
            other.targeted_branches().any(|right| {
                !linked || (left.name.is_some() && left.name == right.name)
            })
        })
    }

    fn targeted_branches(&self) -> impl Iterator<Item = &Branch> {
        self.group.branches.iter().zip(&self.by_branch).filter_map(
            |(branch, targets)| (!targets.is_empty()).then_some(branch),
        )
    }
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
        let mut grouped = Vec::new();
        for group in groups {
            let by_branch = group
                .branches
                .iter()
                .map(|branch| self.unit(branch.start, branch.end, true))
                .collect();
            let inside = GroupTargets { group, by_branch };
            if let Some(outside) = direct.first() {
                if inside.all().next().is_some()
                    && direct.iter().chain(inside.all()).any(|t| t.is_tag)
                {
                    self.report(
                        ProjectTagErrorCodeWire::TargetInsideAndOutsideGroup,
                        outside.start,
                        outside.end,
                        format!(
                            "{} picks a workspace outside {}, which picks \
                             one too. Use one form, not both",
                            self.quote(outside.start, outside.end),
                            self.quote_group(&inside.group),
                        ),
                    );
                }
            }
            all.extend(inside.all());
            grouped.push(inside);
        }
        self.check_sibling_groups(&grouped);
        all
    }

    /// `%{+a | +b} %{+c | +d}`: every agent would get two targets.
    fn check_sibling_groups(&mut self, siblings: &[GroupTargets]) {
        let linked = linked_groups(siblings);
        for (index, later) in siblings.iter().enumerate() {
            let Some(earlier) = siblings[..index]
                .iter()
                .enumerate()
                .find(|(other, earlier)| {
                    earlier.meets(later, linked[*other] == linked[index])
                        && earlier.all().chain(later.all()).any(|t| t.is_tag)
                })
                .map(|(_, earlier)| earlier)
            else {
                continue;
            };
            self.report(
                ProjectTagErrorCodeWire::TargetInsideAndOutsideGroup,
                later.group.start,
                later.group.end,
                format!(
                    "{} and {} both pick a workspace, and each agent runs in \
                     one. Put every project in the same group",
                    self.quote_group(&earlier.group),
                    self.quote_group(&later.group),
                ),
            );
        }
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
            found.extend(
                live_refs(self.text, start, end, pattern, &self.zones)
                    .into_iter()
                    .map(|(start, end)| Target {
                        start,
                        end,
                        is_tag: false,
                    }),
            );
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
        names_project(name, self.targets)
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
            let mut previous_end = record.opener_end;
            let branches = alternation_branch_values(text, record, close)
                .into_iter()
                .map(|(start, end)| {
                    let name = record
                        .branch_names
                        .iter()
                        .find(|(name_start, name_end)| {
                            previous_end <= *name_start && *name_end <= start
                        })
                        .map(|(name_start, name_end)| {
                            text[*name_start..*name_end].to_string()
                        });
                    previous_end = end;
                    Branch { name, start, end }
                })
                .collect();
            Some(Group {
                start: record.marker_start,
                end: close + 1,
                branches,
            })
        })
        .collect()
}

/// Label each group with the first one it varies together with.
///
/// Launch fans groups that share a branch name out as one axis, and a third
/// group can link two that share no name themselves.
fn linked_groups(siblings: &[GroupTargets]) -> Vec<usize> {
    let mut labels: Vec<usize> = (0..siblings.len()).collect();
    for (index, later) in siblings.iter().enumerate() {
        for (other, earlier) in siblings[..index].iter().enumerate() {
            if !share_branch_name(&later.group, &earlier.group) {
                continue;
            }
            let kept = labels[index].min(labels[other]);
            let merged = labels[index].max(labels[other]);
            for label in labels.iter_mut().filter(|label| **label == merged) {
                *label = kept;
            }
        }
    }
    labels
}

fn share_branch_name(left: &Group, right: &Group) -> bool {
    left.branches.iter().any(|branch| {
        branch.name.is_some()
            && right.branches.iter().any(|other| other.name == branch.name)
    })
}

/// The `#` refs in `text[start..end]` outside `zones`.
///
/// Scanning the unit's own slice gives a branch's first ref the text-start
/// boundary it has once launch renders the branch.
fn live_refs(
    text: &str,
    start: usize,
    end: usize,
    pattern: &Regex,
    zones: &[(usize, usize)],
) -> Vec<(usize, usize)> {
    workspace_ref_spans(&text[start..end], pattern)
        .into_iter()
        .map(|(ref_start, ref_end)| (start + ref_start, start + ref_end))
        .filter(|(start, end)| !span_in_zones(*start, *end, zones))
        .collect()
}

/// Whether a tag names a project. An unknown one is text, not a target.
fn names_project(name: &str, targets: &[ProjectTagTargetWire]) -> bool {
    !matches!(
        resolve_project_tag(name, targets),
        ProjectTagResolutionWire::Unknown { .. }
    )
}
