//! Project tag clusters: side-by-side tags at the start of a prompt.
//!
//! A cluster is a run of two or more tags, separated only by whitespace, at
//! the start of a `---` segment. It means "run this prompt once in each
//! project", so the planner rewrites it to the `%{#gh:a | #gh:b}` group that
//! already means exactly that. There is no second fan-out mechanism.

use super::prompt_start::skip_whitespace;
use super::resolve::{project_tag_replacement, resolve_project_tag};
use super::scan::{is_tag_name, scan_prompt, PromptScan};
use super::wire::{
    ProjectTagClusterMemberWire, ProjectTagClusterRewriteWire,
    ProjectTagClusterWire, ProjectTagResolutionWire, ProjectTagSpanWire,
    ProjectTagTargetWire,
};

/// Find the project tag cluster at the start of each `---` segment.
///
/// Finding is purely lexical, so a cold catalog can never hide a cluster:
/// pass `None` for `targets` to get members without resolutions.
pub fn find_project_tag_clusters(
    text: &str,
    targets: Option<&[ProjectTagTargetWire]>,
) -> Vec<ProjectTagClusterWire> {
    scan_prompt(text)
        .map_or_else(Vec::new, |scan| clusters_in_scan(text, &scan, targets))
}

/// Rewrite each launchable cluster to a `%{#gh:a | #gh:b}` group.
///
/// A cluster is rewritten only when every member resolves to its own project
/// with a VCS provider and no comma joins the run. Anything else is left as
/// typed, so the launch guards see the tags and refuse the prompt instead of
/// starting fewer agents than it names. Text without a launchable cluster
/// comes back byte for byte, which also makes the rewrite idempotent.
pub fn rewrite_project_tag_clusters(
    text: &str,
    targets: &[ProjectTagTargetWire],
) -> ProjectTagClusterRewriteWire {
    let mut rewritten = text.to_string();
    let mut clusters = find_project_tag_clusters(text, Some(targets));
    clusters.retain(|cluster| is_launchable(text, cluster));
    for cluster in clusters.iter().rev() {
        let branches = cluster
            .members
            .iter()
            .filter_map(|member| member.replacement.as_deref())
            .collect::<Vec<_>>()
            .join(" | ");
        rewritten.replace_range(
            cluster.start..cluster.end,
            &format!("%{{{branches}}}"),
        );
    }
    ProjectTagClusterRewriteWire {
        text: rewritten,
        clusters,
    }
}

pub(crate) fn clusters_in_scan(
    text: &str,
    scan: &PromptScan,
    targets: Option<&[ProjectTagTargetWire]>,
) -> Vec<ProjectTagClusterWire> {
    let mut clusters = Vec::new();
    for segment in &scan.segments {
        let run = leading_tag_run(text, &scan.tags, segment.body, segment.end);
        let (Some(first), Some(last)) = (run.first(), run.last()) else {
            continue;
        };
        if run.len() < 2 {
            continue;
        }
        clusters.push(ProjectTagClusterWire {
            start: first.start,
            end: last.end,
            segment_start: segment.start,
            segment_end: segment.end,
            members: run
                .iter()
                .map(|tag| cluster_member(tag, targets))
                .collect(),
        });
    }
    clusters
}

/// The whitespace-separated run of tags that starts exactly at `body`.
pub(crate) fn leading_tag_run<'a>(
    text: &str,
    tags: &'a [ProjectTagSpanWire],
    body: usize,
    end: usize,
) -> &'a [ProjectTagSpanWire] {
    let Some(first) = tags.iter().position(|tag| tag.start == body) else {
        return &[];
    };
    let mut next = first;
    let mut expected = body;
    while tags
        .get(next)
        .is_some_and(|tag| tag.start == expected && tag.end <= end)
    {
        expected = skip_whitespace(text, tags[next].end);
        next += 1;
    }
    &tags[first..next]
}

fn cluster_member(
    tag: &ProjectTagSpanWire,
    targets: Option<&[ProjectTagTargetWire]>,
) -> ProjectTagClusterMemberWire {
    let resolution =
        targets.map(|targets| resolve_project_tag(&tag.name, targets));
    let replacement =
        targets
            .zip(resolution.as_ref())
            .and_then(|(targets, resolution)| {
                project_tag_replacement(resolution, targets)
            });
    ProjectTagClusterMemberWire {
        start: tag.start,
        end: tag.end,
        name_start: tag.name_start,
        name: tag.name.clone(),
        resolution,
        replacement,
    }
}

fn is_launchable(text: &str, cluster: &ProjectTagClusterWire) -> bool {
    let mut seen = Vec::new();
    for member in &cluster.members {
        let Some(ProjectTagResolutionWire::Resolved { target_index }) =
            member.resolution
        else {
            return false;
        };
        if member.replacement.is_none() || seen.contains(&target_index) {
            return false;
        }
        seen.push(target_index);
    }
    comma_joined_run(text, cluster.start, cluster.segment_end).is_none()
}

/// One `+name` word in a run that may be joined by commas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LooseTag {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) name: String,
}

/// The run of two or more `+name` words at `start` when commas join any of
/// them, as in `+bob-cli, +sase`.
///
/// `+bob-cli,` is not a tag, so without this check such a run silently loses
/// every project that has a comma after it.
pub(crate) fn comma_joined_run(
    text: &str,
    start: usize,
    end: usize,
) -> Option<Vec<LooseTag>> {
    let head = &text[..end];
    let mut run: Vec<LooseTag> = Vec::new();
    let mut joined = false;
    let mut pos = start;
    while let Some(tag) = loose_tag_at(head, pos) {
        let after = head[tag.end..]
            .find(|ch: char| ch != ',' && !ch.is_whitespace())
            .map_or(end, |offset| tag.end + offset);
        joined |= head[tag.end..].starts_with(',')
            || (head[tag.end..after].contains(',')
                && loose_tag_at(head, after).is_some());
        pos = after;
        run.push(tag);
    }
    (joined && run.len() >= 2).then_some(run)
}

fn loose_tag_at(head: &str, plus: usize) -> Option<LooseTag> {
    let rest = head.get(plus..)?.strip_prefix('+')?;
    let len = rest
        .bytes()
        .take_while(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-')
        })
        .count();
    let name = &rest[..len];
    let closes = rest[len..]
        .chars()
        .next()
        .is_none_or(|ch| ch.is_whitespace() || matches!(ch, ',' | '|' | '}'));
    (closes && is_tag_name(name)).then(|| LooseTag {
        start: plus,
        end: plus + 1 + len,
        name: name.to_string(),
    })
}
