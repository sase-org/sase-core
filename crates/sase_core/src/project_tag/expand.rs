//! Project tag expansion: rewrite resolved tags to VCS refs in place.

use super::cluster::clusters_in_scan;
use super::resolve::{project_tag_replacement, resolve_project_tag};
use super::scan::scan_prompt;
use super::wire::{
    ProjectTagExpansionEntryWire, ProjectTagExpansionWire, ProjectTagTargetWire,
};

/// Rewrite each resolved tag in place into `#<workflow_type>:<key>`.
///
/// That is byte-for-byte the canonical form the existing alias canonicalizer
/// already produces from `#gh:sase`, so nothing downstream changes. Only
/// resolved tags whose target has a `workflow_type` are rewritten; every tag
/// still gets a report entry. Never errors: launch policy (anchored-strict
/// vs. forgiving, disabled/provider-less/ambiguous/unknown handling) belongs
/// to the callers.
///
/// A cluster (`+a +b` at the start of a segment) keeps its typed spelling
/// and its entries set `in_cluster`. Splitting a cluster into agents belongs
/// to [`crate::project_tag::rewrite_project_tag_clusters`], and a launch path
/// that skips that step leaves visible tags for the guards to reject rather
/// than quietly starting one agent.
pub fn expand_project_tags(
    text: &str,
    targets: &[ProjectTagTargetWire],
) -> ProjectTagExpansionWire {
    let Some(scan) = scan_prompt(text) else {
        return ProjectTagExpansionWire {
            text: text.to_string(),
            tags: Vec::new(),
        };
    };
    let clusters = clusters_in_scan(text, &scan, None);
    let tags = scan
        .tags
        .into_iter()
        .map(|span| {
            let resolution = resolve_project_tag(&span.name, targets);
            let replacement = project_tag_replacement(&resolution, targets);
            ProjectTagExpansionEntryWire {
                in_cluster: clusters.iter().any(|cluster| {
                    cluster.start <= span.start && span.end <= cluster.end
                }),
                start: span.start,
                end: span.end,
                name_start: span.name_start,
                name: span.name,
                anchored: span.anchored,
                resolution,
                replacement,
            }
        })
        .collect::<Vec<_>>();
    let mut expanded = text.to_string();
    for tag in tags.iter().rev().filter(|tag| !tag.in_cluster) {
        if let Some(replacement) = tag.replacement.as_deref() {
            expanded.replace_range(tag.start..tag.end, replacement);
        }
    }
    ProjectTagExpansionWire {
        text: expanded,
        tags,
    }
}
