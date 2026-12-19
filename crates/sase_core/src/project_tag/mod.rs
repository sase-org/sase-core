//! Xprompt project tags (`+sase`) and tag clusters (`+a +b`): lexer, resolver, expander, checks, and accept.
//!
//! A project tag names the project an agent runs in without naming its VCS
//! type. The backend expands each resolved tag in place into the canonical
//! `#<workflow_type>:<key>` ref the existing alias canonicalizer produces,
//! so everything downstream (VCS extraction, swarm/alt inheritance, the typed
//! planner, workflows, MRU) runs unchanged.
//!
//! Two or more tags side by side at the start of a segment form a cluster:
//! the prompt runs once in each project. Plain expansion leaves a cluster as
//! typed; only launch planning rewrites it, to a `%{#gh:a | #gh:b}` group.

mod accept;
mod add;
mod check;
mod cluster;
mod expand;
mod prompt_start;
mod refs;
mod resolve;
mod scan;
mod wire;

#[cfg(test)]
mod tests;

pub use accept::{apply_project_tag_selection, project_tag_trigger};
pub use add::add_project_tag_selection;
pub use check::project_tag_errors;
pub use cluster::{find_project_tag_clusters, rewrite_project_tag_clusters};
pub use expand::expand_project_tags;
pub use resolve::resolve_project_tag;
pub use scan::scan_project_tags;
pub use wire::{
    ProjectTagApplyWire, ProjectTagClusterMemberWire,
    ProjectTagClusterRewriteWire, ProjectTagClusterWire,
    ProjectTagErrorCodeWire, ProjectTagErrorWire, ProjectTagExpansionEntryWire,
    ProjectTagExpansionWire, ProjectTagResolutionWire, ProjectTagSpanWire,
    ProjectTagTargetWire, ProjectTagTriggerWire,
};

pub(crate) use accept::{
    orphan_strip_region, project_tag_selection_edits, ranges_overlap,
    segment_containing, trigger_strip_region, ProjectTagSelectionEdit,
};
pub(crate) use prompt_start::{
    colon_value_end, is_segment_separator, prompt_start_context,
};
pub use scan::is_tag_name;
pub(crate) use scan::parse_tag_at;
