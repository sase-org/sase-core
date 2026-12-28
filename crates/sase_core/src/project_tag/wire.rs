//! Wire types for xprompt project tags.
//!
//! Byte offsets are UTF-8 byte offsets into the scanned text. The Python
//! bindings convert them to Python code-point offsets.

use serde::{Deserialize, Serialize};

use crate::editor::CompletionAcceptStatusWire;

/// One project the tag catalog knows about: every non-sibling project record
/// (enabled or disabled), configured projects still awaiting setup, and
/// the system `home` project.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagTargetWire {
    /// Directory key, e.g. `gh_sase-org__sase`.
    pub key: String,
    /// Display name, e.g. `sase`.
    pub name: String,
    /// Alternate names the project can be matched by.
    #[serde(default)]
    pub aliases: Vec<String>,
    /// VCS workflow type (`gh`, `git`, …). `None` when no provider was
    /// detected; such targets resolve but never expand.
    #[serde(default)]
    pub workflow_type: Option<String>,
    /// Tag state (`enabled` | `disabled` | `system` | `not_set_up`). Older catalogs
    /// omit it and deserialize to `None`.
    #[serde(default)]
    pub state: Option<String>,
    /// Canonical workspace directory, when the catalog knows it. Older
    /// catalogs omit it and deserialize to `None`.
    #[serde(default)]
    pub workspace_dir: Option<String>,
}

/// One lexically valid project tag occurrence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagSpanWire {
    /// Byte offset of the `+`. The left boundary (start of text, whitespace,
    /// `{`, or `|`) was already checked.
    pub start: usize,
    /// Byte offset one past the tag name. Covers the `+`.
    pub end: usize,
    /// Byte offset of the first name character (`start + 1`).
    pub name_start: usize,
    /// The tag name without the `+`.
    pub name: String,
    /// True when the tag must resolve: it is the first word of its line or
    /// segment (leading whitespace, `%directive` tokens, and whole `%{…}`
    /// groups don't count), or it directly follows an anchored tag.
    pub anchored: bool,
}

/// Resolution of one tag name against the tag targets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProjectTagResolutionWire {
    /// Exactly one target matched (exact, then casefold).
    Resolved { target_index: usize },
    /// More than one target matched. The backend never guesses.
    Ambiguous { candidates: Vec<usize> },
    /// No target matched. `suggestions` holds up to 3 known-tag spellings
    /// ranked by edit distance.
    Unknown { suggestions: Vec<String> },
}

/// One tag's expansion report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagExpansionEntryWire {
    pub start: usize,
    pub end: usize,
    pub name_start: usize,
    pub name: String,
    pub anchored: bool,
    pub resolution: ProjectTagResolutionWire,
    /// The `#<workflow_type>:<key>` ref the tag stands for. `Some` only for
    /// resolved tags whose target has a `workflow_type`. Applied to the text
    /// unless `in_cluster` is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement: Option<String>,
    /// True when the tag belongs to a cluster, which expansion leaves as
    /// typed.
    #[serde(default)]
    pub in_cluster: bool,
}

/// Result of [`crate::project_tag::expand_project_tags`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagExpansionWire {
    pub text: String,
    pub tags: Vec<ProjectTagExpansionEntryWire>,
}

/// A live `+query` completion trigger.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagTriggerWire {
    /// Byte offset of the `+`.
    pub start: usize,
    /// Byte offset one past the typed token.
    pub end: usize,
    /// Text after the `+` up to the cursor, used to filter rows.
    pub query: String,
}

/// Result of [`crate::project_tag::apply_project_tag_selection`] and
/// [`crate::project_tag::add_project_tag_selection`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagApplyWire {
    /// The prompt after the accept; unchanged when refused.
    pub text: String,
    /// Byte offset where the caret lands: just past the insertion, where the
    /// query was when the project was already present, and just past the
    /// query when refused.
    pub cursor: usize,
    #[serde(default)]
    pub status: CompletionAcceptStatusWire,
    /// One sentence for the user, set unless the row was applied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Two or more side-by-side project tags at the start of one `---` segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagClusterWire {
    /// Byte offset of the first member's `+`.
    pub start: usize,
    /// Byte offset one past the last member's name.
    pub end: usize,
    /// Byte range of the segment the cluster opens.
    pub segment_start: usize,
    pub segment_end: usize,
    /// The tags in typed order; always at least two.
    pub members: Vec<ProjectTagClusterMemberWire>,
}

/// One tag of a cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagClusterMemberWire {
    pub start: usize,
    pub end: usize,
    pub name_start: usize,
    pub name: String,
    /// `None` when the clusters were found without a catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolution: Option<ProjectTagResolutionWire>,
    /// The `#<workflow_type>:<key>` ref the tag stands for.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replacement: Option<String>,
}

/// Result of [`crate::project_tag::rewrite_project_tag_clusters`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagClusterRewriteWire {
    pub text: String,
    /// The clusters that were rewritten, with offsets into the input text.
    pub clusters: Vec<ProjectTagClusterWire>,
}

/// Why a prompt's workspace targets cannot launch as written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectTagErrorCodeWire {
    /// One cluster names the same project twice.
    DuplicateProjectTag,
    /// A `#<workflow>:<ref>` ref sits directly beside a tag.
    WorkspaceRefBesideTag,
    /// A second target appears outside the cluster or tag that opens the
    /// prompt.
    ExtraWorkspaceTarget,
    /// A `%{…}` group picks a project, and so does the text around it or
    /// another group beside it.
    TargetInsideAndOutsideGroup,
    /// Tags sit side by side inside one `%{…}` branch.
    AdjacentTagsInBranch,
    /// Commas join the tags at the start of the prompt.
    CommaJoinedProjectTags,
}

impl ProjectTagErrorCodeWire {
    /// The wire spelling, for surfaces that key on a string code.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DuplicateProjectTag => "duplicate_project_tag",
            Self::WorkspaceRefBesideTag => "workspace_ref_beside_tag",
            Self::ExtraWorkspaceTarget => "extra_workspace_target",
            Self::TargetInsideAndOutsideGroup => {
                "target_inside_and_outside_group"
            }
            Self::AdjacentTagsInBranch => "adjacent_tags_in_branch",
            Self::CommaJoinedProjectTags => "comma_joined_project_tags",
        }
    }
}

/// One problem with a prompt's workspace targets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectTagErrorWire {
    pub code: ProjectTagErrorCodeWire,
    pub start: usize,
    pub end: usize,
    pub message: String,
}
