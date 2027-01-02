//! The project tree: who each repo belongs to, a parents-first order, and
//! what is wrong with the declared parents.
//!
//! The host reads each repo's own settings and resolves every address through
//! its workspace provider. This module only compares the resolved identities.

mod build;
mod wire;

#[cfg(test)]
mod tests;

pub use build::{build_project_tree, ProjectTreeError};
pub use wire::{
    ProjectTreeAddressWire, ProjectTreeInputWire, ProjectTreeLinkedWire,
    ProjectTreeNodeWire, ProjectTreeProblemKindWire, ProjectTreeProblemWire,
    ProjectTreeRepoTypeWire, ProjectTreeRepoWire, ProjectTreeSeverityWire,
    ProjectTreeVisibilityWire, ProjectTreeWire,
    PROJECT_TREE_WIRE_SCHEMA_VERSION,
};
