//! How a completion accept treats what the prompt already picks.
//!
//! The project and model accept planners share these two enums, so a frontend
//! can offer "replace" and "add" keys without knowing either planner's rules.

use serde::{Deserialize, Serialize};

/// What accepting a completion row does to the current selection.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CompletionAcceptModeWire {
    /// The accepted row becomes the only project or model.
    #[default]
    Replace,
    /// The accepted row joins the projects or models already there.
    Add,
}

/// What a planned accept did.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CompletionAcceptStatusWire {
    /// The row was written into the prompt.
    #[default]
    Applied,
    /// The prompt already picks the row, so only the typed query goes away.
    AlreadyPresent,
    /// The prompt cannot take the row. Nothing changes, so callers keep
    /// their text, caret, and menu and show the message.
    Refused,
}
