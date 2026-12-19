//! Xprompt and snippet catalog loading and resolution.
mod definition;
mod entries;
mod loader;
mod loader_sources;
mod parsing;
mod task_dispatch;
mod types;

pub(crate) use parsing::{is_jinja_identifier, parse_input_hints, parse_tags};
pub(crate) use task_dispatch::parse_task_dispatch;
pub use task_dispatch::{
    validate_task_dispatch, TaskDispatchError, TaskDispatchWire,
    TASK_DISPATCH_FIELDS,
};

pub use definition::resolve_macro_skill_definition;
pub use entries::{
    load_editor_macro_catalog, load_editor_snippet_catalog,
    load_editor_snippet_catalog_tracking_files,
};
pub use types::{
    MacroCatalogLoadError, MacroCatalogLoadOptions, MacroCatalogResourcePaths,
    MacroSkillDefinitionCandidateWire, MacroSkillDefinitionRequestWire,
    MacroSkillDefinitionResolutionWire,
    MACRO_SKILL_DEFINITION_WIRE_SCHEMA_VERSION,
    SASE_MACRO_PLUGIN_INPUT_TYPES_JSON_ENV,
};

#[cfg(test)]
mod tests;

/// Serializes tests that mutate the process-global `SNIPSTOP_CONFIG`
/// environment variable so parallel snippet tests never load each other's
/// fixture file.
#[cfg(test)]
pub(crate) static SNIPSTOP_ENV_LOCK: std::sync::Mutex<()> =
    std::sync::Mutex::new(());
