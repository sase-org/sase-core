//! Compatibility exports for snippet composition and trigger validation.
//!
//! `snipstop-core` owns catalog composition, call-graph analysis, scopes, and
//! trigger matching. Keeping this module as a facade preserves existing Rust
//! paths while preventing the engines from drifting.

pub use snipstop_core::catalog::{
    compose_catalog, compose_snippet_catalog, is_valid_snippet_trigger,
    validate_snippet_trigger, validate_trigger_for_mode, ComposedCatalog,
    ComposedSnippetCatalog, MatchMode, SnippetCall, SnippetCallStatus,
    SnippetDefinition, SnippetDiagnostic, SnippetScope, SnippetSourceSpan,
    SnippetTriggerValidation,
};
