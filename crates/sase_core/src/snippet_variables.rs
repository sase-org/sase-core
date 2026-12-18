//! Compatibility exports for the snippet variable engine.
//!
//! The implementation lives in the pinned `snipstop-core` dependency so the
//! editor, LSP, and Python surfaces share exactly one parser and substitution
//! policy.

pub use snipstop_core::variables::{
    extract_direct_variables, substitute_snippet_variables,
    PROJECT_SNIPPET_VARIABLE,
};
