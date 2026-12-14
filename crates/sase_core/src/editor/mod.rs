//! Editor services: completion, definition, diagnostics, and syntax edits.
pub mod accept_mode;
pub mod alternation;
pub mod argument_spans;
pub mod argument_syntax_edit;
pub mod at_reference;
pub mod completion;
pub mod definition;
pub mod diagnostics;
pub mod directive;
mod exclusion;
pub mod file;
mod frontmatter;
pub mod fuzzy;
pub mod hover;
pub mod jinja;
pub mod macro_arg_choices;
pub(crate) mod macro_args;
pub mod model_alias_shortcut;
mod model_choice;
pub mod placeholder;
pub mod token;
pub mod wire;

pub use accept_mode::{CompletionAcceptModeWire, CompletionAcceptStatusWire};
pub use alternation::{
    scan_alternations, AlternationFormWire, AlternationScanWire,
};
pub use argument_spans::{
    extract_macro_argument_spans, extract_macro_argument_spans_with_catalog,
    extract_macro_call_name_spans,
};
pub use argument_syntax_edit::{
    map_normalized_byte_offset_to_actual, map_normalized_range_to_actual,
    normalize_macro_spacer_transition, plan_argument_colon_to_parentheses_edit,
    plan_argument_double_colon_to_parentheses_edit,
    plan_argument_list_continuation_edit,
    plan_macro_completion_spacer_to_parentheses_edit,
    MacroCompletionSpacerWire,
};
pub use at_reference::{
    build_at_reference_menu, build_at_reference_menu_with_options,
    build_at_reference_menu_with_payload_index, detect_at_reference_context,
    AtReferenceContextWire, AtReferenceGroup, AtReferenceInventoryWire,
    AtReferenceKindRowWire, AtReferenceMenuOptionsWire, AtReferenceMenuWire,
    AtReferencePathQueryWire, AtReferencePathRowWire, AtReferencePayloadIndex,
    AtReferencePayloadRowWire, AtReferenceRowWire, AtReferenceStage,
    AT_REFERENCE_MAX_GROUP_ROWS,
};
pub use completion::{
    apply_vcs_ref_selection, apply_vcs_repo_selection,
    assist_entries_from_catalog, build_agent_completion_candidates,
    build_artifact_ref_kind_completion_candidates,
    build_artifact_ref_payload_completion_candidates,
    build_artifact_ref_payload_inventory, build_directive_clause_candidates,
    build_identity_target_candidates, build_macro_arg_name_candidates,
    build_macro_completion_candidates, build_snippet_completion_candidates,
    build_vcs_project_completion_candidates_with_targets,
    build_vcs_ref_completion_candidates, build_vcs_repo_completion_candidates,
    build_wait_completion_candidates,
    build_wait_completion_candidates_for_form, classify_completion_context,
    classify_completion_context_with_artifacts_and_workflows,
    classify_completion_context_with_workflows, colon_args_skeleton,
    detect_artifact_ref_context_at_position,
    detect_vcs_ref_context_at_position, detect_vcs_repo_context_at_position,
    named_args_skeleton, vcs_project_entry_targets,
};
pub use definition::{definition_at_position, DefinitionTarget};
pub use diagnostics::{
    analyze_artifact_refs, analyze_document, analyze_document_with_snapshot,
    argument_diagnostics_with_snapshot, queue_directive_diagnostics,
    typed_launch_directive_diagnostics,
};
pub use directive::{
    build_bead_completion_candidates, build_directive_completion_candidates,
    build_directive_completion_candidates_with_flags,
    build_directive_keyword_candidates,
    build_directive_static_value_candidates,
    build_filtered_directive_keyword_candidates, canonical_directive_name,
    detect_directive_context_at_position, directive_allows_keywords,
    directive_argument_candidates, directive_contract,
    directive_contract_with_flags, directive_is_hidden_from_name_completion,
    directive_is_hidden_from_name_completion_with_flags, directive_metadata,
    directive_metadata_with_flags, queue_directive_metadata,
    rank_and_filter_bead_entries, BEAD_COMPLETION_LIMIT, DIRECTIVES,
};
pub use file::{
    build_file_completion_candidates,
    build_file_completion_candidates_with_base,
    build_file_history_completion_candidates,
};
pub use frontmatter::{
    diagnostics_with_registry as frontmatter_diagnostics_with_registry,
    diagnostics_with_registry_and_snapshot as frontmatter_diagnostics_with_registry_and_snapshot,
    field_schema as frontmatter_field_schema,
    input_type_completion_at as frontmatter_input_type_completion_at,
    input_type_schema as frontmatter_input_type_schema,
    input_type_schema_with_registry as frontmatter_input_type_schema_with_registry,
    validate as validate_frontmatter,
    validate_field as validate_frontmatter_field,
    validate_field_with_registry as validate_frontmatter_field_with_registry,
    validate_with_registry as validate_frontmatter_with_registry,
    FrontmatterInputTypeCompletion,
};
pub use fuzzy::{compare_fuzzy, fuzzy_match, FuzzyMatch};
pub use hover::{
    hover_at_position, hover_at_position_with_flags,
    hover_at_position_with_snapshot,
};
pub use macro_arg_choices::{
    macro_argument_choice_candidates, macro_input_type_label,
    quote_macro_arg_value, MacroChoiceCandidateWire,
};
pub(crate) use macro_args::{
    find_matching_bracket_for_args, parse_macro_reference_body,
};
pub use model_alias_shortcut::{
    detect_model_alias_shortcut_context,
    filter_explicit_model_shortcut_entries,
    filter_model_alias_shortcut_entries, model_shortcut_context,
    model_shortcut_edit, model_shortcut_edit_with_mode,
    plan_model_alias_shortcut_edit, plan_model_alias_shortcut_edit_with_mode,
    ModelAliasShortcutContextWire, ModelAliasShortcutEditWire,
    ModelShortcutContextWire, ModelShortcutEditWire, ModelShortcutKind,
    MODEL_ALIAS_SHORTCUT_WIRE_SCHEMA_VERSION,
    MODEL_SHORTCUT_WIRE_SCHEMA_VERSION,
};
pub use placeholder::{
    build_placeholder_completion_candidates,
    detect_placeholder_context_at_position, extract_placeholder_spans,
    placeholder_input_names, raw_placeholder_fields,
    substitute_raw_placeholders, PlaceholderCandidate,
    PlaceholderCandidateSource, PlaceholderCompletion, PlaceholderContext,
    PlaceholderSpan, RawPlaceholderField, PLACEHOLDER_MAX_INNER_CHARS,
};
pub use token::{
    extract_token_at_position, is_macro_like_token, is_path_like_token,
    is_slash_skill_like_token, is_snippet_trigger_token,
    is_vcs_project_trigger_token, macro_reference_name,
    slash_skill_reference_name, vcs_project_trigger_token, DocumentSnapshot,
};
pub use wire::{
    directive_body_kind, directive_examples, directive_snippet_recipes,
    directive_snippet_recipes_with_flags, directive_synopsis,
    AgentCatalogRequest, AgentCatalogResponse, AgentCompletionEntry,
    ArtifactRefCompletionMode, ArtifactRefCompletionTrigger,
    BeadCompletionEntry, CompletionCandidate, CompletionContext,
    CompletionContextKind, CompletionList, DiagnosticSeverity,
    DirectiveBodyKind, DirectiveClauseContext, DirectiveClauseKind,
    DirectiveCompletionInventories, DirectiveContractEntry,
    DirectiveFinalizerEntry, DirectiveKeywordContract, DirectiveKeywordSpec,
    DirectiveMachineEntry, DirectiveMetadata, DirectiveModelAliasKey,
    DirectiveModelEntry, DirectiveSnippetRecipeContract,
    DirectiveSuggestedValue, DirectiveSuggestedValueWire, DirectiveSyntaxForm,
    DirectiveValueRole, EditorDiagnostic, EditorDiagnosticData,
    EditorDiagnosticSuggestion, EditorPosition, EditorRange, EditorTextEdit,
    FinalizerCatalogRequest, FinalizerCatalogResponse, FrontmatterFieldKind,
    FrontmatterFieldSchema, FrontmatterInputType, HoverPayload,
    MacroArgumentSource, MacroArgumentSpan, MacroArgumentSpanRole,
    MacroArgumentSpanValidity, MacroAssistEntry, MacroCallNameSpan,
    MacroInputHint, TokenInfo, VcsNamespaceEntry, VcsProjectCatalogWire,
    VcsProjectEntry, VcsRefTrigger, VcsRepoCatalogRequest,
    VcsRepoCatalogResponse, VcsRepoEntry, VcsRepoTrigger,
    AGENT_CATALOG_SCHEMA_VERSION, EDITOR_WIRE_SCHEMA_VERSION,
    FINALIZER_CATALOG_SCHEMA_VERSION, VCS_PROJECT_CATALOG_SCHEMA_VERSION,
    VCS_REPO_CATALOG_SCHEMA_VERSION,
};
