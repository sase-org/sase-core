//! Pure-Rust plan discovery contract for `sase plan search`.
//!
//! Mirrors the bead-search architecture (`bead/`): owned wire records plus a
//! read layer that scans and parses markdown plan artifacts, with no PyO3
//! types so binding/TUI/web frontends can reuse the same logic. This phase
//! covers the wire model, discovery (read layer), and the search/filter/rank
//! engine built on top of it.

pub mod artifact_link;
pub mod decisions;
pub mod read;
pub mod refs;
pub mod search;
pub mod validate;
pub mod wire;

pub use artifact_link::{
    parse_sdd_artifact_link, parse_sdd_plan_header_block,
    remove_sdd_plan_header_section, render_sdd_artifact_link,
    render_sdd_plan_header_block, replace_sdd_plan_header_block,
    sdd_plan_header_block_span, upsert_sdd_artifact_link,
    upsert_sdd_plan_header_section, SddArtifactDocumentWire,
    SddArtifactLinkKindWire, SddArtifactLinkTypeWire,
    SddLegacyArtifactLinkWire, SddPlanHeaderDocumentWire,
    SddPlanHeaderEntryWire, SddPlanHeaderSectionKindWire,
    SddPlanHeaderSectionWire, MAX_RENDERED_PLAN_HEADER_ENTRIES,
    PLAN_HEADER_BLOCK_WIRE_SCHEMA_VERSION,
};
pub use decisions::{
    plan_decision_quote_match, plan_decision_sheet, plan_decision_summary,
    plan_decisions_digest, plan_decisions_payload, plan_decisions_prompt_block,
    plan_decisions_resolve, PlanDecisionCalloutWire, PlanDecisionChoiceWire,
    PlanDecisionDefinitionWire, PlanDecisionHostFactWire,
    PlanDecisionInheritedWire, PlanDecisionMemoryRecordWire,
    PlanDecisionMemoryWire, PlanDecisionQuoteClosestWire,
    PlanDecisionQuoteMatchWire, PlanDecisionQuoteTextWire,
    PlanDecisionResolveErrorWire, PlanDecisionResolveRowWire,
    PlanDecisionResolveWire, PlanDecisionSheetMemoryWire,
    PlanDecisionSheetRowWire, PlanDecisionSheetWire, PlanDecisionWire,
    DECISION_AUDIENCES, DECISION_PROVENANCES, DECISION_SUMMARY_FORMS,
    DECISION_SURFACES, DECISION_VERDICTS, QUOTE_MIN_WORDS,
};
pub use read::{read_plans, PLAN_READ_WIRE_SCHEMA_VERSION};
pub use refs::{
    canonicalize_plan_reference, parse_plan_reference, render_plan_reference,
    resolve_plan_reference, ParsedPlanReference,
};
pub use search::{
    search_plans, PLAN_SEARCH_FIELD_NAMES, PLAN_SEARCH_WIRE_SCHEMA_VERSION,
};
pub use validate::{
    plan_frontmatter_schema, plan_validate, plan_validate_with_mode,
    PlanDiagnosticWire, PlanFrontmatterFieldSpecWire, PlanPhaseWire,
    PlanResearchEntryWire, PlanValidationMode, PlanValidationResultWire,
    ValidatedPlanWire,
};
pub use wire::{
    PlanError, PlanReferenceResolutionWire, PlanSearchMatchWire, PlanWire,
    PLAN_REFERENCE_RESOLUTION_WIRE_SCHEMA_VERSION, PLAN_WIRE_SCHEMA_VERSION,
};
