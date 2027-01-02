//! Pure source scan and catalog-backed analysis of a SASE block interior.

mod analyze;
mod messages;
mod model_facts;
mod scan;
mod wire;

#[cfg(test)]
mod analyze_tests;
#[cfg(test)]
mod messages_tests;
#[cfg(test)]
mod model_facts_tests;
#[cfg(test)]
mod tests;

pub use analyze::{
    analyze_sase_block, analyze_sase_block_request,
    analyze_sase_block_with_options, sase_block_refuses,
    sase_block_refuses_directive,
};
pub use scan::scan_sase_block;
pub use wire::{
    SaseBlockAnalysisWire, SaseBlockAnalyzeRequestWire, SaseBlockArgWire,
    SaseBlockCallSyntaxWire, SaseBlockCallWire, SaseBlockCatalogsWire,
    SaseBlockCommandSubstitutionWire, SaseBlockDirectiveWire,
    SaseBlockFramingWire, SaseBlockProjectFormWire, SaseBlockProjectRefWire,
    SaseBlockResolvedDirectiveWire, SaseBlockResolvedMacroWire,
    SaseBlockResolvedProjectRefWire, SaseBlockScanWire, SaseBlockSegmentWire,
    SaseBlockSeparatorWire, SASE_BLOCK_ANALYSIS_WIRE_SCHEMA_VERSION,
    SASE_BLOCK_SCAN_WIRE_SCHEMA_VERSION,
};
