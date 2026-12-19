//! Pure source scan of a SASE block interior over `*Wire` values.

mod scan;
mod wire;

#[cfg(test)]
mod tests;

pub use scan::scan_sase_block;
pub use wire::{
    SaseBlockArgWire, SaseBlockCallSyntaxWire, SaseBlockCallWire,
    SaseBlockCommandSubstitutionWire, SaseBlockDirectiveWire,
    SaseBlockFramingWire, SaseBlockProjectFormWire, SaseBlockProjectRefWire,
    SaseBlockScanWire, SaseBlockSegmentWire, SaseBlockSeparatorWire,
    SASE_BLOCK_SCAN_WIRE_SCHEMA_VERSION,
};
