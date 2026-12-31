//! Ordered, versioned projections of agent metadata and dismissed bundles.

mod cache;
mod files;
mod scan;
mod walk;
mod wire;

pub use scan::{agent_name_sources_signature, scan_agent_name_sources};
pub use wire::{
    AgentNameArtifactWire, AgentNameSourceStateWire,
    AgentNameSourceVersionWire, AgentNameSourceWire,
    AgentNameSourcesRequestWire, AgentNameSourcesWire,
};

#[cfg(test)]
mod tests;
