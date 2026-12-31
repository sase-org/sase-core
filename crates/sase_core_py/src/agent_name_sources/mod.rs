//! Python entry points for the agent name source scan and stat-only recheck.

mod bindings;
pub(crate) use bindings::register_agent_name_sources;

#[cfg(test)]
mod tests;
