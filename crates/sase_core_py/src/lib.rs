//! PyO3 bindings for `sase_core`.
//!
//! The Python surface is the `#[pyo3(name = ...)]` functions each domain's
//! `register_<domain>` registers. Nothing parses this header, so do not grow
//! it back into a binding list.
//!
//! Dict shapes mirror the Python wire dataclasses in
//! `src/sase/core/query_wire.py` (rectangular, all fields always
//! present) so the Python side can rehydrate them with the existing wire
//! converters. The pure `sase_core` crate uses serde's tagged-union shape
//! for `QueryExprWire`; the converters in `query/` translate between the
//! two so neither side has to bend.
//!
//! `QueryErrorWire` is surfaced as a Python `ValueError` whose message is
//! the wire error's `Display` form so existing UI validation that catches
//! `ValueError` keeps working.

// `pyo3::pyfunction` macro expansion contains a `From::from` for `PyErr`
// that clippy 1.95+ reports as `useless_conversion`. The annotation has
// to live at the module scope because the macro generates wrapper code
// outside the user-written function body.
#![allow(clippy::useless_conversion)]

mod agent_auto_restart;
mod agent_custody;
mod agent_hijack;
mod agent_holds;
mod agent_identity;
mod agent_launch;
mod agent_name_sources;
mod agent_run_state;
mod agent_scan;
mod agent_tab;
mod approved_launch;
mod artifact_links;
mod artifact_refs;
mod autonomy;
mod axe;
mod bead_decisions;
mod beads;
mod capability_rung;
mod clan_waves;
mod command_line;
mod config;
mod continuation;
mod editor_completion;
mod editor_content;
mod escalation_incident;
mod fleet;
mod fleet_attention;
mod footprint;
mod goals;
mod instruction_manifest;
mod instruction_readout;
mod json_bridge;
mod machine_restart;
mod macro_input_types;
mod memory_history;
mod migration;
mod mobile_pairing;
mod note_attachment;
mod notifications;
mod plans;
mod prelude;
mod procs;
mod project_onboarding;
mod project_stats;
mod project_tag;
mod project_tree;
mod prompt_command_substitution;
mod prompt_prediction;
mod prose_diff;
mod provider_policy;
mod query;
mod question_copy;
mod release_steward;
mod staged_handoff;
mod stranded_work;
mod sudo;
mod swarm_shape;
mod telemetry;
mod urgency;
mod vcs;
mod wait_epic_follow;
mod wait_target;
mod workspace_retention;

#[cfg(test)]
mod test_support;

use prelude::*;

pub use sase_core as core;

#[pymodule]
#[pyo3(name = "sase_core_rs")]
fn sase_core_rs(_py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    query::register_query(m)?;
    release_steward::register_release_steward(m)?;
    command_line::register_command_line(m)?;
    agent_identity::register_agent_identity(m)?;
    agent_name_sources::register_agent_name_sources(m)?;
    vcs::register_vcs(m)?;
    config::register_config(m)?;
    editor_completion::register_editor_completion(m)?;
    macro_input_types::register_macro_input_types(m)?;
    editor_content::register_editor_content(m)?;
    agent_scan::register_agent_scan(m)?;
    agent_tab::register_agent_tab(m)?;
    agent_auto_restart::register_agent_auto_restart(m)?;
    agent_custody::register_agent_custody(m)?;
    agent_hijack::register_agent_hijack(m)?;
    bead_decisions::register_bead_decisions(m)?;
    beads::register_beads(m)?;
    capability_rung::register_capability_rung(m)?;
    escalation_incident::register_escalation_incident(m)?;
    clan_waves::register_clan_waves(m)?;
    swarm_shape::register_swarm_shape(m)?;
    note_attachment::register_note_attachment(m)?;
    plans::register_plans(m)?;
    artifact_refs::register_artifact_refs(m)?;
    artifact_links::register_artifact_links(m)?;
    autonomy::register_autonomy(m)?;
    migration::register_migration(m)?;
    mobile_pairing::register_mobile_pairing(m)?;
    notifications::register_notifications(m)?;
    procs::register_procs(m)?;
    project_onboarding::register_project_onboarding(m)?;
    project_stats::register_project_stats(m)?;
    project_tag::register_project_tag(m)?;
    project_tree::register_project_tree(m)?;
    question_copy::register_question_copy(m)?;
    prose_diff::register_prose_diff(m)?;
    memory_history::register_memory_history(m)?;
    agent_launch::register_agent_launch(m)?;
    agent_run_state::register_agent_run_state(m)?;
    provider_policy::register_provider_policy(m)?;
    urgency::register_urgency(m)?;
    axe::register_axe(m)?;
    wait_epic_follow::register_wait_epic_follow(m)?;
    wait_target::register_wait_target(m)?;
    workspace_retention::register_workspace_retention(m)?;
    staged_handoff::register_staged_handoff(m)?;
    stranded_work::register_stranded_work(m)?;
    agent_holds::register_agent_holds(m)?;
    approved_launch::register_approved_launch(m)?;
    goals::register_goals(m)?;
    fleet::register_fleet(m)?;
    fleet_attention::register_fleet_attention(m)?;
    footprint::register_footprint(m)?;
    sudo::register_sudo(m)?;
    continuation::register_continuation(m)?;
    telemetry::register_telemetry(m)?;
    prompt_command_substitution::register_prompt_command_substitution(m)?;
    prompt_prediction::register_prompt_prediction(m)?;
    instruction_manifest::register_instruction_manifest(m)?;
    instruction_readout::register_instruction_readout(m)?;
    machine_restart::register_machine_restart(m)?;
    Ok(())
}
