use serde::{Deserialize, Serialize};

use crate::agent_hold::AgentHoldRecordWire;

use crate::queue_directive::resolve_queue_capacity;
use crate::urgency::UrgencyStateWire;

pub const RUNNER_CAPACITY_POLICY_SCHEMA_VERSION: u32 = 8;
pub const DEFAULT_WAIT_PRIORITY: i32 = 10;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacityRequestWire {
    #[serde(default = "runner_capacity_policy_schema_version")]
    pub schema_version: u32,
    pub effective_limit: f64,
    #[serde(default)]
    pub records: Vec<RunnerCapacityRecordWire>,
    #[serde(default)]
    pub holds: Vec<AgentHoldRecordWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate: Option<RunnerCapacityRecordWire>,
    #[serde(default)]
    pub now: Option<String>,
    #[serde(default)]
    pub deference_seconds_per_step: u32,
    #[serde(default)]
    pub deference_max_seconds: u32,
    #[serde(default)]
    pub feature_flags: Vec<String>,
    /// The current urgency table and profile. Every record that names a level
    /// is judged by it, whatever that record saved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency: Option<UrgencyStateWire>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacityRecordWire {
    pub artifact_dir: String,
    pub project_name: String,
    #[serde(default = "default_workflow_dir")]
    pub workflow_dir_name: String,
    pub timestamp: String,
    #[serde(default)]
    pub agent_name: Option<String>,
    #[serde(default)]
    pub workflow: Option<String>,
    #[serde(default)]
    pub clan: Option<String>,
    #[serde(default)]
    pub tribe: Option<String>,
    #[serde(default)]
    pub tribes: Vec<String>,
    #[serde(default)]
    pub created_at: Option<f64>,
    #[serde(default = "default_true")]
    pub has_agent_meta: bool,
    #[serde(default)]
    pub has_done_marker: bool,
    #[serde(default = "default_true")]
    pub appears_as_agent: bool,
    #[serde(default = "default_true")]
    pub live: bool,
    #[serde(default)]
    pub pending_question: bool,
    #[serde(default)]
    pub pid: Option<i64>,
    #[serde(default)]
    pub run_started_at: Option<String>,
    #[serde(default)]
    pub parent_timestamp: Option<String>,
    #[serde(default)]
    pub agent_session: Option<String>,
    #[serde(default)]
    pub agent_session_role: Option<String>,
    #[serde(default, alias = "agent_family_parallel")]
    pub agent_session_parallel: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner_claim_owner_key: Option<String>,
    #[serde(default)]
    pub agent_session_turn_kind: Option<String>,
    #[serde(default)]
    pub agent_session_turn_id: Option<String>,
    #[serde(default)]
    pub agent_session_turn_state: Option<String>,
    #[serde(default)]
    pub queue_weight: Option<f64>,
    #[serde(default)]
    pub queue_weight_explicit: bool,
    #[serde(default)]
    pub queue_weight_invalid: bool,
    #[serde(default)]
    pub queue_weight_inherited: bool,
    #[serde(default)]
    pub slot_requested_at: Option<String>,
    #[serde(default)]
    pub queue_capacity: Option<i64>,
    #[serde(default)]
    pub queue_capacity_explicit: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_capacity_multiplier: Option<f64>,
    /// Role defaults are always bounded by the machine, even after lifting to weight.
    /// So is the limit of an urgency level that keeps units free.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub queue_capacity_from_role: bool,
    /// The urgency level that this agent follows. The saved limit and priority
    /// are then only its last ones.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency_level: Option<u32>,
    /// The limit came from the level, and nothing typed replaced it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub urgency_capacity: bool,
    /// The priority came from the level, and nothing typed replaced it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub urgency_priority: bool,
    #[serde(default, skip_serializing)]
    pub(super) wait_runners: Option<i64>,
    #[serde(default, skip_serializing)]
    pub(super) wait_runners_explicit: bool,
    #[serde(default)]
    pub wait_priority: Option<i64>,
    #[serde(default)]
    pub eligible_since: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacityDiagnosticWire {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_dir: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacityClaimWire {
    pub owner_key: String,
    pub project_name: String,
    pub claim_kind: String,
    pub lineage_key: String,
    pub occupied_lanes: u32,
    pub occupied_capacity: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_artifact_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_timestamp: Option<String>,
    #[serde(default)]
    pub artifact_dirs: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacityBlockerWire {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needed_capacity: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_capacity: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occupied_capacity: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_threshold: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admission_limit: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hold_expires_at: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacityWaiterWire {
    pub artifact_dir: String,
    pub queue_position: u32,
    pub priority: i32,
    pub slot_requested_at: String,
    pub timestamp: String,
    pub requested_weight: f64,
    #[serde(
        default,
        alias = "wait_runners",
        skip_serializing_if = "Option::is_none"
    )]
    pub queue_capacity: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_capacity_multiplier: Option<f64>,
    /// The level that the record names, for a limit or priority from it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub urgency_level: Option<u32>,
    /// The capacity fields above are the last limit to save for a waiter with
    /// a level. This says that the machine bounds them.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub urgency_capacity_bounded: bool,
    pub admission_limit: f64,
    pub eligible: bool,
    #[serde(default)]
    pub parked: bool,
    #[serde(default)]
    pub capacity_shortfall: f64,
    #[serde(default)]
    pub wait_capacity_shortfall: f64,
    #[serde(default)]
    pub blockers: Vec<RunnerCapacityBlockerWire>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacityCandidateDecisionWire {
    pub artifact_dir: String,
    pub decision: String,
    pub owner_key: String,
    pub claim_kind: String,
    pub lineage_key: String,
    pub requested_weight: f64,
    pub effective_weight: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inherited_weight: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_claim_weight: Option<f64>,
    pub explicit_weight_compatibility: String,
    pub eligible: bool,
    #[serde(default)]
    pub blockers: Vec<RunnerCapacityBlockerWire>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacityAccountingWire {
    pub artifact_dir: String,
    pub project_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_name: Option<String>,
    pub state: String,
    pub charged_weight: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_weight: Option<f64>,
    pub weight_source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_owner_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_holder_artifact_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_code: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerCapacitySnapshotWire {
    pub schema_version: u32,
    pub effective_limit: f64,
    pub occupied_lanes: u32,
    pub occupied_capacity: f64,
    #[serde(default)]
    pub claims: Vec<RunnerCapacityClaimWire>,
    #[serde(default)]
    pub accounting: Vec<RunnerCapacityAccountingWire>,
    #[serde(default = "default_true")]
    pub accounting_valid: bool,
    #[serde(default)]
    pub waiters: Vec<RunnerCapacityWaiterWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_eligible_artifact_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_decision: Option<RunnerCapacityCandidateDecisionWire>,
    #[serde(default)]
    pub diagnostics: Vec<RunnerCapacityDiagnosticWire>,
}

pub fn runner_capacity_policy_schema_version() -> u32 {
    RUNNER_CAPACITY_POLICY_SCHEMA_VERSION
}

impl RunnerCapacityRecordWire {
    pub(super) fn normalize_queue_capacity_aliases(&mut self) {
        let (capacity, explicit) = resolve_queue_capacity(
            self.queue_capacity,
            self.wait_runners.take(),
            self.queue_capacity_explicit,
            self.wait_runners_explicit,
        );
        self.queue_capacity = capacity;
        self.queue_capacity_explicit = explicit;
        self.wait_runners_explicit = false;
    }
}

pub(super) fn diagnostic(
    code: &str,
    message: &str,
    artifact_dir: Option<String>,
) -> RunnerCapacityDiagnosticWire {
    RunnerCapacityDiagnosticWire {
        code: code.to_string(),
        message: message.to_string(),
        artifact_dir,
    }
}

pub(super) fn blocker(
    code: &str,
    message: &str,
    needed_capacity: Option<f64>,
    free_capacity: Option<f64>,
    occupied_capacity: Option<f64>,
    capacity_threshold: Option<u32>,
    admission_limit: Option<f64>,
) -> RunnerCapacityBlockerWire {
    RunnerCapacityBlockerWire {
        code: code.to_string(),
        message: message.to_string(),
        needed_capacity,
        free_capacity,
        occupied_capacity,
        capacity_threshold,
        admission_limit,
        held_by: None,
        hold_expires_at: None,
    }
}

fn default_true() -> bool {
    true
}

fn default_workflow_dir() -> String {
    "ace-run".to_string()
}
