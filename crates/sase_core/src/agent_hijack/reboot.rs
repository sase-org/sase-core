//! A reboot can take custody of a working turn whose runner died with its
//! boot. Interactive hijacks never use this exception.

use serde::{Deserialize, Serialize};

use super::eligibility::{immediate, refused};
use super::origin::{agent_hijack_provenance, AgentHijackInterruptedTurnWire};
use super::wire::*;
use crate::agent_launch::{parse_workspace_claim, WorkspaceClaimWire};
use crate::machine_restart::{
    RestartAgentFactsWire, RestartLivenessWire, RestartPauseWire,
    RestartWorkWire,
};

/// Identity saved by the restart scan. Also accepts the host's Turn mapping.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RebootTurnWire {
    pub turn_dir: String,
    pub artifacts_dir: String,
    pub project_file: String,
    pub pid: i64,
    pub process_identity: String,
    pub claim: String,
}

impl RebootTurnWire {
    pub(crate) fn boot(&self) -> Option<&str> {
        let (boot, ticks) = self.process_identity.split_once(':')?;
        (!boot.trim().is_empty() && ticks.parse::<u64>().is_ok())
            .then_some(boot)
    }

    /// Reuse the RUNNING parser. A positive slot or PID alone does not
    /// identify its launch. The claim belongs to the first turn the runner ran.
    pub(crate) fn numbered_claim(&self) -> Option<WorkspaceClaimWire> {
        if self.project_file.trim().is_empty()
            || self.turn_dir.trim().is_empty()
            || self.pid <= 0
            || self.claim.contains(['\n', '\r'])
        {
            return None;
        }
        let claim = parse_workspace_claim(&self.claim)?;
        let launch = std::path::Path::new(&self.artifacts_dir)
            .file_name()?
            .to_str()?;
        (claim.workspace_num > 0
            && i64::from(claim.pid) == self.pid
            && claim.artifacts_timestamp.as_deref() == Some(launch))
        .then_some(claim)
    }

    pub(crate) fn matches(
        &self,
        saved: &AgentHijackInterruptedTurnWire,
    ) -> bool {
        self.turn_dir == saved.turn_dir
            && self.artifacts_dir == saved.artifacts_dir
            && Some(self.pid) == saved.pid
            && Some(&self.process_identity) == saved.process_identity.as_ref()
            && Some(&self.claim) == saved.claim.as_ref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RebootPauseRequestWire {
    pub restart_id: String,
    pub current_boot_id: String,
    pub ended_boot_ids: Vec<String>,
    pub turn: RebootTurnWire,
    /// A fresh look at the exact member and its unique current claim.
    pub observed: RebootTurnWire,
    pub agent: RestartAgentFactsWire,
    pub finalizer_alive: Option<bool>,
    pub has_staged_handoff: Option<bool>,
}

/// A dead finalizer leaves work to protect. A live one keeps its turn.
/// `liveness` is about the recorded process identity, never the PID alone.
pub fn agent_hijack_reboot_pause(
    request: &RebootPauseRequestWire,
) -> AgentHijackEligibilityDecisionV2Wire {
    let deny = |code, message| refused(code, message, "leave the turn alone");
    let agent = &request.agent;
    let turn = &request.turn;
    if agent.finished == Some(true) {
        return deny("finished", "the turn already finished");
    }
    if agent.stop_requested == Some(true) {
        return deny("stop_requested", "someone stopped the turn");
    }
    if agent.bead_canceled == Some(true) {
        return deny("bead_canceled", "the bead was canceled");
    }
    if agent.pause != RestartPauseWire::NotPaused {
        return deny("custody", "another hold may own the turn");
    }
    if request.finalizer_alive != Some(false)
        || request.has_staged_handoff != Some(false)
    {
        return deny(
            "host_owned",
            "a finalizer or staged handoff may still own the turn",
        );
    }
    if request.restart_id.trim().is_empty()
        || agent.key != turn.turn_dir
        || turn != &request.observed
    {
        return deny("turn_mismatch", "the restart, turn or claim changed");
    }
    if agent.remote != Some(false)
        || agent.work != RestartWorkWire::Agent
        || agent.started != Some(true)
        || agent.liveness != RestartLivenessWire::Dead
        || agent.finished != Some(false)
        || agent.stop_requested != Some(false)
        || agent.bead_canceled != Some(false)
        || !matches!(
            agent.turn_phase.as_deref(),
            Some(
                "preparing"
                    | "running"
                    | "provider_running"
                    | "provider_done"
                    | "finalizing"
                    | "handoff"
            )
        )
    {
        return deny(
            "unproven_turn",
            "cannot prove a local working turn was cut off",
        );
    }
    if !turn.boot().is_some_and(|boot| {
        !request.current_boot_id.trim().is_empty()
            && boot != request.current_boot_id.trim()
            && agent.boot_id.as_deref() == Some(boot)
            && request.ended_boot_ids.iter().any(|ended| ended == boot)
    }) {
        return deny(
            "wrong_boot",
            "the process did not belong to a boot being recovered",
        );
    }
    if agent.own_workspace != Some(true) || turn.numbered_claim().is_none() {
        return deny(
            "claim_mismatch",
            "the numbered claim does not identify this launch",
        );
    }
    immediate(HIJACK_ADAPTER_PROCESSLESS)
}

/// Times are Unix seconds. The host parses the ledger's local timestamp and
/// supplies a receipt only for a successfully delivered warning.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RebootExpiryRequestWire {
    pub record: AgentHijackRecordWire,
    pub hijacked_at: Option<f64>,
    pub ttl_days: i32,
    pub now: f64,
    pub warned_at: Option<f64>,
    pub warned_key: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RebootExpiryActionWire {
    /// Personal hijacks have their own existing expiry rules.
    Personal,
    Keep,
    Warn,
    /// Recheck the active record, read back the work and use the ledger CAS
    /// before releasing anything.
    Verify,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RebootExpiryDecisionWire {
    pub action: RebootExpiryActionWire,
    pub warning_key: Option<String>,
    pub warn_at: Option<f64>,
    pub expires_at: Option<f64>,
}

pub fn agent_hijack_reboot_expiry(
    request: &RebootExpiryRequestWire,
) -> RebootExpiryDecisionWire {
    use RebootExpiryActionWire::*;
    let record = &request.record;
    let origin = agent_hijack_provenance(
        Some(record.origin.as_str()),
        record.restart_id.as_deref(),
    );
    let mut decision = RebootExpiryDecisionWire {
        action: Keep,
        warning_key: None,
        warn_at: None,
        expires_at: None,
    };
    if origin.held_by == super::HIJACK_ORIGIN_PERSON {
        decision.action = Personal;
        return decision;
    }
    let Some(start) =
        request.hijacked_at.filter(|at| at.is_finite() && *at > 0.0)
    else {
        return decision;
    };
    if origin.restart_id.is_none()
        || record.hijack_id.trim().is_empty()
        || record.schema_version != AGENT_HIJACK_WIRE_SCHEMA_VERSION
        || record.state != HIJACK_HELD
        || request.ttl_days <= 0
        || !request.now.is_finite()
    {
        return decision;
    }
    const DAY: f64 = 86_400.0;
    let ttl = f64::from(request.ttl_days) * DAY;
    let deadline = start + ttl;
    let warn = deadline - DAY.min(ttl / 2.0);
    let key = format!("reboot-expiry:{}", record.hijack_id);
    let delivered = request.warned_key.as_ref() == Some(&key)
        && request
            .warned_at
            .is_some_and(|at| at >= warn && at <= request.now);
    decision.warning_key = Some(key);
    decision.warn_at = Some(warn);
    decision.expires_at = Some(deadline);
    // Missing the window never combines a warning and release in one sweep.
    if request.now >= warn && !delivered {
        decision.action = Warn;
    } else if request.now >= deadline
        && request.warned_at.is_some_and(|at| at < request.now)
    {
        decision.action = Verify;
    }
    decision
}
