//! Epic re-arm eligibility over host-collected waiter facts.
//!
//! A reboot kills every epic waiter of the old boot, and its recorded process
//! identity then reads as dead. The host collects each open epic's slot facts
//! (its phase and land agents) and passes them here. With no I/O, this module
//! decides whether the epic should be re-armed with one
//! `sase bead work <epic> --yes-to-all`, whether a live owner should only be
//! told, or why the epic is skipped.
//!
//! Reason names are a stable vocabulary: hosts print them as report counts.
//!
//! Slot classification, first match wins, for every slot that is not done:
//!
//! 1. `remote`: the record belongs to another machine.
//! 2. `live`: the runner is alive.
//! 3. `unknown_liveness`: liveness could not be determined.
//!
//! A dead slot is a re-arm candidate only when it is a pending waiter of a
//! phase or land role. Other dead slots are not classified. Candidates
//! continue:
//!
//! 4. `stopped`: the runner finalized or the user killed it.
//! 5. `unknown_boot`: no boot ID was recorded in its process identity.
//! 6. `pre_cutoff`: it started before the armed cutoff and no post-cutoff
//!    pass saw it alive. An unarmed cutoff makes every candidate pre-cutoff;
//!    guard mode makes none.
//! 7. `same_boot`: it died in the current boot (a crash).
//! 8. `previous_boot`: it died with a previous boot, so it is re-armable.
//!
//! A restart brings the waiting agents of an epic back one by one. The re-arm
//! is the fallback for those that it cannot start in place, so an epic with
//! re-armable slots still waits or stays down when
//! [`machine_restart_epic_hold`] says so.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::machine_restart::{
    machine_restart_epic_hold, MachineRestartError, RestartEpicHoldWire,
    RestartEpicWaiter, RestartHistoryWire,
};

pub const EPIC_REARM_WIRE_SCHEMA_VERSION: u32 = 1;

/// Bead status names that mean the epic is still open.
const OPEN_EPIC_STATUSES: [&str; 5] =
    ["open", "claimed", "ready", "snoozed", "in_progress"];

/// The zombie verdict state owned by `epic_liveness`.
const ZOMBIE_STATE: &str = "zombie";

/// Which agent of the epic clan a slot is.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EpicRearmSlotRoleWire {
    /// A phase agent, `<epic>.<N>`.
    Phase,
    /// The land agent, `<epic>.land` or the legacy `<epic>`.
    Land,
    /// Any other clan member. Counted for ownership, never re-armed.
    #[default]
    Other,
}

/// The host's liveness verdict for one slot's runner.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EpicRearmLivenessWire {
    Alive,
    Dead,
    /// Missing or unreadable evidence. Fails closed.
    #[default]
    Unknown,
}

/// What the host should do for one epic.
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EpicRearmActionWire {
    /// Submit one `sase bead work <epic> --yes-to-all` for this boot.
    Rearm,
    /// A live owner holds the epic: post one notice and launch nothing.
    NotifyLiveOwner,
    /// Do nothing.
    #[default]
    Skip,
}

/// The epic-level reason, listed in precedence order.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EpicRearmEpicReasonWire {
    NoBootId,
    EpicClosed,
    EpicUnknown,
    ZombieDeferred,
    RemoteSlot,
    NoPreviousBootWaiters,
    PreCutoff,
    AlreadyRearmed,
    /// Bringing agents back after a restart is switched off.
    RecoveryOff,
    /// A restart still decides about agents of the epic. Ask again later.
    RestartActive,
    /// A restart brought agents of the epic back, or left them to the user.
    LeftToRestart,
    LiveOwner,
    UnknownLiveness,
    Eligible,
}

impl EpicRearmEpicReasonWire {
    /// Every epic reason, in precedence order.
    pub const ALL: [Self; 14] = [
        Self::NoBootId,
        Self::EpicClosed,
        Self::EpicUnknown,
        Self::ZombieDeferred,
        Self::RemoteSlot,
        Self::NoPreviousBootWaiters,
        Self::PreCutoff,
        Self::AlreadyRearmed,
        Self::RecoveryOff,
        Self::RestartActive,
        Self::LeftToRestart,
        Self::LiveOwner,
        Self::UnknownLiveness,
        Self::Eligible,
    ];

    /// The stable wire name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NoBootId => "no_boot_id",
            Self::EpicClosed => "epic_closed",
            Self::EpicUnknown => "epic_unknown",
            Self::ZombieDeferred => "zombie_deferred",
            Self::RemoteSlot => "remote_slot",
            Self::NoPreviousBootWaiters => "no_previous_boot_waiters",
            Self::PreCutoff => "pre_cutoff",
            Self::AlreadyRearmed => "already_rearmed",
            Self::RecoveryOff => "recovery_off",
            Self::RestartActive => "restart_active",
            Self::LeftToRestart => "left_to_restart",
            Self::LiveOwner => "live_owner",
            Self::UnknownLiveness => "unknown_liveness",
            Self::Eligible => "eligible",
        }
    }

    /// The key this reason uses in [`EpicRearmReportWire::counts`].
    pub fn count_key(self) -> String {
        format!("epic_{}", self.as_str())
    }
}

impl From<RestartEpicHoldWire> for EpicRearmEpicReasonWire {
    fn from(hold: RestartEpicHoldWire) -> Self {
        match hold {
            RestartEpicHoldWire::RecoveryOff => Self::RecoveryOff,
            RestartEpicHoldWire::RestartActive => Self::RestartActive,
            RestartEpicHoldWire::LeftToRestart => Self::LeftToRestart,
        }
    }
}

/// The slot-level reason. See the module docs for its precedence.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum EpicRearmSlotReasonWire {
    Remote,
    Stopped,
    UnknownLiveness,
    UnknownBoot,
    PreCutoff,
    PreviousBoot,
    SameBoot,
    Live,
}

impl EpicRearmSlotReasonWire {
    /// Every slot reason.
    pub const ALL: [Self; 8] = [
        Self::Remote,
        Self::Stopped,
        Self::UnknownLiveness,
        Self::UnknownBoot,
        Self::PreCutoff,
        Self::PreviousBoot,
        Self::SameBoot,
        Self::Live,
    ];

    /// The stable wire name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Remote => "remote",
            Self::Stopped => "stopped",
            Self::UnknownLiveness => "unknown_liveness",
            Self::UnknownBoot => "unknown_boot",
            Self::PreCutoff => "pre_cutoff",
            Self::PreviousBoot => "previous_boot",
            Self::SameBoot => "same_boot",
            Self::Live => "live",
        }
    }

    /// The key this reason uses in [`EpicRearmReportWire::counts`].
    pub fn count_key(self) -> String {
        format!("slot_{}", self.as_str())
    }
}

/// One agent slot of an epic clan.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpicRearmSlotFactsWire {
    pub name: String,
    #[serde(default)]
    pub artifact_dir: String,
    #[serde(default)]
    pub role: EpicRearmSlotRoleWire,
    /// `waiting.json` present, no `ready.json`, not cancelled by a hijack.
    #[serde(default)]
    pub pending_wait: bool,
    /// The run has a done marker.
    #[serde(default)]
    pub done: bool,
    /// The record carries `source_machine` or `imported_source_owner`.
    #[serde(default)]
    pub remote: bool,
    #[serde(default)]
    pub liveness: EpicRearmLivenessWire,
    /// The boot ID part of the recorded `process_identity`.
    #[serde(default)]
    pub identity_boot_id: Option<String>,
    /// The runner stamped `stopped_at`.
    #[serde(default)]
    pub stopped: bool,
    /// A user kill intent is recorded for the run.
    #[serde(default)]
    pub user_kill_intent: bool,
    /// `booted_at`, then `run_started_at`, then `launch_submitted_at`.
    #[serde(default)]
    pub started_at: Option<f64>,
    /// A post-cutoff pass saw this runner alive (`cutoff_basis = observed`).
    #[serde(default)]
    pub observed_alive_after_cutoff: bool,
    /// Its key in the restart records, if a restart knows it.
    #[serde(default)]
    pub restart_key: Option<String>,
}

/// One epic's facts.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpicRearmEpicFactsWire {
    pub project_id: String,
    pub epic_id: String,
    /// A bead status name, or `missing` or `unknown`.
    #[serde(default)]
    pub epic_status: String,
    /// The epic's zombie verdict state, when the host collected it.
    #[serde(default)]
    pub zombie_state: Option<String>,
    /// A re-arm is already recorded for (project, epic, current boot).
    #[serde(default)]
    pub already_rearmed: bool,
    #[serde(default)]
    pub slots: Vec<EpicRearmSlotFactsWire>,
    /// Every agent of the epic that a restart record names, session members
    /// and agents without a slot included.
    #[serde(default)]
    pub restart_keys: Vec<String>,
}

/// One evaluation request.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpicRearmInputWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub current_boot_id: String,
    /// The armed cutoff. `None` means unarmed: every candidate is pre-cutoff.
    #[serde(default)]
    pub cutoff: Option<f64>,
    /// The execution-time recheck. Ignores the cutoff and `already_rearmed`.
    #[serde(default)]
    pub guard: bool,
    /// The host's account of its restarts. `None` means that it never kept
    /// one, so no restart brings any agent back.
    #[serde(default)]
    pub restarts: Option<RestartHistoryWire>,
    #[serde(default)]
    pub epics: Vec<EpicRearmEpicFactsWire>,
}

/// A same-boot crash of a past-cutoff waiter.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
)]
#[serde(deny_unknown_fields)]
pub struct EpicRearmCrashedSlotWire {
    pub name: String,
    pub artifact_dir: String,
}

/// The verdict for one epic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpicRearmVerdictWire {
    pub project_id: String,
    pub epic_id: String,
    pub action: EpicRearmActionWire,
    pub reason: EpicRearmEpicReasonWire,
    /// Names of the re-armable slots, sorted. Empty unless `action == rearm`.
    pub rearm_slots: Vec<String>,
    /// Same-boot crashes. Reported once the epic gets past `zombie_deferred`.
    pub crashed_slots: Vec<EpicRearmCrashedSlotWire>,
    /// Names of live slots, sorted.
    pub live_slots: Vec<String>,
    /// The land slot's name, preferring a pending, then a not-done slot.
    pub land_agent: Option<String>,
    /// Slot reason to count, for every classified slot not in `rearm_slots`.
    pub slot_skips: BTreeMap<String, u64>,
}

/// The report for one request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EpicRearmReportWire {
    pub schema_version: u32,
    /// Sorted by project, then epic.
    pub verdicts: Vec<EpicRearmVerdictWire>,
    /// `epic_<reason>` counts one per verdict. `slot_<reason>` counts every
    /// classified slot, re-armed or not. Every reason is present, even at zero.
    pub counts: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum EpicRearmError {
    #[error(
        "unsupported epic re-arm schema_version {found} (expected {expected})"
    )]
    UnsupportedSchema { found: u32, expected: u32 },
    #[error(transparent)]
    Restart(#[from] MachineRestartError),
}

fn default_schema_version() -> u32 {
    EPIC_REARM_WIRE_SCHEMA_VERSION
}

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

/// One classified slot.
struct SlotClass<'a> {
    slot: &'a EpicRearmSlotFactsWire,
    reason: EpicRearmSlotReasonWire,
    /// A candidate that died with a previous boot, before or past the cutoff.
    previous_boot: bool,
}

fn past_cutoff(
    input: &EpicRearmInputWire,
    slot: &EpicRearmSlotFactsWire,
) -> bool {
    if input.guard {
        return true;
    }
    let Some(cutoff) = input.cutoff else {
        return false;
    };
    slot.observed_alive_after_cutoff
        || slot.started_at.is_some_and(|started| started > cutoff)
}

fn classify_slot<'a>(
    input: &EpicRearmInputWire,
    current_boot_id: &str,
    slot: &'a EpicRearmSlotFactsWire,
) -> Option<SlotClass<'a>> {
    use EpicRearmSlotReasonWire as Reason;
    if slot.done {
        return None;
    }
    let class = |reason, previous_boot| SlotClass {
        slot,
        reason,
        previous_boot,
    };
    if slot.remote {
        return Some(class(Reason::Remote, false));
    }
    match slot.liveness {
        EpicRearmLivenessWire::Alive => {
            return Some(class(Reason::Live, false))
        }
        EpicRearmLivenessWire::Unknown => {
            return Some(class(Reason::UnknownLiveness, false))
        }
        EpicRearmLivenessWire::Dead => {}
    }
    if !slot.pending_wait || slot.role == EpicRearmSlotRoleWire::Other {
        return None;
    }
    if slot.stopped || slot.user_kill_intent {
        return Some(class(Reason::Stopped, false));
    }
    let Some(boot_id) = non_empty(slot.identity_boot_id.as_deref()) else {
        return Some(class(Reason::UnknownBoot, false));
    };
    let previous_boot = boot_id != current_boot_id;
    if !past_cutoff(input, slot) {
        return Some(class(Reason::PreCutoff, previous_boot));
    }
    if previous_boot {
        Some(class(Reason::PreviousBoot, true))
    } else {
        Some(class(Reason::SameBoot, false))
    }
}

fn land_agent(slots: &[EpicRearmSlotFactsWire]) -> Option<String> {
    slots
        .iter()
        .filter(|slot| {
            slot.role == EpicRearmSlotRoleWire::Land
                && !slot.name.trim().is_empty()
        })
        .min_by_key(|slot| (!slot.pending_wait, slot.done, slot.name.as_str()))
        .map(|slot| slot.name.clone())
}

fn sorted_names<'a>(names: impl Iterator<Item = &'a str>) -> Vec<String> {
    names
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(str::to_string)
        .collect()
}

fn skip_verdict(
    project_id: &str,
    epic_id: &str,
    reason: EpicRearmEpicReasonWire,
    land_agent: Option<String>,
) -> EpicRearmVerdictWire {
    EpicRearmVerdictWire {
        project_id: project_id.to_string(),
        epic_id: epic_id.to_string(),
        action: EpicRearmActionWire::Skip,
        reason,
        rearm_slots: Vec::new(),
        crashed_slots: Vec::new(),
        live_slots: Vec::new(),
        land_agent,
        slot_skips: BTreeMap::new(),
    }
}

/// What the restarts of the machine say about re-arming `epic`.
fn restart_hold(
    input: &EpicRearmInputWire,
    epic: &EpicRearmEpicFactsWire,
    classes: &[SlotClass<'_>],
) -> Result<Option<EpicRearmEpicReasonWire>, EpicRearmError> {
    let Some(history) = &input.restarts else {
        return Ok(None);
    };
    let waiters: Vec<RestartEpicWaiter<'_>> = classes
        .iter()
        .filter(|class| class.reason == EpicRearmSlotReasonWire::PreviousBoot)
        .map(|class| RestartEpicWaiter {
            boot_id: class.slot.identity_boot_id.as_deref().unwrap_or(""),
            key: non_empty(class.slot.restart_key.as_deref()),
        })
        .collect();
    let hold =
        machine_restart_epic_hold(history, &epic.restart_keys, &waiters)?;
    Ok(hold.map(Into::into))
}

type EpicVerdict = (EpicRearmVerdictWire, Vec<EpicRearmSlotReasonWire>);

/// The verdict for one epic plus the reasons of its classified slots.
fn evaluate_epic(
    input: &EpicRearmInputWire,
    current_boot_id: Option<&str>,
    epic: &EpicRearmEpicFactsWire,
) -> Result<EpicVerdict, EpicRearmError> {
    use EpicRearmEpicReasonWire as Reason;
    use EpicRearmSlotReasonWire as SlotReason;
    let skip = |reason| {
        let verdict = skip_verdict(
            &epic.project_id,
            &epic.epic_id,
            reason,
            land_agent(&epic.slots),
        );
        Ok((verdict, Vec::new()))
    };

    let Some(current_boot_id) = current_boot_id else {
        return skip(Reason::NoBootId);
    };
    let status = epic.epic_status.trim();
    if status == "closed" {
        return skip(Reason::EpicClosed);
    }
    if epic.epic_id.trim().is_empty() || !OPEN_EPIC_STATUSES.contains(&status) {
        return skip(Reason::EpicUnknown);
    }
    if non_empty(epic.zombie_state.as_deref()) == Some(ZOMBIE_STATE) {
        return skip(Reason::ZombieDeferred);
    }

    let classes: Vec<SlotClass<'_>> = epic
        .slots
        .iter()
        .filter_map(|slot| classify_slot(input, current_boot_id, slot))
        .collect();
    let has = |reason| classes.iter().any(|class| class.reason == reason);
    let mut crashed_slots: Vec<EpicRearmCrashedSlotWire> = classes
        .iter()
        .filter(|class| class.reason == SlotReason::SameBoot)
        .map(|class| EpicRearmCrashedSlotWire {
            name: class.slot.name.clone(),
            artifact_dir: class.slot.artifact_dir.clone(),
        })
        .collect();
    crashed_slots.sort();
    crashed_slots.dedup();
    let live_slots = sorted_names(
        classes
            .iter()
            .filter(|class| class.reason == SlotReason::Live)
            .map(|class| class.slot.name.as_str()),
    );
    let any_previous_boot = classes.iter().any(|class| class.previous_boot);

    let reason = if has(SlotReason::Remote) {
        Reason::RemoteSlot
    } else if !has(SlotReason::PreviousBoot) {
        if any_previous_boot {
            Reason::PreCutoff
        } else {
            Reason::NoPreviousBootWaiters
        }
    } else if epic.already_rearmed && !input.guard {
        Reason::AlreadyRearmed
    } else if let Some(hold) = restart_hold(input, epic, &classes)? {
        hold
    } else if !live_slots.is_empty() {
        Reason::LiveOwner
    } else if has(SlotReason::UnknownLiveness) {
        Reason::UnknownLiveness
    } else {
        Reason::Eligible
    };
    let action = match reason {
        Reason::Eligible => EpicRearmActionWire::Rearm,
        Reason::LiveOwner => EpicRearmActionWire::NotifyLiveOwner,
        _ => EpicRearmActionWire::Skip,
    };
    let rearming = action == EpicRearmActionWire::Rearm;
    let rearm_slots = if rearming {
        sorted_names(
            classes
                .iter()
                .filter(|class| class.reason == SlotReason::PreviousBoot)
                .map(|class| class.slot.name.as_str()),
        )
    } else {
        Vec::new()
    };
    let mut slot_skips = BTreeMap::new();
    for class in &classes {
        if rearming && class.reason == SlotReason::PreviousBoot {
            continue;
        }
        *slot_skips
            .entry(class.reason.as_str().to_string())
            .or_insert(0) += 1;
    }

    let verdict = EpicRearmVerdictWire {
        project_id: epic.project_id.clone(),
        epic_id: epic.epic_id.clone(),
        action,
        reason,
        rearm_slots,
        crashed_slots,
        live_slots,
        land_agent: land_agent(&epic.slots),
        slot_skips,
    };
    let slot_reasons = classes.iter().map(|class| class.reason).collect();
    Ok((verdict, slot_reasons))
}

fn empty_counts() -> BTreeMap<String, u64> {
    EpicRearmEpicReasonWire::ALL
        .iter()
        .map(|reason| reason.count_key())
        .chain(
            EpicRearmSlotReasonWire::ALL
                .iter()
                .map(|reason| reason.count_key()),
        )
        .map(|key| (key, 0))
        .collect()
}

/// Classify every epic in one request.
///
/// Facts for the same (project, epic) sent more than once are ambiguous, so
/// that epic gets one `epic_unknown` verdict. The result does not depend on
/// the order of epics or slots in the request.
pub fn evaluate_epic_rearm(
    input: &EpicRearmInputWire,
) -> Result<EpicRearmReportWire, EpicRearmError> {
    if input.schema_version != EPIC_REARM_WIRE_SCHEMA_VERSION {
        return Err(EpicRearmError::UnsupportedSchema {
            found: input.schema_version,
            expected: EPIC_REARM_WIRE_SCHEMA_VERSION,
        });
    }
    let current_boot_id = non_empty(Some(&input.current_boot_id));

    let mut groups: BTreeMap<(&str, &str), Vec<&EpicRearmEpicFactsWire>> =
        BTreeMap::new();
    for epic in &input.epics {
        groups
            .entry((epic.project_id.as_str(), epic.epic_id.as_str()))
            .or_default()
            .push(epic);
    }

    let mut counts = empty_counts();
    let mut verdicts = Vec::with_capacity(groups.len());
    for ((project_id, epic_id), facts) in groups {
        let (verdict, slot_reasons) = match facts.as_slice() {
            [epic] => evaluate_epic(input, current_boot_id, epic)?,
            _ => {
                let reason = if current_boot_id.is_none() {
                    EpicRearmEpicReasonWire::NoBootId
                } else {
                    EpicRearmEpicReasonWire::EpicUnknown
                };
                (skip_verdict(project_id, epic_id, reason, None), Vec::new())
            }
        };
        *counts.entry(verdict.reason.count_key()).or_insert(0) += 1;
        for reason in slot_reasons {
            *counts.entry(reason.count_key()).or_insert(0) += 1;
        }
        verdicts.push(verdict);
    }
    Ok(EpicRearmReportWire {
        schema_version: EPIC_REARM_WIRE_SCHEMA_VERSION,
        verdicts,
        counts,
    })
}

#[cfg(test)]
mod tests;
