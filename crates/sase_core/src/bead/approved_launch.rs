//! Host-local approved-launch grants, reservations, and admission policy.
//!
//! This journal is the only launch authority. Its caller supplies a database
//! path under the host's SASE state directory; callers must not put it in a
//! Git store. This core module deliberately does not inspect agent identity.
//! The sase adapter and human CLI enforce who may call grant, revoke, pause,
//! and source-report operations.

use std::fs;
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Datelike, TimeZone, Utc};
use chrono_tz::America::New_York;
use rusqlite::{
    params, Connection, OptionalExtension, Transaction, TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::read::active_blocker_ids;
use super::wire::{IssueWire, StatusWire};

/// Schema version stored in SQLite `PRAGMA user_version`.
///
/// Version 2 added `reservations.submit_phase`. An older binary refuses a
/// newer journal, so it launches nothing.
pub const APPROVED_LAUNCH_WIRE_SCHEMA_VERSION: u32 = 2;

/// How long after `reserved_at` an interrupted launch may still be resumed.
/// Both ends of `0..=RESUMABLE_SUBMIT_WINDOW_SECONDS` are resumable.
pub const RESUMABLE_SUBMIT_WINDOW_SECONDS: i64 = 900;

const JOURNAL_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaunchGrantStateWire {
    Granted,
    Admitted,
    Retired,
    Revoked,
}

impl LaunchGrantStateWire {
    fn parse(value: &str) -> Result<Self, ApprovedLaunchError> {
        match value {
            "granted" => Ok(Self::Granted),
            "admitted" => Ok(Self::Admitted),
            "retired" => Ok(Self::Retired),
            "revoked" => Ok(Self::Revoked),
            _ => Err(ApprovedLaunchError::Corrupt(format!(
                "unknown grant state {value:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceIntakeWire {
    On,
    Off,
    Tripped,
}

impl SourceIntakeWire {
    fn as_str(&self) -> &'static str {
        match self {
            Self::On => "on",
            Self::Off => "off",
            Self::Tripped => "tripped",
        }
    }

    fn parse(value: &str) -> Result<Self, ApprovedLaunchError> {
        match value {
            "on" => Ok(Self::On),
            "off" => Ok(Self::Off),
            "tripped" => Ok(Self::Tripped),
            _ => Err(ApprovedLaunchError::Corrupt(format!(
                "unknown source intake {value:?}"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReservationStateWire {
    Reserved,
    Submitted,
    Launched,
    Released,
}

impl ReservationStateWire {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Submitted => "submitted",
            Self::Launched => "launched",
            Self::Released => "released",
        }
    }

    fn parse(value: &str) -> Result<Self, ApprovedLaunchError> {
        match value {
            "reserved" => Ok(Self::Reserved),
            "submitted" => Ok(Self::Submitted),
            "launched" => Ok(Self::Launched),
            "released" => Ok(Self::Released),
            _ => Err(ApprovedLaunchError::Corrupt(format!(
                "unknown reservation state {value:?}"
            ))),
        }
    }
}

/// How far a reservation got toward its proc submit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubmitPhaseWire {
    /// No submit was attempted for this reservation.
    Preparing,
    /// A submit of the recorded proc ID may have happened.
    Submitting,
}

impl SubmitPhaseWire {
    fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "preparing",
            Self::Submitting => "submitting",
        }
    }

    fn parse(value: &str) -> Result<Self, ApprovedLaunchError> {
        match value {
            "preparing" => Ok(Self::Preparing),
            "submitting" => Ok(Self::Submitting),
            _ => Err(ApprovedLaunchError::Corrupt(format!(
                "unknown submit phase {value:?}"
            ))),
        }
    }
}

/// Provenance for one approved bead launch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchGrantWire {
    pub project: String,
    pub bead_id: String,
    pub request_id: String,
    pub generation: u32,
    pub via: String,
    pub by: String,
    /// Unix seconds.
    pub granted_at: i64,
    pub state: LaunchGrantStateWire,
}

/// Latest source intake/backlog report for one bridge source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceReportWire {
    pub via: String,
    pub intake: SourceIntakeWire,
    pub unreviewed: u32,
    /// Unix seconds.
    pub observed_at: i64,
}

/// Admission limits. Counts are global to the host journal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionConfigWire {
    pub daily_cap: u32,
    pub tick_cap: u32,
    pub unreviewed_hold: u32,
    pub report_max_age_seconds: u64,
}

/// One durable request reservation. A `reserved` record whose submit may have
/// happened is intentionally sticky and cannot be submitted again. Only one
/// that is still `preparing` can be resumed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationWire {
    pub project: String,
    pub request_id: String,
    pub bead_id: String,
    pub state: ReservationStateWire,
    /// Submit progress, meaningful while `state` is `reserved` and kept as
    /// history afterwards. `None` means the row predates schema version 2, so
    /// whether a submit happened is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submit_phase: Option<SubmitPhaseWire>,
    /// The planned proc while `submitting`, the acknowledged one afterwards.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proc_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acked_at: Option<i64>,
    /// Unix seconds.
    pub reserved_at: i64,
    /// New York calendar day charged when the reservation was created.
    pub admitted_day: String,
}

/// Read-only bead facts grouped by project so core computes active blockers
/// using the canonical bead dependency implementation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionProjectBeadsWire {
    pub project: String,
    pub issues: Vec<IssueWire>,
}

/// Evidence that a previous request already produced a launch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchProofWire {
    pub project: String,
    pub bead_id: String,
    #[serde(default)]
    pub live_agent_named_bead: bool,
    #[serde(default)]
    pub done_marker_exists: bool,
}

/// A submitted launch that verifiably ended before any agent could start.
///
/// The caller verifies the refusal against its exact proc. An exit code alone
/// is not a refusal, so a caller that is not sure sends nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchRefusalWire {
    pub project: String,
    pub request_id: String,
    pub bead_id: String,
    pub proc_id: String,
}

/// All facts needed by the pure admission evaluator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionEvaluationInputWire {
    /// In grant order. The journal status operation returns this order.
    pub grants: Vec<LaunchGrantWire>,
    pub project_beads: Vec<AdmissionProjectBeadsWire>,
    #[serde(default)]
    pub launch_proofs: Vec<LaunchProofWire>,
    #[serde(default)]
    pub launch_refusals: Vec<LaunchRefusalWire>,
    #[serde(default)]
    pub source_reports: Vec<SourceReportWire>,
    #[serde(default)]
    pub reservations: Vec<ReservationWire>,
    pub paused: bool,
    pub daily_admitted: u32,
    pub tick_admitted: u32,
    pub config: AdmissionConfigWire,
}

/// A decision for one grant. Reason text is intentionally short and suitable
/// for a hold row or a human-facing CLI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionVerdictWire {
    Admit,
    Hold,
    Defer,
    Retire,
}

/// Stable, typed reason code returned by the admission evaluator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AdmissionReasonCodeWire {
    Approved,
    /// Admits an existing reservation whose submit was never attempted.
    SubmitResumable,
    Paused,
    Revoked,
    Retired,
    LaunchProven,
    LaunchUnproven,
    /// Settles a submitted attempt that started no agent.
    LaunchRefused,
    BeadUnknown,
    BeadNotOpen,
    Blocked,
    SourceUnknown,
    SourcePaused,
    SourceTripped,
    ReviewBacklog,
    DailyCap,
    TickCap,
    ReservationReleased,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmissionDecisionWire {
    pub project: String,
    pub bead_id: String,
    pub request_id: String,
    pub verdict: AdmissionVerdictWire,
    pub reason_code: AdmissionReasonCodeWire,
    pub reason_text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DailyAdmissionCountWire {
    pub day: String,
    pub count: u32,
}

/// Current journal snapshot for status and dry-run callers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovedLaunchStatusWire {
    pub schema_version: u32,
    pub paused: bool,
    pub grants: Vec<LaunchGrantWire>,
    pub source_reports: Vec<SourceReportWire>,
    pub reservations: Vec<ReservationWire>,
    pub daily_counts: Vec<DailyAdmissionCountWire>,
}

#[derive(Debug, Error)]
pub enum ApprovedLaunchError {
    #[error("approved launch io: {0}")]
    Io(#[from] std::io::Error),
    #[error("approved launch sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("approved launch schema version {0} is unsupported")]
    UnsupportedSchema(u32),
    #[error("approved launch journal is corrupt: {0}")]
    Corrupt(String),
    #[error("approved launch validation: {0}")]
    Validation(String),
    #[error("approved launch grant collision for ({project}, {request_id})")]
    GrantCollision { project: String, request_id: String },
    #[error(
        "approved launch reservation collision for ({project}, {request_id})"
    )]
    ReservationCollision { project: String, request_id: String },
    #[error("approved launch grant not found for ({project}, {request_id})")]
    GrantNotFound { project: String, request_id: String },
    #[error(
        "approved launch reservation not found for ({project}, {request_id})"
    )]
    ReservationNotFound { project: String, request_id: String },
    #[error("approved launch transition refused: {0}")]
    Transition(String),
    #[error("approved launch admission is paused")]
    Paused,
}

/// Version number for the approved-launch wire and journal schema.
pub fn approved_launch_wire_schema_version() -> u32 {
    APPROVED_LAUNCH_WIRE_SCHEMA_VERSION
}

/// Purely evaluate grants using the ordered admission predicates.
pub fn evaluate_admission(
    input: &AdmissionEvaluationInputWire,
    now_unix: i64,
) -> Vec<AdmissionDecisionWire> {
    let mut decisions = Vec::with_capacity(input.grants.len());
    for grant in &input.grants {
        let decision = |verdict,
                        reason_code: AdmissionReasonCodeWire,
                        reason_text: String| {
            AdmissionDecisionWire {
                project: grant.project.clone(),
                bead_id: grant.bead_id.clone(),
                request_id: grant.request_id.clone(),
                verdict,
                reason_code,
                reason_text,
            }
        };

        if grant.state == LaunchGrantStateWire::Revoked {
            decisions.push(decision(
                AdmissionVerdictWire::Retire,
                AdmissionReasonCodeWire::Revoked,
                "grant revoked".to_owned(),
            ));
            continue;
        }
        if grant.state == LaunchGrantStateWire::Retired {
            decisions.push(decision(
                AdmissionVerdictWire::Retire,
                AdmissionReasonCodeWire::Retired,
                "grant retired".to_owned(),
            ));
            continue;
        }

        let project_beads = input
            .project_beads
            .iter()
            .find(|project| project.project == grant.project);
        let issue = project_beads.and_then(|project| {
            project
                .issues
                .iter()
                .find(|issue| issue.id == grant.bead_id)
        });
        let proof = input.launch_proofs.iter().any(|proof| {
            proof.project == grant.project
                && proof.bead_id == grant.bead_id
                && (proof.live_agent_named_bead || proof.done_marker_exists)
        });
        let reservation = input.reservations.iter().find(|reservation| {
            reservation.project == grant.project
                && reservation.request_id == grant.request_id
        });
        let resumable = !proof
            && reservation.is_some_and(|reservation| {
                reservation.bead_id == grant.bead_id
                    && submit_is_resumable(reservation, now_unix)
            });
        // Predicate 1: unknown or paused authority always holds.
        if input.paused {
            decisions.push(decision(
                AdmissionVerdictWire::Hold,
                AdmissionReasonCodeWire::Paused,
                "admission paused".to_owned(),
            ));
            continue;
        }

        // Predicate 2: absent and non-open beads cannot be launched.
        // Settlement of an existing reservation is different: an in-progress
        // bead with a matching outstanding reservation is already proven,
        // including when the live scan lags. Closure alone is not proof.
        let Some(issue) = issue else {
            decisions.push(decision(
                AdmissionVerdictWire::Hold,
                AdmissionReasonCodeWire::BeadUnknown,
                "bead unavailable".to_owned(),
            ));
            continue;
        };
        if issue.status != StatusWire::Open {
            let matching = reservation
                .filter(|reservation| reservation.bead_id == grant.bead_id);
            if let Some(reservation) = matching {
                if reservation.state == ReservationStateWire::Released {
                    decisions.push(decision(
                        AdmissionVerdictWire::Retire,
                        AdmissionReasonCodeWire::ReservationReleased,
                        "reservation released".to_owned(),
                    ));
                    continue;
                }
                let outstanding = matches!(
                    reservation.state,
                    ReservationStateWire::Reserved
                        | ReservationStateWire::Submitted
                );
                let live_worker = input.launch_proofs.iter().any(|proof| {
                    proof.project == grant.project
                        && proof.bead_id == grant.bead_id
                        && proof.live_agent_named_bead
                });
                if reservation.state == ReservationStateWire::Launched
                    || (outstanding
                        && (issue.status == StatusWire::InProgress
                            || live_worker))
                {
                    decisions.push(decision(
                        AdmissionVerdictWire::Retire,
                        AdmissionReasonCodeWire::LaunchProven,
                        "launch already proven".to_owned(),
                    ));
                    continue;
                }
            }
            decisions.push(decision(
                AdmissionVerdictWire::Retire,
                AdmissionReasonCodeWire::BeadNotOpen,
                "bead no longer open".to_owned(),
            ));
            continue;
        }

        // A verified refusal settles the failed attempt. It comes before the
        // predicates that decide whether new work may start, because a new
        // blocker, a source hold or a cap says nothing about the old attempt.
        // Launch proof always wins, so it falls through to those predicates.
        if !proof
            && reservation.is_some_and(|reservation| {
                launch_was_refused(grant, reservation, &input.launch_refusals)
            })
        {
            decisions.push(decision(
                AdmissionVerdictWire::Retire,
                AdmissionReasonCodeWire::LaunchRefused,
                "launch refused".to_owned(),
            ));
            continue;
        }

        // Predicate 3: blockers are computed by the shared bead domain.
        let blockers = project_beads
            .map(|project| active_blocker_ids(&project.issues, &grant.bead_id))
            .unwrap_or_default();
        if let Some(blocker) = blockers.first() {
            decisions.push(decision(
                AdmissionVerdictWire::Hold,
                AdmissionReasonCodeWire::Blocked,
                format!("waiting on {blocker}"),
            ));
            continue;
        }

        // Predicate 4: a missing, future-dated, or stale report fails closed.
        let report = input
            .source_reports
            .iter()
            .find(|report| report.via == grant.via);
        let Some(report) = report.filter(|report| {
            let age = now_unix.saturating_sub(report.observed_at);
            age >= 0
                && age
                    <= input.config.report_max_age_seconds.min(i64::MAX as u64)
                        as i64
        }) else {
            decisions.push(decision(
                AdmissionVerdictWire::Hold,
                AdmissionReasonCodeWire::SourceUnknown,
                "source unknown".to_owned(),
            ));
            continue;
        };

        // Predicate 5: source intake must be explicitly on.
        match report.intake {
            SourceIntakeWire::Off => {
                decisions.push(decision(
                    AdmissionVerdictWire::Hold,
                    AdmissionReasonCodeWire::SourcePaused,
                    "source paused".to_owned(),
                ));
                continue;
            }
            SourceIntakeWire::Tripped => {
                decisions.push(decision(
                    AdmissionVerdictWire::Hold,
                    AdmissionReasonCodeWire::SourceTripped,
                    "source tripped".to_owned(),
                ));
                continue;
            }
            SourceIntakeWire::On => {}
        }

        // Predicate 6: backlog at the threshold holds the source.
        if report.unreviewed >= input.config.unreviewed_hold {
            decisions.push(decision(
                AdmissionVerdictWire::Hold,
                AdmissionReasonCodeWire::ReviewBacklog,
                "review backlog".to_owned(),
            ));
            continue;
        }

        // Predicate 7: New York local-day cap. A resumable reservation
        // already paid for its slot when it was created.
        if !resumable && input.daily_admitted >= input.config.daily_cap {
            decisions.push(decision(
                AdmissionVerdictWire::Hold,
                AdmissionReasonCodeWire::DailyCap,
                "daily cap reached".to_owned(),
            ));
            continue;
        }

        // Predicate 8: this pass's cap defers, without creating a hold.
        if input.tick_admitted >= input.config.tick_cap {
            decisions.push(decision(
                AdmissionVerdictWire::Defer,
                AdmissionReasonCodeWire::TickCap,
                "tick cap reached".to_owned(),
            ));
            continue;
        }

        // Predicate 9: a reservation that provably never reached its submit
        // is admitted again for a bounded time. Any other reservation is
        // sticky until proof or a human release, so an uncertain launch is
        // never automatically submitted a second time.
        if resumable {
            decisions.push(decision(
                AdmissionVerdictWire::Admit,
                AdmissionReasonCodeWire::SubmitResumable,
                "resuming interrupted launch".to_owned(),
            ));
            continue;
        }
        if let Some(reservation) = reservation {
            if proof || reservation.state == ReservationStateWire::Launched {
                decisions.push(decision(
                    AdmissionVerdictWire::Retire,
                    AdmissionReasonCodeWire::LaunchProven,
                    "launch already proven".to_owned(),
                ));
                continue;
            }
            if reservation.state == ReservationStateWire::Released {
                decisions.push(decision(
                    AdmissionVerdictWire::Retire,
                    AdmissionReasonCodeWire::ReservationReleased,
                    "reservation released".to_owned(),
                ));
            } else {
                decisions.push(decision(
                    AdmissionVerdictWire::Hold,
                    AdmissionReasonCodeWire::LaunchUnproven,
                    "launch unproven".to_owned(),
                ));
            }
            continue;
        }
        if grant.state == LaunchGrantStateWire::Admitted {
            decisions.push(decision(
                AdmissionVerdictWire::Hold,
                AdmissionReasonCodeWire::LaunchUnproven,
                "launch unproven".to_owned(),
            ));
            continue;
        }
        if proof {
            decisions.push(decision(
                AdmissionVerdictWire::Retire,
                AdmissionReasonCodeWire::LaunchProven,
                "launch already proven".to_owned(),
            ));
            continue;
        }

        decisions.push(decision(
            AdmissionVerdictWire::Admit,
            AdmissionReasonCodeWire::Approved,
            "approved launch".to_owned(),
        ));
    }
    decisions
}

/// Whether no submit was attempted for this reservation and it is recent
/// enough to resume. A future-dated reservation is not trusted.
fn submit_is_resumable(reservation: &ReservationWire, now_unix: i64) -> bool {
    let age = now_unix.saturating_sub(reservation.reserved_at);
    reservation.state == ReservationStateWire::Reserved
        && reservation.submit_phase == Some(SubmitPhaseWire::Preparing)
        && (0..=RESUMABLE_SUBMIT_WINDOW_SECONDS).contains(&age)
}

/// Whether a verified refusal names exactly this reservation's submit.
///
/// A reused proc can be `submitted` while its phase still says `preparing`. A
/// `reserved` row qualifies only once its submit may have happened, which is
/// the lost-acknowledgement case. A `released` row is a settlement that broke
/// off before its grant retired.
fn launch_was_refused(
    grant: &LaunchGrantWire,
    reservation: &ReservationWire,
    refusals: &[LaunchRefusalWire],
) -> bool {
    let eligible = match reservation.state {
        ReservationStateWire::Submitted | ReservationStateWire::Released => {
            true
        }
        ReservationStateWire::Reserved => {
            reservation.submit_phase == Some(SubmitPhaseWire::Submitting)
        }
        ReservationStateWire::Launched => false,
    };
    let Some(proc_id) = reservation.proc_id.as_deref() else {
        return false;
    };
    eligible
        && !proc_id.trim().is_empty()
        && reservation.bead_id == grant.bead_id
        && refusals.iter().any(|refusal| {
            refusal.project == grant.project
                && refusal.request_id == grant.request_id
                && refusal.bead_id == grant.bead_id
                && refusal.proc_id == proc_id
        })
}

/// Create a grant, returning the prior exact request on idempotent retry.
pub fn approved_launch_grant(
    db_path: &Path,
    grant: &LaunchGrantWire,
) -> Result<LaunchGrantWire, ApprovedLaunchError> {
    validate_identity(&grant.project, "project")?;
    validate_identity(&grant.bead_id, "bead_id")?;
    validate_identity(&grant.request_id, "request_id")?;
    validate_identity(&grant.via, "via")?;
    validate_identity(&grant.by, "by")?;
    if grant.state != LaunchGrantStateWire::Granted {
        return Err(ApprovedLaunchError::Validation(
            "new grants must have state granted".to_owned(),
        ));
    }
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let existing = query_grant(&tx, &grant.project, &grant.request_id)?;
    if let Some(existing) = existing {
        if existing.bead_id != grant.bead_id
            || existing.generation != grant.generation
        {
            return Err(ApprovedLaunchError::GrantCollision {
                project: grant.project.clone(),
                request_id: grant.request_id.clone(),
            });
        }
        tx.commit()?;
        return Ok(existing);
    }
    tx.execute(
        "INSERT INTO grants(project, bead_id, request_id, generation, via, by_identity, granted_at, state) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'granted')",
        params![grant.project, grant.bead_id, grant.request_id, grant.generation, grant.via, grant.by, grant.granted_at],
    )?;
    tx.commit()?;
    Ok(grant.clone())
}

/// Revoke a not-yet-launched grant.
pub fn approved_launch_revoke(
    db_path: &Path,
    project: &str,
    request_id: &str,
) -> Result<LaunchGrantWire, ApprovedLaunchError> {
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(mut grant) = query_grant(&tx, project, request_id)? else {
        return Err(ApprovedLaunchError::GrantNotFound {
            project: project.to_owned(),
            request_id: request_id.to_owned(),
        });
    };
    if let Some(reservation) = query_reservation(&tx, project, request_id)? {
        if reservation.state != ReservationStateWire::Released {
            return Err(ApprovedLaunchError::Transition(
                "resolve the reservation before revoking".to_owned(),
            ));
        }
    }
    if grant.state == LaunchGrantStateWire::Retired {
        return Err(ApprovedLaunchError::Transition(
            "a retired grant cannot be revoked".to_owned(),
        ));
    }
    grant.state = LaunchGrantStateWire::Revoked;
    tx.execute(
        "UPDATE grants SET state = 'revoked' WHERE project = ?1 AND request_id = ?2",
        params![project, request_id],
    )?;
    tx.commit()?;
    Ok(grant)
}

/// Retire a grant once its bead is no longer launchable or its launch is
/// proven. An unknown reservation must first be proven or explicitly released.
pub fn approved_launch_retire(
    db_path: &Path,
    project: &str,
    request_id: &str,
) -> Result<LaunchGrantWire, ApprovedLaunchError> {
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(mut grant) = query_grant(&tx, project, request_id)? else {
        return Err(ApprovedLaunchError::GrantNotFound {
            project: project.to_owned(),
            request_id: request_id.to_owned(),
        });
    };
    if let Some(reservation) = query_reservation(&tx, project, request_id)? {
        if !matches!(
            reservation.state,
            ReservationStateWire::Launched | ReservationStateWire::Released
        ) {
            return Err(ApprovedLaunchError::Transition(
                "resolve the reservation before retiring".to_owned(),
            ));
        }
    }
    if grant.state == LaunchGrantStateWire::Revoked {
        return Err(ApprovedLaunchError::Transition(
            "a revoked grant cannot be retired".to_owned(),
        ));
    }
    grant.state = LaunchGrantStateWire::Retired;
    tx.execute(
        "UPDATE grants SET state = 'retired' WHERE project = ?1 AND request_id = ?2",
        params![project, request_id],
    )?;
    tx.commit()?;
    Ok(grant)
}

/// Persist the latest report for a source. Older retries cannot overwrite a
/// newer observation.
pub fn approved_launch_report_source(
    db_path: &Path,
    report: &SourceReportWire,
) -> Result<SourceReportWire, ApprovedLaunchError> {
    validate_identity(&report.via, "via")?;
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let existing = query_source_report(&tx, &report.via)?;
    if existing
        .as_ref()
        .is_some_and(|old| old.observed_at > report.observed_at)
    {
        let existing = existing.expect("checked above");
        tx.commit()?;
        return Ok(existing);
    }
    tx.execute(
        "INSERT INTO source_reports(via, intake, unreviewed, observed_at) VALUES (?1, ?2, ?3, ?4) ON CONFLICT(via) DO UPDATE SET intake = excluded.intake, unreviewed = excluded.unreviewed, observed_at = excluded.observed_at",
        params![report.via, report.intake.as_str(), report.unreviewed, report.observed_at],
    )?;
    tx.commit()?;
    Ok(report.clone())
}

/// Pause admission durably.
pub fn approved_launch_pause(
    db_path: &Path,
    at_unix: i64,
) -> Result<(), ApprovedLaunchError> {
    set_paused(db_path, true, at_unix)
}

/// Resume admission durably.
pub fn approved_launch_resume(
    db_path: &Path,
    at_unix: i64,
) -> Result<(), ApprovedLaunchError> {
    set_paused(db_path, false, at_unix)
}

/// Reserve a grant before preparing its submit. The admitted counter
/// increments exactly once in the same transaction as the reservation, so a
/// replay returns the existing row unchanged.
pub fn approved_launch_reserve(
    db_path: &Path,
    project: &str,
    request_id: &str,
    bead_id: &str,
    reserved_at: i64,
) -> Result<ReservationWire, ApprovedLaunchError> {
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(grant) = query_grant(&tx, project, request_id)? else {
        return Err(ApprovedLaunchError::GrantNotFound {
            project: project.to_owned(),
            request_id: request_id.to_owned(),
        });
    };
    if grant.bead_id != bead_id {
        return Err(ApprovedLaunchError::ReservationCollision {
            project: project.to_owned(),
            request_id: request_id.to_owned(),
        });
    }
    if !grant_is_active(&grant) {
        return Err(ApprovedLaunchError::Transition(
            "only an active grant can be reserved".to_owned(),
        ));
    }
    if let Some(existing) = query_reservation(&tx, project, request_id)? {
        if existing.bead_id != bead_id {
            return Err(ApprovedLaunchError::ReservationCollision {
                project: project.to_owned(),
                request_id: request_id.to_owned(),
            });
        }
        tx.commit()?;
        return Ok(existing);
    }
    if query_paused(&tx)? {
        return Err(ApprovedLaunchError::Paused);
    }
    let day = new_york_day(reserved_at)?;
    tx.execute(
        "INSERT INTO reservations(project, request_id, bead_id, state, submit_phase, proc_id, acked_at, reserved_at, admitted_day) VALUES (?1, ?2, ?3, 'reserved', ?4, NULL, NULL, ?5, ?6)",
        params![
            project,
            request_id,
            bead_id,
            SubmitPhaseWire::Preparing.as_str(),
            reserved_at,
            day
        ],
    )?;
    tx.execute(
        "INSERT INTO daily_counts(day, count) VALUES (?1, 1) ON CONFLICT(day) DO UPDATE SET count = count + 1",
        params![day],
    )?;
    tx.execute(
        "UPDATE grants SET state = 'admitted' WHERE project = ?1 AND request_id = ?2",
        params![project, request_id],
    )?;
    tx.commit()?;
    Ok(ReservationWire {
        project: project.to_owned(),
        request_id: request_id.to_owned(),
        bead_id: bead_id.to_owned(),
        state: ReservationStateWire::Reserved,
        submit_phase: Some(SubmitPhaseWire::Preparing),
        proc_id: None,
        acked_at: None,
        reserved_at,
        admitted_day: day,
    })
}

/// Record durably that the submit of `proc_id` is about to be attempted.
///
/// Success authorizes that one submit, so the caller must submit nothing when
/// this fails. From here on the reservation can no longer be resumed. An
/// exact replay changes nothing, but it is still refused while paused.
pub fn approved_launch_mark_submitting(
    db_path: &Path,
    project: &str,
    request_id: &str,
    proc_id: &str,
) -> Result<ReservationWire, ApprovedLaunchError> {
    validate_identity(proc_id, "proc_id")?;
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut reservation = required_reservation(&tx, project, request_id)?;
    if query_paused(&tx)? {
        return Err(ApprovedLaunchError::Paused);
    }
    if query_grant(&tx, project, request_id)?
        .is_none_or(|grant| !grant_is_active(&grant))
    {
        return Err(ApprovedLaunchError::Transition(
            "only an active grant can be submitted".to_owned(),
        ));
    }
    if reservation.state != ReservationStateWire::Reserved {
        return Err(ApprovedLaunchError::Transition(format!(
            "a {} reservation cannot start a submit",
            reservation.state.as_str()
        )));
    }
    match reservation.submit_phase {
        Some(SubmitPhaseWire::Preparing) if reservation.proc_id.is_none() => {
            reservation.submit_phase = Some(SubmitPhaseWire::Submitting);
            reservation.proc_id = Some(proc_id.to_owned());
            persist_reservation_state(&tx, &reservation)?;
        }
        Some(SubmitPhaseWire::Submitting)
            if reservation.proc_id.as_deref() == Some(proc_id) => {}
        Some(_) => {
            return Err(ApprovedLaunchError::Transition(
                "another submit is already recorded for the reservation"
                    .to_owned(),
            ));
        }
        None => {
            return Err(ApprovedLaunchError::Transition(
                "the reservation has no recorded submit phase".to_owned(),
            ));
        }
    }
    tx.commit()?;
    Ok(reservation)
}

/// Record a known successful submit acknowledgement. A lost/unknown
/// acknowledgement must leave the reservation in `reserved`.
///
/// A `preparing` reservation is acknowledged directly when an already active
/// launch was reused. A `submitting` one accepts only its planned proc ID.
pub fn approved_launch_mark_submitted(
    db_path: &Path,
    project: &str,
    request_id: &str,
    proc_id: &str,
    acked_at: i64,
) -> Result<ReservationWire, ApprovedLaunchError> {
    validate_identity(proc_id, "proc_id")?;
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut reservation = required_reservation(&tx, project, request_id)?;
    match reservation.state {
        ReservationStateWire::Reserved
            if reservation
                .proc_id
                .as_deref()
                .is_none_or(|planned| planned == proc_id) =>
        {
            reservation.state = ReservationStateWire::Submitted;
            reservation.proc_id = Some(proc_id.to_owned());
            reservation.acked_at = Some(acked_at);
            persist_reservation_state(&tx, &reservation)?;
        }
        ReservationStateWire::Submitted
            if reservation.proc_id.as_deref() == Some(proc_id)
                && reservation.acked_at == Some(acked_at) => {}
        ReservationStateWire::Launched
            if reservation.proc_id.as_deref() == Some(proc_id) => {}
        _ => {
            return Err(ApprovedLaunchError::Transition(
                "submission acknowledgement conflicts with reservation"
                    .to_owned(),
            ));
        }
    }
    tx.commit()?;
    Ok(reservation)
}

/// Mark a reservation launched only after host evidence proves the launch.
pub fn approved_launch_mark_launched(
    db_path: &Path,
    project: &str,
    request_id: &str,
    proc_id: Option<&str>,
    acked_at: Option<i64>,
) -> Result<ReservationWire, ApprovedLaunchError> {
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut reservation = required_reservation(&tx, project, request_id)?;
    if reservation.state == ReservationStateWire::Released {
        return Err(ApprovedLaunchError::Transition(
            "a released reservation cannot be launched".to_owned(),
        ));
    }
    if let Some(proc_id) = proc_id {
        validate_identity(proc_id, "proc_id")?;
        if reservation
            .proc_id
            .as_deref()
            .is_some_and(|existing| existing != proc_id)
        {
            return Err(ApprovedLaunchError::Transition(
                "launch proof proc_id conflicts with reservation".to_owned(),
            ));
        }
        reservation.proc_id = Some(proc_id.to_owned());
    }
    if reservation.acked_at.is_none() {
        reservation.acked_at = acked_at;
    }
    reservation.state = ReservationStateWire::Launched;
    persist_reservation_state(&tx, &reservation)?;
    tx.commit()?;
    Ok(reservation)
}

/// Explicitly release an unproven reservation. Released requests remain
/// durable and cannot be automatically reserved again.
pub fn approved_launch_release(
    db_path: &Path,
    project: &str,
    request_id: &str,
) -> Result<ReservationWire, ApprovedLaunchError> {
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut reservation = required_reservation(&tx, project, request_id)?;
    if reservation.state == ReservationStateWire::Launched {
        return Err(ApprovedLaunchError::Transition(
            "a proven launch cannot be released".to_owned(),
        ));
    }
    reservation.state = ReservationStateWire::Released;
    persist_reservation_state(&tx, &reservation)?;
    tx.commit()?;
    Ok(reservation)
}

/// Read the journal in stable order.
pub fn approved_launch_status(
    db_path: &Path,
) -> Result<ApprovedLaunchStatusWire, ApprovedLaunchError> {
    let conn = open_journal(db_path)?;
    let paused = query_paused(&conn)?;
    let grants = read_grants(&conn)?;
    let source_reports = read_source_reports(&conn)?;
    let reservations = read_reservations(&conn)?;
    let mut statement =
        conn.prepare("SELECT day, count FROM daily_counts ORDER BY day")?;
    let daily_counts = statement
        .query_map([], |row| {
            Ok(DailyAdmissionCountWire {
                day: row.get(0)?,
                count: row.get(1)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ApprovedLaunchStatusWire {
        schema_version: APPROVED_LAUNCH_WIRE_SCHEMA_VERSION,
        paused,
        grants,
        source_reports,
        reservations,
        daily_counts,
    })
}

/// Evaluate without mutating the journal.
pub fn approved_launch_dry_run(
    input: &AdmissionEvaluationInputWire,
    now_unix: i64,
) -> Vec<AdmissionDecisionWire> {
    evaluate_admission(input, now_unix)
}

fn set_paused(
    db_path: &Path,
    paused: bool,
    at_unix: i64,
) -> Result<(), ApprovedLaunchError> {
    let mut conn = open_journal(db_path)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute(
        "INSERT INTO pause_state(singleton, paused, updated_at) VALUES (1, ?1, ?2) ON CONFLICT(singleton) DO UPDATE SET paused = excluded.paused, updated_at = excluded.updated_at",
        params![paused, at_unix],
    )?;
    tx.commit()?;
    Ok(())
}

fn open_journal(path: &Path) -> Result<Connection, ApprovedLaunchError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut conn = Connection::open(path)?;
    conn.busy_timeout(JOURNAL_BUSY_TIMEOUT)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;
    let version: u32 =
        conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version > APPROVED_LAUNCH_WIRE_SCHEMA_VERSION {
        return Err(ApprovedLaunchError::UnsupportedSchema(version));
    }
    if version < APPROVED_LAUNCH_WIRE_SCHEMA_VERSION {
        // Another opener may migrate first, so recheck under the write lock.
        let tx =
            conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let locked_version: u32 =
            tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if locked_version > APPROVED_LAUNCH_WIRE_SCHEMA_VERSION {
            return Err(ApprovedLaunchError::UnsupportedSchema(locked_version));
        }
        if locked_version < 1 {
            tx.execute_batch(
                "CREATE TABLE grants (
                project TEXT NOT NULL,
                bead_id TEXT NOT NULL,
                request_id TEXT NOT NULL,
                generation INTEGER NOT NULL,
                via TEXT NOT NULL,
                by_identity TEXT NOT NULL,
                granted_at INTEGER NOT NULL,
                state TEXT NOT NULL CHECK (state IN ('granted','admitted','retired','revoked')),
                PRIMARY KEY(project, request_id)
             );
             CREATE INDEX grants_order ON grants(granted_at);
             CREATE TABLE source_reports (
                via TEXT PRIMARY KEY,
                intake TEXT NOT NULL CHECK (intake IN ('on','off','tripped')),
                unreviewed INTEGER NOT NULL,
                observed_at INTEGER NOT NULL
             );
             CREATE TABLE reservations (
                project TEXT NOT NULL,
                request_id TEXT NOT NULL,
                bead_id TEXT NOT NULL,
                state TEXT NOT NULL CHECK (state IN ('reserved','submitted','launched','released')),
                proc_id TEXT,
                acked_at INTEGER,
                reserved_at INTEGER NOT NULL,
                admitted_day TEXT NOT NULL,
                PRIMARY KEY(project, request_id),
                FOREIGN KEY(project, request_id) REFERENCES grants(project, request_id)
             );
             CREATE TABLE pause_state (
                singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                paused INTEGER NOT NULL CHECK (paused IN (0,1)),
                updated_at INTEGER NOT NULL
             );
             CREATE TABLE daily_counts (
                day TEXT PRIMARY KEY,
                count INTEGER NOT NULL CHECK (count >= 0)
             );",
            )?;
        }
        if locked_version < 2 {
            // Existing rows keep NULL: whether they submitted is unknown.
            tx.execute_batch(
                "ALTER TABLE reservations ADD COLUMN submit_phase TEXT CHECK (submit_phase IN ('preparing','submitting'));",
            )?;
        }
        tx.pragma_update(
            None,
            "user_version",
            APPROVED_LAUNCH_WIRE_SCHEMA_VERSION,
        )?;
        tx.commit()?;
    }
    Ok(conn)
}

fn validate_identity(
    value: &str,
    field: &str,
) -> Result<(), ApprovedLaunchError> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(ApprovedLaunchError::Validation(format!(
            "{field} must be non-empty and contain no control characters"
        )));
    }
    Ok(())
}

fn new_york_day(unix_seconds: i64) -> Result<String, ApprovedLaunchError> {
    let utc: DateTime<Utc> =
        Utc.timestamp_opt(unix_seconds, 0).single().ok_or_else(|| {
            ApprovedLaunchError::Validation(
                "timestamp is out of range".to_owned(),
            )
        })?;
    let local = utc.with_timezone(&New_York);
    Ok(format!(
        "{:04}-{:02}-{:02}",
        local.year(),
        local.month(),
        local.day()
    ))
}

fn grant_is_active(grant: &LaunchGrantWire) -> bool {
    matches!(
        grant.state,
        LaunchGrantStateWire::Granted | LaunchGrantStateWire::Admitted
    )
}

fn query_paused(conn: &Connection) -> Result<bool, ApprovedLaunchError> {
    let paused = conn
        .query_row(
            "SELECT paused FROM pause_state WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .optional()?;
    Ok(paused.unwrap_or(false))
}

fn query_grant(
    conn: &Connection,
    project: &str,
    request_id: &str,
) -> Result<Option<LaunchGrantWire>, ApprovedLaunchError> {
    conn.query_row(
        "SELECT project, bead_id, request_id, generation, via, by_identity, granted_at, state FROM grants WHERE project = ?1 AND request_id = ?2",
        params![project, request_id],
        grant_from_row,
    )
    .optional()
    .map_err(Into::into)
}

fn required_reservation(
    conn: &Connection,
    project: &str,
    request_id: &str,
) -> Result<ReservationWire, ApprovedLaunchError> {
    query_reservation(conn, project, request_id)?.ok_or_else(|| {
        ApprovedLaunchError::ReservationNotFound {
            project: project.to_owned(),
            request_id: request_id.to_owned(),
        }
    })
}

fn query_reservation(
    conn: &Connection,
    project: &str,
    request_id: &str,
) -> Result<Option<ReservationWire>, ApprovedLaunchError> {
    conn.query_row(
        "SELECT project, request_id, bead_id, state, proc_id, acked_at, reserved_at, admitted_day, submit_phase FROM reservations WHERE project = ?1 AND request_id = ?2",
        params![project, request_id],
        reservation_from_row,
    )
    .optional()
    .map_err(Into::into)
}

fn query_source_report(
    conn: &Connection,
    via: &str,
) -> Result<Option<SourceReportWire>, ApprovedLaunchError> {
    conn.query_row(
        "SELECT via, intake, unreviewed, observed_at FROM source_reports WHERE via = ?1",
        params![via],
        source_report_from_row,
    )
    .optional()
    .map_err(Into::into)
}

fn grant_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<LaunchGrantWire> {
    let state: String = row.get(7)?;
    Ok(LaunchGrantWire {
        project: row.get(0)?,
        bead_id: row.get(1)?,
        request_id: row.get(2)?,
        generation: row.get(3)?,
        via: row.get(4)?,
        by: row.get(5)?,
        granted_at: row.get(6)?,
        state: LaunchGrantStateWire::parse(&state)
            .map_err(to_sql_conversion_error)?,
    })
}

fn reservation_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<ReservationWire> {
    let state: String = row.get(3)?;
    let submit_phase: Option<String> = row.get(8)?;
    Ok(ReservationWire {
        project: row.get(0)?,
        request_id: row.get(1)?,
        bead_id: row.get(2)?,
        state: ReservationStateWire::parse(&state)
            .map_err(to_sql_conversion_error)?,
        submit_phase: submit_phase
            .as_deref()
            .map(SubmitPhaseWire::parse)
            .transpose()
            .map_err(to_sql_conversion_error)?,
        proc_id: row.get(4)?,
        acked_at: row.get(5)?,
        reserved_at: row.get(6)?,
        admitted_day: row.get(7)?,
    })
}

fn source_report_from_row(
    row: &rusqlite::Row<'_>,
) -> rusqlite::Result<SourceReportWire> {
    let intake: String = row.get(1)?;
    Ok(SourceReportWire {
        via: row.get(0)?,
        intake: SourceIntakeWire::parse(&intake)
            .map_err(to_sql_conversion_error)?,
        unreviewed: row.get(2)?,
        observed_at: row.get(3)?,
    })
}

fn to_sql_conversion_error(error: ApprovedLaunchError) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        0,
        rusqlite::types::Type::Text,
        Box::new(error),
    )
}

fn read_grants(
    conn: &Connection,
) -> Result<Vec<LaunchGrantWire>, ApprovedLaunchError> {
    let mut statement = conn.prepare(
        "SELECT project, bead_id, request_id, generation, via, by_identity, granted_at, state FROM grants ORDER BY granted_at, rowid",
    )?;
    let rows = statement.query_map([], grant_from_row)?;
    let result = rows.collect::<Result<Vec<_>, _>>()?;
    Ok(result)
}

fn read_source_reports(
    conn: &Connection,
) -> Result<Vec<SourceReportWire>, ApprovedLaunchError> {
    let mut statement = conn.prepare(
        "SELECT via, intake, unreviewed, observed_at FROM source_reports ORDER BY via",
    )?;
    let rows = statement.query_map([], source_report_from_row)?;
    let result = rows.collect::<Result<Vec<_>, _>>()?;
    Ok(result)
}

fn read_reservations(
    conn: &Connection,
) -> Result<Vec<ReservationWire>, ApprovedLaunchError> {
    let mut statement = conn.prepare(
        "SELECT project, request_id, bead_id, state, proc_id, acked_at, reserved_at, admitted_day, submit_phase FROM reservations ORDER BY reserved_at, rowid",
    )?;
    let rows = statement.query_map([], reservation_from_row)?;
    let result = rows.collect::<Result<Vec<_>, _>>()?;
    Ok(result)
}

fn persist_reservation_state(
    tx: &Transaction<'_>,
    reservation: &ReservationWire,
) -> Result<(), ApprovedLaunchError> {
    tx.execute(
        "UPDATE reservations SET state = ?3, submit_phase = ?4, proc_id = ?5, acked_at = ?6 WHERE project = ?1 AND request_id = ?2",
        params![
            reservation.project,
            reservation.request_id,
            reservation.state.as_str(),
            reservation.submit_phase.map(SubmitPhaseWire::as_str),
            reservation.proc_id,
            reservation.acked_at,
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
