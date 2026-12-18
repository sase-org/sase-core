//! Machine-local subscription-capacity store.
//!
//! The store keeps normalized provider observations only. It owns account
//! generation fencing, complete/partial inventory merges, and refresh
//! reservation primitives and refresh admission; provider subprocess
//! execution remains outside the core crate.

use super::history::{
    persist_history_fail_open, HistoryCollector, HistoryEventKind,
    DEFAULT_USAGE_HISTORY_DAYS,
};
use super::refresh::{
    empty_refresh_schedule, evaluate_adaptive_refresh_due,
    evaluate_refresh_due, jitter_adaptive_backoff_seconds,
    refresh_attempt_succeeded, refresh_backoff_seconds, refresh_failure_policy,
    refresh_jitter_factor, validate_refresh_cadence, HotWindowView,
    ProviderUsageRefreshAdmissionStatus, ProviderUsageRefreshAdmitOutcomeWire,
    ProviderUsageRefreshAdmitRequestWire, ProviderUsageRefreshAttemptWire,
    ProviderUsageRefreshDueOutcomeWire, ProviderUsageRefreshDueRequestWire,
    ProviderUsageRefreshMarkDueOutcomeWire,
    ProviderUsageRefreshMarkDueRequestWire, ProviderUsageRefreshScheduleWire,
    ADAPTIVE_EXPLICIT_COOLDOWN_SECONDS, HOT_HINT_COALESCE_SECONDS,
    HOT_HINT_MAX_SECONDS, USAGE_REFRESH_EXPLICIT_COOLDOWN_SECONDS,
};
use super::{
    collection_problem_is_attentive, collector_health_from_schedule,
    compatibility::{self, UsageIdentityOrigin, CLAUDE_FABLE_CANONICAL_KEY},
    project_window, sanitize_diagnostic, summarize_filtered_windows,
    usage_window_applies, validate_active_cadence, validate_cli_fingerprint,
    validate_hot_until, validate_hot_warn_percent, validate_ident,
    validate_now, validate_probe_floor, validate_usage_cadence,
    validate_usage_observation, validate_usage_thresholds, window_attention,
    ProviderUsageObservationWire, UsageAttentionKind, UsageAttentionWire,
    UsageCollectionHealth, UsageCollectionOutcome, UsageCompleteness,
    UsageKnownConstraintWire, UsagePublicProviderWire, UsagePublicSnapshotWire,
    UsagePublicWindowWire, UsageReasonCode, UsageSource,
    UsageWindowObservationWire, MAX_CONTEXT_LEN, MAX_DIAGNOSTIC_LEN,
    MAX_KEY_LEN, MAX_OBSERVATIONS, MAX_WINDOWS,
    PROVIDER_USAGE_PUBLIC_SCHEMA_VERSION,
};
use crate::store_lock::{
    acquire_store_lock, holder_path_for, timeout_from_env, LockMode,
    StoreLockError,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;

pub const PROVIDER_USAGE_STORE_SCHEMA_VERSION: u32 = 1;
pub const PROVIDER_USAGE_STATE_FILENAME: &str = "llm_provider_usage.json";
const PROVIDER_USAGE_LOCK_FILENAME: &str = "llm_provider_usage.lock";
const LOCK_TIMEOUT_ENV: &str = "SASE_PROVIDER_USAGE_LOCK_TIMEOUT_SECONDS";
const LOCK_TIMEOUT_DEFAULT: Duration = Duration::from_millis(250);
const MAX_STORE_BYTES: usize = 512 * 1024;
const MAX_RESERVATIONS: usize = 128;
const MAX_SCHEDULES: usize = 128;
const MAX_RESERVATION_TTL_SECONDS: f64 = 3_600.0;
const STALE_TEMP_MAX_AGE: Duration = Duration::from_secs(30 * 60);
const RESERVATION_KEY_SEPARATOR: char = '\u{1f}';

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageStoreDiagnosticWire {
    pub provider: Option<String>,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageStoreReadWire {
    pub version: u32,
    pub snapshot: UsagePublicSnapshotWire,
    pub diagnostics: Vec<ProviderUsageStoreDiagnosticWire>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderUsageStoreWriteStatus {
    Recorded,
    Unchanged,
    StaleWriter,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageStoreWriteOutcomeWire {
    pub version: u32,
    pub status: ProviderUsageStoreWriteStatus,
    pub accepted: bool,
    pub provider: String,
    pub account_generation: u64,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageAccountContextWire {
    pub version: u32,
    pub provider: String,
    pub context_id: String,
    pub account_generation: u64,
    pub changed: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageRefreshReservationRequestWire {
    pub provider: String,
    pub context_id: String,
    pub account_generation: u64,
    pub operation_id: String,
    pub ttl_seconds: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageRefreshReservationWire {
    pub version: u32,
    pub provider: String,
    pub context_id: String,
    pub account_generation: u64,
    pub operation_id: String,
    pub lease_id: String,
    pub reserved_at: f64,
    pub expires_at: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderUsageRefreshReservationStatus {
    Reserved,
    Joined,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderUsageRefreshReservationOutcomeWire {
    pub version: u32,
    pub status: ProviderUsageRefreshReservationStatus,
    pub reservation: ProviderUsageRefreshReservationWire,
}

/// Request to record a hot-usage hint for a provider context.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkProviderUsageHotRequestWire {
    pub provider: String,
    pub context_id: String,
    pub account_generation: u64,
    pub until: f64,
}

/// Outcome of recording a hot-usage hint.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkProviderUsageHotOutcomeWire {
    pub version: u32,
    pub marked: bool,
    pub hot_until: f64,
}

/// Read-only listing of live refresh reservations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListProviderUsageRefreshReservationsWire {
    pub version: u32,
    pub reservations: Vec<ProviderUsageRefreshReservationWire>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderUsageStoredWindowWire {
    window: UsageWindowObservationWire,
    ordering_token: f64,
    received_at: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderUsageStoredProviderWire {
    version: u32,
    provider: String,
    context_id: String,
    account_generation: u64,
    last_attempt: ProviderUsageObservationWire,
    last_attempt_ordering_token: f64,
    last_attempt_received_at: f64,
    last_full_observation_at: Option<f64>,
    last_full_ordering_token: Option<f64>,
    windows: BTreeMap<String, ProviderUsageStoredWindowWire>,
    tombstones: BTreeMap<String, f64>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProviderUsageStoreStateWire {
    version: u32,
    providers: BTreeMap<String, Value>,
    reservations: BTreeMap<String, Value>,
    #[serde(default)]
    schedules: BTreeMap<String, Value>,
}

#[derive(Debug, Clone)]
struct DecodedUsageState {
    providers: BTreeMap<String, ProviderUsageStoredProviderWire>,
    reservations: BTreeMap<String, ProviderUsageRefreshReservationWire>,
    schedules: BTreeMap<String, ProviderUsageRefreshScheduleWire>,
    diagnostics: Vec<ProviderUsageStoreDiagnosticWire>,
}

#[derive(Debug, Error)]
pub enum ProviderUsageStoreError {
    #[error("{0}")]
    Validation(String),
    #[error("timed out waiting for the provider-usage store lock: {0}")]
    LockTimeout(String),
    #[error("provider-usage store I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("provider-usage store serialization failed: {0}")]
    Json(#[from] serde_json::Error),
}

impl From<super::ProviderUsageError> for ProviderUsageStoreError {
    fn from(error: super::ProviderUsageError) -> Self {
        Self::Validation(error.to_string())
    }
}

pub fn provider_usage_state_path(sase_home: &Path) -> PathBuf {
    sase_home.join(PROVIDER_USAGE_STATE_FILENAME)
}

pub fn load_provider_usage_store(
    sase_home: &Path,
    now: f64,
    cadence_seconds: f64,
    warn_percent: f64,
    critical_percent: f64,
) -> Result<ProviderUsageStoreReadWire, ProviderUsageStoreError> {
    load_provider_usage_store_with_floors(
        sase_home,
        now,
        cadence_seconds,
        warn_percent,
        critical_percent,
        None,
    )
}

/// Store read with per-provider polling floors.
///
/// Window freshness for a provider uses `max(cadence_seconds, floor)` where
/// the provider names a floor in `provider_min_intervals`. With `None` the
/// read behaves exactly as [`load_provider_usage_store`].
pub fn load_provider_usage_store_with_floors(
    sase_home: &Path,
    now: f64,
    cadence_seconds: f64,
    warn_percent: f64,
    critical_percent: f64,
    provider_min_intervals: Option<BTreeMap<String, f64>>,
) -> Result<ProviderUsageStoreReadWire, ProviderUsageStoreError> {
    validate_read_inputs(now, cadence_seconds, warn_percent, critical_percent)?;
    let provider_min_intervals = match provider_min_intervals {
        Some(intervals) => Some(validate_floor_map(intervals)?),
        None => None,
    };
    with_usage_lock(
        sase_home,
        LockMode::Shared,
        "load_provider_usage_store",
        || {
            let decoded = read_state_unlocked(sase_home, now)?;
            Ok(read_wire_from_state(
                decoded,
                now,
                cadence_seconds,
                warn_percent,
                critical_percent,
                provider_min_intervals.as_ref(),
            ))
        },
    )
}

pub(super) fn validate_floor_map(
    intervals: BTreeMap<String, f64>,
) -> Result<BTreeMap<String, f64>, ProviderUsageStoreError> {
    let mut validated = BTreeMap::new();
    for (provider, floor) in intervals {
        let provider =
            validate_ident("provider", &provider, super::MAX_PROVIDER_LEN)?;
        let floor = validate_probe_floor(floor)?;
        validated.insert(provider, floor);
    }
    Ok(validated)
}

pub fn record_provider_usage_observation(
    sase_home: &Path,
    observation: ProviderUsageObservationWire,
    now: f64,
) -> Result<ProviderUsageStoreWriteOutcomeWire, ProviderUsageStoreError> {
    record_provider_usage_observation_with_history(
        sase_home,
        observation,
        now,
        None,
    )
}

pub fn record_provider_usage_observation_with_history(
    sase_home: &Path,
    observation: ProviderUsageObservationWire,
    now: f64,
    history_retention_days: Option<u32>,
) -> Result<ProviderUsageStoreWriteOutcomeWire, ProviderUsageStoreError> {
    validate_now(now)?;
    let observation = validate_usage_observation(observation, now)?;
    let mut collector = HistoryCollector::default();
    let outcome = with_usage_lock(
        sase_home,
        LockMode::Exclusive,
        "record_provider_usage_observation",
        || {
            collector.json_store_existed =
                provider_usage_state_path(sase_home).exists();
            let mut state = read_state_unlocked(sase_home, now)?;
            let provider = observation.provider.clone();
            let incoming_generation = observation.account_generation;
            let outcome = match state.providers.get_mut(&provider) {
                Some(record) => {
                    if observation_is_stale_for_record(&observation, record) {
                        usage_write_outcome(
                            ProviderUsageStoreWriteStatus::StaleWriter,
                            false,
                            provider,
                            record.account_generation,
                            Some(
                                "observation belongs to an older account context"
                                    .to_string(),
                            ),
                        )
                    } else {
                        let changed = merge_observation_into_record(
                            record,
                            observation,
                            &mut collector,
                            false,
                        );
                        usage_write_outcome(
                            if changed {
                                ProviderUsageStoreWriteStatus::Recorded
                            } else {
                                ProviderUsageStoreWriteStatus::Unchanged
                            },
                            changed,
                            provider,
                            incoming_generation,
                            None,
                        )
                    }
                }
                None => {
                    let record =
                        record_from_observation(observation, &mut collector);
                    state.providers.insert(provider.clone(), record);
                    usage_write_outcome(
                        ProviderUsageStoreWriteStatus::Recorded,
                        true,
                        provider,
                        incoming_generation,
                        None,
                    )
                }
            };
            if outcome.accepted {
                write_state_unlocked(sase_home, &state)?;
            }
            Ok(outcome)
        },
    )?;
    if history_retention_days != Some(0) {
        let retention =
            history_retention_days.unwrap_or(DEFAULT_USAGE_HISTORY_DAYS);
        let _ =
            persist_history_fail_open(sase_home, &collector, now, retention);
    }
    Ok(outcome)
}

pub fn prepare_provider_usage_account_context(
    sase_home: &Path,
    provider: &str,
    context_id: &str,
    now: f64,
) -> Result<ProviderUsageAccountContextWire, ProviderUsageStoreError> {
    validate_now(now)?;
    let provider =
        validate_ident("provider", provider, super::MAX_PROVIDER_LEN)?;
    let context_id = validate_ident("context_id", context_id, MAX_CONTEXT_LEN)?;
    with_usage_lock(
        sase_home,
        LockMode::Exclusive,
        "prepare_provider_usage_account_context",
        || {
            let mut state = read_state_unlocked(sase_home, now)?;
            let mut changed = false;
            let generation = match state.providers.get(&provider) {
                Some(record) if record.context_id == context_id => {
                    record.account_generation
                }
                Some(record) => record.account_generation.saturating_add(1),
                None => 1,
            };
            let needs_record = state
                .providers
                .get(&provider)
                .is_none_or(|record| record.context_id != context_id);
            if needs_record {
                state.providers.insert(
                    provider.clone(),
                    account_context_changed_record(
                        &provider,
                        &context_id,
                        generation,
                        now,
                    ),
                );
                state
                    .reservations
                    .retain(|_, reservation| reservation.provider != provider);
                state
                    .schedules
                    .retain(|_, schedule| schedule.provider != provider);
                changed = true;
            }
            if changed {
                write_state_unlocked(sase_home, &state)?;
            }
            Ok(ProviderUsageAccountContextWire {
                version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                provider,
                context_id,
                account_generation: generation,
                changed,
            })
        },
    )
}

pub fn reserve_provider_usage_refresh(
    sase_home: &Path,
    request: ProviderUsageRefreshReservationRequestWire,
    now: f64,
) -> Result<ProviderUsageRefreshReservationOutcomeWire, ProviderUsageStoreError>
{
    validate_now(now)?;
    let request = validate_reservation_request(request)?;
    with_usage_lock(
        sase_home,
        LockMode::Exclusive,
        "reserve_provider_usage_refresh",
        || {
            let mut state = read_state_unlocked(sase_home, now)?;
            prune_expired_reservations(&mut state.reservations, now);
            let key = reservation_key(
                &request.provider,
                &request.context_id,
                request.account_generation,
            );
            if let Some(existing) = state.reservations.get(&key) {
                return Ok(ProviderUsageRefreshReservationOutcomeWire {
                    version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                    status: ProviderUsageRefreshReservationStatus::Joined,
                    reservation: existing.clone(),
                });
            }
            if state.reservations.len() >= MAX_RESERVATIONS {
                return Err(ProviderUsageStoreError::Validation(format!(
                    "provider-usage store has more than {MAX_RESERVATIONS} refresh reservations"
                )));
            }
            let reservation = ProviderUsageRefreshReservationWire {
                version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                provider: request.provider,
                context_id: request.context_id,
                account_generation: request.account_generation,
                operation_id: request.operation_id,
                lease_id: generate_lease_id(),
                reserved_at: now,
                expires_at: now + request.ttl_seconds,
            };
            state.reservations.insert(key, reservation.clone());
            write_state_unlocked(sase_home, &state)?;
            Ok(ProviderUsageRefreshReservationOutcomeWire {
                version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                status: ProviderUsageRefreshReservationStatus::Reserved,
                reservation,
            })
        },
    )
}

pub fn release_provider_usage_refresh(
    sase_home: &Path,
    provider: &str,
    context_id: &str,
    account_generation: u64,
    lease_id: &str,
    now: f64,
) -> Result<bool, ProviderUsageStoreError> {
    validate_now(now)?;
    let provider =
        validate_ident("provider", provider, super::MAX_PROVIDER_LEN)?;
    let context_id = validate_ident("context_id", context_id, MAX_CONTEXT_LEN)?;
    let lease_id = validate_ident("lease_id", lease_id, MAX_KEY_LEN)?;
    with_usage_lock(
        sase_home,
        LockMode::Exclusive,
        "release_provider_usage_refresh",
        || {
            let mut state = read_state_unlocked(sase_home, now)?;
            prune_expired_reservations(&mut state.reservations, now);
            let key =
                reservation_key(&provider, &context_id, account_generation);
            let removed = state
                .reservations
                .get(&key)
                .is_some_and(|reservation| reservation.lease_id == lease_id);
            if removed {
                state.reservations.remove(&key);
                write_state_unlocked(sase_home, &state)?;
            }
            Ok(removed)
        },
    )
}

pub fn evaluate_provider_usage_refresh_due(
    sase_home: &Path,
    request: ProviderUsageRefreshDueRequestWire,
    now: f64,
) -> Result<ProviderUsageRefreshDueOutcomeWire, ProviderUsageStoreError> {
    validate_now(now)?;
    let request = validate_due_request(request)?;
    with_usage_lock(
        sase_home,
        LockMode::Shared,
        "evaluate_provider_usage_refresh_due",
        || {
            let state = read_state_unlocked(sase_home, now)?;
            Ok(due_outcome_from_state(&state, &request, now))
        },
    )
}

pub fn admit_provider_usage_refresh(
    sase_home: &Path,
    request: ProviderUsageRefreshAdmitRequestWire,
    now: f64,
) -> Result<ProviderUsageRefreshAdmitOutcomeWire, ProviderUsageStoreError> {
    validate_now(now)?;
    let request = validate_admit_request(request)?;
    with_usage_lock(
        sase_home,
        LockMode::Exclusive,
        "admit_provider_usage_refresh",
        || {
            let mut state = read_state_unlocked(sase_home, now)?;
            prune_expired_reservations(&mut state.reservations, now);
            let due_request = ProviderUsageRefreshDueRequestWire {
                provider: request.provider.clone(),
                context_id: request.context_id.clone(),
                account_generation: request.account_generation,
                cadence_seconds: request.cadence_seconds,
                explicit: request.explicit,
                adaptive: request.adaptive,
                min_interval_seconds: request.min_interval_seconds,
                cli_fingerprint: request.cli_fingerprint.clone(),
                active_cadence_seconds: request.active_cadence_seconds,
                warn_percent: request.warn_percent,
            };
            let due = due_outcome_from_state(&state, &due_request, now);
            if !due.due {
                return Ok(ProviderUsageRefreshAdmitOutcomeWire {
                    version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                    status: ProviderUsageRefreshAdmissionStatus::Deferred,
                    reason: Some(due.reason),
                    due_at: due.due_at,
                    reservation: None,
                });
            }
            let key = reservation_key(
                &request.provider,
                &request.context_id,
                request.account_generation,
            );
            if let Some(existing) = state.reservations.get(&key) {
                return Ok(ProviderUsageRefreshAdmitOutcomeWire {
                    version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                    status: ProviderUsageRefreshAdmissionStatus::Joined,
                    reason: Some("joined".to_string()),
                    due_at: None,
                    reservation: Some(existing.clone()),
                });
            }
            if state.reservations.len() >= MAX_RESERVATIONS {
                return Err(ProviderUsageStoreError::Validation(format!(
                    "provider-usage store has more than {MAX_RESERVATIONS} refresh reservations"
                )));
            }
            let reservation = ProviderUsageRefreshReservationWire {
                version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                provider: request.provider.clone(),
                context_id: request.context_id.clone(),
                account_generation: request.account_generation,
                operation_id: request.operation_id.clone(),
                lease_id: generate_lease_id(),
                reserved_at: now,
                expires_at: now + request.ttl_seconds,
            };
            state.reservations.insert(key.clone(), reservation.clone());
            let mut schedule = take_schedule(
                &mut state,
                &request.provider,
                &request.context_id,
                request.account_generation,
            );
            schedule.last_started_at = Some(now);
            state.schedules.insert(key, schedule);
            write_state_unlocked(sase_home, &state)?;
            Ok(ProviderUsageRefreshAdmitOutcomeWire {
                version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                status: ProviderUsageRefreshAdmissionStatus::Reserved,
                reason: Some(due.reason),
                due_at: None,
                reservation: Some(reservation),
            })
        },
    )
}

pub fn mark_provider_usage_refresh_due(
    sase_home: &Path,
    request: ProviderUsageRefreshMarkDueRequestWire,
    now: f64,
) -> Result<ProviderUsageRefreshMarkDueOutcomeWire, ProviderUsageStoreError> {
    validate_now(now)?;
    let request = validate_mark_due_request(request)?;
    with_usage_lock(
        sase_home,
        LockMode::Exclusive,
        "mark_provider_usage_refresh_due",
        || {
            let mut state = read_state_unlocked(sase_home, now)?;
            let key = reservation_key(
                &request.provider,
                &request.context_id,
                request.account_generation,
            );
            let mut schedule = take_schedule(
                &mut state,
                &request.provider,
                &request.context_id,
                request.account_generation,
            );
            let due_at = request.due_at.unwrap_or(now);
            let already_pending = schedule.due_at.is_some_and(|existing| {
                existing <= due_at
                    && schedule.due_reason.as_deref()
                        == Some(request.reason.as_str())
            });
            if already_pending {
                state.schedules.insert(key, schedule.clone());
                return Ok(ProviderUsageRefreshMarkDueOutcomeWire {
                    version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                    marked: false,
                    due_at: schedule.due_at.unwrap_or(due_at),
                    reason: request.reason,
                });
            }
            schedule.due_at = Some(due_at);
            schedule.due_reason = Some(request.reason.clone());
            state.schedules.insert(key, schedule);
            write_state_unlocked(sase_home, &state)?;
            Ok(ProviderUsageRefreshMarkDueOutcomeWire {
                version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                marked: true,
                due_at,
                reason: request.reason,
            })
        },
    )
}

/// Record a hot-usage hint for a provider context.
///
/// The hint marks the provider hot until `until`, capped at one hour out.
/// When the stored `hot_until` already reaches `until` minus 60 seconds the
/// call coalesces: no write happens and `marked` is false.
pub fn mark_provider_usage_hot(
    sase_home: &Path,
    request: MarkProviderUsageHotRequestWire,
    now: f64,
) -> Result<MarkProviderUsageHotOutcomeWire, ProviderUsageStoreError> {
    validate_now(now)?;
    let request = validate_mark_hot_request(request)?;
    let until = request.until.min(now + HOT_HINT_MAX_SECONDS);
    with_usage_lock(
        sase_home,
        LockMode::Exclusive,
        "mark_provider_usage_hot",
        || {
            let mut state = read_state_unlocked(sase_home, now)?;
            let key = reservation_key(
                &request.provider,
                &request.context_id,
                request.account_generation,
            );
            let mut schedule = take_schedule(
                &mut state,
                &request.provider,
                &request.context_id,
                request.account_generation,
            );
            if schedule.hot_until.is_some_and(|existing| {
                existing >= until - HOT_HINT_COALESCE_SECONDS
            }) {
                let hot_until = schedule.hot_until.unwrap_or(until);
                state.schedules.insert(key, schedule);
                return Ok(MarkProviderUsageHotOutcomeWire {
                    version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                    marked: false,
                    hot_until,
                });
            }
            schedule.hot_until = Some(until);
            state.schedules.insert(key, schedule);
            write_state_unlocked(sase_home, &state)?;
            Ok(MarkProviderUsageHotOutcomeWire {
                version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                marked: true,
                hot_until: until,
            })
        },
    )
}

/// List live, unexpired refresh reservations.
///
/// Read-only under a shared lock: expired rows are excluded and nothing is
/// written back.
pub fn list_provider_usage_refresh_reservations(
    sase_home: &Path,
    now: f64,
) -> Result<ListProviderUsageRefreshReservationsWire, ProviderUsageStoreError> {
    validate_now(now)?;
    with_usage_lock(
        sase_home,
        LockMode::Shared,
        "list_provider_usage_refresh_reservations",
        || {
            let state = read_state_unlocked(sase_home, now)?;
            Ok(ListProviderUsageRefreshReservationsWire {
                version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
                reservations: state.reservations.into_values().collect(),
            })
        },
    )
}

fn validate_mark_hot_request(
    request: MarkProviderUsageHotRequestWire,
) -> Result<MarkProviderUsageHotRequestWire, ProviderUsageStoreError> {
    let provider =
        validate_ident("provider", &request.provider, super::MAX_PROVIDER_LEN)?;
    let context_id =
        validate_ident("context_id", &request.context_id, MAX_CONTEXT_LEN)?;
    let until = validate_hot_until(request.until)?;
    Ok(MarkProviderUsageHotRequestWire {
        provider,
        context_id,
        account_generation: request.account_generation,
        until,
    })
}

fn apply_adaptive_attempt(
    schedule: &mut ProviderUsageRefreshScheduleWire,
    request: &ProviderUsageRefreshAttemptWire,
    now: f64,
) {
    if request.reason_code.is_none()
        && refresh_attempt_succeeded(&request.outcome)
    {
        schedule.last_success_at = Some(now);
        schedule.first_failure_at = None;
        schedule.consecutive_failures = 0;
        schedule.backoff_until = None;
        schedule.retry_after_until = None;
        schedule.last_failure_reason = None;
        schedule.consecutive_rate_limits = 0;
        schedule.parked_fingerprint = None;
        return;
    }
    if schedule.consecutive_failures == 0 {
        schedule.first_failure_at = Some(now);
    }
    schedule.consecutive_failures =
        schedule.consecutive_failures.saturating_add(1);
    let policy = refresh_failure_policy(
        now,
        request.cadence_seconds,
        request.min_interval_seconds,
        &request.outcome,
        request.reason_code,
        request.retry_after_seconds,
        request.cli_fingerprint.as_deref(),
        schedule.consecutive_rate_limits,
        schedule.consecutive_failures,
    );
    schedule.backoff_until = policy.backoff_until.map(|until| {
        let jitter = refresh_jitter_factor(
            request.provider.as_str(),
            request.context_id.as_str(),
            request.account_generation,
            now,
        );
        now + jitter_adaptive_backoff_seconds(until - now, jitter)
    });
    schedule.retry_after_until = policy.retry_after_until;
    schedule.consecutive_rate_limits = policy.consecutive_rate_limits;
    schedule.parked_fingerprint = policy.parked_fingerprint;
    schedule.last_failure_reason = policy.last_failure_reason;
}

pub fn record_provider_usage_refresh_attempt(
    sase_home: &Path,
    request: ProviderUsageRefreshAttemptWire,
    now: f64,
) -> Result<ProviderUsageRefreshScheduleWire, ProviderUsageStoreError> {
    validate_now(now)?;
    let request = validate_attempt_request(request)?;
    with_usage_lock(
        sase_home,
        LockMode::Exclusive,
        "record_provider_usage_refresh_attempt",
        || {
            let mut state = read_state_unlocked(sase_home, now)?;
            let key = reservation_key(
                &request.provider,
                &request.context_id,
                request.account_generation,
            );
            let mut schedule = take_schedule(
                &mut state,
                &request.provider,
                &request.context_id,
                request.account_generation,
            );
            schedule.last_finished_at = Some(now);
            if request.adaptive {
                apply_adaptive_attempt(&mut schedule, &request, now);
            } else if refresh_attempt_succeeded(&request.outcome) {
                schedule.last_success_at = Some(now);
                schedule.first_failure_at = None;
                schedule.consecutive_failures = 0;
                schedule.backoff_until = None;
                schedule.retry_after_until = None;
            } else {
                if schedule.consecutive_failures == 0 {
                    schedule.first_failure_at = Some(now);
                }
                schedule.consecutive_failures =
                    schedule.consecutive_failures.saturating_add(1);
                let backoff = refresh_backoff_seconds(
                    schedule.consecutive_failures,
                    request.cadence_seconds,
                );
                schedule.backoff_until = Some(now + backoff);
                if let Some(retry_after) = request.retry_after_seconds {
                    schedule.retry_after_until =
                        Some(now + retry_after.max(0.0));
                }
            }
            if schedule.due_at.is_some_and(|due_at| due_at <= now) {
                schedule.due_at = None;
                schedule.due_reason = None;
            }
            schedule.cooldown_until = Some(
                now + if request.adaptive {
                    ADAPTIVE_EXPLICIT_COOLDOWN_SECONDS
                } else {
                    USAGE_REFRESH_EXPLICIT_COOLDOWN_SECONDS
                },
            );
            state.schedules.insert(key, schedule.clone());
            write_state_unlocked(sase_home, &state)?;
            Ok(schedule)
        },
    )
}

fn validate_read_inputs(
    now: f64,
    cadence_seconds: f64,
    warn_percent: f64,
    critical_percent: f64,
) -> Result<(), ProviderUsageStoreError> {
    validate_now(now)?;
    validate_usage_cadence(cadence_seconds)?;
    validate_usage_thresholds(warn_percent, critical_percent)?;
    Ok(())
}

fn read_wire_from_state(
    decoded: DecodedUsageState,
    now: f64,
    cadence_seconds: f64,
    warn_percent: f64,
    critical_percent: f64,
    provider_min_intervals: Option<&BTreeMap<String, f64>>,
) -> ProviderUsageStoreReadWire {
    let schedules = decoded.schedules;
    let providers = decoded
        .providers
        .into_values()
        .map(|record| {
            let key = reservation_key(
                &record.provider,
                &record.context_id,
                record.account_generation,
            );
            let schedule = schedules.get(&key);
            let effective_cadence = provider_min_intervals
                .and_then(|floors| floors.get(&record.provider))
                .map(|floor| cadence_seconds.max(*floor))
                .unwrap_or(cadence_seconds);
            public_provider_from_record(
                record,
                schedule,
                now,
                effective_cadence,
                warn_percent,
                critical_percent,
            )
        })
        .collect::<Vec<_>>();
    let collection_health =
        store_snapshot_health(&providers, &decoded.diagnostics);
    let attention = store_snapshot_attention(&providers);
    ProviderUsageStoreReadWire {
        version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
        snapshot: UsagePublicSnapshotWire {
            schema_version: PROVIDER_USAGE_PUBLIC_SCHEMA_VERSION,
            generated_at: now,
            collection_health,
            providers,
            attention,
        },
        diagnostics: decoded.diagnostics,
    }
}

fn public_provider_from_record(
    record: ProviderUsageStoredProviderWire,
    schedule: Option<&ProviderUsageRefreshScheduleWire>,
    now: f64,
    cadence_seconds: f64,
    warn_percent: f64,
    critical_percent: f64,
) -> UsagePublicProviderWire {
    let mut windows = record
        .windows
        .into_values()
        .map(|stored| project_window(&stored.window, now, cadence_seconds))
        .collect::<Vec<_>>();
    windows.sort_by(|left, right| left.key.cmp(&right.key));
    let summary = if record.last_attempt.outcome == UsageCollectionOutcome::Ok {
        summarize_filtered_windows(&windows, None)
    } else {
        None
    };
    let known_constraints =
        store_constraint_list(&windows, warn_percent, critical_percent);
    let collector_health = collector_health_from_schedule(schedule, now);
    let attention = store_provider_attention(
        &record.provider,
        record.last_attempt.outcome,
        collector_health.as_ref(),
        &windows,
        &summary,
        warn_percent,
        critical_percent,
    );
    UsagePublicProviderWire {
        provider: record.provider,
        context_ref: record.context_id,
        account_generation: record.account_generation,
        collection_status: record.last_attempt.outcome,
        collection_reason: record.last_attempt.reason_code,
        collector_health,
        completeness: if record.last_attempt.outcome
            == UsageCollectionOutcome::Ok
        {
            record.last_attempt.completeness
        } else {
            UsageCompleteness::Partial
        },
        last_attempt_at: record.last_attempt_received_at,
        last_full_observation_at: record.last_full_observation_at,
        diagnostic: record.last_attempt.diagnostic,
        account_mode: record.last_attempt.account_mode,
        plan: record.last_attempt.plan,
        windows,
        summary,
        known_constraints,
        attention,
    }
}

fn store_constraint_list(
    windows: &[UsagePublicWindowWire],
    warn_percent: f64,
    critical_percent: f64,
) -> Vec<UsageKnownConstraintWire> {
    let mut constraints = Vec::new();
    for window in windows {
        if usage_window_applies(&window.applicability, None)
            == super::UsageApplicabilityMatch::DoesNotApply
        {
            continue;
        }
        let attention =
            window_attention(window, warn_percent, critical_percent);
        if !matches!(
            attention,
            UsageAttentionKind::Rejected
                | UsageAttentionKind::VeryLow
                | UsageAttentionKind::Low
        ) {
            continue;
        }
        constraints.push(UsageKnownConstraintWire {
            window_key: window.key.clone(),
            vendor_state: window.vendor_state,
            used_percent: window.used_percent,
            remaining_percent: window.remaining_percent,
            freshness: window.freshness,
            reset_passed: window.reset_passed,
            observed_at: window.observed_at,
            attention,
        });
    }
    constraints.sort_by(|left, right| {
        right
            .attention
            .rank()
            .cmp(&left.attention.rank())
            .then_with(|| left.window_key.cmp(&right.window_key))
    });
    constraints
}

fn store_provider_attention(
    provider: &str,
    outcome: UsageCollectionOutcome,
    collector_health: Option<&super::UsageCollectorHealthWire>,
    windows: &[UsagePublicWindowWire],
    summary: &Option<super::UsageScopedSummaryWire>,
    warn_percent: f64,
    critical_percent: f64,
) -> UsageAttentionWire {
    let mut best = UsageAttentionWire {
        kind: if collection_problem_is_attentive(
            outcome,
            collector_health,
            windows,
            summary,
        ) {
            UsageAttentionKind::CollectionProblem
        } else {
            UsageAttentionKind::None
        },
        provider: provider.to_string(),
        window_key: None,
    };
    for window in windows {
        let kind = window_attention(window, warn_percent, critical_percent);
        if kind.rank() > best.kind.rank()
            || (kind.rank() == best.kind.rank()
                && kind.rank() > 0
                && best
                    .window_key
                    .as_deref()
                    .is_none_or(|current| window.key.as_str() < current))
        {
            best.kind = kind;
            best.window_key = Some(window.key.clone());
        }
    }
    best
}

fn store_snapshot_health(
    providers: &[UsagePublicProviderWire],
    diagnostics: &[ProviderUsageStoreDiagnosticWire],
) -> UsageCollectionHealth {
    if providers.is_empty() && diagnostics.is_empty() {
        return UsageCollectionHealth::Empty;
    }
    let any_problem = !diagnostics.is_empty()
        || providers
            .iter()
            .any(|provider| provider.collection_status.is_problem());
    let any_ok = providers
        .iter()
        .any(|provider| !provider.collection_status.is_problem());
    match (any_problem, any_ok) {
        (true, true) => UsageCollectionHealth::Partial,
        (true, false) => UsageCollectionHealth::Error,
        (false, true) => UsageCollectionHealth::Ok,
        (false, false) => UsageCollectionHealth::Empty,
    }
}

fn store_snapshot_attention(
    providers: &[UsagePublicProviderWire],
) -> Option<UsageAttentionWire> {
    let mut best: Option<&UsageAttentionWire> = None;
    for provider in providers {
        let candidate = &provider.attention;
        if candidate.kind == UsageAttentionKind::None {
            continue;
        }
        let take = match best {
            None => true,
            Some(current) => {
                candidate.kind.rank() > current.kind.rank()
                    || (candidate.kind.rank() == current.kind.rank()
                        && candidate.provider < current.provider)
            }
        };
        if take {
            best = Some(candidate);
        }
    }
    best.cloned()
}

fn observation_is_stale_for_record(
    observation: &ProviderUsageObservationWire,
    record: &ProviderUsageStoredProviderWire,
) -> bool {
    observation.account_generation < record.account_generation
        || (observation.account_generation == record.account_generation
            && observation.context_id != record.context_id)
}

fn record_from_observation(
    observation: ProviderUsageObservationWire,
    collector: &mut HistoryCollector,
) -> ProviderUsageStoredProviderWire {
    let mut record = ProviderUsageStoredProviderWire {
        version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
        provider: observation.provider.clone(),
        context_id: observation.context_id.clone(),
        account_generation: observation.account_generation,
        last_attempt: observation.clone(),
        last_attempt_ordering_token: observation.ordering_token,
        last_attempt_received_at: observation.received_at,
        last_full_observation_at: None,
        last_full_ordering_token: None,
        windows: BTreeMap::new(),
        tombstones: BTreeMap::new(),
    };
    merge_observation_into_record(&mut record, observation, collector, true);
    record
}

fn merge_observation_into_record(
    record: &mut ProviderUsageStoredProviderWire,
    observation: ProviderUsageObservationWire,
    collector: &mut HistoryCollector,
    is_new_record: bool,
) -> bool {
    let before = record.clone();
    let previous_outcome = if is_new_record {
        None
    } else {
        Some(record.last_attempt.outcome)
    };
    let previous_window_keys: Vec<String> =
        record.windows.keys().cloned().collect();
    let advanced_generation =
        observation.account_generation > record.account_generation;
    if advanced_generation {
        collector.record_event(
            record.provider.clone(),
            observation.ordering_token,
            HistoryEventKind::AccountGenerationChanged,
            None,
            Some(format!(
                "generation {} -> {}",
                record.account_generation, observation.account_generation
            )),
        );
        for key in &previous_window_keys {
            collector.record_event(
                record.provider.clone(),
                observation.ordering_token,
                HistoryEventKind::InventoryRemoved,
                Some(key.clone()),
                None,
            );
        }
        record.context_id = observation.context_id.clone();
        record.account_generation = observation.account_generation;
        record.windows.clear();
        record.tombstones.clear();
        record.last_full_observation_at = None;
        record.last_full_ordering_token = None;
    }
    if advanced_generation || attempt_wins(&observation, record) {
        record.last_attempt = observation.clone();
        record.last_attempt_ordering_token = observation.ordering_token;
        record.last_attempt_received_at = observation.received_at;
    }
    match observation.outcome {
        UsageCollectionOutcome::Ok => {
            if previous_outcome == Some(UsageCollectionOutcome::Error) {
                collector.record_event(
                    record.provider.clone(),
                    observation.ordering_token,
                    HistoryEventKind::CollectorRecovered,
                    None,
                    None,
                );
            }
            merge_ok_observation(record, &observation, collector);
        }
        UsageCollectionOutcome::NotApplicable
        | UsageCollectionOutcome::Unauthenticated
        | UsageCollectionOutcome::Unsupported => {
            if attempt_wins_or_equal(&observation, record) {
                for key in record.windows.keys() {
                    collector.record_event(
                        record.provider.clone(),
                        observation.ordering_token,
                        HistoryEventKind::InventoryRemoved,
                        Some(key.clone()),
                        None,
                    );
                }
                record.windows.clear();
                record.tombstones.clear();
                record.last_full_observation_at = None;
                record.last_full_ordering_token = None;
            }
        }
        UsageCollectionOutcome::Error => {
            if previous_outcome != Some(UsageCollectionOutcome::Error) {
                collector.record_event(
                    record.provider.clone(),
                    observation.ordering_token,
                    HistoryEventKind::CollectorErrorStart,
                    None,
                    None,
                );
            }
        }
    }
    before != *record
}

fn merge_ok_observation(
    record: &mut ProviderUsageStoredProviderWire,
    observation: &ProviderUsageObservationWire,
    collector: &mut HistoryCollector,
) {
    if observation.authoritative_empty
        && observation.completeness == UsageCompleteness::Complete
    {
        if complete_inventory_wins(observation, record) {
            for key in record.windows.keys() {
                collector.record_event(
                    record.provider.clone(),
                    observation.ordering_token,
                    HistoryEventKind::InventoryRemoved,
                    Some(key.clone()),
                    None,
                );
            }
            record.windows.clear();
            record.tombstones.clear();
            record.last_full_observation_at = Some(observation.ordering_token);
            record.last_full_ordering_token = Some(observation.ordering_token);
        }
        return;
    }

    let complete_inventory = observation.completeness
        == UsageCompleteness::Complete
        && complete_inventory_wins(observation, record);
    let observed_keys = observation
        .windows
        .iter()
        .map(|window| window.key.clone())
        .collect::<BTreeSet<_>>();
    for window in &observation.windows {
        merge_window(record, observation, window.clone(), collector);
    }
    if complete_inventory {
        reconcile_complete_inventory(
            record,
            observation,
            &observed_keys,
            collector,
        );
        record.last_full_observation_at = Some(observation.ordering_token);
        record.last_full_ordering_token = Some(observation.ordering_token);
    }
}

fn merge_window(
    record: &mut ProviderUsageStoredProviderWire,
    observation: &ProviderUsageObservationWire,
    window: UsageWindowObservationWire,
    collector: &mut HistoryCollector,
) {
    if record
        .tombstones
        .get(&window.key)
        .is_some_and(|token| observation.ordering_token <= *token)
    {
        return;
    }
    let incoming = ProviderUsageStoredWindowWire {
        window,
        ordering_token: observation.ordering_token,
        received_at: observation.received_at,
    };
    match record.windows.get(&incoming.window.key) {
        Some(existing) if !stored_window_wins(&incoming, existing) => {}
        _ => {
            if sample_eligible_for_history(&incoming.window) {
                collector.record_sample(
                    record.provider.clone(),
                    record.context_id.clone(),
                    record.account_generation,
                    incoming.window.clone(),
                    incoming.ordering_token,
                    incoming.received_at,
                );
            }
            record.tombstones.remove(&incoming.window.key);
            record.windows.insert(incoming.window.key.clone(), incoming);
        }
    }
}

fn reconcile_complete_inventory(
    record: &mut ProviderUsageStoredProviderWire,
    observation: &ProviderUsageObservationWire,
    observed_keys: &BTreeSet<String>,
    collector: &mut HistoryCollector,
) {
    let to_remove = record
        .windows
        .iter()
        .filter_map(|(key, stored)| {
            if observed_keys.contains(key) {
                return None;
            }
            if observation.ordering_token > stored.ordering_token {
                Some(key.clone())
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    for key in to_remove {
        collector.record_event(
            record.provider.clone(),
            observation.ordering_token,
            HistoryEventKind::InventoryRemoved,
            Some(key.clone()),
            None,
        );
        record.windows.remove(&key);
        record.tombstones.insert(key, observation.ordering_token);
    }
}

fn sample_eligible_for_history(window: &UsageWindowObservationWire) -> bool {
    if window
        .resets_at
        .is_some_and(|reset| reset <= window.observed_at)
    {
        return false;
    }
    if window
        .period_start
        .is_some_and(|start| window.observed_at < start)
    {
        return false;
    }
    true
}

fn attempt_wins(
    observation: &ProviderUsageObservationWire,
    record: &ProviderUsageStoredProviderWire,
) -> bool {
    observation.ordering_token > record.last_attempt_ordering_token
        || (observation.ordering_token == record.last_attempt_ordering_token
            && observation.received_at > record.last_attempt_received_at)
}

fn attempt_wins_or_equal(
    observation: &ProviderUsageObservationWire,
    record: &ProviderUsageStoredProviderWire,
) -> bool {
    observation.ordering_token > record.last_attempt_ordering_token
        || (observation.ordering_token == record.last_attempt_ordering_token
            && observation.received_at >= record.last_attempt_received_at)
}

fn complete_inventory_wins(
    observation: &ProviderUsageObservationWire,
    record: &ProviderUsageStoredProviderWire,
) -> bool {
    record
        .last_full_ordering_token
        .is_none_or(|token| observation.ordering_token > token)
}

fn stored_window_wins(
    incoming: &ProviderUsageStoredWindowWire,
    existing: &ProviderUsageStoredWindowWire,
) -> bool {
    incoming.ordering_token > existing.ordering_token
        || (incoming.ordering_token == existing.ordering_token
            && incoming.received_at > existing.received_at)
}

fn stored_window_candidate_wins(
    incoming: &ProviderUsageStoredWindowWire,
    incoming_origin: UsageIdentityOrigin,
    existing: &ProviderUsageStoredWindowWire,
    existing_origin: UsageIdentityOrigin,
) -> bool {
    stored_window_wins(incoming, existing)
        || (incoming.ordering_token == existing.ordering_token
            && incoming.received_at == existing.received_at
            && incoming_origin == UsageIdentityOrigin::Canonical
            && existing_origin != UsageIdentityOrigin::Canonical)
}

fn account_context_changed_record(
    provider: &str,
    context_id: &str,
    account_generation: u64,
    now: f64,
) -> ProviderUsageStoredProviderWire {
    let diagnostic = sanitize_diagnostic(
        "account context changed; awaiting subscription usage observation",
    );
    let observation = ProviderUsageObservationWire {
        schema_version: super::PROVIDER_USAGE_OBSERVATION_SCHEMA_VERSION,
        provider: provider.to_string(),
        context_id: context_id.to_string(),
        account_generation,
        ordering_token: now,
        received_at: now,
        source: UsageSource::Probe,
        outcome: UsageCollectionOutcome::Error,
        reason_code: Some(UsageReasonCode::AccountContextChanged),
        retry_after_seconds: None,
        diagnostic,
        completeness: UsageCompleteness::Partial,
        authoritative_empty: false,
        account_mode: None,
        plan: None,
        windows: vec![],
    };
    ProviderUsageStoredProviderWire {
        version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
        provider: provider.to_string(),
        context_id: context_id.to_string(),
        account_generation,
        last_attempt: observation,
        last_attempt_ordering_token: now,
        last_attempt_received_at: now,
        last_full_observation_at: None,
        last_full_ordering_token: None,
        windows: BTreeMap::new(),
        tombstones: BTreeMap::new(),
    }
}

fn usage_write_outcome(
    status: ProviderUsageStoreWriteStatus,
    accepted: bool,
    provider: String,
    account_generation: u64,
    reason: Option<String>,
) -> ProviderUsageStoreWriteOutcomeWire {
    ProviderUsageStoreWriteOutcomeWire {
        version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
        status,
        accepted,
        provider,
        account_generation,
        reason,
    }
}

fn read_state_unlocked(
    sase_home: &Path,
    now: f64,
) -> Result<DecodedUsageState, ProviderUsageStoreError> {
    let path = provider_usage_state_path(sase_home);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok(empty_decoded_state())
        }
        Err(error) => return Err(error.into()),
    };
    if bytes.len() > MAX_STORE_BYTES {
        return Err(ProviderUsageStoreError::Validation(format!(
            "provider-usage store exceeds {MAX_STORE_BYTES} bytes"
        )));
    }
    let raw: ProviderUsageStoreStateWire = serde_json::from_slice(&bytes)?;
    if raw.version != PROVIDER_USAGE_STORE_SCHEMA_VERSION {
        return Err(ProviderUsageStoreError::Validation(format!(
            "provider-usage store version must be {}, got {}",
            PROVIDER_USAGE_STORE_SCHEMA_VERSION, raw.version
        )));
    }
    let mut providers = BTreeMap::new();
    let mut reservations = BTreeMap::new();
    let mut schedules = BTreeMap::new();
    let mut diagnostics = Vec::new();
    if raw.providers.len() > MAX_OBSERVATIONS {
        diagnostics.push(store_diagnostic(
            None,
            format!(
                "provider-usage store has more than {MAX_OBSERVATIONS} provider records"
            ),
        ));
    } else {
        for (provider, value) in raw.providers {
            match decode_provider_record(&provider, value, now) {
                Ok(record) => {
                    providers.insert(provider, record);
                }
                Err(message) => {
                    diagnostics.push(store_diagnostic(Some(provider), message));
                }
            }
        }
    }
    for (key, value) in raw.reservations {
        match decode_reservation(&key, value, now) {
            Ok(Some(reservation)) => {
                reservations.insert(key, reservation);
            }
            Ok(None) => {}
            Err(message) => diagnostics.push(store_diagnostic(None, message)),
        }
    }
    if raw.schedules.len() > MAX_SCHEDULES {
        diagnostics.push(store_diagnostic(
            None,
            format!(
                "provider-usage store has more than {MAX_SCHEDULES} refresh schedules"
            ),
        ));
    } else {
        for (key, value) in raw.schedules {
            match decode_schedule(&key, value) {
                Ok(schedule) => {
                    schedules.insert(key, schedule);
                }
                Err(message) => {
                    diagnostics.push(store_diagnostic(None, message));
                }
            }
        }
    }
    Ok(DecodedUsageState {
        providers,
        reservations,
        schedules,
        diagnostics,
    })
}

fn write_state_unlocked(
    sase_home: &Path,
    state: &DecodedUsageState,
) -> Result<(), ProviderUsageStoreError> {
    let path = provider_usage_state_path(sase_home);
    let parent = path.parent().ok_or_else(|| {
        ProviderUsageStoreError::Validation(
            "provider-usage path has no parent directory".to_string(),
        )
    })?;
    fs::create_dir_all(parent)?;
    restrict_dir(parent)?;
    reap_stale_temp_siblings(&path, SystemTime::now());
    let wire = ProviderUsageStoreStateWire {
        version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
        providers: state
            .providers
            .iter()
            .map(|(provider, record)| {
                serde_json::to_value(record)
                    .map(|value| (provider.clone(), value))
                    .map_err(ProviderUsageStoreError::Json)
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?,
        reservations: state
            .reservations
            .iter()
            .map(|(key, reservation)| {
                serde_json::to_value(reservation)
                    .map(|value| (key.clone(), value))
                    .map_err(ProviderUsageStoreError::Json)
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?,
        schedules: state
            .schedules
            .iter()
            .filter(|(_, schedule)| {
                schedule_is_current_generation(&state.providers, schedule)
            })
            .map(|(key, schedule)| {
                serde_json::to_value(schedule)
                    .map(|value| (key.clone(), value))
                    .map_err(ProviderUsageStoreError::Json)
            })
            .collect::<Result<BTreeMap<_, _>, _>>()?,
    };
    let mut bytes = serde_json::to_vec_pretty(&wire)?;
    bytes.push(b'\n');
    if bytes.len() > MAX_STORE_BYTES {
        return Err(ProviderUsageStoreError::Validation(format!(
            "serialized provider-usage store exceeds {MAX_STORE_BYTES} bytes"
        )));
    }
    let tmp_path = temp_path_for(&path);
    let write_result = (|| -> Result<(), ProviderUsageStoreError> {
        let mut options = OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let handle = options.open(&tmp_path)?;
        let mut writer = BufWriter::new(handle);
        writer.write_all(&bytes)?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
        fs::rename(&tmp_path, &path)?;
        restrict_file(&path)?;
        if let Ok(directory) = File::open(parent) {
            let _ = directory.sync_all();
        }
        Ok(())
    })();
    if write_result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_result
}

fn empty_decoded_state() -> DecodedUsageState {
    DecodedUsageState {
        providers: BTreeMap::new(),
        reservations: BTreeMap::new(),
        schedules: BTreeMap::new(),
        diagnostics: Vec::new(),
    }
}

fn decode_schedule(
    key: &str,
    value: Value,
) -> Result<ProviderUsageRefreshScheduleWire, String> {
    let schedule: ProviderUsageRefreshScheduleWire =
        serde_json::from_value(value).map_err(|error| {
            format!("provider usage schedule is not valid v1 JSON: {error}")
        })?;
    if schedule.version != PROVIDER_USAGE_STORE_SCHEMA_VERSION {
        return Err(format!(
            "provider usage schedule version must be {}, got {}",
            PROVIDER_USAGE_STORE_SCHEMA_VERSION, schedule.version
        ));
    }
    let expected = reservation_key(
        &schedule.provider,
        &schedule.context_id,
        schedule.account_generation,
    );
    if expected != key {
        return Err(
            "provider usage schedule key does not match provider context"
                .to_string(),
        );
    }
    Ok(schedule)
}

fn decode_provider_record(
    key: &str,
    value: Value,
    now: f64,
) -> Result<ProviderUsageStoredProviderWire, String> {
    let mut record: ProviderUsageStoredProviderWire =
        serde_json::from_value(value).map_err(|error| {
            format!("provider usage record is not valid v1 JSON: {error}")
        })?;
    validate_stored_provider_record(key, &mut record, now)?;
    Ok(record)
}

fn validate_stored_provider_record(
    key: &str,
    record: &mut ProviderUsageStoredProviderWire,
    now: f64,
) -> Result<(), String> {
    if record.version != PROVIDER_USAGE_STORE_SCHEMA_VERSION {
        return Err(format!(
            "provider usage record version must be {}, got {}",
            PROVIDER_USAGE_STORE_SCHEMA_VERSION, record.version
        ));
    }
    if record.provider != key {
        return Err(
            "provider usage record key does not match provider".to_string()
        );
    }
    record.last_attempt =
        validate_usage_observation(record.last_attempt.clone(), now)
            .map_err(|error| error.to_string())?;
    if record.last_attempt.provider != record.provider
        || record.last_attempt.context_id != record.context_id
        || record.last_attempt.account_generation != record.account_generation
    {
        return Err(
            "provider usage last_attempt does not match record context"
                .to_string(),
        );
    }
    if !record.last_attempt_ordering_token.is_finite()
        || record.last_attempt_ordering_token <= 0.0
        || !record.last_attempt_received_at.is_finite()
        || record.last_attempt_received_at <= 0.0
    {
        return Err(
            "provider usage last attempt ordering must be finite and positive"
                .to_string(),
        );
    }
    if record.windows.len() > MAX_WINDOWS {
        return Err(format!(
            "provider usage record has more than {MAX_WINDOWS} windows"
        ));
    }
    normalize_stored_windows(record, now)?;
    Ok(())
}

fn normalize_stored_windows(
    record: &mut ProviderUsageStoredProviderWire,
    now: f64,
) -> Result<(), String> {
    let raw_tombstones = std::mem::take(&mut record.tombstones);
    for (window_key, token) in raw_tombstones {
        validate_ident(
            &format!("provider {} tombstone key", record.provider),
            &window_key,
            MAX_KEY_LEN,
        )
        .map_err(|error| error.to_string())?;
        if !token.is_finite() || token <= 0.0 {
            return Err(
                "provider usage tombstone token must be finite and positive"
                    .to_string(),
            );
        }
        if compatibility::is_obsolete_alias_tombstone(
            &record.provider,
            &window_key,
        ) {
            continue;
        }
        record.tombstones.insert(window_key, token);
    }

    let raw_windows = std::mem::take(&mut record.windows);
    if raw_windows.len() > MAX_WINDOWS {
        return Err(format!(
            "provider usage record has more than {MAX_WINDOWS} windows"
        ));
    }
    let mut normalized: BTreeMap<
        String,
        (ProviderUsageStoredWindowWire, UsageIdentityOrigin),
    > = BTreeMap::new();
    for (window_key, mut stored) in raw_windows {
        if stored.window.key != window_key {
            return Err(
                "provider usage window key does not match map key".to_string()
            );
        }
        stored.window =
            super::validate_window(&record.provider, stored.window, now)
                .map_err(|error| error.to_string())?;
        if !stored.ordering_token.is_finite()
            || stored.ordering_token <= 0.0
            || !stored.received_at.is_finite()
            || stored.received_at <= 0.0
        {
            return Err(
                "provider usage stored window ordering must be finite and positive"
                    .to_string(),
            );
        }
        let origin = compatibility::normalize_window_identity(
            &record.provider,
            &mut stored.window,
        );
        if origin == UsageIdentityOrigin::Alias
            && record
                .tombstones
                .get(CLAUDE_FABLE_CANONICAL_KEY)
                .is_some_and(|token| stored.ordering_token <= *token)
        {
            continue;
        }
        let normalized_key = stored.window.key.clone();
        match normalized.get(&normalized_key) {
            Some((existing, existing_origin))
                if !stored_window_candidate_wins(
                    &stored,
                    origin,
                    existing,
                    *existing_origin,
                ) => {}
            _ => {
                normalized.insert(normalized_key, (stored, origin));
            }
        }
    }
    record.windows = normalized
        .into_iter()
        .map(|(key, (stored, _))| (key, stored))
        .collect();
    record.tombstones.retain(|key, token| {
        !record.windows.contains_key(key)
            && *token
                >= record
                    .last_full_ordering_token
                    .unwrap_or(record.last_attempt_ordering_token)
    });
    Ok(())
}

fn decode_reservation(
    key: &str,
    value: Value,
    now: f64,
) -> Result<Option<ProviderUsageRefreshReservationWire>, String> {
    let reservation: ProviderUsageRefreshReservationWire =
        serde_json::from_value(value).map_err(|error| {
            format!(
                "provider usage refresh reservation is not valid JSON: {error}"
            )
        })?;
    validate_reservation(&reservation)?;
    if reservation_key(
        &reservation.provider,
        &reservation.context_id,
        reservation.account_generation,
    ) != key
    {
        return Err(
            "provider usage refresh reservation key does not match record"
                .to_string(),
        );
    }
    if now >= reservation.expires_at {
        Ok(None)
    } else {
        Ok(Some(reservation))
    }
}

fn validate_reservation_request(
    request: ProviderUsageRefreshReservationRequestWire,
) -> Result<ProviderUsageRefreshReservationRequestWire, ProviderUsageStoreError>
{
    let provider =
        validate_ident("provider", &request.provider, super::MAX_PROVIDER_LEN)?;
    let context_id =
        validate_ident("context_id", &request.context_id, MAX_CONTEXT_LEN)?;
    let operation_id =
        validate_ident("operation_id", &request.operation_id, MAX_KEY_LEN)?;
    if !request.ttl_seconds.is_finite()
        || request.ttl_seconds <= 0.0
        || request.ttl_seconds > MAX_RESERVATION_TTL_SECONDS
    {
        return Err(ProviderUsageStoreError::Validation(format!(
            "ttl_seconds must be finite and in (0, {MAX_RESERVATION_TTL_SECONDS}]"
        )));
    }
    Ok(ProviderUsageRefreshReservationRequestWire {
        provider,
        context_id,
        account_generation: request.account_generation,
        operation_id,
        ttl_seconds: request.ttl_seconds,
    })
}

fn validate_reservation(
    reservation: &ProviderUsageRefreshReservationWire,
) -> Result<(), String> {
    if reservation.version != PROVIDER_USAGE_STORE_SCHEMA_VERSION {
        return Err(format!(
            "reservation version must be {}, got {}",
            PROVIDER_USAGE_STORE_SCHEMA_VERSION, reservation.version
        ));
    }
    validate_ident(
        "reservation provider",
        &reservation.provider,
        super::MAX_PROVIDER_LEN,
    )
    .map_err(|error| error.to_string())?;
    validate_ident(
        "reservation context_id",
        &reservation.context_id,
        MAX_CONTEXT_LEN,
    )
    .map_err(|error| error.to_string())?;
    validate_ident(
        "reservation operation_id",
        &reservation.operation_id,
        MAX_KEY_LEN,
    )
    .map_err(|error| error.to_string())?;
    validate_ident("reservation lease_id", &reservation.lease_id, MAX_KEY_LEN)
        .map_err(|error| error.to_string())?;
    if !reservation.reserved_at.is_finite()
        || reservation.reserved_at <= 0.0
        || !reservation.expires_at.is_finite()
        || reservation.expires_at <= reservation.reserved_at
    {
        return Err(
            "reservation timestamps must be finite and ordered".to_string()
        );
    }
    Ok(())
}

fn prune_expired_reservations(
    reservations: &mut BTreeMap<String, ProviderUsageRefreshReservationWire>,
    now: f64,
) {
    reservations.retain(|_, reservation| now < reservation.expires_at);
}

/// Whether a schedule row is at the provider record's generation.
///
/// A schedule keyed at `(provider, generation, context_id)` is superseded
/// when the provider record for the same `(provider, context_id)` has moved
/// to a newer `account_generation`. Superseded rows are dropped on write.
fn schedule_is_current_generation(
    providers: &BTreeMap<String, ProviderUsageStoredProviderWire>,
    schedule: &ProviderUsageRefreshScheduleWire,
) -> bool {
    providers
        .get(&schedule.provider)
        .filter(|record| record.context_id == schedule.context_id)
        .is_none_or(|record| {
            record.account_generation <= schedule.account_generation
        })
}

fn reservation_key(
    provider: &str,
    context_id: &str,
    account_generation: u64,
) -> String {
    format!(
        "{provider}{RESERVATION_KEY_SEPARATOR}{account_generation}{RESERVATION_KEY_SEPARATOR}{context_id}"
    )
}

fn take_schedule(
    state: &mut DecodedUsageState,
    provider: &str,
    context_id: &str,
    account_generation: u64,
) -> ProviderUsageRefreshScheduleWire {
    let key = reservation_key(provider, context_id, account_generation);
    state.schedules.remove(&key).unwrap_or_else(|| {
        empty_refresh_schedule(provider, context_id, account_generation)
    })
}

fn due_outcome_from_state(
    state: &DecodedUsageState,
    request: &ProviderUsageRefreshDueRequestWire,
    now: f64,
) -> ProviderUsageRefreshDueOutcomeWire {
    let key = reservation_key(
        &request.provider,
        &request.context_id,
        request.account_generation,
    );
    let schedule = state.schedules.get(&key);
    let record = state.providers.get(&request.provider).filter(|row| {
        row.context_id == request.context_id
            && row.account_generation == request.account_generation
    });
    let last_full = record.and_then(|row| row.last_full_observation_at);
    let reset_passed = record.is_some_and(|row| {
        row.windows.values().any(|stored| {
            stored.window.resets_at.is_some_and(|reset| reset <= now)
        })
    });
    let decision = if request.adaptive {
        let windows = record
            .map(|row| {
                row.windows
                    .values()
                    .map(|stored| HotWindowView {
                        used_percent: stored.window.used_percent,
                        resets_at: stored.window.resets_at,
                        received_at: stored.received_at,
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        evaluate_adaptive_refresh_due(
            now,
            request,
            schedule,
            last_full,
            reset_passed,
            &windows,
        )
    } else {
        evaluate_refresh_due(
            now,
            request.cadence_seconds,
            request.explicit,
            schedule,
            last_full,
            reset_passed,
        )
    };
    ProviderUsageRefreshDueOutcomeWire {
        version: PROVIDER_USAGE_STORE_SCHEMA_VERSION,
        due: decision.due,
        reason: decision.reason.to_string(),
        due_at: decision.next_at,
    }
}

fn validate_due_request(
    request: ProviderUsageRefreshDueRequestWire,
) -> Result<ProviderUsageRefreshDueRequestWire, ProviderUsageStoreError> {
    let provider =
        validate_ident("provider", &request.provider, super::MAX_PROVIDER_LEN)?;
    let context_id =
        validate_ident("context_id", &request.context_id, MAX_CONTEXT_LEN)?;
    let cadence_seconds = validate_refresh_cadence(request.cadence_seconds)
        .map_err(ProviderUsageStoreError::Validation)?;
    let adaptive = validate_admission_fields(
        request.adaptive,
        request.min_interval_seconds,
        request.cli_fingerprint,
        request.active_cadence_seconds,
        request.warn_percent,
    )?;
    Ok(ProviderUsageRefreshDueRequestWire {
        provider,
        context_id,
        account_generation: request.account_generation,
        cadence_seconds,
        explicit: request.explicit,
        adaptive: adaptive.0,
        min_interval_seconds: adaptive.1,
        cli_fingerprint: adaptive.2,
        active_cadence_seconds: adaptive.3,
        warn_percent: adaptive.4,
    })
}

/// Validate the opt-in adaptive admission fields shared by due and admit.
#[allow(clippy::type_complexity)]
fn validate_admission_fields(
    adaptive: bool,
    min_interval_seconds: Option<f64>,
    cli_fingerprint: Option<String>,
    active_cadence_seconds: Option<f64>,
    warn_percent: Option<f64>,
) -> Result<
    (bool, Option<f64>, Option<String>, Option<f64>, Option<f64>),
    ProviderUsageStoreError,
> {
    let min_interval_seconds = match min_interval_seconds {
        Some(value) => Some(validate_probe_floor(value)?),
        None => None,
    };
    let cli_fingerprint = match cli_fingerprint {
        Some(value) => Some(validate_cli_fingerprint(&value)?),
        None => None,
    };
    let active_cadence_seconds = match active_cadence_seconds {
        Some(value) => Some(validate_active_cadence(value)?),
        None => None,
    };
    let warn_percent = match warn_percent {
        Some(value) => Some(validate_hot_warn_percent(value)?),
        None => None,
    };
    Ok((
        adaptive,
        min_interval_seconds,
        cli_fingerprint,
        active_cadence_seconds,
        warn_percent,
    ))
}

fn validate_admit_request(
    request: ProviderUsageRefreshAdmitRequestWire,
) -> Result<ProviderUsageRefreshAdmitRequestWire, ProviderUsageStoreError> {
    let reservation = validate_reservation_request(
        ProviderUsageRefreshReservationRequestWire {
            provider: request.provider,
            context_id: request.context_id,
            account_generation: request.account_generation,
            operation_id: request.operation_id,
            ttl_seconds: request.ttl_seconds,
        },
    )?;
    let cadence_seconds = validate_refresh_cadence(request.cadence_seconds)
        .map_err(ProviderUsageStoreError::Validation)?;
    let adaptive = validate_admission_fields(
        request.adaptive,
        request.min_interval_seconds,
        request.cli_fingerprint,
        request.active_cadence_seconds,
        request.warn_percent,
    )?;
    Ok(ProviderUsageRefreshAdmitRequestWire {
        provider: reservation.provider,
        context_id: reservation.context_id,
        account_generation: reservation.account_generation,
        operation_id: reservation.operation_id,
        ttl_seconds: reservation.ttl_seconds,
        cadence_seconds,
        explicit: request.explicit,
        adaptive: adaptive.0,
        min_interval_seconds: adaptive.1,
        cli_fingerprint: adaptive.2,
        active_cadence_seconds: adaptive.3,
        warn_percent: adaptive.4,
    })
}

fn validate_mark_due_request(
    request: ProviderUsageRefreshMarkDueRequestWire,
) -> Result<ProviderUsageRefreshMarkDueRequestWire, ProviderUsageStoreError> {
    let provider =
        validate_ident("provider", &request.provider, super::MAX_PROVIDER_LEN)?;
    let context_id =
        validate_ident("context_id", &request.context_id, MAX_CONTEXT_LEN)?;
    let reason = validate_ident("due reason", &request.reason, MAX_KEY_LEN)?;
    if let Some(due_at) = request.due_at {
        if !due_at.is_finite() || due_at <= 0.0 {
            return Err(ProviderUsageStoreError::Validation(
                "due_at must be a finite positive timestamp".to_string(),
            ));
        }
    }
    Ok(ProviderUsageRefreshMarkDueRequestWire {
        provider,
        context_id,
        account_generation: request.account_generation,
        reason,
        due_at: request.due_at,
    })
}

fn validate_attempt_request(
    request: ProviderUsageRefreshAttemptWire,
) -> Result<ProviderUsageRefreshAttemptWire, ProviderUsageStoreError> {
    let provider =
        validate_ident("provider", &request.provider, super::MAX_PROVIDER_LEN)?;
    let context_id =
        validate_ident("context_id", &request.context_id, MAX_CONTEXT_LEN)?;
    let outcome = validate_ident("outcome", &request.outcome, MAX_KEY_LEN)?;
    let cadence_seconds = validate_refresh_cadence(request.cadence_seconds)
        .map_err(ProviderUsageStoreError::Validation)?;
    if let Some(retry_after) = request.retry_after_seconds {
        if !retry_after.is_finite() || retry_after < 0.0 {
            return Err(ProviderUsageStoreError::Validation(
                "retry_after_seconds must be a finite nonnegative number"
                    .to_string(),
            ));
        }
    }
    let min_interval_seconds = match request.min_interval_seconds {
        Some(value) => Some(validate_probe_floor(value)?),
        None => None,
    };
    let cli_fingerprint = match request.cli_fingerprint {
        Some(value) => Some(validate_cli_fingerprint(&value)?),
        None => None,
    };
    Ok(ProviderUsageRefreshAttemptWire {
        provider,
        context_id,
        account_generation: request.account_generation,
        outcome,
        retry_after_seconds: request.retry_after_seconds,
        cadence_seconds,
        reason_code: request.reason_code,
        min_interval_seconds,
        cli_fingerprint,
        adaptive: request.adaptive,
    })
}

fn store_diagnostic(
    provider: Option<String>,
    message: String,
) -> ProviderUsageStoreDiagnosticWire {
    let message = sanitize_diagnostic(&message)
        .unwrap_or_else(|| "provider usage store is corrupt".to_string());
    let message = if message.len() > MAX_DIAGNOSTIC_LEN {
        message[..MAX_DIAGNOSTIC_LEN].to_string()
    } else {
        message
    };
    ProviderUsageStoreDiagnosticWire { provider, message }
}

fn with_usage_lock<T>(
    sase_home: &Path,
    mode: LockMode,
    operation_name: &str,
    operation: impl FnOnce() -> Result<T, ProviderUsageStoreError>,
) -> Result<T, ProviderUsageStoreError> {
    fs::create_dir_all(sase_home)?;
    restrict_dir(sase_home)?;
    let lock_path = sase_home.join(PROVIDER_USAGE_LOCK_FILENAME);
    let lock = acquire_store_lock(
        &lock_path,
        &holder_path_for(&lock_path),
        mode,
        timeout_from_env(LOCK_TIMEOUT_ENV, LOCK_TIMEOUT_DEFAULT),
        operation_name,
    )
    .map_err(lock_error_to_usage)?;
    let result = operation();
    let unlock = lock.release();
    match (result, unlock) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error.into()),
    }
}

fn lock_error_to_usage(error: StoreLockError) -> ProviderUsageStoreError {
    match error {
        StoreLockError::Timeout {
            mode,
            lock_path,
            waited_ms,
            holder,
        } => ProviderUsageStoreError::LockTimeout(format!(
            "mode={mode} path={} waited_ms={waited_ms} holder={}",
            lock_path.display(),
            holder
                .map(|value| value.to_string())
                .unwrap_or_else(|| "unknown".to_string())
        )),
        StoreLockError::Open { source, .. }
        | StoreLockError::Acquire { source, .. } => source.into(),
    }
}

fn restrict_dir(path: &Path) -> Result<(), ProviderUsageStoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn restrict_file(path: &Path) -> Result<(), ProviderUsageStoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

fn temp_path_for(path: &Path) -> PathBuf {
    let filename = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or(PROVIDER_USAGE_STATE_FILENAME);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    path.with_file_name(format!(".{filename}.{}.{}.tmp", process::id(), nanos))
}

fn reap_stale_temp_siblings(path: &Path, now: SystemTime) {
    let Some(parent) = path.parent() else {
        return;
    };
    let filename = path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or(PROVIDER_USAGE_STATE_FILENAME);
    let prefix = format!(".{filename}.");
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.starts_with(&prefix)
            || !name.ends_with(".tmp")
            || name.len() <= prefix.len() + ".tmp".len()
        {
            continue;
        }
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if !file_type.is_file() {
            continue;
        }
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        let Ok(modified) = metadata.modified() else {
            continue;
        };
        let Ok(age) = now.duration_since(modified) else {
            continue;
        };
        if age > STALE_TEMP_MAX_AGE {
            let _ = fs::remove_file(entry.path());
        }
    }
}

fn generate_lease_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    format!("usage-refresh-{}-{nanos}", process::id())
}
