//! Standing-cause memory for axe error digests.
//!
//! An unchanged failure must page once instead of every hour. This module
//! keys causes by `(routine, job, signature)` and decides, from the prior
//! standing records and this interval's groups, whether at least one cause
//! is new (`open`) or every cause is already announced (`repeat`).
//!
//! A cause is standing when a prior record holds the same key, its
//! `last_seen` is within `quiet_gap_seconds` of the group's `first_ts`,
//! and (`reannounce_after_seconds == 0` or `now - announced_at` is still
//! under the re-announce window). Otherwise it is new.
//!
//! On `open`, every cause in the interval takes the caller-supplied new
//! `dedup_key` with `announced_at = now`. On `repeat`, `last_seen`
//! advances. Prior records not seen within `quiet_gap_seconds` are
//! dropped. All timestamp comparisons use parsed instants, never strings.
//!
//! This module performs no filesystem, clock, or process I/O.

use std::collections::{HashMap, HashSet};

use chrono::DateTime;

use super::wire::{
    AxeErrorDigestCauseKeyWire, AxeErrorDigestStandingRecordWire,
    AxeErrorDigestStandingRequestWire, AxeErrorDigestStandingResponseWire,
    AxeErrorWireError, AXE_ERROR_DIGEST_STANDING_ACTION_OPEN,
    AXE_ERROR_DIGEST_STANDING_ACTION_REPEAT, AXE_ERROR_WIRE_SCHEMA_VERSION,
};

type CauseKey = (String, String, String);

fn cause_key(routine: &str, job: &str, signature: &str) -> CauseKey {
    (routine.to_string(), job.to_string(), signature.to_string())
}

fn parse_instant(
    value: &str,
    path: &str,
) -> Result<DateTime<chrono::Utc>, AxeErrorWireError> {
    DateTime::parse_from_rfc3339(value)
        .map(|value| value.with_timezone(&chrono::Utc))
        .map_err(|_| {
            AxeErrorWireError::new(
                "invalid_request",
                path,
                format!("{path} must be a timezone-aware RFC-3339 timestamp"),
            )
        })
}

fn require_non_empty(value: &str, path: &str) -> Result<(), AxeErrorWireError> {
    if value.trim().is_empty() {
        return Err(AxeErrorWireError::new(
            "invalid_request",
            path,
            format!("{path} must not be empty"),
        ));
    }
    Ok(())
}

/// Decide whether one digest interval opens a fresh row or repeats.
///
/// This operation performs no filesystem, clock, or process I/O.
pub fn decide_axe_error_digest_standing(
    request: &AxeErrorDigestStandingRequestWire,
) -> Result<AxeErrorDigestStandingResponseWire, AxeErrorWireError> {
    if request.schema_version != AXE_ERROR_WIRE_SCHEMA_VERSION {
        return Err(AxeErrorWireError::new(
            "schema_version_mismatch",
            "$.schema_version",
            format!(
                "got {}, expected {AXE_ERROR_WIRE_SCHEMA_VERSION}",
                request.schema_version
            ),
        ));
    }
    if request.new_dedup_key.trim().is_empty() {
        return Err(AxeErrorWireError::new(
            "invalid_request",
            "$.new_dedup_key",
            "$.new_dedup_key must not be empty".to_string(),
        ));
    }
    let now = parse_instant(&request.now, "$.now")?;
    let quiet_gap =
        i64::try_from(request.quiet_gap_seconds).unwrap_or(i64::MAX);
    let reannounce =
        i64::try_from(request.reannounce_after_seconds).unwrap_or(i64::MAX);

    let mut prior_by_key: HashMap<CauseKey, &AxeErrorDigestStandingRecordWire> =
        HashMap::new();
    for record in &request.prior {
        let key = cause_key(&record.routine, &record.job, &record.signature);
        require_non_empty(&record.routine, "$.prior[].routine")?;
        require_non_empty(&record.job, "$.prior[].job")?;
        require_non_empty(&record.signature, "$.prior[].signature")?;
        require_non_empty(&record.dedup_key, "$.prior[].dedup_key")?;
        parse_instant(&record.first_seen, "$.prior[].first_seen")?;
        parse_instant(&record.last_seen, "$.prior[].last_seen")?;
        parse_instant(&record.announced_at, "$.prior[].announced_at")?;
        prior_by_key.entry(key).or_insert(record);
    }

    let mut new_causes: Vec<AxeErrorDigestCauseKeyWire> = Vec::new();
    let mut repeating: Vec<AxeErrorDigestCauseKeyWire> = Vec::new();
    let mut seen_keys: HashSet<CauseKey> = HashSet::new();

    for (index, group) in request.groups.iter().enumerate() {
        let base = format!("$.groups[{index}]");
        require_non_empty(&group.routine, &format!("{base}.routine"))?;
        require_non_empty(&group.job, &format!("{base}.job"))?;
        require_non_empty(&group.signature, &format!("{base}.signature"))?;
        let first_ts =
            parse_instant(&group.first_ts, &format!("{base}.first_ts"))?;
        parse_instant(&group.last_ts, &format!("{base}.last_ts"))?;
        let key = cause_key(&group.routine, &group.job, &group.signature);
        seen_keys.insert(key.clone());
        let key_wire = AxeErrorDigestCauseKeyWire {
            routine: group.routine.clone(),
            job: group.job.clone(),
            signature: group.signature.clone(),
        };
        match prior_by_key.get(&key) {
            None => new_causes.push(key_wire),
            Some(prior) => {
                let last_seen =
                    parse_instant(&prior.last_seen, "$.prior[].last_seen")?;
                let announced_at = parse_instant(
                    &prior.announced_at,
                    "$.prior[].announced_at",
                )?;
                let gap_seconds =
                    first_ts.signed_duration_since(last_seen).num_seconds();
                let age_seconds =
                    now.signed_duration_since(announced_at).num_seconds();
                let within_gap = gap_seconds <= quiet_gap;
                let within_reannounce =
                    reannounce == 0 || age_seconds < reannounce;
                if within_gap && within_reannounce {
                    repeating.push(key_wire);
                } else {
                    new_causes.push(key_wire);
                }
            }
        }
    }

    let action = if new_causes.is_empty() {
        AXE_ERROR_DIGEST_STANDING_ACTION_REPEAT.to_string()
    } else {
        AXE_ERROR_DIGEST_STANDING_ACTION_OPEN.to_string()
    };
    let is_open = action == AXE_ERROR_DIGEST_STANDING_ACTION_OPEN;

    let mut next_state: Vec<AxeErrorDigestStandingRecordWire> = Vec::new();
    for group in &request.groups {
        let key = cause_key(&group.routine, &group.job, &group.signature);
        if is_open {
            // On open, a repeating cause keeps its original first sighting;
            // a new cause starts at this interval.
            let is_repeating = repeating.iter().any(|item| {
                item.routine == group.routine
                    && item.job == group.job
                    && item.signature == group.signature
            });
            let first_seen = if is_repeating {
                prior_by_key
                    .get(&key)
                    .map(|record| record.first_seen.clone())
                    .unwrap_or_else(|| group.first_ts.clone())
            } else {
                group.first_ts.clone()
            };
            next_state.push(AxeErrorDigestStandingRecordWire {
                routine: group.routine.clone(),
                job: group.job.clone(),
                signature: group.signature.clone(),
                first_seen,
                last_seen: group.last_ts.clone(),
                announced_at: request.now.clone(),
                dedup_key: request.new_dedup_key.clone(),
            });
        } else {
            let prior = prior_by_key.get(&key).expect(
                "repeat implies every interval cause matched a prior record",
            );
            // Advance last_seen to the later of the stored and observed
            // instants so clock skew never moves memory backwards.
            let prior_last =
                parse_instant(&prior.last_seen, "$.prior[].last_seen")?;
            let observed_last =
                parse_instant(&group.last_ts, "$.groups[].last_ts")?;
            let last_seen = if observed_last >= prior_last {
                group.last_ts.clone()
            } else {
                prior.last_seen.clone()
            };
            next_state.push(AxeErrorDigestStandingRecordWire {
                routine: prior.routine.clone(),
                job: prior.job.clone(),
                signature: prior.signature.clone(),
                first_seen: prior.first_seen.clone(),
                last_seen,
                announced_at: prior.announced_at.clone(),
                dedup_key: prior.dedup_key.clone(),
            });
        }
    }

    // Retain prior causes absent from this interval while they are still
    // within the quiet gap of now; older memory is dropped.
    let mut dropped: Vec<AxeErrorDigestCauseKeyWire> = Vec::new();
    for record in &request.prior {
        let key = cause_key(&record.routine, &record.job, &record.signature);
        if seen_keys.contains(&key) {
            continue;
        }
        // De-duplicate prior keys: only the first record per key counts.
        if next_state.iter().any(|item| {
            item.routine == record.routine
                && item.job == record.job
                && item.signature == record.signature
        }) {
            continue;
        }
        let last_seen =
            parse_instant(&record.last_seen, "$.prior[].last_seen")?;
        let idle_seconds = now.signed_duration_since(last_seen).num_seconds();
        if idle_seconds <= quiet_gap {
            next_state.push((*record).clone());
        } else {
            dropped.push(AxeErrorDigestCauseKeyWire {
                routine: record.routine.clone(),
                job: record.job.clone(),
                signature: record.signature.clone(),
            });
        }
    }

    Ok(AxeErrorDigestStandingResponseWire {
        schema_version: AXE_ERROR_WIRE_SCHEMA_VERSION,
        action,
        new_causes,
        repeating,
        dropped,
        next_state,
    })
}
