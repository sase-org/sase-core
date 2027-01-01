//! Order-independent merges for signals and session records.
//!
//! Each merge is commutative, associative and idempotent, so concurrent,
//! repeated and out-of-order updates all settle on the same value.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, SecondsFormat, Utc};

use super::super::touch_index::instant_or_min;
use super::super::wire::BeadError;
use super::wire::{
    BeadChangeEventSetWire, BeadChangeSignalEventWire, BeadChangeSignalWire,
    BeadSessionRecordUpdateWire, BeadSessionRecordWire,
    CHANGE_LEDGER_WIRE_SCHEMA_VERSION, CHANGE_SIGNAL_EVENT_LIMIT,
};

const MAX_EVENT_ID_CHARS: usize = 1024;
const MAX_NAME_CHARS: usize = 64;
const MAX_ACTOR_CHARS: usize = 256;

pub(super) fn empty_signal(bead_id: &str) -> BeadChangeSignalWire {
    BeadChangeSignalWire {
        schema_version: CHANGE_LEDGER_WIRE_SCHEMA_VERSION,
        bead_id: bead_id.to_string(),
        truncated: false,
        events: Vec::new(),
    }
}

pub(super) fn empty_record(
    session_id: &str,
    bead_id: &str,
) -> BeadSessionRecordWire {
    BeadSessionRecordWire {
        schema_version: CHANGE_LEDGER_WIRE_SCHEMA_VERSION,
        session_id: session_id.to_string(),
        bead_id: bead_id.to_string(),
        role: None,
        role_at: None,
        baseline: None,
        shown: BTreeMap::new(),
        read: BTreeMap::new(),
        written: BTreeMap::new(),
        cutoff: None,
        cutoff_cleared_at: None,
    }
}

/// Add `events` to `signal`, keeping the latest [`CHANGE_SIGNAL_EVENT_LIMIT`].
pub(super) fn merge_signal(
    signal: &BeadChangeSignalWire,
    events: &[BeadChangeSignalEventWire],
) -> Result<BeadChangeSignalWire, BeadError> {
    let mut by_id: BTreeMap<String, BeadChangeSignalEventWire> = signal
        .events
        .iter()
        .map(|event| (event.event_id.clone(), event.clone()))
        .collect();
    for event in events {
        let event = normalized_event(event)?;
        // One ID always names one event, but writers may resolve its origin
        // differently. Pick the same one whichever arrives first.
        by_id
            .entry(event.event_id.clone())
            .and_modify(|kept| {
                if event > *kept {
                    *kept = event.clone();
                }
            })
            .or_insert(event);
    }
    let mut merged: Vec<_> = by_id.into_values().collect();
    merged.sort_by_cached_key(|event| {
        (instant_or_min(&event.timestamp), event.event_id.clone())
    });
    let dropped = merged.len().saturating_sub(CHANGE_SIGNAL_EVENT_LIMIT);
    merged.drain(..dropped);
    Ok(BeadChangeSignalWire {
        truncated: signal.truncated || dropped > 0,
        events: merged,
        ..empty_signal(&signal.bead_id)
    })
}

/// Apply one update to `record`.
pub(super) fn merge_record(
    record: &BeadSessionRecordWire,
    update: &BeadSessionRecordUpdateWire,
) -> Result<BeadSessionRecordWire, BeadError> {
    if update.clear_cutoff && update.cutoff_event_ids.is_some() {
        return Err(BeadError::validation(
            "a bead session update cannot both save and clear the cutoff",
        ));
    }
    let at = normalized_time(&update.at)?;
    let mut merged = record.clone();
    if update.role.is_some() {
        // A record without a time predates it, so any dated role is later.
        (merged.role_at, merged.role) = (merged.role_at.take(), merged.role)
            .max((Some(at.clone()), update.role));
    }
    if let Some(ids) = &update.baseline_event_ids {
        let seed = event_set(&at, ids)?;
        merged.baseline = Some(match merged.baseline.take() {
            Some(kept) => join_sets(kept, seed, Ordering::Less),
            None => seed,
        });
    }
    record_first_times(&mut merged.shown, &update.shown_event_ids, &at)?;
    record_first_times(&mut merged.read, &update.read_event_ids, &at)?;
    record_first_times(&mut merged.written, &update.written_event_ids, &at)?;
    if let Some(ids) = &update.cutoff_event_ids {
        let cutoff = event_set(&at, ids)?;
        merged.cutoff = Some(match merged.cutoff.take() {
            Some(kept) => join_sets(kept, cutoff, Ordering::Greater),
            None => cutoff,
        });
    }
    if update.clear_cutoff {
        merged.cutoff_cleared_at = merged.cutoff_cleared_at.max(Some(at));
    }
    let cleared_at = merged.cutoff_cleared_at.as_deref();
    merged.cutoff = merged
        .cutoff
        .filter(|cutoff| cleared_at.is_none_or(|at| cutoff.at.as_str() > at));
    Ok(merged)
}

/// Keep the set whose time compares as `wanted`. Equal times are unioned.
fn join_sets(
    mut kept: BeadChangeEventSetWire,
    incoming: BeadChangeEventSetWire,
    wanted: Ordering,
) -> BeadChangeEventSetWire {
    match incoming.at.cmp(&kept.at) {
        Ordering::Equal => {
            kept.event_ids.extend(incoming.event_ids);
            kept
        }
        order if order == wanted => incoming,
        _ => kept,
    }
}

fn event_set(
    at: &str,
    ids: &[String],
) -> Result<BeadChangeEventSetWire, BeadError> {
    for id in ids {
        validate_event_id(id)?;
    }
    Ok(BeadChangeEventSetWire {
        at: at.to_string(),
        event_ids: ids.iter().cloned().collect::<BTreeSet<_>>(),
    })
}

fn record_first_times(
    times: &mut BTreeMap<String, String>,
    ids: &[String],
    at: &str,
) -> Result<(), BeadError> {
    for id in ids {
        validate_event_id(id)?;
        times
            .entry(id.clone())
            .and_modify(|first| {
                if at < first.as_str() {
                    *first = at.to_string();
                }
            })
            .or_insert_with(|| at.to_string());
    }
    Ok(())
}

/// Render a time in UTC at a fixed width, so text order is time order.
fn normalized_time(at: &str) -> Result<String, BeadError> {
    DateTime::parse_from_rfc3339(at.trim())
        .map(|at| {
            at.with_timezone(&Utc)
                .to_rfc3339_opts(SecondsFormat::Micros, true)
        })
        .map_err(|error| {
            BeadError::validation(format!(
                "bead session update time {at:?} is not RFC 3339: {error}"
            ))
        })
}

/// Check that an event carries names and never prose.
fn normalized_event(
    event: &BeadChangeSignalEventWire,
) -> Result<BeadChangeSignalEventWire, BeadError> {
    validate_event_id(&event.event_id)?;
    validate_name("kind", &event.kind)?;
    validate_name("origin", &event.origin)?;
    for field in &event.fields {
        validate_name("field", field)?;
    }
    if event.actor.chars().count() > MAX_ACTOR_CHARS
        || event.actor.chars().any(char::is_control)
    {
        return Err(BeadError::validation(
            "bead change signal actor is not a name",
        ));
    }
    // Imported events may carry an older time format. Those sort first rather
    // than keeping the bead's other changes from being published.
    let is_time_char = |c: char| {
        c.is_ascii_digit()
            || matches!(c, 'T' | 'Z' | ':' | '-' | '+' | '.' | ' ')
    };
    if event.timestamp.len() > MAX_NAME_CHARS
        || !event.timestamp.chars().all(is_time_char)
    {
        return Err(BeadError::validation(
            "bead change signal timestamp is not a time",
        ));
    }
    let mut event = event.clone();
    event.fields.sort();
    event.fields.dedup();
    Ok(event)
}

fn validate_event_id(event_id: &str) -> Result<(), BeadError> {
    if event_id.is_empty()
        || event_id.chars().count() > MAX_EVENT_ID_CHARS
        || event_id
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(BeadError::validation(
            "bead change ledger event_id is not usable",
        ));
    }
    Ok(())
}

/// The message leaves the value out, because it may be the text of a note.
fn validate_name(label: &str, value: &str) -> Result<(), BeadError> {
    let is_name_char =
        |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.');
    if value.is_empty()
        || value.len() > MAX_NAME_CHARS
        || !value.chars().all(is_name_char)
    {
        return Err(BeadError::validation(format!(
            "bead change signal {label} is not a plain name"
        )));
    }
    Ok(())
}
