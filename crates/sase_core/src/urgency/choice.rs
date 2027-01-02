//! The profile that a person picked on this machine.
//!
//! The store is independent of configuration, like
//! [`crate::runner_limit_override`]. Every operation takes the SASE home and
//! the clock, so callers can honor `$SASE_HOME` and tests stay deterministic.

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};
use tempfile::NamedTempFile;
use thiserror::Error;

use super::config::UrgencyTableWire;
use super::schedule::{next_scheduled_change, UrgencyScheduleError};

pub const URGENCY_CHOICE_WIRE_SCHEMA_VERSION: u32 = 1;
pub const URGENCY_CHOICE_STATE_FILENAME: &str = "urgency_profile_choice.json";
const URGENCY_CHOICE_LOCK_FILENAME: &str = "urgency_profile_choice.lock";
const LOCK_TIMEOUT: Duration = Duration::from_millis(250);
const LOCK_RETRY_DELAY: Duration = Duration::from_millis(5);

/// The saved choice, as frontends see it and as the file holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyChoiceWire {
    pub version: u32,
    pub profile: String,
    pub created_at: f64,
    /// Absent for a pinned choice, and when no schedule could end it.
    pub expires_at: Option<f64>,
    /// The person asked for a choice that only they end.
    pub pinned: bool,
    pub source: String,
}

/// Input to [`set_urgency_choice`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyChoiceRequestWire {
    pub table: UrgencyTableWire,
    pub profile: String,
    /// End at this Unix timestamp instead of at the next scheduled change.
    #[serde(default)]
    pub until: Option<f64>,
    #[serde(default)]
    pub pinned: bool,
    pub timezone: String,
    pub source: String,
    pub now: f64,
}

#[derive(Debug, Error)]
pub enum UrgencyChoiceError {
    #[error("{0}")]
    Validation(String),
    #[error("timed out waiting for the urgency profile state lock")]
    LockTimeout,
    #[error("urgency profile state I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("urgency profile state serialization failed: {0}")]
    Json(#[from] serde_json::Error),
}

impl From<UrgencyScheduleError> for UrgencyChoiceError {
    fn from(error: UrgencyScheduleError) -> Self {
        Self::Validation(error.to_string())
    }
}

pub fn urgency_choice_state_path(sase_home: &Path) -> PathBuf {
    sase_home.join(URGENCY_CHOICE_STATE_FILENAME)
}

fn urgency_choice_lock_path(sase_home: &Path) -> PathBuf {
    sase_home.join(URGENCY_CHOICE_LOCK_FILENAME)
}

/// Read the choice, and remove one that is malformed or over.
///
/// A choice of a profile that no longer exists stays, because only the
/// configuration can tell. [`super::pick_urgency_profile`] ignores it.
pub fn get_urgency_choice(
    sase_home: &Path,
    now: f64,
) -> Result<Option<UrgencyChoiceWire>, UrgencyChoiceError> {
    validate_now(now)?;
    with_lock(sase_home, || {
        let path = urgency_choice_state_path(sase_home);
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(None)
            }
            Err(error) => return Err(error.into()),
        };
        let choice = serde_json::from_slice::<UrgencyChoiceWire>(&bytes)
            .ok()
            .filter(is_valid_choice)
            .filter(|choice| choice.expires_at.is_none_or(|end| now < end));
        if choice.is_none() {
            remove_state(&path)?;
        }
        Ok(choice)
    })
}

/// Use a profile until the schedule next picks another one, until a given
/// time, or until it is changed by hand when `pinned`.
pub fn set_urgency_choice(
    sase_home: &Path,
    request: &UrgencyChoiceRequestWire,
) -> Result<UrgencyChoiceWire, UrgencyChoiceError> {
    let now = request.now;
    validate_now(now)?;
    let invalid = |message: String| UrgencyChoiceError::Validation(message);
    if request.source.trim().is_empty() {
        return Err(invalid("source must be non-empty".to_string()));
    }
    if request.table.profile(&request.profile).is_none() {
        let names: Vec<&str> = request
            .table
            .profiles
            .iter()
            .map(|profile| profile.name.as_str())
            .collect();
        return Err(invalid(if names.is_empty() {
            "No urgency profiles are configured. Add them under urgency.profiles."
                .to_string()
        } else {
            format!(
                "There is no urgency profile {}. Use one of: {}.",
                request.profile,
                names.join(", ")
            )
        }));
    }
    let expires_at = match (request.pinned, request.until) {
        (true, Some(_)) => return Err(invalid(
            "A pinned profile has no end, so give a time or pin it, not both."
                .to_string(),
        )),
        (true, None) => None,
        (false, Some(until)) if until.is_finite() && until > now => Some(until),
        (false, Some(_)) => {
            return Err(invalid("The end must be in the future.".to_string()))
        }
        (false, None) => {
            next_scheduled_change(&request.table, &request.timezone, now)?
        }
    };
    let choice = UrgencyChoiceWire {
        version: URGENCY_CHOICE_WIRE_SCHEMA_VERSION,
        profile: request.profile.clone(),
        created_at: now,
        expires_at,
        pinned: request.pinned,
        source: request.source.trim().to_string(),
    };
    with_lock(sase_home, || {
        write_choice_atomic(sase_home, &choice)?;
        Ok(choice.clone())
    })
}

/// Follow the schedule again. Returns whether there was a choice to remove.
pub fn clear_urgency_choice(
    sase_home: &Path,
) -> Result<bool, UrgencyChoiceError> {
    with_lock(sase_home, || {
        remove_state(&urgency_choice_state_path(sase_home))
    })
}

fn validate_now(now: f64) -> Result<(), UrgencyChoiceError> {
    if !now.is_finite() || now <= 0.0 {
        return Err(UrgencyChoiceError::Validation(
            "current timestamp must be finite and positive".to_string(),
        ));
    }
    Ok(())
}

fn is_valid_choice(choice: &UrgencyChoiceWire) -> bool {
    choice.version == URGENCY_CHOICE_WIRE_SCHEMA_VERSION
        && !choice.profile.trim().is_empty()
        && choice.created_at.is_finite()
        && choice.created_at > 0.0
        && choice.expires_at.is_none_or(|end| {
            !choice.pinned && end.is_finite() && end > choice.created_at
        })
        && !choice.source.trim().is_empty()
}

fn write_choice_atomic(
    sase_home: &Path,
    choice: &UrgencyChoiceWire,
) -> Result<(), UrgencyChoiceError> {
    let mut temporary = NamedTempFile::new_in(sase_home)?;
    serde_json::to_writer_pretty(&mut temporary, choice)?;
    temporary.write_all(b"\n")?;
    temporary.flush()?;
    temporary.as_file().sync_all()?;
    temporary
        .persist(urgency_choice_state_path(sase_home))
        .map_err(|error| error.error)?;
    Ok(())
}

fn remove_state(path: &Path) -> Result<bool, UrgencyChoiceError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn with_lock<T>(
    sase_home: &Path,
    operation: impl FnOnce() -> Result<T, UrgencyChoiceError>,
) -> Result<T, UrgencyChoiceError> {
    fs::create_dir_all(sase_home)?;
    let lock = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(urgency_choice_lock_path(sase_home))?;
    let started = Instant::now();
    loop {
        match FileExt::try_lock_exclusive(&lock) {
            Ok(()) => break,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                if started.elapsed() >= LOCK_TIMEOUT {
                    return Err(UrgencyChoiceError::LockTimeout);
                }
                thread::sleep(LOCK_RETRY_DELAY);
            }
            Err(error) => return Err(error.into()),
        }
    }
    let result = operation();
    FileExt::unlock(&lock)?;
    result
}
