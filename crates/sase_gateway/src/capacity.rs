//! Reads the machine capacity files that the SASE scheduler publishes: the
//! current reading and the recorded daily totals.
//!
//! SASE alone decides what capacity means. The gateway only checks that a file
//! is one it understands and replaces the publisher's timestamp with an age,
//! so readers never compare clocks across machines.

use std::fs::{self, File};
use std::io::Read;
use std::path::Path;

use serde::de::DeserializeOwned;
use serde::Deserialize;
use serde_json::Number;
use thiserror::Error;

use crate::wire::{
    MachineCapacityDayWire, MachineCapacityDaysResponseWire,
    MachineCapacityResponseWire, MachineCapacityWarningWire,
};

pub const MACHINE_CAPACITY_FILE: &str = "machine_capacity.json";
pub const MACHINE_CAPACITY_SCHEMA_VERSION: u32 = 1;
pub const MACHINE_CAPACITY_MAX_BYTES: u64 = 64 * 1024;
pub const MACHINE_CAPACITY_DAYS_FILE: &str = "machine_capacity_days.json";
pub const MACHINE_CAPACITY_DAYS_SCHEMA_VERSION: u32 = 1;

/// How far ahead of this clock `computed_at` may be and still count as "just
/// now". Beyond it the clock moved back and the file's age is unknowable, so
/// a dead publisher's last reading must not pass for a fresh one.
const MAX_FUTURE_SKEW_SECONDS: f64 = 60.0;

#[derive(Debug, Error)]
pub enum MachineCapacityError {
    #[error("capacity file could not be read: {0}")]
    Io(#[from] std::io::Error),
    #[error("capacity file is not a regular file")]
    NotAFile,
    #[error("capacity file is larger than {MACHINE_CAPACITY_MAX_BYTES} bytes")]
    TooLarge,
    #[error("capacity file is not valid: {0}")]
    Json(#[from] serde_json::Error),
    #[error("capacity file has unsupported schema_version {0}")]
    SchemaVersion(u32),
    #[error("capacity file was computed in the future")]
    FutureTimestamp,
}

#[derive(Debug, Deserialize)]
struct MachineCapacityFile {
    schema_version: u32,
    computed_at: f64,
    state: String,
    used: Option<Number>,
    limit: Option<Number>,
    free: Option<Number>,
    room: Option<u64>,
    queued: Option<u64>,
    summary: String,
    #[serde(default)]
    warnings: Vec<MachineCapacityWarningWire>,
}

#[derive(Debug, Deserialize)]
struct MachineCapacityDaysFile {
    schema_version: u32,
    computed_at: f64,
    timezone: String,
    days: Vec<MachineCapacityDayWire>,
}

/// Read `<sase_home>/machine_capacity.json`, whatever its age.
pub fn read_machine_capacity(
    sase_home: &Path,
    now_unix: f64,
) -> Result<MachineCapacityResponseWire, MachineCapacityError> {
    let file: MachineCapacityFile =
        read_published_file(&sase_home.join(MACHINE_CAPACITY_FILE))?;
    if file.schema_version != MACHINE_CAPACITY_SCHEMA_VERSION {
        return Err(MachineCapacityError::SchemaVersion(file.schema_version));
    }
    Ok(MachineCapacityResponseWire {
        schema_version: file.schema_version,
        age_seconds: age_seconds(file.computed_at, now_unix)?,
        state: file.state,
        used: file.used,
        limit: file.limit,
        free: file.free,
        room: file.room,
        queued: file.queued,
        summary: file.summary,
        warnings: file.warnings,
    })
}

/// Read `<sase_home>/machine_capacity_days.json`, whatever its age.
pub fn read_machine_capacity_days(
    sase_home: &Path,
    now_unix: f64,
) -> Result<MachineCapacityDaysResponseWire, MachineCapacityError> {
    let file: MachineCapacityDaysFile =
        read_published_file(&sase_home.join(MACHINE_CAPACITY_DAYS_FILE))?;
    if file.schema_version != MACHINE_CAPACITY_DAYS_SCHEMA_VERSION {
        return Err(MachineCapacityError::SchemaVersion(file.schema_version));
    }
    Ok(MachineCapacityDaysResponseWire {
        schema_version: file.schema_version,
        age_seconds: age_seconds(file.computed_at, now_unix)?,
        timezone: file.timezone,
        days: file.days,
    })
}

/// Parse a published JSON file of at most [`MACHINE_CAPACITY_MAX_BYTES`].
fn read_published_file<T: DeserializeOwned>(
    path: &Path,
) -> Result<T, MachineCapacityError> {
    // Checked before opening, because opening a FIFO would block.
    if !fs::metadata(path)?.is_file() {
        return Err(MachineCapacityError::NotAFile);
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MACHINE_CAPACITY_MAX_BYTES + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MACHINE_CAPACITY_MAX_BYTES {
        return Err(MachineCapacityError::TooLarge);
    }
    Ok(serde_json::from_slice(&bytes)?)
}

fn age_seconds(
    computed_at: f64,
    now_unix: f64,
) -> Result<f64, MachineCapacityError> {
    let age_seconds = now_unix - computed_at;
    if age_seconds < -MAX_FUTURE_SKEW_SECONDS {
        return Err(MachineCapacityError::FutureTimestamp);
    }
    Ok(age_seconds.max(0.0))
}
