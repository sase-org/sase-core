//! Move one project's recovery records to a new project key.
//!
//! A project's key comes from its `owner/repo`, so renaming the repository
//! changes the key while the stored records keep the old one. This operation
//! rewrites the activation and every claim under the new key and changes
//! nothing else: the cutoff, the generation, and each claim's owner, proc and
//! fingerprint identity are what keep an epic from being recovered twice.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use super::super::jsonl::write_file_atomic;
use super::super::mutation::{with_bead_mutation_lock, MutationLockWait};
use super::super::wire::BeadError;
use super::{
    activation_path, claim_path, claims_dir, default_schema_version,
    encode_json, recovery_claim_key, require_beads_dir, required_text,
    validate_activation, validate_claim, RecoveryActivationWire,
    RecoveryClaimWire, RECOVERY_WIRE_SCHEMA_VERSION,
};

/// Request to move every recovery record from one project key to another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryRekeyRequestWire {
    pub from_project_id: String,
    pub to_project_id: String,
}

/// Result of moving recovery records to a new project key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryRekeyResultWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    /// `rekeyed`, `unchanged`, or `refused`. A refusal wrote nothing.
    pub state: String,
    /// The activation as stored after the call, when it is readable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activation: Option<RecoveryActivationWire>,
    /// Source claims this call retired in favor of their new-key copy.
    #[serde(default)]
    pub claims_moved: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostic: Option<String>,
    #[serde(default)]
    pub lock_wait_ms: u64,
}

impl MutationLockWait for RecoveryRekeyResultWire {
    fn set_lock_wait_ms(&mut self, lock_wait_ms: u64) {
        self.lock_wait_ms = lock_wait_ms;
    }
}

/// Move the activation and all claims to `to_project_id`.
///
/// Every record is checked before the first write, and a refusal writes
/// nothing. An interrupted move leaves both keys' records behind; calling
/// again finishes it. An `Err` means an I/O failure, possibly part-way.
pub fn rekey_recovery_project(
    beads_dir: &Path,
    request: &RecoveryRekeyRequestWire,
) -> Result<RecoveryRekeyResultWire, BeadError> {
    require_beads_dir(beads_dir)?;
    if let Err(diagnostic) = validate_request(request) {
        return Ok(refused(None, diagnostic));
    }
    with_bead_mutation_lock(beads_dir, "recovery_rekey_project", || {
        rekey_locked(beads_dir, request, &mut || Ok(()))
    })
}

/// Claims of one key, by `(epic_id, close_token)`.
type ClaimsByEvent = BTreeMap<(String, String), RecoveryClaimWire>;

struct StoredRecords {
    activation: RecoveryActivationWire,
    /// Claims still under the old key.
    source: ClaimsByEvent,
    /// Claims already under the new key.
    target: ClaimsByEvent,
}

/// `after_step` runs after each write and each deletion, so tests can
/// interrupt the sequence at every point.
pub(super) fn rekey_locked(
    beads_dir: &Path,
    request: &RecoveryRekeyRequestWire,
    after_step: &mut dyn FnMut() -> Result<(), BeadError>,
) -> Result<RecoveryRekeyResultWire, BeadError> {
    let records = match read_records(beads_dir, request) {
        Ok(records) => records,
        Err(diagnostic) => return Ok(refused(None, diagnostic)),
    };
    let activation_moved =
        records.activation.project_id == request.to_project_id;
    if let Err(diagnostic) = check_pairs(&records, request, activation_moved) {
        return Ok(refused(Some(records.activation), diagnostic));
    }
    if activation_moved && records.source.is_empty() {
        return Ok(outcome("unchanged", Some(records.activation), 0, None));
    }

    let mut activation = records.activation;
    if !activation_moved {
        for (event, claim) in &records.source {
            if records.target.contains_key(event) {
                continue;
            }
            let moved = with_project(claim, &request.to_project_id);
            write_file_atomic(
                &claim_path(beads_dir, &key_of(&moved)),
                &encode_json(&moved)?,
            )?;
            after_step()?;
        }
        activation.project_id = request.to_project_id.clone();
        write_file_atomic(
            &activation_path(beads_dir),
            &encode_json(&activation)?,
        )?;
        after_step()?;
    }
    for claim in records.source.values() {
        fs::remove_file(claim_path(beads_dir, &key_of(claim)))?;
        after_step()?;
    }
    if let Ok(dir) = fs::File::open(claims_dir(beads_dir)) {
        let _ = dir.sync_all();
    }
    let moved = records.source.len() as u64;
    Ok(outcome("rekeyed", Some(activation), moved, None))
}

fn validate_request(request: &RecoveryRekeyRequestWire) -> Result<(), String> {
    required_text(&request.from_project_id, "from_project_id")?;
    required_text(&request.to_project_id, "to_project_id")?;
    if request.from_project_id == request.to_project_id {
        return Err("recovery from_project_id and to_project_id must differ"
            .to_string());
    }
    Ok(())
}

/// Read and validate every record under the key it is stored with.
fn read_records(
    beads_dir: &Path,
    request: &RecoveryRekeyRequestWire,
) -> Result<StoredRecords, String> {
    let bytes = match fs::read(activation_path(beads_dir)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(
                "recovery activation is absent; nothing to move".to_string()
            );
        }
        Err(error) => {
            return Err(format!("unreadable recovery activation: {error}"));
        }
    };
    let activation: RecoveryActivationWire = serde_json::from_slice(&bytes)
        .map_err(|error| format!("unreadable recovery activation: {error}"))?;
    validate_activation(&activation, &activation.project_id)?;
    require_known_project(&activation.project_id, request, "activation")?;

    let mut source = ClaimsByEvent::new();
    let mut target = ClaimsByEvent::new();
    let dir = claims_dir(beads_dir);
    let unreadable_dir =
        |error| format!("unreadable recovery claims directory: {error}");
    let entries = match fs::read_dir(&dir) {
        Ok(entries) => Some(entries),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(unreadable_dir(error)),
    };
    for entry in entries.into_iter().flatten() {
        let path = entry.map_err(unreadable_dir)?.path();
        let name = path
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        let Some(claim_key) = name.strip_suffix(".json") else {
            continue;
        };
        let claim = read_claim(&path, claim_key)
            .map_err(|error| format!("recovery claim {name}: {error}"))?;
        require_known_project(
            &claim.project_id,
            request,
            &format!("claim {name}"),
        )?;
        let side = if claim.project_id == request.from_project_id {
            &mut source
        } else {
            &mut target
        };
        side.insert((claim.epic_id.clone(), claim.close_token.clone()), claim);
    }
    Ok(StoredRecords {
        activation,
        source,
        target,
    })
}

fn read_claim(
    path: &Path,
    claim_key: &str,
) -> Result<RecoveryClaimWire, String> {
    let bytes = fs::read(path).map_err(|error| error.to_string())?;
    let claim: RecoveryClaimWire =
        serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
    validate_claim(&claim, &claim.project_id)?;
    if key_of(&claim) != claim_key {
        return Err("file name does not match the stored identity".to_string());
    }
    Ok(claim)
}

fn require_known_project(
    project_id: &str,
    request: &RecoveryRekeyRequestWire,
    record: &str,
) -> Result<(), String> {
    if project_id == request.from_project_id
        || project_id == request.to_project_id
    {
        Ok(())
    } else {
        Err(format!(
            "recovery {record} names project {project_id}, not {} or {}",
            request.from_project_id, request.to_project_id
        ))
    }
}

/// Refuse claim copies that no interrupted move could have left behind.
///
/// Before the activation moves, every new-key claim must be a copy of an
/// old-key claim. Afterwards, every leftover old-key claim must have its copy.
fn check_pairs(
    records: &StoredRecords,
    request: &RecoveryRekeyRequestWire,
    activation_moved: bool,
) -> Result<(), String> {
    for (event, claim) in &records.source {
        let expected = with_project(claim, &request.to_project_id);
        match records.target.get(event) {
            Some(copy) if *copy == expected => {}
            Some(_) => {
                return Err(format!(
                    "recovery claim for {} already exists under {} with different content",
                    event.0, request.to_project_id
                ));
            }
            None if activation_moved => {
                return Err(format!(
                    "recovery claim for {} has no copy under {}, which already holds the activation",
                    event.0, request.to_project_id
                ));
            }
            None => {}
        }
    }
    if !activation_moved {
        if let Some((epic_id, _)) = records
            .target
            .keys()
            .find(|event| !records.source.contains_key(*event))
        {
            return Err(format!(
                "recovery claim for {epic_id} exists under {} without a claim under {}",
                request.to_project_id, request.from_project_id
            ));
        }
    }
    Ok(())
}

fn with_project(
    claim: &RecoveryClaimWire,
    project_id: &str,
) -> RecoveryClaimWire {
    RecoveryClaimWire {
        project_id: project_id.to_string(),
        ..claim.clone()
    }
}

fn key_of(claim: &RecoveryClaimWire) -> String {
    recovery_claim_key(&claim.project_id, &claim.epic_id, &claim.close_token)
}

fn refused(
    activation: Option<RecoveryActivationWire>,
    diagnostic: String,
) -> RecoveryRekeyResultWire {
    outcome("refused", activation, 0, Some(diagnostic))
}

fn outcome(
    state: &str,
    activation: Option<RecoveryActivationWire>,
    claims_moved: u64,
    diagnostic: Option<String>,
) -> RecoveryRekeyResultWire {
    RecoveryRekeyResultWire {
        schema_version: RECOVERY_WIRE_SCHEMA_VERSION,
        state: state.to_string(),
        activation,
        claims_moved,
        diagnostic,
        lock_wait_ms: 0,
    }
}

#[cfg(test)]
mod tests;
