use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use sase_core::notifications::{
    ActionResultWire, GateActionRequestWire, QuestionActionRequestWire,
};

const IDEMPOTENCY_FILE: &str = "action_idempotency.json";
const IDEMPOTENCY_LOCK_FILE: &str = "action_idempotency.lock";
const MAX_RECORDS: usize = 500;

#[derive(Clone, Debug)]
pub struct ActionIdempotencyStore {
    state_dir: Arc<PathBuf>,
    lock: Arc<Mutex<()>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum IdempotencyStatus {
    InFlight,
    Settled,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct IdempotencyEntry {
    schema_version: u32,
    device_id: String,
    prefix: String,
    idempotency_key: String,
    fingerprint: String,
    status: IdempotencyStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    result: Option<ActionResultWire>,
    updated_at: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct IdempotencyFile {
    schema_version: u32,
    entries: Vec<IdempotencyEntry>,
}

#[derive(Debug, Clone)]
pub enum IdempotencyDecision {
    Miss,
    InFlight,
    Replay(ActionResultWire),
    Conflict,
}

#[derive(Debug, thiserror::Error)]
pub enum IdempotencyError {
    #[error("idempotency store lock was poisoned")]
    LockPoisoned,
    #[error("idempotency store I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("idempotency store JSON failed: {0}")]
    Json(#[from] serde_json::Error),
}

impl ActionIdempotencyStore {
    pub fn new(sase_home: impl Into<PathBuf>) -> Self {
        let sase_home = sase_home.into();
        Self {
            state_dir: Arc::new(sase_home.join("mobile_gateway")),
            lock: Arc::new(Mutex::new(())),
        }
    }

    fn path(&self) -> PathBuf {
        self.state_dir.join(IDEMPOTENCY_FILE)
    }

    fn lock_path(&self) -> PathBuf {
        self.state_dir.join(IDEMPOTENCY_LOCK_FILE)
    }

    fn lock_file(&self) -> Result<File, IdempotencyError> {
        fs::create_dir_all(self.state_dir.as_path())?;
        restrict_dir(self.state_dir.as_path())?;
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.lock_path())?;
        file.lock_exclusive()?;
        Ok(file)
    }

    fn read_unlocked(&self) -> Result<IdempotencyFile, IdempotencyError> {
        let bytes = match fs::read(self.path()) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(IdempotencyFile {
                    schema_version: 1,
                    entries: Vec::new(),
                });
            }
            Err(source) => return Err(IdempotencyError::Io(source)),
        };
        let file: IdempotencyFile = serde_json::from_slice(&bytes)?;
        Ok(file)
    }

    fn write_unlocked(
        &self,
        file: &IdempotencyFile,
    ) -> Result<(), IdempotencyError> {
        fs::create_dir_all(self.state_dir.as_path())?;
        restrict_dir(self.state_dir.as_path())?;
        let mut trimmed = file.clone();
        trimmed.entries.sort_by_key(|entry| entry.updated_at);
        if trimmed.entries.len() > MAX_RECORDS {
            let excess = trimmed.entries.len() - MAX_RECORDS;
            trimmed.entries.drain(..excess);
        }
        let tmp = self.path().with_file_name(format!(
            ".{IDEMPOTENCY_FILE}.{}.{}.tmp",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let mut bytes = serde_json::to_vec_pretty(&trimmed)?;
        bytes.push(b'\n');
        {
            let mut handle =
                OpenOptions::new().create_new(true).write(true).open(&tmp)?;
            restrict_file(&tmp)?;
            handle.write_all(&bytes)?;
            handle.sync_all()?;
        }
        fs::rename(&tmp, self.path()).map_err(|source| {
            let _ = fs::remove_file(&tmp);
            IdempotencyError::Io(source)
        })?;
        restrict_file(self.path().as_path())?;
        Ok(())
    }

    pub fn claim_or_replay(
        &self,
        device_id: &str,
        prefix: &str,
        idempotency_key: &str,
        fingerprint: &str,
    ) -> Result<IdempotencyDecision, IdempotencyError> {
        let _guard = self
            .lock
            .lock()
            .map_err(|_| IdempotencyError::LockPoisoned)?;
        let _file_lock = self.lock_file()?;
        let mut file = self.read_unlocked()?;
        if let Some(entry) = file
            .entries
            .iter()
            .find(|entry| {
                entry.device_id == device_id
                    && entry.prefix == prefix
                    && entry.idempotency_key == idempotency_key
            })
            .cloned()
        {
            match entry.status {
                IdempotencyStatus::Settled => {
                    if entry.fingerprint == fingerprint {
                        if let Some(result) = entry.result {
                            return Ok(IdempotencyDecision::Replay(result));
                        }
                        return Ok(IdempotencyDecision::Conflict);
                    }
                    return Ok(IdempotencyDecision::Conflict);
                }
                IdempotencyStatus::InFlight => {
                    return Ok(IdempotencyDecision::InFlight);
                }
            }
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        file.entries.push(IdempotencyEntry {
            schema_version: 1,
            device_id: device_id.to_string(),
            prefix: prefix.to_string(),
            idempotency_key: idempotency_key.to_string(),
            fingerprint: fingerprint.to_string(),
            status: IdempotencyStatus::InFlight,
            result: None,
            updated_at: now,
        });
        self.write_unlocked(&file)?;
        Ok(IdempotencyDecision::Miss)
    }

    pub fn settle(
        &self,
        device_id: &str,
        prefix: &str,
        idempotency_key: &str,
        result: &ActionResultWire,
    ) -> Result<(), IdempotencyError> {
        let _guard = self
            .lock
            .lock()
            .map_err(|_| IdempotencyError::LockPoisoned)?;
        let _file_lock = self.lock_file()?;
        let mut file = self.read_unlocked()?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        if let Some(entry) = file.entries.iter_mut().find(|entry| {
            entry.device_id == device_id
                && entry.prefix == prefix
                && entry.idempotency_key == idempotency_key
        }) {
            entry.status = IdempotencyStatus::Settled;
            entry.result = Some(result.clone());
            entry.updated_at = now;
        }
        self.write_unlocked(&file)?;
        Ok(())
    }

    pub fn release(
        &self,
        device_id: &str,
        prefix: &str,
        idempotency_key: &str,
    ) -> Result<(), IdempotencyError> {
        let _guard = self
            .lock
            .lock()
            .map_err(|_| IdempotencyError::LockPoisoned)?;
        let _file_lock = self.lock_file()?;
        let mut file = self.read_unlocked()?;
        if let Some(position) = file.entries.iter().position(|entry| {
            entry.device_id == device_id
                && entry.prefix == prefix
                && entry.idempotency_key == idempotency_key
                && entry.status == IdempotencyStatus::InFlight
        }) {
            file.entries.remove(position);
            self.write_unlocked(&file)?;
        }
        Ok(())
    }
}

pub fn fingerprint_gate_action(request: &GateActionRequestWire) -> String {
    let canonical = serde_json::json!({
        "action_kind": "gate",
        "prefix": request.prefix,
        "expected_gate_id": request.expected_gate_id,
        "expected_version": request.expected_version,
        "selected_option_ids": sorted_strings(&request.selected_option_ids),
        "feedback": request.feedback,
        "option_inputs": request.option_inputs,
    });
    sha256_hex(&canonical_json(&canonical))
}

pub fn fingerprint_question_action(
    request: &QuestionActionRequestWire,
) -> String {
    let canonical = serde_json::json!({
        "action_kind": "question",
        "prefix": request.prefix,
        "expected_gate_id": request.expected_gate_id,
        "expected_version": request.expected_version,
        "choice": request.choice,
        "question_index": request.question_index,
        "selected_option_id": request.selected_option_id,
        "selected_option_label": request.selected_option_label,
        "selected_option_index": request.selected_option_index,
        "custom_answer": request.custom_answer,
        "global_note": request.global_note,
    });
    sha256_hex(&canonical_json(&canonical))
}

fn sorted_strings(values: &[String]) -> Vec<String> {
    let mut sorted = values.to_vec();
    sorted.sort();
    sorted
}

fn canonical_json(value: &serde_json::Value) -> Vec<u8> {
    let mut out = Vec::new();
    write_canonical(value, &mut out);
    out
}

fn write_canonical(value: &serde_json::Value, out: &mut Vec<u8>) {
    match value {
        serde_json::Value::Null => out.extend_from_slice(b"null"),
        serde_json::Value::Bool(true) => out.extend_from_slice(b"true"),
        serde_json::Value::Bool(false) => out.extend_from_slice(b"false"),
        serde_json::Value::Number(number) => {
            out.extend_from_slice(number.to_string().as_bytes())
        }
        serde_json::Value::String(text) => write_json_string(text, out),
        serde_json::Value::Array(items) => {
            out.push(b'[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_canonical(item, out);
            }
            out.push(b']');
        }
        serde_json::Value::Object(map) => {
            let mut keys: Vec<_> = map.keys().collect();
            keys.sort();
            out.push(b'{');
            for (index, key) in keys.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                write_json_string(key, out);
                out.push(b':');
                write_canonical(&map[*key], out);
            }
            out.push(b'}');
        }
    }
}

fn write_json_string(text: &str, out: &mut Vec<u8>) {
    out.push(b'"');
    for ch in text.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\u{08}' => out.extend_from_slice(b"\\b"),
            '\u{0c}' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                let encoded = format!("\\u{:04x}", c as u32);
                out.extend_from_slice(encoded.as_bytes());
            }
            c => {
                let mut buf = [0_u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.push(b'"');
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn restrict_dir(path: &Path) -> Result<(), IdempotencyError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn restrict_file(path: &Path) -> Result<(), IdempotencyError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}
