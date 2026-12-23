//! Ledger file locations and the ID encoding they use.

use std::path::{Path, PathBuf};

use super::super::wire::BeadError;
use super::wire::BeadChangeLedgerPathsWire;

/// Leaves room for the suffix within the usual 255-byte file name limit.
const MAX_COMPONENT_BYTES: usize = 240;

pub(super) const FILE_SUFFIX: &str = ".json";

pub(super) fn lock_path(root: &Path) -> PathBuf {
    root.join("ledger.lock")
}

pub(super) fn prune_marker_path(root: &Path) -> PathBuf {
    root.join("last_prune")
}

pub(super) fn signals_dir(root: &Path) -> PathBuf {
    root.join("signals")
}

pub(super) fn sessions_dir(root: &Path) -> PathBuf {
    root.join("sessions")
}

pub(super) fn signal_path(
    root: &Path,
    bead_id: &str,
) -> Result<PathBuf, BeadError> {
    let bead = encode_component("bead_id", bead_id)?;
    Ok(signals_dir(root).join(format!("{bead}{FILE_SUFFIX}")))
}

pub(super) fn bead_sessions_dir(
    root: &Path,
    bead_id: &str,
) -> Result<PathBuf, BeadError> {
    Ok(sessions_dir(root).join(encode_component("bead_id", bead_id)?))
}

pub(super) fn record_path(
    root: &Path,
    session_id: &str,
    bead_id: &str,
) -> Result<PathBuf, BeadError> {
    let session = encode_component("session_id", session_id)?;
    Ok(bead_sessions_dir(root, bead_id)?
        .join(format!("{session}{FILE_SUFFIX}")))
}

/// Return the signal and record paths for one session and bead.
pub fn change_ledger_paths(
    root: &Path,
    session_id: &str,
    bead_id: &str,
) -> Result<BeadChangeLedgerPathsWire, BeadError> {
    let text = |path: PathBuf| path.to_string_lossy().into_owned();
    Ok(BeadChangeLedgerPathsWire {
        signal_path: text(signal_path(root, bead_id)?),
        record_path: text(record_path(root, session_id, bead_id)?),
    })
}

/// Encode an ID as one path component.
///
/// Uppercase letters are escaped too, so IDs that differ only in case stay
/// apart on a case-insensitive file system. A leading dot is refused: it would
/// allow `..` and could be mistaken for a temporary file.
fn encode_component(label: &str, value: &str) -> Result<String, BeadError> {
    if value.is_empty()
        || value.starts_with('.')
        || value.chars().any(|c| c.is_whitespace() || c.is_control())
    {
        return Err(BeadError::validation(format!(
            "bead change ledger {label} is not usable: {value:?}"
        )));
    }
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-' => {
                encoded.push(char::from(byte));
            }
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    if encoded.len() > MAX_COMPONENT_BYTES {
        return Err(BeadError::validation(format!(
            "bead change ledger {label} is too long: {value:?}"
        )));
    }
    Ok(encoded)
}

/// Reverse [`encode_component`]. `None` when the name is not one of ours.
pub(super) fn decode_component(encoded: &str) -> Option<String> {
    let mut bytes = Vec::with_capacity(encoded.len());
    let mut rest = encoded.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        if byte == b'%' {
            let digits = std::str::from_utf8(tail.get(..2)?).ok()?;
            bytes.push(u8::from_str_radix(digits, 16).ok()?);
            rest = &tail[2..];
        } else {
            bytes.push(byte);
            rest = tail;
        }
    }
    String::from_utf8(bytes).ok()
}
