//! Batched blob reads over bounded `git cat-file` batches.
//!
//! OIDs come from the index, so callers never move file bodies across
//! the core boundary twice. [`BlobCache`] is an optional LRU keyed by
//! OID: content-addressed present entries are never stale, so only
//! hits are stored and misses are always re-queried.

use std::io::{BufRead, Read};
use std::path::Path;
use std::time::{Duration, Instant};

use super::runner::{looks_like_full_sha, run_git_unchecked_with_stdin};
use super::wire::FileHistoryError;

/// Most blobs one `cat-file --batch` call reads. The runner buffers a
/// call's whole output before it is split into blobs, so this bounds how
/// much of a long history is ever held twice.
const MAX_BATCH_OIDS: usize = 500;

/// Upper bound for one `<oid> <type> <size>` line plus the newline that
/// follows a body.
const BATCH_LINE_BYTES: u64 = 128;

/// Default entries retained by [`BlobCache::new`].
pub const DEFAULT_BLOB_CACHE_CAPACITY: usize = 128;

/// Budgets for one batched blob read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobReadBudget {
    /// Timeout in milliseconds for the whole read, however many git
    /// calls it takes.
    pub timeout_ms: u64,
    /// Blobs declaring more bytes are never requested and are reported
    /// as unavailable.
    pub max_blob_bytes: u64,
}

impl Default for BlobReadBudget {
    fn default() -> Self {
        Self {
            timeout_ms: 10_000,
            max_blob_bytes: 8 * 1024 * 1024,
        }
    }
}

/// Read blobs for *oids* in order, returning `Some(bytes)` for present
/// blobs and `None` for missing, oversize, non-blob, or malformed OID
/// tokens. Malformed tokens never reach git, so framing stays aligned.
///
/// Sizes are probed first, so oversize bodies are never buffered and each
/// read knows how much output to expect. A timeout or cut-off output is an
/// error, never a short list.
pub fn read_blobs(
    repo: &Path,
    oids: &[String],
    budget: &BlobReadBudget,
) -> Result<Vec<Option<Vec<u8>>>, FileHistoryError> {
    let mut out = vec![None; oids.len()];
    let wanted: Vec<(usize, String)> = oids
        .iter()
        .enumerate()
        .filter(|(_, oid)| looks_like_full_sha(oid))
        .map(|(index, oid)| (index, oid.to_ascii_lowercase()))
        .collect();
    if wanted.is_empty() {
        return Ok(out);
    }
    let deadline =
        Instant::now() + Duration::from_millis(budget.timeout_ms.max(1));
    let mut readable = Vec::with_capacity(wanted.len());
    for ((index, oid), size) in wanted
        .iter()
        .zip(probe_blob_sizes(repo, &wanted, deadline)?)
    {
        if let Some(size) = size.filter(|size| *size <= budget.max_blob_bytes) {
            readable.push((*index, oid.as_str(), size));
        }
    }
    for chunk in readable.chunks(MAX_BATCH_OIDS) {
        let max_bytes = chunk.iter().fold(0u64, |total, (_, _, size)| {
            total.saturating_add(size.saturating_add(BATCH_LINE_BYTES))
        });
        let stdout = run_cat_file(
            repo,
            "--batch",
            chunk.iter().map(|(_, oid, _)| *oid),
            deadline,
            max_bytes,
        )?;
        let mut reader = stdout.as_slice();
        for (index, oid, size) in chunk {
            out[*index] = read_one(&mut reader, oid, *size)?;
        }
    }
    Ok(out)
}

/// Size of each wanted blob, or `None` when the object is missing or is
/// not a blob.
fn probe_blob_sizes(
    repo: &Path,
    wanted: &[(usize, String)],
    deadline: Instant,
) -> Result<Vec<Option<u64>>, FileHistoryError> {
    let stdout = run_cat_file(
        repo,
        "--batch-check",
        wanted.iter().map(|(_, oid)| oid.as_str()),
        deadline,
        BATCH_LINE_BYTES.saturating_mul(wanted.len() as u64),
    )?;
    let mut reader = stdout.as_slice();
    wanted
        .iter()
        .map(|(_, oid)| {
            let Some((kind, size)) = read_header(&mut reader, oid)? else {
                return Ok(None);
            };
            Ok((kind == "blob").then_some(size))
        })
        .collect()
}

/// Run one `cat-file` batch over *oids* with whatever time is left before
/// *deadline*, rejecting any incomplete output.
fn run_cat_file<'a>(
    repo: &Path,
    mode: &str,
    oids: impl Iterator<Item = &'a str>,
    deadline: Instant,
    max_bytes: u64,
) -> Result<Vec<u8>, FileHistoryError> {
    let timed_out =
        || FileHistoryError::GitFailed(format!("cat-file {mode} timed out"));
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(timed_out());
    }
    let mut stdin = Vec::new();
    for oid in oids {
        stdin.extend_from_slice(oid.as_bytes());
        stdin.push(b'\n');
    }
    let result = run_git_unchecked_with_stdin(
        repo,
        &["cat-file", mode],
        &stdin,
        remaining,
        max_bytes,
    )?;
    if result.truncated {
        return Err(if result.code.is_none() {
            timed_out()
        } else {
            FileHistoryError::GitFailed(format!(
                "cat-file {mode} printed more than expected"
            ))
        });
    }
    if result.code != Some(0) {
        return Err(FileHistoryError::GitFailed(format!(
            "cat-file {mode} exited with {}",
            result
                .code
                .map_or("signal".to_string(), |code| code.to_string()),
        )));
    }
    Ok(result.stdout)
}

/// Read one `<oid> <type> <size>` line as `(type, size)`, or `None` for
/// `<oid> missing`.
fn read_header(
    reader: &mut &[u8],
    expected: &str,
) -> Result<Option<(String, u64)>, FileHistoryError> {
    let mut line = String::new();
    reader.read_line(&mut line).map_err(|error| {
        FileHistoryError::GitFailed(format!("read batch line: {error}"))
    })?;
    let line = line.trim_end_matches(['\r', '\n']);
    if line == format!("{expected} missing") {
        return Ok(None);
    }
    let parts: Vec<&str> = line.split(' ').collect();
    if parts.len() != 3 || parts[0] != expected {
        return Err(FileHistoryError::GitFailed(format!(
            "unexpected batch header: {line}"
        )));
    }
    let size = parts[2].parse().map_err(|_| {
        FileHistoryError::GitFailed(format!("bad batch size: {}", parts[2]))
    })?;
    Ok(Some((parts[1].to_string(), size)))
}

/// Read one blob whose probe reported *size* bytes. `None` means the
/// object went missing after the probe.
fn read_one(
    reader: &mut &[u8],
    expected: &str,
    size: u64,
) -> Result<Option<Vec<u8>>, FileHistoryError> {
    let Some((kind, actual)) = read_header(reader, expected)? else {
        return Ok(None);
    };
    if kind != "blob" || actual != size {
        return Err(FileHistoryError::GitFailed(format!(
            "batch object changed: {expected} {kind} {actual}"
        )));
    }
    let count = usize::try_from(size).map_err(|_| {
        FileHistoryError::GitFailed("blob size overflow".to_string())
    })?;
    let short_body =
        |_| FileHistoryError::GitFailed("short batch body".to_string());
    let mut body = vec![0u8; count];
    reader.read_exact(&mut body).map_err(short_body)?;
    let mut newline = [0u8; 1];
    reader.read_exact(&mut newline).map_err(short_body)?;
    if newline[0] != b'\n' {
        return Err(FileHistoryError::GitFailed(
            "bad batch framing".to_string(),
        ));
    }
    Ok(Some(body))
}

/// Optional LRU blob cache keyed by OID. Only present blobs are
/// stored: a miss today may exist tomorrow, but a hit is
/// content-addressed and never stale.
#[derive(Debug, Clone, Default)]
pub struct BlobCache {
    capacity: usize,
    entries: Vec<(String, Vec<u8>)>,
}

impl BlobCache {
    /// New cache holding up to *capacity* blobs (0 disables storage).
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: Vec::new(),
        }
    }

    /// Whether *oid* is currently cached.
    pub fn contains(&self, oid: &str) -> bool {
        self.entries.iter().any(|(key, _)| key == oid)
    }

    /// Number of blobs currently cached.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the cache currently holds nothing.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Read blobs, serving cache hits and storing fresh hits.
    /// Result order matches *oids*.
    pub fn read(
        &mut self,
        repo: &Path,
        oids: &[String],
        budget: &BlobReadBudget,
    ) -> Result<Vec<Option<Vec<u8>>>, FileHistoryError> {
        let oids: Vec<String> =
            oids.iter().map(|oid| oid.to_ascii_lowercase()).collect();
        let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(oids.len());
        let mut missing_idx = Vec::new();
        let mut missing_oids = Vec::new();
        for (index, oid) in oids.iter().enumerate() {
            if let Some(position) =
                self.entries.iter().position(|(key, _)| key == oid)
            {
                let (_, bytes) = self.entries.remove(position);
                let bytes_clone = bytes.clone();
                self.entries.insert(0, (oid.clone(), bytes));
                out.push(Some(bytes_clone));
            } else {
                out.push(None);
                missing_idx.push(index);
                missing_oids.push(oid.clone());
            }
        }
        if !missing_oids.is_empty() {
            let fresh = read_blobs(repo, &missing_oids, budget)?;
            for ((order, slot), bytes) in
                missing_idx.into_iter().enumerate().zip(fresh)
            {
                if let Some(body) = bytes {
                    self.store(
                        missing_oids[order].to_ascii_lowercase(),
                        body.clone(),
                    );
                    out[slot] = Some(body);
                }
            }
        }
        Ok(out)
    }

    fn store(&mut self, oid: String, bytes: Vec<u8>) {
        if self.capacity == 0 {
            return;
        }
        self.entries.insert(0, (oid, bytes));
        self.entries.truncate(self.capacity);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lru_serves_hits_and_evicts_oldest() {
        let mut cache = BlobCache::new(2);
        cache.store("a".to_string(), b"1".to_vec());
        cache.store("b".to_string(), b"2".to_vec());
        assert!(cache.contains("a"));
        cache.store("c".to_string(), b"3".to_vec());
        assert!(!cache.contains("a"));
        assert!(cache.contains("b"));
        assert!(cache.contains("c"));
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn zero_capacity_stores_nothing() {
        let mut cache = BlobCache::new(0);
        cache.store("a".to_string(), b"1".to_vec());
        assert!(cache.is_empty());
    }
}
