use std::collections::HashSet;
use std::thread;
use std::time::SystemTime;

use sha2::{Digest, Sha256};

use super::wire::{
    AgentNameSourceStateWire as State, AgentNameSourceWire as Source,
    AgentNameSourcesRequestWire as Request, AgentNameSourcesWire as Scan,
};
use super::{cache, files, walk};

impl Scan {
    fn files(&self) -> impl Iterator<Item = &Source> {
        self.artifacts
            .iter()
            .flat_map(|a| [&a.meta, &a.done])
            .chain(&self.bundles)
    }

    fn files_mut(&mut self) -> impl Iterator<Item = &mut Source> {
        self.artifacts
            .iter_mut()
            .flat_map(|a| [&mut a.meta, &mut a.done])
            .chain(&mut self.bundles)
    }

    fn observed_signature(&self, request: &Request) -> Option<String> {
        if !self.walk_errors.is_empty()
            || self.files().any(|s| {
                !matches!(s.state, State::Missing)
                    && (matches!(
                        s.state,
                        State::ReadError { .. } | State::Unstable
                    ) || !s.version.is_some_and(|v| v.reliable()))
            })
        {
            return None;
        }
        // Sign what was actually read (including any retry), never a
        // post-scan stat. Include order, owners and missing companions.
        let mut hash = Sha256::new();
        hash.update(cache::profile(request));
        for artifact in &self.artifacts {
            serde_json::to_writer(
                &mut hash,
                &(
                    &artifact.project_name,
                    &artifact.workflow_dir,
                    &artifact.artifact_dir,
                    artifact.meta.version,
                    artifact.done.version,
                ),
            )
            .ok()?;
        }
        for bundle in &self.bundles {
            serde_json::to_writer(&mut hash, &(&bundle.path, bundle.version))
                .ok()?;
        }
        Some(hex::encode(hash.finalize()))
    }
}

/// Rewalk and stat only. Require two *present*, equal signatures to accept
/// an earlier scan. Unparsed sources still require the caller's decoder.
pub fn agent_name_sources_signature(request: &Request) -> Option<String> {
    walk::discover(request).observed_signature(request)
}

pub fn scan_agent_name_sources(request: &Request) -> Scan {
    scan_at(request, crate::fs_sig::mtime_ns(Some(SystemTime::now())))
}

#[derive(Clone, Copy)]
enum Outcome {
    Skipped,
    Parsed,
    Reused,
}

pub(super) fn scan_at(request: &Request, now_ns: i64) -> Scan {
    let mut scan = walk::discover(request);
    let (mut connection, snapshot) = cache::load(request);
    let fields: HashSet<_> =
        request.fields.iter().map(String::as_str).collect();
    let process = |source: &mut Source| {
        let Some(version) = source.version else {
            return Outcome::Skipped;
        };
        if version.cacheable(now_ns) {
            if let Some(state) = snapshot.get(&source.path, version) {
                source.state = state;
                return Outcome::Reused;
            }
        }
        files::parse(source, &fields, || {});
        if matches!(source.state, State::ReadError { .. } | State::Unstable) {
            Outcome::Skipped
        } else {
            Outcome::Parsed
        }
    };

    // Each worker fills its own consecutive slots. Joining in chunk order
    // preserves the collector's order even for a mix of hits and misses.
    let outcomes = {
        let mut sources: Vec<_> = scan.files_mut().collect();
        let workers =
            thread::available_parallelism().map_or(1, |n| n.get().min(8));
        let chunk_size = sources.len().div_ceil(workers).max(32);
        if sources.len() <= chunk_size {
            sources.into_iter().map(process).collect::<Vec<_>>()
        } else {
            thread::scope(|scope| {
                let handles: Vec<_> = sources
                    .chunks_mut(chunk_size)
                    .map(|chunk| {
                        scope.spawn(move || {
                            chunk
                                .iter_mut()
                                .map(|s| process(s))
                                .collect::<Vec<_>>()
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|handle| {
                        handle.join().expect("name source worker")
                    })
                    .collect()
            })
        }
    };
    scan.read_errors = scan
        .files()
        .filter(|s| {
            matches!(s.state, State::ReadError { .. } | State::Unstable)
        })
        .count();
    scan.parsed_files = outcomes
        .iter()
        .filter(|o| matches!(o, Outcome::Parsed))
        .count();
    scan.reused_files = outcomes
        .iter()
        .filter(|o| matches!(o, Outcome::Reused))
        .count();
    scan.signature = scan.observed_signature(request);
    if let Some(conn) = connection.as_mut() {
        let updates: Vec<_> = scan
            .files()
            .zip(outcomes)
            .filter_map(|(source, outcome)| {
                (matches!(outcome, Outcome::Parsed)
                    && matches!(
                        source.state,
                        State::Object { .. } | State::NonObject
                    )
                    && source.version.is_some_and(|v| v.cacheable(now_ns)))
                .then_some(source)
            })
            .collect();
        let observed = (scan.walk_errors.is_empty() && scan.read_errors == 0)
            .then(|| {
                scan.files()
                    .filter(|s| s.version.is_some())
                    .map(|s| s.path.as_path())
                    .collect()
            });
        // A cache write failure cannot invalidate a successful source read.
        let _ = cache::save(conn, &snapshot, &updates, observed.as_ref());
    }
    scan
}
