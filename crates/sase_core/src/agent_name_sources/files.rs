use std::collections::HashSet;
use std::fs::{self, File, Metadata};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use serde_json::Value;

use super::wire::{
    AgentNameSourceStateWire as State, AgentNameSourceVersionWire as Version,
    AgentNameSourceWire as Source,
};

impl Version {
    pub(super) fn from_metadata(meta: &Metadata) -> Self {
        #[cfg(unix)]
        let (dev, ino, ctime_ns) = {
            use std::os::unix::fs::MetadataExt;
            let ns = i128::from(meta.ctime()) * 1_000_000_000
                + i128::from(meta.ctime_nsec());
            (Some(meta.dev()), Some(meta.ino()), i64::try_from(ns).ok())
        };
        #[cfg(not(unix))]
        let (dev, ino, ctime_ns) = (None, None, None);
        Self {
            dev,
            ino,
            size: meta.len(),
            mtime_ns: meta
                .modified()
                .ok()
                .map(|t| crate::fs_sig::mtime_ns(Some(t))),
            ctime_ns,
        }
    }

    pub(super) fn reliable(self) -> bool {
        self.dev.is_some_and(|n| n != 0)
            && self.ino.is_some_and(|n| n != 0)
            && self.mtime_ns.is_some()
            && self.ctime_ns.is_some_and(|t| t > 0)
    }

    pub(super) fn cacheable(self, now_ns: i64) -> bool {
        let cutoff = now_ns.saturating_sub(2_000_000_000);
        self.reliable()
            && self.mtime_ns.is_some_and(|t| t < cutoff)
            && self.ctime_ns.is_some_and(|t| t < cutoff)
    }
}

// A dangling symlink has a directory entry but an unreadable target.
// A file created between the two stats is likewise not safely absent.
pub(super) fn absent(path: &Path, error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound
        && fs::symlink_metadata(path)
            .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
}

pub(super) fn observe(path: PathBuf, optional: bool) -> Source {
    let (version, state) = match fs::metadata(&path) {
        Ok(meta) if meta.is_file() => {
            (Some(Version::from_metadata(&meta)), State::Unparsed)
        }
        Ok(_) => (
            None,
            State::ReadError {
                message: "not a regular file".into(),
            },
        ),
        Err(e) if optional && absent(&path, &e) => (None, State::Missing),
        // A bundle was already found by the walk.
        Err(e) if !optional && e.kind() == io::ErrorKind::NotFound => {
            (None, State::Unstable)
        }
        Err(e) => (
            None,
            State::ReadError {
                message: e.to_string(),
            },
        ),
    };
    Source {
        path,
        version,
        state,
    }
}

/// A successful read belongs to the open descriptor's version. Never pair
/// bytes from the old inode with a later stat of its replacement.
fn read_once(
    source: &Source,
    after_read: &mut impl FnMut(),
) -> io::Result<Option<(Version, Vec<u8>)>> {
    let mut options = File::options();
    options.read(true);
    // Don't block if a regular file is replaced with a FIFO after discovery.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let mut file = options.open(&source.path)?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        return Ok(None);
    }
    let before = Version::from_metadata(&meta);
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    after_read();
    if bytes.len() as u64 != before.size
        || Version::from_metadata(&file.metadata()?) != before
        || Version::from_metadata(&fs::metadata(&source.path)?) != before
    {
        return Ok(None);
    }
    Ok(Some((before, bytes)))
}

pub(super) fn parse(
    source: &mut Source,
    fields: &HashSet<&str>,
    mut after_read: impl FnMut(),
) {
    for _ in 0..2 {
        match read_once(source, &mut after_read) {
            Ok(Some((version, bytes))) => {
                source.version = Some(version);
                source.state = match serde_json::from_slice(&bytes) {
                    // Keep only a projection-sized allocation alive for each
                    // source, even on a cold scan of large bundle objects.
                    Ok(Value::Object(object)) => State::Object {
                        nonempty: !object.is_empty(),
                        fields: object
                            .into_iter()
                            .filter(|(key, _)| fields.contains(key.as_str()))
                            .collect(),
                    },
                    Ok(_) => State::NonObject,
                    Err(_) => State::Unparsed,
                };
                return;
            }
            Ok(None) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => {
                source.state = State::ReadError {
                    message: e.to_string(),
                };
                return;
            }
        }
    }
    source.state = State::Unstable;
}
