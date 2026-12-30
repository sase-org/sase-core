//! Helpers for tests that prove a batched git call cannot hang.

use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::mpsc;
use std::time::Duration;

/// Run *body* on its own thread and panic when it takes longer than
/// *limit*, so a deadlock fails the test instead of hanging the suite.
pub(crate) fn within<T: Send + 'static>(
    limit: Duration,
    body: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(body());
    });
    receiver
        .recv_timeout(limit)
        .expect("the call panicked or ran past its hard time limit")
}

/// Add an object git can never finish reading and return its OID: a FIFO
/// with no writer, stored where the loose object would be.
pub(crate) fn add_unreadable_object(repo: &Path) -> String {
    let oid = "1".repeat(40);
    let dir = repo.join(".git/objects").join(&oid[..2]);
    fs::create_dir_all(&dir).unwrap();
    let status = Command::new("mkfifo")
        .arg(dir.join(&oid[2..]))
        .status()
        .unwrap();
    assert!(status.success(), "mkfifo failed");
    oid
}
