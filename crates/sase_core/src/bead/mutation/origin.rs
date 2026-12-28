//! The origin one mutation call stamps on its events.
//!
//! Every mutation entry point reaches `MutationView` through
//! `run_mutation` on the caller's own thread, so the caller names the
//! origin once around the call instead of through every entry point's
//! argument list. The view copies it when it opens and stamps it in
//! `stage_event`. Standing lifecycle checks use that same captured origin.

use std::cell::Cell;

use crate::bead::events::BeadEventOriginWire;

thread_local! {
    static MUTATION_ORIGIN: Cell<Option<BeadEventOriginWire>> =
        const { Cell::new(None) };
}

/// Restores the enclosing scope's origin, also when the mutation panics.
struct RestoreOrigin(Option<BeadEventOriginWire>);

impl Drop for RestoreOrigin {
    fn drop(&mut self) {
        MUTATION_ORIGIN.with(|origin| origin.set(self.0));
    }
}

/// Run `run` with `origin` stamped on every bead event it writes.
///
/// `None` writes events with no origin, even inside another scope.
pub fn with_mutation_origin<T>(
    origin: Option<BeadEventOriginWire>,
    run: impl FnOnce() -> T,
) -> T {
    let _restore =
        RestoreOrigin(MUTATION_ORIGIN.with(|current| current.replace(origin)));
    run()
}

pub(super) fn current_mutation_origin() -> Option<BeadEventOriginWire> {
    MUTATION_ORIGIN.with(Cell::get)
}
