//! What a bead still needs before it may close as `done`.
//!
//! Every path that can turn a bead into a `done` close asks this module, so
//! an ordinary close, a delegated parent close, and an update to `closed`
//! cannot drift apart.

use crate::bead::wire::close_requires_answer_error;
use crate::bead::wire::close_requires_return_error;
use crate::bead::wire::missing_answer_remedy;
use crate::bead::wire::BeadError;
use crate::bead::wire::BeadReturnOutcomeWire;
use crate::bead::wire::IssueWire;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DoneCloseGap {
    Answer,
    Return,
}

/// The first thing a `done` close of `issue` lacks, or `None` if it may close.
///
/// A missing answer is reported ahead of a missing return: the answer
/// command records a return, and a plain `done` return would only be
/// refused again. A `partial` or `declined` return needs no receipt, so
/// "I could not find out" stays an honest way to finish.
pub(super) fn done_close_gap(issue: &IssueWire) -> Option<DoneCloseGap> {
    let recorded = issue.return_record.as_ref();
    let answered = recorded.is_some_and(|record| {
        record.answer_digest.is_some()
            || record.outcome != BeadReturnOutcomeWire::Done
    });
    if issue.close_requires_answer && !answered {
        return Some(DoneCloseGap::Answer);
    }
    if issue.close_requires_return && recorded.is_none() {
        return Some(DoneCloseGap::Return);
    }
    None
}

impl DoneCloseGap {
    pub(super) fn error(self, bead_id: &str) -> BeadError {
        match self {
            Self::Answer => close_requires_answer_error(bead_id),
            Self::Return => close_requires_return_error(bead_id),
        }
    }

    /// Note appended when a delegated parent's auto-close is withheld.
    pub(super) fn withheld_note(self, parent_id: &str) -> String {
        match self {
            Self::Answer => format!(
                "Delegated close withheld for {parent_id}: it requires an answer before it can done-close; {}",
                missing_answer_remedy(parent_id)
            ),
            Self::Return => format!(
                "Delegated close withheld for {parent_id}: it requires a return before it can done-close; record one with `sase bead return {parent_id} --outcome done|partial|declined --summary <text> --verify <text> [--evidence <ref> ... | --no-evidence <reason>]`"
            ),
        }
    }
}
