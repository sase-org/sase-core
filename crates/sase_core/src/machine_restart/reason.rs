//! Why an agent got its verdict, as a stable name.

use serde::{Deserialize, Serialize};

use super::facts::RestartFactWire;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartReasonWire {
    /// It runs on another machine.
    Remote,
    /// Its process is alive after the restart.
    StillRunning,
    /// Its process is already gone before the restart.
    NotRunning,
    Finished,
    /// An approval or a question is open.
    WaitingForAnswer,
    PlainSleep,
    StopRequested,
    BeadCanceled,
    PausedByPerson,
    /// An earlier restart paused it.
    AlreadyPaused,
    HoldResolved,
    HoldDismissed,
    HoldExpired,
    /// It ended after the restart, so the restart did not cut it off.
    EndedThisBoot,
    /// It died in a boot that is not being recovered.
    EarlierRestart,
    /// It is waiting or queued.
    NotStarted,
    Working,
    /// The host was finishing its work, such as a commit.
    Finishing,
    /// A watched command.
    CommandCutOff,
    /// A watched command that commits when it passes.
    CommitsOnSuccess,
    NoFollowUp,
    NoWorkspace,
    /// Nothing was saved that could start it again.
    NoSavedStart,
    WorkNotSaved,
    /// An earlier restart left it to the user, who has not continued it.
    LeftToUser,
    /// The user switched off that agents come back by themselves.
    RecoveryOff,
    /// The machine restarted again right after a recovery.
    RepeatedRestart,
    /// The host could not read `missing_fact`.
    MissingFact,
    /// The host sent this key more than once, or sent none.
    AmbiguousKey,
}

pub(super) const AMBIGUOUS_KEY_TEXT: &str =
    "cannot be told apart from another agent";

/// Why an agent cannot be judged without `fact`.
pub(super) fn missing_fact_text(fact: RestartFactWire) -> &'static str {
    match fact {
        RestartFactWire::Work => {
            "needs a look: SASE cannot tell what kind of work it is"
        }
        RestartFactWire::Remote => {
            "needs a look: SASE cannot tell which machine it runs on"
        }
        RestartFactWire::Liveness => {
            "needs a look: SASE cannot tell whether it is running"
        }
        RestartFactWire::Finished => {
            "needs a look: SASE cannot tell whether it finished"
        }
        RestartFactWire::BootId => {
            "needs a look: SASE cannot tell when it was running"
        }
        RestartFactWire::StopRequested => {
            "needs a look: SASE cannot tell whether someone stopped it"
        }
        RestartFactWire::BeadCanceled => {
            "needs a look: SASE cannot tell whether its bead was canceled"
        }
        RestartFactWire::Pause => {
            "needs a look: SASE cannot tell whether it is paused"
        }
        RestartFactWire::ContinueAgreed => {
            "needs a look: SASE cannot tell whether you agreed to continue it"
        }
        RestartFactWire::WorkSaved => {
            "needs a look: SASE cannot tell whether its work was saved"
        }
        RestartFactWire::Started => {
            "needs a look: SASE cannot tell whether it had started work"
        }
        RestartFactWire::StartSaved => {
            "needs a look: SASE cannot tell how to start it again"
        }
        RestartFactWire::OwnWorkspace => {
            "needs a look: SASE cannot tell whether it has its own workspace"
        }
        RestartFactWire::TurnPhase => {
            "needs a look: SASE cannot tell whether it was finishing its work"
        }
        RestartFactWire::FollowUp => {
            "needs a look: SASE cannot tell whether it has a follow-up agent"
        }
        RestartFactWire::CommitsOnSuccess => {
            "needs a look: SASE cannot tell whether it commits when it passes"
        }
    }
}
