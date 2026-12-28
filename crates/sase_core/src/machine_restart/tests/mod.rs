//! Shared facts for the rule and record tests.

mod after;
mod before;
mod claims;
mod epic;
mod hold;
mod next;
mod record;

use super::*;

const OLD_BOOT: &str = "boot-old";
const NEW_BOOT: &str = "boot-new";
const NOW: f64 = 1_800_000_000.0;

/// Every fact is known, and nothing special is going on.
fn agent(key: &str, work: RestartWorkWire) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        key: key.to_string(),
        work,
        remote: Some(false),
        liveness: RestartLivenessWire::Alive,
        finished: Some(false),
        boot_id: Some(OLD_BOOT.to_string()),
        stop_requested: Some(false),
        bead_canceled: Some(false),
        pause: RestartPauseWire::NotPaused,
        left_to_user: false,
        continue_agreed: None,
        work_saved: None,
        started: None,
        start_saved: None,
        own_workspace: None,
        turn_phase: None,
        finalizer_phase: None,
        follow_up: None,
        commits_on_success: None,
    }
}

/// Waiting or queued.
fn waiting(key: &str) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        started: Some(false),
        start_saved: Some(true),
        turn_phase: Some("waiting".to_string()),
        ..agent(key, RestartWorkWire::Agent)
    }
}

fn working(key: &str) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        started: Some(true),
        own_workspace: Some(true),
        turn_phase: Some("running".to_string()),
        ..agent(key, RestartWorkWire::Agent)
    }
}

/// Committing.
fn finishing(key: &str) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        turn_phase: Some("finalizing".to_string()),
        finalizer_phase: Some("executing".to_string()),
        ..working(key)
    }
}

fn homeless(key: &str) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        own_workspace: Some(false),
        ..working(key)
    }
}

/// Watching a command that has a follow-up agent.
fn command(key: &str) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        follow_up: Some(true),
        commits_on_success: Some(false),
        ..agent(key, RestartWorkWire::Command)
    }
}

/// Watching a check that commits when it passes.
fn committing_check(key: &str) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        commits_on_success: Some(true),
        ..command(key)
    }
}

fn question(key: &str) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        liveness: RestartLivenessWire::Dead,
        ..agent(key, RestartWorkWire::Question)
    }
}

fn sleep(key: &str) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        ..agent(key, RestartWorkWire::Sleep)
    }
}

fn stopped(facts: RestartAgentFactsWire) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        stop_requested: Some(true),
        ..facts
    }
}

fn canceled(facts: RestartAgentFactsWire) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        bead_canceled: Some(true),
        ..facts
    }
}

fn dead(facts: RestartAgentFactsWire) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        liveness: RestartLivenessWire::Dead,
        ..facts
    }
}

/// Paused by a restart, with a snapshot that was read back.
fn paused(facts: RestartAgentFactsWire, agreed: bool) -> RestartAgentFactsWire {
    RestartAgentFactsWire {
        pause: RestartPauseWire::Restart,
        continue_agreed: Some(agreed),
        work_saved: Some(true),
        ..dead(facts)
    }
}

/// Someone's row in a restart record.
fn row(state: RestartAgentStateWire) -> RestartAgentRecordWire {
    RestartAgentRecordWire {
        name: None,
        state,
        before: None,
        after: None,
        how: None,
        reason: RestartReasonWire::NotStarted,
        text: String::new(),
        note: None,
        launch_id: None,
        launches: 0,
        pause_restart_id: None,
        hold: None,
        continue_agreed: false,
        resume_requested: false,
        updated_at: NOW,
    }
}

type Forget = fn(&mut RestartAgentFactsWire);

/// Each way to lose one fact, with the name that the rules must report.
fn forget_shared_facts() -> Vec<(RestartFactWire, Forget)> {
    vec![
        (RestartFactWire::Remote, |facts| facts.remote = None),
        (RestartFactWire::Work, |facts| {
            facts.work = RestartWorkWire::Unknown;
        }),
        (RestartFactWire::Liveness, |facts| {
            facts.liveness = RestartLivenessWire::Unknown;
        }),
        (RestartFactWire::Finished, |facts| facts.finished = None),
        (RestartFactWire::StopRequested, |facts| {
            facts.stop_requested = None;
        }),
        (RestartFactWire::BeadCanceled, |facts| {
            facts.bead_canceled = None;
        }),
        (RestartFactWire::Pause, |facts| {
            facts.pause = RestartPauseWire::Unknown;
        }),
    ]
}
