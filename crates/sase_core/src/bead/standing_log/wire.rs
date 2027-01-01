//! The request and the answer of [`super::standing_log`].
//!
//! Every time in an answer is RFC 3339 in UTC, and every date is a day in the
//! request's time zone. Projects appear by name, never by directory key.

use serde::{Deserialize, Serialize};

pub const STANDING_LOG_WIRE_SCHEMA_VERSION: u32 = 1;

/// Runs listed one by one unless the request says otherwise.
pub const STANDING_LOG_DEFAULT_LIMIT: usize = 40;
/// The same for a published page.
pub const STANDING_LOG_PAGE_LIMIT: usize = 20;
/// How many of the newest results a task's summary carries.
pub const STANDING_LOG_RESULTS: usize = 10;

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum StandingLogModeWire {
    /// The whole log of one task.
    #[default]
    Task,
    /// One log across tasks: now, unsolved, today and yesterday.
    All,
    /// Only the tasks' states, without any run.
    Summary,
    /// One task for a saved page. Nothing in it depends on the clock, the time
    /// zone or the machine, so the same store always gives the same page.
    Page,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StandingLogRequestWire {
    pub now: String,
    /// IANA zone for the days and months.
    pub timezone: String,
    #[serde(default)]
    pub mode: StandingLogModeWire,
    /// The most ended runs to list one by one. At least 1.
    #[serde(default)]
    pub limit: Option<usize>,
    /// A cursor from an earlier answer, or any run of the task. Only older
    /// runs are listed, one by one.
    #[serde(default)]
    pub before: Option<String>,
    pub sources: Vec<StandingLogSourceWire>,
}

/// One standing task, and what the host knows about it.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StandingLogSourceWire {
    pub beads_dir: String,
    pub task_id: String,
    /// Stands in for the item of a job that names none.
    pub project_key: String,
    pub project_name: String,
    /// The job's runs per day. `None` where the job isn't configured.
    #[serde(default)]
    pub per_day: Option<u64>,
    /// `None` on a machine that has never checked the task.
    #[serde(default)]
    pub last_check: Option<StandingLogCheckWire>,
    /// `None` when this machine doesn't look after the open run.
    #[serde(default)]
    pub open_run: Option<StandingLogOpenRunWire>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandingLogAnswerWire {
    True,
    False,
    /// The job's trigger didn't fire, so nothing was checked.
    NotDue,
    /// The check works, but it is too early to tell.
    Unknown,
    /// The check itself failed.
    Error,
}

/// The newest scheduled check that gave an answer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogCheckWire {
    pub at: String,
    pub machine: String,
    pub answer: StandingLogAnswerWire,
    /// What is false now, when the answer is `false`.
    #[serde(default)]
    pub items: Vec<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandingLogPhaseWire {
    /// None of its agents has started.
    Waiting,
    Running,
    /// Its agents are done, and the verdict is not in.
    Checking,
    /// A person has to finish the review.
    InReview,
}

/// What the scheduler knows about a run that has no verdict yet.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StandingLogOpenRunWire {
    pub run_id: String,
    /// Left out, the store's own facts decide.
    #[serde(default)]
    pub phase: Option<StandingLogPhaseWire>,
    /// Agents that have not ended.
    #[serde(default)]
    pub agents: Vec<StandingLogLiveAgentWire>,
    /// What a waiting run waits for, each in a few words.
    #[serde(default)]
    pub waits_for: Vec<String>,
    /// What the run works on, for a reviewed run, whose bead can't say it yet.
    #[serde(default)]
    pub items: Vec<String>,
    #[serde(default)]
    pub evidence: Option<String>,
    /// Why there is no verdict yet.
    #[serde(default)]
    pub question: Option<String>,
    /// When SASE tells a person that the run takes too long.
    #[serde(default)]
    pub notice_at: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StandingLogLiveAgentWire {
    /// Full name of the agent's session.
    pub agent: String,
    #[serde(default)]
    pub model: Option<String>,
    /// `None` while it still waits to start.
    #[serde(default)]
    pub started_at: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StandingLogWire {
    pub schema_version: u32,
    pub mode: StandingLogModeWire,
    /// In the order of the request.
    pub tasks: Vec<StandingLogTaskWire>,
    /// Tasks whose store can't be read. A log of one task fails instead.
    pub unavailable: Vec<StandingLogUnavailableWire>,
    /// Requests that wait for a person, and the run that is open.
    pub now: Vec<StandingLogRunWire>,
    /// Older runs that failed on an item which the last check still finds.
    /// Only on the first page. A later page lists such a run in its place, too.
    pub unsolved: Vec<StandingLogRunWire>,
    /// Newest first. A period without a run or an event is left out.
    pub periods: Vec<StandingLogPeriodWire>,
    /// Pass it as `before` to get the runs that are not listed here.
    pub cursor: Option<String>,
    /// How many tasks have nothing in this log.
    pub quiet_tasks: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogUnavailableWire {
    pub task_id: String,
    pub project: String,
    pub error: String,
}

/// What a standing task is doing. The first state that fits wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandingLogStateWire {
    Closed,
    Paused,
    Error,
    InReview,
    Checking,
    Waiting,
    Running,
    /// Every item that the last check found is set aside.
    SetAside,
    True,
    Open,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StandingLogTaskWire {
    pub task_id: String,
    pub title: String,
    pub project: String,
    /// The key that the job names in `standing:`.
    pub key: String,
    pub state: StandingLogStateWire,
    /// One line, when the state alone does not say enough.
    pub reason: Option<String>,
    /// Since when a run is open or the task is paused.
    pub since: Option<String>,
    /// When the first set-aside item comes back, in the state `set_aside`.
    pub until: Option<String>,
    /// The open run behind the state.
    pub run_id: Option<String>,
    pub checked: Option<StandingLogCheckedWire>,
    pub set_aside: Vec<StandingLogSetAsideWire>,
    /// The newest results, oldest first, without requests.
    pub results: Vec<StandingLogResultWire>,
    /// Over all ended runs.
    pub totals: StandingLogCountsWire,
    /// `None` on a page.
    pub today: Option<StandingLogTodayWire>,
    /// What only a person can do, the most urgent first.
    pub needs_you: Vec<StandingLogNeedWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogCheckedWire {
    pub at: String,
    pub machine: String,
    pub answer: StandingLogAnswerWire,
    pub items: Vec<String>,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogSetAsideWire {
    pub item: String,
    pub until: String,
    /// The run that missed it for the second time.
    pub run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogResultWire {
    pub run_id: String,
    pub state: StandingLogRunStateWire,
}

/// Runs started today, by the rule that the daily limit uses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogTodayWire {
    pub started: u64,
    pub per_day: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandingLogNeedKindWire {
    Paused,
    Error,
    Review,
    /// The run has waited too long for an agent or for its verdict.
    Overdue,
    Request,
    SetAside,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogNeedWire {
    pub kind: StandingLogNeedKindWire,
    pub reason: String,
    pub command: String,
    pub run_id: Option<String>,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
pub struct StandingLogCountsWire {
    /// Ended runs. The other counts of runs add up to it.
    pub runs: usize,
    pub fixed: usize,
    pub missed: usize,
    pub interrupted: usize,
    pub already_true: usize,
    pub canceled: usize,
    pub unjudged: usize,
    pub pauses: usize,
    pub resumes: usize,
    pub set_asides: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandingLogPeriodKindWire {
    /// The newest runs of a page, whatever their dates.
    Newest,
    Today,
    Yesterday,
    /// The five days before yesterday.
    EarlierThisWeek,
    /// One month, without the days that an earlier period covers.
    Month,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StandingLogPeriodWire {
    pub kind: StandingLogPeriodKindWire,
    /// First and last day, such as `2026-12-01`. `None` for `newest`.
    pub from: Option<String>,
    pub to: Option<String>,
    /// Every ended run that started in this period, and every event in it,
    /// listed here or not. A later page leaves out what came before it.
    pub counts: StandingLogCountsWire,
    pub entries: Vec<StandingLogEntryWire>,
    /// Runs that are neither listed here nor under `unsolved`.
    pub left_out: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StandingLogEntryWire {
    Run(Box<StandingLogRunWire>),
    Pause {
        task_id: String,
        at: String,
        reason: String,
        /// Whether SASE paused it, and not a person.
        automatic: bool,
    },
    Resume {
        task_id: String,
        at: String,
        /// False when a person only reset the count of misses.
        was_paused: bool,
    },
    SetAside {
        task_id: String,
        at: String,
        run_id: String,
        items: Vec<String>,
        until: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandingLogRunStateWire {
    /// It waits for a person to approve it.
    Requested,
    Waiting,
    Running,
    Checking,
    InReview,
    Fixed,
    Missed,
    Interrupted,
    AlreadyTrue,
    Canceled,
    /// It ended, and nobody knows how.
    Unjudged,
}

impl StandingLogRunStateWire {
    pub fn is_open(self) -> bool {
        matches!(
            self,
            Self::Requested
                | Self::Waiting
                | Self::Running
                | Self::Checking
                | Self::InReview
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandingLogDetailWire {
    /// Show its agents and its cause.
    Full,
    /// One line is enough.
    Line,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StandingLogRunWire {
    pub run_id: String,
    pub task_id: String,
    pub title: String,
    pub state: StandingLogRunStateWire,
    pub detail: StandingLogDetailWire,
    pub started_at: String,
    pub ended_at: Option<String>,
    pub items: Vec<StandingLogItemWire>,
    /// The job names no items, so `fixed` only proves that its agents
    /// finished. Say "agents finished" for such a run, never "ok".
    pub agents_finished_only: bool,
    /// Which try it is since the item was last fixed. `None` for a run that
    /// nobody tried: a request, a canceled run or one that was already true.
    pub attempt: Option<usize>,
    /// A person reviews it.
    pub reviewed: bool,
    /// The return's summary.
    pub summary: Option<String>,
    /// What the run's return points at, such as the commits it landed.
    pub evidence: Vec<String>,
    pub agents: Vec<StandingLogAgentWire>,
    /// Why it did not end as fixed.
    pub cause: Option<StandingLogCauseWire>,
    /// What it waits for, or why it was requested.
    pub waits_for: Vec<String>,
}

/// One thing that a run worked on, before and after.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogItemWire {
    pub item: String,
    pub before: Option<String>,
    /// What the check after the run said, if it still found the item.
    pub after: Option<String>,
    /// Whether that check no longer found it. `None` when it isn't known.
    pub gone: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StandingLogAgentStateWire {
    Queued,
    Working,
    Done,
    Failed,
    Stopped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogAgentWire {
    /// Full name of the agent's session.
    pub agent: String,
    pub state: StandingLogAgentStateWire,
    pub model: Option<String>,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    /// From its start to its end, or to now while it works.
    pub seconds: Option<i64>,
    pub tries: u64,
    pub summary: Option<String>,
    pub refs: Vec<String>,
    pub more_refs: u64,
    pub cause: Option<StandingLogCauseWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StandingLogCauseWire {
    /// A later version can add kinds, so show `text` and don't match on all.
    pub kind: String,
    /// The whole cause as one sentence.
    pub text: String,
    pub detail: Option<String>,
}
