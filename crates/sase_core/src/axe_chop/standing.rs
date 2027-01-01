//! Standing task policy. The host reads one task's runs and supplies the
//! clock, check results and lifecycle observations. No IO or wall clock here.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use chrono_tz::Tz;

use super::validation::{validate_findings, validate_item};
use super::wire::{
    ChopEngineError, StandingEndWire, StandingRunWire,
    StandingStartDecisionWire, StandingStartRequestWire,
    StandingVerdictDecisionWire, StandingVerdictRequestWire,
    StandingVerdictWire, CHOP_ENGINE_SCHEMA_VERSION,
};

const SET_ASIDE: TimeDelta = TimeDelta::days(7);
const PAUSE_AFTER: usize = 3;

fn timestamp(
    value: &str,
    path: &str,
) -> Result<DateTime<Utc>, ChopEngineError> {
    DateTime::parse_from_rfc3339(value)
        .map(|dt| dt.to_utc())
        .map_err(|_| {
            ChopEngineError::new(
                "invalid_timestamp",
                path,
                "expected an RFC 3339 timestamp with a UTC offset",
            )
        })
}

fn check_items(items: &[String], path: &str) -> Result<(), ChopEngineError> {
    if items.is_empty() {
        return Err(ChopEngineError::new(
            "missing_items",
            path,
            "a run must address at least one item",
        ));
    }
    let mut seen = BTreeSet::new();
    for (index, item) in items.iter().enumerate() {
        validate_item(item, &format!("{path}[{index}]"))?;
        if !seen.insert(item) {
            return Err(ChopEngineError::new(
                "duplicate_item",
                path,
                "run items must be unique",
            ));
        }
    }
    Ok(())
}

#[derive(Default)]
struct ItemHistory {
    interrupted: bool,
    missed_once: bool,
    aside_since: Option<DateTime<Utc>>,
}

impl ItemHistory {
    fn set_aside(&self, now: DateTime<Utc>) -> bool {
        self.set_aside_until(now).is_some()
    }

    /// When the item comes back, unless it is back already.
    fn set_aside_until(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.aside_since
            .map(|at| at + SET_ASIDE)
            .filter(|until| now < *until)
    }
}

#[derive(Default)]
struct History {
    open: bool,
    started_today: u64,
    consecutive_misses: usize,
    items: BTreeMap<String, ItemHistory>,
}

impl History {
    /// Count the start against its own calendar day. Replay verdicts by end
    /// time so a midnight crossing or a resume never changes that count.
    fn read(
        schema_version: u32,
        now: &str,
        timezone: Tz,
        resumed_at: Option<&str>,
        runs: Option<&[StandingRunWire]>,
    ) -> Result<(Self, DateTime<Utc>), ChopEngineError> {
        if schema_version != CHOP_ENGINE_SCHEMA_VERSION {
            return Err(ChopEngineError::new(
                "schema_version_mismatch", "$.schema_version",
                format!("got {schema_version}, expected {CHOP_ENGINE_SCHEMA_VERSION}"),
            ));
        }
        let now = timestamp(now, "$.now")?;
        let today = now.with_timezone(&timezone).date_naive();
        let resumed = resumed_at
            .map(|time| timestamp(time, "$.resumed_at"))
            .transpose()?;
        let mut history = Self::default();
        let mut ended = Vec::new();
        for (i, run) in runs.unwrap_or_default().iter().enumerate() {
            let base = format!("$.recent_runs[{i}]");
            let started_at = match run {
                StandingRunWire::Ready
                | StandingRunWire::Canceled { started_at: None } => continue,
                StandingRunWire::Open { started_at } => {
                    history.open = true;
                    started_at
                }
                StandingRunWire::Canceled {
                    started_at: Some(start),
                } => start,
                StandingRunWire::Settled {
                    verdict: StandingVerdictWire::AlreadyTrue,
                    ..
                } => continue,
                StandingRunWire::Settled {
                    started_at,
                    ended_at,
                    items,
                    verdict,
                    missed_items,
                } => {
                    let at = timestamp(ended_at, &format!("{base}.ended_at"))?;
                    check_items(items, &format!("{base}.items"))?;
                    let missed = match (verdict, missed_items.as_deref()) {
                        (_, None) => None,
                        (StandingVerdictWire::Missed, Some(subset)) => {
                            check_items(
                                subset,
                                &format!("{base}.missed_items"),
                            )?;
                            if subset.iter().any(|item| !items.contains(item)) {
                                return Err(ChopEngineError::new(
                                    "invalid_missed_items", format!("{base}.missed_items"),
                                    "missed items must be a subset of the run's items",
                                ));
                            }
                            Some(subset)
                        }
                        (_, Some([])) => None,
                        _ => {
                            return Err(ChopEngineError::new(
                                "invalid_missed_items",
                                format!("{base}.missed_items"),
                                "only missed runs may name missed items",
                            ))
                        }
                    };
                    if resumed.is_none_or(|cutoff| at >= cutoff) {
                        ended.push((at, *verdict, items, missed));
                    }
                    started_at
                }
            };
            let start = timestamp(started_at, &format!("{base}.started_at"))?;
            if start.with_timezone(&timezone).date_naive() == today {
                history.started_today += 1;
            }
        }
        ended.sort_by_key(|(at, ..)| *at);
        for (at, verdict, items, missed) in ended {
            history.record(at, verdict, items, missed);
        }
        Ok((history, now))
    }

    /// One failed launch is one task miss even when several items remain.
    /// A success clears the streak for that item, not unrelated items.
    fn record(
        &mut self,
        at: DateTime<Utc>,
        verdict: StandingVerdictWire,
        items: &[String],
        missed: Option<&[String]>,
    ) {
        use StandingVerdictWire::*;
        match verdict {
            AlreadyTrue => return,
            Fixed => self.consecutive_misses = 0,
            Missed => self.consecutive_misses += 1,
            Interrupted => {}
        }
        for item in items {
            if verdict == Fixed
                || missed.is_some_and(|failed| !failed.contains(item))
            {
                self.items.remove(item);
                continue;
            }
            let state = self.items.entry(item.clone()).or_default();
            state.interrupted = verdict == Interrupted;
            if verdict == Missed && !state.set_aside(at) {
                // The first miss after the seven days gets a fresh retry.
                if state.missed_once {
                    state.aside_since = Some(at);
                    state.missed_once = false;
                } else {
                    state.aside_since = None;
                    state.missed_once = true;
                }
            }
        }
    }
}

/// Replays the verdicts on one standing task, oldest first, for its log.
///
/// It applies the rules of the decisions below, so a log never disagrees with
/// the scheduler about what is set aside.
#[derive(Default)]
pub(crate) struct StandingReplay(History);

impl StandingReplay {
    /// A resume forgets every miss before it.
    pub(crate) fn resume(&mut self) {
        self.0 = History::default();
    }

    /// Record one verdict and return the items that it set aside.
    pub(crate) fn record(
        &mut self,
        at: DateTime<Utc>,
        verdict: StandingVerdictWire,
        items: &[String],
        missed: Option<&[String]>,
    ) -> Vec<String> {
        let aside_before: Vec<_> =
            items.iter().map(|item| self.aside_since(item)).collect();
        self.0.record(at, verdict, items, missed);
        items
            .iter()
            .zip(aside_before)
            .filter(|(item, before)| {
                let since = self.aside_since(item);
                since.is_some() && since != *before
            })
            .map(|(item, _)| item.clone())
            .collect()
    }

    /// When each item that is set aside at `now` comes back.
    pub(crate) fn set_aside_until(
        &self,
        now: DateTime<Utc>,
    ) -> BTreeMap<String, DateTime<Utc>> {
        self.0
            .items
            .iter()
            .filter_map(|(item, state)| {
                Some((item.clone(), state.set_aside_until(now)?))
            })
            .collect()
    }

    fn aside_since(&self, item: &str) -> Option<DateTime<Utc>> {
        self.0.items.get(item).and_then(|state| state.aside_since)
    }
}

/// Decide whether to record one run for the eligible items, in check order.
pub fn decide_standing_start(
    request: &StandingStartRequestWire,
) -> Result<StandingStartDecisionWire, ChopEngineError> {
    if request.per_day == 0 {
        return Err(ChopEngineError::new(
            "non_positive_integer",
            "$.per_day",
            "per_day must be at least one",
        ));
    }
    let zone = request.timezone.parse::<Tz>().map_err(|_| {
        ChopEngineError::new(
            "invalid_timezone",
            "$.timezone",
            "expected an IANA time zone",
        )
    })?;
    let (history, now) = History::read(
        request.schema_version,
        &request.now,
        zone,
        request.resumed_at.as_deref(),
        request.recent_runs.as_deref(),
    )?;
    let findings = request.findings.as_deref().unwrap_or_default();
    validate_findings(findings)?;
    let proposed = request
        .proposed_items
        .as_ref()
        .map(|items| items.iter().collect::<BTreeSet<_>>());
    let aside =
        |item: &str| history.items.get(item).is_some_and(|s| s.set_aside(now));
    let set_aside_until: BTreeMap<String, String> = history
        .items
        .iter()
        .filter_map(|(item, state)| {
            let until = state.set_aside_until(now)?;
            Some((
                item.clone(),
                until.to_rfc3339_opts(SecondsFormat::AutoSi, true),
            ))
        })
        .collect();
    let mut result = StandingStartDecisionWire {
        schema_version: CHOP_ENGINE_SCHEMA_VERSION,
        may_start: false,
        items: Vec::new(),
        set_aside: set_aside_until.keys().cloned().collect(),
        set_aside_until,
        started_today: history.started_today,
        reason: String::new(),
    };
    let blocked = if request.closed {
        Some("standing task is closed")
    } else if request.paused || history.consecutive_misses >= PAUSE_AFTER {
        Some("standing task is paused")
    } else if request.recent_runs.is_none() {
        Some("run history is unavailable")
    } else if history.open {
        Some("a run is already open")
    } else if request.findings.is_none() {
        Some("check is inconclusive")
    } else if findings.is_empty() {
        Some("no findings")
    } else if !request.manual && history.started_today >= request.per_day {
        Some("daily run limit reached")
    } else {
        None
    };
    if let Some(reason) = blocked {
        result.reason = reason.into();
        return Ok(result);
    }
    for finding in findings {
        if !aside(&finding.item)
            && proposed
                .as_ref()
                .is_none_or(|ids| ids.contains(&finding.item))
        {
            result.items.push(finding.item.clone());
        }
    }
    result.may_start = !result.items.is_empty();
    result.reason = if result.items.len() == 1 {
        "one eligible item".into()
    } else if result.may_start {
        format!("{} eligible items", result.items.len())
    } else if findings.iter().all(|finding| aside(&finding.item)) {
        "all findings are set aside".into()
    } else {
        "no eligible items proposed".into()
    };
    Ok(result)
}

/// Judge only the items this launch addressed. A failed check is not proof
/// of success or failure. Cancellations by a person never change a streak.
///
/// A run whose items are all gone is fixed, also when an agent was
/// interrupted: the statement is true again, whatever became of the agent.
pub fn decide_standing_verdict(
    request: &StandingVerdictRequestWire,
) -> Result<StandingVerdictDecisionWire, ChopEngineError> {
    use StandingVerdictWire::*;
    let (history, _) = History::read(
        request.schema_version,
        &request.now,
        chrono_tz::UTC,
        request.resumed_at.as_deref(),
        request.recent_runs.as_deref(),
    )?;
    let mut result = StandingVerdictDecisionWire {
        schema_version: CHOP_ENGINE_SCHEMA_VERSION,
        verdict: None,
        missed_items: Vec::new(),
        pause: false,
        newly_set_aside: Vec::new(),
        reason: String::new(),
    };
    if request.end == StandingEndWire::Canceled {
        result.reason = "run canceled by a person".into();
        return Ok(result);
    }
    let (Some(findings), Some(_)) = (&request.findings, &request.recent_runs)
    else {
        result.reason = "check or run history is inconclusive".into();
        return Ok(result);
    };
    let remaining = validate_findings(findings)?;
    if request.end == StandingEndWire::Unstarted {
        if remaining.is_empty() {
            result.verdict = Some(AlreadyTrue);
            result.reason = "already true before launch".into();
        } else {
            result.reason = "request still has findings".into();
        }
        return Ok(result);
    }
    check_items(&request.items, "$.items")?;
    let interrupted = request.end == StandingEndWire::Interrupted;
    for item in &request.items {
        let repeat = history
            .items
            .get(item)
            .is_some_and(|state| state.interrupted);
        if remaining.contains(item.as_str()) && (!interrupted || repeat) {
            result.missed_items.push(item.clone());
        }
    }
    if !result.missed_items.is_empty() {
        result.verdict = Some(Missed);
        result.reason = if interrupted {
            "repeated interruption on the same item"
        } else {
            "attempted items still appear in the check"
        }
        .into();
        result.pause =
            !request.paused && history.consecutive_misses + 1 == PAUSE_AFTER;
        for item in &result.missed_items {
            if history
                .items
                .get(item)
                .is_some_and(|state| state.missed_once)
            {
                result.newly_set_aside.push(item.clone());
            }
        }
    } else if interrupted
        && request
            .items
            .iter()
            .any(|item| remaining.contains(item.as_str()))
    {
        result.verdict = Some(Interrupted);
        result.reason = "interrupted, retry allowed".into();
    } else {
        result.verdict = Some(Fixed);
        result.reason = "attempted items no longer appear in the check".into();
    }
    Ok(result)
}
