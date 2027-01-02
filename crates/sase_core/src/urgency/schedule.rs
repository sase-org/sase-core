//! Which profile applies at a moment, and until when.

use chrono::{DateTime, Timelike, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::choice::UrgencyChoiceWire;
use super::config::UrgencyTableWire;

/// Hours repeat every day, so a change is never further away than this, even
/// around a clock change.
const LOOK_AHEAD_MINUTES: i64 = 49 * 60;

#[derive(Debug, Clone, PartialEq, Error)]
pub enum UrgencyScheduleError {
    #[error("{0} is not an IANA time zone, such as America/New_York")]
    InvalidTimezone(String),
    #[error("now must be a valid Unix timestamp")]
    InvalidNow,
}

/// Input to [`pick_urgency_profile`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyMomentRequestWire {
    pub table: UrgencyTableWire,
    /// The saved choice, if there is one.
    #[serde(default)]
    pub choice: Option<UrgencyChoiceWire>,
    /// The configured time zone. Hours are wall-clock times in it.
    pub timezone: String,
    pub now: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UrgencyProfileSourceWire {
    Choice,
    Schedule,
    Default,
}

/// The profile for one moment.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyMomentWire {
    /// Absent when nothing picks a profile. Levels then free no units.
    pub profile: Option<String>,
    pub source: Option<UrgencyProfileSourceWire>,
    /// When this profile stops applying by itself.
    pub ends_at: Option<f64>,
    pub pinned: bool,
    /// The profile without the choice.
    pub scheduled_profile: Option<String>,
    /// When the schedule picks another profile than `scheduled_profile`.
    pub next_scheduled_change: Option<f64>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Pick the profile: a valid choice, then the schedule, then the default.
pub fn pick_urgency_profile(
    request: &UrgencyMomentRequestWire,
) -> Result<UrgencyMomentWire, UrgencyScheduleError> {
    let table = &request.table;
    let schedule = Schedule::new(table, &request.timezone, request.now)?;
    let scheduled = schedule.profile_at(schedule.now);
    let next_change = schedule.next_change();
    let mut moment = UrgencyMomentWire {
        profile: scheduled.map(|(name, _)| name.to_string()),
        source: scheduled.map(|(_, source)| source),
        ends_at: next_change,
        pinned: false,
        scheduled_profile: scheduled.map(|(name, _)| name.to_string()),
        next_scheduled_change: next_change,
        warnings: Vec::new(),
    };
    let Some(choice) = request
        .choice
        .as_ref()
        .filter(|choice| choice.expires_at.is_none_or(|end| request.now < end))
    else {
        return Ok(moment);
    };
    if table.profile(&choice.profile).is_none() {
        moment.warnings.push(format!(
            "The chosen profile {} no longer exists, so the schedule applies.",
            choice.profile
        ));
        return Ok(moment);
    }
    moment.profile = Some(choice.profile.clone());
    moment.source = Some(UrgencyProfileSourceWire::Choice);
    moment.ends_at = choice.expires_at;
    moment.pinned = choice.pinned;
    Ok(moment)
}

/// When the schedule next picks another profile than it does now.
pub(super) fn next_scheduled_change(
    table: &UrgencyTableWire,
    timezone: &str,
    now: f64,
) -> Result<Option<f64>, UrgencyScheduleError> {
    Ok(Schedule::new(table, timezone, now)?.next_change())
}

struct Schedule<'a> {
    table: &'a UrgencyTableWire,
    zone: Tz,
    now: DateTime<Utc>,
}

impl<'a> Schedule<'a> {
    fn new(
        table: &'a UrgencyTableWire,
        timezone: &str,
        now: f64,
    ) -> Result<Self, UrgencyScheduleError> {
        let zone = timezone.parse().map_err(|_| {
            UrgencyScheduleError::InvalidTimezone(timezone.to_string())
        })?;
        let now = Some(now)
            .filter(|now| now.is_finite() && *now > 0.0)
            .and_then(|now| DateTime::from_timestamp(now.floor() as i64, 0))
            .ok_or(UrgencyScheduleError::InvalidNow)?;
        Ok(Self { table, zone, now })
    }

    fn profile_at(
        &self,
        at: DateTime<Utc>,
    ) -> Option<(&'a str, UrgencyProfileSourceWire)> {
        let local = at.with_timezone(&self.zone);
        let minute = local.hour() * 60 + local.minute();
        self.table
            .profiles
            .iter()
            .find(|profile| {
                profile.hours.is_some_and(|hours| hours.contains(minute))
            })
            .map(|profile| {
                (profile.name.as_str(), UrgencyProfileSourceWire::Schedule)
            })
            .or_else(|| {
                self.table
                    .default_profile
                    .as_deref()
                    .map(|name| (name, UrgencyProfileSourceWire::Default))
            })
    }

    /// Ask minute by minute. A clock change can skip or repeat the written
    /// end, and this needs no rule for either.
    fn next_change(&self) -> Option<f64> {
        if self.table.profiles.iter().all(|p| p.hours.is_none()) {
            return None;
        }
        let name = |at| self.profile_at(at).map(|(name, _)| name);
        let current = name(self.now);
        let this_minute = self.now.timestamp().div_euclid(60);
        (1..=LOOK_AHEAD_MINUTES)
            .map(|ahead| (this_minute + ahead) * 60)
            .find(|at| {
                DateTime::from_timestamp(*at, 0)
                    .is_some_and(|at| name(at) != current)
            })
            .map(|at| at as f64)
    }
}
