//! The one entry point: check the request, read the stores, build the answer.

use super::periods::{quiet_tasks, sections, Page, Sections};
use super::task::{load_task, Clock, TaskLog};
use super::wire::{
    StandingLogModeWire as Mode, StandingLogRequestWire,
    StandingLogUnavailableWire, StandingLogWire, STANDING_LOG_DEFAULT_LIMIT,
    STANDING_LOG_PAGE_LIMIT, STANDING_LOG_WIRE_SCHEMA_VERSION,
};
use crate::bead::wire::BeadError;
use chrono::DateTime;
use chrono_tz::Tz;

/// Return the log of one standing task, or one log across several.
///
/// It reads the bead stores and nothing else: no clock, and no file of the
/// scheduler.
pub fn standing_log(
    request: &StandingLogRequestWire,
) -> Result<StandingLogWire, BeadError> {
    let mode = request.mode;
    let is_page = mode == Mode::Page;
    let one_task = matches!(mode, Mode::Task | Mode::Page);
    if one_task && request.sources.len() != 1 {
        return Err(BeadError::validation(format!(
            "a log of one standing task needs 1 source, got {}",
            request.sources.len()
        )));
    }
    if request.before.is_some() && mode != Mode::Task {
        return Err(BeadError::validation(
            "only the log of one standing task has older pages",
        ));
    }
    let limit = request.limit.unwrap_or(if is_page {
        STANDING_LOG_PAGE_LIMIT
    } else {
        STANDING_LOG_DEFAULT_LIMIT
    });
    if limit == 0 {
        return Err(BeadError::validation("limit must be at least 1"));
    }
    let now = DateTime::parse_from_rfc3339(&request.now)
        .map_err(|_| {
            BeadError::validation("now must be an RFC 3339 time with an offset")
        })?
        .to_utc();
    let zone = request.timezone.parse::<Tz>().map_err(|_| {
        BeadError::validation(format!(
            "unknown time zone {:?}",
            request.timezone
        ))
    })?;
    let clock = Clock {
        now,
        // Machines in two zones must save the same page.
        zone: if is_page { chrono_tz::UTC } else { zone },
        is_page,
    };

    let mut stored = Vec::new();
    let mut unavailable = Vec::new();
    for source in &request.sources {
        match load_task(source, clock.zone) {
            Ok(task) => stored.push((source, task)),
            Err(error) if one_task => return Err(error),
            Err(error) => unavailable.push(StandingLogUnavailableWire {
                task_id: source.task_id.clone(),
                project: source.project_name.clone(),
                error: error.message,
            }),
        }
    }
    let logs: Vec<_> = stored
        .iter()
        .map(|(source, task)| TaskLog::new(source, task, &clock))
        .collect();
    let before = match (&request.before, logs.first()) {
        (Some(id), Some(log)) => {
            Some(log.runs.iter().find(|run| run.bead.id == *id).ok_or_else(
                || {
                    BeadError::validation(format!(
                        "{id} is not a run on {}",
                        log.task.id
                    ))
                },
            )?)
        }
        _ => None,
    };
    let sections = if mode == Mode::Summary {
        Sections {
            now: Vec::new(),
            unsolved: Vec::new(),
            periods: Vec::new(),
            cursor: None,
        }
    } else {
        let page = Page {
            mode,
            limit,
            before,
        };
        sections(&logs, &page, &clock)
    };
    Ok(StandingLogWire {
        schema_version: STANDING_LOG_WIRE_SCHEMA_VERSION,
        mode,
        tasks: logs.iter().map(TaskLog::summary).collect(),
        unavailable,
        quiet_tasks: if mode == Mode::Summary {
            0
        } else {
            quiet_tasks(&logs, &sections)
        },
        now: sections.now,
        unsolved: sections.unsolved,
        periods: sections.periods,
        cursor: sections.cursor,
    })
}
