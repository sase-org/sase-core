//! When a standing task was paused and resumed, from its event history.

use super::task::parse_time;
use crate::bead::events::{
    BeadEventOriginWire, BeadEventPayloadWire, BeadEventRecordWire,
};
use crate::bead::jsonl::event_streams_dir;
use crate::bead::standing::{PAUSED_AT, PAUSED_REASON, RESUMED_AT};
use crate::bead::wire::{BeadError, IssueWire};
use chrono::{DateTime, Utc};
use chrono_tz::Tz;
use std::collections::BTreeMap;
use std::path::Path;

pub(super) enum PauseChange {
    Paused { reason: String, automatic: bool },
    Resumed { was_paused: bool },
}

pub(super) struct PauseEvent {
    pub at: DateTime<Utc>,
    pub change: PauseChange,
}

/// Every pause and resume of `task`, oldest first.
///
/// This reads only the task's own stream, and of that only the lines that name
/// a pause field. `bead_history` would load the stream of every run that the
/// task ever depended on.
pub(super) fn pause_events(
    beads_dir: &Path,
    task: &IssueWire,
    zone: Tz,
) -> Result<Vec<PauseEvent>, BeadError> {
    let mut updates = Vec::new();
    // A bead with a parent keeps its events in the parent's stream.
    for stream in std::iter::once(&task.id).chain(&task.parent_id) {
        let path = event_streams_dir(beads_dir).join(format!("{stream}.jsonl"));
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                continue
            }
            Err(error) => {
                return Err(BeadError::io(format!(
                    "failed to read bead event stream {}: {error}",
                    path.display()
                )))
            }
        };
        for line in text.lines() {
            if !line.contains(PAUSED_AT) && !line.contains(RESUMED_AT) {
                continue;
            }
            let event: BeadEventRecordWire = serde_json::from_str(line)?;
            if event.issue_id != task.id {
                continue;
            }
            if let BeadEventPayloadWire::IssueUpdated { fields } = event.payload
            {
                if let Some(fields) = fields.task_type_fields {
                    updates.push((event.timestamp, event.origin, fields));
                }
            }
        }
    }
    updates.sort_by(|a, b| a.0.cmp(&b.0));
    let mut reader = Reader {
        zone,
        last_pause: String::new(),
        last_resume: String::new(),
        is_paused: false,
        events: Vec::new(),
    };
    for (_, origin, fields) in &updates {
        reader.read(fields, *origin);
    }
    // A store without events still knows the newest pause and resume.
    reader.read(&task.task_type_fields, None);
    reader.events.sort_by_key(|event| event.at);
    Ok(reader.events)
}

struct Reader {
    zone: Tz,
    last_pause: String,
    last_resume: String,
    is_paused: bool,
    events: Vec<PauseEvent>,
}

impl Reader {
    /// Every update repeats all fields, so only a new time is a change.
    fn read(
        &mut self,
        fields: &BTreeMap<String, String>,
        origin: Option<BeadEventOriginWire>,
    ) {
        let text = |key: &str| {
            fields.get(key).map(|text| text.trim()).unwrap_or_default()
        };
        let resumed = text(RESUMED_AT);
        if !resumed.is_empty() && resumed != self.last_resume {
            self.last_resume = resumed.to_string();
            let was_paused = std::mem::take(&mut self.is_paused);
            self.push(resumed, PauseChange::Resumed { was_paused });
        }
        let paused = text(PAUSED_AT);
        if !paused.is_empty() && paused != self.last_pause {
            self.last_pause = paused.to_string();
            self.is_paused = true;
            let reason = text(PAUSED_REASON).to_string();
            let automatic = origin == Some(BeadEventOriginWire::Host);
            self.push(paused, PauseChange::Paused { reason, automatic });
        }
    }

    fn push(&mut self, at: &str, change: PauseChange) {
        if let Some(at) = parse_time(at, self.zone) {
            self.events.push(PauseEvent { at, change });
        }
    }
}
