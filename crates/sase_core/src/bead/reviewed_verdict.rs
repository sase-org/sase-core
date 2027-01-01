//! The verdict on a run that a person reviewed.
//!
//! The bead of such a run belongs to a plugin, which closes it its own way.
//! The verdict comes later and goes into the bead's type fields, because an
//! older reader refuses an event kind that it doesn't know.

use super::standing::BeadRunVerdictWire;
use super::wire::{IssueWire, StatusWire};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const RUN_VERDICT: &str = "run_verdict";
/// The items the run worked on, one per line.
pub const RUN_ITEM: &str = "run_item";
/// The items that are still false after a `missed` run, one per line.
pub const RUN_MISSED_ITEMS: &str = "run_missed_items";
/// The close that the verdict judges. A reopened bead closes again later.
pub const RUN_VERDICT_CLOSED_AT: &str = "run_verdict_closed_at";

/// Only the host's verdict operation writes these fields.
pub(crate) const REVIEWED_VERDICT_FIELDS: [&str; 4] = [
    RUN_VERDICT,
    RUN_ITEM,
    RUN_MISSED_ITEMS,
    RUN_VERDICT_CLOSED_AT,
];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BeadStoreReviewedVerdictRequestWire {
    pub verdict: BeadRunVerdictWire,
    pub items: Vec<String>,
    #[serde(default)]
    pub missed_items: Vec<String>,
    /// The bead's close time as the caller read it when it judged the run.
    pub closed_at: String,
    pub recorded_by: Option<String>,
    pub now: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadReviewedVerdictWire {
    pub verdict: BeadRunVerdictWire,
    pub items: Vec<String>,
    pub missed_items: Vec<String>,
}

/// Read the verdict from a bead's type fields.
///
/// `closed_at` is the bead's current close time, or `None` while it is open.
/// A verdict on an earlier close counts as none, and so does one that this
/// version doesn't know.
pub fn reviewed_verdict(
    fields: &BTreeMap<String, String>,
    closed_at: Option<&str>,
) -> Option<BeadReviewedVerdictWire> {
    if fields.get(RUN_VERDICT_CLOSED_AT).map(String::as_str) != Some(closed_at?)
    {
        return None;
    }
    let lines = |key: &str| {
        fields
            .get(key)
            .map(|text| text.lines().map(str::to_string).collect())
            .unwrap_or_default()
    };
    Some(BeadReviewedVerdictWire {
        verdict: BeadRunVerdictWire::from_name(fields.get(RUN_VERDICT)?)?,
        items: lines(RUN_ITEM),
        missed_items: lines(RUN_MISSED_ITEMS),
    })
}

impl IssueWire {
    /// The verdict on this bead's current close, if the host stored one.
    pub fn reviewed_verdict(&self) -> Option<BeadReviewedVerdictWire> {
        if self.status != StatusWire::Closed || self.is_run_task() {
            return None;
        }
        reviewed_verdict(&self.task_type_fields, self.closed_at.as_deref())
    }
}
