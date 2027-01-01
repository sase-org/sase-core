//! What a run worked on, and what the check said before and after it.
//!
//! The scheduler writes the evidence from before into the run's fields, and
//! compares it with the fresh check in the summary of the run's return.

use super::runs::Run;
use super::wire::{StandingLogItemWire, StandingLogRunStateWire as State};
use crate::bead::standing::EVIDENCE;

pub(super) const NO_AGENT_STARTED: &str = "No agent started";
const GONE: &str = "no longer found";
const PASSES: &str = "the check passes again";
const FAILS: &str = "the check still fails";

/// What the check after the run said about one item.
#[derive(Default)]
struct After {
    evidence: Option<String>,
    gone: Option<bool>,
}

pub(super) fn items_of(
    run: &Run<'_>,
    host_evidence: Option<&str>,
    show: impl Fn(&str) -> String,
) -> Vec<StandingLogItemWire> {
    let stored = run.bead.task_type_fields.get(EVIDENCE).map(String::as_str);
    let evidence = stored
        .filter(|_| !run.reviewed)
        .or(host_evidence)
        .unwrap_or_default();
    let summary = run
        .bead
        .return_record
        .as_ref()
        // The return of a reviewed run is its agent's own words.
        .filter(|_| !run.reviewed)
        .map(|record| record.summary.as_str())
        .unwrap_or_default();
    let several = run.items.len() > 1;
    run.items
        .iter()
        .map(|item| {
            let after = after(run, item, summary, several);
            StandingLogItemWire {
                item: show(item),
                before: before(item, evidence, several),
                after: after.evidence,
                gone: after.gone,
            }
        })
        .collect()
}

/// Whether the check no longer found anything after a run that the scheduler
/// recorded as interrupted. It did that until `fixed` came to mean gone.
pub(super) fn fix_landed(run: &Run<'_>) -> bool {
    run.state == State::Interrupted
        && !run.items.is_empty()
        && items_of(run, None, str::to_string)
            .iter()
            .all(|item| item.gone == Some(true))
}

fn before(item: &str, evidence: &str, several: bool) -> Option<String> {
    let text = if several {
        evidence.lines().find_map(|line| of_item(line, item))?
    } else {
        evidence
    };
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    (!line.is_empty()).then_some(line)
}

fn of_item<'a>(text: &'a str, item: &str) -> Option<&'a str> {
    text.strip_prefix(item)?.strip_prefix(": ")
}

fn after(run: &Run<'_>, item: &String, summary: &str, several: bool) -> After {
    let mut after = if several {
        let mut parts = summary.split("; ");
        // "1 of 2 no longer found", and then every item that is left.
        let counted = parts.next().is_some_and(|text| text.ends_with(GONE));
        match parts.find_map(|part| of_item(part, item)) {
            Some(change) => read_change(change),
            None => After {
                gone: counted.then_some(true),
                ..Default::default()
            },
        }
    } else {
        read_change(summary)
    };
    // The verdict knows better than any text.
    match run.state {
        State::Fixed | State::AlreadyTrue => after.gone = Some(true),
        State::Missed => {
            after.gone = Some(
                !run.missed_items.is_empty()
                    && !run.missed_items.contains(item),
            )
        }
        _ => {}
    }
    if after.gone == Some(true) {
        after.evidence = None;
    }
    after
}

/// Read `888 → 892 lines`, `still 888 lines` or `no longer found, was …`.
fn read_change(text: &str) -> After {
    if text == PASSES || text.starts_with(GONE) {
        return After {
            evidence: None,
            gone: Some(true),
        };
    }
    let now = text
        .strip_prefix("still ")
        .or_else(|| text.rsplit_once(" → ").map(|(_, now)| now));
    After {
        evidence: now.map(str::to_string),
        gone: (now.is_some() || text == FAILS).then_some(false),
    }
}
