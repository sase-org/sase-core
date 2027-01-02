//! Aggregate status of a group of agents, and the member a clan mirrors.
//!
//! One ordered list of member entries yields the group's display status, its
//! bucket, and the index of the member whose own status an agent clan shows.
//! The status-to-bucket table stays in [`super::status`]. Callers pass
//! glyph-stripped canonical text and use the original member at the returned
//! index for its exact label and styling.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::status::status_bucket_for_status;

const QUESTION: &str = "QUESTION";
const WAITING_INPUT: &str = "WAITING INPUT";
const KILLED: &str = "KILLED";
const CANCELED: &str = "CANCELED";

/// Pending-review statuses in display-priority order (largest ask first).
const PENDING_REVIEW_STATUSES: [&str; 4] = ["LEGEND", "EPIC", "TALE", "PLAN"];

/// One group member, in display order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentGroupStatusEntryWire {
    /// Canonical (glyph-stripped) status text.
    pub status: String,
    /// The member's effective bucket, which wins over the one its status
    /// implies. `None`, or an unknown bucket, makes this a label-only entry:
    /// its bucket is derived from the status, it never raises the group to
    /// `Stopped` through an authored label, and it rules out a clan source.
    #[serde(default)]
    pub effective_bucket: Option<String>,
    /// Whether the member only waits on a live monitor. Its status is then an
    /// authored start label, so a label such as `QUESTION` is running work and
    /// not a request for the user. Ignored unless the bucket is `Running`.
    #[serde(default)]
    pub live_monitor: bool,
}

/// Aggregate display status of one agent group.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentGroupStatusWire {
    /// Aggregate status, or `None` for an empty group.
    pub status: Option<String>,
    /// Bucket of `status`, or `None` for an empty group.
    pub bucket: Option<String>,
    /// Index of the member whose own status an agent clan shows.
    pub clan_source_index: Option<usize>,
}

/// An entry after its bucket override and monitor flag are applied.
struct ResolvedEntry<'a> {
    /// The status, or its bucket's representative when the two disagree.
    status: &'a str,
    bucket: &'static str,
    label_only: bool,
}

impl ResolvedEntry<'_> {
    fn needs_user(&self) -> bool {
        self.bucket == "Stopped" || self.status == WAITING_INPUT
    }

    fn is_active(&self) -> bool {
        !matches!(self.bucket, "Queued" | "Waiting" | "Done")
    }
}

/// Aggregate a group's member statuses and pick the member a clan mirrors.
///
/// Precedence is question, pending plan review, any other effective `Stopped`
/// member, failure, running or starting, queued, waiting, then done (with
/// `CANCELED` winning over `DONE` once every member is in `Done`).
pub fn aggregate_agent_group_status(
    entries: &[AgentGroupStatusEntryWire],
) -> AgentGroupStatusWire {
    let resolved: Vec<_> = entries.iter().map(resolve_entry).collect();
    let Some(status) = aggregate_status(&resolved) else {
        return AgentGroupStatusWire::default();
    };
    let bucket = status_bucket_for_status(status);
    AgentGroupStatusWire {
        status: Some(status.to_string()),
        bucket: Some(bucket.to_string()),
        clan_source_index: clan_source_index(&resolved, bucket),
    }
}

/// Canonical status per bucket, for an effective bucket that overrides the one
/// a member's own status implies. `None` for an unknown bucket.
fn bucket_representative(bucket: &str) -> Option<(&'static str, &'static str)> {
    Some(match bucket {
        "Stopped" => ("Stopped", QUESTION),
        "Failed" => ("Failed", "FAILED"),
        "Starting" => ("Starting", "STARTING"),
        "Running" => ("Running", "RUNNING"),
        "Queued" => ("Queued", "QUEUED"),
        "Waiting" => ("Waiting", "WAITING"),
        "Done" => ("Done", "DONE"),
        _ => return None,
    })
}

fn resolve_entry(entry: &AgentGroupStatusEntryWire) -> ResolvedEntry<'_> {
    let derived = status_bucket_for_status(&entry.status);
    let Some((bucket, representative)) = entry
        .effective_bucket
        .as_deref()
        .and_then(bucket_representative)
    else {
        return ResolvedEntry {
            status: &entry.status,
            bucket: derived,
            label_only: true,
        };
    };
    let is_monitoring = entry.live_monitor && bucket == "Running";
    ResolvedEntry {
        status: if bucket == derived && !is_monitoring {
            &entry.status
        } else {
            representative
        },
        bucket,
        label_only: false,
    }
}

fn aggregate_status<'a>(entries: &[ResolvedEntry<'a>]) -> Option<&'a str> {
    if entries.is_empty() {
        return None;
    }
    let has_status =
        |status: &str| entries.iter().any(|entry| entry.status == status);
    let has_bucket =
        |bucket: &str| entries.iter().any(|entry| entry.bucket == bucket);

    if has_status(QUESTION) || has_status(WAITING_INPUT) {
        return Some(QUESTION);
    }
    if let Some(pending) = PENDING_REVIEW_STATUSES
        .into_iter()
        .find(|status| has_status(status))
    {
        return Some(pending);
    }
    // Only holds and interruptions can remain here. A label-only entry is
    // skipped because it may be the authored label of a finished monitor.
    let stopped: BTreeSet<&str> = entries
        .iter()
        .filter(|entry| entry.bucket == "Stopped" && !entry.label_only)
        .map(|entry| entry.status)
        .collect();
    match stopped.len() {
        0 => {}
        1 => return stopped.first().copied(),
        _ => return Some(QUESTION),
    }
    Some(if has_bucket("Failed") || has_status(KILLED) {
        "FAILED"
    } else if has_bucket("Running") || has_bucket("Starting") {
        "RUNNING"
    } else if has_bucket("Queued") {
        "QUEUED"
    } else if has_bucket("Waiting") {
        "WAITING"
    } else if entries.iter().all(|entry| entry.bucket == "Done") {
        if has_status(CANCELED) {
            CANCELED
        } else {
            "DONE"
        }
    } else {
        "RUNNING"
    })
}

/// Return the first two indexes for which `matches` holds.
fn first_two(
    entries: &[ResolvedEntry<'_>],
    matches: impl Fn(&ResolvedEntry<'_>) -> bool,
) -> (Option<usize>, Option<usize>) {
    let mut indexes = entries
        .iter()
        .enumerate()
        .filter(|(_, entry)| matches(entry))
        .map(|(index, _)| index);
    (indexes.next(), indexes.next())
}

fn clan_source_index(
    entries: &[ResolvedEntry<'_>],
    aggregate_bucket: &str,
) -> Option<usize> {
    if entries.iter().any(|entry| entry.label_only) {
        return None;
    }
    // A member that needs the user outranks running and failed members, and a
    // second one makes any single label misleading.
    match first_two(entries, |entry| entry.needs_user()) {
        (None, _) => {}
        (Some(index), None) if entries[index].bucket == "Stopped" => {
            return Some(index);
        }
        _ => return None,
    }
    let (Some(index), None) = first_two(entries, |entry| entry.is_active())
    else {
        return None;
    };
    let bucket = match entries[index].bucket {
        "Starting" => "Running",
        bucket => bucket,
    };
    (bucket == aggregate_bucket).then_some(index)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(status: &str, bucket: &str) -> AgentGroupStatusEntryWire {
        AgentGroupStatusEntryWire {
            status: status.to_string(),
            effective_bucket: Some(bucket.to_string()),
            live_monitor: false,
        }
    }

    fn monitor(status: &str) -> AgentGroupStatusEntryWire {
        AgentGroupStatusEntryWire {
            live_monitor: true,
            ..entry(status, "Running")
        }
    }

    fn label(status: &str) -> AgentGroupStatusEntryWire {
        AgentGroupStatusEntryWire {
            status: status.to_string(),
            ..Default::default()
        }
    }

    fn assert_group(
        entries: &[AgentGroupStatusEntryWire],
        status: &str,
        bucket: &str,
        source: Option<usize>,
    ) {
        let expected = AgentGroupStatusWire {
            status: Some(status.to_string()),
            bucket: Some(bucket.to_string()),
            clan_source_index: source,
        };
        assert_eq!(
            aggregate_agent_group_status(entries),
            expected,
            "{entries:?}"
        );
    }

    #[test]
    fn empty_group_has_no_status() {
        assert_eq!(
            aggregate_agent_group_status(&[]),
            AgentGroupStatusWire::default()
        );
    }

    #[test]
    fn bucket_representatives_round_trip() {
        for bucket in [
            "Stopped", "Failed", "Starting", "Running", "Queued", "Waiting",
            "Done",
        ] {
            let (name, status) = bucket_representative(bucket).unwrap();
            assert_eq!(name, bucket);
            assert_eq!(status_bucket_for_status(status), bucket);
        }
        assert_eq!(bucket_representative("Bogus"), None);
    }

    #[test]
    fn lone_stopped_member_outranks_every_sibling() {
        let gate = entry("UPDATE SASE?", "Stopped");
        for siblings in [
            vec![entry("RUNNING", "Running")],
            vec![entry("STARTING", "Starting")],
            vec![entry("FAILED", "Failed")],
            vec![entry("DONE", "Done")],
            vec![entry("RUNNING", "Running"), entry("TESTING", "Running")],
            // The reported clan: `[S1 R1 W2 D4]`.
            vec![
                entry("RUNNING", "Running"),
                entry("WAITING", "Waiting"),
                entry("WAITING", "Waiting"),
                entry("DONE", "Done"),
                entry("DONE", "Done"),
                entry("DONE", "Done"),
                entry("DONE", "Done"),
            ],
        ] {
            let last = siblings.len();
            let mut entries = siblings;
            entries.push(gate.clone());
            assert_group(&entries, "QUESTION", "Stopped", Some(last));
            entries.rotate_right(1);
            assert_group(&entries, "QUESTION", "Stopped", Some(0));
        }
    }

    #[test]
    fn several_requests_for_the_user_have_no_source() {
        let gate = entry("UPDATE SASE?", "Stopped");
        for (other, status) in [
            (gate.clone(), "QUESTION"),
            (entry("QUESTION", "Stopped"), "QUESTION"),
            (entry("WAITING INPUT", "Running"), "QUESTION"),
            (entry("HIJACKED", "Stopped"), "QUESTION"),
        ] {
            assert_group(&[gate.clone(), other], status, "Stopped", None);
        }
        assert_group(
            &[entry("PLAN", "Stopped"), entry("TALE", "Stopped")],
            "TALE",
            "Stopped",
            None,
        );
    }

    #[test]
    fn waiting_input_mirrors_only_when_its_bucket_is_stopped() {
        assert_group(
            &[entry("WAITING INPUT", "Running"), entry("DONE", "Done")],
            "QUESTION",
            "Stopped",
            None,
        );
        assert_group(
            &[entry("WAITING INPUT", "Stopped"), entry("DONE", "Done")],
            "QUESTION",
            "Stopped",
            Some(0),
        );
    }

    #[test]
    fn live_monitor_label_is_running_work() {
        let gate = entry("UPDATE SASE?", "Stopped");
        for name in ["QUESTION", "WAITING INPUT", "PLAN", "KILLED"] {
            assert_group(
                &[monitor(name), entry("DONE", "Done")],
                "RUNNING",
                "Running",
                Some(0),
            );
            assert_group(
                &[monitor(name), gate.clone()],
                "QUESTION",
                "Stopped",
                Some(1),
            );
            assert_group(
                &[monitor(name), entry("RUNNING", "Running")],
                "RUNNING",
                "Running",
                None,
            );
        }
    }

    #[test]
    fn live_monitor_flag_needs_a_running_bucket() {
        let settled = AgentGroupStatusEntryWire {
            live_monitor: true,
            ..entry("QUESTION", "Stopped")
        };
        assert_group(&[settled], "QUESTION", "Stopped", Some(0));
    }

    #[test]
    fn explicit_bucket_overrides_the_status() {
        assert_group(
            &[entry("QUESTION", "Running"), entry("DONE", "Done")],
            "RUNNING",
            "Running",
            Some(0),
        );
        assert_group(
            &[entry("TALE APPROVED", "Done"), entry("INTERRUPTED", "Done")],
            "DONE",
            "Done",
            None,
        );
        assert_group(
            &[entry("INTERRUPTED", "Done"), entry("TESTING", "Running")],
            "RUNNING",
            "Running",
            Some(1),
        );
    }

    #[test]
    fn remaining_stopped_statuses_rank_between_review_and_failure() {
        for status in ["HIJACKED", "INTERRUPTED"] {
            let stopped = entry(status, "Stopped");
            for sibling in [
                entry("DONE", "Done"),
                entry("RUNNING", "Running"),
                entry("FAILED", "Failed"),
                entry("KILLED", "Running"),
            ] {
                assert_group(
                    &[sibling, stopped.clone()],
                    status,
                    "Stopped",
                    Some(1),
                );
            }
            for review in ["PLAN", "QUESTION"] {
                assert_group(
                    &[stopped.clone(), entry(review, "Stopped")],
                    review,
                    "Stopped",
                    None,
                );
            }
            assert_group(
                &[stopped.clone(), stopped.clone()],
                status,
                "Stopped",
                None,
            );
        }
        let mut mixed = [
            entry("HIJACKED", "Stopped"),
            entry("INTERRUPTED", "Stopped"),
        ];
        assert_group(&mixed, "QUESTION", "Stopped", None);
        mixed.reverse();
        assert_group(&mixed, "QUESTION", "Stopped", None);
    }

    #[test]
    fn lone_active_member_rules_apply_when_nobody_needs_the_user() {
        for (active, status, bucket) in [
            (entry("TESTING", "Running"), "RUNNING", "Running"),
            (entry("STARTING", "Starting"), "RUNNING", "Running"),
            (entry("TESTED", "Failed"), "FAILED", "Failed"),
        ] {
            assert_group(
                &[
                    entry("DONE", "Done"),
                    entry("WAITING", "Waiting"),
                    entry("QUEUED", "Queued"),
                    active,
                ],
                status,
                bucket,
                Some(3),
            );
        }
        assert_group(
            &[entry("TESTED", "Failed"), entry("RUNNING", "Running")],
            "FAILED",
            "Failed",
            None,
        );
        assert_group(
            &[entry("STARTING", "Starting"), entry("RUNNING", "Running")],
            "RUNNING",
            "Running",
            None,
        );
        assert_group(
            &[entry("KILLED", "Running"), entry("DONE", "Done")],
            "FAILED",
            "Failed",
            None,
        );
    }

    #[test]
    fn idle_groups_have_no_source() {
        for (statuses, status, bucket) in [
            (vec!["QUEUED", "WAITING", "DONE"], "QUEUED", "Queued"),
            (vec!["WAITING", "DONE"], "WAITING", "Waiting"),
            (vec!["DONE", "STOPPED", "PLAN REJECTED"], "DONE", "Done"),
            (vec!["DONE", "STOPPED"], "DONE", "Done"),
            (vec!["CANCELED"], "CANCELED", "Done"),
            (vec!["DONE", "CANCELED"], "CANCELED", "Done"),
            (vec!["CANCELED", "DONE", "STOPPED"], "CANCELED", "Done"),
        ] {
            let entries: Vec<_> = statuses
                .into_iter()
                .map(|text| entry(text, status_bucket_for_status(text)))
                .collect();
            assert_group(&entries, status, bucket, None);
        }
    }

    #[test]
    fn higher_priorities_outrank_canceled_in_a_group() {
        let canceled = entry("CANCELED", "Done");
        for (other, status, bucket, source) in [
            (entry("QUESTION", "Stopped"), "QUESTION", "Stopped", Some(1)),
            (
                entry("WAITING INPUT", "Running"),
                "QUESTION",
                "Stopped",
                None,
            ),
            (entry("PLAN", "Stopped"), "PLAN", "Stopped", Some(1)),
            (entry("LEGEND", "Stopped"), "LEGEND", "Stopped", Some(1)),
            (entry("HIJACKED", "Stopped"), "HIJACKED", "Stopped", Some(1)),
            (entry("FAILED", "Failed"), "FAILED", "Failed", Some(1)),
            (entry("KILLED", "Running"), "FAILED", "Failed", None),
            (entry("RUNNING", "Running"), "RUNNING", "Running", Some(1)),
            (entry("STARTING", "Starting"), "RUNNING", "Running", Some(1)),
            (monitor("CANCELED"), "RUNNING", "Running", Some(1)),
            (entry("QUEUED", "Queued"), "QUEUED", "Queued", None),
            (entry("WAITING", "Waiting"), "WAITING", "Waiting", None),
        ] {
            assert_group(&[canceled.clone(), other], status, bucket, source);
        }
        assert_group(
            &[entry("CANCELED", "Stopped"), entry("DONE", "Done")],
            "QUESTION",
            "Stopped",
            Some(0),
        );
        assert_group(
            &[label("CANCELED"), label("DONE")],
            "CANCELED",
            "Done",
            None,
        );
        assert_group(&[label("STOPPED"), label("DONE")], "DONE", "Done", None);
    }

    #[test]
    fn label_only_groups_ignore_authored_stopped_labels() {
        for (statuses, status, bucket) in [
            (vec!["INTERRUPTED", "RUNNING"], "RUNNING", "Running"),
            (vec!["INTERRUPTED", "FAILED"], "FAILED", "Failed"),
            (vec!["HIJACKED", "WAITING"], "WAITING", "Waiting"),
            (vec!["HIJACKED", "DONE"], "RUNNING", "Running"),
            (vec!["QUEUED", "KILLED"], "FAILED", "Failed"),
            (vec!["WAITING INPUT", "FAILED"], "QUESTION", "Stopped"),
            (vec!["PLAN", "LEGEND", "EPIC"], "LEGEND", "Stopped"),
            (vec!["TESTING"], "RUNNING", "Running"),
        ] {
            let entries: Vec<_> = statuses.into_iter().map(label).collect();
            assert_group(&entries, status, bucket, None);
        }
    }

    #[test]
    fn unknown_bucket_is_treated_as_label_only() {
        assert_group(
            &[entry("INTERRUPTED", "Bogus"), entry("DONE", "Done")],
            "RUNNING",
            "Running",
            None,
        );
    }

    #[test]
    fn entry_defaults_are_label_only() {
        let parsed: AgentGroupStatusEntryWire =
            serde_json::from_str(r#"{"status":"RUNNING"}"#).unwrap();
        assert_eq!(parsed, label("RUNNING"));
    }
}
