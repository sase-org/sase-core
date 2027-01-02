//! Agent status buckets and archive outcomes.
//!
//! This is the one status table for archive outcome: it moves the live
//! status-bucket match from `sase.agent.status_buckets` into the core so the
//! archive corpus and every frontend derive the same bucket. Callers pass the
//! canonical status text (Python strips presentation glyphs first); the match
//! itself is case-sensitive. The live table now delegates here for the
//! `NOT ADOPTED` word.

/// Map a canonical agent status to its live status bucket.
///
/// `canonical_status` must already be glyph-stripped. Every other bucket maps
/// to `"Running"`, mirroring the Python table this was moved from.
pub fn status_bucket_for_status(canonical_status: &str) -> &'static str {
    match canonical_status {
        "DONE" | "PLAN DONE" | "TALE DONE" | "PLAN REJECTED"
        | "EPIC CREATED" | "LEGEND CREATED" | "STOPPED" | "CANCELED"
        | "FEEDBACK" => "Done",
        "EPIC"
        | "TALE"
        | "PLAN"
        | "LEGEND"
        | "QUESTION"
        | "HIJACKED"
        | "INTERRUPTED"
        | crate::agent_hijack::REBOOT_PAUSED_STATUS => "Stopped",
        "STARTING" => "Starting",
        "PLAN APPROVED" | "TALE APPROVED" | "EPIC APPROVED"
        | "LEGEND APPROVED" | "WORKING PLAN" | "WORKING TALE" | "ANSWERED"
        | "ESCALATED" | "CONTINUED" => "Running",
        "QUEUED" => "Queued",
        "WAITING" => "Waiting",
        "NOT ADOPTED" => "Failed",
        _ if canonical_status == "PLAN FAILED"
            || canonical_status == "EPIC FAILED"
            || canonical_status == "LEGEND FAILED"
            || canonical_status.starts_with("FAILED") =>
        {
            "Failed"
        }
        _ => "Running",
    }
}

/// Derive the archive outcome from the status bucket: `Done` becomes `done`,
/// `Failed` becomes `failed`, and every other bucket becomes `interrupted`.
///
/// Exception: `CANCELED` lives in the `Done` live bucket so a canceled task's
/// agent stays quiet under Done instead of demanding attention, yet its work
/// was cut short rather than completed. Returning `interrupted` lets the
/// archive render `○ WAS CANCELED`; restart decisions read separate facts,
/// including the stop request and bead cancellation.
pub fn archive_outcome_for_status(canonical_status: &str) -> &'static str {
    if canonical_status == "CANCELED" {
        return "interrupted";
    }
    match status_bucket_for_status(canonical_status) {
        "Done" => "done",
        "Failed" => "failed",
        _ => "interrupted",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_statuses_bucket_as_done() {
        for status in [
            "DONE",
            "PLAN DONE",
            "TALE DONE",
            "PLAN REJECTED",
            "EPIC CREATED",
            "LEGEND CREATED",
            "STOPPED",
            "CANCELED",
            "FEEDBACK",
        ] {
            assert_eq!(status_bucket_for_status(status), "Done", "{status}");
        }
    }

    #[test]
    fn input_pause_statuses_bucket_as_stopped() {
        for status in [
            "EPIC",
            "TALE",
            "PLAN",
            "LEGEND",
            "QUESTION",
            "HIJACKED",
            "INTERRUPTED",
        ] {
            assert_eq!(status_bucket_for_status(status), "Stopped", "{status}");
        }
    }

    #[test]
    fn handoff_and_transient_statuses_bucket_as_running() {
        for status in [
            "PLAN APPROVED",
            "LEGEND APPROVED",
            "TALE APPROVED",
            "WORKING PLAN",
            "WORKING TALE",
            "ANSWERED",
            "ESCALATED",
            "CONTINUED",
            "RUNNING",
            "RETRYING",
            "TESTING",
            "UNKNOWN",
        ] {
            assert_eq!(status_bucket_for_status(status), "Running", "{status}");
        }
    }

    #[test]
    fn scheduled_statuses_keep_their_own_buckets() {
        assert_eq!(status_bucket_for_status("STARTING"), "Starting");
        assert_eq!(status_bucket_for_status("QUEUED"), "Queued");
        assert_eq!(status_bucket_for_status("WAITING"), "Waiting");
    }

    #[test]
    fn failure_statuses_bucket_as_failed() {
        for status in [
            "FAILED",
            "FAILED RETRY",
            "PLAN FAILED",
            "EPIC FAILED",
            "LEGEND FAILED",
        ] {
            assert_eq!(status_bucket_for_status(status), "Failed", "{status}");
        }
    }

    #[test]
    fn not_adopted_buckets_as_failed() {
        assert_eq!(status_bucket_for_status("NOT ADOPTED"), "Failed");
        assert_eq!(archive_outcome_for_status("NOT ADOPTED"), "failed");
    }

    #[test]
    fn done_bucket_means_done_outcome() {
        for status in ["DONE", "TALE DONE", "EPIC CREATED", "STOPPED"] {
            assert_eq!(archive_outcome_for_status(status), "done", "{status}");
        }
    }

    #[test]
    fn canceled_buckets_as_done_but_archives_as_interrupted() {
        assert_eq!(status_bucket_for_status("CANCELED"), "Done");
        assert_eq!(archive_outcome_for_status("CANCELED"), "interrupted");
    }

    #[test]
    fn failed_bucket_means_failed_outcome() {
        for status in ["FAILED", "PLAN FAILED"] {
            assert_eq!(
                archive_outcome_for_status(status),
                "failed",
                "{status}"
            );
        }
    }

    #[test]
    fn every_other_bucket_means_interrupted_outcome() {
        for status in [
            "RUNNING",
            "STARTING",
            "QUEUED",
            "WAITING",
            "QUESTION",
            "PLAN",
            "PLAN APPROVED",
            "UNKNOWN",
        ] {
            assert_eq!(
                archive_outcome_for_status(status),
                "interrupted",
                "{status}"
            );
        }
    }
}
