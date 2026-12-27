//! The bead a run works on, and the close that delivers it.
//!
//! A run is itself a bead. It can name one other bead in the same store as
//! the thing it works on, and closing the run as `done` can then close that
//! bead too. The link is not a parent: a task bead cannot have one.

use serde::{Deserialize, Serialize};

use super::wire::BeadError;

/// The named bead closes when the run closes `done` with a `done` return.
pub const BEAD_WORKS_ON_CLOSE_WHEN_DONE: &str = "when_done";
/// The named bead stays open however the run ends.
pub const BEAD_WORKS_ON_CLOSE_NEVER: &str = "never";

const DELIVERED_BY_PREFIX: &str = "delivered by ";

/// The bead a run works on. Set when the run is created, and never changed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeadWorksOnWire {
    pub bead_id: String,
    /// Kept as text, not an enum, so a value written by a later version
    /// still loads and survives a rewrite. Ask [`Self::closes_when_done`]
    /// instead of comparing it.
    pub close: String,
}

impl BeadWorksOnWire {
    /// Whether the named bead closes with the run. A value this version does
    /// not know counts as `never`.
    pub fn closes_when_done(&self) -> bool {
        self.close == BEAD_WORKS_ON_CLOSE_WHEN_DONE
    }

    /// Refuse a `close` value that a new bead may not carry. Stored beads are
    /// never checked this way: they may come from a later version.
    pub(crate) fn validate_new_close(&self) -> Result<(), BeadError> {
        if self.closes_when_done() || self.close == BEAD_WORKS_ON_CLOSE_NEVER {
            return Ok(());
        }
        Err(BeadError::validation(format!(
            "works_on close must be {BEAD_WORKS_ON_CLOSE_WHEN_DONE} or {BEAD_WORKS_ON_CLOSE_NEVER}: got {:?}",
            self.close
        )))
    }
}

/// Close reason of a bead that `run_id` delivered.
pub(crate) fn delivered_close_reason(run_id: &str) -> String {
    format!("{DELIVERED_BY_PREFIX}{run_id}")
}

/// The run that delivered a bead, read from the bead's close reason.
///
/// `None` means something other than a run closed the bead.
pub fn bead_delivered_by(close_reason: Option<&str>) -> Option<&str> {
    close_reason?
        .strip_prefix(DELIVERED_BY_PREFIX)
        .filter(|run_id| {
            !run_id.is_empty() && !run_id.contains(char::is_whitespace)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn delivered_by_reads_only_the_reason_core_writes() {
        let reason = delivered_close_reason("sase-26a");
        assert_eq!(reason, "delivered by sase-26a");
        assert_eq!(bead_delivered_by(Some(&reason)), Some("sase-26a"));
        for other in [
            None,
            Some(""),
            Some("delivered by "),
            Some("delivered by the night shift"),
            Some("not delivered by sase-26a"),
            Some("delegated work landed"),
        ] {
            assert_eq!(bead_delivered_by(other), None, "{other:?}");
        }
    }

    #[test]
    fn an_unknown_close_value_loads_unchanged_and_means_never() {
        let stored = json!({"bead_id": "sase-lk", "close": "on_accept"});
        let works_on: BeadWorksOnWire =
            serde_json::from_value(stored.clone()).unwrap();
        assert!(!works_on.closes_when_done());
        assert!(works_on.validate_new_close().is_err());
        assert_eq!(serde_json::to_value(&works_on).unwrap(), stored);
    }
}
