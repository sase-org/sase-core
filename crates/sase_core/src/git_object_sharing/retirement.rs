//! Whole-store retirement: hold unless section-6 evidence is complete.

use super::policy_wire::{
    require_policy_schema, GitObjectSharingPolicyError,
    GitObjectStoreRetirementDecisionWire, GitObjectStoreRetirementRequestWire,
    GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
    GIT_OBJECT_STORE_RETIREMENT_IDLE_DAYS, RETIRE_REASON_AMBIGUOUS,
    RETIRE_REASON_BUSY, RETIRE_REASON_FACTS_CHANGED, RETIRE_REASON_IDLE_WINDOW,
    RETIRE_REASON_INCOMPLETE_EVIDENCE, RETIRE_REASON_INVENTORY,
    RETIRE_REASON_MANIFEST, RETIRE_REASON_MISSING_PATH,
    RETIRE_REASON_NEWLY_USED, RETIRE_REASON_PIN, RETIRE_REASON_PRIMARY,
    RETIRE_REASON_READY, RETIRE_REASON_REFERENCES, RETIRE_REASON_RESERVATIONS,
    RETIRE_REASON_UNCONTAINED,
};

pub fn decide_git_object_store_retirement(
    request: &GitObjectStoreRetirementRequestWire,
) -> Result<GitObjectStoreRetirementDecisionWire, GitObjectSharingPolicyError> {
    require_policy_schema(request.schema_version)?;
    if request.is_primary {
        return Ok(hold(
            RETIRE_REASON_PRIMARY,
            "a primary checkout is never retired as a shared store",
        ));
    }
    if request.facts_changed {
        return Ok(hold(
            RETIRE_REASON_FACTS_CHANGED,
            "project facts changed after they were collected",
        ));
    }
    if request.ambiguous {
        return Ok(hold(
            RETIRE_REASON_AMBIGUOUS,
            "ambiguous store identity or inventory holds retirement",
        ));
    }
    if request.busy {
        return Ok(hold(RETIRE_REASON_BUSY, "store is busy"));
    }
    if request.newly_used {
        return Ok(hold(
            RETIRE_REASON_NEWLY_USED,
            "store was used after the idle observation",
        ));
    }
    if !request.store_path_exists {
        return Ok(hold(
            RETIRE_REASON_MISSING_PATH,
            "a missing path alone never proves the store can be deleted",
        ));
    }
    if !request.store_contained {
        return Ok(hold(
            RETIRE_REASON_UNCONTAINED,
            "store path is not contained in the managed store root",
        ));
    }
    if !request.manifest_intact {
        return Ok(hold(
            RETIRE_REASON_MANIFEST,
            "retirement requires an intact identity manifest",
        ));
    }
    match request.pin_link_count {
        None => {
            return Ok(hold(
                RETIRE_REASON_INCOMPLETE_EVIDENCE,
                "pin link count was not observed",
            ));
        }
        Some(1) => {}
        Some(count) => {
            return Ok(hold(
                RETIRE_REASON_PIN,
                format!(
                    "pin link count {count} is not the idle store-only link"
                ),
            ));
        }
    }
    if request.has_reservations {
        return Ok(hold(
            RETIRE_REASON_RESERVATIONS,
            "cross-device or other reservations are still recorded",
        ));
    }
    match request.inventory_scan.trim() {
        "complete" => {}
        "partial" | "missing" | "unreadable" => {
            return Ok(hold(
                RETIRE_REASON_INVENTORY,
                format!(
                    "host-wide borrower inventory is {}",
                    request.inventory_scan.trim()
                ),
            ));
        }
        other => {
            return Ok(hold(
                RETIRE_REASON_INCOMPLETE_EVIDENCE,
                format!("unknown inventory scan status {other}"),
            ));
        }
    }
    if request.borrower_references != 0 {
        return Ok(hold(
            RETIRE_REASON_REFERENCES,
            format!(
                "{} borrower reference(s) remain, including idle, disabled, move, rescue, and quarantine paths",
                request.borrower_references
            ),
        ));
    }
    if request.idle_days < GIT_OBJECT_STORE_RETIREMENT_IDLE_DAYS {
        return Ok(hold(
            RETIRE_REASON_IDLE_WINDOW,
            format!(
                "store idle {} day(s) is below the {}-day reuse window",
                request.idle_days, GIT_OBJECT_STORE_RETIREMENT_IDLE_DAYS
            ),
        ));
    }
    Ok(GitObjectStoreRetirementDecisionWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        retire: true,
        reason: RETIRE_REASON_READY.to_string(),
        detail: "positive evidence allows whole-store retirement".to_string(),
    })
}

fn hold(
    reason: &str,
    detail: impl Into<String>,
) -> GitObjectStoreRetirementDecisionWire {
    GitObjectStoreRetirementDecisionWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        retire: false,
        reason: reason.to_string(),
        detail: detail.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ready() -> GitObjectStoreRetirementRequestWire {
        GitObjectStoreRetirementRequestWire {
            schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
            idle_days: GIT_OBJECT_STORE_RETIREMENT_IDLE_DAYS,
            manifest_intact: true,
            pin_link_count: Some(1),
            has_reservations: false,
            inventory_scan: "complete".to_string(),
            borrower_references: 0,
            store_path_exists: true,
            store_contained: true,
            busy: false,
            newly_used: false,
            ambiguous: false,
            is_primary: false,
            facts_changed: false,
        }
    }

    #[test]
    fn positive_evidence_permits_whole_store_retirement() {
        let decision = decide_git_object_store_retirement(&ready()).unwrap();
        assert!(decision.retire);
        assert_eq!(decision.reason, RETIRE_REASON_READY);
    }

    fn holds_with(
        reason: &str,
        mutate: impl FnOnce(&mut GitObjectStoreRetirementRequestWire),
    ) {
        let mut request = ready();
        mutate(&mut request);
        let decision = decide_git_object_store_retirement(&request).unwrap();
        assert!(!decision.retire, "{reason}");
        assert_eq!(decision.reason, reason, "{reason}");
    }

    #[test]
    fn incomplete_or_live_evidence_holds() {
        holds_with(RETIRE_REASON_IDLE_WINDOW, |r| r.idle_days = 6);
        holds_with(RETIRE_REASON_MANIFEST, |r| r.manifest_intact = false);
        holds_with(RETIRE_REASON_PIN, |r| r.pin_link_count = Some(2));
        holds_with(RETIRE_REASON_INCOMPLETE_EVIDENCE, |r| {
            r.pin_link_count = None
        });
        holds_with(RETIRE_REASON_RESERVATIONS, |r| r.has_reservations = true);
        holds_with(RETIRE_REASON_INVENTORY, |r| {
            r.inventory_scan = "partial".to_string()
        });
        holds_with(RETIRE_REASON_REFERENCES, |r| r.borrower_references = 1);
        holds_with(RETIRE_REASON_MISSING_PATH, |r| r.store_path_exists = false);
        holds_with(RETIRE_REASON_UNCONTAINED, |r| r.store_contained = false);
        holds_with(RETIRE_REASON_BUSY, |r| r.busy = true);
        holds_with(RETIRE_REASON_PRIMARY, |r| r.is_primary = true);
        holds_with(RETIRE_REASON_FACTS_CHANGED, |r| r.facts_changed = true);
    }

    #[test]
    fn missing_path_does_not_retire_even_with_other_evidence() {
        let mut request = ready();
        request.store_path_exists = false;
        let decision = decide_git_object_store_retirement(&request).unwrap();
        assert!(!decision.retire);
        assert_eq!(decision.reason, RETIRE_REASON_MISSING_PATH);
    }
}
