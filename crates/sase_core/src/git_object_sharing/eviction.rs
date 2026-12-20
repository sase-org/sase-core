//! Pure eviction policy for disposable Git mirrors.

use super::policy_wire::{
    require_policy_schema, GitMirrorEvictionDecisionWire,
    GitMirrorEvictionRequestWire, GitMirrorEvictionResultWire,
    GitObjectSharingPolicyError, GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
};

/// Return one decision per mirror in LRU order. The caller observes link
/// counts and locks, and rechecks containment before removing anything.
pub fn decide_git_mirror_eviction(
    request: &GitMirrorEvictionRequestWire,
) -> Result<GitMirrorEvictionResultWire, GitObjectSharingPolicyError> {
    require_policy_schema(request.schema_version)?;
    let mut entries: Vec<_> = request.entries.iter().collect();
    entries.sort_by_key(|entry| (entry.last_used, &entry.key));

    // Held mirrors still occupy space. Sum in a wider type so subtracting
    // an eviction from a large inventory cannot understate what remains.
    let mut physical: u128 = entries
        .iter()
        .map(|entry| u128::from(entry.physical_bytes))
        .sum();
    let mut shortfall = request
        .available_bytes
        .zip(request.target_available_bytes)
        .map_or(0, |(available, target)| target.saturating_sub(available));

    let mut decisions = Vec::with_capacity(entries.len());
    for entry in entries {
        // A missing stamp sorts first but does not establish an idle age.
        let expired = request.idle_ttl_seconds > 0
            && entry.last_used.is_some_and(|last| {
                request.now.saturating_sub(last) >= request.idle_ttl_seconds
            });
        let (evict, reason) = if !entry.contained {
            (false, "uncontained")
        } else if entry.busy {
            (false, "busy")
        } else if expired {
            (true, "idle_ttl")
        } else if request.cap_bytes > 0
            && physical > u128::from(request.cap_bytes)
        {
            (true, "over_cap")
        } else if shortfall > 0 && entry.exclusive_bytes > 0 {
            (true, "pressure")
        } else {
            (false, "keep")
        };
        if evict {
            // Hardlinked packs leave the cache but stay on disk in clones.
            physical -= u128::from(entry.physical_bytes);
            shortfall = shortfall.saturating_sub(entry.exclusive_bytes);
        }
        decisions.push(GitMirrorEvictionDecisionWire {
            key: entry.key.clone(),
            evict,
            reason: reason.to_owned(),
        });
    }
    Ok(GitMirrorEvictionResultWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        decisions,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::git_object_sharing::GitMirrorEntryWire;

    fn entry(
        key: &str,
        last_used: Option<u64>,
        exclusive_bytes: u64,
    ) -> GitMirrorEntryWire {
        GitMirrorEntryWire {
            key: key.into(),
            physical_bytes: 100,
            exclusive_bytes,
            last_used,
            busy: false,
            contained: true,
        }
    }

    fn request(
        entries: Vec<GitMirrorEntryWire>,
    ) -> GitMirrorEvictionRequestWire {
        GitMirrorEvictionRequestWire {
            schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
            now: 1_000,
            cap_bytes: 0,
            idle_ttl_seconds: 0,
            available_bytes: None,
            target_available_bytes: None,
            entries,
        }
    }

    fn check(
        request: &GitMirrorEvictionRequestWire,
        expected: &[(&str, bool, &str)],
    ) {
        let result = decide_git_mirror_eviction(request).unwrap();
        let actual: Vec<_> = result
            .decisions
            .iter()
            .map(|d| (d.key.as_str(), d.evict, d.reason.as_str()))
            .collect();
        assert_eq!(actual, expected);
    }

    #[test]
    fn cap_uses_physical_bytes_in_lru_order_with_stable_ties() {
        let mut facts = request(vec![
            entry("b", Some(10), 80),
            entry("a", Some(10), 0),
            entry("z", None, 0),
            entry("c", Some(0), 20),
        ]);
        facts.cap_bytes = 100;
        check(
            &facts,
            &[
                ("z", true, "over_cap"),
                ("c", true, "over_cap"),
                ("a", true, "over_cap"),
                ("b", false, "keep"),
            ],
        );
    }

    #[test]
    fn ttl_needs_a_known_age_at_least_the_limit() {
        let mut facts = request(vec![
            entry("future", Some(1_001), 50),
            entry("missing", None, 50),
            entry("fresh", Some(901), 50),
            entry("expired", Some(900), 50),
        ]);
        facts.idle_ttl_seconds = 100;
        check(
            &facts,
            &[
                ("missing", false, "keep"),
                ("expired", true, "idle_ttl"),
                ("fresh", false, "keep"),
                ("future", false, "keep"),
            ],
        );
    }

    #[test]
    fn ttl_and_cap_evictions_credit_only_exclusive_bytes_toward_pressure() {
        let mut facts = request(vec![
            entry("expired", Some(1), 5),
            entry("over", Some(910), 10),
            entry("linked", Some(920), 0),
            entry("partial", Some(930), 5),
            entry("new", Some(940), 100),
        ]);
        facts.idle_ttl_seconds = 100;
        facts.cap_bytes = 300;
        facts.available_bytes = Some(80);
        facts.target_available_bytes = Some(100);
        check(
            &facts,
            &[
                ("expired", true, "idle_ttl"),
                ("over", true, "over_cap"),
                ("linked", false, "keep"),
                ("partial", true, "pressure"),
                ("new", false, "keep"),
            ],
        );
    }

    #[test]
    fn protected_mirrors_count_against_the_cap_but_never_free_space() {
        let mut busy = entry("busy", Some(0), 100);
        busy.busy = true;
        let mut outside = entry("outside", Some(1), 100);
        outside.contained = false;
        let mut facts = request(vec![
            busy,
            outside,
            entry("over", Some(998), 10),
            entry("partial", Some(999), 10),
        ]);
        facts.idle_ttl_seconds = 100;
        facts.cap_bytes = 300;
        facts.available_bytes = Some(0);
        facts.target_available_bytes = Some(20);
        check(
            &facts,
            &[
                ("busy", false, "busy"),
                ("outside", false, "uncontained"),
                ("over", true, "over_cap"),
                ("partial", true, "pressure"),
            ],
        );
    }

    #[test]
    fn disabled_limits_and_no_observed_shortfall_hold_everything() {
        let mut facts = request(vec![entry("old", Some(0), 100)]);
        for (available, target) in [
            (None, None),
            (None, Some(100)),
            (Some(1), None),
            (Some(100), Some(100)),
            (Some(101), Some(100)),
        ] {
            facts.available_bytes = available;
            facts.target_available_bytes = target;
            check(&facts, &[("old", false, "keep")]);
        }
    }

    #[test]
    fn inventory_sum_can_exceed_u64() {
        let mut huge = entry("large", Some(1), 0);
        huge.physical_bytes = u64::MAX;
        let mut facts = request(vec![huge, entry("small", Some(2), 0)]);
        facts.cap_bytes = 50;
        check(
            &facts,
            &[("large", true, "over_cap"), ("small", true, "over_cap")],
        );
    }

    #[test]
    fn empty_inventory_still_checks_the_schema() {
        let mut facts = request(vec![]);
        check(&facts, &[]);
        facts.schema_version += 1;
        assert!(matches!(
            decide_git_mirror_eviction(&facts),
            Err(GitObjectSharingPolicyError::Schema { .. })
        ));
    }
}
