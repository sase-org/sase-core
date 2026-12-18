//! Typed floor decisions over a ranked size ladder.
//!
//! [`escalation_decision`] answers `proceed`, `escalate`, or `fail_open` for
//! a trigger. Unknown ranks below every floor; the decision never downgrades
//! (a floor target equal to, or dominated by, the current concrete means
//! `proceed`) and never applies hijack's top-rung Switch.

use super::rank::{
    capability_rung_index, effort_rank, facts_inputs,
    normalize_capability_rung, split_concrete_effort, split_provider_model,
};
use super::wire::{
    CapabilityPolicyWire, CrossProviderPolicy, EscalationDecisionRequestWire,
    EscalationDecisionWire, EscalationTrigger, EscalationVerdict,
    CAPABILITY_RUNG_WIRE_SCHEMA_VERSION,
};

/// Floor rung for a trigger. `None` disables the trigger.
fn floor_for(
    trigger: EscalationTrigger,
    policy: &CapabilityPolicyWire,
) -> Option<String> {
    let raw = match trigger {
        EscalationTrigger::Question => policy.floors.question.as_deref(),
        EscalationTrigger::TalePlan => policy.floors.tale_plan.as_deref(),
        EscalationTrigger::EpicPlan => policy.floors.epic_plan.as_deref(),
        EscalationTrigger::LegendPlan => policy.floors.legend_plan.as_deref(),
        EscalationTrigger::Strand => policy.floors.strand.as_deref(),
        EscalationTrigger::Voluntary => policy.floors.voluntary.as_deref(),
    }?;
    let normalized = normalize_capability_rung(raw);
    if normalized.is_empty() {
        None
    } else {
        Some(normalized)
    }
}

/// Deterministic digest of the policy inputs so a qualification survives
/// provider disables and config drift.
pub fn capability_policy_digest(policy: &CapabilityPolicyWire) -> String {
    let ladder: Vec<String> = policy
        .ladder
        .iter()
        .map(|rung| normalize_capability_rung(rung))
        .collect();
    let floor = |value: &Option<String>| match value {
        Some(raw) => {
            let normalized = normalize_capability_rung(raw);
            if normalized.is_empty() {
                "-".to_owned()
            } else {
                normalized
            }
        }
        None => "-".to_owned(),
    };
    let cross = match policy.cross_provider {
        CrossProviderPolicy::FloorAliasFallback => "floor_alias_fallback",
        CrossProviderPolicy::SameProviderOnly => "same_provider_only",
    };
    format!(
        "v1:ladder={};floors=q:{}:t:{}:e:{}:l:{}:s:{}:v:{};top={};cross={};pinned={};pipe={}/{};budget={}/{}",
        ladder.join(","),
        floor(&policy.floors.question),
        floor(&policy.floors.tale_plan),
        floor(&policy.floors.epic_plan),
        floor(&policy.floors.legend_plan),
        floor(&policy.floors.strand),
        floor(&policy.floors.voluntary),
        policy.top_models.join(","),
        cross,
        policy.respect_pinned_models,
        policy.pipe_depth,
        policy.pipe_chain_cap,
        policy.incidents_used,
        policy.max_incidents_per_session,
    )
}

fn candidates_for<'a>(
    request: &'a EscalationDecisionRequestWire,
    rung: &str,
) -> Vec<&'a String> {
    let bare = rung.trim_start_matches('@').to_owned();
    let mut out: Vec<&String> = Vec::new();
    for key in [rung.to_owned(), bare] {
        if let Some(list) = request.alias_candidates.get(&key) {
            out.extend(list.iter());
        }
    }
    out
}

fn run_provider(request: &EscalationDecisionRequestWire) -> Option<String> {
    request
        .model_facts
        .provider
        .as_deref()
        .map(str::trim)
        .filter(|provider| !provider.is_empty())
        .map(str::to_owned)
}

fn candidate_provider(candidate: &str) -> Option<String> {
    let (base, _) = split_concrete_effort(candidate.trim());
    let (provider, _) = split_provider_model(base);
    provider.map(str::to_owned)
}

/// Compute the typed floor decision for a trigger.
pub fn escalation_decision(
    request: &EscalationDecisionRequestWire,
) -> EscalationDecisionWire {
    let policy = &request.policy;
    let digest = capability_policy_digest(policy);
    let ladder: Vec<String> = policy
        .ladder
        .iter()
        .map(|rung| normalize_capability_rung(rung))
        .collect();
    let staged = facts_inputs(
        &policy.ladder,
        &request.model_facts,
        &request.alias_candidates,
        &policy.top_models,
    );
    let resolved_concrete = staged.resolved_concrete();
    let current = capability_rung_index(staged);
    let current_rung = current.and_then(|at| ladder.get(at).cloned());
    let requested_alias = request
        .model_facts
        .alias
        .as_deref()
        .map(str::trim)
        .filter(|alias| !alias.is_empty())
        .map(str::to_owned);
    let mut decision = EscalationDecisionWire {
        schema_version: CAPABILITY_RUNG_WIRE_SCHEMA_VERSION,
        verdict: EscalationVerdict::Proceed,
        from_rung: current_rung.clone(),
        to_rung: None,
        concrete: None,
        provider_switched: false,
        reason: None,
        pinned_exempt: false,
        requested_alias,
        alias_trail: request.model_facts.alias_trail.clone(),
        resolved_concrete: resolved_concrete.clone(),
        policy_digest: digest,
    };

    let Some(floor) = floor_for(request.trigger, policy) else {
        decision.reason = Some("floor disabled".to_owned());
        return decision;
    };
    decision.to_rung = Some(floor.clone());
    if ladder.is_empty() {
        decision.verdict = EscalationVerdict::FailOpen;
        decision.reason = Some("escalation ladder is empty".to_owned());
        return decision;
    }
    let Some(floor_index) = ladder.iter().position(|rung| *rung == floor)
    else {
        decision.verdict = EscalationVerdict::FailOpen;
        decision.reason = Some(format!("unknown floor {floor}"));
        return decision;
    };
    // A pinned session stays where it is when the policy respects pins.
    if policy.respect_pinned_models && policy.pinned {
        decision.pinned_exempt = true;
        decision.reason = Some("pinned model exempt".to_owned());
        return decision;
    }
    // At or above the floor: no escalation. Unknown ranks below every
    // floor, so it never proceeds here.
    if let Some(at) = current {
        if at >= floor_index {
            decision.reason = Some("at or above floor".to_owned());
            return decision;
        }
    }
    // Fail-open gates apply to runs that would otherwise escalate.
    if policy.pipe_chain_cap > 0 && policy.pipe_depth >= policy.pipe_chain_cap {
        decision.verdict = EscalationVerdict::FailOpen;
        decision.reason = Some(format!(
            "pipe chain full ({}/{})",
            policy.pipe_depth, policy.pipe_chain_cap
        ));
        return decision;
    }
    if policy.max_incidents_per_session > 0
        && policy.incidents_used >= policy.max_incidents_per_session
    {
        decision.verdict = EscalationVerdict::FailOpen;
        decision.reason = Some("session escalation budget spent".to_owned());
        return decision;
    }
    let floor_candidates = candidates_for(request, &floor);
    if floor_candidates.is_empty() {
        decision.verdict = EscalationVerdict::FailOpen;
        decision.reason = Some(format!("no candidates at {floor}"));
        return decision;
    }
    let provider = run_provider(request);
    let same_provider_target = match provider.as_deref() {
        Some(active) => floor_candidates
            .iter()
            .find(|candidate| {
                candidate_provider(candidate).as_deref() == Some(active)
            })
            .map(|candidate| candidate.trim().to_owned()),
        None => None,
    };
    let (target, provider_switched) = match same_provider_target {
        Some(concrete) => (Some(concrete), false),
        None => match policy.cross_provider {
            CrossProviderPolicy::SameProviderOnly => {
                decision.verdict = EscalationVerdict::FailOpen;
                decision.reason = Some(format!(
                    "no {} candidate at {floor}",
                    provider.as_deref().unwrap_or("unknown")
                ));
                return decision;
            }
            CrossProviderPolicy::FloorAliasFallback => {
                let fallback = floor_candidates
                    .iter()
                    .map(|candidate| candidate.trim().to_owned())
                    .next();
                let switched = match (&fallback, provider.as_deref()) {
                    (Some(target), Some(active)) => {
                        candidate_provider(target).as_deref() != Some(active)
                    }
                    // With no recorded provider any concrete is a switch.
                    (Some(_), None) => true,
                    (None, _) => false,
                };
                (fallback, switched)
            }
        },
    };
    let Some(target) = target else {
        decision.verdict = EscalationVerdict::FailOpen;
        decision.reason = Some(format!("no candidates at {floor}"));
        return decision;
    };
    // Never downgrade: a floor target equal to, or dominated by, the
    // current concrete means proceed.
    if target.trim() == resolved_concrete.trim()
        && !resolved_concrete.trim().is_empty()
    {
        decision.reason = Some("already at floor concrete".to_owned());
        return decision;
    }
    if dominates_current(&resolved_concrete, &target) {
        decision.reason =
            Some("floor target dominated by current model".to_owned());
        return decision;
    }
    decision.verdict = EscalationVerdict::Escalate;
    decision.to_rung = Some(floor);
    decision.concrete = Some(target);
    decision.provider_switched = provider_switched;
    decision
}

/// True when the current concrete dominates the candidate: same
/// provider/model at equal-or-higher effort.
fn dominates_current(current: &str, candidate: &str) -> bool {
    let current = current.trim();
    let candidate = candidate.trim();
    if current.is_empty() || candidate.is_empty() {
        return false;
    }
    let (current_base, current_effort) = split_concrete_effort(current);
    let (candidate_base, candidate_effort) = split_concrete_effort(candidate);
    let (current_provider, current_model) = split_provider_model(current_base);
    let (candidate_provider, candidate_model) =
        split_provider_model(candidate_base);
    if current_provider != candidate_provider
        || current_model != candidate_model
    {
        return false;
    }
    match (
        current_effort.and_then(effort_rank),
        candidate_effort.and_then(effort_rank),
    ) {
        (Some(current_rank), Some(wanted)) => current_rank >= wanted,
        // A candidate with no effort qualifier is matched by base
        // identity alone.
        (Some(_), None) => true,
        _ => false,
    }
}

#[cfg(test)]
mod dominates_tests {
    use super::dominates_current;

    #[test]
    fn same_base_higher_effort_dominates() {
        assert!(dominates_current("claude/opus@max", "claude/opus@xhigh"));
        assert!(dominates_current("claude/opus@xhigh", "claude/opus@xhigh"));
        // A candidate with no effort qualifier is matched by base identity.
        assert!(dominates_current("claude/opus@xhigh", "claude/opus"));
    }

    #[test]
    fn lower_effort_or_other_model_does_not_dominate() {
        assert!(!dominates_current("claude/opus@high", "claude/opus@xhigh"));
        assert!(!dominates_current(
            "codex/gpt-6.1-sol@xhigh",
            "claude/opus@xhigh"
        ));
        assert!(!dominates_current("claude/opus@xhigh", ""));
        assert!(!dominates_current("", "claude/opus@xhigh"));
    }

    #[test]
    fn unknown_effort_dominates_nothing() {
        assert!(!dominates_current("claude/opus", "claude/opus@high"));
        assert!(!dominates_current("claude/opus@latest", "claude/opus@high"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::capability_rung::wire::{
        CapabilityFloorsWire, CapabilityModelFactsWire, CapabilityPolicyWire,
        EscalationTrigger,
    };
    use std::collections::BTreeMap;

    const FULL_LADDER: [&str; 5] =
        ["@xsmall", "@small", "@medium", "@large", "@xlarge"];

    fn full_candidates() -> BTreeMap<String, Vec<String>> {
        BTreeMap::from([
            (
                "@xsmall".to_owned(),
                vec!["muse/muse-spark-1.3-contributor@medium".to_owned()],
            ),
            ("@small".to_owned(), vec!["claude/sonnet@high".to_owned()]),
            ("@medium".to_owned(), vec!["claude/sonnet@xhigh".to_owned()]),
            (
                "@large".to_owned(),
                vec![
                    "claude/opus@high".to_owned(),
                    "codex/gpt-6.1-sol@xhigh".to_owned(),
                    "grok/grok-4.7@xhigh".to_owned(),
                ],
            ),
            (
                "@xlarge".to_owned(),
                vec![
                    "claude/opus@xhigh".to_owned(),
                    "codex/gpt-6.1-sol@xhigh".to_owned(),
                    "grok/grok-4.7@xhigh".to_owned(),
                ],
            ),
        ])
    }

    fn policy(floor: &str) -> CapabilityPolicyWire {
        CapabilityPolicyWire {
            floors: CapabilityFloorsWire {
                question: Some(floor.to_owned()),
                tale_plan: Some("@large".to_owned()),
                epic_plan: Some("@large".to_owned()),
                legend_plan: None,
                strand: Some("@xlarge".to_owned()),
                voluntary: Some("@xlarge".to_owned()),
            },
            ladder: FULL_LADDER.into_iter().map(str::to_owned).collect(),
            top_models: vec!["claude/claude-fable-*".to_owned()],
            respect_pinned_models: true,
            pinned: false,
            pipe_depth: 0,
            pipe_chain_cap: 3,
            incidents_used: 0,
            max_incidents_per_session: 1,
            cross_provider: CrossProviderPolicy::FloorAliasFallback,
        }
    }

    fn facts(
        alias: Option<&str>,
        provider: Option<&str>,
        model: Option<&str>,
        effort: Option<&str>,
    ) -> CapabilityModelFactsWire {
        CapabilityModelFactsWire {
            alias: alias.map(str::to_owned),
            alias_trail: vec![],
            provider: provider.map(str::to_owned),
            model: model.map(str::to_owned),
            effort: effort.map(str::to_owned),
            lineage_to_rung: None,
            stalled_concrete: None,
        }
    }

    fn decide(
        trigger: EscalationTrigger,
        facts: CapabilityModelFactsWire,
        policy: CapabilityPolicyWire,
    ) -> EscalationDecisionWire {
        escalation_decision(&EscalationDecisionRequestWire {
            schema_version: CAPABILITY_RUNG_WIRE_SCHEMA_VERSION,
            trigger,
            model_facts: facts,
            alias_candidates: full_candidates(),
            policy,
        })
    }

    #[test]
    fn all_five_sizes_rank_and_decide() {
        let cases = [
            (
                "xsmall",
                "muse",
                "muse-spark-1.3-contributor",
                "medium",
                EscalationVerdict::Escalate,
            ),
            (
                "small",
                "claude",
                "sonnet",
                "high",
                EscalationVerdict::Escalate,
            ),
            (
                "medium",
                "claude",
                "sonnet",
                "xhigh",
                EscalationVerdict::Escalate,
            ),
            // codex and grok share one concrete across @large/@xlarge.
            (
                "large",
                "codex",
                "gpt-6.1-sol",
                "xhigh",
                EscalationVerdict::Proceed,
            ),
            // claude @large escalates to opus@xhigh on its own provider.
            (
                "large",
                "claude",
                "opus",
                "high",
                EscalationVerdict::Escalate,
            ),
        ];
        for (alias, provider, model, effort, verdict) in cases {
            let out = decide(
                EscalationTrigger::Question,
                facts(Some(alias), Some(provider), Some(model), Some(effort)),
                policy("@xlarge"),
            );
            assert_eq!(out.verdict, verdict, "alias {alias}");
            assert_eq!(
                out.resolved_concrete,
                format!("{provider}/{model}@{effort}")
            );
            assert!(out.policy_digest.starts_with("v1:"));
        }
    }

    #[test]
    fn alias_trail_selects_highest_rung() {
        let mut run = facts(None, Some("x"), Some("y"), Some("low"));
        run.alias_trail = vec!["team-large".to_owned(), "large".to_owned()];
        let out = decide(EscalationTrigger::TalePlan, run, policy("@large"));
        // Trail peaks at @large, the tale floor: no escalation.
        assert_eq!(out.verdict, EscalationVerdict::Proceed);
        assert_eq!(out.from_rung.as_deref(), Some("@large"));
    }

    #[test]
    fn effort_override_dominance_proceeds() {
        // Alias says @large but opus@max dominates the @xlarge candidate.
        let mut run =
            facts(Some("large"), Some("claude"), Some("opus"), Some("max"));
        run.stalled_concrete = Some("claude/opus@max".to_owned());
        let out = decide(EscalationTrigger::Question, run, policy("@xlarge"));
        assert_eq!(out.verdict, EscalationVerdict::Proceed);
        // Dominance ranks the run at the @xlarge floor itself.
        assert_eq!(out.from_rung.as_deref(), Some("@xlarge"));
        assert_eq!(out.reason.as_deref(), Some("at or above floor"));
    }

    #[test]
    fn fable_top_model_proceeds_at_xlarge_floor() {
        let mut run =
            facts(None, Some("claude"), Some("claude-fable-5"), Some("xhigh"));
        run.stalled_concrete = Some("claude/claude-fable-5@xhigh".to_owned());
        let out = decide(EscalationTrigger::Question, run, policy("@xlarge"));
        assert_eq!(out.verdict, EscalationVerdict::Proceed);
        assert_eq!(out.from_rung.as_deref(), Some("@xlarge"));
    }

    #[test]
    fn codex_large_matches_xlarge_floor_concrete() {
        let out = decide(
            EscalationTrigger::Question,
            facts(
                Some("large"),
                Some("codex"),
                Some("gpt-6.1-sol"),
                Some("xhigh"),
            ),
            policy("@xlarge"),
        );
        // The @xlarge codex candidate is identical to the run.
        assert_eq!(out.verdict, EscalationVerdict::Proceed);
    }

    #[test]
    fn unknown_provenance_escalates_below_floor() {
        let out = decide(
            EscalationTrigger::Question,
            facts(None, None, None, None),
            policy("@xlarge"),
        );
        assert_eq!(out.verdict, EscalationVerdict::Escalate);
        assert_eq!(out.from_rung, None);
        assert_eq!(out.to_rung.as_deref(), Some("@xlarge"));
        assert!(out.concrete.is_some());
    }

    #[test]
    fn disabled_providers_fail_open() {
        let request = EscalationDecisionRequestWire {
            schema_version: CAPABILITY_RUNG_WIRE_SCHEMA_VERSION,
            trigger: EscalationTrigger::Question,
            model_facts: facts(
                Some("small"),
                Some("claude"),
                Some("sonnet"),
                Some("high"),
            ),
            alias_candidates: BTreeMap::new(),
            policy: policy("@xlarge"),
        };
        let out = escalation_decision(&request);
        assert_eq!(out.verdict, EscalationVerdict::FailOpen);
        assert_eq!(out.reason.as_deref(), Some("no candidates at @xlarge"));
    }

    #[test]
    fn full_pipe_chain_fails_open() {
        let mut floor_policy = policy("@xlarge");
        floor_policy.pipe_depth = 3;
        let out = decide(
            EscalationTrigger::Question,
            facts(Some("small"), Some("claude"), Some("sonnet"), Some("high")),
            floor_policy,
        );
        assert_eq!(out.verdict, EscalationVerdict::FailOpen);
        assert_eq!(out.reason.as_deref(), Some("pipe chain full (3/3)"));
    }

    #[test]
    fn spent_session_budget_fails_open() {
        let mut floor_policy = policy("@xlarge");
        floor_policy.incidents_used = 1;
        let out = decide(
            EscalationTrigger::Strand,
            facts(
                Some("medium"),
                Some("claude"),
                Some("sonnet"),
                Some("xhigh"),
            ),
            floor_policy,
        );
        assert_eq!(out.verdict, EscalationVerdict::FailOpen);
        assert_eq!(
            out.reason.as_deref(),
            Some("session escalation budget spent")
        );
    }

    #[test]
    fn provider_absent_falls_back_with_switch_flag() {
        // muse has no @xlarge candidate: fallback crosses providers.
        let out = decide(
            EscalationTrigger::Question,
            facts(
                Some("medium"),
                Some("muse"),
                Some("muse-spark-1.3-contributor"),
                Some("xhigh"),
            ),
            policy("@xlarge"),
        );
        assert_eq!(out.verdict, EscalationVerdict::Escalate);
        assert!(out.provider_switched);
        assert_eq!(out.concrete.as_deref(), Some("claude/opus@xhigh"));
    }

    #[test]
    fn provider_absent_same_provider_only_fails_open() {
        let mut floor_policy = policy("@xlarge");
        floor_policy.cross_provider = CrossProviderPolicy::SameProviderOnly;
        let out = decide(
            EscalationTrigger::Question,
            facts(
                Some("medium"),
                Some("muse"),
                Some("muse-spark-1.3-contributor"),
                Some("xhigh"),
            ),
            floor_policy,
        );
        assert_eq!(out.verdict, EscalationVerdict::FailOpen);
        assert_eq!(out.reason.as_deref(), Some("no muse candidate at @xlarge"));
    }

    #[test]
    fn same_provider_target_does_not_switch() {
        let out = decide(
            EscalationTrigger::Question,
            facts(
                Some("medium"),
                Some("claude"),
                Some("sonnet"),
                Some("xhigh"),
            ),
            policy("@xlarge"),
        );
        assert_eq!(out.verdict, EscalationVerdict::Escalate);
        assert!(!out.provider_switched);
        assert_eq!(out.concrete.as_deref(), Some("claude/opus@xhigh"));
        assert_eq!(out.from_rung.as_deref(), Some("@medium"));
        assert_eq!(out.to_rung.as_deref(), Some("@xlarge"));
    }

    #[test]
    fn pinned_session_is_exempt() {
        let mut floor_policy = policy("@xlarge");
        floor_policy.pinned = true;
        let out = decide(
            EscalationTrigger::Question,
            facts(Some("small"), Some("claude"), Some("sonnet"), Some("high")),
            floor_policy,
        );
        assert_eq!(out.verdict, EscalationVerdict::Proceed);
        assert!(out.pinned_exempt);
    }

    #[test]
    fn null_floor_disables_trigger() {
        let mut floor_policy = policy("@xlarge");
        floor_policy.floors.question = None;
        let out = decide(
            EscalationTrigger::Question,
            facts(Some("small"), Some("claude"), Some("sonnet"), Some("high")),
            floor_policy.clone(),
        );
        assert_eq!(out.verdict, EscalationVerdict::Proceed);
        // Other triggers still enforce their floor.
        let out = decide(
            EscalationTrigger::Strand,
            facts(Some("small"), Some("claude"), Some("sonnet"), Some("high")),
            floor_policy,
        );
        assert_eq!(out.verdict, EscalationVerdict::Escalate);
    }

    #[test]
    fn legend_plan_floor_escalates_and_is_in_the_policy_digest() {
        let mut floor_policy = policy("@large");
        floor_policy.floors.legend_plan = Some("@xlarge".to_owned());
        let out = decide(
            EscalationTrigger::LegendPlan,
            facts(Some("medium"), Some("claude"), Some("sonnet"), Some("high")),
            floor_policy.clone(),
        );
        assert_eq!(out.verdict, EscalationVerdict::Escalate);
        assert_eq!(out.to_rung.as_deref(), Some("@xlarge"));
        assert!(out
            .policy_digest
            .contains("floors=q:@large:t:@large:e:@large:l:@xlarge:"));
        floor_policy.floors.legend_plan = Some("@large".to_owned());
        assert_ne!(capability_policy_digest(&floor_policy), out.policy_digest);
    }

    #[test]
    fn decision_echoes_run_and_policy() {
        let mut run = facts(
            Some("medium"),
            Some("claude"),
            Some("sonnet"),
            Some("xhigh"),
        );
        run.alias_trail = vec!["medium".to_owned()];
        let out = decide(EscalationTrigger::Question, run, policy("@xlarge"));
        assert_eq!(out.requested_alias.as_deref(), Some("medium"));
        assert_eq!(out.alias_trail, vec!["medium".to_owned()]);
        assert_eq!(out.resolved_concrete, "claude/sonnet@xhigh");
        assert!(out.policy_digest.contains("ladder="));
        assert!(out.policy_digest.contains("cross=floor_alias_fallback"));
    }
}
