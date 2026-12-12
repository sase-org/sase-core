//! Rung ranking over an ordered size ladder.
//!
//! The rank is the maximum of successor lineage, the highest ladder rung in
//! alias/alias-trail, concrete dominance (same provider/model at
//! equal-or-higher effort than a rung candidate), and configured `top_models`
//! glob patterns. With no source the rank is unknown (`None`).

use std::collections::BTreeMap;

use crate::effort::{is_valid_effort, EFFORT_LEVELS_ORDERED};

use super::wire::{
    CapabilityModelFactsWire, CapabilityRankRequestWire,
    CapabilityRankResultWire, CAPABILITY_RUNG_WIRE_SCHEMA_VERSION,
};

/// Normalize a rung name to the `@`-prefixed canonical form.
pub fn normalize_capability_rung(value: &str) -> String {
    let trimmed = value.trim();
    if trimmed.starts_with('@') {
        trimmed.to_owned()
    } else if trimmed.is_empty() {
        String::new()
    } else {
        format!("@{trimmed}")
    }
}

/// Rank of an effort level in the shared effort order, if known.
pub fn effort_rank(level: &str) -> Option<usize> {
    EFFORT_LEVELS_ORDERED
        .iter()
        .position(|name| *name == level.trim())
}

/// Split `provider/model@effort` into `(provider/model, effort)`.
///
/// Only a trailing `@` token that is a known effort level is treated as
/// effort; anything else stays in the concrete string.
pub fn split_concrete_effort(concrete: &str) -> (&str, Option<&str>) {
    match concrete.rfind('@') {
        Some(at) if at > 0 => {
            let candidate = &concrete[at + 1..];
            if is_valid_effort(candidate) {
                (&concrete[..at], Some(candidate))
            } else {
                (concrete, None)
            }
        }
        _ => (concrete, None),
    }
}

/// Split `provider/model` into `(provider, model)`.
pub fn split_provider_model(base: &str) -> (Option<&str>, &str) {
    match base.split_once('/') {
        Some((provider, model))
            if !provider.is_empty() && !model.is_empty() =>
        {
            (Some(provider), model)
        }
        _ => (None, base),
    }
}

/// Borrowed inputs for a rung-rank lookup.
pub struct RungRankingInputs<'a> {
    pub ladder: &'a [String],
    pub alias: Option<&'a str>,
    pub alias_trail: &'a [String],
    pub lineage_to_rung: Option<&'a str>,
    pub provider: Option<&'a str>,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub stalled_concrete: Option<&'a str>,
    pub alias_candidates: &'a BTreeMap<String, Vec<String>>,
    pub top_models: &'a [String],
}

impl<'a> RungRankingInputs<'a> {
    /// Resolve the run's concrete model: the explicit override when set,
    /// otherwise `provider/model[@effort]` rebuilt from the recorded facts.
    pub fn resolved_concrete(&self) -> String {
        if let Some(concrete) = self.stalled_concrete {
            let trimmed = concrete.trim().to_owned();
            if !trimmed.is_empty() {
                return trimmed;
            }
        }
        match (self.provider, self.model) {
            (Some(provider), Some(model))
                if !provider.trim().is_empty() && !model.trim().is_empty() =>
            {
                let base = if model.contains('/') {
                    model.trim().to_owned()
                } else {
                    format!("{}/{}", provider.trim(), model.trim())
                };
                match self.effort {
                    Some(effort) if !effort.trim().is_empty() => {
                        format!("{}@{}", base, effort.trim())
                    }
                    _ => base,
                }
            }
            (None, Some(model)) if !model.trim().is_empty() => {
                let base = model.trim().to_owned();
                match self.effort {
                    Some(effort) if !effort.trim().is_empty() => {
                        format!("{}@{}", base, effort.trim())
                    }
                    _ => base,
                }
            }
            _ => String::new(),
        }
    }
}

/// `*`-only glob match used for `top_models` patterns.
pub fn glob_matches(pattern: &str, value: &str) -> bool {
    let pattern = pattern.as_bytes();
    let value = value.as_bytes();
    let (mut pending, mut current) = (0usize, 0usize);
    let mut star: Option<usize> = None;
    let mut star_value = 0usize;
    while current < value.len() {
        if pending < pattern.len() && pattern[pending] == value[current] {
            pending += 1;
            current += 1;
        } else if pending < pattern.len() && pattern[pending] == b'*' {
            star = Some(pending);
            pending += 1;
            star_value = current;
        } else if let Some(star_index) = star {
            pending = star_index + 1;
            star_value += 1;
            current = star_value;
        } else {
            return false;
        }
    }
    while pending < pattern.len() && pattern[pending] == b'*' {
        pending += 1;
    }
    pending == pattern.len()
}

fn candidates_for<'a>(
    candidates: &'a BTreeMap<String, Vec<String>>,
    rung: &str,
) -> Vec<&'a String> {
    let bare = rung.trim_start_matches('@').to_owned();
    let mut out: Vec<&String> = Vec::new();
    for key in [rung.to_owned(), bare] {
        if let Some(list) = candidates.get(&key) {
            out.extend(list.iter());
        }
    }
    out
}

/// Rank a run on a normalized ladder: the maximum of lineage, alias/trail,
/// concrete dominance, and `top_models`. Returns the ladder index, or `None`
/// when the provenance is unknown.
pub fn capability_rung_index(inputs: RungRankingInputs<'_>) -> Option<usize> {
    let ladder: Vec<String> = inputs
        .ladder
        .iter()
        .map(|rung| normalize_capability_rung(rung))
        .collect();
    if ladder.is_empty() {
        return None;
    }
    let mut best: Option<usize> = None;
    let mut consider = |index: usize| {
        best = Some(best.map_or(index, |current: usize| current.max(index)));
    };
    // 1. Successor lineage rung.
    if let Some(lineage) = inputs.lineage_to_rung {
        let normalized = normalize_capability_rung(lineage);
        if let Some(index) = ladder.iter().position(|rung| *rung == normalized)
        {
            consider(index);
        }
    }
    // 2. Highest ladder rung in alias / alias-trail.
    let mut aliases: Vec<&str> = Vec::new();
    if let Some(alias) = inputs.alias {
        aliases.push(alias);
    }
    aliases.extend(inputs.alias_trail.iter().map(String::as_str));
    for alias in aliases {
        let normalized = normalize_capability_rung(alias);
        if let Some(index) = ladder.iter().position(|rung| *rung == normalized)
        {
            consider(index);
        }
    }
    let resolved = inputs.resolved_concrete();
    if resolved.is_empty() {
        return best;
    }
    // 3. Configured top-model patterns rank at the top rung.
    let (resolved_base, _) = split_concrete_effort(resolved.trim());
    for pattern in inputs.top_models {
        if glob_matches(pattern.trim(), resolved_base)
            || glob_matches(pattern.trim(), resolved.trim())
        {
            consider(ladder.len() - 1);
            break;
        }
    }
    // 4. Concrete dominance: same provider/model at equal-or-higher effort
    // than a rung candidate ranks at least at that rung. A run with unknown
    // effort dominates only an exact concrete match.
    let (current_base, current_effort) = split_concrete_effort(resolved.trim());
    let (current_provider, current_model) = split_provider_model(current_base);
    let current_effort_rank = current_effort.and_then(effort_rank);
    for (index, rung) in ladder.iter().enumerate() {
        let mut dominated = false;
        for candidate in candidates_for(inputs.alias_candidates, rung) {
            let text = candidate.trim();
            if text.is_empty() {
                continue;
            }
            let Some(rank) = current_effort_rank else {
                if text == resolved.trim() {
                    dominated = true;
                    break;
                }
                continue;
            };
            let (candidate_base, candidate_effort) =
                split_concrete_effort(text);
            let (candidate_provider, candidate_model) =
                split_provider_model(candidate_base);
            if current_provider == candidate_provider
                && current_model == candidate_model
            {
                match candidate_effort.and_then(effort_rank) {
                    Some(wanted) if rank >= wanted => {
                        dominated = true;
                        break;
                    }
                    // A candidate with no effort qualifier is matched by
                    // base identity alone.
                    None => {
                        dominated = true;
                        break;
                    }
                    _ => {}
                }
            }
        }
        if dominated {
            consider(index);
        }
    }
    best
}

/// Rank a run from its wire facts, returning the rung name and index.
pub fn capability_rank(
    request: &CapabilityRankRequestWire,
) -> CapabilityRankResultWire {
    let ladder: Vec<String> = request
        .ladder
        .iter()
        .map(|rung| normalize_capability_rung(rung))
        .collect();
    let staged = facts_inputs(
        &request.ladder,
        &request.model_facts,
        &request.alias_candidates,
        &request.top_models,
    );
    let resolved_concrete = staged.resolved_concrete();
    let index = capability_rung_index(staged);
    CapabilityRankResultWire {
        schema_version: CAPABILITY_RUNG_WIRE_SCHEMA_VERSION,
        rung: index.and_then(|at| ladder.get(at).cloned()),
        index,
        resolved_concrete,
    }
}

/// Build rank inputs from a facts wire.
pub fn facts_inputs<'a>(
    ladder: &'a [String],
    facts: &'a CapabilityModelFactsWire,
    alias_candidates: &'a BTreeMap<String, Vec<String>>,
    top_models: &'a [String],
) -> RungRankingInputs<'a> {
    RungRankingInputs {
        ladder,
        alias: facts.alias.as_deref(),
        alias_trail: &facts.alias_trail,
        lineage_to_rung: facts.lineage_to_rung.as_deref(),
        provider: facts.provider.as_deref(),
        model: facts.model.as_deref(),
        effort: facts.effort.as_deref(),
        stalled_concrete: facts.stalled_concrete.as_deref(),
        alias_candidates,
        top_models,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidates() -> BTreeMap<String, Vec<String>> {
        BTreeMap::from([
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

    fn ladder() -> Vec<String> {
        vec!["@large".to_owned(), "@xlarge".to_owned()]
    }

    #[allow(clippy::too_many_arguments)]
    fn inputs<'a>(
        ladder: &'a [String],
        alias: Option<&'a str>,
        provider: Option<&'a str>,
        model: Option<&'a str>,
        effort: Option<&'a str>,
        stalled: Option<&'a str>,
        candidates: &'a BTreeMap<String, Vec<String>>,
        top_models: &'a [String],
    ) -> RungRankingInputs<'a> {
        RungRankingInputs {
            ladder,
            alias,
            alias_trail: &[],
            lineage_to_rung: None,
            provider,
            model,
            effort,
            stalled_concrete: stalled,
            alias_candidates: candidates,
            top_models,
        }
    }

    #[test]
    fn alias_ranks_at_its_rung() {
        let ladder = ladder();
        let candidates = candidates();
        let top: Vec<String> = vec![];
        let index = capability_rung_index(inputs(
            &ladder,
            Some("large"),
            Some("other"),
            Some("thing"),
            Some("low"),
            None,
            &candidates,
            &top,
        ));
        assert_eq!(index, Some(0));
    }

    #[test]
    fn effort_dominance_ranks_opus_max_at_top() {
        let ladder = ladder();
        let candidates = candidates();
        let top: Vec<String> = vec![];
        // No alias at all: opus@max dominates the @xlarge opus@xhigh
        // candidate, so the run ranks at the top rung.
        let index = capability_rung_index(inputs(
            &ladder,
            None,
            Some("claude"),
            Some("opus"),
            Some("max"),
            Some("claude/opus@max"),
            &candidates,
            &top,
        ));
        assert_eq!(index, Some(1));
    }

    #[test]
    fn unknown_effort_needs_exact_match() {
        let ladder = ladder();
        let candidates = candidates();
        let top: Vec<String> = vec![];
        // opus with unknown effort is in no candidate list verbatim.
        let index = capability_rung_index(inputs(
            &ladder,
            None,
            Some("claude"),
            Some("opus"),
            None,
            None,
            &candidates,
            &top,
        ));
        assert_eq!(index, None);
        // An exact verbatim match still ranks.
        let index = capability_rung_index(inputs(
            &ladder,
            None,
            Some("claude"),
            Some("opus"),
            None,
            Some("claude/opus@high"),
            &candidates,
            &top,
        ));
        assert_eq!(index, Some(0));
    }

    #[test]
    fn top_model_pattern_ranks_at_top() {
        let ladder = ladder();
        let candidates = candidates();
        let top = vec!["claude/claude-fable-*".to_owned()];
        let index = capability_rung_index(inputs(
            &ladder,
            None,
            Some("claude"),
            Some("claude-fable-5"),
            Some("xhigh"),
            Some("claude/claude-fable-5@xhigh"),
            &candidates,
            &top,
        ));
        assert_eq!(index, Some(1));
    }

    #[test]
    fn rank_takes_maximum_of_sources() {
        let ladder = ladder();
        let candidates = candidates();
        let top: Vec<String> = vec![];
        // Alias says @large but the concrete dominates @xlarge.
        let index = capability_rung_index(inputs(
            &ladder,
            Some("large"),
            Some("claude"),
            Some("opus"),
            Some("max"),
            Some("claude/opus@max"),
            &candidates,
            &top,
        ));
        assert_eq!(index, Some(1));
    }
}
