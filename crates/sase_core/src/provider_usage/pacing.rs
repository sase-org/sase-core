//! Pure preview of usage-paced size aliases. Callers decide when to honor a
//! preview (enabled, no pin, override or provider priority). No pick means
//! keep ordinary routing, including its normal rotation behavior.

use super::{
    history::{is_all_model_scope, period_kind, WEEK_SECONDS},
    reset_has_passed, usage_window_applies, validate_ident, validate_now,
    validate_usage_pacing_config, validation, Result, UsageApplicabilityMatch,
    UsagePacingConfigValidationWire, UsagePacingConfigWire,
    UsagePacingDiagnosticWire, UsagePublicSnapshotWire, UsagePublicWindowWire,
    UsageVendorState, MAX_PROVIDER_LEN, PROVIDER_USAGE_PUBLIC_SCHEMA_VERSION,
};
use crate::model_route::PUBLIC_SIZE_ALIAS_NAMES;
use crate::provider_priority::ProviderEffectiveAvailability as Availability;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cmp::Ordering;
use std::collections::BTreeMap;

const MAX_AGE_SECONDS: f64 = 3600.0;
const SESSION_FLOOR_PERCENT: f64 = 5.0;

/// A resolved pool member. Model IDs are bare, as in usage applicability.
/// Availability comes from the existing provider routing context.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UsagePacingEntryWire {
    pub provider: String,
    pub model: String,
    pub effort: Option<String>,
    pub availability: Availability,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UsagePacingRequestWire {
    pub snapshot: UsagePublicSnapshotWire,
    pub now: f64,
    pub known_providers: Vec<String>,
    /// Raw settings or the normalized config returned by validation.
    pub pacing: Option<Value>,
    /// Bare public size names, with entries in written order.
    pub sizes: BTreeMap<String, Vec<UsagePacingEntryWire>>,
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum UsagePacingState {
    #[default]
    Unknown,
    AtReserve,
    SessionLow,
    Exhausted,
    OverPace,
    OnPace,
    ToSpare,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
pub struct UsagePacingReadingWire {
    pub state: UsagePacingState,
    pub window_key: Option<String>,
    pub resets_at: Option<f64>,
    pub left_percent: Option<f64>,
    pub even_percent: Option<f64>,
    pub room: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct UsagePacingProviderWire {
    pub provider: String,
    pub rank: usize,
    /// The provider's best eligible @large entry, otherwise its first
    /// configured top entry. Each candidate keeps its own reading.
    pub model: Option<String>,
    pub availability: Option<Availability>,
    pub reading: UsagePacingReadingWire,
    /// Smallest size that can use this provider's top model. None for
    /// overflow-only providers, even when their own models can be picked.
    pub smallest_size: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct UsagePacingCandidateWire {
    pub entry: UsagePacingEntryWire,
    pub source_size: String,
    pub index: usize,
    pub rank: usize,
    pub reading: UsagePacingReadingWire,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UsagePacingReason {
    FirstChoice,
    SteppedUp,
    OwnModel,
    NoReadings,
    InvalidConfig,
    NoCandidate,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct UsagePacingDecisionWire {
    pub pick: Option<UsagePacingCandidateWire>,
    pub reason: UsagePacingReason,
    pub sentence: String,
    pub runners_up: Vec<UsagePacingCandidateWire>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct UsagePacingProjectionWire {
    pub config: UsagePacingConfigWire,
    pub diagnostics: Vec<UsagePacingDiagnosticWire>,
    pub providers: Vec<UsagePacingProviderWire>,
    pub sizes: BTreeMap<String, UsagePacingDecisionWire>,
}

fn threshold(size: &str) -> Option<f64> {
    match size {
        "small" => Some(10.0),
        "medium" => Some(0.0),
        "large" => Some(-10.0),
        _ => None,
    }
}

/// The public snapshot's freshness class depends on collection cadence.
/// Pacing instead has a fixed one-hour horizon, evaluated at decision time.
fn reading_for(
    provider: &str,
    model: Option<&str>,
    windows: &[UsagePublicWindowWire],
    now: f64,
    reserve: f64,
) -> UsagePacingReadingWire {
    let mut reading = UsagePacingReadingWire::default();
    let mut session_low = false;
    let mut at_reserve = false;
    let mut exhausted = false;
    for window in windows {
        if now - window.observed_at > MAX_AGE_SECONDS
            || reset_has_passed(window.resets_at, now)
            || window.reset_passed
        {
            continue;
        }
        // Claude reports its shared weekly and session windows as products
        // without model IDs. Other empty/unknown scopes cannot be inferred.
        if !is_all_model_scope(provider, &window.key, &window.applicability)
            && !model.is_some_and(|id| {
                usage_window_applies(&window.applicability, Some(id))
                    == UsageApplicabilityMatch::Applies
            })
        {
            continue;
        }
        let left = window.remaining_percent;
        let rejected = window.vendor_state == UsageVendorState::Rejected;
        match period_kind(
            provider,
            &window.key,
            window.duration_seconds,
            &window.applicability,
        ) {
            "session" => {
                session_low |= rejected || left <= SESSION_FLOOR_PERCENT;
                continue;
            }
            "weekly" => {}
            _ => continue,
        }
        exhausted |= rejected || left <= 0.0;
        at_reserve |= left <= reserve;
        let even = match window.resets_at {
            Some(reset) => {
                let duration = window.duration_seconds.unwrap_or(WEEK_SECONDS);
                reserve + (100.0 - reserve) * (reset - now) / duration
            }
            None if left == 100.0 => 100.0,
            None => continue,
        };
        let room = left - even;
        if reading.room.is_none_or(|current| room < current) {
            reading.window_key = Some(window.key.clone());
            reading.resets_at = window.resets_at;
            reading.left_percent = Some(left);
            reading.even_percent = Some(even);
            reading.room = Some(room);
        }
    }
    reading.state = if exhausted {
        UsagePacingState::Exhausted
    } else if session_low {
        UsagePacingState::SessionLow
    } else if at_reserve {
        UsagePacingState::AtReserve
    } else {
        match reading.room {
            None => UsagePacingState::Unknown,
            Some(room) if room < 0.0 => UsagePacingState::OverPace,
            Some(room) if room > 0.0 => UsagePacingState::ToSpare,
            Some(_) => UsagePacingState::OnPace,
        }
    };
    reading
}

fn ranks<'a>(
    config: &'a UsagePacingConfigWire,
    sizes: &'a BTreeMap<String, Vec<UsagePacingEntryWire>>,
) -> BTreeMap<&'a str, usize> {
    let mut ranks = BTreeMap::new();
    if config.prefer.is_empty() {
        for entry in sizes.get("xlarge").into_iter().flatten() {
            let rank = ranks.len() + 1;
            ranks.entry(entry.provider.as_str()).or_insert(rank);
        }
    } else {
        for (index, group) in config.prefer.iter().enumerate() {
            for provider in group {
                ranks.insert(provider.as_str(), index + 1);
            }
        }
    }
    ranks
}

type Pools = BTreeMap<String, Vec<UsagePacingCandidateWire>>;

fn usable(candidate: &UsagePacingCandidateWire) -> bool {
    candidate.entry.availability != Availability::Unavailable
        && !matches!(
            candidate.reading.state,
            UsagePacingState::SessionLow | UsagePacingState::Exhausted
        )
}

fn qualifies(candidate: &UsagePacingCandidateWire, minimum: f64) -> bool {
    usable(candidate)
        && candidate.entry.availability == Availability::Preferred
        && candidate.reading.state != UsagePacingState::AtReserve
        && candidate.reading.room.is_some_and(|room| room >= minimum)
}

fn smallest_size(provider: &str, pools: &Pools) -> Option<String> {
    for size in ["small", "medium", "large"] {
        let minimum = threshold(size)?;
        if pools.get("large").into_iter().flatten().any(|candidate| {
            candidate.entry.provider == provider
                && qualifies(candidate, minimum)
        }) {
            return Some(size.to_owned());
        }
    }
    pools
        .get("xlarge")?
        .iter()
        .any(|candidate| {
            candidate.entry.provider == provider
                && usable(candidate)
                && candidate.reading.state != UsagePacingState::AtReserve
        })
        .then(|| "xlarge".to_owned())
}

/// Stable sorts retain written pool order on exact ties.
fn more_room(
    a: &UsagePacingCandidateWire,
    b: &UsagePacingCandidateWire,
) -> Ordering {
    b.reading
        .room
        .partial_cmp(&a.reading.room)
        .unwrap_or(Ordering::Equal)
}

fn preferred(
    a: &UsagePacingCandidateWire,
    b: &UsagePacingCandidateWire,
) -> Ordering {
    a.rank.cmp(&b.rank).then_with(|| more_room(a, b))
}

fn own_order(
    a: &UsagePacingCandidateWire,
    b: &UsagePacingCandidateWire,
) -> Ordering {
    let tier =
        |candidate: &UsagePacingCandidateWire| match candidate.reading.state {
            UsagePacingState::OnPace | UsagePacingState::ToSpare => 0,
            UsagePacingState::OverPace => 1,
            UsagePacingState::Unknown => 2,
            UsagePacingState::AtReserve => 3,
            UsagePacingState::SessionLow | UsagePacingState::Exhausted => 4,
        };
    tier(a).cmp(&tier(b)).then_with(|| {
        if a.reading.state == UsagePacingState::OverPace {
            more_room(a, b).then_with(|| a.rank.cmp(&b.rank))
        } else {
            preferred(a, b)
        }
    })
}

fn candidates<'a>(
    size: &str,
    pool: &'a [UsagePacingCandidateWire],
    pools: &'a Pools,
) -> Vec<&'a UsagePacingCandidateWire> {
    let mut own: Vec<_> = pool.iter().filter(|c| usable(c)).collect();
    if size == "xlarge" {
        own.retain(|c| c.reading.state != UsagePacingState::AtReserve);
        return own;
    }
    if own
        .iter()
        .any(|c| c.entry.availability == Availability::Preferred)
    {
        own.retain(|c| c.entry.availability == Availability::Preferred);
    }
    own.sort_by(|a, b| own_order(a, b));
    let Some(minimum) = threshold(size) else {
        return own;
    };
    let mut top: Vec<_> = pools
        .get("large")
        .into_iter()
        .flatten()
        .filter(|c| qualifies(c, minimum))
        .collect();
    top.sort_by(|a, b| preferred(a, b));
    // An edited pool can already contain the borrowed entry.
    own.retain(|c| !top.iter().any(|t| t.entry == c.entry));
    top.extend(own);
    top
}

fn points(room: f64) -> String {
    match room.abs().round() {
        0.0 => "less than 1 point".to_owned(),
        1.0 => "1 point".to_owned(),
        amount => format!("{amount:.0} points"),
    }
}

fn explain(
    size: &str,
    pick: &UsagePacingCandidateWire,
) -> (UsagePacingReason, String) {
    let provider = &pick.entry.provider;
    let pace = match (pick.reading.state, pick.reading.room) {
        (UsagePacingState::AtReserve, _) => {
            format!("{provider} is at the reserve")
        }
        (_, Some(room)) if room < 0.0 => {
            format!("{provider} is {} over pace", points(room))
        }
        (_, Some(room)) if room > 0.0 => {
            format!("{provider} has {} to spare", points(room))
        }
        (_, Some(_)) => format!("{provider} is on pace"),
        (_, None) => format!("{provider} has no current weekly reading"),
    };
    if size == "xlarge" {
        return (
            UsagePacingReason::FirstChoice,
            format!("{pace} and is the first eligible choice for @xlarge."),
        );
    }
    if pick.source_size == "large" && size != "large" {
        return (
            UsagePacingReason::SteppedUp,
            format!("{pace}, so @{size} steps up to its @large model."),
        );
    }
    if size == "large" && threshold(size).is_some_and(|t| qualifies(pick, t)) {
        let sentence = if pick.reading.state == UsagePacingState::OverPace {
            format!("{pace}, within the 10 points allowed for @large.")
        } else {
            format!("{pace} and is the first choice for @large.")
        };
        return (UsagePacingReason::FirstChoice, sentence);
    }
    (
        UsagePacingReason::OwnModel,
        format!("{pace} and ranks first among @{size}'s own models."),
    )
}

fn no_pick(
    reason: UsagePacingReason,
    sentence: &str,
) -> UsagePacingDecisionWire {
    UsagePacingDecisionWire {
        pick: None,
        reason,
        sentence: sentence.to_owned(),
        runners_up: Vec::new(),
    }
}

fn decide(
    size: &str,
    pool: &[UsagePacingCandidateWire],
    pools: &Pools,
    valid: bool,
    has_readings: bool,
) -> UsagePacingDecisionWire {
    if !valid {
        return no_pick(
            UsagePacingReason::InvalidConfig,
            "Invalid pacing settings leave normal routing in effect.",
        );
    }
    if !has_readings {
        return no_pick(UsagePacingReason::NoReadings,
            "No usable weekly readings are available, so normal routing applies.");
    }
    let mut choices = candidates(size, pool, pools).into_iter();
    let Some(pick) = choices.next() else {
        return no_pick(
            UsagePacingReason::NoCandidate,
            "No model qualifies for pacing, so normal routing applies.",
        );
    };
    let (reason, sentence) = explain(size, pick);
    UsagePacingDecisionWire {
        pick: Some(pick.clone()),
        reason,
        sentence,
        runners_up: choices.cloned().collect(),
    }
}

pub fn project_usage_pacing(
    request: UsagePacingRequestWire,
) -> Result<UsagePacingProjectionWire> {
    validate_now(request.now)?;
    if request.snapshot.schema_version != PROVIDER_USAGE_PUBLIC_SCHEMA_VERSION {
        return Err(validation("unsupported usage snapshot schema version"));
    }
    let UsagePacingConfigValidationWire {
        config,
        diagnostics,
    } = validate_usage_pacing_config(
        request.pacing.as_ref(),
        &request.known_providers,
    );
    let ranks = ranks(&config, &request.sizes);
    let last = ranks.values().max().copied().unwrap_or(0) + 1;
    let rank = |provider: &str| ranks.get(provider).copied().unwrap_or(last);
    let windows: BTreeMap<_, _> = request
        .snapshot
        .providers
        .iter()
        .map(|p| (p.provider.as_str(), p.windows.as_slice()))
        .collect();
    let reading = |provider: &str, model: Option<&str>| {
        reading_for(
            provider,
            model,
            windows.get(provider).copied().unwrap_or_default(),
            request.now,
            config.reserve_percent,
        )
    };
    let mut pools = Pools::new();
    for (size, entries) in &request.sizes {
        if !PUBLIC_SIZE_ALIAS_NAMES.contains(&size.as_str()) {
            return Err(validation(format!("unknown pacing size {size:?}")));
        }
        let mut pool = Vec::new();
        for (index, entry) in entries.iter().enumerate() {
            validate_ident("provider", &entry.provider, MAX_PROVIDER_LEN)?;
            if entry.model.trim().is_empty() {
                return Err(validation("pacing entry must have a model"));
            }
            pool.push(UsagePacingCandidateWire {
                entry: entry.clone(),
                source_size: size.clone(),
                index,
                rank: rank(&entry.provider),
                reading: reading(&entry.provider, Some(&entry.model)),
            });
        }
        pools.insert(size.clone(), pool);
    }

    // An edited pool can contain several models from one provider. Show
    // the one it would actually serve before falling back to written order
    // for blocked providers and providers with only smaller models.
    let mut representatives = BTreeMap::new();
    if let Some(large) = pools.get("large") {
        for candidate in candidates("large", large, &pools) {
            representatives
                .entry(candidate.entry.provider.as_str())
                .or_insert(Some(candidate));
        }
    }
    for size in ["large", "xlarge", "medium", "small", "xsmall"] {
        for candidate in pools.get(size).into_iter().flatten() {
            representatives
                .entry(candidate.entry.provider.as_str())
                .or_insert(Some(candidate));
        }
    }
    for provider in ranks.keys().chain(windows.keys()) {
        representatives.entry(*provider).or_insert(None);
    }
    let mut providers = Vec::new();
    for (provider, candidate) in representatives {
        providers.push(UsagePacingProviderWire {
            provider: provider.to_owned(),
            rank: rank(provider),
            model: candidate.map(|c| c.entry.model.clone()),
            availability: candidate.map(|c| c.entry.availability),
            reading: candidate
                .map(|c| c.reading.clone())
                .unwrap_or_else(|| reading(provider, None)),
            smallest_size: smallest_size(provider, &pools),
        });
    }
    providers.sort_by_key(|p| p.rank);
    let has_readings = pools.values().flatten().any(|c| {
        c.entry.availability != Availability::Unavailable
            && c.reading.state != UsagePacingState::Unknown
    });
    let sizes = pools
        .iter()
        .map(|(size, pool)| {
            (
                size.clone(),
                decide(
                    size,
                    pool,
                    &pools,
                    diagnostics.is_empty(),
                    has_readings,
                ),
            )
        })
        .collect();
    Ok(UsagePacingProjectionWire {
        config,
        diagnostics,
        providers,
        sizes,
    })
}
