use super::super::*;
use super::support::*;
use crate::provider_priority::ProviderEffectiveAvailability as Availability;
use serde_json::json;
use UsagePacingReason as Reason;
use UsagePacingState as State;

fn entry(
    provider: &str,
    model: &str,
    effort: Option<&str>,
) -> UsagePacingEntryWire {
    UsagePacingEntryWire {
        provider: provider.into(),
        model: model.into(),
        effort: effort.map(str::to_owned),
        availability: Availability::Preferred,
    }
}

fn weekly(
    provider: &str,
    left: f64,
    remaining: f64,
) -> UsageWindowObservationWire {
    let (key, scope, duration) = match provider {
        "claude" => (
            "weekly",
            UsageApplicabilityWire::Product {
                product: "claude".into(),
                model_ids: vec![],
            },
            None,
        ),
        "grok" => ("included_weekly", UsageApplicabilityWire::Account, None),
        "muse" => ("weekly", UsageApplicabilityWire::Account, None),
        "agy" => (
            "gemini-weekly",
            UsageApplicabilityWire::ModelFamily {
                family: "gemini".into(),
                model_ids: vec![
                    "gemini-4-neon-xhigh".into(),
                    "gemini-4-carbon-high".into(),
                    "gemini-4-hydrogen-medium".into(),
                    "gemini-4-hydrogen-high".into(),
                    "gemini-4-hydrogen-xhigh".into(),
                ],
            },
            Some(WEEK_SECONDS),
        ),
        _ => (
            "seven_day",
            UsageApplicabilityWire::Account,
            Some(WEEK_SECONDS),
        ),
    };
    indicator_window(
        key,
        100.0 - left,
        Some(NOW + remaining),
        duration,
        scope,
        NOW - 10.0,
    )
}

fn observation(
    provider: &str,
    windows: Vec<UsageWindowObservationWire>,
) -> ProviderUsageObservationWire {
    usage_observation(
        provider,
        "ctx",
        1,
        NOW - 10.0,
        UsageCompleteness::Complete,
        windows,
    )
}

fn request(
    observations: Vec<ProviderUsageObservationWire>,
) -> UsagePacingRequestWire {
    let mut sizes = std::collections::BTreeMap::new();
    sizes.insert(
        "xlarge".into(),
        vec![
            entry("claude", "opus", Some("xhigh")),
            entry("codex", "gpt-6.3-astra", Some("xhigh")),
            entry("agy", "gemini-4-carbon-high", None),
        ],
    );
    sizes.insert(
        "large".into(),
        vec![
            entry("claude", "opus", Some("high")),
            entry("codex", "gpt-6.3-astra", Some("xhigh")),
            entry("agy", "gemini-4-neon-xhigh", None),
        ],
    );
    for (size, effort) in
        [("medium", "xhigh"), ("small", "high"), ("xsmall", "medium")]
    {
        let mut entries = vec![
            if size == "xsmall" {
                entry("claude", "claude-haiku-5-5", Some("xhigh"))
            } else {
                entry("claude", "sonnet", Some(effort))
            },
            entry("codex", "gpt-6-luna", Some(effort)),
            entry("agy", &format!("gemini-4-hydrogen-{effort}"), None),
        ];
        if size != "xsmall" {
            entries.push(entry("grok", "grok-4.6", Some(effort)));
        }
        entries.push(entry("muse", "muse-spark-1.3-contributor", Some(effort)));
        sizes.insert(size.into(), entries);
    }
    UsagePacingRequestWire {
        snapshot: indicator_snapshot(observations, NOW),
        now: NOW,
        known_providers: ["claude", "codex", "agy", "grok", "muse"]
            .map(str::to_owned)
            .to_vec(),
        pacing: None,
        sizes,
    }
}

fn half_week(readings: &[(&str, f64)]) -> UsagePacingRequestWire {
    request(
        readings
            .iter()
            .map(|(name, left)| {
                observation(name, vec![weekly(name, *left, WEEK_SECONDS / 2.0)])
            })
            .collect(),
    )
}

fn pick<'a>(
    preview: &'a UsagePacingProjectionWire,
    size: &str,
) -> &'a UsagePacingCandidateWire {
    preview.sizes[size].pick.as_ref().unwrap()
}

#[test]
fn live_table_picks_all_five_sizes_and_preserves_effort() {
    let readings = [
        ("claude", 83., -5., Some("large")),
        ("codex", 94., 7., Some("medium")),
        ("agy", 96., 41., Some("small")),
        ("grok", 97., 39., None),
        ("muse", 85., 78., None),
    ];
    let mut req = request(
        readings
            .iter()
            .map(|(name, left, room, _)| {
                let remaining = WEEK_SECONDS * (left - room - 5.0) / 95.0;
                observation(name, vec![weekly(name, *left, remaining)])
            })
            .collect(),
    );
    req.pacing =
        Some(json!({"prefer": ["claude", "codex", "agy", ["grok", "muse"]]}));
    let preview = project_usage_pacing(req).unwrap();
    assert!(!preview.config.enabled);
    assert_eq!(preview.providers.len(), 5);
    for (name, left, room, smallest) in readings {
        let p = preview
            .providers
            .iter()
            .find(|p| p.provider == name)
            .unwrap();
        assert_eq!(p.smallest_size.as_deref(), smallest);
        assert_eq!(p.reading.left_percent, Some(left));
        assert!((p.reading.even_percent.unwrap() - (left - room)).abs() < 1e-8);
        assert!((p.reading.room.unwrap() - room).abs() < 1e-8);
    }
    for (size, expected, reason) in [
        (
            "xlarge",
            entry("claude", "opus", Some("xhigh")),
            Reason::FirstChoice,
        ),
        (
            "large",
            entry("claude", "opus", Some("high")),
            Reason::FirstChoice,
        ),
        (
            "medium",
            entry("codex", "gpt-6.3-astra", Some("xhigh")),
            Reason::SteppedUp,
        ),
        (
            "small",
            entry("agy", "gemini-4-neon-xhigh", None),
            Reason::SteppedUp,
        ),
        (
            "xsmall",
            entry("codex", "gpt-6-luna", Some("medium")),
            Reason::OwnModel,
        ),
    ] {
        assert_eq!(pick(&preview, size).entry, expected);
        assert_eq!(preview.sizes[size].reason, reason);
    }
    assert!(preview.sizes["large"]
        .sentence
        .contains("5 points over pace"));
    assert!(preview.sizes["medium"]
        .sentence
        .contains("7 points to spare"));
    assert_eq!(preview.sizes["medium"].runners_up[0].entry.provider, "agy");
}

#[test]
fn thresholds_use_exact_room_and_the_configured_reserve() {
    // Half a week left means an even mark of 55 with a 10% reserve.
    for (size, boundary) in [("large", 45.), ("medium", 55.), ("small", 65.)] {
        for left in [boundary, boundary - 0.001] {
            let mut req = half_week(&[("claude", left), ("codex", 90.)]);
            req.pacing = Some(json!({"reserve_percent": 10}));
            let preview = project_usage_pacing(req).unwrap();
            let expected = if left == boundary { "claude" } else { "codex" };
            let chosen = pick(&preview, size);
            assert_eq!(chosen.entry.provider, expected);
            assert_eq!(chosen.source_size, "large");
            assert_eq!(chosen.reading.even_percent, Some(55.));
            if left == boundary {
                assert_eq!(chosen.entry.effort.as_deref(), Some("high"));
            }
        }
    }
}

#[test]
fn preference_ties_use_room_then_pool_order_and_never_reorder_xlarge() {
    let mut req = half_week(&[("claude", 65.), ("codex", 75.), ("agy", 75.)]);
    let default = project_usage_pacing(req.clone()).unwrap();
    assert_eq!(pick(&default, "medium").entry.provider, "claude");
    req.pacing = Some(json!({"prefer": [["agy", "codex", "claude"]]}));
    let tied = project_usage_pacing(req.clone()).unwrap();
    assert_eq!(pick(&tied, "xlarge").entry.provider, "claude");
    assert_eq!(pick(&tied, "medium").entry.provider, "codex");
    assert_eq!(pick(&tied, "xsmall").entry.provider, "codex");
    req.pacing = Some(json!({"prefer": ["grok"]}));
    req.sizes.get_mut("large").unwrap().reverse();
    let unlisted = project_usage_pacing(req).unwrap();
    assert_eq!(pick(&unlisted, "medium").entry.provider, "agy");
}

#[test]
fn own_pool_prefers_known_room_then_unknown_then_reserve() {
    let req = half_week(&[("claude", 32.), ("codex", 41.), ("agy", 5.)]);
    let preview = project_usage_pacing(req).unwrap();
    let small = &preview.sizes["small"];
    assert_eq!(small.reason, Reason::OwnModel);
    assert_eq!(pick(&preview, "small").entry.provider, "codex");
    assert_eq!(
        small
            .runners_up
            .iter()
            .map(|c| c.entry.provider.as_str())
            .collect::<Vec<_>>(),
        ["claude", "grok", "muse", "agy"]
    );
    let overflow = project_usage_pacing(half_week(&[
        ("claude", 50.),
        ("codex", 51.),
        ("grok", 90.),
        ("muse", 95.),
    ]))
    .unwrap();
    assert_eq!(pick(&overflow, "small").entry.provider, "muse");
    assert_eq!(pick(&overflow, "small").source_size, "small");
}

#[test]
fn all_at_reserve_only_own_models_remain_and_xlarge_defers() {
    let req = half_week(&[
        ("claude", 5.),
        ("codex", 5.),
        ("agy", 5.),
        ("muse", 5.),
        ("grok", 5.),
    ]);
    let preview = project_usage_pacing(req).unwrap();
    assert_eq!(preview.sizes["xlarge"].reason, Reason::NoCandidate);
    assert!(preview.sizes["xlarge"].pick.is_none());
    for size in ["large", "medium", "small", "xsmall"] {
        assert_eq!(pick(&preview, size).source_size, size);
        assert_eq!(pick(&preview, size).reading.state, State::AtReserve);
        assert_eq!(preview.sizes[size].reason, Reason::OwnModel);
    }
}

#[test]
fn stale_expired_and_nonweekly_readings_cannot_step_up() {
    let mut stale = weekly("claude", 90., WEEK_SECONDS / 2.);
    stale.observed_at = NOW - 3600.01;
    let expired = weekly("claude", 90., 0.);
    let mut other = weekly("claude", 90., WEEK_SECONDS / 2.);
    other.duration_seconds = Some(MONTH_SECONDS);
    let mut incomplete = weekly("claude", 90., WEEK_SECONDS / 2.);
    incomplete.resets_at = None;
    for window in [stale, expired, other, incomplete] {
        let mut req = request(vec![
            observation("claude", vec![window]),
            observation("codex", vec![weekly("codex", 45., WEEK_SECONDS / 2.)]),
        ]);
        let preview = project_usage_pacing(req.clone()).unwrap();
        assert_eq!(preview.providers[0].reading.state, State::Unknown);
        assert_eq!(pick(&preview, "medium").entry.provider, "codex");
        assert_eq!(pick(&preview, "medium").source_size, "medium");
        req.snapshot.providers.retain(|p| p.provider == "claude");
        let none = project_usage_pacing(req).unwrap();
        assert!(none
            .sizes
            .values()
            .all(|d| d.reason == Reason::NoReadings && d.pick.is_none()));
    }
}

#[test]
fn reevaluate_age_and_reset_at_launch_instead_of_snapshot_time() {
    for remaining in [3600., WEEK_SECONDS / 2.] {
        let mut window = weekly("claude", 99., remaining);
        window.observed_at = NOW;
        let mut req = request(vec![observation("claude", vec![window])]);
        req.now = NOW + 3600.;
        let preview = project_usage_pacing(req.clone()).unwrap();
        assert_eq!(preview.sizes["medium"].pick.is_some(), remaining > 3600.);
        req.now += 0.001;
        assert_eq!(
            project_usage_pacing(req).unwrap().sizes["medium"].reason,
            Reason::NoReadings
        );
    }
}

#[test]
fn full_week_without_reset_is_exactly_on_pace() {
    let mut window = weekly("claude", 100., WEEK_SECONDS);
    window.resets_at = None;
    let preview = project_usage_pacing(request(vec![observation(
        "claude",
        vec![window],
    )]))
    .unwrap();
    assert_eq!(preview.providers[0].reading.state, State::OnPace);
    assert_eq!(preview.providers[0].reading.room, Some(0.));
    assert_eq!(preview.providers[0].reading.even_percent, Some(100.));
    assert_eq!(preview.sizes["medium"].reason, Reason::SteppedUp);
    assert_eq!(preview.sizes["small"].reason, Reason::OwnModel);
}

#[test]
fn session_floor_is_inclusive_and_independent_of_weekly_reserve() {
    for used in [94.99, 95., 100.] {
        let week = weekly("claude", 80., WEEK_SECONDS / 2.);
        let session = indicator_window(
            "session",
            used,
            Some(NOW + 900.),
            None,
            week.applicability.clone(),
            NOW - 10.,
        );
        let mut req = request(vec![
            observation("claude", vec![week, session]),
            observation("codex", vec![weekly("codex", 80., WEEK_SECONDS / 2.)]),
        ]);
        req.pacing = Some(json!({"reserve_percent": 0}));
        let preview = project_usage_pacing(req).unwrap();
        for size in ["xlarge", "large", "medium", "small", "xsmall"] {
            let expected = if used >= 95. { "codex" } else { "claude" };
            assert_eq!(pick(&preview, size).entry.provider, expected);
        }
        if used >= 95. {
            assert_eq!(preview.providers[0].reading.state, State::SessionLow);
        }
    }
}

#[test]
fn model_limit_takes_minimum_room_only_for_matching_entries() {
    let fable_key = "weekly:claude-fable-5";
    for used in [25., 100.] {
        let mut fable = claude_fable_window(fable_key, used, NOW - 10.);
        fable.duration_seconds = None;
        let mut req = request(vec![observation(
            "claude",
            vec![weekly("claude", 80., WEEK_SECONDS / 2.), fable],
        )]);
        let large = req.sizes.get_mut("large").unwrap();
        large.insert(0, entry("claude", "claude-fable-5", Some("xhigh")));
        let preview = project_usage_pacing(req).unwrap();
        let opus = pick(&preview, "small");
        assert_eq!(opus.entry.model, "opus");
        assert_eq!(preview.providers[0].model.as_deref(), Some("opus"));
        assert_eq!(preview.providers[0].reading, opus.reading);
        assert_eq!(opus.reading.room, Some(27.5));
        let fable = preview.sizes["large"]
            .runners_up
            .iter()
            .find(|c| c.entry.model == "claude-fable-5");
        if used == 100. {
            assert!(fable.is_none());
        } else {
            let reading = &fable.unwrap().reading;
            assert_eq!(reading.room, Some(-25.));
            assert_eq!(reading.window_key.as_deref(), Some(fable_key));
        }
    }
}

#[test]
fn unavailable_and_sparing_members_respect_existing_pool_rules() {
    let mut req = half_week(&[("claude", 90.), ("codex", 90.), ("agy", 90.)]);
    for pool in req.sizes.values_mut() {
        pool[0].availability = Availability::Sparing;
        pool[1].availability = Availability::Unavailable;
    }
    let preview = project_usage_pacing(req.clone()).unwrap();
    assert_eq!(pick(&preview, "xlarge").entry.provider, "claude");
    assert_eq!(pick(&preview, "medium").entry.provider, "agy");
    assert_eq!(pick(&preview, "xsmall").entry.provider, "agy");
    for pool in req.sizes.values_mut() {
        pool.truncate(2);
    }
    let spared = project_usage_pacing(req).unwrap();
    assert_eq!(pick(&spared, "medium").source_size, "medium");
    assert_eq!(pick(&spared, "medium").entry.provider, "claude");
}

#[test]
fn invalid_config_disables_picking_with_one_diagnostic() {
    for invalid in [
        json!(false),
        json!({"enabled": "yes"}),
        json!({"prefer": "claude"}),
        json!({"prefer": ["claude", ["codex", "claude"]]}),
        json!({"prefer": ["missing"]}),
        json!({"prefer": [[]]}),
        json!({"prefer": [[["claude"]]]}),
        json!({"reserve_percent": -0.01}),
        json!({"reserve_percent": 50.01}),
        json!({"reserve_percent": true}),
        json!({"unexpected": 5}),
    ] {
        let mut req = half_week(&[("claude", 90.)]);
        req.pacing = Some(invalid);
        let preview = project_usage_pacing(req).unwrap();
        assert_eq!(preview.diagnostics.len(), 1);
        assert!(preview.diagnostics[0]
            .path
            .starts_with("llm_provider.pacing"));
        assert_eq!(preview.config, UsagePacingConfigWire::default());
        assert!(preview
            .sizes
            .values()
            .all(|d| d.reason == Reason::InvalidConfig && d.pick.is_none()));
    }
    let settings = json!({"enabled": true, "prefer": ["alpha", ["beta", "plugin"]], "reserve_percent": 50});
    let validation = validate_usage_pacing_config(
        Some(&settings),
        &["alpha".into(), "beta".into(), "plugin".into()],
    );
    assert!(validation.diagnostics.is_empty());
    assert!(validation.config.enabled);
    assert_eq!(validation.config.reserve_percent, 50.0);
    assert_eq!(validation.config.prefer[1], ["beta", "plugin"]);
}
