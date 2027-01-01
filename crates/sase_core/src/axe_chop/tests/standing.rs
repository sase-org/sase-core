use serde_json::{json, Value};

use crate::axe_chop::*;
use crate::config::ConfigDiagnosticWire;

fn diagnostics(job: Value) -> Vec<ConfigDiagnosticWire> {
    let req = serde_json::from_value(json!({
        "schema_version": 1,
        "config": {"routines": {"daily": {"jobs": {"check": job}}}},
        "provenance": {"routines.daily.jobs.check": "project"},
    }))
    .unwrap();
    validate_axe_config(&req).unwrap()
}

#[test]
fn policies_validate_on_project_sources_and_literal_overrides() {
    for job in [
        json!({"script": "legacy"}),
        json!({"standing": "file-size", "for_each": {"source": "projects", "names": ["sase"]},
               "runs": {"per_day": 12, "review": "misses", "observe": true}}),
        json!({"standing": "docs", "for_each": {"targets": [
            {"project": "sase", "overrides": {"runs": {"per_day": 1}}},
            {"target": {"project": "bob-cli"}, "overrides": {
                "standing": "release", "runs": {"review": "each", "observe": false}
            }}
        ]}}),
        json!({"for_each": [
            {"name": "ordinary"},
            {"project": "sase", "_overrides": {"standing": "one_task", "runs": {}}}
        ]}),
    ] {
        assert_eq!(diagnostics(job), vec![]);
    }
}

#[test]
fn invalid_policies_point_to_the_source_and_bad_key() {
    for (field, value, code) in [
        ("standing", json!(""), "invalid_standing"),
        ("standing", json!("a".repeat(65)), "invalid_standing"),
        ("standing", json!("not/a slug"), "invalid_standing"),
        ("standing", json!("two--words"), "invalid_standing"),
        ("standing", json!(false), "invalid_standing"),
        ("runs", json!(false), "type_mismatch"),
        ("runs", json!({"per_day": 0}), "non_positive_integer"),
        ("runs", json!({"per_day": 1.5}), "non_positive_integer"),
        ("runs", json!({"review": "never"}), "invalid_review"),
        ("runs", json!({"observe": "true"}), "type_mismatch"),
        ("runs", json!({"per_week": 12}), "unknown_key"),
    ] {
        let mut job =
            json!({"standing":"docs", "for_each":{"source":"projects"}});
        job[field] = value;
        let errors = diagnostics(job);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(errors[0].code, code);
        assert!(errors[0]
            .path
            .as_ref()
            .unwrap()
            .starts_with(&format!("routines.daily.jobs.check.{field}")));
        assert_eq!(errors[0].layer.as_deref(), Some("project"));
    }
    for job in [
        json!({"standing":"docs"}),
        json!({"standing":"docs", "for_each": []}),
        json!({"standing":"docs", "for_each": {"source":"machines"}}),
        json!({"standing":"docs", "for_each": [{"project":"sase"}, {"name":"server"}]}),
        json!({"for_each": [{"target":{"project":" "}, "overrides":{"standing":"docs"}}]}),
    ] {
        assert_eq!(diagnostics(job)[0].code, "standing_requires_project");
    }
    for job in [
        json!({"runs": {"review":"each"}}),
        json!({"for_each": [{"project":"sase", "overrides":{"runs":{}}}]}),
    ] {
        assert_eq!(diagnostics(job)[0].code, "runs_requires_standing");
    }
    let errors = diagnostics(json!({"standing": "docs", "for_each":[
        {"project":"sase", "overrides":{"runs":{"per_day": -1}}}
    ]}));
    assert_eq!(
        errors[0].path.as_deref(),
        Some("routines.daily.jobs.check.for_each[0].overrides.runs.per_day")
    );
}

#[test]
fn findings_include_unproposed_items_and_preserve_legacy_absence() {
    let mut result = json!({
        "schema_version": 1, "status": "ok",
        "proposed_launches": [{"prompt":"fix", "workspace":"git:sase"}],
    });
    let round_trip = |value: &Value| {
        serde_json::to_value(parse_chop_result(&value.to_string()).unwrap())
            .unwrap()
    };
    let legacy = round_trip(&result);
    assert!(legacy.get("findings").is_none());
    assert!(legacy["proposed_launches"][0].get("item").is_none());
    result["findings"] = json!([]);
    assert_eq!(round_trip(&result)["findings"], json!([]));
    result["findings"] = json!([
        {"item":"src/a file.py", "evidence":"715 lines", "title":"Split the module"},
        {"item":"src/b.py", "evidence":"703 lines"},
    ]);
    result["proposed_launches"][0]["item"] = json!("src/a file.py");
    let parsed = round_trip(&result);
    assert_eq!(parsed["findings"], result["findings"]);
    assert_eq!(parsed["proposed_launches"][0]["item"], "src/a file.py");
    result["proposed_launches"][0]["item"] = json!("missing");
    assert_eq!(
        parse_chop_result(&result.to_string()).unwrap_err().code,
        "unknown_finding"
    );
}

#[test]
fn invalid_findings_and_proposal_items_fail_closed() {
    for findings in [
        json!({"item":"x", "evidence":"x"}),
        json!([{"item":"x"}]),
        json!([{"item":"x","evidence":3}]),
        json!([{"item":"x","evidence":" "}]),
        json!([{"item":"x","evidence":"x","title":""}]),
        json!([{"item":"x","evidence":"x","other":false}]),
        json!([{"item":"x","evidence":"x"},{"item":"x","evidence":"y"}]),
    ] {
        let doc = json!({"schema_version":1,"status":"ok","findings":findings});
        assert!(parse_chop_result(&doc.to_string()).is_err(), "{doc}");
    }
    for item in ["", " ", "one\ntwo", "x\r", "x\0"] {
        for extra in [
            json!({"findings":[{"item":item, "evidence":"x"}]}),
            json!({"proposed_launches":[{"item":item,"prompt":"fix","workspace":"git:sase"}]}),
        ] {
            let mut doc = extra;
            doc["status"] = json!("ok");
            doc["schema_version"] = json!(1);
            assert_eq!(
                parse_chop_result(&doc.to_string()).unwrap_err().code,
                "invalid_item"
            );
        }
    }
}

#[test]
fn undecided_results_give_a_reason_and_no_answer() {
    // Scripts validate a decoded document, and the runner parses its text.
    let both = |doc: &Value| {
        let decoded =
            serde_json::from_value::<ChopResultDocumentWire>(doc.clone())
                .unwrap();
        let written = validate_chop_result(&decoded).map(|()| decoded);
        let read = parse_chop_result(&doc.to_string());
        assert_eq!(written, read);
        read
    };
    let valid = json!({
        "schema_version": 1, "status": "undecided",
        "reason": "no release attempt has tried bob-1 yet",
    });
    let result = both(&valid).unwrap();
    assert_eq!(result.status, ChopResultStatusWire::Undecided);
    let round_trip = serde_json::to_value(&result).unwrap();
    assert_eq!(round_trip["status"], "undecided");
    assert_eq!(round_trip["reason"], valid["reason"]);
    assert!(round_trip.get("findings").is_none());

    for (field, value, code) in [
        ("reason", Value::Null, "missing_reason"),
        ("reason", json!(" "), "blank_value"),
        ("findings", json!([]), "findings_for_undecided_status"),
        (
            "findings",
            json!([{"item":"x", "evidence":"x"}]),
            "findings_for_undecided_status",
        ),
        (
            "proposed_launches",
            json!([{"prompt":"fix", "workspace":"git:sase"}]),
            "proposals_for_non_actionable_status",
        ),
    ] {
        let mut doc = valid.clone();
        doc[field] = value;
        assert_eq!(both(&doc).unwrap_err().code, code, "{doc}");
    }
}

const NOW: &str = "2026-12-27T17:00:00Z";

fn findings(items: &[&str]) -> Value {
    Value::Array(
        items
            .iter()
            .map(|item| json!({"item":item,"evidence":"over limit"}))
            .collect(),
    )
}

fn settled(item: &str, verdict: &str, hour: u32) -> Value {
    json!({
        "state":"settled", "items":[item], "verdict":verdict,
        "started_at":format!("2026-12-27T{hour:02}:00:00Z"),
        "ended_at":format!("2026-12-27T{hour:02}:30:00Z")
    })
}

fn start_request(extra: Value) -> StandingStartRequestWire {
    let mut base = json!({"schema_version":1, "now":NOW, "timezone":"America/New_York",
        "recent_runs":[], "findings":findings(&["a", "b"]), "paused":false});
    base.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(base).unwrap()
}

fn start(extra: Value) -> StandingStartDecisionWire {
    decide_standing_start(&start_request(extra)).unwrap()
}

fn verdict(extra: Value) -> StandingVerdictDecisionWire {
    let mut base = json!({"schema_version":1, "now":NOW, "items":["a"], "end":"completed",
        "recent_runs":[], "findings":findings(&["a"]), "paused":false});
    base.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    decide_standing_verdict(&serde_json::from_value(base).unwrap()).unwrap()
}

#[test]
fn start_requires_open_task_known_history_and_eligible_findings() {
    for (extra, why) in [
        (json!({"closed":true}), "closed"),
        (json!({"paused":true,"manual":true}), "paused"),
        (json!({"recent_runs":null}), "unavailable"),
        (json!({"findings":null}), "inconclusive"),
        (json!({"findings":[]}), "no findings"),
        (json!({"proposed_items":[]}), "no eligible"),
        (
            json!({"recent_runs":[{"state":"open","started_at":NOW}],"manual":true}),
            "already open",
        ),
    ] {
        let decision = start(extra);
        assert!(!decision.may_start && decision.items.is_empty());
        assert!(
            decision.reason.contains(why) && !decision.reason.contains('\n'),
            "{decision:?}"
        );
    }
    let decision = start(
        json!({"recent_runs":[{"state":"ready"},{"state":"canceled"}],
        "proposed_items":["b","b"]}),
    );
    assert!(decision.may_start);
    assert_eq!(decision.items, ["b"]);
    assert_eq!(decision.started_today, 0);
}

#[test]
fn day_boundary_uses_start_in_configured_zone_including_dst() {
    for (now, started, today) in [
        ("2026-12-27T05:00:00Z", "2026-12-27T04:59:59Z", 0),
        ("2026-12-27T23:59:59-05:00", "2026-12-27T05:00:00Z", 1),
        // Local days are 23 and 25 hours, respectively.
        ("2026-03-09T00:00:00-04:00", "2026-03-08T00:30:00-05:00", 0),
        ("2026-11-01T23:59:00-05:00", "2026-11-01T00:30:00-04:00", 1),
    ] {
        let decision = start(json!({"now":now,"per_day":1, "recent_runs":[
            {"state":"settled", "started_at": started, "ended_at": now,
             "items":["a","b"], "verdict":"fixed"}
        ]}));
        assert_eq!(decision.started_today, today);
        assert_eq!(decision.may_start, today == 0);
    }
    let canceled = json!({"state":"canceled", "started_at":NOW});
    let runs = vec![canceled; 12];
    let at_limit = start(json!({"recent_runs":runs}));
    assert!(!at_limit.may_start);
    assert_eq!(at_limit.started_today, 12);
    assert!(start(json!({"recent_runs":runs,"manual":true})).may_start);
}

#[test]
fn two_misses_set_aside_only_that_item_until_expiry_or_resume() {
    let runs = [settled("a", "missed", 12), settled("a", "missed", 13)];
    let decision = start(json!({"recent_runs":runs}));
    assert_eq!(decision.set_aside, ["a"]);
    assert_eq!(
        serde_json::to_value(&decision.set_aside_until).unwrap(),
        json!({"a": "2027-01-03T13:30:00Z"})
    );
    assert_eq!(decision.items, ["b"]);
    assert!(decision.may_start);
    let blocked =
        start(json!({"recent_runs":runs,"findings":findings(&["a"])}));
    assert!(!blocked.may_start);
    assert!(blocked.reason.contains("set aside"));
    let before =
        start(json!({"recent_runs":runs, "now":"2027-01-03T13:29:59Z"}));
    assert_eq!(before.set_aside, ["a"]);
    let after =
        start(json!({"recent_runs":runs, "now":"2027-01-03T13:30:00Z"}));
    assert_eq!(after.items, ["a", "b"]);
    assert!(after.set_aside_until.is_empty());
    let resumed =
        start(json!({"recent_runs":runs,"resumed_at":"2026-12-27T13:00:00Z"}));
    assert!(resumed.set_aside.is_empty());
    assert_eq!(resumed.started_today, 2);
    let retry =
        verdict(json!({"recent_runs":runs,"now":"2027-01-03T14:00:00Z"}));
    assert!(retry.newly_set_aside.is_empty());
}

#[test]
fn fresh_check_only_judges_the_work_of_this_run() {
    use StandingVerdictWire::*;
    for (extra, expected) in [
        (json!({"findings":null}), None),
        (json!({"recent_runs":null}), None),
        (json!({"end":"interrupted","findings":null}), None),
        (json!({"end":"canceled"}), None),
        (json!({"end":"unstarted"}), None),
        (json!({"end":"unstarted","findings":[]}), Some(AlreadyTrue)),
        (json!({"findings":[]}), Some(Fixed)),
        (json!({"findings":findings(&["b"])}), Some(Fixed)),
        (json!({}), Some(Missed)),
        (json!({"end":"interrupted"}), Some(Interrupted)),
        // The items are gone, so it doesn't matter how the agents ended.
        (json!({"end":"interrupted","findings":[]}), Some(Fixed)),
        (
            json!({"end":"interrupted","findings":findings(&["b"])}),
            Some(Fixed),
        ),
        (
            json!({"end":"interrupted","findings":[],"recent_runs":[settled("a","interrupted",12)]}),
            Some(Fixed),
        ),
        (
            json!({"end":"interrupted","items":["a","b"],"findings":findings(&["b"])}),
            Some(Interrupted),
        ),
        (
            json!({"end":"interrupted","recent_runs":[settled("b","interrupted",12)]}),
            Some(Interrupted),
        ),
        (
            json!({"end":"interrupted","recent_runs":[settled("a","interrupted",12)]}),
            Some(Missed),
        ),
        (
            json!({"end":"interrupted","recent_runs":[settled("a","interrupted",12),settled("a","fixed",13)]}),
            Some(Interrupted),
        ),
    ] {
        let decision = verdict(extra);
        assert_eq!(decision.verdict, expected, "{decision:?}");
        assert!(!decision.pause);
    }
}

#[test]
fn pause_counts_missed_runs_across_items_and_ignores_person_cancellations() {
    let prior = [
        settled("a", "missed", 10),
        settled("b", "missed", 11),
        json!({"state":"canceled","started_at":"2026-12-27T12:00:00Z"}),
    ];
    let third = verdict(json!({"recent_runs":prior}));
    assert!(third.pause);
    assert_eq!(third.newly_set_aside, ["a"]);
    assert!(!verdict(json!({"recent_runs":prior,"paused":true})).pause);
    assert!(!verdict(json!({"recent_runs":prior,"end":"canceled"})).pause);
    assert!(
        !verdict(
            json!({"recent_runs":prior,"resumed_at":"2026-12-27T11:00:00Z"})
        )
        .pause
    );
    let interrupted = verdict(json!({"recent_runs":prior,"end":"interrupted"}));
    assert!(!interrupted.pause);
    let mut runs = prior.to_vec();
    runs.push(settled("a", "interrupted", 13));
    assert!(verdict(json!({"recent_runs":runs, "end":"interrupted"})).pause);
    runs.push(settled("a", "fixed", 14));
    runs.reverse();
    let after_fix = verdict(json!({"recent_runs":runs}));
    assert!(!after_fix.pause);
    assert!(after_fix.newly_set_aside.is_empty());
}

#[test]
fn a_partial_fix_counts_once_and_only_charges_items_still_false() {
    let result =
        verdict(json!({"items":["a","b"], "findings":findings(&["b","c"]),
        "recent_runs":[settled("a","missed",9)]}));
    assert_eq!(result.verdict, Some(StandingVerdictWire::Missed));
    assert_eq!(result.missed_items, ["b"]);
    assert!(result.newly_set_aside.is_empty());
    let mut partial = settled("a", "missed", 10);
    partial["items"] = json!(["a", "b"]);
    partial["missed_items"] = json!(result.missed_items);
    let replay =
        start(json!({"recent_runs":[settled("a","missed",9),partial]}));
    assert_eq!(replay.items, ["a", "b"]);
}

#[test]
fn bad_history_and_limits_never_authorize_work() {
    for extra in [
        json!({"per_day":0}),
        json!({"schema_version":2}),
        json!({"timezone":"unknown"}),
        json!({"now":"today"}),
        json!({"resumed_at":"invalid"}),
        json!({"recent_runs":[{"state":"open","started_at":"12:00"}]}),
    ] {
        assert!(decide_standing_start(&start_request(extra)).is_err());
    }
}

#[test]
fn streaks_follow_settlement_times_even_across_a_resume() {
    let runs = [
        settled("a", "missed", 12),
        settled("b", "missed", 13),
        settled("c", "missed", 14),
    ];
    assert!(!start(json!({"recent_runs":runs})).may_start);
    let resumed =
        start(json!({"recent_runs":runs,"resumed_at":"2026-12-27T14:01:00Z"}));
    assert!(resumed.may_start);
    assert_eq!(resumed.started_today, 3);
    let next = verdict(json!({
        "recent_runs":runs, "resumed_at":"2026-12-27T14:01:00Z",
        "items":["c"],"findings":findings(&["c"])
    }));
    assert_eq!(next.newly_set_aside, ["c"]);
    assert!(!next.pause);
}

#[test]
fn replay_accepts_the_empty_missed_list_and_rejects_impossible_subsets() {
    let mut run = settled("a", "interrupted", 12);
    run["missed_items"] = json!([]);
    let repeat = verdict(json!({"recent_runs":[run],"end":"interrupted"}));
    assert_eq!(repeat.verdict, Some(StandingVerdictWire::Missed));
    run["verdict"] = json!("missed");
    for subset in [json!([]), json!(["b"]), json!(["a", "a"])] {
        run["missed_items"] = subset;
        assert!(decide_standing_start(&start_request(
            json!({"recent_runs":[run]})
        ))
        .is_err());
    }
}
