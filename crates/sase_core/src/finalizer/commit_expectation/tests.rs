use serde_json::json;

use super::*;

fn commit(method: &str, sha: &str) -> CommitMarkerFactWire {
    CommitMarkerFactWire {
        method: method.into(),
        run_id: Some("run-1".into()),
        cwd: Some("/repo".into()),
        commit_sha: Some(sha.into()),
        result: Some(sha.into()),
        pushed: Some(true),
        ..CommitMarkerFactWire::default()
    }
}

fn facts(mode: CommitExpectationModeWire) -> CommitExpectationFactsWire {
    CommitExpectationFactsWire {
        schema_version: COMMIT_EXPECTATION_WIRE_SCHEMA_VERSION,
        mode,
        markers: Vec::new(),
        upheld_deferrals: Vec::new(),
        no_commit_reason: None,
        assigned_bead: None,
        terminal: CommitExpectationTerminalWire::Settled,
        terminal_cause: None,
        evidence_errors: Vec::new(),
    }
}

fn required() -> CommitExpectationFactsWire {
    facts(CommitExpectationModeWire::Required)
}

fn bead(
    state: AssignedBeadStateWire,
    closed_by_session: bool,
) -> CommitExpectationBeadFactWire {
    CommitExpectationBeadFactWire {
        id: "sase-1.2".into(),
        state,
        closed_by_session,
    }
}

fn project(facts: &CommitExpectationFactsWire) -> CommitExpectationStatusWire {
    project_session_commit_status(facts).unwrap()
}

const GOOD_DETAIL: &str = "the fix already landed in commit abc123 yesterday";

// --- classify_qualifying_commit -------------------------------------------

#[test]
fn every_host_commit_method_qualifies() {
    for method in QUALIFYING_COMMIT_METHODS {
        assert!(
            classify_qualifying_commit(&commit(method, "abc")),
            "{method}"
        );
    }
    let mut padded = commit(" create_commit ", "abc");
    padded.pushed = None;
    assert!(classify_qualifying_commit(&padded));
}

#[test]
fn sdd_commit_and_unknown_methods_never_qualify() {
    assert!(!classify_qualifying_commit(&commit("sdd_commit", "abc")));
    assert!(!classify_qualifying_commit(&commit("amend", "abc")));
    assert!(!classify_qualifying_commit(&commit("", "abc")));
}

#[test]
fn unpushed_superseded_settled_and_sidecar_markers_do_not_qualify() {
    let mut unpushed = commit("create_commit", "abc");
    unpushed.pushed = Some(false);
    let mut superseded = commit("create_commit", "abc");
    superseded.superseded_by = Some("def".into());
    let mut settled = commit("create_commit", "abc");
    settled.settled = true;
    let mut sidecar = commit("create_commit", "abc");
    sidecar.beads_sidecar = true;
    for marker in [unpushed, superseded, settled, sidecar] {
        assert!(!classify_qualifying_commit(&marker), "{marker:?}");
    }
}

#[test]
fn marker_without_commit_or_result_does_not_qualify() {
    let mut marker = commit("create_commit", "abc");
    marker.commit_sha = None;
    marker.result = Some("  ".into());
    assert!(!classify_qualifying_commit(&marker));
    marker.result = Some("/tmp/proposal.diff".into());
    assert!(classify_qualifying_commit(&marker));
}

// --- parse_no_commit_reason ------------------------------------------------

#[test]
fn parses_every_kind() {
    for kind in NoCommitReasonKindWire::ALL {
        let raw = format!("{}: {GOOD_DETAIL}", kind.as_str());
        let reason = parse_no_commit_reason(&raw).unwrap();
        assert_eq!(reason.kind, kind);
        assert_eq!(reason.detail, GOOD_DETAIL);
    }
}

#[test]
fn kind_is_case_and_separator_tolerant_and_detail_is_collapsed() {
    let reason = parse_no_commit_reason(
        "  No-Change Needed :  the config   already\n sets this flag  ",
    )
    .unwrap();
    assert_eq!(reason.kind, NoCommitReasonKindWire::NoChangeNeeded);
    assert_eq!(reason.detail, "the config already sets this flag");
}

#[test]
fn detail_may_contain_colons() {
    let reason =
        parse_no_commit_reason("blocked: needs approval: gate abc-123 is open")
            .unwrap();
    assert_eq!(reason.kind, NoCommitReasonKindWire::Blocked);
    assert_eq!(reason.detail, "needs approval: gate abc-123 is open");
}

#[test]
fn rejects_empty_and_missing_separator() {
    assert_eq!(
        parse_no_commit_reason("  "),
        Err(NoCommitReasonError::Empty)
    );
    let error =
        parse_no_commit_reason("blocked waiting on approval").unwrap_err();
    assert_eq!(error, NoCommitReasonError::MissingSeparator);
    assert_eq!(error.code(), "missing_separator");
}

#[test]
fn rejects_unknown_kind_and_lists_the_known_kinds() {
    let error =
        parse_no_commit_reason(&format!("skipped: {GOOD_DETAIL}")).unwrap_err();
    assert_eq!(error.code(), "unknown_kind");
    let message = error.to_string();
    assert!(message.contains("\"skipped\""), "{message}");
    for kind in NoCommitReasonKindWire::ALL {
        assert!(message.contains(kind.as_str()), "{message}");
    }
    let error =
        parse_no_commit_reason(&format!(": {GOOD_DETAIL}")).unwrap_err();
    assert_eq!(error.code(), "unknown_kind");
}

#[test]
fn rejects_placeholder_details() {
    for raw in [
        "already_done: n/a",
        "no_change_needed: None.",
        "no_change_needed: Nothing to commit!",
        "blocked: <detail>",
        "incomplete: ----------------------",
        "already_done: already done",
        "non_repository_work: non repository work",
        "delegated: `TBD`",
    ] {
        let error = parse_no_commit_reason(raw).unwrap_err();
        assert_eq!(error.code(), "placeholder_detail", "{raw}: {error}");
    }
}

#[test]
fn rejects_short_and_long_details() {
    let error = parse_no_commit_reason("blocked: need approval").unwrap_err();
    assert_eq!(
        error,
        NoCommitReasonError::ShortDetail {
            chars: 13,
            min: NO_COMMIT_REASON_MIN_DETAIL_CHARS
        }
    );
    let error = parse_no_commit_reason("blocked:").unwrap_err();
    assert_eq!(error.code(), "short_detail");
    let long = format!(
        "blocked: {}",
        "x".repeat(NO_COMMIT_REASON_MAX_DETAIL_CHARS + 1)
    );
    assert_eq!(
        parse_no_commit_reason(&long).unwrap_err().code(),
        "long_detail"
    );
    let exact =
        format!("blocked: {}", "x".repeat(NO_COMMIT_REASON_MIN_DETAIL_CHARS));
    assert!(parse_no_commit_reason(&exact).is_ok());
}

#[test]
fn check_wire_reports_valid_and_invalid_values() {
    let ok = check_no_commit_reason(&format!("delegated: {GOOD_DETAIL}"));
    assert!(ok.valid);
    assert_eq!(ok.kind, Some(NoCommitReasonKindWire::Delegated));
    assert_eq!(ok.detail.as_deref(), Some(GOOD_DETAIL));
    assert_eq!(ok.error_code, None);

    let bad = check_no_commit_reason("done");
    assert!(!bad.valid);
    assert_eq!(bad.kind, None);
    assert_eq!(bad.error_code.as_deref(), Some("missing_separator"));
    assert!(bad.error.unwrap().contains("'<kind>: <detail>'"));
}

// --- project_session_commit_status -----------------------------------------

#[test]
fn absent_stamp_is_not_expected_and_quiet() {
    let mut facts = facts(CommitExpectationModeWire::Absent);
    facts.evidence_errors = vec!["boom".into()];
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::NotExpected);
    assert!(!out.loud);
}

#[test]
fn handoff_pending_defers_the_verdict() {
    let mut facts = required();
    facts.terminal = CommitExpectationTerminalWire::HandoffPending;
    facts.evidence_errors = vec!["unreadable".into()];
    facts.markers = vec![commit("create_commit", "abc")];
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Pending);
    assert!(!out.loud);
}

#[test]
fn evidence_errors_are_unavailable_and_quiet() {
    let mut facts = required();
    facts.markers = vec![commit("create_commit", "abc")];
    facts.evidence_errors =
        vec!["commit_results.json unreadable".into(), "  ".into()];
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Unavailable);
    assert_eq!(out.error.as_deref(), Some("commit_results.json unreadable"));
    assert!(!out.loud);
    assert!(out.summary.starts_with("commit expectation unavailable:"));

    facts.evidence_errors = vec![" ".into()];
    assert_eq!(project(&facts).status, CommitExpectationStatusKindWire::Met);
}

#[test]
fn qualifying_commit_is_met_and_outranks_a_reason() {
    let mut facts = required();
    facts.markers = vec![
        commit("create_commit", "abc"),
        commit("create_pull_request", "def"),
    ];
    facts.no_commit_reason = Some("garbage".into());
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Met);
    assert_eq!(out.commit_count, 2);
    assert!(!out.loud);
    assert_eq!(out.summary, "commit expectation met: 2 commits");
    assert_eq!(out.reason_kind, None);
}

#[test]
fn copied_markers_count_once() {
    let mut copy = commit("create_commit", "abc");
    copy.run_id = Some("monitor-run".into());
    let mut facts = required();
    facts.markers = vec![commit("create_commit", "abc"), copy];
    let out = project(&facts);
    assert_eq!(out.commit_count, 1);
    assert_eq!(out.summary, "commit expectation met: 1 commit");
}

#[test]
fn linked_repo_only_commit_is_met() {
    let mut linked = commit("create_commit", "abc");
    linked.cwd = Some("/workspace/sase/repos/linked/sase-core".into());
    let mut facts = required();
    facts.markers = vec![linked];
    assert_eq!(project(&facts).status, CommitExpectationStatusKindWire::Met);
}

#[test]
fn sdd_commit_only_session_is_not_met() {
    let mut facts = required();
    facts.markers = vec![commit("sdd_commit", "abc")];
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Unexplained);
    assert_eq!(out.cause_code, Some(UnexplainedCauseWire::MissingReason));
    assert!(out.loud);
}

#[test]
fn upheld_deferral_satisfies_alone_and_mixed_with_commits() {
    let mut facts = required();
    facts.upheld_deferrals = vec![CommitDeferralFactWire {
        reason: "repair_handoff".into(),
        repo: Some("/repo".into()),
    }];
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Met);
    assert_eq!(out.deferral_count, 1);
    assert_eq!(out.summary, "commit expectation met: 1 upheld deferral");

    facts.markers = vec![commit("create_commit", "abc")];
    let out = project(&facts);
    assert_eq!((out.commit_count, out.deferral_count), (1, 1));
    assert_eq!(
        out.summary,
        "commit expectation met: 1 commit, 1 upheld deferral"
    );
}

#[test]
fn optional_mode_without_commit_is_quiet_optional_none() {
    let mut facts = facts(CommitExpectationModeWire::Optional);
    facts.no_commit_reason = Some("nonsense".into());
    facts.terminal = CommitExpectationTerminalWire::DeadChain;
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::OptionalNone);
    assert!(!out.loud);
    assert_eq!(out.cause, None);

    facts.markers = vec![commit("create_commit", "abc")];
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Met);
    assert_eq!(out.mode, CommitExpectationModeWire::Optional);
}

#[test]
fn dead_chain_without_commit_is_unexplained_with_its_cause() {
    let mut facts = required();
    facts.terminal = CommitExpectationTerminalWire::DeadChain;
    facts.terminal_cause = Some("--mon stopped".into());
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Unexplained);
    assert_eq!(out.cause_code, Some(UnexplainedCauseWire::DeadChain));
    assert_eq!(out.cause.as_deref(), Some("ended at --mon stopped"));
    assert_eq!(
        out.summary,
        "NO COMMIT (unexplained): ended at --mon stopped"
    );
    assert!(out.loud);

    facts.terminal_cause = None;
    let out = project(&facts);
    assert_eq!(
        out.cause.as_deref(),
        Some("ended at a chain with no successor")
    );
}

#[test]
fn dead_chain_keeps_a_valid_reason_for_display() {
    let mut facts = required();
    facts.terminal = CommitExpectationTerminalWire::DeadChain;
    facts.terminal_cause = Some("a rejected gate".into());
    facts.no_commit_reason = Some(format!("blocked: {GOOD_DETAIL}"));
    let out = project(&facts);
    assert_eq!(out.cause_code, Some(UnexplainedCauseWire::DeadChain));
    assert_eq!(out.reason_kind, Some(NoCommitReasonKindWire::Blocked));
    assert_eq!(out.detail.as_deref(), Some(GOOD_DETAIL));
}

#[test]
fn dead_chain_after_a_commit_is_met() {
    let mut facts = required();
    facts.terminal = CommitExpectationTerminalWire::DeadChain;
    facts.terminal_cause = Some("--mon stopped".into());
    facts.markers = vec![commit("create_commit", "abc")];
    assert_eq!(project(&facts).status, CommitExpectationStatusKindWire::Met);
}

#[test]
fn missing_reason_is_unexplained() {
    let mut facts = required();
    facts.no_commit_reason = Some("   ".into());
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Unexplained);
    assert_eq!(out.cause_code, Some(UnexplainedCauseWire::MissingReason));
    assert_eq!(
        out.summary,
        "NO COMMIT (unexplained): no qualifying commit and no NO_COMMIT_REASON"
    );
}

#[test]
fn invalid_reason_is_unexplained_and_says_why() {
    let mut facts = required();
    facts.no_commit_reason = Some("already_done: n/a".into());
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Unexplained);
    assert_eq!(out.cause_code, Some(UnexplainedCauseWire::InvalidReason));
    let cause = out.cause.unwrap();
    assert!(cause.starts_with("invalid NO_COMMIT_REASON:"), "{cause}");
    assert!(cause.contains("placeholder"), "{cause}");
    assert!(out.loud);
}

#[test]
fn neutral_reasons_explain_quietly() {
    for kind in [
        NoCommitReasonKindWire::AlreadyDone,
        NoCommitReasonKindWire::NoChangeNeeded,
        NoCommitReasonKindWire::NonRepositoryWork,
        NoCommitReasonKindWire::Delegated,
    ] {
        let mut facts = required();
        facts.no_commit_reason =
            Some(format!("{}: {GOOD_DETAIL}", kind.as_str()));
        let out = project(&facts);
        assert_eq!(out.status, CommitExpectationStatusKindWire::Explained);
        assert_eq!(out.reason_kind, Some(kind));
        assert_eq!(out.detail.as_deref(), Some(GOOD_DETAIL));
        assert!(!out.loud, "{kind:?}");
        assert!(out.warnings.is_empty());
        assert_eq!(
            out.summary,
            format!("NO COMMIT ({}): {GOOD_DETAIL}", kind.as_str())
        );
    }
}

#[test]
fn blocked_and_incomplete_reasons_explain_loudly() {
    for kind in [
        NoCommitReasonKindWire::Blocked,
        NoCommitReasonKindWire::Incomplete,
    ] {
        let mut facts = required();
        facts.no_commit_reason =
            Some(format!("{}: {GOOD_DETAIL}", kind.as_str()));
        facts.assigned_bead = Some(bead(AssignedBeadStateWire::Open, false));
        let out = project(&facts);
        assert_eq!(out.status, CommitExpectationStatusKindWire::Explained);
        assert!(out.loud, "{kind:?}");
    }
}

#[test]
fn loud_reason_is_rejected_when_the_session_closed_its_bead() {
    let mut facts = required();
    facts.no_commit_reason = Some(format!("incomplete: {GOOD_DETAIL}"));
    facts.assigned_bead = Some(bead(AssignedBeadStateWire::Closed, true));
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Unexplained);
    assert_eq!(
        out.cause_code,
        Some(UnexplainedCauseWire::ContradictedReason)
    );
    let cause = out.cause.unwrap();
    assert!(cause.contains("incomplete"), "{cause}");
    assert!(cause.contains("sase-1.2"), "{cause}");
    assert_eq!(out.reason_kind, Some(NoCommitReasonKindWire::Incomplete));
    assert!(out.loud);

    // A bead closed by someone else does not contradict the reason.
    facts.assigned_bead = Some(bead(AssignedBeadStateWire::Closed, false));
    assert_eq!(
        project(&facts).status,
        CommitExpectationStatusKindWire::Explained
    );
}

#[test]
fn already_done_with_open_bead_is_explained_with_a_warning() {
    let mut facts = required();
    facts.no_commit_reason = Some(format!("already_done: {GOOD_DETAIL}"));
    facts.assigned_bead = Some(bead(AssignedBeadStateWire::Open, false));
    let out = project(&facts);
    assert_eq!(out.status, CommitExpectationStatusKindWire::Explained);
    assert!(!out.loud);
    assert_eq!(out.warnings.len(), 1);
    assert!(out.warnings[0].contains("sase-1.2"));

    facts.assigned_bead = Some(bead(AssignedBeadStateWire::Closed, true));
    assert!(project(&facts).warnings.is_empty());
}

#[test]
fn validation_rejects_bad_schema_oversized_lists_and_blank_bead_ids() {
    let mut facts = required();
    facts.schema_version = 99;
    assert!(project_session_commit_status(&facts)
        .unwrap_err()
        .to_string()
        .contains("schema_version"));

    let mut facts = required();
    facts.markers = vec![
        commit("create_commit", "abc");
        COMMIT_EXPECTATION_LIST_MAX_LEN + 1
    ];
    assert!(project_session_commit_status(&facts)
        .unwrap_err()
        .to_string()
        .contains("markers"));

    let mut facts = required();
    let mut blank = bead(AssignedBeadStateWire::Open, false);
    blank.id = " ".into();
    facts.assigned_bead = Some(blank);
    assert!(project_session_commit_status(&facts).is_err());
}

#[test]
fn minimal_facts_json_deserializes_with_defaults() {
    let facts: CommitExpectationFactsWire =
        serde_json::from_value(json!({"schema_version": 1})).unwrap();
    assert_eq!(facts.mode, CommitExpectationModeWire::Absent);
    assert_eq!(facts.terminal, CommitExpectationTerminalWire::Settled);

    let error = serde_json::from_value::<CommitExpectationFactsWire>(
        json!({"schema_version": 1, "surprise": true}),
    );
    assert!(error.is_err());
}

#[test]
fn status_record_wire_shape_is_stable() {
    let mut facts = required();
    facts.no_commit_reason = Some(format!("blocked: {GOOD_DETAIL}"));
    let value = serde_json::to_value(project(&facts)).unwrap();
    assert_eq!(
        value,
        json!({
            "schema_version": 1,
            "status": "explained",
            "mode": "required",
            "loud": true,
            "commit_count": 0,
            "deferral_count": 0,
            "reason_kind": "blocked",
            "detail": GOOD_DETAIL,
            "summary": format!("NO COMMIT (blocked): {GOOD_DETAIL}"),
        })
    );
    let round_trip: CommitExpectationStatusWire =
        serde_json::from_value(value).unwrap();
    assert_eq!(round_trip, project(&facts));
}
