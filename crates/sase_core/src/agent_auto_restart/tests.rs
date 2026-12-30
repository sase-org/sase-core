//! Golden tests for the auto-restart classifier, ledger, and episodes.

use super::classify::{
    classify_agent_failure, MODE_ASK, MODE_DECLINE, MODE_DEFER,
    MODE_NOTIFY_POST_PROVIDER, MODE_READOPT, MODE_RELAUNCH, PHASE_PLAN_HANDOFF,
    PHASE_POST_PROVIDER, PHASE_PRE_PROVIDER, PHASE_UNKNOWN,
};
use super::episode::derive_auto_restart_episode;
use super::ledger::{
    advance_auto_restart_ledger, auto_restart_lineage_root,
    auto_restart_recovery_is_in_flight, claim_auto_restart_ledger,
    LEDGER_CLAIMED, LEDGER_DECLINED, LEDGER_DEFERRED,
    LEDGER_EVENT_BEGIN_LAUNCH, LEDGER_EVENT_DECLINE, LEDGER_EVENT_DEFER,
    LEDGER_EVENT_LAUNCHED, LEDGER_EVENT_RECLAIM, LEDGER_EVENT_SETTLED_FAILED,
    LEDGER_EVENT_SETTLED_OK, LEDGER_LAUNCHED, LEDGER_LAUNCHING,
    LEDGER_SETTLED_FAILED, LEDGER_SETTLED_OK,
};
use super::wire::{
    AutoRestartContextWire, AutoRestartFileProofWire, AutoRestartProbeWire,
    AutoRestartRefreshLogLineWire, AutoRestartWitnessesWire,
};

const INCIDENT_ERROR: &str = "ImportError: cannot import name 'auto_launch_prefix' from 'sase.monitor.continuation_delivery'";

fn incident_traceback() -> String {
    format!(
        "Traceback (most recent call last):\n  File \"/opt/sase/src/sase/axe/run_agent_runner_refresh.py\", line 42, in refresh_runner_code_after_wait\n    cont_mod = importlib.import_module(mod)\n  File \"/opt/sase/src/sase/axe/run_agent_runner.py\", line 18, in run\n    refresh_runner_code_after_wait()\n{INCIDENT_ERROR}"
    )
}

fn managed_context() -> AutoRestartContextWire {
    AutoRestartContextWire {
        schema_version: 1,
        managed_roots: vec![super::wire::AutoRestartManagedRootWire {
            name: "sase".to_string(),
            root: "/opt/sase".to_string(),
        }],
        workspace_dir: Some("/home/user/work/project".to_string()),
        outcome: Some("failed".to_string()),
        kill_source: None,
        lifecycle_phase: Some("waiting".to_string()),
        has_pending_question: false,
        has_pending_handoff: false,
        has_readoptable_handoff: false,
        is_remote: false,
        has_hijack_intent: false,
        error_text: INCIDENT_ERROR.to_string(),
        traceback_text: incident_traceback(),
        log_tail: "Refreshing sase runner code after dependency wait"
            .to_string(),
    }
}

#[test]
fn hijack_intent_and_outcome_exclude_auto_restart() {
    for (has_hijack_intent, outcome) in
        [(true, Some("failed")), (false, Some("hijacked"))]
    {
        let mut context = managed_context();
        context.has_hijack_intent = has_hijack_intent;
        context.outcome = outcome.map(str::to_string);
        let verdict =
            classify_agent_failure(None, &context, &strong_witnesses());
        assert_eq!(verdict.mode, MODE_DECLINE);
        assert_eq!(verdict.reason, "agent_hijacked");
    }
}

fn strong_witnesses() -> AutoRestartWitnessesWire {
    AutoRestartWitnessesWire {
        schema_version: 1,
        boot_identity: Some("sase@9c5000f".to_string()),
        current_identity: Some("sase@9fd8a08".to_string()),
        journal_updates: vec!["9fd8a08".to_string()],
        file_proof: Some(AutoRestartFileProofWire {
            symbol: Some("auto_launch_prefix".to_string()),
            module: Some("sase.monitor.continuation_delivery".to_string()),
            boot_has: Some(true),
            head_has: Some(false),
            culprit_commit: Some("9fd8a081f4".to_string()),
            culprit_subject: Some(
                "feat(autonomy): structural inheritance".to_string(),
            ),
        }),
        probe: Some(AutoRestartProbeWire {
            ok: true,
            failures: Vec::new(),
        }),
        refresh_log_line: Some(AutoRestartRefreshLogLineWire {
            from: "9c5000f".to_string(),
            to: "9fd8a08".to_string(),
        }),
    }
}

#[test]
fn incident_relaunch_when_w1_and_w4_hold() {
    let verdict =
        classify_agent_failure(None, &managed_context(), &strong_witnesses());
    assert_eq!(verdict.mode, MODE_RELAUNCH);
    assert_eq!(verdict.phase_class, PHASE_PRE_PROVIDER);
    assert_eq!(verdict.tier, "tier1_torn_python");
    assert_eq!(
        verdict.missing_symbol.as_deref(),
        Some("auto_launch_prefix")
    );
    assert!(verdict.witnesses_fired.contains(&"W1".to_string()));
    assert!(verdict.witnesses_fired.contains(&"W4".to_string()));
    assert_eq!(verdict.episode_id.as_deref(), Some("sase@9fd8a08"));
}

#[test]
fn incident_defers_without_w4() {
    let mut witnesses = strong_witnesses();
    witnesses.probe = None;
    let verdict = classify_agent_failure(None, &managed_context(), &witnesses);
    assert_eq!(verdict.mode, MODE_DEFER);
    assert_eq!(verdict.reason, "probe_pending");
}

#[test]
fn same_import_error_with_no_witness_declines() {
    let witnesses = AutoRestartWitnessesWire {
        schema_version: 1,
        ..Default::default()
    };
    let verdict = classify_agent_failure(None, &managed_context(), &witnesses);
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "no_update_witness");
}

#[test]
fn workspace_origin_import_error_never_matches() {
    // Genuine workspace origin: the frame sits under the workspace
    // directory under no managed root.
    let mut context = managed_context();
    context.error_text =
        "ImportError: cannot import name 'helper' from 'sase.monitor.continuation_delivery'"
            .to_string();
    context.traceback_text = format!(
        "Traceback (most recent call last):\n  File \"/home/user/work/project/src/sase/monitor/continuation_delivery.py\", line 3, in <module>\n{}",
        context.error_text
    );
    let witnesses = AutoRestartWitnessesWire {
        schema_version: 1,
        ..Default::default()
    };
    let verdict = classify_agent_failure(None, &context, &witnesses);
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "workspace_origin");
}

#[test]
fn traceback_quoted_in_agent_output_does_not_match() {
    let mut context = managed_context();
    // The signature lives only in the log tail (quoted output), not in
    // the failure's own error/traceback text.
    context.error_text = "agent reported an unexpected result".to_string();
    context.traceback_text = String::new();
    context.log_tail = format!("agent said: {INCIDENT_ERROR}");
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
}

#[test]
fn provider_429_and_usage_limit_never_restart() {
    for error in [
        "ProviderError: 429 rate limit exceeded",
        "UsageLimit: monthly usage limit reached",
        "Authentication failed: invalid api key",
        "context length exceeded max_tokens",
    ] {
        let mut context = managed_context();
        context.error_text = error.to_string();
        context.traceback_text = error.to_string();
        context.log_tail = String::new();
        let verdict =
            classify_agent_failure(None, &context, &strong_witnesses());
        assert_eq!(verdict.mode, MODE_DECLINE, "for {error}");
        assert_eq!(verdict.reason, "provider_error", "for {error}");
    }
}

#[test]
fn killed_rows_never_restart() {
    let mut context = managed_context();
    context.outcome = Some("killed".to_string());
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "killed_or_stopped");
}

#[test]
fn directive_errors_never_restart() {
    let mut context = managed_context();
    context.error_text = "unknown directive %frobnicate".to_string();
    context.traceback_text = context.error_text.clone();
    context.log_tail = String::new();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "directive_or_macro_error");
}

#[test]
fn finalizer_failures_never_restart() {
    let mut context = managed_context();
    context.error_text = "commit-finalizer failed to land".to_string();
    context.traceback_text = context.error_text.clone();
    context.log_tail = String::new();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "finalizer_or_publish_failure");
}

#[test]
fn tier4_type_error_is_annotate_only() {
    let mut context = managed_context();
    context.error_text =
        "TypeError: run() got an unexpected signature mismatch in sase.agent.scope"
            .to_string();
    context.traceback_text = context.error_text.clone();
    context.log_tail = String::new();
    // Structured facts path: a TypeError chain link with "signature".
    let facts = super::wire::AgentFailureFactsWire {
        schema_version: 1,
        lifecycle_phase: Some("waiting".to_string()),
        exception_chain: vec![super::wire::AgentFailureChainLinkWire {
            r#type: "TypeError".to_string(),
            qualname: "TypeError".to_string(),
            module: "builtins".to_string(),
            message: context.error_text.clone(),
        }],
        ..Default::default()
    };
    let verdict =
        classify_agent_failure(Some(&facts), &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "tier4_real_bug");
}

#[test]
fn post_provider_import_error_notifies() {
    let mut context = managed_context();
    context.lifecycle_phase = Some("provider_done".to_string());
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_NOTIFY_POST_PROVIDER);
    assert_eq!(verdict.phase_class, PHASE_POST_PROVIDER);
}

#[test]
fn plan_handoff_import_error_asks() {
    let mut context = managed_context();
    context.has_pending_question = true;
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_ASK);
    assert_eq!(verdict.phase_class, PHASE_PLAN_HANDOFF);
}

#[test]
fn legacy_provider_frames_mean_post_provider() {
    let mut context = managed_context();
    context.lifecycle_phase = None;
    context.log_tail = "run_execution_loop started\nprovider start".to_string();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.phase_class, PHASE_POST_PROVIDER);
    assert_eq!(verdict.mode, MODE_NOTIFY_POST_PROVIDER);
}

#[test]
fn every_ledger_transition_legal_and_illegal() {
    let record = claim_auto_restart_ledger("k", "root", None);
    assert_eq!(record.state, LEDGER_CLAIMED);

    let deferred =
        advance_auto_restart_ledger(&record, LEDGER_EVENT_DEFER, None).unwrap();
    assert_eq!(deferred.state, LEDGER_DEFERRED);
    assert_eq!(deferred.deferrals, 1);

    let reclaimed =
        advance_auto_restart_ledger(&deferred, LEDGER_EVENT_RECLAIM, None)
            .unwrap();
    assert_eq!(reclaimed.state, LEDGER_CLAIMED);

    let launching = advance_auto_restart_ledger(
        &reclaimed,
        LEDGER_EVENT_BEGIN_LAUNCH,
        None,
    )
    .unwrap();
    assert_eq!(launching.state, LEDGER_LAUNCHING);

    let launched =
        advance_auto_restart_ledger(&launching, LEDGER_EVENT_LAUNCHED, None)
            .unwrap();
    assert_eq!(launched.state, LEDGER_LAUNCHED);

    let settled =
        advance_auto_restart_ledger(&launched, LEDGER_EVENT_SETTLED_OK, None)
            .unwrap();
    assert_eq!(settled.state, LEDGER_SETTLED_OK);

    // Illegal: claimed cannot settle, launched cannot reclaim, settled
    // is terminal, unknown events fail.
    assert!(advance_auto_restart_ledger(
        &record,
        LEDGER_EVENT_SETTLED_OK,
        None
    )
    .is_err());
    assert!(
        advance_auto_restart_ledger(&launched, LEDGER_EVENT_RECLAIM, None)
            .is_err()
    );
    assert!(
        advance_auto_restart_ledger(&settled, LEDGER_EVENT_DECLINE, None)
            .is_err()
    );
    assert!(advance_auto_restart_ledger(&record, "bogus", None).is_err());

    // launching → settled_failed and launched → settled_failed.
    let failed = advance_auto_restart_ledger(
        &launching,
        LEDGER_EVENT_SETTLED_FAILED,
        None,
    )
    .unwrap();
    assert_eq!(failed.state, LEDGER_SETTLED_FAILED);
    assert!(
        advance_auto_restart_ledger(
            &launched,
            LEDGER_EVENT_SETTLED_FAILED,
            None
        )
        .unwrap()
        .state
            == LEDGER_SETTLED_FAILED
    );

    // deferred → declined.
    assert_eq!(
        advance_auto_restart_ledger(&deferred, LEDGER_EVENT_DECLINE, None)
            .unwrap()
            .state,
        LEDGER_DECLINED
    );

    // claimed → declined is a legal transition.
    assert_eq!(
        advance_auto_restart_ledger(&record, LEDGER_EVENT_DECLINE, None)
            .unwrap()
            .state,
        LEDGER_DECLINED
    );
}

#[test]
fn lineage_root_prefers_auto_restart_then_chain_then_row() {
    assert_eq!(
        auto_restart_lineage_root(Some("lineage"), Some("chain"), "row"),
        "lineage"
    );
    assert_eq!(
        auto_restart_lineage_root(None, Some("chain"), "row"),
        "chain"
    );
    assert_eq!(auto_restart_lineage_root(None, None, "row"), "row");
}

#[test]
fn episode_uses_culprit_commit_then_range() {
    let episode = derive_auto_restart_episode(&strong_witnesses());
    assert_eq!(episode.id, "sase@9fd8a08");
    assert_eq!(episode.slug, "sase-9fd8a08");
    assert_eq!(episode.from_rev.as_deref(), Some("9c5000f"));
    assert_eq!(episode.to_rev.as_deref(), Some("9fd8a08"));

    let mut witnesses = strong_witnesses();
    witnesses.file_proof = None;
    let episode = derive_auto_restart_episode(&witnesses);
    assert_eq!(episode.id, "sase@9c5000f-9fd8a08");
}

#[test]
fn in_flight_states_map_to_restarting() {
    assert!(auto_restart_recovery_is_in_flight(Some("pending")));
    assert!(auto_restart_recovery_is_in_flight(Some("deferred")));
    assert!(auto_restart_recovery_is_in_flight(Some("launching")));
    assert!(!auto_restart_recovery_is_in_flight(Some("declined")));
    assert!(!auto_restart_recovery_is_in_flight(Some("launched")));
    assert!(!auto_restart_recovery_is_in_flight(None));
}

fn waiter_traceback() -> String {
    format!(
        "Traceback (most recent call last):\n  File \"/opt/sase/src/sase/axe/run_agent_wait.py\", line 88, in wait_for_dependencies\n    refresh_runner_code_after_wait()\n  File \"/opt/sase/src/sase/axe/run_agent_runner_refresh.py\", line 42, in refresh_runner_code_after_wait\n    cont_mod = importlib.import_module(mod)\n  File \"/opt/sase/src/sase/monitor/continuation_delivery.py\", line 1, in <module>\n{INCIDENT_ERROR}"
    )
}

#[test]
fn waiter_incident_relaunch_extracts_missing_symbol_from_error_line() {
    let mut context = managed_context();
    context.traceback_text = waiter_traceback();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_RELAUNCH);
    assert_eq!(verdict.phase_class, PHASE_PRE_PROVIDER);
    assert_eq!(
        verdict.missing_symbol.as_deref(),
        Some("auto_launch_prefix")
    );
    assert_eq!(
        verdict.origin_module.as_deref(),
        Some("sase.monitor.continuation_delivery")
    );
}

#[test]
fn workspace_origin_with_trailing_slash_declines_even_with_witnesses() {
    // Genuine workspace origin with a trailing-slash workspace dir.
    let mut context = managed_context();
    context.workspace_dir = Some("/home/user/work/project/".to_string());
    context.error_text =
        "ImportError: cannot import name 'helper' from 'sase.monitor.continuation_delivery'"
            .to_string();
    context.traceback_text = format!(
        "Traceback (most recent call last):\n  File \"/home/user/work/project/src/sase/monitor/continuation_delivery.py\", line 3, in <module>\n{}",
        context.error_text
    );
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "workspace_origin");
}

#[test]
fn workspace_origin_without_trailing_slash_declines() {
    // Genuine workspace origin without a trailing-slash workspace dir.
    let mut context = managed_context();
    context.workspace_dir = Some("/home/user/work/project".to_string());
    context.error_text =
        "ImportError: cannot import name 'helper' from 'sase.monitor.continuation_delivery'"
            .to_string();
    context.traceback_text = format!(
        "Traceback (most recent call last):\n  File \"/home/user/work/project/src/sase/monitor/continuation_delivery.py\", line 3, in <module>\n{}",
        context.error_text
    );
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "workspace_origin");
}

#[test]
fn third_party_import_error_does_not_match_from_log_tail_sase_logger() {
    let mut context = managed_context();
    context.error_text =
        "ModuleNotFoundError: No module named 'requests'".to_string();
    context.traceback_text = context.error_text.clone();
    context.log_tail = "2026-10-09 12:04:00 [sase.axe] INFO refresh complete\n2026-10-09 12:04:01 [sase.monitor.continuation_delivery] ERROR boom".to_string();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "no_update_signature");
}

#[test]
fn unknown_phase_asks_and_never_relaunches() {
    let mut context = managed_context();
    context.lifecycle_phase = None;
    context.log_tail = String::new();
    context.traceback_text = format!(
        "Traceback (most recent call last):\n  File \"/opt/sase/src/sase/foo.py\", line 1, in helper\n{INCIDENT_ERROR}"
    );
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.phase_class, PHASE_UNKNOWN);
    assert_eq!(verdict.mode, MODE_ASK);
    assert_eq!(verdict.reason, "phase_unknown");
    assert!(verdict.reason_text.contains("couldn't tell"));
}

#[test]
fn tier1_failed_probe_without_update_witness_declines() {
    let witnesses = AutoRestartWitnessesWire {
        schema_version: 1,
        probe: Some(AutoRestartProbeWire {
            ok: false,
            failures: vec!["sase.monitor.continuation_delivery".to_string()],
        }),
        ..Default::default()
    };
    let verdict = classify_agent_failure(None, &managed_context(), &witnesses);
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "no_update_witness");
}

#[test]
fn missing_symbol_comes_from_the_matched_error_line_not_first_quote() {
    let mut context = managed_context();
    context.error_text = INCIDENT_ERROR.to_string();
    context.traceback_text = format!(
        "Traceback (most recent call last):\n  File \"/opt/sase/src/sase/axe/run_agent_runner.py\", line 18, in main\n    run()\n{INCIDENT_ERROR}"
    );
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(
        verdict.missing_symbol.as_deref(),
        Some("auto_launch_prefix")
    );
}

#[test]
fn ledger_stamps_claimed_at_and_history_at() {
    const STAMP: &str = "2026-10-09T12:04:00+00:00";
    const LATER: &str = "2026-10-09T12:05:00+00:00";
    let record = claim_auto_restart_ledger("k", "root", Some(STAMP));
    assert_eq!(record.claimed_at.as_deref(), Some(STAMP));
    assert_eq!(record.history[0].at.as_deref(), Some(STAMP));

    let declined =
        advance_auto_restart_ledger(&record, LEDGER_EVENT_DECLINE, Some(LATER))
            .unwrap();
    assert_eq!(declined.state, LEDGER_DECLINED);
    assert_eq!(declined.claimed_at.as_deref(), Some(STAMP));
    assert_eq!(declined.history.last().unwrap().at.as_deref(), Some(LATER));

    let deferred =
        advance_auto_restart_ledger(&record, LEDGER_EVENT_DEFER, Some(LATER))
            .unwrap();
    let reclaimed = advance_auto_restart_ledger(
        &deferred,
        LEDGER_EVENT_RECLAIM,
        Some(LATER),
    )
    .unwrap();
    assert_eq!(reclaimed.state, LEDGER_CLAIMED);
    assert_eq!(reclaimed.claimed_at.as_deref(), Some(LATER));
}

#[test]
fn episode_falls_back_to_identity_revisions_before_refresh_log() {
    let mut witnesses = strong_witnesses();
    witnesses.file_proof = None;
    witnesses.refresh_log_line = None;
    let episode = derive_auto_restart_episode(&witnesses);
    assert_eq!(episode.id, "sase@9c5000f-9fd8a08");
    assert_eq!(episode.from_rev.as_deref(), Some("9c5000f"));
    assert_eq!(episode.to_rev.as_deref(), Some("9fd8a08"));
}

const SELF_HOSTED_ROOT: &str = "/home/bryan/projects/github/sase-org/sase";

fn self_hosted_context(workspace: &str) -> AutoRestartContextWire {
    let mut context = managed_context();
    context.managed_roots = vec![super::wire::AutoRestartManagedRootWire {
        name: "sase".to_string(),
        root: SELF_HOSTED_ROOT.to_string(),
    }];
    context.workspace_dir = Some(workspace.to_string());
    context.lifecycle_phase = Some("booting".to_string());
    context.error_text = "ImportError: cannot import name 'is_valid_git_revision_name' from 'sase.vcs_provider.plugins._git_revision_ops'".to_string();
    context.traceback_text = format!(
        "Traceback (most recent call last):\n  File \"{SELF_HOSTED_ROOT}/src/sase/vcs_provider/plugins/_git_revision_ops.py\", line 3, in <module>\n{}",
        context.error_text
    );
    context.log_tail =
        "Refreshing sase runner code after dependency wait".to_string();
    context
}

fn self_hosted_facts() -> super::wire::AgentFailureFactsWire {
    super::wire::AgentFailureFactsWire {
        schema_version: 1,
        lifecycle_phase: Some("booting".to_string()),
        import_error: Some(super::wire::AgentFailureImportErrorWire {
            name: Some(
                "sase.vcs_provider.plugins._git_revision_ops".to_string(),
            ),
            path: Some(format!(
                "{SELF_HOSTED_ROOT}/src/sase/vcs_provider/plugins/_git_revision_ops.py"
            )),
            missing_symbol: Some("is_valid_git_revision_name".to_string()),
        }),
        frames: vec![super::wire::AgentFailureFrameWire {
            file: format!(
                "{SELF_HOSTED_ROOT}/src/sase/vcs_provider/plugins/_git_revision_ops.py"
            ),
            function: "extract_directives_and_write_meta".to_string(),
            line: Some(42),
        }],
        ..Default::default()
    }
}

fn journal_only_witnesses() -> AutoRestartWitnessesWire {
    AutoRestartWitnessesWire {
        schema_version: 1,
        journal_updates: vec!["ea4121387f".to_string()],
        probe: Some(AutoRestartProbeWire {
            ok: true,
            failures: Vec::new(),
        }),
        ..Default::default()
    }
}

#[test]
fn self_hosted_overlap_relaunches_with_structured_facts() {
    // Editable install nested inside the agent workspace: the managed
    // root and the workspace overlap (equal, or workspace a parent of
    // the root), and managed roots take precedence.
    for workspace in [SELF_HOSTED_ROOT, "/home/bryan/projects/github/sase-org"]
    {
        let context = self_hosted_context(workspace);
        let facts = self_hosted_facts();
        let verdict = classify_agent_failure(
            Some(&facts),
            &context,
            &journal_only_witnesses(),
        );
        assert_eq!(verdict.mode, MODE_RELAUNCH, "for {workspace}");
        assert_eq!(verdict.tier, "tier1_torn_python", "for {workspace}");
        assert_eq!(verdict.family, "cannot_import_name", "for {workspace}");
        assert_eq!(
            verdict.missing_symbol.as_deref(),
            Some("is_valid_git_revision_name"),
            "for {workspace}"
        );
        assert_eq!(verdict.phase_class, PHASE_PRE_PROVIDER, "for {workspace}");
    }
}

#[test]
fn mixed_managed_and_workspace_only_frames_still_block() {
    // One workspace-only frame vetoes managed origin even when the
    // other frames sit under a managed root.
    let mut context = managed_context();
    context.error_text =
        "ImportError: cannot import name 'helper' from 'sase.monitor.continuation_delivery'"
            .to_string();
    context.traceback_text = format!(
        "Traceback (most recent call last):\n  File \"/opt/sase/src/sase/monitor/continuation_delivery.py\", line 3, in <module>\n  File \"/home/user/work/project/agent_code.py\", line 9, in <module>\n{}",
        context.error_text
    );
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "workspace_origin");
}

#[test]
fn incident_log_tail_permission_denied_does_not_veto_exception() {
    // 2026-11-12 row 20261112052959: the torn import is exception
    // evidence, so the unrelated procfs "Permission denied" JSON line in
    // the log tail must not veto recovery.
    let mut context = managed_context();
    context.error_text = "ImportError: cannot import name 'is_valid_git_revision_name' from 'sase.vcs_provider.plugins._git_revision_ops'".to_string();
    context.traceback_text = format!(
        "Traceback (most recent call last):\n  File \"/opt/sase/src/sase/vcs_provider/plugins/_git_revision_ops.py\", line 3, in <module>\n{}",
        context.error_text
    );
    context.log_tail = r#"{"ts":"2026-11-12T05:29:59","event":"launch_scratch_cleanup","detail":"environ unreadable: Permission denied (os error 13)"}"#
        .to_string();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_RELAUNCH);
    assert_eq!(verdict.tier, "tier1_torn_python");
    assert_eq!(verdict.family, "cannot_import_name");
}

#[test]
fn log_only_row_keeps_full_tail_marker_scan() {
    // No exception evidence: markers still scan the log tail.
    let mut context = managed_context();
    context.error_text = String::new();
    context.traceback_text = String::new();
    context.log_tail =
        "worker ran out of memory during dependency wait".to_string();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "resource_exhausted");
}

#[test]
fn error_text_429_still_provider_error() {
    // Exception evidence scopes the scan to the exception text, which
    // still carries the 429 marker here.
    let mut context = managed_context();
    context.error_text = "ProviderError: 429 rate limit exceeded".to_string();
    context.traceback_text = context.error_text.clone();
    context.log_tail = String::new();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "provider_error");
}

/// Traceback of `bob-cli-181--code` on 2026-12-27. The checkout moved under
/// the runner, so its frames quote unrelated lines, one of them
/// `if not was_killed():`, and one of them blank.
const HANDOFF_ERROR: &str = "ImportError: cannot import name 'cut_off_age_seconds' from 'sase.procs.runtime' (/opt/sase/src/sase/procs/runtime.py)";

fn handoff_traceback() -> String {
    [
        "Traceback (most recent call last):",
        "  File \"/opt/sase/src/sase/axe/run_agent_exec.py\", line 467, in _run_execution_loop_bound",
        "            raise",
        "",
        "    ...<2 lines>...",
        "    if not was_killed():",
        "    ^^^^^^^^^",
        "  File \"/opt/sase/src/sase/axe/run_agent_exec_staged_adopters.py\", line 558, in _adopt_monitor",
        "    from sase.monitor.start_stage import launch_from_persisted_payload",
        "  File \"/opt/sase/src/sase/procs/submission.py\", line 44, in <module>",
        "    from .runtime import (",
        HANDOFF_ERROR,
    ]
    .join("\n")
}

fn handoff_context() -> AutoRestartContextWire {
    let mut context = managed_context();
    context.lifecycle_phase = Some("finalizing".to_string());
    context.has_pending_handoff = true;
    context.has_readoptable_handoff = true;
    context.error_text = HANDOFF_ERROR.to_string();
    context.traceback_text = handoff_traceback();
    context.log_tail = String::new();
    context
}

#[test]
fn held_handoff_incident_is_readopted_not_relaunched() {
    let verdict =
        classify_agent_failure(None, &handoff_context(), &strong_witnesses());
    assert_eq!(verdict.mode, MODE_READOPT);
    assert_eq!(verdict.reason, "update_skew_handoff");
    assert_eq!(verdict.phase_class, PHASE_PLAN_HANDOFF);
    assert_eq!(verdict.tier, "tier1_torn_python");
    assert_eq!(
        verdict.missing_symbol.as_deref(),
        Some("cut_off_age_seconds")
    );
}

#[test]
fn readopt_needs_a_readoptable_pending_handoff_and_no_question() {
    for (pending, readoptable, question, expected) in [
        (true, true, false, MODE_READOPT),
        (true, true, true, MODE_ASK),
        (false, true, true, MODE_ASK),
    ] {
        let mut context = handoff_context();
        context.has_pending_handoff = pending;
        context.has_readoptable_handoff = readoptable;
        context.has_pending_question = question;
        let verdict =
            classify_agent_failure(None, &context, &strong_witnesses());
        assert_eq!(
            verdict.mode, expected,
            "pending={pending} readoptable={readoptable} question={question}"
        );
    }
    // The flag alone cannot authorize a row that holds no handoff.
    let mut context = handoff_context();
    context.has_pending_handoff = false;
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_NOTIFY_POST_PROVIDER);
    // A held handoff without proof that it can be adopted still asks.
    let mut context = handoff_context();
    context.has_readoptable_handoff = false;
    context.traceback_text = HANDOFF_ERROR.to_string();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_ASK);
}

#[test]
fn readopt_witness_rule_is_the_same_for_every_tier() {
    let errors = [
        ("tier1_torn_python", HANDOFF_ERROR),
        (
            "tier4_real_bug",
            "f() got an unexpected keyword argument 'allow_core'",
        ),
        (
            "tier2_rust_binding",
            "RuntimeError: sase_core_rs does not expose binding 'x'",
        ),
        (
            "tier3_data_format",
            "ValueError: record was written by a newer sase",
        ),
    ];
    let probe = |ok: bool| {
        Some(AutoRestartProbeWire {
            ok,
            failures: Vec::new(),
        })
    };
    for (tier, error) in errors {
        let mut context = handoff_context();
        context.error_text = error.to_string();
        context.traceback_text = error.to_string();
        for (w1, w2) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            for (probe, name) in [
                (None, "missing"),
                (probe(false), "failed"),
                (probe(true), "passed"),
            ] {
                let witnesses = AutoRestartWitnessesWire {
                    schema_version: 1,
                    boot_identity: w1.then(|| "sase@9c5000f".to_string()),
                    current_identity: w1.then(|| "sase@9fd8a08".to_string()),
                    journal_updates: if w2 {
                        vec!["9fd8a08".to_string()]
                    } else {
                        Vec::new()
                    },
                    probe,
                    ..Default::default()
                };
                let verdict = classify_agent_failure(
                    (tier == "tier4_real_bug")
                        .then(|| argument_failure(error))
                        .as_ref(),
                    &context,
                    &witnesses,
                );
                let expected = match (w1 || w2, name) {
                    (false, _) => (MODE_DECLINE, "no_update_witness"),
                    (true, "missing") => (MODE_DEFER, "probe_pending"),
                    (true, "failed") => (MODE_DEFER, "probe_failed"),
                    (true, _) => (MODE_READOPT, "update_skew_handoff"),
                };
                assert_eq!(verdict.tier, tier);
                assert_eq!(
                    (verdict.mode.as_str(), verdict.reason.as_str()),
                    expected,
                    "{tier} w1={w1} w2={w2} probe={name}"
                );
            }
        }
    }
}

#[test]
fn readopt_keeps_every_veto_and_the_annotate_only_verdict() {
    for (error, reason) in [
        ("RuntimeError: process was killed", "killed_or_stopped"),
        ("ProviderError: 429 rate limit", "provider_error"),
        ("OSError: no space left on device", "resource_exhausted"),
        (
            "ValueError: unknown directive %x",
            "directive_or_macro_error",
        ),
        (
            "RuntimeError: publish failed",
            "finalizer_or_publish_failure",
        ),
        ("ValueError: no idea what happened", "no_update_signature"),
    ] {
        let mut context = handoff_context();
        context.error_text = error.to_string();
        context.traceback_text =
            handoff_traceback().replace(HANDOFF_ERROR, error);
        let verdict =
            classify_agent_failure(None, &context, &strong_witnesses());
        assert_eq!(verdict.mode, MODE_DECLINE, "{error}");
        assert_eq!(verdict.reason, reason, "{error}");
    }

    let mut hijacked = handoff_context();
    hijacked.has_hijack_intent = true;
    let mut remote = handoff_context();
    remote.is_remote = true;
    let mut killed = handoff_context();
    killed.kill_source = Some("user".to_string());
    for (context, reason) in [
        (hijacked, "agent_hijacked"),
        (remote, "remote_row"),
        (killed, "killed_or_stopped"),
    ] {
        let verdict =
            classify_agent_failure(None, &context, &strong_witnesses());
        assert_eq!(verdict.mode, MODE_DECLINE);
        assert_eq!(verdict.reason, reason);
    }

    let facts = super::wire::AgentFailureFactsWire {
        schema_version: 1,
        exception_chain: vec![super::wire::AgentFailureChainLinkWire {
            r#type: "TypeError".to_string(),
            message: "signature mismatch".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let verdict = classify_agent_failure(
        Some(&facts),
        &handoff_context(),
        &strong_witnesses(),
    );
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "tier4_real_bug");
}

#[test]
fn quoted_source_lines_still_veto_an_ordinary_restart() {
    // Only a readoptable handoff narrows the marker scan.
    let mut context = managed_context();
    context.traceback_text = handoff_traceback();
    let verdict = classify_agent_failure(None, &context, &strong_witnesses());
    assert_eq!(verdict.mode, MODE_DECLINE);
    assert_eq!(verdict.reason, "killed_or_stopped");
}

fn argument_failure(message: &str) -> super::AgentFailureFactsWire {
    super::AgentFailureFactsWire {
        schema_version: 1,
        exception_chain: vec![super::AgentFailureChainLinkWire {
            r#type: "TypeError".to_string(),
            module: "builtins".to_string(),
            message: message.to_string(),
            ..Default::default()
        }],
        last_frame_file: Some(
            "/opt/sase/src/sase/memory/selector_notes.py".to_string(),
        ),
        ..Default::default()
    }
}

#[test]
fn argument_errors_can_only_readopt() {
    for message in [
        "validate_memory_read_path() got an unexpected keyword argument 'allow_core'",
        "f() missing 1 required keyword-only argument: 'key'",
        "Cls.f() missing 3 required positional arguments: 'x', 'y', and 'z'",
        "f() takes 1 positional argument but 2 were given",
        "f() takes from 2 to 3 positional arguments but 1 was given",
    ] {
        let mut context = handoff_context();
        context.error_text = format!("GateError: plan decisions failed to resolve: {message}");
        context.traceback_text = format!("TypeError: {message}");
        let facts = argument_failure(message);
        let classify = |ctx: &AutoRestartContextWire| classify_agent_failure(Some(&facts), ctx, &strong_witnesses());
        assert_eq!(classify(&context).mode, MODE_READOPT, "{message}");
        context.has_pending_question = true;
        assert_eq!(classify(&context).reason, "tier4_real_bug");
        context.has_pending_question = false;
        context.has_readoptable_handoff = false;
        assert_eq!(classify(&context).reason, "tier4_real_bug");
        context.has_pending_handoff = false;
        for phase in ["preparing", "provider_done"] {
            context.lifecycle_phase = Some(phase.to_string());
            assert_eq!(classify(&context).reason, "tier4_real_bug");
        }
    }
}

#[test]
fn argument_origin_and_provider_veto() {
    let message = "f() got an unexpected keyword argument 'provider_response'";
    let mut context = handoff_context();
    context.error_text = format!("GateError: {message}");
    context.traceback_text = format!("TypeError: {message}");
    let mut facts = argument_failure(message);
    let classify = |facts: &super::AgentFailureFactsWire,
                    ctx: &AutoRestartContextWire| {
        classify_agent_failure(Some(facts), ctx, &strong_witnesses())
    };
    assert_eq!(classify(&facts, &context).mode, MODE_READOPT);
    for veto in [
        "provider failure",
        "429",
        "timeout",
        "killed",
        "unknown directive",
        "publish failed",
    ] {
        context.error_text = format!("{veto}: {message}");
        assert_eq!(classify(&facts, &context).mode, MODE_DECLINE);
    }
    context.error_text = format!("TypeError: {message}");
    facts.frames.push(super::AgentFailureFrameWire {
        file: "/opt/sase/outer.py".into(),
        ..Default::default()
    });
    for file in [
        None,
        Some("/opt/sase-other/f.py"),
        Some("/opt/sase/../other.py"),
    ] {
        facts.last_frame_file = file.map(str::to_string);
        assert_eq!(classify(&facts, &context).reason, "provider_error");
    }
    facts = argument_failure(message);
    facts
        .exception_chain
        .push(super::AgentFailureChainLinkWire::default());
    assert_eq!(classify(&facts, &context).mode, MODE_DECLINE);
    facts = argument_failure(message);
    facts.exception_chain[0].module = "other".into();
    assert_eq!(classify(&facts, &context).mode, MODE_DECLINE);
    let facts = argument_failure(&format!("quoted: {message}"));
    assert_eq!(classify(&facts, &context).mode, MODE_DECLINE);
    assert_eq!(
        classify_agent_failure(None, &context, &strong_witnesses()).mode,
        MODE_DECLINE
    );
}
