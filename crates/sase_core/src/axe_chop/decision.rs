use crate::agent_runtime::parse_runtime_timestamp;

use super::config::parse_chop_duration;
use super::wire::{
    ChopCheckpointPolicyWire, ChopDecisionRequestWire, ChopDecisionWire,
    ChopEngineError, ChopFsWatchSpecWire, ChopGuardConfigWire,
    ChopTriggerConfigWire, CHOP_ENGINE_SCHEMA_VERSION,
    CHOP_STATE_SCHEMA_VERSION,
};

/// Evaluate all inhibit guards followed by the configured trigger.
pub fn evaluate_chop_decision(
    request: &ChopDecisionRequestWire,
) -> Result<ChopDecisionWire, ChopEngineError> {
    validate_request(request)?;

    for guard in &request.inhibit_if {
        match guard {
            ChopGuardConfigWire::Patch {
                name_prefix,
                statuses,
            } => {
                if let Some(patch) = request.patches.iter().find(|row| {
                    row.name.starts_with(name_prefix)
                        && status_matches(&row.status, statuses)
                }) {
                    return Ok(decision(
                        "skip",
                        format!(
                            "inhibited by Patch `{}` in status `{}`",
                            patch.name, patch.status
                        ),
                        Some("patch"),
                    ));
                }
            }
            ChopGuardConfigWire::AgentHood { hood } => {
                if let Some(agent) = request.agents.iter().find(|row| {
                    row.active
                        && (row.hood.as_deref() == Some(hood.as_str())
                            || row.name == *hood
                            || row
                                .name
                                .strip_prefix(hood)
                                .is_some_and(|suffix| suffix.starts_with('.')))
                }) {
                    return Ok(decision(
                        "skip",
                        format!(
                            "inhibited by active agent `{}` in hood `{hood}`",
                            agent.name
                        ),
                        Some("agent_hood"),
                    ));
                }
            }
            ChopGuardConfigWire::AgentClan { name_prefix } => {
                if let Some((agent, clan)) =
                    request.agents.iter().find_map(|row| {
                        let clan = row.agent_clan.as_deref()?;
                        (row.active && clan.starts_with(name_prefix))
                            .then_some((row, clan))
                    })
                {
                    return Ok(decision(
                        "skip",
                        format!(
                            "inhibited by active agent clan `{clan}` member `{}`",
                            agent.name
                        ),
                        Some("agent_clan"),
                    ));
                }
            }
            ChopGuardConfigWire::AgentRunners { max } => {
                let holders: Vec<_> = request
                    .agents
                    .iter()
                    .filter(|row| row.active && row.holds_runner_slot)
                    .collect();
                if holders.len() as u64 > *max {
                    let noun = if holders.len() == 1 {
                        "agent"
                    } else {
                        "agents"
                    };
                    let example = holders
                        .first()
                        .map(|row| row.name.as_str())
                        .unwrap_or_default();
                    return Ok(decision(
                        "skip",
                        format!(
                            "inhibited by {} {noun} holding runner slots (e.g. `{example}`); max is {max}",
                            holders.len()
                        ),
                        Some("agent_runners"),
                    ));
                }
            }
        }
    }

    match &request.trigger {
        ChopTriggerConfigWire::Always => {
            Ok(decision("fire", "always trigger selected", Some("always")))
        }
        ChopTriggerConfigWire::GitCommitsSince {
            project,
            threshold,
            checkpoint_policy,
        } => evaluate_git_trigger(
            request,
            project,
            *threshold,
            *checkpoint_policy,
        ),
        ChopTriggerConfigWire::Fs { paths, max_quiet } => {
            evaluate_fs_trigger(request, paths, max_quiet)
        }
        ChopTriggerConfigWire::ProcessExit { max_quiet } => {
            evaluate_process_exit_trigger(request, max_quiet)
        }
    }
}

fn validate_request(
    request: &ChopDecisionRequestWire,
) -> Result<(), ChopEngineError> {
    if request.schema_version != CHOP_ENGINE_SCHEMA_VERSION {
        return Err(ChopEngineError::new(
            "schema_version_mismatch",
            "$.schema_version",
            format!(
                "got {}, expected {CHOP_ENGINE_SCHEMA_VERSION}",
                request.schema_version
            ),
        ));
    }
    if request.now.trim().is_empty() {
        return Err(ChopEngineError::new(
            "blank_value",
            "$.now",
            "now must not be blank",
        ));
    }
    if request.checkpoint.schema_version != CHOP_STATE_SCHEMA_VERSION {
        return Err(ChopEngineError::new(
            "state_schema_version_mismatch",
            "$.checkpoint.schema_version",
            format!(
                "got {}, expected {CHOP_STATE_SCHEMA_VERSION}",
                request.checkpoint.schema_version
            ),
        ));
    }
    for (index, guard) in request.inhibit_if.iter().enumerate() {
        match guard {
            ChopGuardConfigWire::Patch { statuses, .. }
                if statuses.iter().any(|status| status.trim().is_empty()) =>
            {
                return Err(ChopEngineError::new(
                    "blank_value",
                    format!("$.inhibit_if[{index}].statuses"),
                    "guard statuses must not be blank",
                ));
            }
            ChopGuardConfigWire::AgentHood { hood }
                if hood.trim().is_empty() =>
            {
                return Err(ChopEngineError::new(
                    "blank_value",
                    format!("$.inhibit_if[{index}].hood"),
                    "agent hood must not be blank",
                ));
            }
            ChopGuardConfigWire::AgentClan { name_prefix }
                if name_prefix.trim().is_empty() =>
            {
                return Err(ChopEngineError::new(
                    "blank_value",
                    format!("$.inhibit_if[{index}].name_prefix"),
                    "agent clan name prefix must not be blank",
                ));
            }
            _ => {}
        }
    }
    Ok(())
}

fn status_matches(status: &str, configured: &[String]) -> bool {
    if configured.is_empty() {
        !matches!(status, "Submitted" | "Archived" | "Reverted")
    } else {
        configured.iter().any(|candidate| candidate == status)
    }
}

fn evaluate_git_trigger(
    request: &ChopDecisionRequestWire,
    project: &str,
    threshold: u64,
    checkpoint_policy: ChopCheckpointPolicyWire,
) -> Result<ChopDecisionWire, ChopEngineError> {
    if project.trim().is_empty() {
        return Err(ChopEngineError::new(
            "blank_value",
            "$.trigger.project",
            "git.commits_since project must not be blank",
        ));
    }
    if threshold == 0 {
        return Err(ChopEngineError::new(
            "non_positive_threshold",
            "$.trigger.threshold",
            "git.commits_since threshold must be positive",
        ));
    }
    let Some(snapshot) = request.git.iter().find(|row| row.project == project)
    else {
        return Ok(decision(
            "check_error",
            format!("no git observation was provided for project `{project}`"),
            Some("git.commits_since"),
        ));
    };
    if snapshot.head.trim().is_empty() {
        return Ok(decision(
            "check_error",
            format!("git observation for project `{project}` has no HEAD"),
            Some("git.commits_since"),
        ));
    }

    let checkpoint_key = format!("git.commits_since:{project}");
    let checkpoint_found = snapshot.checkpoint_found
        || request.checkpoint.entries.contains_key(&checkpoint_key);
    let checkpoint_note = if checkpoint_found {
        ""
    } else {
        " (no prior checkpoint; using the host's recovery observation)"
    };
    let mut result = if snapshot.commits_since_checkpoint >= threshold {
        decision(
            "fire",
            format!(
                "{} commits observed for `{project}`; threshold is {threshold}{checkpoint_note}",
                snapshot.commits_since_checkpoint
            ),
            Some("git.commits_since"),
        )
    } else {
        decision(
            "skip",
            format!(
                "{} commits observed for `{project}`; threshold is {threshold}{checkpoint_note}",
                snapshot.commits_since_checkpoint
            ),
            Some("git.commits_since"),
        )
    };
    result.checkpoint_key = Some(checkpoint_key);
    result.checkpoint_cursor = Some(snapshot.head.clone());
    result.checkpoint_policy = Some(checkpoint_policy);
    Ok(result)
}

/// A trigger that compares one host-computed state token with the token of
/// the last fire. It commits its checkpoint under its provider name: unlike
/// `git.commits_since` it never fans out across multiple projects, so there
/// is nothing per-instance to encode into the key.
struct TokenTrigger<'a> {
    provider: &'static str,
    max_quiet: &'a str,
    changed: &'static str,
    quiet: &'static str,
    unchanged: &'static str,
}

impl TokenTrigger<'_> {
    fn fire(&self, token: &str, reason: String) -> ChopDecisionWire {
        let mut result = decision("fire", reason, Some(self.provider));
        result.checkpoint_key = Some(self.provider.to_string());
        result.checkpoint_cursor = Some(token.to_string());
        result.checkpoint_policy =
            Some(ChopCheckpointPolicyWire::OnObservation);
        result
    }

    /// Fire without a checkpoint update: without a real token there is
    /// nothing trustworthy to persist as "last fired", so a future tick with
    /// a working observation still compares against the last known token.
    fn fail_open(&self, error: Option<&str>) -> ChopDecisionWire {
        let provider = self.provider;
        let reason = match error {
            Some(error) => format!(
                "{provider} token computation failed ({error}); failing open"
            ),
            None => {
                format!("no {provider} observation was provided; failing open")
            }
        };
        decision("fire", reason, Some(provider))
    }

    fn evaluate(
        &self,
        request: &ChopDecisionRequestWire,
        token: &str,
        max_quiet_seconds: u64,
    ) -> ChopDecisionWire {
        let Some(entry) = request.checkpoint.entries.get(self.provider) else {
            return self.fire(
                token,
                format!(
                    "no prior {} checkpoint; establishing a baseline token",
                    self.provider
                ),
            );
        };
        if entry.cursor != token {
            return self.fire(token, self.changed.to_string());
        }
        let quiet_exceeded =
            match elapsed_seconds(&entry.updated_at, &request.now) {
                Some(elapsed) => elapsed >= max_quiet_seconds as f64,
                None => true,
            };
        if quiet_exceeded {
            return self.fire(
                token,
                format!(
                    "max_quiet ({}) elapsed with {}",
                    self.max_quiet, self.quiet
                ),
            );
        }
        decision("skip", self.unchanged, Some(self.provider))
    }
}

fn parse_max_quiet(max_quiet: &str) -> Result<u64, ChopEngineError> {
    parse_chop_duration(max_quiet).map_err(|mut error| {
        error.path = "$.trigger.max_quiet".to_string();
        error
    })
}

fn evaluate_fs_trigger(
    request: &ChopDecisionRequestWire,
    paths: &[ChopFsWatchSpecWire],
    max_quiet: &str,
) -> Result<ChopDecisionWire, ChopEngineError> {
    if paths.is_empty() {
        return Err(ChopEngineError::new(
            "blank_value",
            "$.trigger.paths",
            "fs trigger requires at least one watch path",
        ));
    }
    let max_quiet_seconds = parse_max_quiet(max_quiet)?;
    let trigger = TokenTrigger {
        provider: "fs",
        max_quiet,
        changed: "watched paths changed since the last fire",
        quiet: "no watched-path change",
        unchanged: "watched paths unchanged and within max_quiet",
    };
    let snapshot = request.fs.as_ref();
    let error = snapshot.and_then(|snap| snap.error.as_deref());
    let token = snapshot.and_then(|snap| snap.token.as_deref());
    Ok(match (error, token) {
        (None, Some(token)) => {
            trigger.evaluate(request, token, max_quiet_seconds)
        }
        _ => trigger.fail_open(error),
    })
}

fn evaluate_process_exit_trigger(
    request: &ChopDecisionRequestWire,
    max_quiet: &str,
) -> Result<ChopDecisionWire, ChopEngineError> {
    let max_quiet_seconds = parse_max_quiet(max_quiet)?;
    let trigger = TokenTrigger {
        provider: "process_exit",
        max_quiet,
        changed: "dead process owners changed since the last fire",
        quiet: "no new process exit",
        unchanged: "no new process exit and within max_quiet",
    };
    let snapshot = request.process_exit.as_ref();
    let error = snapshot.and_then(|snap| snap.error.as_deref());
    let token = snapshot.and_then(|snap| snap.token.as_deref());
    let (None, Some(token)) = (error, token) else {
        return Ok(trigger.fail_open(error));
    };
    if snapshot.is_some_and(|snap| snap.settling) {
        return Ok(trigger
            .fire(token, "work of a dead process is still settling".into()));
    }
    Ok(trigger.evaluate(request, token, max_quiet_seconds))
}

fn elapsed_seconds(previous: &str, now: &str) -> Option<f64> {
    let previous = parse_runtime_timestamp(previous)?;
    let now = parse_runtime_timestamp(now)?;
    Some((now - previous).max(0.0))
}

fn decision(
    outcome: &str,
    reason: impl Into<String>,
    provider: Option<&str>,
) -> ChopDecisionWire {
    ChopDecisionWire {
        schema_version: CHOP_ENGINE_SCHEMA_VERSION,
        outcome: outcome.to_string(),
        reason: reason.into(),
        provider: provider.map(str::to_string),
        checkpoint_key: None,
        checkpoint_cursor: None,
        checkpoint_policy: None,
    }
}
