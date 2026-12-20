//! Version-control bindings: logs, git queries, commits, and publication.

use crate::prelude::*;

use crate::json_bridge::{json_value_to_py, py_to_json_value, serialize_to_py};

mod git_lock;

use crate::provider_policy::provider_priority_dict_from_py;
use sase_core::agent_publication_recovery::PublicationStandingDecideRequestWire;
use sase_core::rebase_gate::{
    build_rebase_gate_context as core_build_rebase_gate_context,
    classify_rebase_gate_result as core_classify_rebase_gate_result,
    merge_rebase_gate_contexts as core_merge_rebase_gate_contexts,
    update_rebase_gate_context as core_update_rebase_gate_context,
    validate_rebase_gate_timeout_seconds as core_validate_rebase_gate_timeout_seconds,
    RebaseGateClassifyRequestWire, RebaseGateContextMergeRequestWire,
    RebaseGateContextUpdateRequestWire, RebaseGateFactsWire,
    REBASE_GATE_WIRE_SCHEMA_VERSION,
};

use pyo3::wrap_pyfunction;
use sase_core::git_object_sharing::{
    decide_clone_admission as core_decide_clone_admission,
    decide_git_object_lender as core_decide_git_object_lender,
    decide_git_object_store_retirement as core_decide_git_object_store_retirement,
    git_object_store_key as core_git_object_store_key,
    CloneAdmissionRequestWire, GitObjectLenderRequestWire,
    GitObjectSharingPolicyError, GitObjectStoreKeyRequestWire,
    GitObjectStoreRetirementRequestWire,
    GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
};

fn git_object_sharing_error_to_pyerr(error: GitObjectSharingError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn git_object_sharing_policy_error_to_pyerr(
    error: GitObjectSharingPolicyError,
) -> PyErr {
    PyValueError::new_err(error.to_string())
}

#[pyfunction]
#[pyo3(name = "git_object_sharing_wire_schema_version")]
fn py_git_object_sharing_wire_schema_version() -> u32 {
    GIT_OBJECT_SHARING_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "plan_git_object_sharing")]
fn py_plan_git_object_sharing<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: GitObjectSharingPlanRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid GitObjectSharingPlanRequestWire dict: {error}"
        ))
    })?;
    let result = core_plan_git_object_sharing(&request)
        .map_err(git_object_sharing_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "git_object_sharing_policy_wire_schema_version")]
fn py_git_object_sharing_policy_wire_schema_version() -> u32 {
    GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION
}

fn git_object_sharing_policy_request<T: serde::de::DeserializeOwned>(
    request: &Bound<'_, PyDict>,
    label: &str,
) -> PyResult<T> {
    serde_json::from_value(py_to_json_value(request.as_any())?).map_err(
        |error| {
            PyValueError::new_err(format!(
                "request is not a valid {label} dict: {error}"
            ))
        },
    )
}

#[pyfunction]
#[pyo3(name = "decide_clone_admission")]
fn py_decide_clone_admission<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: CloneAdmissionRequestWire = git_object_sharing_policy_request(
        request,
        "CloneAdmissionRequestWire",
    )?;
    let result = core_decide_clone_admission(&request)
        .map_err(git_object_sharing_policy_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "decide_git_object_lender")]
fn py_decide_git_object_lender<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: GitObjectLenderRequestWire =
        git_object_sharing_policy_request(
            request,
            "GitObjectLenderRequestWire",
        )?;
    let result = core_decide_git_object_lender(&request)
        .map_err(git_object_sharing_policy_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "git_object_store_key")]
fn py_git_object_store_key<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    // Serde type errors can echo a credential-bearing URL (for example
    // when remote_urls is a string instead of a list).
    let request: GitObjectStoreKeyRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|_| {
        PyValueError::new_err(
            "request is not a valid GitObjectStoreKeyRequestWire dict",
        )
    })?;
    let result = core_git_object_store_key(&request)
        .map_err(git_object_sharing_policy_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "decide_git_object_store_retirement")]
fn py_decide_git_object_store_retirement<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: GitObjectStoreRetirementRequestWire =
        git_object_sharing_policy_request(
            request,
            "GitObjectStoreRetirementRequestWire",
        )?;
    let result = core_decide_git_object_store_retirement(&request)
        .map_err(git_object_sharing_policy_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

#[pyfunction]
#[pyo3(name = "pending_commit_checkpoint_wire_schema_version")]
fn py_pending_commit_checkpoint_wire_schema_version() -> u32 {
    PENDING_COMMIT_CHECKPOINT_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "decide_pending_commit_checkpoint_recovery")]
fn py_decide_pending_commit_checkpoint_recovery<'py>(
    py: Python<'py>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request: PendingCommitCheckpointRequestWire =
        provider_priority_dict_from_py(
            request.as_any(),
            "pending commit checkpoint request",
        )?;
    let decision = core_decide_pending_commit_checkpoint_recovery(&request);
    serialize_to_py(py, &decision)
}

fn rebase_gate_error_to_pyerr(
    error: sase_core::rebase_gate::RebaseGateError,
) -> PyErr {
    PyValueError::new_err(error.to_string())
}

#[pyfunction]
#[pyo3(name = "rebase_gate_wire_schema_version")]
fn py_rebase_gate_wire_schema_version() -> u32 {
    REBASE_GATE_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "validate_rebase_gate_timeout_seconds")]
fn py_validate_rebase_gate_timeout_seconds(
    timeout_seconds: f64,
) -> PyResult<f64> {
    core_validate_rebase_gate_timeout_seconds(timeout_seconds)
        .map_err(rebase_gate_error_to_pyerr)
}

#[pyfunction]
#[pyo3(name = "build_rebase_gate_context")]
fn py_build_rebase_gate_context<'py>(
    py: Python<'py>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request: RebaseGateFactsWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid RebaseGateFactsWire dict: {error}"
        ))
    })?;
    let context = core_build_rebase_gate_context(&request)
        .map_err(rebase_gate_error_to_pyerr)?;
    serialize_to_py(py, &context)
}

#[pyfunction]
#[pyo3(name = "merge_rebase_gate_contexts")]
fn py_merge_rebase_gate_contexts<'py>(
    py: Python<'py>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request: RebaseGateContextMergeRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid RebaseGateContextMergeRequestWire dict: {error}"
        ))
    })?;
    if request.schema_version != REBASE_GATE_WIRE_SCHEMA_VERSION {
        return Err(PyValueError::new_err(format!(
            "unsupported rebase gate merge schema_version {}; expected {}",
            request.schema_version, REBASE_GATE_WIRE_SCHEMA_VERSION
        )));
    }
    let context = core_merge_rebase_gate_contexts(
        request.existing.as_ref(),
        request.incoming.as_ref(),
    )
    .map_err(rebase_gate_error_to_pyerr)?;
    serialize_to_py(py, &context)
}

#[pyfunction]
#[pyo3(name = "update_rebase_gate_context")]
fn py_update_rebase_gate_context<'py>(
    py: Python<'py>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request: RebaseGateContextUpdateRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid RebaseGateContextUpdateRequestWire dict: {error}"
        ))
    })?;
    if request.schema_version != REBASE_GATE_WIRE_SCHEMA_VERSION {
        return Err(PyValueError::new_err(format!(
            "unsupported rebase gate update schema_version {}; expected {}",
            request.schema_version, REBASE_GATE_WIRE_SCHEMA_VERSION
        )));
    }
    let context =
        core_update_rebase_gate_context(&request.context, &request.update)
            .map_err(rebase_gate_error_to_pyerr)?;
    serialize_to_py(py, &context)
}

#[pyfunction]
#[pyo3(name = "classify_rebase_gate_result")]
fn py_classify_rebase_gate_result<'py>(
    py: Python<'py>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request: RebaseGateClassifyRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid RebaseGateClassifyRequestWire dict: {error}"
        ))
    })?;
    let decision = core_classify_rebase_gate_result(&request);
    serialize_to_py(py, &decision)
}

#[pyfunction]
#[pyo3(name = "commit_shas_equivalent")]
pub(crate) fn py_commit_shas_equivalent(left: &str, right: &str) -> bool {
    core_commit_shas_equivalent(left, right)
}

/// Return the schema version for commit-footer binding payloads.
#[pyfunction]
#[pyo3(name = "commit_footer_wire_schema_version")]
fn py_commit_footer_wire_schema_version() -> u32 {
    COMMIT_FOOTER_WIRE_SCHEMA_VERSION
}

/// Parse a terminal SASE commit footer into its structured wire payload.
#[pyfunction]
#[pyo3(name = "parse_commit_footer")]
fn py_parse_commit_footer<'py>(
    py: Python<'py>,
    message: &str,
) -> PyResult<PyObject> {
    let footer = core_parse_commit_footer(message);
    let value = serde_json::to_value(&footer).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Update a terminal SASE commit footer from typed update payloads.
#[pyfunction]
#[pyo3(name = "update_commit_footer")]
fn py_update_commit_footer(
    message: &str,
    updates: &Bound<'_, PyList>,
    remove_keys: Vec<String>,
) -> PyResult<String> {
    let mut wire_updates = Vec::with_capacity(updates.len());
    for (index, item) in updates.iter().enumerate() {
        let value = py_to_json_value(&item)?;
        let update: CommitFooterUpdateWire =
            serde_json::from_value(value).map_err(|e| {
                PyValueError::new_err(format!(
                    "updates[{index}] is not a valid CommitFooterUpdateWire dict: {e}"
                ))
            })?;
        wire_updates.push(update);
    }
    Ok(core_update_commit_footer(
        message,
        &wire_updates,
        &remove_keys,
    ))
}

/// Return the schema version for commit-subject binding payloads.
#[pyfunction]
#[pyo3(name = "commit_subject_wire_schema_version")]
fn py_commit_subject_wire_schema_version() -> u32 {
    COMMIT_SUBJECT_WIRE_SCHEMA_VERSION
}

/// Return the default accepted Conventional Commit types.
#[pyfunction]
#[pyo3(name = "default_commit_subject_types")]
fn py_default_commit_subject_types() -> Vec<String> {
    core_default_commit_subject_types()
}

/// Parse a Conventional Commit subject into its structured wire payload.
#[pyfunction]
#[pyo3(name = "parse_commit_subject")]
fn py_parse_commit_subject<'py>(
    py: Python<'py>,
    message: &str,
    allowed_types: Vec<String>,
) -> PyResult<PyObject> {
    let subject = core_parse_commit_subject(message, &allowed_types);
    let value = serde_json::to_value(&subject).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Canonicalize a pull-request URL into the external-PR mirror identity dict.
#[pyfunction]
#[pyo3(name = "canonical_pull_request_url")]
fn py_canonical_pull_request_url<'py>(
    py: Python<'py>,
    url: &str,
) -> PyResult<Option<PyObject>> {
    let Some(parsed) = core_canonical_pull_request_url(url) else {
        return Ok(None);
    };
    let value = serde_json::to_value(&parsed).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value).map(Some)
}

/// Plan reconciliation of one remote PR against local Patch records.
#[pyfunction]
#[pyo3(name = "plan_external_pr_import")]
fn py_plan_external_pr_import<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let req: ExternalPrImportRequestWire = serde_json::from_value(value)
        .map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid ExternalPrImportRequestWire dict: {e}"
            ))
        })?;
    let plan =
        core_plan_external_pr_import(&req).map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&plan).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Return the repository-resolution wire schema version.
#[pyfunction]
#[pyo3(name = "repository_resolution_wire_schema_version")]
fn py_repository_resolution_wire_schema_version() -> u32 {
    core_repository_resolution_wire_schema_version()
}

/// Canonicalize a supported repository identity, if one is present.
#[pyfunction]
#[pyo3(name = "canonical_repository_identity")]
fn py_canonical_repository_identity<'py>(
    py: Python<'py>,
    value: &str,
) -> PyResult<Option<PyObject>> {
    let Some(identity) = core_canonical_repository_identity(value) else {
        return Ok(None);
    };
    serialize_to_py(py, &identity).map(Some)
}

/// Resolve a requested repository reference against configured candidates.
#[pyfunction]
#[pyo3(name = "resolve_repository_reference")]
fn py_resolve_repository_reference<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let req: RepositoryResolutionRequestWire = serde_json::from_value(value)
        .map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid RepositoryResolutionRequestWire dict: {e}"
            ))
        })?;
    let decision = core_resolve_repository_reference(&req);
    serialize_to_py(py, &decision)
}

// --- Phase 5C Git query parser bindings -----------------------------------
/// Parse the NUL-delimited output of `git diff --name-status -z` into a
/// `list[dict]` mirroring `GitNameStatusEntryWire` JSON shape.
///
/// Mirrors `sase.core.git_query_facade._parse_git_name_status_z_python`.
/// The Python facade rehydrates each dict into a
/// `GitNameStatusEntryWire` via `git_name_status_entry_from_dict` and
/// flattens to `list[tuple[str, str]]` for legacy callers. The dict
/// shape (`{"status": str, "path": str}`) is the same one
/// `git_query_wire_to_json_dict` produces, so no extra translation is
/// required.
#[pyfunction]
#[pyo3(name = "parse_git_name_status_z")]
fn py_parse_git_name_status_z<'py>(
    py: Python<'py>,
    stdout: &str,
) -> PyResult<Bound<'py, PyList>> {
    let entries = core_parse_git_name_status_z(stdout);
    let list = PyList::empty_bound(py);
    for entry in &entries {
        let dict = PyDict::new_bound(py);
        dict.set_item("status", &entry.status)?;
        dict.set_item("path", &entry.path)?;
        list.append(dict)?;
    }
    Ok(list)
}

/// Normalize `git rev-parse --abbrev-ref HEAD` stdout into a branch
/// name. Returns `None` for empty stdout or the detached-HEAD sentinel.
///
/// Mirrors `sase.core.git_query_facade.parse_git_branch_name`.
#[pyfunction]
#[pyo3(name = "parse_git_branch_name")]
fn py_parse_git_branch_name(py: Python<'_>, stdout: &str) -> PyObject {
    match core_parse_git_branch_name(stdout) {
        Some(name) => name.into_py(py),
        None => py.None(),
    }
}

/// Derive a workspace name from a remote URL (preferred) or repository
/// root path. Returns `None` when neither input produces a non-empty
/// name.
///
/// Mirrors `sase.core.git_query_facade.derive_git_workspace_name`.
#[pyfunction]
#[pyo3(name = "derive_git_workspace_name", signature = (remote_url, root_path))]
fn py_derive_git_workspace_name(
    py: Python<'_>,
    remote_url: Option<&str>,
    root_path: Option<&str>,
) -> PyObject {
    match core_derive_git_workspace_name(remote_url, root_path) {
        Some(name) => name.into_py(py),
        None => py.None(),
    }
}

/// Split `git diff --name-only --diff-filter=U` stdout into a
/// `list[str]` of conflicted paths (blank lines dropped, order
/// preserved).
///
/// Mirrors `sase.core.git_query_facade.parse_git_conflicted_files`.
#[pyfunction]
#[pyo3(name = "parse_git_conflicted_files")]
fn py_parse_git_conflicted_files<'py>(
    py: Python<'py>,
    stdout: &str,
) -> PyResult<Bound<'py, PyList>> {
    let paths = core_parse_git_conflicted_files(stdout);
    let list = PyList::empty_bound(py);
    for p in paths {
        list.append(p)?;
    }
    Ok(list)
}

/// Normalize `git status --porcelain` stdout into a clean/dirty signal.
/// Returns `None` for an empty/whitespace-only tree, the stripped text
/// otherwise.
///
/// Mirrors `sase.core.git_query_facade.parse_git_local_changes`.
#[pyfunction]
#[pyo3(name = "parse_git_local_changes")]
fn py_parse_git_local_changes(py: Python<'_>, stdout: &str) -> PyObject {
    match core_parse_git_local_changes(stdout) {
        Some(text) => text.into_py(py),
        None => py.None(),
    }
}

// --- GitHub transport retryability bindings -------------------------------
#[pyfunction]
#[pyo3(name = "retryability_wire_schema_version")]
fn py_retryability_wire_schema_version() -> u32 {
    core_retryability_wire_schema_version()
}

/// Classify observed git/gh process output into a retryability verdict.
#[pyfunction]
#[pyo3(
    name = "classify_failure_retryability",
    signature = (operation_kind, exit_status=None, stdout="", stderr="")
)]
fn py_classify_failure_retryability<'py>(
    py: Python<'py>,
    operation_kind: &str,
    exit_status: Option<i32>,
    stdout: &str,
    stderr: &str,
) -> PyResult<Bound<'py, PyDict>> {
    let observation = FailureObservationWire {
        operation_kind: operation_kind.to_string(),
        exit_status,
        stdout: stdout.to_string(),
        stderr: stderr.to_string(),
    };
    let verdict = core_classify_failure_retryability(&observation);
    retryability_verdict_to_py(py, &verdict)
}

fn retryability_verdict_to_py<'py>(
    py: Python<'py>,
    verdict: &RetryabilityVerdictWire,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new_bound(py);
    dict.set_item("schema_version", verdict.schema_version)?;
    dict.set_item("verdict", &verdict.verdict)?;
    dict.set_item("reason", &verdict.reason)?;
    dict.set_item("retryable", verdict.retryable)?;
    dict.set_item("retry_after_seconds", verdict.retry_after_seconds)?;
    Ok(dict)
}

/// Decide the next launch-time sidecar publication action after one push.
#[pyfunction]
#[pyo3(name = "decide_sidecar_publication_after_push")]
fn py_decide_sidecar_publication_after_push<'py>(
    py: Python<'py>,
    returncode: i32,
    stdout: &str,
    stderr: &str,
    attempt: u32,
) -> PyResult<Bound<'py, PyDict>> {
    if attempt == 0 {
        return Err(PyValueError::new_err("attempt must be at least 1"));
    }
    let decision = core_decide_sidecar_publication_after_push(
        returncode, stdout, stderr, attempt,
    );
    sidecar_publication_decision_to_py(py, &decision)
}

/// Classify untrusted remote output and retain only validated attribution fields.
#[pyfunction]
#[pyo3(name = "classify_sidecar_publication_push_result")]
fn py_classify_sidecar_publication_push_result<'py>(
    py: Python<'py>,
    returncode: i32,
    stdout: &str,
    stderr: &str,
) -> PyResult<PyObject> {
    let rejection =
        sase_core::sidecar_publication::classify_sidecar_publication_push_result(
            returncode, stdout, stderr,
        );
    serialize_to_py(py, &rejection)
}

fn sidecar_publication_decision_to_py<'py>(
    py: Python<'py>,
    decision: &SidecarPublicationDecisionWire,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new_bound(py);
    dict.set_item("schema_version", decision.schema_version)?;
    dict.set_item("action", &decision.action)?;
    dict.set_item("classification", &decision.classification)?;
    dict.set_item("reason", &decision.reason)?;
    dict.set_item("attempt", decision.attempt)?;
    dict.set_item("max_attempts", decision.max_attempts)?;
    dict.set_item("retryable", decision.retryable)?;
    Ok(dict)
}

/// Return the wire schema version for agent-session manifest compatibility.
#[pyfunction]
#[pyo3(name = "session_manifest_wire_schema_version")]
fn py_session_manifest_wire_schema_version() -> u32 {
    SESSION_MANIFEST_WIRE_SCHEMA_VERSION
}

/// Return the wire schema version for retired-request recovery policy.
#[pyfunction]
#[pyo3(name = "publication_recovery_wire_schema_version")]
fn py_publication_recovery_wire_schema_version() -> u32 {
    PUBLICATION_RECOVERY_WIRE_SCHEMA_VERSION
}

/// Return the shared best-effort publication cleanup budget in seconds.
#[pyfunction]
#[pyo3(name = "default_publication_cleanup_timeout")]
fn py_default_publication_cleanup_timeout() -> f64 {
    sase_core::agent_publication_recovery::default_publication_cleanup_timeout()
}

/// A parked request is due when the rules moved, the interval elapsed, or
/// its last check lies in the future.
#[pyfunction]
#[pyo3(name = "publication_parked_recheck_due")]
fn py_publication_parked_recheck_due(
    now: f64,
    parked_checked_at: f64,
    parked_rules_version: u32,
    current_rules_version: u32,
    recheck_interval_seconds: f64,
) -> bool {
    core_publication_parked_recheck_due(
        now,
        parked_checked_at,
        parked_rules_version,
        current_rules_version,
        recheck_interval_seconds,
    )
}

/// Select retired and/or quarantined publication rows for one explicit retry.
#[pyfunction]
#[pyo3(name = "select_publication_retries")]
fn py_select_publication_retries<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: PublicationRetrySelectionRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid PublicationRetrySelectionRequestWire dict: {error}"
        ))
    })?;
    let result = core_select_publication_retries(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Classify one publication error message into the stable doctor/timing class.
#[pyfunction]
#[pyo3(name = "classify_publication_error")]
fn py_classify_publication_error<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: PublicationErrorClassifyRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid PublicationErrorClassifyRequestWire dict: {error}"
        ))
    })?;
    let result = core_classify_publication_error(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Decide whether a publication failure may charge attempted request rows.
#[pyfunction]
#[pyo3(name = "decide_publication_failure_accounting")]
fn py_decide_publication_failure_accounting<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: PublicationFailureAccountingRequestWire =
        serde_json::from_value(py_to_json_value(request.as_any())?).map_err(
            |error| {
                PyValueError::new_err(format!(
                    "request is not a valid PublicationFailureAccountingRequestWire dict: {error}"
                ))
            },
        )?;
    let result = core_decide_publication_failure_accounting(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Decide the standing-alert transition for one publication failure observation.
#[pyfunction]
#[pyo3(name = "decide_publication_standing")]
fn py_decide_publication_standing<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: PublicationStandingDecideRequestWire =
        serde_json::from_value(py_to_json_value(request.as_any())?).map_err(
            |error| {
                PyValueError::new_err(format!(
                    "request is not a valid PublicationStandingDecideRequestWire dict: {error}"
                ))
            },
        )?;
    let result =
        sase_core::agent_publication_recovery::decide_publication_standing(
            &request,
        )
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Select a bounded drain set of active and reviveable publication rows.
#[pyfunction]
#[pyo3(name = "select_publication_drain")]
fn py_select_publication_drain<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: PublicationDrainSelectionRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid PublicationDrainSelectionRequestWire dict: {error}"
        ))
    })?;
    let result = core_select_publication_drain(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Decide whether a publication request's canonical page and revision exist.
#[pyfunction]
#[pyo3(name = "decide_publication_request_completion")]
fn py_decide_publication_request_completion<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: PublicationCompletionRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid PublicationCompletionRequestWire dict: {error}"
        ))
    })?;
    let result = core_decide_publication_request_completion(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Classify one stale publication revision for report-first outbox repair.
#[pyfunction]
#[pyo3(name = "classify_stale_publication_request")]
fn py_classify_stale_publication_request<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: StalePublicationRepairRequestWire =
        serde_json::from_value(py_to_json_value(request.as_any())?).map_err(
            |error| {
                PyValueError::new_err(format!(
                    "request is not a valid StalePublicationRepairRequestWire dict: {error}"
                ))
            },
        )?;
    let result = core_classify_stale_publication_request(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Classify one deferred prompt as restored, archived, n/a, unavailable, or failed.
#[pyfunction]
#[pyo3(name = "classify_deferred_prompt_obligation")]
fn py_classify_deferred_prompt_obligation<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: DeferredPromptClassifyRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid DeferredPromptClassifyRequestWire dict: {error}"
        ))
    })?;
    let result = core_classify_deferred_prompt_obligation(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Classify sidecar paths as browsing, owner content, archive objects, or unknown.
#[pyfunction]
#[pyo3(name = "classify_replay_paths")]
fn py_classify_replay_paths<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: ReplayPathClassifyRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid ReplayPathClassifyRequestWire dict: {error}"
        ))
    })?;
    let result = core_classify_replay_paths(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Decide whether same-run byte versions are a lossless prefix or must refuse.
#[pyfunction]
#[pyo3(name = "decide_replay_byte_divergence")]
fn py_decide_replay_byte_divergence<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: ReplayByteDivergenceRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid ReplayByteDivergenceRequestWire dict: {error}"
        ))
    })?;
    let result = core_decide_replay_byte_divergence(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Decide whether a same-owner hood may merge through snapshot preservation.
#[pyfunction]
#[pyo3(name = "decide_replay_hood_merge")]
fn py_decide_replay_hood_merge<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: ReplayHoodMergeRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid ReplayHoodMergeRequestWire dict: {error}"
        ))
    })?;
    let result = core_decide_replay_hood_merge(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Decide whether a publication rebase conflict resolves upstream or escalates.
#[pyfunction]
#[pyo3(name = "decide_publication_rebase_conflict")]
fn py_decide_publication_rebase_conflict<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: PublicationRebaseConflictRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid PublicationRebaseConflictRequestWire dict: {error}"
        ))
    })?;
    let result = core_decide_publication_rebase_conflict(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Admit, refuse, or report a stale-replay apply against backup and HEAD facts.
#[pyfunction]
#[pyo3(name = "decide_replay_apply")]
fn py_decide_replay_apply<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: ReplayApplyDecisionRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid ReplayApplyDecisionRequestWire dict: {error}"
        ))
    })?;
    let result = core_decide_replay_apply(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Derive the canonical file sets and classify one explicit manifest list.
///
/// Mirrors the Python `SessionManifestSnapshotWire` dict shape. The response
/// dict carries `canonical_files`, `legacy_files`, `classification`, and
/// `reason` so the Python facade can enforce the compatibility rule without
/// reimplementing path policy.
#[pyfunction]
#[pyo3(name = "classify_session_manifest_files")]
fn py_classify_session_manifest_files<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: SessionManifestClassifyRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid SessionManifestClassifyRequestWire dict: {error}"
        ))
    })?;
    let result = core_classify_session_manifest_files(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Decide whether a verified owner-manifest candidate can become a slim entry.
#[pyfunction]
#[pyo3(name = "repair_session_manifest_entry")]
fn py_repair_session_manifest_entry<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: SessionManifestClassifyRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid SessionManifestClassifyRequestWire dict: {error}"
        ))
    })?;
    let result = core_repair_session_manifest_entry(&request)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

// --- vcs_log parser + aggregator bindings --------------------------------
/// Serialize a `VcsCommitWire` into a `PyDict` mirroring the Python
/// `VcsCommitWire` dataclass JSON shape.
fn vcs_commit_wire_to_py<'py>(
    py: Python<'py>,
    commit: &VcsCommitWire,
) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new_bound(py);
    dict.set_item("full_id", &commit.full_id)?;
    dict.set_item("short_id", &commit.short_id)?;
    dict.set_item("author_name", &commit.author_name)?;
    dict.set_item("author_email", &commit.author_email)?;
    dict.set_item("timestamp", commit.timestamp)?;
    dict.set_item("parent_ids", PyList::new_bound(py, &commit.parent_ids))?;
    dict.set_item("subject", &commit.subject)?;
    dict.set_item("body", &commit.body)?;
    dict.set_item("presence", commit_presence_to_str(commit.presence))?;
    dict.set_item("origin", commit_origin_to_str(commit.origin))?;
    Ok(dict)
}

fn commit_presence_to_str(presence: CommitPresenceWire) -> &'static str {
    match presence {
        CommitPresenceWire::Unknown => "unknown",
        CommitPresenceWire::Synced => "synced",
        CommitPresenceWire::RemoteOnly => "remote_only",
        CommitPresenceWire::LocalOnly => "local_only",
    }
}

fn commit_origin_to_str(origin: CommitOriginWire) -> &'static str {
    match origin {
        CommitOriginWire::Manual => "manual",
        CommitOriginWire::Stitch => "stitch",
        CommitOriginWire::Auto => "auto",
    }
}

/// Return the VCS-log wire schema version expected by this binding.
#[pyfunction]
#[pyo3(name = "vcs_log_wire_schema_version")]
fn py_vcs_log_wire_schema_version() -> u32 {
    VCS_LOG_WIRE_SCHEMA_VERSION
}

/// Parse a pinned, separator-delimited `git log --format=...` stream into
/// a `list[dict]` mirroring the `VcsCommitWire` JSON shape.
///
/// Mirrors `sase.core.vcs_log_facade._parse_git_log_python`. The Python
/// facade rehydrates each dict into a `VcsCommitWire` via
/// `vcs_commit_from_dict`.
#[pyfunction]
#[pyo3(name = "parse_git_log")]
fn py_parse_git_log<'py>(
    py: Python<'py>,
    stdout: &str,
) -> PyResult<Bound<'py, PyList>> {
    let commits = core_parse_git_log(stdout);
    let list = PyList::empty_bound(py);
    for commit in &commits {
        list.append(vcs_commit_wire_to_py(py, commit)?)?;
    }
    Ok(list)
}

/// Stamp VCS-log commits with local/remote presence.
#[pyfunction]
#[pyo3(name = "classify_commit_presence")]
fn py_classify_commit_presence<'py>(
    py: Python<'py>,
    commits: &Bound<'_, PyAny>,
    ahead_ids: Vec<String>,
    behind_ids: Vec<String>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(commits)?;
    let parsed: Vec<VcsCommitWire> =
        serde_json::from_value(value).map_err(|e| {
            PyValueError::new_err(format!(
                "commits is not a valid list[VcsCommitWire]: {e}"
            ))
        })?;
    let classified =
        core_classify_commit_presence(parsed, ahead_ids, behind_ids);
    let out = serde_json::to_value(&classified).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &out)
}

/// Classify a full commit message as stitch, auto, or manual.
#[pyfunction]
#[pyo3(name = "classify_commit_origin")]
fn py_classify_commit_origin(message: &str) -> &'static str {
    commit_origin_to_str(core_classify_commit_origin(message))
}

/// Return derived type labels for one `VcsCommitWire` dict.
#[pyfunction]
#[pyo3(name = "classify_commit_types")]
fn py_classify_commit_types<'py>(
    py: Python<'py>,
    commit: &Bound<'_, PyAny>,
) -> PyResult<Bound<'py, PyList>> {
    let value = py_to_json_value(commit)?;
    let parsed: VcsCommitWire = serde_json::from_value(value).map_err(|e| {
        PyValueError::new_err(format!(
            "commit is not a valid VcsCommitWire: {e}"
        ))
    })?;
    let labels = core_classify_commit_types_for_commit(&parsed);
    let list = PyList::empty_bound(py);
    for label in labels {
        list.append(label)?;
    }
    Ok(list)
}

/// Interleave per-repo commit lists into a single newest-first timeline.
///
/// `repos` is a `list[tuple[str, list[dict]]]` of `(repo_label, commits)`
/// where each commit dict has the `VcsCommitWire` shape. Returns a
/// `list[dict]` of `AggregatedCommitWire`-shape dicts (the commit fields
/// flattened with a leading `repo` key), sorted by `timestamp` desc with a
/// stable `(repo, full_id)` tie-break and truncated to `limit`.
///
/// Mirrors `sase.core.vcs_log_facade._aggregate_commit_log_python`.
#[pyfunction]
#[pyo3(name = "aggregate_commit_log")]
fn py_aggregate_commit_log<'py>(
    py: Python<'py>,
    repos: &Bound<'_, PyAny>,
    limit: usize,
) -> PyResult<PyObject> {
    let value = py_to_json_value(repos)?;
    let parsed: Vec<(String, Vec<VcsCommitWire>)> =
        serde_json::from_value(value).map_err(|e| {
            PyValueError::new_err(format!(
            "repos is not a valid list[tuple[str, list[VcsCommitWire]]]: {e}"
        ))
        })?;
    let aggregated = core_aggregate_commit_log(parsed, limit);
    let out = serde_json::to_value(&aggregated).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &out)
}

/// Strictly summarize a recognized merge commit subject.
#[pyfunction]
#[pyo3(name = "parse_merge_summary")]
fn py_parse_merge_summary<'py>(
    py: Python<'py>,
    subject: &str,
    body: &str,
) -> PyResult<PyObject> {
    match core_parse_merge_summary(subject, body) {
        Some(summary) => {
            let value = serde_json::to_value(&summary).map_err(|e| {
                PyValueError::new_err(format!("internal serialize error: {e}"))
            })?;
            json_value_to_py(py, &value)
        }
        None => Ok(py.None()),
    }
}

pub(crate) fn register_vcs(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(py_commit_shas_equivalent, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_git_object_sharing_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_plan_git_object_sharing, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_git_object_sharing_policy_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_decide_clone_admission, m)?)?;
    m.add_function(wrap_pyfunction!(py_decide_git_object_lender, m)?)?;
    m.add_function(wrap_pyfunction!(py_git_object_store_key, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_decide_git_object_store_retirement,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_pending_commit_checkpoint_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_decide_pending_commit_checkpoint_recovery,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_rebase_gate_wire_schema_version, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_validate_rebase_gate_timeout_seconds,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_build_rebase_gate_context, m)?)?;
    m.add_function(wrap_pyfunction!(py_merge_rebase_gate_contexts, m)?)?;
    m.add_function(wrap_pyfunction!(py_update_rebase_gate_context, m)?)?;
    m.add_function(wrap_pyfunction!(py_classify_rebase_gate_result, m)?)?;
    m.add_function(wrap_pyfunction!(py_commit_footer_wire_schema_version, m)?)?;
    m.add_function(wrap_pyfunction!(py_parse_commit_footer, m)?)?;
    m.add_function(wrap_pyfunction!(py_update_commit_footer, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_commit_subject_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_default_commit_subject_types, m)?)?;
    m.add_function(wrap_pyfunction!(py_parse_commit_subject, m)?)?;
    m.add_function(wrap_pyfunction!(py_canonical_pull_request_url, m)?)?;
    m.add_function(wrap_pyfunction!(py_plan_external_pr_import, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_repository_resolution_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_canonical_repository_identity, m)?)?;
    m.add_function(wrap_pyfunction!(py_resolve_repository_reference, m)?)?;
    m.add_function(wrap_pyfunction!(py_parse_git_name_status_z, m)?)?;
    m.add_function(wrap_pyfunction!(py_parse_git_branch_name, m)?)?;
    m.add_function(wrap_pyfunction!(py_derive_git_workspace_name, m)?)?;
    m.add_function(wrap_pyfunction!(py_parse_git_conflicted_files, m)?)?;
    m.add_function(wrap_pyfunction!(py_parse_git_local_changes, m)?)?;
    m.add_function(wrap_pyfunction!(py_retryability_wire_schema_version, m)?)?;
    m.add_function(wrap_pyfunction!(py_classify_failure_retryability, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_decide_sidecar_publication_after_push,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_classify_sidecar_publication_push_result,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_session_manifest_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_classify_session_manifest_files, m)?)?;
    m.add_function(wrap_pyfunction!(py_repair_session_manifest_entry, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_publication_recovery_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_default_publication_cleanup_timeout,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_publication_parked_recheck_due, m)?)?;
    m.add_function(wrap_pyfunction!(py_select_publication_retries, m)?)?;
    m.add_function(wrap_pyfunction!(py_classify_publication_error, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_decide_publication_failure_accounting,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_decide_publication_standing, m)?)?;
    m.add_function(wrap_pyfunction!(py_select_publication_drain, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_decide_publication_request_completion,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_classify_deferred_prompt_obligation,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_classify_stale_publication_request,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_classify_replay_paths, m)?)?;
    m.add_function(wrap_pyfunction!(py_decide_replay_byte_divergence, m)?)?;
    m.add_function(wrap_pyfunction!(py_decide_replay_hood_merge, m)?)?;
    m.add_function(wrap_pyfunction!(py_decide_replay_apply, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_decide_publication_rebase_conflict,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_vcs_log_wire_schema_version, m)?)?;
    m.add_function(wrap_pyfunction!(py_parse_git_log, m)?)?;
    m.add_function(wrap_pyfunction!(py_classify_commit_presence, m)?)?;
    m.add_function(wrap_pyfunction!(py_classify_commit_origin, m)?)?;
    m.add_function(wrap_pyfunction!(py_classify_commit_types, m)?)?;
    m.add_function(wrap_pyfunction!(py_aggregate_commit_log, m)?)?;
    m.add_function(wrap_pyfunction!(py_parse_merge_summary, m)?)?;
    git_lock::register_git_lock(m)?;
    Ok(())
}

#[cfg(test)]
mod tests;
