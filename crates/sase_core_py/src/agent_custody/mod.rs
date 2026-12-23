//! Agent lifecycle bindings: cleanup, archives, retention, and ownership batches.

use crate::prelude::*;

use crate::json_bridge::{
    comments_from_py, hooks_from_py, json_value_to_py, mentors_from_py,
    py_to_json_value, serialize_to_py, strings_from_py_list,
};

use crate::procs::proc_store_result_to_py;

use sase_core::agent_artifact_run_trash::{
    agent_artifact_run_trash_wire_schema_version as core_agent_artifact_run_trash_wire_schema_version,
    list_agent_artifact_run_trash as core_list_agent_artifact_run_trash,
    purge_agent_artifact_run_trash as core_purge_agent_artifact_run_trash,
    quarantine_agent_artifact_runs as core_quarantine_agent_artifact_runs,
    restore_agent_artifact_run_trash as core_restore_agent_artifact_run_trash,
    AgentArtifactRunTrashError, AgentArtifactRunTrashPurgeRequestWire,
    AgentArtifactRunTrashQuarantineRequestWire,
    AgentArtifactRunTrashRestoreRequestWire,
};

use pyo3::wrap_pyfunction;

use std::sync::Arc;

use sase_core::agent_archive::aggregate_agent_group_status as core_aggregate_agent_group_status;
use sase_core::agent_archive::corpus::compile_agent_archive_corpus as core_compile_agent_archive_corpus;
use sase_core::agent_archive::corpus::count_agent_archive_corpus as core_count_agent_archive_corpus;
use sase_core::agent_archive::corpus::lookup_agent_archive_corpus as core_lookup_agent_archive_corpus;
use sase_core::agent_archive::corpus::rows_agent_archive_corpus as core_rows_agent_archive_corpus;
use sase_core::agent_archive::corpus::summarize_agent_archive_corpus as core_summarize_agent_archive_corpus;
use sase_core::agent_archive::corpus::AgentArchiveCompileRequestWire as CorpusCompileRequestWire;
use sase_core::agent_archive::corpus::AgentArchiveCountRequestWire as CorpusCountRequestWire;
use sase_core::agent_archive::corpus::AgentArchiveLookupRequestWire as CorpusLookupRequestWire;
use sase_core::agent_archive::corpus::AgentArchiveRowsRequestWire as CorpusRowsRequestWire;
use sase_core::agent_archive::corpus::AgentArchiveSummaryRequestWire as CorpusSummaryRequestWire;
use sase_core::agent_archive::corpus::PreparedAgentArchiveCorpus;
use sase_core::agent_archive::status_bucket_for_status as core_status_bucket_for_status;
use sase_core::agent_archive::AgentGroupStatusEntryWire;

/// Map canonical agent status text to its live status bucket.
///
/// The caller passes glyph-stripped canonical text; the core owns the table.
#[pyfunction]
#[pyo3(name = "status_bucket_for_status")]
fn py_status_bucket_for_status<'py>(
    py: Python<'py>,
    canonical_status: &str,
) -> PyResult<PyObject> {
    serialize_to_py(py, core_status_bucket_for_status(canonical_status))
}

/// Aggregate one agent group's status and pick the member a clan mirrors.
///
/// `entries` is an ordered list of `AgentGroupStatusEntryWire` dicts with
/// glyph-stripped status text. Returns an `AgentGroupStatusWire` dict.
#[pyfunction]
#[pyo3(name = "aggregate_agent_group_status")]
fn py_aggregate_agent_group_status<'py>(
    py: Python<'py>,
    entries: &Bound<'_, PyList>,
) -> PyResult<PyObject> {
    let entries = entries
        .iter()
        .enumerate()
        .map(|(idx, item)| {
            serde_json::from_value(py_to_json_value(&item)?).map_err(|e| {
                PyValueError::new_err(format!(
                    "entries[{idx}] is not a valid AgentGroupStatusEntryWire dict: {e}"
                ))
            })
        })
        .collect::<PyResult<Vec<AgentGroupStatusEntryWire>>>()?;
    serialize_to_py(py, &core_aggregate_agent_group_status(&entries))
}

/// Replace dismissed identities in the persistent artifact index.
#[pyfunction]
#[pyo3(
    name = "replace_agent_artifact_index_dismissed_agents",
    signature = (index_path, identities, force = false)
)]
fn py_replace_agent_artifact_index_dismissed_agents<'py>(
    py: Python<'py>,
    index_path: &str,
    identities: &Bound<'_, PyList>,
    force: bool,
) -> PyResult<PyObject> {
    let mut wire_identities: Vec<AgentCleanupIdentityWire> =
        Vec::with_capacity(identities.len());
    for (idx, item) in identities.iter().enumerate() {
        let json = py_to_json_value(&item)?;
        let identity: AgentCleanupIdentityWire =
            serde_json::from_value(json).map_err(|e| {
                PyValueError::new_err(format!(
                    "identities[{idx}] is not a valid AgentCleanupIdentityWire dict: {e}"
                ))
            })?;
        wire_identities.push(identity);
    }
    let index = PathBuf::from(index_path);
    let update = py
        .allow_threads(|| {
            core_replace_agent_artifact_index_dismissed_agents_with_force(
                &index,
                &wire_identities,
                force,
            )
        })
        .map_err(PyRuntimeError::new_err)?;
    let value = serde_json::to_value(&update).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Query dismissed-agent archive summary rows from the canonical archive index.
#[pyfunction]
#[pyo3(name = "query_agent_archive")]
fn py_query_agent_archive<'py>(
    py: Python<'py>,
    root: &str,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: AgentArchiveQueryRequestWire = serde_json::from_value(value)
        .map_err(|e| {
        PyValueError::new_err(format!(
            "request is not a valid AgentArchiveQueryRequestWire dict: {e}"
        ))
    })?;
    let result = py
        .allow_threads(|| {
            core_query_agent_archive(&PathBuf::from(root), request)
        })
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Return grouped counts for a dismissed-agent archive facet.
#[pyfunction]
#[pyo3(name = "agent_archive_facet_counts")]
fn py_agent_archive_facet_counts<'py>(
    py: Python<'py>,
    root: &str,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: AgentArchiveFacetRequestWire = serde_json::from_value(value)
        .map_err(|e| {
        PyValueError::new_err(format!(
            "request is not a valid AgentArchiveFacetRequestWire dict: {e}"
        ))
    })?;
    let result = py
        .allow_threads(|| {
            core_agent_archive_facet_counts(&PathBuf::from(root), request)
        })
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

#[pyclass(name = "AgentArchiveCorpusHandle", module = "sase_core_rs", frozen)]
struct PyAgentArchiveCorpusHandle {
    corpus: Arc<PreparedAgentArchiveCorpus>,
}

#[pymethods]
impl PyAgentArchiveCorpusHandle {
    fn status(&self, py: Python<'_>) -> PyResult<PyObject> {
        serialize_to_py(py, &self.corpus.status)
    }

    #[getter]
    fn timezone(&self) -> &str {
        &self.corpus.timezone
    }

    fn __len__(&self) -> usize {
        self.corpus.len()
    }
}

/// Compile the current v3 archive index into an immutable query-ready corpus.
///
/// The caller probes index state first and passes it as
/// `index_status`; this binding never creates or rebuilds the index.
#[pyfunction]
#[pyo3(name = "compile_agent_archive_corpus")]
fn py_compile_agent_archive_corpus(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyAgentArchiveCorpusHandle> {
    let value = py_to_json_value(request.as_any())?;
    let request: CorpusCompileRequestWire =
        serde_json::from_value(value).map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentArchiveCompileRequestWire dict: {e}"
            ))
        })?;
    let result = py
        .allow_threads(|| core_compile_agent_archive_corpus(request))
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    Ok(PyAgentArchiveCorpusHandle {
        corpus: Arc::new(result),
    })
}

/// Group matching archive presentation roots, omitting empty groups.
#[pyfunction]
#[pyo3(name = "summarize_agent_archive_corpus")]
fn py_summarize_agent_archive_corpus(
    py: Python<'_>,
    corpus: &PyAgentArchiveCorpusHandle,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: CorpusSummaryRequestWire =
        serde_json::from_value(value).map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentArchiveSummaryRequestWire dict: {e}"
            ))
        })?;
    let corpus = Arc::clone(&corpus.corpus);
    let result = py
        .allow_threads(move || {
            core_summarize_agent_archive_corpus(&corpus, request)
        })
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Return one offset/limit window of light rows inside a single group.
#[pyfunction]
#[pyo3(name = "rows_agent_archive_corpus")]
fn py_rows_agent_archive_corpus(
    py: Python<'_>,
    corpus: &PyAgentArchiveCorpusHandle,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: CorpusRowsRequestWire = serde_json::from_value(value)
        .map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentArchiveRowsRequestWire dict: {e}"
            ))
        })?;
    let corpus = Arc::clone(&corpus.corpus);
    let result = py
        .allow_threads(move || core_rows_agent_archive_corpus(&corpus, request))
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Resolve one exact archive name to its owner's light row, if any.
#[pyfunction]
#[pyo3(name = "lookup_agent_archive_corpus")]
fn py_lookup_agent_archive_corpus(
    py: Python<'_>,
    corpus: &PyAgentArchiveCorpusHandle,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: CorpusLookupRequestWire = serde_json::from_value(value)
        .map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentArchiveLookupRequestWire dict: {e}"
            ))
        })?;
    let corpus = Arc::clone(&corpus.corpus);
    let result = py.allow_threads(move || {
        core_lookup_agent_archive_corpus(&corpus, request)
    });
    serialize_to_py(py, &result)
}

/// Count matching archive presentation roots for a query.
#[pyfunction]
#[pyo3(name = "count_agent_archive_corpus")]
fn py_count_agent_archive_corpus(
    py: Python<'_>,
    corpus: &PyAgentArchiveCorpusHandle,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: CorpusCountRequestWire = serde_json::from_value(value)
        .map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentArchiveCountRequestWire dict: {e}"
            ))
        })?;
    let corpus = Arc::clone(&corpus.corpus);
    let result = py
        .allow_threads(move || {
            core_count_agent_archive_corpus(&corpus, request)
        })
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &result)
}

/// Validate and canonicalize an immutable archive source key.
#[pyfunction]
#[pyo3(name = "validate_agent_archive_key")]
fn py_validate_agent_archive_key<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: AgentArchiveKeyWire =
        serde_json::from_value(value).map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentArchiveKeyWire dict: {e}"
            ))
        })?;
    let result = core_validate_agent_archive_key(request)
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Validate one archive visibility projection value.
#[pyfunction]
#[pyo3(name = "validate_agent_archive_visibility")]
fn py_validate_agent_archive_visibility<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: AgentArchiveVisibilityWire = serde_json::from_value(value)
        .map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentArchiveVisibilityWire dict: {e}"
            ))
        })?;
    let result = core_validate_agent_archive_visibility(request)
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Validate or derive archive capability claims from persisted inputs.
#[pyfunction]
#[pyo3(name = "validate_agent_archive_capabilities")]
fn py_validate_agent_archive_capabilities<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: AgentArchiveCapabilityValidationRequestWire =
        serde_json::from_value(value).map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentArchiveCapabilityValidationRequestWire dict: {e}"
            ))
        })?;
    let result = core_validate_agent_archive_capabilities(request)
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Mark preserved archive bundles as revived without deleting payloads.
#[pyfunction]
#[pyo3(name = "mark_agent_archive_bundles_revived")]
fn py_mark_agent_archive_bundles_revived<'py>(
    py: Python<'py>,
    root: &str,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: AgentArchiveReviveMarkRequestWire =
        serde_json::from_value(value).map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentArchiveReviveMarkRequestWire dict: {e}"
            ))
        })?;
    let result = py.allow_threads(|| {
        core_mark_agent_archive_bundles_revived(&PathBuf::from(root), request)
    });
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Verify the dismissed-agent archive index against bundle payload files.
#[pyfunction]
#[pyo3(name = "verify_agent_archive_index")]
fn py_verify_agent_archive_index<'py>(
    py: Python<'py>,
    root: &str,
) -> PyResult<PyObject> {
    let result = py.allow_threads(|| {
        core_verify_agent_archive_index(&PathBuf::from(root))
    });
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Save one saved dismissed-agent group metadata record.
#[pyfunction]
#[pyo3(name = "save_dismissed_agent_group")]
fn py_save_dismissed_agent_group<'py>(
    py: Python<'py>,
    root: &str,
    group: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(group.as_any())?;
    let group: SavedAgentGroupWire =
        serde_json::from_value(value).map_err(|e| {
            PyValueError::new_err(format!(
                "group is not a valid SavedAgentGroupWire dict: {e}"
            ))
        })?;
    let result = py
        .allow_threads(|| {
            core_save_dismissed_agent_group(&PathBuf::from(root), group)
        })
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// List saved dismissed-agent group summaries in newest-first pages.
#[pyfunction]
#[pyo3(name = "list_dismissed_agent_groups", signature = (root, limit = 20, cursor = None))]
fn py_list_dismissed_agent_groups<'py>(
    py: Python<'py>,
    root: &str,
    limit: i64,
    cursor: Option<i64>,
) -> PyResult<PyObject> {
    let result = py.allow_threads(|| {
        core_list_dismissed_agent_groups(&PathBuf::from(root), limit, cursor)
    });
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Load one saved dismissed-agent group, returning None when absent/corrupt.
#[pyfunction]
#[pyo3(name = "load_dismissed_agent_group")]
fn py_load_dismissed_agent_group<'py>(
    py: Python<'py>,
    root: &str,
    group_id: &str,
) -> PyResult<PyObject> {
    let result = py
        .allow_threads(|| {
            core_load_dismissed_agent_group(&PathBuf::from(root), group_id)
        })
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Mark one saved dismissed-agent group revived without deleting metadata.
#[pyfunction]
#[pyo3(name = "mark_dismissed_agent_group_revived")]
fn py_mark_dismissed_agent_group_revived<'py>(
    py: Python<'py>,
    root: &str,
    group_id: &str,
    revived_at: &str,
) -> PyResult<PyObject> {
    let result = py
        .allow_threads(|| {
            core_mark_dismissed_agent_group_revived(
                &PathBuf::from(root),
                group_id,
                revived_at,
            )
        })
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Delete one saved dismissed-agent group metadata record.
#[pyfunction]
#[pyo3(name = "delete_dismissed_agent_group")]
fn py_delete_dismissed_agent_group(
    py: Python<'_>,
    root: &str,
    group_id: &str,
) -> PyResult<bool> {
    py.allow_threads(|| {
        core_delete_dismissed_agent_group(&PathBuf::from(root), group_id)
    })
    .map_err(PyValueError::new_err)
}

/// Record one recent dismissed-agent group and prune the capped recent store.
#[pyfunction]
#[pyo3(name = "record_recent_dismissed_agent_group", signature = (root, group, limit = 10))]
fn py_record_recent_dismissed_agent_group<'py>(
    py: Python<'py>,
    root: &str,
    group: &Bound<'py, PyDict>,
    limit: i64,
) -> PyResult<PyObject> {
    let value = py_to_json_value(group.as_any())?;
    let group: SavedAgentGroupWire =
        serde_json::from_value(value).map_err(|e| {
            PyValueError::new_err(format!(
                "group is not a valid SavedAgentGroupWire dict: {e}"
            ))
        })?;
    let result = py
        .allow_threads(|| {
            core_record_recent_dismissed_agent_group(
                &PathBuf::from(root),
                group,
                limit,
            )
        })
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// List recent dismissed-agent group summaries from the capped store.
#[pyfunction]
#[pyo3(name = "list_recent_dismissed_agent_groups", signature = (root, limit = 10))]
fn py_list_recent_dismissed_agent_groups<'py>(
    py: Python<'py>,
    root: &str,
    limit: i64,
) -> PyResult<PyObject> {
    let result = py.allow_threads(|| {
        core_list_recent_dismissed_agent_groups(&PathBuf::from(root), limit)
    });
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Load one recent dismissed-agent group, returning None when absent/corrupt.
#[pyfunction]
#[pyo3(name = "load_recent_dismissed_agent_group")]
fn py_load_recent_dismissed_agent_group<'py>(
    py: Python<'py>,
    root: &str,
    group_id: &str,
) -> PyResult<PyObject> {
    let result = py
        .allow_threads(|| {
            core_load_recent_dismissed_agent_group(
                &PathBuf::from(root),
                group_id,
            )
        })
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Mark one recent dismissed-agent group revived.
#[pyfunction]
#[pyo3(name = "mark_recent_dismissed_agent_group_revived")]
fn py_mark_recent_dismissed_agent_group_revived<'py>(
    py: Python<'py>,
    root: &str,
    group_id: &str,
    revived_at: &str,
) -> PyResult<PyObject> {
    let result = py
        .allow_threads(|| {
            core_mark_recent_dismissed_agent_group_revived(
                &PathBuf::from(root),
                group_id,
                revived_at,
            )
        })
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Plan agent cleanup without executing side effects.
///
/// `targets` is a list of `AgentCleanupTargetWire`-shape dicts gathered by
/// the host. `request` is an `AgentCleanupRequestWire`-shape dict choosing
/// the scope and mode. The returned dict is an `AgentCleanupPlanWire` whose
/// kill/dismiss lists can be previewed or executed by Python.
#[pyfunction]
#[pyo3(name = "agent_cleanup_wire_schema_version")]
fn py_agent_cleanup_wire_schema_version() -> u32 {
    sase_core::AGENT_CLEANUP_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "force_reuse_stop_barrier_wire_schema_version")]
fn py_force_reuse_stop_barrier_wire_schema_version() -> u32 {
    sase_core::FORCE_REUSE_STOP_BARRIER_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "decide_force_reuse_stop_barrier")]
fn py_decide_force_reuse_stop_barrier<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request_value = py_to_json_value(request.as_any())?;
    let req: ForceReuseStopBarrierRequestWire =
        serde_json::from_value(request_value).map_err(|e| {
            PyValueError::new_err(format!(
            "request is not a valid ForceReuseStopBarrierRequestWire dict: {e}"
        ))
        })?;
    let decision = core_decide_force_reuse_stop_barrier(&req)
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&decision).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

#[pyfunction]
#[pyo3(name = "plan_agent_cleanup")]
fn py_plan_agent_cleanup<'py>(
    py: Python<'py>,
    targets: &Bound<'py, PyList>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let mut wire_targets: Vec<AgentCleanupTargetWire> =
        Vec::with_capacity(targets.len());
    for (idx, item) in targets.iter().enumerate() {
        let json = py_to_json_value(&item)?;
        let target: AgentCleanupTargetWire =
            serde_json::from_value(json).map_err(|e| {
                PyValueError::new_err(format!(
                    "targets[{idx}] is not a valid AgentCleanupTargetWire dict: {e}"
                ))
            })?;
        wire_targets.push(target);
    }

    let request_value = py_to_json_value(request.as_any())?;
    let req: AgentCleanupRequestWire =
        cleanup_request_from_json_value(&request_value).map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentCleanupRequestWire dict: {e}"
            ))
        })?;
    let plan = core_plan_agent_cleanup(&wire_targets, &req)
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&plan).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

#[pyfunction]
#[pyo3(name = "agent_ownership_batch_wire_schema_version")]
fn py_agent_ownership_batch_wire_schema_version() -> u32 {
    sase_core::AGENT_OWNERSHIP_BATCH_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "plan_agent_ownership_batch")]
fn py_plan_agent_ownership_batch<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request_value = py_to_json_value(request.as_any())?;
    let req = agent_ownership_batch_request_from_json_value(&request_value)
        .map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid AgentOwnershipBatchRequestWire dict: {e}"
            ))
        })?;
    let plan = core_plan_agent_ownership_batch(&req)
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    let value = serde_json::to_value(&plan).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Save dismissed agent identities to the host-provided index file.
#[pyfunction]
#[pyo3(name = "save_dismissed_agents_index")]
fn py_save_dismissed_agents_index(
    path: &str,
    identities: &Bound<'_, PyList>,
) -> PyResult<()> {
    let mut wire_identities: Vec<AgentCleanupIdentityWire> =
        Vec::with_capacity(identities.len());
    for (idx, item) in identities.iter().enumerate() {
        let json = py_to_json_value(&item)?;
        let identity: AgentCleanupIdentityWire =
            serde_json::from_value(json).map_err(|e| {
                PyValueError::new_err(format!(
                    "identities[{idx}] is not a valid AgentCleanupIdentityWire dict: {e}"
                ))
            })?;
        wire_identities.push(identity);
    }
    core_save_dismissed_agents_index(&PathBuf::from(path), &wire_identities)
        .map_err(PyValueError::new_err)
}

/// Atomically add and remove dismissed agent identities under a file lock.
///
/// Returns the merged identity list written to the host-provided index file.
#[pyfunction]
#[pyo3(name = "update_dismissed_agents_index")]
fn py_update_dismissed_agents_index<'py>(
    py: Python<'py>,
    path: &str,
    additions: &Bound<'_, PyList>,
    removals: &Bound<'_, PyList>,
) -> PyResult<PyObject> {
    fn wire_identities(
        items: &Bound<'_, PyList>,
        arg: &str,
    ) -> PyResult<Vec<AgentCleanupIdentityWire>> {
        let mut wire_identities: Vec<AgentCleanupIdentityWire> =
            Vec::with_capacity(items.len());
        for (idx, item) in items.iter().enumerate() {
            let json = py_to_json_value(&item)?;
            let identity: AgentCleanupIdentityWire =
                serde_json::from_value(json).map_err(|e| {
                    PyValueError::new_err(format!(
                        "{arg}[{idx}] is not a valid AgentCleanupIdentityWire dict: {e}"
                    ))
                })?;
            wire_identities.push(identity);
        }
        Ok(wire_identities)
    }
    let wire_additions = wire_identities(additions, "additions")?;
    let wire_removals = wire_identities(removals, "removals")?;
    let merged = py
        .allow_threads(|| {
            core_update_dismissed_agents_index(
                &PathBuf::from(path),
                &wire_additions,
                &wire_removals,
            )
        })
        .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&merged).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Write one dismissed-agent bundle using the sharded bundle layout.
#[pyfunction]
#[pyo3(name = "save_dismissed_bundle")]
fn py_save_dismissed_bundle<'py>(
    py: Python<'py>,
    bundle_root: &str,
    bundle: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let json = py_to_json_value(bundle.as_any())?;
    let result =
        core_save_dismissed_bundle_json(&PathBuf::from(bundle_root), &json)
            .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Delete loader marker files from an agent artifacts directory.
#[pyfunction]
#[pyo3(name = "delete_agent_artifacts")]
fn py_delete_agent_artifacts<'py>(
    py: Python<'py>,
    artifacts_dir: &str,
) -> PyResult<PyObject> {
    let result =
        core_delete_agent_artifact_markers(&PathBuf::from(artifacts_dir))
            .map_err(PyValueError::new_err)?;
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Return project-file text after releasing one RUNNING workspace claim.
#[pyfunction]
#[pyo3(name = "release_workspace_from_content", signature = (content, workspace_num, workflow = None, cl_name = None))]
fn py_release_workspace_from_content<'py>(
    py: Python<'py>,
    content: &str,
    workspace_num: i64,
    workflow: Option<&str>,
    cl_name: Option<&str>,
) -> PyResult<PyObject> {
    let result = core_release_workspace_from_content(
        content,
        workspace_num,
        workflow,
        cl_name,
    );
    let value = serde_json::to_value(&result).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Mark hook status lines for killed running-agent suffixes.
#[pyfunction]
#[pyo3(name = "mark_hook_agents_as_killed")]
fn py_mark_hook_agents_as_killed<'py>(
    py: Python<'py>,
    hooks: &Bound<'py, PyList>,
    suffixes: &Bound<'py, PyList>,
) -> PyResult<PyObject> {
    let wire_hooks = hooks_from_py(hooks)?;
    let suffixes = strings_from_py_list(suffixes, "suffixes")?;
    let result = core_mark_hook_agents_as_killed(&wire_hooks, &suffixes);
    json_value_to_py(
        py,
        &serde_json::to_value(result).map_err(|e| {
            PyValueError::new_err(format!("internal serialize error: {e}"))
        })?,
    )
}

/// Mark mentor status lines for killed running-agent suffixes.
#[pyfunction]
#[pyo3(name = "mark_mentor_agents_as_killed")]
fn py_mark_mentor_agents_as_killed<'py>(
    py: Python<'py>,
    mentors: &Bound<'py, PyList>,
    suffixes: &Bound<'py, PyList>,
) -> PyResult<PyObject> {
    let wire_mentors = mentors_from_py(mentors)?;
    let suffixes = strings_from_py_list(suffixes, "suffixes")?;
    let result = core_mark_mentor_agents_as_killed(&wire_mentors, &suffixes);
    json_value_to_py(
        py,
        &serde_json::to_value(result).map_err(|e| {
            PyValueError::new_err(format!("internal serialize error: {e}"))
        })?,
    )
}

/// Mark comment entries for killed running-agent suffixes.
#[pyfunction]
#[pyo3(name = "mark_comment_agents_as_killed")]
fn py_mark_comment_agents_as_killed<'py>(
    py: Python<'py>,
    comments: &Bound<'py, PyList>,
    suffixes: &Bound<'py, PyList>,
) -> PyResult<PyObject> {
    let wire_comments = comments_from_py(comments)?;
    let suffixes = strings_from_py_list(suffixes, "suffixes")?;
    let result = core_mark_comment_agents_as_killed(&wire_comments, &suffixes);
    json_value_to_py(
        py,
        &serde_json::to_value(result).map_err(|e| {
            PyValueError::new_err(format!("internal serialize error: {e}"))
        })?,
    )
}

/// Plan byte-bounded filesystem batches for full agent publication.
#[pyfunction]
#[pyo3(name = "plan_agent_publication_batches")]
fn py_plan_agent_publication_batches<'py>(
    py: Python<'py>,
    records: &Bound<'_, PyList>,
    budget_bytes: u64,
) -> PyResult<PyObject> {
    let records =
        serde_json::from_value::<Vec<AgentPublicationPathRecordWire>>(
            py_to_json_value(records.as_any())?,
        )
        .map_err(|error| {
            PyValueError::new_err(format!(
                "records are not valid AgentPublicationPathRecordWire dicts: {error}"
            ))
        })?;
    let plan = core_plan_agent_publication_batches(&records, budget_bytes)
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &plan)
}

fn agent_artifact_run_retention_error_to_pyerr(
    error: AgentArtifactRunRetentionError,
) -> PyErr {
    PyValueError::new_err(error.to_string())
}

/// Return the agent-artifact run-retention wire's schema version.
#[pyfunction]
#[pyo3(name = "agent_artifact_run_retention_wire_schema_version")]
fn py_agent_artifact_run_retention_wire_schema_version() -> u32 {
    AGENT_ARTIFACT_RUN_RETENTION_WIRE_SCHEMA_VERSION
}

/// Preview or apply ACE-run artifact-directory retention and the bottom-up
/// empty-shard walk in one owner call.
#[pyfunction]
#[pyo3(name = "apply_agent_artifact_run_retention")]
fn py_apply_agent_artifact_run_retention<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: AgentArtifactRunRetentionRequestWire = serde_json::from_value(
        py_to_json_value(request.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid AgentArtifactRunRetentionRequestWire dict: {error}"
        ))
    })?;
    let outcome =
        py.allow_threads(|| core_apply_agent_artifact_run_retention(&request));
    proc_store_result_to_py(
        py,
        &outcome.map_err(agent_artifact_run_retention_error_to_pyerr)?,
    )
}

fn agent_artifact_run_trash_error_to_pyerr(
    error: AgentArtifactRunTrashError,
) -> PyErr {
    PyValueError::new_err(error.to_string())
}

/// Return the ACE-run trash wire schema version.
#[pyfunction]
#[pyo3(name = "agent_artifact_run_trash_wire_schema_version")]
fn py_agent_artifact_run_trash_wire_schema_version() -> u32 {
    core_agent_artifact_run_trash_wire_schema_version()
}

/// Quarantine reviewed ACE-run directories into the journaled trash.
#[pyfunction]
#[pyo3(name = "quarantine_agent_artifact_runs")]
fn py_quarantine_agent_artifact_runs<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: AgentArtifactRunTrashQuarantineRequestWire =
        serde_json::from_value(py_to_json_value(request.as_any())?)
            .map_err(|error| {
                PyValueError::new_err(format!(
                    "request is not a valid AgentArtifactRunTrashQuarantineRequestWire dict: {error}"
                ))
            })?;
    let result =
        py.allow_threads(|| core_quarantine_agent_artifact_runs(&request));
    serialize_to_py(
        py,
        &result.map_err(agent_artifact_run_trash_error_to_pyerr)?,
    )
}

/// List journaled and orphaned ACE-run trash entries.
#[pyfunction]
#[pyo3(name = "list_agent_artifact_run_trash")]
fn py_list_agent_artifact_run_trash<'py>(
    py: Python<'py>,
    trash_root: &str,
) -> PyResult<PyObject> {
    let result =
        py.allow_threads(|| core_list_agent_artifact_run_trash(trash_root));
    serialize_to_py(
        py,
        &result.map_err(agent_artifact_run_trash_error_to_pyerr)?,
    )
}

/// Restore an ACE-run trash batch or a selected set of its original paths.
#[pyfunction]
#[pyo3(name = "restore_agent_artifact_run_trash")]
fn py_restore_agent_artifact_run_trash<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: AgentArtifactRunTrashRestoreRequestWire =
        serde_json::from_value(py_to_json_value(request.as_any())?)
            .map_err(|error| {
                PyValueError::new_err(format!(
                    "request is not a valid AgentArtifactRunTrashRestoreRequestWire dict: {error}"
                ))
            })?;
    let result =
        py.allow_threads(|| core_restore_agent_artifact_run_trash(&request));
    serialize_to_py(
        py,
        &result.map_err(agent_artifact_run_trash_error_to_pyerr)?,
    )
}

/// Protection-verify and permanently purge expired ACE-run trash batches.
#[pyfunction]
#[pyo3(name = "purge_agent_artifact_run_trash")]
fn py_purge_agent_artifact_run_trash<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: AgentArtifactRunTrashPurgeRequestWire =
        serde_json::from_value(py_to_json_value(request.as_any())?)
            .map_err(|error| {
                PyValueError::new_err(format!(
                    "request is not a valid AgentArtifactRunTrashPurgeRequestWire dict: {error}"
                ))
            })?;
    let result =
        py.allow_threads(|| core_purge_agent_artifact_run_trash(&request));
    serialize_to_py(
        py,
        &result.map_err(agent_artifact_run_trash_error_to_pyerr)?,
    )
}

use sase_core::agent_archive::store::ArchiveStoreError;
use sase_core::agent_archive::store::{
    delete_bundle_summaries_for_suffixes as core_delete_bundle_summaries_for_suffixes,
    index_signature as core_dismissed_bundle_index_signature,
    lookup_named_dismissed_bundle as core_lookup_named_dismissed_bundle,
    query_bundle_paths_by_suffixes as core_query_bundle_paths_by_suffixes,
    query_summaries as core_query_dismissed_bundle_summaries,
    query_summary_identities as core_query_summary_identities,
    rebuild_index as core_rebuild_dismissed_bundle_index,
    rebuild_progress as core_dismissed_bundle_index_progress,
    set_visibility_for_suffixes as core_set_visibility_for_suffixes,
    upsert_bundle_summary as core_upsert_bundle_summary,
};
use sase_core::agent_archive::DismissedBundleIndexQueryWire;

fn store_error_to_pyerr(error: ArchiveStoreError) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

/// Insert or update one dismissed-bundle summary row from its bundle JSON.
#[pyfunction]
#[pyo3(name = "upsert_dismissed_bundle_summary")]
fn py_upsert_dismissed_bundle_summary(
    py: Python<'_>,
    root: &str,
    bundle_path: &str,
    bundle_json: &str,
) -> PyResult<bool> {
    let bundle: serde_json::Value =
        serde_json::from_str(bundle_json).map_err(|e| {
            PyValueError::new_err(format!("bundle_json is not valid JSON: {e}"))
        })?;
    if !bundle.is_object() {
        return Err(PyValueError::new_err("bundle_json must be a JSON object"));
    }
    py.allow_threads(|| {
        core_upsert_bundle_summary(
            &PathBuf::from(root),
            &PathBuf::from(bundle_path),
            &bundle,
        )
    })
    .map_err(store_error_to_pyerr)?;
    Ok(true)
}

/// Delete all dismissed-bundle summary rows for the given raw suffixes.
#[pyfunction]
#[pyo3(name = "delete_dismissed_bundle_summaries_for_suffixes")]
fn py_delete_dismissed_bundle_summaries_for_suffixes(
    py: Python<'_>,
    root: &str,
    suffixes: Vec<String>,
) -> PyResult<bool> {
    py.allow_threads(|| {
        core_delete_bundle_summaries_for_suffixes(
            &PathBuf::from(root),
            &suffixes,
        )
    })
    .map_err(store_error_to_pyerr)?;
    Ok(true)
}

/// Query dismissed-bundle summaries, returning None when unusable.
#[pyfunction]
#[pyo3(name = "query_dismissed_bundle_summaries")]
fn py_query_dismissed_bundle_summaries<'py>(
    py: Python<'py>,
    root: &str,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: DismissedBundleIndexQueryWire = serde_json::from_value(value)
        .map_err(|e| {
            PyValueError::new_err(format!(
                "request is not a valid DismissedBundleIndexQueryWire dict: {e}"
            ))
        })?;
    let result = py
        .allow_threads(|| {
            core_query_dismissed_bundle_summaries(&PathBuf::from(root), request)
        })
        .map_err(store_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

/// Resolve one exact agent/workflow name through the bounded bundle lookup.
#[pyfunction]
#[pyo3(
    name = "lookup_named_dismissed_bundle",
    signature = (root, name, budget = 200)
)]
fn py_lookup_named_dismissed_bundle<'py>(
    py: Python<'py>,
    root: &str,
    name: &str,
    budget: u64,
) -> PyResult<PyObject> {
    let result = py.allow_threads(|| {
        core_lookup_named_dismissed_bundle(&PathBuf::from(root), name, budget)
    });
    serialize_to_py(py, &result)
}

/// Return indexed bundle paths for suffixes, or None when unusable.
#[pyfunction]
#[pyo3(name = "query_dismissed_bundle_paths_by_suffixes")]
fn py_query_dismissed_bundle_paths_by_suffixes<'py>(
    py: Python<'py>,
    root: &str,
    suffixes: Vec<String>,
) -> PyResult<PyObject> {
    let result = py
        .allow_threads(|| {
            core_query_bundle_paths_by_suffixes(&PathBuf::from(root), suffixes)
        })
        .map_err(store_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

/// Set local visibility for all indexed rows matching suffixes.
#[pyfunction]
#[pyo3(
    name = "set_dismissed_bundle_visibility_for_suffixes",
    signature = (root, suffixes, visibility, revived_at = None, dismissed_at = None, pinned_at = None)
)]
fn py_set_dismissed_bundle_visibility_for_suffixes(
    py: Python<'_>,
    root: &str,
    suffixes: Vec<String>,
    visibility: &str,
    revived_at: Option<&str>,
    dismissed_at: Option<&str>,
    pinned_at: Option<&str>,
) -> PyResult<i64> {
    py.allow_threads(|| {
        core_set_visibility_for_suffixes(
            &PathBuf::from(root),
            &suffixes,
            visibility,
            revived_at,
            dismissed_at,
            pinned_at,
        )
    })
    .map_err(store_error_to_pyerr)
}

/// Return distinct hidden summary identities, or None when unusable.
#[pyfunction]
#[pyo3(name = "query_dismissed_bundle_summary_identities")]
fn py_query_dismissed_bundle_summary_identities<'py>(
    py: Python<'py>,
    root: &str,
) -> PyResult<PyObject> {
    let result = py
        .allow_threads(|| core_query_summary_identities(&PathBuf::from(root)))
        .map_err(store_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

/// Return the cheap index signature, or None when unusable.
#[pyfunction]
#[pyo3(name = "dismissed_bundle_index_signature")]
fn py_dismissed_bundle_index_signature<'py>(
    py: Python<'py>,
    root: &str,
) -> PyResult<PyObject> {
    let result = py.allow_threads(|| {
        core_dismissed_bundle_index_signature(&PathBuf::from(root))
    });
    serialize_to_py(py, &result)
}

/// Rebuild the index from bundle files, quarantining corruption first.
#[pyfunction]
#[pyo3(name = "rebuild_dismissed_bundle_index")]
fn py_rebuild_dismissed_bundle_index<'py>(
    py: Python<'py>,
    root: &str,
) -> PyResult<PyObject> {
    let result = py
        .allow_threads(|| {
            core_rebuild_dismissed_bundle_index(&PathBuf::from(root))
        })
        .map_err(store_error_to_pyerr)?;
    serialize_to_py(py, &result)
}

/// Cheap in-process view of an active rebuild, without touching SQLite.
#[pyfunction]
#[pyo3(name = "dismissed_bundle_index_progress")]
fn py_dismissed_bundle_index_progress<'py>(
    py: Python<'py>,
    root: &str,
) -> PyResult<PyObject> {
    let result = core_dismissed_bundle_index_progress(&PathBuf::from(root));
    serialize_to_py(py, &result)
}

pub(crate) fn register_agent_custody(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(
        py_replace_agent_artifact_index_dismissed_agents,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_status_bucket_for_status, m)?)?;
    m.add_function(wrap_pyfunction!(py_aggregate_agent_group_status, m)?)?;
    m.add_function(wrap_pyfunction!(py_query_agent_archive, m)?)?;
    m.add_function(wrap_pyfunction!(py_agent_archive_facet_counts, m)?)?;
    m.add_class::<PyAgentArchiveCorpusHandle>()?;
    m.add_function(wrap_pyfunction!(py_compile_agent_archive_corpus, m)?)?;
    m.add_function(wrap_pyfunction!(py_summarize_agent_archive_corpus, m)?)?;
    m.add_function(wrap_pyfunction!(py_rows_agent_archive_corpus, m)?)?;
    m.add_function(wrap_pyfunction!(py_lookup_agent_archive_corpus, m)?)?;
    m.add_function(wrap_pyfunction!(py_count_agent_archive_corpus, m)?)?;
    m.add_function(wrap_pyfunction!(py_validate_agent_archive_key, m)?)?;
    m.add_function(wrap_pyfunction!(py_validate_agent_archive_visibility, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_validate_agent_archive_capabilities,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_mark_agent_archive_bundles_revived,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_verify_agent_archive_index, m)?)?;
    m.add_function(wrap_pyfunction!(py_upsert_dismissed_bundle_summary, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_delete_dismissed_bundle_summaries_for_suffixes,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_query_dismissed_bundle_summaries, m)?)?;
    m.add_function(wrap_pyfunction!(py_lookup_named_dismissed_bundle, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_query_dismissed_bundle_paths_by_suffixes,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_set_dismissed_bundle_visibility_for_suffixes,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_query_dismissed_bundle_summary_identities,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_dismissed_bundle_index_signature, m)?)?;
    m.add_function(wrap_pyfunction!(py_rebuild_dismissed_bundle_index, m)?)?;
    m.add_function(wrap_pyfunction!(py_dismissed_bundle_index_progress, m)?)?;
    m.add_function(wrap_pyfunction!(py_save_dismissed_agent_group, m)?)?;
    m.add_function(wrap_pyfunction!(py_list_dismissed_agent_groups, m)?)?;
    m.add_function(wrap_pyfunction!(py_load_dismissed_agent_group, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_mark_dismissed_agent_group_revived,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_delete_dismissed_agent_group, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_record_recent_dismissed_agent_group,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_list_recent_dismissed_agent_groups,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_load_recent_dismissed_agent_group, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_mark_recent_dismissed_agent_group_revived,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_agent_cleanup_wire_schema_version, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_force_reuse_stop_barrier_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_decide_force_reuse_stop_barrier, m)?)?;
    m.add_function(wrap_pyfunction!(py_plan_agent_cleanup, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_agent_ownership_batch_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_plan_agent_ownership_batch, m)?)?;
    m.add_function(wrap_pyfunction!(py_save_dismissed_agents_index, m)?)?;
    m.add_function(wrap_pyfunction!(py_update_dismissed_agents_index, m)?)?;
    m.add_function(wrap_pyfunction!(py_save_dismissed_bundle, m)?)?;
    m.add_function(wrap_pyfunction!(py_delete_agent_artifacts, m)?)?;
    m.add_function(wrap_pyfunction!(py_release_workspace_from_content, m)?)?;
    m.add_function(wrap_pyfunction!(py_mark_hook_agents_as_killed, m)?)?;
    m.add_function(wrap_pyfunction!(py_mark_mentor_agents_as_killed, m)?)?;
    m.add_function(wrap_pyfunction!(py_mark_comment_agents_as_killed, m)?)?;
    m.add_function(wrap_pyfunction!(py_plan_agent_publication_batches, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_agent_artifact_run_retention_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_apply_agent_artifact_run_retention,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_agent_artifact_run_trash_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_quarantine_agent_artifact_runs, m)?)?;
    m.add_function(wrap_pyfunction!(py_list_agent_artifact_run_trash, m)?)?;
    m.add_function(wrap_pyfunction!(py_restore_agent_artifact_run_trash, m)?)?;
    m.add_function(wrap_pyfunction!(py_purge_agent_artifact_run_trash, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
