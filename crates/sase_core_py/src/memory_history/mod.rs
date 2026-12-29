//! Memory-history bindings: snapshot sync and queries over git alone.

use crate::prelude::*;

use crate::json_bridge::{py_to_json_value, serialize_to_py};

use pyo3::wrap_pyfunction;

use sase_core::audit_query::AuditQueryError;
use sase_core::memory_history::{
    memory_history_wire_schema_version as core_wire_version,
    query_compare as core_compare, query_feed as core_feed,
    query_mark_reviewed as core_mark_reviewed, query_resolve as core_resolve,
    query_review_state as core_review_state, query_subjects as core_subjects,
    query_sync as core_sync, query_timeline as core_timeline,
    query_version as core_version, MemoryHistoryCompareRequestWire,
    MemoryHistoryFeedRequestWire, MemoryHistoryMarkReviewedRequestWire,
    MemoryHistoryResolveRequestWire, MemoryHistoryReviewStateRequestWire,
    MemoryHistorySubjectsRequestWire, MemoryHistorySyncRequestWire,
    MemoryHistoryTimelineRequestWire, MemoryHistoryVersionRequestWire,
};
use sase_core::memory_target_reads::{
    memory_read_owner as core_memory_read_owner, query_memory_target_reads,
    MemoryTargetReadsRequestWire,
};

/// Return the memory-history wire schema version. No git runs.
#[pyfunction]
#[pyo3(name = "memory_history_wire_schema_version")]
fn py_memory_history_wire_schema_version() -> u32 {
    core_wire_version()
}

fn parse_request<T>(request: &Bound<'_, PyDict>, label: &str) -> PyResult<T>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_value(py_to_json_value(request.as_any())?).map_err(
        |error| {
            PyValueError::new_err(format!(
                "request is not a valid {label} dict: {error}"
            ))
        },
    )
}

fn core_error_to_pyerr(
    error: sase_core::memory_history::MemoryHistoryError,
) -> PyErr {
    PyValueError::new_err(error.to_string())
}

/// Sync one scope and return the sync record.
#[pyfunction]
#[pyo3(name = "memory_history_sync")]
fn py_memory_history_sync<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryHistorySyncRequestWire =
        parse_request(request, "MemoryHistorySyncRequestWire")?;
    let out = py
        .allow_threads(|| core_sync(&request))
        .map_err(core_error_to_pyerr)?;
    serialize_to_py(py, &out)
}

/// Sync one scope and list its subjects without version bodies.
#[pyfunction]
#[pyo3(name = "memory_history_subjects")]
fn py_memory_history_subjects<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryHistorySubjectsRequestWire =
        parse_request(request, "MemoryHistorySubjectsRequestWire")?;
    let out = py
        .allow_threads(|| core_subjects(&request))
        .map_err(core_error_to_pyerr)?;
    serialize_to_py(py, &out)
}

/// Resolve a selector to its subject, with the newest or as-of version.
#[pyfunction]
#[pyo3(name = "memory_history_resolve")]
fn py_memory_history_resolve<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryHistoryResolveRequestWire =
        parse_request(request, "MemoryHistoryResolveRequestWire")?;
    let out = py
        .allow_threads(|| core_resolve(&request))
        .map_err(core_error_to_pyerr)?;
    serialize_to_py(py, &out)
}

/// One subject's history with worktree pseudo-versions first.
#[pyfunction]
#[pyo3(name = "memory_history_timeline")]
fn py_memory_history_timeline<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryHistoryTimelineRequestWire =
        parse_request(request, "MemoryHistoryTimelineRequestWire")?;
    let out = py
        .allow_threads(|| core_timeline(&request))
        .map_err(core_error_to_pyerr)?;
    serialize_to_py(py, &out)
}

/// One version by ordinal, `~N`, SHA prefix, or `now`, plus its body.
#[pyfunction]
#[pyo3(name = "memory_history_version")]
fn py_memory_history_version<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryHistoryVersionRequestWire =
        parse_request(request, "MemoryHistoryVersionRequestWire")?;
    let out = py
        .allow_threads(|| core_version(&request))
        .map_err(core_error_to_pyerr)?;
    serialize_to_py(py, &out)
}

/// Compare two versions with both blobs fetched inside core.
#[pyfunction]
#[pyo3(name = "memory_history_compare")]
fn py_memory_history_compare<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryHistoryCompareRequestWire =
        parse_request(request, "MemoryHistoryCompareRequestWire")?;
    let out = py
        .allow_threads(|| core_compare(&request))
        .map_err(core_error_to_pyerr)?;
    serialize_to_py(py, &out)
}

/// Sync scopes and merge their changesets into one feed.
#[pyfunction]
#[pyo3(name = "memory_history_feed")]
fn py_memory_history_feed<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryHistoryFeedRequestWire =
        parse_request(request, "MemoryHistoryFeedRequestWire")?;
    let out = py
        .allow_threads(|| core_feed(&request))
        .map_err(core_error_to_pyerr)?;
    serialize_to_py(py, &out)
}

/// Review state (watermarks plus N-new counts) for scopes.
#[pyfunction]
#[pyo3(name = "memory_history_review_state")]
fn py_memory_history_review_state<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryHistoryReviewStateRequestWire =
        parse_request(request, "MemoryHistoryReviewStateRequestWire")?;
    let out = py
        .allow_threads(|| core_review_state(&request))
        .map_err(core_error_to_pyerr)?;
    serialize_to_py(py, &out)
}

/// Record one scope's review watermark through a commit.
#[pyfunction]
#[pyo3(name = "memory_history_mark_reviewed")]
fn py_memory_history_mark_reviewed<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryHistoryMarkReviewedRequestWire =
        parse_request(request, "MemoryHistoryMarkReviewedRequestWire")?;
    let out = py
        .allow_threads(|| core_mark_reviewed(&request))
        .map_err(core_error_to_pyerr)?;
    serialize_to_py(py, &out)
}

/// Query memory-read audit rows for ordered member selectors.
#[pyfunction]
#[pyo3(name = "memory_audit_query")]
fn py_memory_audit_query<'py>(
    py: Python<'py>,
    log_path: &str,
    query: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let query = serde_json::from_value::<
        sase_core::audit_query::MemoryAuditQueryWire,
    >(py_to_json_value(query.as_any())?)
    .map_err(|error| {
        PyValueError::new_err(format!(
            "query is not a valid MemoryAuditQueryWire dict: {error}"
        ))
    })?;
    let log_path = std::path::PathBuf::from(log_path);
    let result = py
        .allow_threads(|| {
            sase_core::audit_query::query_memory_audit(&log_path, &query)
        })
        .map_err(|error| match error {
            sase_core::audit_query::AuditQueryError::Io(error)
                if error.kind() == std::io::ErrorKind::NotFound =>
            {
                PyOSError::new_err(error.to_string())
            }
            sase_core::audit_query::AuditQueryError::Io(error) => {
                PyOSError::new_err(error.to_string())
            }
            sase_core::audit_query::AuditQueryError::InvalidWire(message) => {
                PyValueError::new_err(message)
            }
        })?;
    let value = serde_json::to_value(result).map_err(|error| {
        PyValueError::new_err(format!(
            "internal memory audit query serialize error: {error}"
        ))
    })?;
    serialize_to_py(py, &value)
}

/// Return every read of one project's memory, from every project's log, the
/// reads its own agents made elsewhere, and per-file summaries of both.
///
/// Rows follow the same wire as `memory_audit_query`, so its schema version
/// covers both.
#[pyfunction]
#[pyo3(name = "memory_target_reads_query")]
fn py_memory_target_reads_query<'py>(
    py: Python<'py>,
    projects_dir: &str,
    request: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let request: MemoryTargetReadsRequestWire =
        parse_request(request, "MemoryTargetReadsRequestWire")?;
    let projects_dir = std::path::PathBuf::from(projects_dir);
    let out = py
        .allow_threads(|| query_memory_target_reads(&projects_dir, &request))
        .map_err(|error| match error {
            AuditQueryError::Io(error) => PyOSError::new_err(error.to_string()),
            AuditQueryError::InvalidWire(message) => {
                PyValueError::new_err(message)
            }
        })?;
    serialize_to_py(py, &out)
}

/// Return the project key that owns one target of a memory read.
#[pyfunction]
#[pyo3(
    name = "memory_read_owner",
    signature = (log_key, target_project, target, scope_origin)
)]
fn py_memory_read_owner(
    log_key: &str,
    target_project: Option<&str>,
    target: &str,
    scope_origin: Vec<[String; 2]>,
) -> String {
    core_memory_read_owner(log_key, target_project, target, &scope_origin)
        .to_string()
}

/// Return the memory-audit query wire schema version.
#[pyfunction]
#[pyo3(name = "memory_audit_query_wire_schema_version")]
fn py_memory_audit_query_wire_schema_version() -> u64 {
    sase_core::audit_query::MEMORY_AUDIT_QUERY_WIRE_SCHEMA_VERSION
}

/// Query artifact-read audit rows for ordered member selectors.
#[pyfunction]
#[pyo3(name = "artifact_read_audit_query")]
fn py_artifact_read_audit_query<'py>(
    py: Python<'py>,
    log_path: &str,
    query: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let query =
        serde_json::from_value::<sase_core::audit_query::AuditQueryWire>(
            py_to_json_value(query.as_any())?,
        )
        .map_err(|error| {
            PyValueError::new_err(format!(
                "query is not a valid AuditQueryWire dict: {error}"
            ))
        })?;
    let log_path = std::path::PathBuf::from(log_path);
    let result = py
        .allow_threads(|| {
            sase_core::audit_query::query_artifact_read_audit(&log_path, &query)
        })
        .map_err(|error| match error {
            sase_core::audit_query::AuditQueryError::Io(error) => {
                PyOSError::new_err(error.to_string())
            }
            sase_core::audit_query::AuditQueryError::InvalidWire(message) => {
                PyValueError::new_err(message)
            }
        })?;
    let value = serde_json::to_value(result).map_err(|error| {
        PyValueError::new_err(format!(
            "internal artifact-read audit query serialize error: {error}"
        ))
    })?;
    serialize_to_py(py, &value)
}

/// Return the artifact-read audit query wire schema version.
#[pyfunction]
#[pyo3(name = "artifact_read_audit_query_wire_schema_version")]
fn py_artifact_read_audit_query_wire_schema_version() -> u64 {
    sase_core::audit_query::ARTIFACT_READ_AUDIT_QUERY_WIRE_SCHEMA_VERSION
}

pub(crate) fn register_memory_history(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(
        py_memory_history_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_memory_history_sync, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_history_subjects, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_history_resolve, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_history_timeline, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_history_version, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_history_compare, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_history_feed, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_history_review_state, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_history_mark_reviewed, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_audit_query, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_memory_audit_query_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_memory_target_reads_query, m)?)?;
    m.add_function(wrap_pyfunction!(py_memory_read_owner, m)?)?;
    m.add_function(wrap_pyfunction!(py_artifact_read_audit_query, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_artifact_read_audit_query_wire_schema_version,
        m
    )?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
