use crate::json_bridge::serialize_to_py;
use crate::prelude::*;

use sase_core::provider_usage::{
    prune_provider_usage_history as core_prune_provider_usage_history,
    query_provider_usage_stats as core_query_provider_usage_stats,
    ProviderUsageStatsError, ProviderUsageStatsQueryRequestWire,
    DEFAULT_USAGE_HISTORY_DAYS, PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION,
};

use super::{
    effort_override_now, provider_priority_dict_from_py,
    provider_usage_store_error_to_pyerr,
};

fn provider_usage_stats_error_to_pyerr(err: ProviderUsageStatsError) -> PyErr {
    let message = err.to_string();
    match err {
        ProviderUsageStatsError::Validation(_) => {
            PyValueError::new_err(message)
        }
        ProviderUsageStatsError::Store(store_err) => {
            provider_usage_store_error_to_pyerr(store_err)
        }
        ProviderUsageStatsError::UnsupportedHistorySchema { .. }
        | ProviderUsageStatsError::Sqlite(_) => {
            PyRuntimeError::new_err(message)
        }
    }
}

#[pyfunction]
#[pyo3(name = "provider_usage_stats_wire_schema_version")]
pub(super) fn py_provider_usage_stats_wire_schema_version() -> u32 {
    PROVIDER_USAGE_STATS_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "provider_usage_stats_query")]
pub(super) fn py_provider_usage_stats_query<'py>(
    py: Python<'py>,
    sase_home: &str,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request: ProviderUsageStatsQueryRequestWire =
        provider_priority_dict_from_py(request.as_any(), "request")?;
    let home = PathBuf::from(sase_home);
    let response = py
        .allow_threads(|| core_query_provider_usage_stats(&home, request))
        .map_err(provider_usage_stats_error_to_pyerr)?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(
    name = "provider_usage_history_prune",
    signature = (sase_home, retention_days = DEFAULT_USAGE_HISTORY_DAYS, now = None)
)]
pub(super) fn py_provider_usage_history_prune(
    py: Python<'_>,
    sase_home: &str,
    retention_days: u32,
    now: Option<f64>,
) -> PyResult<()> {
    let now = effort_override_now(now)?;
    if !now.is_finite() || now <= 0.0 {
        return Err(PyValueError::new_err(
            "current timestamp must be finite and positive",
        ));
    }
    let home = PathBuf::from(sase_home);
    py.allow_threads(|| {
        core_prune_provider_usage_history(&home, retention_days, now)
    })
    .map_err(PyRuntimeError::new_err)
}

pub(super) fn register_usage_stats(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(
        py_provider_usage_stats_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_provider_usage_stats_query, m)?)?;
    m.add_function(wrap_pyfunction!(py_provider_usage_history_prune, m)?)?;
    Ok(())
}
