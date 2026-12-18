//! Editor completion bindings: snippets, placeholders, directives, and catalogs.

use crate::prelude::*;

use sase_core::editor::wire::{MacroAssistEntry, MacroInputHint};
use sase_core::editor::{
    extract_macro_argument_spans, extract_macro_argument_spans_with_catalog,
    model_shortcut_edit_with_mode, plan_model_alias_shortcut_edit_with_mode,
    CompletionAcceptModeWire,
};
use sase_core::macro_catalog::{
    resolve_macro_skill_definition, MacroCatalogLoadOptions,
    MacroCatalogResourcePaths, MacroSkillDefinitionRequestWire,
    MACRO_SKILL_DEFINITION_WIRE_SCHEMA_VERSION,
};

use crate::json_bridge::{json_value_to_py, py_to_json_value, serialize_to_py};
use serde::de::DeserializeOwned;

use pyo3::wrap_pyfunction;

/// Immutable native payload rows and fuzzy-match metadata.
#[pyclass(name = "AtReferenceInventory", module = "sase_core_rs", frozen)]
#[derive(Clone, Debug)]
struct PyAtReferenceInventory {
    payloads: sase_core::AtReferencePayloadIndex,
}

/// Immutable compiled glossary matcher catalog.
#[pyclass(name = "GlossaryCatalogHandle", module = "sase_core_rs", frozen)]
#[derive(Clone, Debug)]
struct PyGlossaryCatalogHandle {
    catalog: CoreCompiledGlossaryCatalog,
}

#[pymethods]
impl PyAtReferenceInventory {
    #[new]
    #[pyo3(signature = (*, payloads))]
    fn new(payloads: &Bound<'_, PyList>) -> PyResult<Self> {
        let payloads = serde_json::from_value::<
            Vec<sase_core::AtReferencePayloadRowWire>,
        >(py_to_json_value(payloads.as_any())?)
        .map_err(|error| {
            PyValueError::new_err(format!(
                "payloads are not valid AtReferencePayloadRowWire dicts: \
                     {error}"
            ))
        })?;
        Ok(Self {
            payloads: sase_core::AtReferencePayloadIndex::new(payloads),
        })
    }

    fn __len__(&self) -> usize {
        self.payloads.len()
    }
}

#[pymethods]
impl PyGlossaryCatalogHandle {
    fn __len__(&self) -> usize {
        self.catalog.len()
    }

    fn catalog(&self, py: Python<'_>) -> PyResult<PyObject> {
        glossary_to_py(py, self.catalog.catalog())
    }

    fn scan(&self, py: Python<'_>, text: &str) -> PyResult<PyObject> {
        glossary_to_py(py, &self.catalog.scan(text))
    }

    fn lookup(
        &self,
        py: Python<'_>,
        text: &str,
        line: u32,
        character: u32,
    ) -> PyResult<PyObject> {
        let span = self
            .catalog
            .lookup(text, sase_core::EditorPosition { line, character });
        glossary_to_py(py, &span)
    }
}

#[pyfunction]
#[pyo3(name = "compose_snippet_catalog")]
fn py_compose_snippet_catalog(
    py: Python<'_>,
    templates: BTreeMap<String, String>,
) -> PyResult<PyObject> {
    let composed = core_compose_snippet_catalog(&templates);
    let value = serde_json::to_value(composed).map_err(|error| {
        PyValueError::new_err(format!("internal serialize error: {error}"))
    })?;
    json_value_to_py(py, &value)
}

#[pyfunction]
#[pyo3(name = "validate_snippet_trigger")]
fn py_validate_snippet_trigger(
    py: Python<'_>,
    trigger: &str,
) -> PyResult<PyObject> {
    let validation = core_validate_snippet_trigger(trigger);
    let value = serde_json::to_value(validation).map_err(|error| {
        PyValueError::new_err(format!("internal serialize error: {error}"))
    })?;
    json_value_to_py(py, &value)
}

#[pyfunction]
#[pyo3(name = "snipstop_wire_schema_version")]
fn py_snipstop_wire_schema_version() -> u32 {
    sase_core::snipstop_bridge::SNIPSTOP_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "validate_snippet_trigger_for_mode")]
#[pyo3(signature = (trigger, match_mode = "word"))]
fn py_validate_snippet_trigger_for_mode(
    py: Python<'_>,
    trigger: &str,
    match_mode: &str,
) -> PyResult<PyObject> {
    let validation =
        sase_core::snipstop_bridge::validate_snippet_trigger_for_mode(
            trigger, match_mode,
        )
        .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &validation)
}

#[pyfunction]
#[pyo3(name = "resolve_snipstop_config_path")]
#[pyo3(signature = (explicit = None))]
fn py_resolve_snipstop_config_path(
    py: Python<'_>,
    explicit: Option<&str>,
) -> PyResult<PyObject> {
    let response =
        sase_core::snipstop_bridge::resolve_snipstop_config_path(explicit)
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(name = "resolve_snipstop_write_target")]
fn py_resolve_snipstop_write_target(
    py: Python<'_>,
    read_path: &str,
    use_chezmoi: bool,
) -> PyResult<PyObject> {
    let response = sase_core::snipstop_bridge::resolve_snipstop_write_target(
        read_path,
        use_chezmoi,
    )
    .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(name = "snipstop_content_digest")]
fn py_snipstop_content_digest(data: &Bound<'_, PyAny>) -> PyResult<String> {
    if let Ok(text) = data.extract::<String>() {
        return Ok(sase_core::snipstop_bridge::snipstop_content_digest(
            text.as_bytes(),
        ));
    }
    let bytes = data.downcast::<PyBytes>().map_err(|_| {
        PyValueError::new_err("content digest input must be str or bytes")
    })?;
    Ok(sase_core::snipstop_bridge::snipstop_content_digest(
        bytes.as_bytes(),
    ))
}

#[pyfunction]
#[pyo3(name = "load_snipstop_catalog")]
fn py_load_snipstop_catalog(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = decode_snipstop_request(request)?;
    let response = sase_core::snipstop_bridge::load_snipstop_catalog(&request)
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(name = "plan_snipstop_upsert")]
fn py_plan_snipstop_upsert(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = decode_snipstop_request(request)?;
    let response =
        sase_core::snipstop_bridge::plan_snipstop_upsert(&request)
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(name = "plan_snipstop_delete")]
fn py_plan_snipstop_delete(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = decode_snipstop_request(request)?;
    let response =
        sase_core::snipstop_bridge::plan_snipstop_delete(&request)
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(name = "plan_snipstop_move")]
fn py_plan_snipstop_move(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = decode_snipstop_request(request)?;
    let response = sase_core::snipstop_bridge::plan_snipstop_move(&request)
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(name = "apply_snipstop_upsert")]
fn py_apply_snipstop_upsert(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = decode_snipstop_request(request)?;
    let response = sase_core::snipstop_bridge::apply_snipstop_upsert(&request)
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(name = "apply_snipstop_delete")]
fn py_apply_snipstop_delete(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = decode_snipstop_request(request)?;
    let response = sase_core::snipstop_bridge::apply_snipstop_delete(&request)
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(name = "apply_snipstop_move")]
fn py_apply_snipstop_move(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = decode_snipstop_request(request)?;
    let response = sase_core::snipstop_bridge::apply_snipstop_move(&request)
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

#[pyfunction]
#[pyo3(name = "retry_snipstop_chezmoi_apply")]
fn py_retry_snipstop_chezmoi_apply(
    py: Python<'_>,
    target: &str,
) -> PyResult<PyObject> {
    sase_core::snipstop_bridge::retry_snipstop_chezmoi_apply(target)
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &serde_json::json!({ "applied": true }))
}

#[pyfunction]
#[pyo3(name = "render_snipstop_entry_yaml")]
#[pyo3(signature = (trigger, body, match_mode = "word", capitalize = None, description = None, direct_tab = None, entry_indent = 0))]
// This binding mirrors the flat public renderer signature; PyO3 counts `py` as an argument.
#[allow(clippy::too_many_arguments)]
fn py_render_snipstop_entry_yaml(
    py: Python<'_>,
    trigger: &str,
    body: &str,
    match_mode: &str,
    capitalize: Option<bool>,
    description: Option<String>,
    direct_tab: Option<bool>,
    entry_indent: usize,
) -> PyResult<PyObject> {
    let request = sase_core::snipstop_bridge::RenderEntryRequestWire {
        trigger: trigger.to_string(),
        body: body.to_string(),
        match_mode: match_mode.to_string(),
        capitalize,
        description,
        direct_tab,
        entry_indent,
    };
    let lines =
        sase_core::snipstop_bridge::render_snipstop_entry_yaml(&request)
            .map_err(|error| PyValueError::new_err(error.to_string()))?;
    serialize_to_py(py, &lines)
}

#[pyfunction]
#[pyo3(name = "snipstop_lookup_trigger")]
fn py_snipstop_lookup_trigger(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = decode_snipstop_request(request)?;
    let response =
        sase_core::snipstop_bridge::snipstop_lookup_trigger(&request)
            .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    serialize_to_py(py, &response)
}

fn decode_snipstop_request<T: DeserializeOwned>(
    request: &Bound<'_, PyDict>,
) -> PyResult<T> {
    serde_json::from_value(py_to_json_value(request.as_any())?).map_err(
        |error| {
            PyValueError::new_err(format!("invalid Snipstop request: {error}"))
        },
    )
}

#[pyfunction]
#[pyo3(name = "editor_snippet_catalog_wire_schema_version")]
fn py_editor_snippet_catalog_wire_schema_version() -> u32 {
    sase_core::EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "load_editor_snippet_catalog")]
#[pyo3(signature = (project = None, root_dir = None, accept_legacy_xprompt_names = true))]
fn py_load_editor_snippet_catalog(
    py: Python<'_>,
    project: Option<String>,
    root_dir: Option<String>,
    accept_legacy_xprompt_names: bool,
) -> PyResult<PyObject> {
    let request = EditorSnippetCatalogRequestWire {
        schema_version: sase_core::EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
        project,
    };
    let options = MacroCatalogLoadOptions::new(root_dir.map(PathBuf::from))
        .with_legacy_policy(accept_legacy_xprompt_names);
    let response = core_load_editor_snippet_catalog(&request, &options)
        .map_err(|error| PyRuntimeError::new_err(error.to_string()))?;
    let value = serde_json::to_value(response).map_err(|error| {
        PyValueError::new_err(format!("internal serialize error: {error}"))
    })?;
    json_value_to_py(py, &value)
}

fn default_py_accept_legacy() -> bool {
    true
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PyMacroCatalogOptions {
    #[serde(default)]
    root_dir: Option<PathBuf>,
    #[serde(default)]
    package_macros_dir: Option<PathBuf>,
    #[serde(default)]
    package_skills_dir: Option<PathBuf>,
    #[serde(default)]
    default_macros_dir: Option<PathBuf>,
    #[serde(default)]
    default_config_path: Option<PathBuf>,
    #[serde(default)]
    plugin_macro_dirs: Option<BTreeMap<String, PathBuf>>,
    #[serde(default)]
    plugin_skill_dirs: Option<BTreeMap<String, PathBuf>>,
    #[serde(default)]
    plugin_config_paths: Option<BTreeMap<String, PathBuf>>,
    #[serde(default = "default_py_accept_legacy")]
    accept_legacy_xprompt_names: bool,
}

impl Default for PyMacroCatalogOptions {
    fn default() -> Self {
        Self {
            root_dir: None,
            package_macros_dir: None,
            package_skills_dir: None,
            default_macros_dir: None,
            default_config_path: None,
            plugin_macro_dirs: None,
            plugin_skill_dirs: None,
            plugin_config_paths: None,
            accept_legacy_xprompt_names: true,
        }
    }
}

fn macro_catalog_options_from_py(
    options: Option<&Bound<'_, PyDict>>,
) -> PyResult<MacroCatalogLoadOptions> {
    let raw = match options {
        Some(options) => serde_json::from_value::<PyMacroCatalogOptions>(
            py_to_json_value(options.as_any())?,
        )
        .map_err(|error| {
            PyValueError::new_err(format!(
                "macro catalog options are invalid: {error}"
            ))
        })?,
        None => PyMacroCatalogOptions::default(),
    };
    let resource_paths = MacroCatalogResourcePaths {
        package_macros_dir: raw.package_macros_dir,
        package_skills_dir: raw.package_skills_dir,
        default_macros_dir: raw.default_macros_dir,
        default_config_path: raw.default_config_path,
        plugin_macro_dirs: raw.plugin_macro_dirs.unwrap_or_default(),
        plugin_skill_dirs: raw.plugin_skill_dirs.unwrap_or_default(),
        plugin_config_paths: raw.plugin_config_paths.unwrap_or_default(),
    };
    Ok(MacroCatalogLoadOptions::new(raw.root_dir)
        .with_resource_paths(resource_paths)
        .with_legacy_policy(raw.accept_legacy_xprompt_names))
}

#[pyfunction]
#[pyo3(name = "resolve_macro_skill_definition")]
#[pyo3(signature = (request, options = None))]
fn py_resolve_macro_skill_definition<'py>(
    py: Python<'py>,
    request: &Bound<'py, PyDict>,
    options: Option<&Bound<'py, PyDict>>,
) -> PyResult<PyObject> {
    let request: MacroSkillDefinitionRequestWire =
        serde_json::from_value(py_to_json_value(request.as_any())?).map_err(
            |error| {
                PyValueError::new_err(format!(
                    "request is not a valid MacroSkillDefinitionRequestWire dict: {error}"
                ))
            },
        )?;
    let options = macro_catalog_options_from_py(options)?;
    let resolution = resolve_macro_skill_definition(&request, &options);
    let value = serde_json::to_value(resolution).map_err(|error| {
        PyValueError::new_err(format!("internal serialize error: {error}"))
    })?;
    json_value_to_py(py, &value)
}

#[pyfunction]
#[pyo3(name = "macro_skill_definition_wire_schema_version")]
fn py_macro_skill_definition_wire_schema_version() -> u64 {
    MACRO_SKILL_DEFINITION_WIRE_SCHEMA_VERSION
}

#[pyfunction]
#[pyo3(name = "filter_model_completion_entries")]
fn py_filter_model_completion_entries(
    py: Python<'_>,
    entries: &Bound<'_, PyList>,
    partial: &str,
) -> PyResult<PyObject> {
    let entries = model_completion_entries_from_py_list(entries)?;
    let filtered = core_filter_model_completion_entries(&entries, partial);
    let value = serde_json::to_value(filtered).map_err(|error| {
        PyValueError::new_err(format!("internal serialize error: {error}"))
    })?;
    json_value_to_py(py, &value)
}

#[pyfunction]
#[pyo3(name = "model_shortcut_context")]
fn py_model_shortcut_context(
    py: Python<'_>,
    text: &str,
    position: &Bound<'_, PyAny>,
) -> PyResult<Option<PyObject>> {
    let position = editor_position_from_py(position)?;
    core_model_shortcut_context(text, position)
        .map(|context| serialize_to_py(py, &context))
        .transpose()
}

/// Plan accepting a `=alias`/`==model` row, or `None` when the row or the
/// shortcut is stale.
///
/// `mode` is `"replace"` (the row becomes the only model) or `"add"` (it
/// joins the current ones). The dict's `status` is `"applied"`,
/// `"already_present"`, or `"refused"`, with a `message` for the last two.
#[pyfunction]
#[pyo3(name = "model_shortcut_edit")]
#[pyo3(signature = (text, position, entries, selected_value, mode="replace"))]
fn py_model_shortcut_edit(
    py: Python<'_>,
    text: &str,
    position: &Bound<'_, PyAny>,
    entries: &Bound<'_, PyList>,
    selected_value: &str,
    mode: &str,
) -> PyResult<Option<PyObject>> {
    let position = editor_position_from_py(position)?;
    let entries = model_completion_entries_from_py_list(entries)?;
    let mode = accept_mode_from_py(mode)?;
    model_shortcut_edit_with_mode(
        text,
        position,
        &entries,
        selected_value,
        mode,
    )
    .map(|edit| serialize_to_py(py, &edit))
    .transpose()
}

/// Parse a completion accept mode, `"replace"` or `"add"`.
pub(crate) fn accept_mode_from_py(
    mode: &str,
) -> PyResult<CompletionAcceptModeWire> {
    serde_json::from_value(serde_json::Value::from(mode)).map_err(|_| {
        PyValueError::new_err(format!(
            "mode must be \"replace\" or \"add\", not {mode:?}"
        ))
    })
}

#[pyfunction]
#[pyo3(name = "argument_colon_to_parentheses_edit")]
fn py_argument_colon_to_parentheses_edit(
    py: Python<'_>,
    text: &str,
    position: &Bound<'_, PyAny>,
) -> PyResult<Option<PyObject>> {
    let position = editor_position_from_py(position)?;
    let document = sase_core::DocumentSnapshot::new(text);
    core_plan_argument_colon_to_parentheses_edit(&document, position)
        .map(|edit| serialize_to_py(py, &edit))
        .transpose()
}

#[pyfunction]
#[pyo3(name = "argument_double_colon_to_parentheses_edit")]
fn py_argument_double_colon_to_parentheses_edit(
    py: Python<'_>,
    text: &str,
    position: &Bound<'_, PyAny>,
) -> PyResult<Option<PyObject>> {
    let position = editor_position_from_py(position)?;
    let document = sase_core::DocumentSnapshot::new(text);
    core_plan_argument_double_colon_to_parentheses_edit(&document, position)
        .map(|edit| serialize_to_py(py, &edit))
        .transpose()
}

#[pyfunction]
#[pyo3(name = "argument_list_continuation_edit")]
fn py_argument_list_continuation_edit(
    py: Python<'_>,
    text: &str,
    position: &Bound<'_, PyAny>,
) -> PyResult<Option<PyObject>> {
    let position = editor_position_from_py(position)?;
    let document = sase_core::DocumentSnapshot::new(text);
    sase_core::editor::plan_argument_list_continuation_edit(&document, position)
        .map(|edit| serialize_to_py(py, &edit))
        .transpose()
}

#[pyfunction]
#[pyo3(name = "macro_completion_spacer_to_parentheses_edit")]
fn py_macro_completion_spacer_to_parentheses_edit(
    py: Python<'_>,
    text: &str,
    position: &Bound<'_, PyAny>,
    record: &Bound<'_, PyAny>,
) -> PyResult<Option<PyObject>> {
    let position = editor_position_from_py(position)?;
    let record: sase_core::MacroCompletionSpacerWire = serde_json::from_value(
        py_to_json_value(record.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "record is not a valid MacroCompletionSpacerWire dict: {error}"
        ))
    })?;
    let document = sase_core::DocumentSnapshot::new(text);
    core_plan_macro_completion_spacer_to_parentheses_edit(
        &document, position, &record,
    )
    .map(|edit| serialize_to_py(py, &edit))
    .transpose()
}

/// Filter a `%model:`-shaped catalog down to concrete model rows a
/// `==query` shortcut may expand to, in canonical catalog order.
#[pyfunction]
#[pyo3(name = "filter_explicit_model_shortcut_entries")]
fn py_filter_explicit_model_shortcut_entries(
    py: Python<'_>,
    entries: &Bound<'_, PyList>,
    query: &str,
) -> PyResult<PyObject> {
    let entries = model_completion_entries_from_py_list(entries)?;
    let filtered = core_filter_explicit_model_shortcut_entries(&entries, query);
    let value = serde_json::to_value(filtered).map_err(|error| {
        PyValueError::new_err(format!("internal serialize error: {error}"))
    })?;
    json_value_to_py(py, &value)
}

#[pyfunction]
#[pyo3(name = "model_alias_shortcut_context")]
fn py_model_alias_shortcut_context(
    py: Python<'_>,
    text: &str,
    position: &Bound<'_, PyAny>,
) -> PyResult<Option<PyObject>> {
    let position = editor_position_from_py(position)?;
    core_detect_model_alias_shortcut_context(text, position)
        .map(|context| serialize_to_py(py, &context))
        .transpose()
}

/// `model_shortcut_edit` for `=alias` rows only.
#[pyfunction]
#[pyo3(name = "model_alias_shortcut_edit")]
#[pyo3(signature = (text, position, entries, selected_alias, mode="replace"))]
fn py_model_alias_shortcut_edit(
    py: Python<'_>,
    text: &str,
    position: &Bound<'_, PyAny>,
    entries: &Bound<'_, PyList>,
    selected_alias: &str,
    mode: &str,
) -> PyResult<Option<PyObject>> {
    let position = editor_position_from_py(position)?;
    let entries = model_completion_entries_from_py_list(entries)?;
    let mode = accept_mode_from_py(mode)?;
    plan_model_alias_shortcut_edit_with_mode(
        text,
        position,
        &entries,
        selected_alias,
        mode,
    )
    .map(|edit| serialize_to_py(py, &edit))
    .transpose()
}

/// Filter a `%model:`-shaped catalog down to the effective alias rows a
/// `=query` shortcut may expand to, in canonical catalog order. ACE's equals
/// shortcut menu and `sase-xprompt-lsp`'s `=` completion both build their
/// candidate rows from this one binding so alias filtering never drifts
/// between the two frontends.
#[pyfunction]
#[pyo3(name = "filter_model_alias_shortcut_entries")]
fn py_filter_model_alias_shortcut_entries(
    py: Python<'_>,
    entries: &Bound<'_, PyList>,
    query: &str,
) -> PyResult<PyObject> {
    let entries = model_completion_entries_from_py_list(entries)?;
    let filtered = core_filter_model_alias_shortcut_entries(&entries, query);
    let value = serde_json::to_value(filtered).map_err(|error| {
        PyValueError::new_err(format!("internal serialize error: {error}"))
    })?;
    json_value_to_py(py, &value)
}

/// The nested snippet session engine's single entry point: apply one wire
/// event (`plan`, `expand`, `advance`, `retreat`, `apply_edit`, or `clear`)
/// to the current session state dict and return the new state plus
/// whatever the event resolved, as a plain `dict` with the keys `state`,
/// `cursor_offset`, `text`, and `tabstop_offsets` always present.
///
/// One binding rather than five keeps the wire surface and the
/// `schema_version` story small; `event["kind"]` selects the transition.
#[pyfunction]
#[pyo3(name = "apply_snippet_session_event")]
fn py_apply_snippet_session_event<'py>(
    py: Python<'py>,
    state: &Bound<'py, PyDict>,
    event: &Bound<'py, PyDict>,
) -> PyResult<PyObject> {
    let state: SnippetSessionState = serde_json::from_value(py_to_json_value(
        state.as_any(),
    )?)
    .map_err(|error| {
        PyValueError::new_err(format!("invalid snippet session state: {error}"))
    })?;
    let event: SnippetSessionEvent = serde_json::from_value(py_to_json_value(
        event.as_any(),
    )?)
    .map_err(|error| {
        PyValueError::new_err(format!("invalid snippet session event: {error}"))
    })?;

    let result = core_apply_snippet_session_event(state, event);
    let value = serde_json::to_value(&result).map_err(|error| {
        PyValueError::new_err(format!("internal serialize error: {error}"))
    })?;
    json_value_to_py(py, &value)
}

fn model_completion_entries_from_py_list(
    list: &Bound<'_, PyList>,
) -> PyResult<Vec<ModelCompletionEntryWire>> {
    let mut values = Vec::with_capacity(list.len());
    for (idx, item) in list.iter().enumerate() {
        let value = py_to_json_value(&item)?;
        let Some(object) = value.as_object() else {
            return Err(PyValueError::new_err(format!(
                "entries[{idx}] must be a dict"
            )));
        };
        for field in MODEL_COMPLETION_ENTRY_WIRE_FIELDS {
            if !object.contains_key(*field) {
                return Err(PyValueError::new_err(format!(
                    "entries[{idx}] is missing field {field:?}"
                )));
            }
        }
        for field in object.keys() {
            if !MODEL_COMPLETION_ENTRY_WIRE_FIELDS.contains(&field.as_str()) {
                return Err(PyValueError::new_err(format!(
                    "entries[{idx}] contains unexpected field {field:?}"
                )));
            }
        }
        let entry: ModelCompletionEntryWire =
            serde_json::from_value(value).map_err(|error| {
                PyValueError::new_err(format!(
                    "entries[{idx}] is not a valid ModelCompletionEntryWire dict: {error}"
                ))
            })?;
        if entry.value.is_empty() {
            return Err(PyValueError::new_err(format!(
                "entries[{idx}].value must be non-empty"
            )));
        }
        values.push(entry);
    }
    Ok(values)
}

fn editor_position_from_py(
    value: &Bound<'_, PyAny>,
) -> PyResult<EditorPosition> {
    serde_json::from_value(py_to_json_value(value)?).map_err(|error| {
        PyValueError::new_err(format!(
            "position is not a valid EditorPosition dict with UTF-16 line/character units: {error}"
        ))
    })
}

// --- Prompt frontmatter panel: schema & validation surface ---
//
// These four bindings expose the panel-oriented frontmatter API from
// `sase_core::editor`. They are the single source of truth the TUI prompt
// frontmatter panel shares with the xprompt LSP, so panel guidance and editor
// diagnostics never drift. Results are serialized through `serde_json` and
// rehydrated as plain dicts/lists on the Python side (see
// `sase.xprompt.frontmatter_schema`).
/// Return the ordered panel frontmatter field schema as a list of dicts.
#[pyfunction]
#[pyo3(name = "frontmatter_field_schema")]
fn py_frontmatter_field_schema(py: Python<'_>) -> PyResult<PyObject> {
    let schema = sase_core::editor_frontmatter_field_schema();
    let value = serde_json::to_value(&schema).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

fn input_type_registry_from_py(
    registry: Option<&Bound<'_, PyDict>>,
) -> PyResult<sase_core::macro_input_types::InputTypeRegistry> {
    match registry {
        None => Ok(sase_core::macro_input_types::InputTypeRegistry::builtin()),
        Some(request) => {
            let value = py_to_json_value(request.as_any())?;
            // Accept either `{registry: {...}}` or a bare snapshot.
            match serde_json::from_value::<
                sase_core::macro_input_types::InputTypeRegistry,
            >(value.clone())
            {
                Ok(snapshot) => Ok(snapshot),
                Err(_) => {
                    #[derive(Debug, serde::Deserialize)]
                    struct Wrapper {
                        #[serde(default)]
                        registry: Option<
                            sase_core::macro_input_types::InputTypeRegistry,
                        >,
                    }
                    match serde_json::from_value::<Wrapper>(value) {
                        Ok(wrapper) if wrapper.registry.is_some() => {
                            Ok(wrapper.registry.unwrap())
                        }
                        _ => Ok(
                            sase_core::macro_input_types::InputTypeRegistry::builtin(
                            ),
                        ),
                    }
                }
            }
        }
    }
}

/// Return the supported `input` type catalog as a list of dicts.
#[pyfunction]
#[pyo3(name = "frontmatter_input_type_schema")]
#[pyo3(signature = (registry=None))]
fn py_frontmatter_input_type_schema(
    py: Python<'_>,
    registry: Option<&Bound<'_, PyDict>>,
) -> PyResult<PyObject> {
    let registry = input_type_registry_from_py(registry)?;
    let schema = sase_core::editor::frontmatter_input_type_schema_with_registry(
        &registry,
    );
    let value = serde_json::to_value(&schema).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Validate a whole frontmatter block. Returns LSP-shape diagnostic dicts.
#[pyfunction]
#[pyo3(name = "validate_frontmatter")]
#[pyo3(signature = (text, registry=None))]
fn py_validate_frontmatter(
    py: Python<'_>,
    text: &str,
    registry: Option<&Bound<'_, PyDict>>,
) -> PyResult<PyObject> {
    let registry = input_type_registry_from_py(registry)?;
    let diagnostics =
        sase_core::editor::validate_frontmatter_with_registry(text, &registry);
    let value = serde_json::to_value(&diagnostics).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Validate a single frontmatter field value. Returns LSP-shape diagnostic
/// dicts. `value` is the YAML text that would follow `field:`.
#[pyfunction]
#[pyo3(name = "validate_frontmatter_field")]
#[pyo3(signature = (field, value, registry=None))]
fn py_validate_frontmatter_field(
    py: Python<'_>,
    field: &str,
    value: &str,
    registry: Option<&Bound<'_, PyDict>>,
) -> PyResult<PyObject> {
    let registry = input_type_registry_from_py(registry)?;
    let diagnostics =
        sase_core::editor::validate_frontmatter_field_with_registry(
            field, value, &registry,
        );
    let json = serde_json::to_value(&diagnostics).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &json)
}

// --- At-reference menu surface ------------------------------------------
//
// These bindings expose the core `@` reference context detector and grouped
// menu builder through plain JSON-shaped Python dict/list values.
/// Return `@` reference context at the cursor, or `None` when the cursor is
/// not inside a valid reference candidate.
#[pyfunction]
#[pyo3(name = "at_reference_context")]
#[pyo3(signature = (text, line, character, known_kinds = None))]
fn py_at_reference_context(
    py: Python<'_>,
    text: &str,
    line: u32,
    character: u32,
    known_kinds: Option<Vec<String>>,
) -> PyResult<PyObject> {
    let known_kinds = known_kinds.unwrap_or_default();
    let document = sase_core::DocumentSnapshot::new(text);
    let context = sase_core::editor_detect_at_reference_context(
        &document,
        sase_core::EditorPosition { line, character },
        &known_kinds,
    );
    let value = serde_json::to_value(&context).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Return grouped `@` reference menu rows for a detected context and caller
/// supplied inventory.
///
/// `payload_index`, when supplied, replaces `inventory["payloads"]` without
/// converting those rows through Python objects on each call.
#[pyfunction]
#[pyo3(name = "at_reference_menu")]
#[pyo3(signature = (context, inventory, payload_index = None, options = None))]
fn py_at_reference_menu(
    py: Python<'_>,
    context: Bound<'_, PyDict>,
    inventory: Bound<'_, PyDict>,
    payload_index: Option<PyRef<'_, PyAtReferenceInventory>>,
    options: Option<Bound<'_, PyDict>>,
) -> PyResult<PyObject> {
    let context = serde_json::from_value::<sase_core::AtReferenceContextWire>(
        py_to_json_value(context.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "context is not a valid AtReferenceContextWire dict: {error}"
        ))
    })?;
    let inventory =
        serde_json::from_value::<sase_core::AtReferenceInventoryWire>(
            py_to_json_value(inventory.as_any())?,
        )
        .map_err(|error| {
            PyValueError::new_err(format!(
                "inventory is not a valid AtReferenceInventoryWire dict: {error}"
            ))
        })?;
    let options = options
        .map(|options| {
            serde_json::from_value::<sase_core::AtReferenceMenuOptionsWire>(
                py_to_json_value(options.as_any())?,
            )
            .map_err(|error| {
                PyValueError::new_err(format!(
                    "options is not a valid AtReferenceMenuOptionsWire dict: {error}"
                ))
            })
        })
        .transpose()?
        .unwrap_or_default();
    let menu = sase_core::editor_build_at_reference_menu_with_options(
        &context,
        &inventory,
        payload_index
            .as_ref()
            .map(|payload_index| &payload_index.payloads),
        options,
    );
    let value = serde_json::to_value(&menu).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Fuzzy-match a query against text using the shared editor matcher.
#[pyfunction]
#[pyo3(name = "fuzzy_match")]
fn py_fuzzy_match(
    py: Python<'_>,
    query: &str,
    text: &str,
) -> PyResult<PyObject> {
    let Some(match_result) = sase_core::editor_fuzzy_match(query, text) else {
        return Ok(py.None());
    };
    json_value_to_py(
        py,
        &serde_json::json!({
            "tier": match_result.tier,
            "score": match_result.score,
            "runs": match_result.runs,
        }),
    )
}

// --- Placeholder completion and highlighting surface ---------------------
//
// These bindings expose the same Rust placeholder engine consumed directly
// by the xprompt LSP. They are the single source of truth shared by the TUI
// and LSP for extraction, completion filtering, and replacement ranges.
/// Return placeholder completion context and candidates, or `None` when the
/// cursor is outside a placeholder or no reusable candidates exist.
///
/// `common` carries caller-ranked placeholders from a durable store. They are
/// emitted after the document's own candidates and tagged `"common"`.
#[pyfunction]
#[pyo3(name = "placeholder_completion")]
#[pyo3(signature = (text, line, character, common = None))]
fn py_placeholder_completion(
    py: Python<'_>,
    text: &str,
    line: u32,
    character: u32,
    common: Option<Vec<String>>,
) -> PyResult<PyObject> {
    let common = common.unwrap_or_default();
    let document = sase_core::DocumentSnapshot::new(text);
    let completion = sase_core::editor_build_placeholder_completion_candidates(
        &document,
        sase_core::EditorPosition { line, character },
        &common,
    )
    .filter(|completion| !completion.candidates.is_empty());
    let value = serde_json::to_value(&completion).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Return all complete placeholder spans for prompt highlighting.
#[pyfunction]
#[pyo3(name = "placeholder_spans")]
fn py_placeholder_spans(py: Python<'_>, text: &str) -> PyResult<PyObject> {
    let document = sase_core::DocumentSnapshot::new(text);
    let spans = sase_core::editor_extract_placeholder_spans(&document);
    let value = serde_json::to_value(&spans).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Return macro and directive argument spans as UTF-8 byte offsets.
#[pyfunction]
#[pyo3(name = "macro_argument_spans")]
#[pyo3(signature = (text, entries = None))]
fn py_macro_argument_spans(
    py: Python<'_>,
    text: &str,
    entries: Option<Bound<'_, PyList>>,
) -> PyResult<PyObject> {
    let document = sase_core::DocumentSnapshot::new(text);
    let spans = if let Some(entries) = entries {
        let entries = serde_json::from_value::<Vec<MacroAssistEntry>>(
            py_to_json_value(entries.as_any())?,
        )
        .map_err(|error| {
            PyValueError::new_err(format!(
                "entries is not a valid list of MacroAssistEntry dicts: {error}"
            ))
        })?;
        extract_macro_argument_spans_with_catalog(&document, &entries)
    } else {
        extract_macro_argument_spans(&document)
    };
    let value = serde_json::to_value(&spans).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Return ordered summaries for the prompt's unique raw placeholders.
#[pyfunction]
#[pyo3(name = "raw_placeholder_fields")]
fn py_raw_placeholder_fields(
    py: Python<'_>,
    text: &str,
    context_width: usize,
) -> PyResult<PyObject> {
    let fields = sase_core::editor_raw_placeholder_fields(text, context_width);
    let value = serde_json::to_value(&fields).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Replace mapped raw placeholders without touching literal spans.
#[pyfunction]
#[pyo3(name = "substitute_raw_placeholders")]
fn py_substitute_raw_placeholders(
    text: &str,
    values: BTreeMap<String, String>,
) -> String {
    sase_core::editor_substitute_raw_placeholders(text, &values)
}

/// Convert placeholder labels into stable xprompt input names.
#[pyfunction]
#[pyo3(name = "placeholder_input_names")]
fn py_placeholder_input_names(texts: Vec<String>) -> Vec<String> {
    sase_core::editor_placeholder_input_names(texts)
}

// --- Directive completion contract ---------------------------------------
//
// These bindings expose the shared xprompt directive contract, grammar-aware
// cursor classifier, and JSON-shaped candidate builder consumed by ACE.
/// Return the canonical directive completion contract as a list of dicts.
#[pyfunction]
#[pyo3(name = "directive_contract")]
#[pyo3(signature = (enabled_feature_flags = None))]
fn py_directive_contract(
    py: Python<'_>,
    enabled_feature_flags: Option<Vec<String>>,
) -> PyResult<PyObject> {
    let flags = enabled_feature_flags.unwrap_or_default();
    let contract = sase_core::editor_directive_contract_with_flags(&flags);
    let value = serde_json::to_value(&contract).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Classify directive completion context at a UTF-16 cursor, or `None`.
#[pyfunction]
#[pyo3(name = "directive_completion_context")]
fn py_directive_completion_context(
    py: Python<'_>,
    text: &str,
    line: u32,
    character: u32,
) -> PyResult<PyObject> {
    let document = sase_core::DocumentSnapshot::new(text);
    let context = sase_core::editor_detect_directive_context_at_position(
        &document,
        sase_core::EditorPosition { line, character },
    );
    let value = serde_json::to_value(&context).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Build JSON-shaped directive completion candidates for a classified context.
///
/// `inventories` supplies host-owned model, agent, and bead rows. Static
/// keyword and example values come from the shared contract even when the
/// inventory is empty.
#[pyfunction]
#[pyo3(name = "directive_completion_candidates")]
#[pyo3(signature = (context, inventories = None))]
fn py_directive_completion_candidates(
    py: Python<'_>,
    context: Bound<'_, PyDict>,
    inventories: Option<Bound<'_, PyDict>>,
) -> PyResult<PyObject> {
    let context = serde_json::from_value::<sase_core::CompletionContext>(
        py_to_json_value(context.as_any())?,
    )
    .map_err(|error| {
        PyValueError::new_err(format!(
            "context is not a valid CompletionContext dict: {error}"
        ))
    })?;
    let inventories = inventories
        .map(|inventories| {
            serde_json::from_value::<sase_core::DirectiveCompletionInventories>(
                py_to_json_value(inventories.as_any())?,
            )
            .map_err(|error| {
                PyValueError::new_err(format!(
                    "inventories is not a valid DirectiveCompletionInventories dict: {error}"
                ))
            })
        })
        .transpose()?
        .unwrap_or_default();
    let list = sase_core::editor_build_directive_clause_candidates(
        &context,
        &inventories,
    );
    let value = serde_json::to_value(&list).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

// --- Glossary catalog bindings -------------------------------------------
fn glossary_error_to_pyerr(error: GlossaryError) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn glossary_entries_from_pylist(
    entries: &Bound<'_, PyList>,
) -> PyResult<Vec<GlossaryInputEntryWire>> {
    serde_json::from_value(py_to_json_value(entries.as_any())?).map_err(
        |error| {
            PyValueError::new_err(format!(
                "entries are not valid GlossaryInputEntryWire dicts: {error}"
            ))
        },
    )
}

fn glossary_to_py<T>(py: Python<'_>, value: &T) -> PyResult<PyObject>
where
    T: serde::Serialize,
{
    let value = serde_json::to_value(value).map_err(|error| {
        PyValueError::new_err(format!("internal serialize error: {error}"))
    })?;
    json_value_to_py(py, &value)
}

#[pyfunction]
#[pyo3(name = "glossary_validate")]
fn py_glossary_validate(
    py: Python<'_>,
    entries: &Bound<'_, PyList>,
) -> PyResult<PyObject> {
    let entries = glossary_entries_from_pylist(entries)?;
    let diagnostics = core_validate_glossary_entries(&entries);
    glossary_to_py(py, &diagnostics)
}

#[pyfunction]
#[pyo3(name = "glossary_catalog")]
fn py_glossary_catalog(
    py: Python<'_>,
    entries: &Bound<'_, PyList>,
) -> PyResult<PyObject> {
    let entries = glossary_entries_from_pylist(entries)?;
    let catalog = core_build_glossary_catalog(entries)
        .map_err(glossary_error_to_pyerr)?;
    glossary_to_py(py, &catalog)
}

#[pyfunction]
#[pyo3(name = "compile_glossary_catalog")]
fn py_compile_glossary_catalog(
    entries: &Bound<'_, PyList>,
) -> PyResult<PyGlossaryCatalogHandle> {
    let entries = glossary_entries_from_pylist(entries)?;
    let catalog = core_compile_glossary_catalog(entries)
        .map_err(glossary_error_to_pyerr)?;
    Ok(PyGlossaryCatalogHandle { catalog })
}

/// Scan `%if::` / `%proc::` directive-owned fences into a versioned wire.
#[pyfunction]
#[pyo3(name = "scan_directive_owned_fences")]
fn py_scan_directive_owned_fences<'py>(
    py: Python<'py>,
    text: &str,
) -> PyResult<PyObject> {
    let value = serde_json::to_value(core_scan_directive_owned_fences(text))
        .map_err(|e| {
            PyValueError::new_err(format!("internal serialize error: {e}"))
        })?;
    json_value_to_py(py, &value)
}

// --- Jinja completion engine ------------------------------------------------
//
// These bindings expose the same Rust Jinja engine consumed directly by
// the xprompt LSP. They are the single source of truth shared by the TUI
// adapter and the LSP for completion, scope variables, and the catalog.
/// Return ranked Jinja completion for a cursor inside a tag, or `None`
/// when the cursor is outside any tag.
#[pyfunction]
#[pyo3(name = "jinja_completion")]
fn py_jinja_completion(
    py: Python<'_>,
    request: Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = serde_json::from_value::<
        sase_core::editor::jinja::JinjaAssistRequestWire,
    >(py_to_json_value(request.as_any())?)
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid JinjaAssistRequestWire dict: {error}"
        ))
    })?;
    let completion = sase_core::editor::jinja::jinja_completion(&request);
    let value = serde_json::to_value(&completion).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Return the scope-variable list backing the unknown-variable lint.
#[pyfunction]
#[pyo3(name = "jinja_scope_variables")]
fn py_jinja_scope_variables(
    py: Python<'_>,
    request: Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let request = serde_json::from_value::<
        sase_core::editor::jinja::JinjaScopeRequestWire,
    >(py_to_json_value(request.as_any())?)
    .map_err(|error| {
        PyValueError::new_err(format!(
            "request is not a valid JinjaScopeRequestWire dict: {error}"
        ))
    })?;
    let variables = sase_core::editor::jinja::jinja_scope_variables(&request);
    let value = serde_json::to_value(&variables).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

/// Return the static Jinja catalog of variables, filters, tests,
/// Jinja globals, and statement keywords.
#[pyfunction]
#[pyo3(name = "jinja_catalog")]
fn py_jinja_catalog(py: Python<'_>) -> PyResult<PyObject> {
    let catalog = sase_core::editor::jinja::jinja_catalog();
    let value = serde_json::to_value(catalog).map_err(|e| {
        PyValueError::new_err(format!("internal serialize error: {e}"))
    })?;
    json_value_to_py(py, &value)
}

#[derive(Debug, Deserialize)]
struct MacroChoiceCandidatesRequestWire {
    hint: MacroInputHint,
    #[serde(default)]
    partial: String,
    #[serde(default, alias = "current_value")]
    replacement: String,
    #[serde(default)]
    selected: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct MacroInputTypeLabelRequestWire {
    hint: MacroInputHint,
}

/// Shared choice candidates for macro enum/bool inputs.
///
/// Request dict: `{"hint": MacroInputHint, "partial": str, "replacement": str, "selected": [str]}`.
/// `partial` is text before the cursor for filtering (empty keeps declared
/// order with prefix-first then fuzzy ranking). `replacement` is the whole
/// current value for repeatable active-element detection (decoded of quotes
/// for comparison). `selected` holds already-chosen repeatable values and is
/// honored only for repeatable inputs. Returns a list of
/// `MacroChoiceCandidateWire` dicts with canonical `value`, quoted
/// `insertion` (exact value, never label), `label`, `description`, declared
/// `index`, and `is_default` marker (display metadata only).
#[pyfunction]
#[pyo3(name = "macro_argument_choice_candidates")]
fn py_macro_argument_choice_candidates(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: MacroChoiceCandidatesRequestWire =
        serde_json::from_value(value).map_err(|error| {
            PyValueError::new_err(format!(
                "request is not a valid macro_argument_choice_candidates dict: {error}"
            ))
        })?;
    let candidates = sase_core::editor::macro_argument_choice_candidates(
        &request.hint,
        &request.partial,
        &request.replacement,
        &request.selected,
    );
    serialize_to_py(py, &candidates)
}

/// Canonical type label for a macro input hint.
///
/// Request dict: `{"hint": MacroInputHint}`. Returns the label string:
/// canonical value union for up to four choices, otherwise
/// `<named_type> (N)` or `enum (N)`; domains show named type, scalars show
/// their keyword; synthetic bool suggestions keep the scalar `bool` label.
#[pyfunction]
#[pyo3(name = "macro_input_type_label")]
fn py_macro_input_type_label(
    py: Python<'_>,
    request: &Bound<'_, PyDict>,
) -> PyResult<PyObject> {
    let value = py_to_json_value(request.as_any())?;
    let request: MacroInputTypeLabelRequestWire = serde_json::from_value(value)
        .map_err(|error| {
            PyValueError::new_err(format!(
                "request is not a valid macro_input_type_label dict: {error}"
            ))
        })?;
    let label = sase_core::editor::macro_input_type_label(&request.hint);
    serialize_to_py(py, &label)
}

pub(crate) fn register_editor_completion(
    m: &Bound<'_, PyModule>,
) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(py_compose_snippet_catalog, m)?)?;
    m.add_function(wrap_pyfunction!(py_validate_snippet_trigger, m)?)?;
    m.add_function(wrap_pyfunction!(py_snipstop_wire_schema_version, m)?)?;
    m.add_function(wrap_pyfunction!(py_validate_snippet_trigger_for_mode, m)?)?;
    m.add_function(wrap_pyfunction!(py_resolve_snipstop_config_path, m)?)?;
    m.add_function(wrap_pyfunction!(py_resolve_snipstop_write_target, m)?)?;
    m.add_function(wrap_pyfunction!(py_snipstop_content_digest, m)?)?;
    m.add_function(wrap_pyfunction!(py_load_snipstop_catalog, m)?)?;
    m.add_function(wrap_pyfunction!(py_plan_snipstop_upsert, m)?)?;
    m.add_function(wrap_pyfunction!(py_plan_snipstop_delete, m)?)?;
    m.add_function(wrap_pyfunction!(py_plan_snipstop_move, m)?)?;
    m.add_function(wrap_pyfunction!(py_apply_snipstop_upsert, m)?)?;
    m.add_function(wrap_pyfunction!(py_apply_snipstop_delete, m)?)?;
    m.add_function(wrap_pyfunction!(py_apply_snipstop_move, m)?)?;
    m.add_function(wrap_pyfunction!(py_retry_snipstop_chezmoi_apply, m)?)?;
    m.add_function(wrap_pyfunction!(py_render_snipstop_entry_yaml, m)?)?;
    m.add_function(wrap_pyfunction!(py_snipstop_lookup_trigger, m)?)?;
    m.add_function(wrap_pyfunction!(py_load_editor_snippet_catalog, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_editor_snippet_catalog_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_resolve_macro_skill_definition, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_macro_skill_definition_wire_schema_version,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_filter_model_completion_entries, m)?)?;
    m.add_function(wrap_pyfunction!(py_model_shortcut_context, m)?)?;
    m.add_function(wrap_pyfunction!(py_model_shortcut_edit, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_argument_colon_to_parentheses_edit,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_argument_double_colon_to_parentheses_edit,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_argument_list_continuation_edit, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_macro_completion_spacer_to_parentheses_edit,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(
        py_filter_explicit_model_shortcut_entries,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_model_alias_shortcut_context, m)?)?;
    m.add_function(wrap_pyfunction!(py_model_alias_shortcut_edit, m)?)?;
    m.add_function(wrap_pyfunction!(
        py_filter_model_alias_shortcut_entries,
        m
    )?)?;
    m.add_function(wrap_pyfunction!(py_apply_snippet_session_event, m)?)?;
    m.add_function(wrap_pyfunction!(py_frontmatter_field_schema, m)?)?;
    m.add_function(wrap_pyfunction!(py_frontmatter_input_type_schema, m)?)?;
    m.add_function(wrap_pyfunction!(py_validate_frontmatter, m)?)?;
    m.add_function(wrap_pyfunction!(py_validate_frontmatter_field, m)?)?;
    m.add_class::<PyAtReferenceInventory>()?;
    m.add_class::<PyGlossaryCatalogHandle>()?;
    m.add_function(wrap_pyfunction!(py_at_reference_context, m)?)?;
    m.add_function(wrap_pyfunction!(py_at_reference_menu, m)?)?;
    m.add_function(wrap_pyfunction!(py_fuzzy_match, m)?)?;
    m.add_function(wrap_pyfunction!(py_placeholder_completion, m)?)?;
    m.add_function(wrap_pyfunction!(py_placeholder_spans, m)?)?;
    m.add_function(wrap_pyfunction!(py_macro_argument_spans, m)?)?;
    m.add_function(wrap_pyfunction!(py_raw_placeholder_fields, m)?)?;
    m.add_function(wrap_pyfunction!(py_substitute_raw_placeholders, m)?)?;
    m.add_function(wrap_pyfunction!(py_placeholder_input_names, m)?)?;
    m.add_function(wrap_pyfunction!(py_directive_contract, m)?)?;
    m.add_function(wrap_pyfunction!(py_directive_completion_context, m)?)?;
    m.add_function(wrap_pyfunction!(py_directive_completion_candidates, m)?)?;
    m.add_function(wrap_pyfunction!(py_glossary_validate, m)?)?;
    m.add_function(wrap_pyfunction!(py_glossary_catalog, m)?)?;
    m.add_function(wrap_pyfunction!(py_compile_glossary_catalog, m)?)?;
    m.add_function(wrap_pyfunction!(py_scan_directive_owned_fences, m)?)?;
    m.add_function(wrap_pyfunction!(py_jinja_completion, m)?)?;
    m.add_function(wrap_pyfunction!(py_jinja_scope_variables, m)?)?;
    m.add_function(wrap_pyfunction!(py_jinja_catalog, m)?)?;
    m.add_function(wrap_pyfunction!(py_macro_argument_choice_candidates, m)?)?;
    m.add_function(wrap_pyfunction!(py_macro_input_type_label, m)?)?;
    Ok(())
}

#[cfg(test)]
mod tests;
