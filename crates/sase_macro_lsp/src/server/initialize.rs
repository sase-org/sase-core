use super::state::ServerConfig;
use super::*;

pub(super) fn config_from_initialize(
    params: &InitializeParams,
) -> ServerConfig {
    #[allow(deprecated)]
    let root_uri_dir = params
        .root_uri
        .as_ref()
        .and_then(|uri| uri.to_file_path().map(|path| path.into_owned()));
    let root_dir = params
        .workspace_folders
        .as_ref()
        .and_then(|folders| folders.first())
        .and_then(|folder| {
            folder.uri.to_file_path().map(|path| path.into_owned())
        })
        .or(root_uri_dir)
        .or_else(|| std::env::current_dir().ok());
    let project = root_dir
        .as_deref()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str())
        .map(str::to_string);
    let catalog_key = root_dir
        .as_ref()
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|| "default".to_string());
    ServerConfig {
        root_dir,
        project,
        catalog_key,
        catalogs_allowed: true,
        project_is_document_bound: false,
        snippet_support: snippet_support(&params.capabilities),
        allow_all_markdown: params
            .initialization_options
            .as_ref()
            .and_then(|options| options.get("allow_all_markdown"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        vcs_project_catalog: vcs_project_catalog_path(),
        model_catalog: model_catalog_path(),
        machine_catalog: machine_catalog_path(),
        artifact_ref_catalog: artifact_ref_catalog_path(),
        glossary_catalog: glossary_catalog_path(),
        // Retired xprompt spellings are always accepted: the legacy
        // initialization option and environment switch are gone.
        accept_legacy_xprompt_names: true,
    }
}

/// Feature flags carried into core completion contracts.
///
/// The queue capacity budget is unconditional now that its sunset flag
/// retired, so no per-launch flag travels here anymore.
pub(super) fn enabled_feature_flags() -> Vec<String> {
    Vec::new()
}

fn catalog_path_from_env(env: &str) -> Option<PathBuf> {
    sase_core::native::env::var_os(env).map(PathBuf::from)
}

pub(super) fn vcs_project_catalog_path() -> Option<PathBuf> {
    catalog_path_from_env(VCS_PROJECT_CATALOG_ENV)
}

pub(super) fn model_catalog_path() -> Option<PathBuf> {
    catalog_path_from_env(MODEL_CATALOG_ENV)
}

pub(super) fn machine_catalog_path() -> Option<PathBuf> {
    catalog_path_from_env(MACHINE_CATALOG_ENV)
}

pub(super) fn artifact_ref_catalog_path() -> Option<PathBuf> {
    catalog_path_from_env(ARTIFACT_REF_CATALOG_ENV)
}

pub(super) fn glossary_catalog_path() -> Option<PathBuf> {
    catalog_path_from_env(GLOSSARY_CATALOG_ENV)
}

pub(super) fn snippet_support(capabilities: &ClientCapabilities) -> bool {
    capabilities
        .text_document
        .as_ref()
        .and_then(|text| text.completion.as_ref())
        .and_then(|completion| completion.completion_item.as_ref())
        .and_then(|item| item.snippet_support)
        .unwrap_or(false)
}
