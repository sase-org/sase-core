//! Typed bridge between `snipstop-core` and the Python extension.
//!
//! The core crate remains independent of PyO3. These wire structs keep the
//! editor-facing API flat and stable while all parsing, composition, planning,
//! and file mutation stays in the pinned Snipstop engine.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use snipstop_core::catalog::{
    validate_trigger_for_mode, MatchMode, SnippetDiagnostic, SnippetScope,
};
use snipstop_core::config::{
    self, CaptureTabMode, ConfigFile, EntryMetadata, LayerOrigin, LoadOptions,
    LoadedCatalog, Settings, SnippetDetails, SnippetSpec,
};
use snipstop_core::lookup::{lookup_trigger, LookupResult};
use snipstop_core::session::{plan_rich_snippet_expansion, OffsetEncoding};
use snipstop_core::yaml_edit::{
    self, EditError, MoveOptions, MutationPlan, RemoveOptions, UpsertOptions,
};

pub const SNIPSTOP_WIRE_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum SnipstopBridgeError {
    #[error(transparent)]
    Config(#[from] config::ConfigError),
    #[error(transparent)]
    Edit(#[from] EditError),
    #[error("failed to read {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("request field {0:?} is required")]
    MissingField(&'static str),
    #[error("unknown match mode {0:?}; expected \"word\" or \"suffix\"")]
    InvalidMatchMode(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigPathResponseWire {
    pub path: String,
    pub source: String,
    pub exists: bool,
    pub parent_dir: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteTargetResponseWire {
    pub read_path: String,
    pub write_path: String,
    pub apply_target: Option<String>,
    pub via_chezmoi: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnipstopCatalogRequestWire {
    #[serde(default)]
    pub config_path: Option<String>,
    #[serde(default)]
    pub project_dir: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnipstopSettingsWire {
    pub capitalize_aliases: bool,
    pub chezmoi: bool,
    pub capture_tab_mode: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnipstopCatalogEntryWire {
    pub trigger: String,
    pub raw_template: String,
    pub composed_template: String,
    pub scope: String,
    pub origin: String,
    pub match_mode: String,
    pub capitalize: Option<bool>,
    pub description: Option<String>,
    pub direct_tab: Option<bool>,
    pub source_path: Option<String>,
    pub aliases: Vec<String>,
    pub outbound: Vec<String>,
    pub inbound: Vec<String>,
    pub calls: Vec<snipstop_core::catalog::SnippetCall>,
    pub required_vars: Vec<String>,
    pub capture_eligible: bool,
    pub capture_field_count: usize,
    pub capture_omission_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnipstopCatalogResponseWire {
    pub schema_version: u32,
    pub config_path: String,
    pub config_exists: bool,
    pub project_overlay_path: Option<String>,
    pub revision_digest: String,
    pub config_digest: String,
    pub project_overlay_digest: Option<String>,
    pub settings: SnipstopSettingsWire,
    pub entries: Vec<SnipstopCatalogEntryWire>,
    pub composed_templates: BTreeMap<String, String>,
    pub alias_provenance: BTreeMap<String, String>,
    pub diagnostics: Vec<SnippetDiagnostic>,
}

/// Request shared by snippet mutation planning and application functions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnipstopMutationRequestWire {
    pub config_path: String,
    #[serde(default)]
    pub project_overlay_path: Option<String>,
    #[serde(default = "default_global_scope")]
    pub scope: String,
    #[serde(default)]
    pub trigger: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default = "default_word_match_mode")]
    pub match_mode: String,
    #[serde(default)]
    pub capitalize: Option<bool>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub direct_tab: Option<bool>,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub strict_missing_targets: bool,
    #[serde(default)]
    pub from_scope: Option<String>,
    #[serde(default)]
    pub from_trigger: Option<String>,
    #[serde(default)]
    pub to_scope: Option<String>,
    #[serde(default)]
    pub to_trigger: Option<String>,
    #[serde(default)]
    pub expected_digest: Option<String>,
}

fn default_global_scope() -> String {
    "global".to_string()
}

fn default_word_match_mode() -> String {
    "word".to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationPlanResponseWire {
    pub read_path: String,
    pub write_path: String,
    pub apply_target: Option<String>,
    pub via_chezmoi: bool,
    pub use_chezmoi: bool,
    pub before_digest: String,
    pub after_digest: String,
    pub unified_diff: String,
    pub rewritten_callers: Vec<snipstop_core::yaml_edit::RewrittenCaller>,
    pub inbound_callers: Vec<String>,
    pub diagnostics: Vec<SnippetDiagnostic>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictResponseWire {
    pub path: String,
    pub expected: String,
    pub actual: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplyResponseWire {
    pub read_path: String,
    pub write_path: String,
    pub apply_target: Option<String>,
    pub source_saved: bool,
    pub written_digest: Option<String>,
    pub via_chezmoi: bool,
    pub chezmoi_applied: bool,
    pub apply_error: Option<String>,
    pub conflict: Option<ConflictResponseWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenderEntryRequestWire {
    pub trigger: String,
    pub body: String,
    #[serde(default = "default_word_match_mode")]
    pub match_mode: String,
    #[serde(default)]
    pub capitalize: Option<bool>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub direct_tab: Option<bool>,
    #[serde(default)]
    pub entry_indent: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LookupRequestWire {
    pub query: String,
    #[serde(default)]
    pub config_path: Option<String>,
    #[serde(default)]
    pub project_dir: Option<String>,
}

pub fn validate_snippet_trigger_for_mode(
    trigger: &str,
    mode: &str,
) -> Result<snipstop_core::catalog::SnippetTriggerValidation, SnipstopBridgeError>
{
    Ok(validate_trigger_for_mode(trigger, parse_match_mode(mode)?))
}

pub fn resolve_snipstop_config_path(
    explicit: Option<&str>,
) -> Result<ConfigPathResponseWire, SnipstopBridgeError> {
    let resolved = config::resolve_config_path(explicit.map(Path::new))?;
    Ok(ConfigPathResponseWire {
        path: resolved.path.display().to_string(),
        source: match resolved.source {
            config::ConfigPathSource::Explicit => "explicit",
            config::ConfigPathSource::EnvVar => "env_var",
            config::ConfigPathSource::XdgConfigHome => "xdg_config_home",
            config::ConfigPathSource::DefaultHome => "default_home",
        }
        .to_string(),
        exists: resolved.path.exists(),
        parent_dir: resolved
            .path
            .parent()
            .map(|parent| parent.display().to_string()),
    })
}

pub fn resolve_snipstop_write_target(
    read_path: &str,
    use_chezmoi: bool,
) -> Result<WriteTargetResponseWire, SnipstopBridgeError> {
    let target =
        config::resolve_write_target(Path::new(read_path), use_chezmoi)?;
    Ok(WriteTargetResponseWire {
        read_path: target.read_path.display().to_string(),
        write_path: target.write_path.display().to_string(),
        apply_target: target
            .apply_target
            .map(|path| path.display().to_string()),
        via_chezmoi: target.via_chezmoi,
    })
}

pub fn snipstop_content_digest(bytes: &[u8]) -> String {
    yaml_edit::content_digest(bytes)
}

pub fn retry_snipstop_chezmoi_apply(
    target: &str,
) -> Result<(), SnipstopBridgeError> {
    config::run_chezmoi_apply(Path::new(target))?;
    Ok(())
}

pub fn load_snipstop_catalog(
    request: &SnipstopCatalogRequestWire,
) -> Result<SnipstopCatalogResponseWire, SnipstopBridgeError> {
    let options = LoadOptions {
        config_path: request.config_path.as_deref().map(PathBuf::from),
        project_dir: request.project_dir.as_deref().map(PathBuf::from),
        scope: Some("sase".to_string()),
        profile: None,
    };
    let loaded = LoadedCatalog::load(&options)?;
    catalog_response(loaded)
}

fn catalog_response(
    loaded: LoadedCatalog,
) -> Result<SnipstopCatalogResponseWire, SnipstopBridgeError> {
    let config_path = loaded.config_path.clone().unwrap_or_default();
    let config_exists = config_path.exists();
    let target = config::resolve_write_target(
        &config_path,
        loaded.config.settings.chezmoi,
    )?;
    let config_bytes = read_optional(&target.write_path)?;
    let project_overlay_digest = loaded
        .project_overlay_path
        .as_deref()
        .map(read_optional)
        .transpose()?
        .map(|bytes| snipstop_content_digest(&bytes));
    let entries = loaded
        .composed
        .definitions
        .iter()
        .map(|(trigger, definition)| {
            let metadata = loaded.metadata.get(trigger);
            let composed_template = loaded
                .composed
                .templates
                .get(trigger)
                .cloned()
                .unwrap_or_else(|| definition.template.clone());
            let rich = plan_rich_snippet_expansion(
                &composed_template,
                "",
                false,
                OffsetEncoding::Scalar,
            );
            let capture_field_count =
                rich.stops.iter().filter(|stop| stop.index >= 1).count();
            let capture_omission_reason = capture_omission_reason(
                trigger,
                definition.scope.name(),
                &composed_template,
                &loaded,
            );
            SnipstopCatalogEntryWire {
                trigger: trigger.clone(),
                raw_template: definition.template.clone(),
                composed_template,
                scope: definition.scope.name().to_string(),
                origin: metadata
                    .map(origin_name)
                    .unwrap_or_else(|| "global".into()),
                match_mode: definition.match_mode.to_string(),
                capitalize: metadata.and_then(|entry| entry.capitalize),
                description: metadata
                    .and_then(|entry| entry.description.clone()),
                direct_tab: metadata.and_then(|entry| entry.direct_tab),
                source_path: metadata
                    .and_then(|entry| entry.source_path.as_ref())
                    .map(|path| path.display().to_string()),
                aliases: loaded
                    .composed
                    .alias_provenance
                    .iter()
                    .filter(|(_, canonical)| canonical.as_str() == trigger)
                    .map(|(alias, _)| alias.clone())
                    .collect(),
                outbound: loaded
                    .composed
                    .outbound
                    .get(trigger)
                    .cloned()
                    .unwrap_or_default(),
                inbound: loaded
                    .composed
                    .inbound
                    .get(trigger)
                    .cloned()
                    .unwrap_or_default(),
                calls: loaded
                    .composed
                    .calls
                    .get(trigger)
                    .cloned()
                    .unwrap_or_default(),
                required_vars: loaded
                    .composed
                    .required_vars
                    .get(trigger)
                    .map(|vars| vars.iter().cloned().collect())
                    .unwrap_or_default(),
                capture_eligible: capture_omission_reason.is_none(),
                capture_field_count,
                capture_omission_reason,
            }
        })
        .collect();
    Ok(SnipstopCatalogResponseWire {
        schema_version: SNIPSTOP_WIRE_SCHEMA_VERSION,
        config_path: config_path.display().to_string(),
        config_exists,
        project_overlay_path: loaded
            .project_overlay_path
            .as_ref()
            .map(|path| path.display().to_string()),
        revision_digest: loaded.revision_digest,
        config_digest: snipstop_content_digest(&config_bytes),
        project_overlay_digest,
        settings: settings_wire(&loaded.config.settings),
        entries,
        composed_templates: loaded.composed.templates,
        alias_provenance: loaded.composed.alias_provenance,
        diagnostics: loaded.all_diagnostics,
    })
}

fn capture_omission_reason(
    trigger: &str,
    scope: &str,
    template: &str,
    loaded: &LoadedCatalog,
) -> Option<String> {
    if scope != "global" {
        return Some("scoped".into());
    }
    if loaded
        .composed
        .triggers
        .get(trigger)
        .is_some_and(|validation| !validation.valid)
    {
        return Some("invalid_trigger".into());
    }
    if loaded.composed.diagnostics.iter().any(|diagnostic| {
        diagnostic.trigger == trigger && diagnostic.code == "scope_violation"
    }) {
        return Some("scope_violation".into());
    }
    if loaded.composed.diagnostics.iter().any(|diagnostic| {
        diagnostic.trigger == trigger
            && matches!(
                diagnostic.code.as_str(),
                "direct_cycle" | "indirect_cycle"
            )
    }) {
        return Some("cycle".into());
    }
    if loaded
        .composed
        .required_vars
        .get(trigger)
        .is_some_and(|variables| !variables.is_empty())
    {
        return Some("required_vars".into());
    }
    if template.contains('\n') || template.contains('\r') {
        return Some("multiline".into());
    }
    None
}

fn origin_name(metadata: &EntryMetadata) -> String {
    match &metadata.origin {
        LayerOrigin::Global => "global".into(),
        LayerOrigin::Scope(scope) => format!("scope:{scope}"),
        LayerOrigin::ProjectGlobal => "project_global".into(),
        LayerOrigin::ProjectScope(scope) => format!("project_scope:{scope}"),
    }
}

fn settings_wire(settings: &Settings) -> SnipstopSettingsWire {
    SnipstopSettingsWire {
        capitalize_aliases: settings.capitalize_aliases,
        chezmoi: settings.chezmoi,
        capture_tab_mode: match settings.capture.tab_mode {
            CaptureTabMode::All => "all",
            CaptureTabMode::Allowlist => "allowlist",
            CaptureTabMode::Off => "off",
        }
        .into(),
    }
}

pub fn plan_snipstop_upsert(
    request: &SnipstopMutationRequestWire,
) -> Result<MutationPlanResponseWire, SnipstopBridgeError> {
    let plan = mutation_plan(request, MutationKind::Upsert)?;
    Ok(plan_response(&plan))
}

pub fn plan_snipstop_delete(
    request: &SnipstopMutationRequestWire,
) -> Result<MutationPlanResponseWire, SnipstopBridgeError> {
    let plan = mutation_plan(request, MutationKind::Delete)?;
    Ok(plan_response(&plan))
}

pub fn plan_snipstop_move(
    request: &SnipstopMutationRequestWire,
) -> Result<MutationPlanResponseWire, SnipstopBridgeError> {
    let plan = mutation_plan(request, MutationKind::Move)?;
    Ok(plan_response(&plan))
}

pub fn apply_snipstop_upsert(
    request: &SnipstopMutationRequestWire,
) -> Result<ApplyResponseWire, SnipstopBridgeError> {
    apply_plan(request, MutationKind::Upsert)
}

pub fn apply_snipstop_delete(
    request: &SnipstopMutationRequestWire,
) -> Result<ApplyResponseWire, SnipstopBridgeError> {
    apply_plan(request, MutationKind::Delete)
}

pub fn apply_snipstop_move(
    request: &SnipstopMutationRequestWire,
) -> Result<ApplyResponseWire, SnipstopBridgeError> {
    apply_plan(request, MutationKind::Move)
}

#[derive(Clone, Copy)]
enum MutationKind {
    Upsert,
    Delete,
    Move,
}

fn mutation_plan(
    request: &SnipstopMutationRequestWire,
    kind: MutationKind,
) -> Result<MutationPlan, SnipstopBridgeError> {
    let path = Path::new(&request.config_path);
    let overlay =
        load_optional_config(request.project_overlay_path.as_deref())?;
    let scope = parse_scope(&request.scope);
    let trigger = request
        .trigger
        .as_deref()
        .ok_or(SnipstopBridgeError::MissingField("trigger"))?;
    match kind {
        MutationKind::Upsert => {
            let spec = make_spec(request)?;
            let options = UpsertOptions {
                force: request.force,
                strict_missing_targets: request.strict_missing_targets,
            };
            Ok(yaml_edit::plan_upsert_file(
                path,
                overlay.as_ref(),
                &scope,
                trigger,
                &spec,
                &options,
            )?)
        }
        MutationKind::Delete => Ok(yaml_edit::plan_remove_file(
            path,
            overlay.as_ref(),
            &scope,
            trigger,
            &RemoveOptions {
                force: request.force,
            },
        )?),
        MutationKind::Move => {
            let from_scope = request
                .from_scope
                .as_deref()
                .ok_or(SnipstopBridgeError::MissingField("from_scope"))?;
            let from_trigger = request
                .from_trigger
                .as_deref()
                .ok_or(SnipstopBridgeError::MissingField("from_trigger"))?;
            let to_scope = request
                .to_scope
                .as_deref()
                .ok_or(SnipstopBridgeError::MissingField("to_scope"))?;
            let to_trigger = request
                .to_trigger
                .as_deref()
                .ok_or(SnipstopBridgeError::MissingField("to_trigger"))?;
            Ok(yaml_edit::plan_move_file(
                path,
                overlay.as_ref(),
                &parse_scope(from_scope),
                from_trigger,
                &parse_scope(to_scope),
                to_trigger,
                &MoveOptions {
                    force: request.force,
                },
            )?)
        }
    }
}

fn apply_plan(
    request: &SnipstopMutationRequestWire,
    kind: MutationKind,
) -> Result<ApplyResponseWire, SnipstopBridgeError> {
    let plan = mutation_plan(request, kind)?;
    let guard = request
        .expected_digest
        .as_deref()
        .unwrap_or(&plan.before_digest);
    apply_plan_with_runner(&plan, guard, |target| {
        config::run_chezmoi_apply(target).map_err(|error| error.to_string())
    })
}

fn apply_plan_with_runner(
    plan: &MutationPlan,
    guard: &str,
    run_apply: impl FnOnce(&Path) -> Result<(), String>,
) -> Result<ApplyResponseWire, SnipstopBridgeError> {
    let (written_digest, conflict) = match yaml_edit::apply_text_atomically(
        &plan.write_path,
        &plan.after_text,
        Some(guard),
    ) {
        Ok(digest) => (Some(digest), None),
        Err(EditError::Conflict {
            path,
            expected,
            actual,
        }) => (
            None,
            Some(ConflictResponseWire {
                path: path.display().to_string(),
                expected,
                actual,
            }),
        ),
        Err(error) => return Err(error.into()),
    };
    if conflict.is_some() {
        return Ok(ApplyResponseWire {
            read_path: plan.read_path.display().to_string(),
            write_path: plan.write_path.display().to_string(),
            apply_target: plan
                .apply_target
                .as_ref()
                .map(|path| path.display().to_string()),
            source_saved: false,
            written_digest: None,
            via_chezmoi: plan.via_chezmoi,
            chezmoi_applied: false,
            apply_error: None,
            conflict,
        });
    }

    let mut chezmoi_applied = false;
    let mut apply_error = None;
    if plan.via_chezmoi {
        if let Some(target) = plan.apply_target.as_deref() {
            match run_apply(target) {
                Ok(()) => chezmoi_applied = true,
                Err(error) => apply_error = Some(error),
            }
        }
    }
    Ok(ApplyResponseWire {
        read_path: plan.read_path.display().to_string(),
        write_path: plan.write_path.display().to_string(),
        apply_target: plan
            .apply_target
            .as_ref()
            .map(|path| path.display().to_string()),
        source_saved: true,
        written_digest,
        via_chezmoi: plan.via_chezmoi,
        chezmoi_applied,
        apply_error,
        conflict: None,
    })
}

fn plan_response(plan: &MutationPlan) -> MutationPlanResponseWire {
    MutationPlanResponseWire {
        read_path: plan.read_path.display().to_string(),
        write_path: plan.write_path.display().to_string(),
        apply_target: plan
            .apply_target
            .as_ref()
            .map(|path| path.display().to_string()),
        via_chezmoi: plan.via_chezmoi,
        use_chezmoi: plan.use_chezmoi,
        before_digest: plan.before_digest.clone(),
        after_digest: plan.after_digest.clone(),
        unified_diff: plan.unified_diff.clone(),
        rewritten_callers: plan.rewritten_callers.clone(),
        inbound_callers: plan.inbound_callers.clone(),
        diagnostics: plan.diagnostics.clone(),
    }
}

fn make_spec(
    request: &SnipstopMutationRequestWire,
) -> Result<SnippetSpec, SnipstopBridgeError> {
    let body = request
        .body
        .clone()
        .ok_or(SnipstopBridgeError::MissingField("body"))?;
    let match_mode = parse_match_mode(&request.match_mode)?;
    Ok(SnippetSpec::Detailed(SnippetDetails {
        body,
        match_mode,
        capitalize: request.capitalize,
        description: request.description.clone(),
        direct_tab: request.direct_tab,
    }))
}

pub fn render_snipstop_entry_yaml(
    request: &RenderEntryRequestWire,
) -> Result<Vec<String>, SnipstopBridgeError> {
    let spec = make_spec(&SnipstopMutationRequestWire {
        config_path: String::new(),
        project_overlay_path: None,
        scope: "global".into(),
        trigger: Some(request.trigger.clone()),
        body: Some(request.body.clone()),
        match_mode: request.match_mode.clone(),
        capitalize: request.capitalize,
        description: request.description.clone(),
        direct_tab: request.direct_tab,
        force: false,
        strict_missing_targets: false,
        from_scope: None,
        from_trigger: None,
        to_scope: None,
        to_trigger: None,
        expected_digest: None,
    })?;
    Ok(yaml_edit::render_snippet_entry_lines(
        &request.trigger,
        &spec,
        request.entry_indent,
    ))
}

pub fn snipstop_lookup_trigger(
    request: &LookupRequestWire,
) -> Result<LookupResult, SnipstopBridgeError> {
    let options = LoadOptions {
        config_path: request.config_path.as_deref().map(PathBuf::from),
        project_dir: request.project_dir.as_deref().map(PathBuf::from),
        scope: Some("sase".to_string()),
        profile: None,
    };
    let loaded = LoadedCatalog::load(&options)?;
    Ok(lookup_trigger(&request.query, &loaded.composed))
}

fn parse_scope(scope: &str) -> SnippetScope {
    if scope == "global" {
        SnippetScope::Global
    } else {
        SnippetScope::Named(scope.to_string())
    }
}

fn parse_match_mode(mode: &str) -> Result<MatchMode, SnipstopBridgeError> {
    match mode {
        "word" => Ok(MatchMode::Word),
        "suffix" => Ok(MatchMode::Suffix),
        other => Err(SnipstopBridgeError::InvalidMatchMode(other.to_string())),
    }
}

fn load_optional_config(
    path: Option<&str>,
) -> Result<Option<ConfigFile>, SnipstopBridgeError> {
    path.map(|path| {
        let path = Path::new(path);
        let text = match fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(None)
            }
            Err(source) => {
                return Err(SnipstopBridgeError::Read {
                    path: path.to_path_buf(),
                    source,
                })
            }
        };
        ConfigFile::from_yaml_str(&text)
            .map(Some)
            .map_err(Into::into)
    })
    .transpose()
    .map(Option::flatten)
}

fn read_optional(path: &Path) -> Result<Vec<u8>, SnipstopBridgeError> {
    match fs::read(path) {
        Ok(bytes) => Ok(bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Ok(Vec::new())
        }
        Err(source) => Err(SnipstopBridgeError::Read {
            path: path.to_path_buf(),
            source,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(config_path: &Path) -> SnipstopMutationRequestWire {
        SnipstopMutationRequestWire {
            config_path: config_path.display().to_string(),
            project_overlay_path: None,
            scope: "global".into(),
            trigger: Some("todo".into()),
            body: Some("Done $1$0".into()),
            match_mode: "word".into(),
            capitalize: None,
            description: None,
            direct_tab: None,
            force: false,
            strict_missing_targets: false,
            from_scope: None,
            from_trigger: None,
            to_scope: None,
            to_trigger: None,
            expected_digest: None,
        }
    }

    #[test]
    fn load_catalog_uses_sase_scope_and_rich_capture_metadata() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("snippets.yml");
        fs::write(
            &path,
            "version: 1\nsnippets:\n  demo: 'Hello $1$0'\n  --:\n    body: '—$0'\n    match: suffix\nscopes:\n  sase:\n    greet: 'Hello ${1:team}!$0'\n    project_note: '#{project}'\n",
        )
        .unwrap();
        let loaded = load_snipstop_catalog(&SnipstopCatalogRequestWire {
            config_path: Some(path.display().to_string()),
            project_dir: None,
        })
        .unwrap();

        let demo = loaded
            .entries
            .iter()
            .find(|entry| entry.trigger == "demo")
            .unwrap();
        assert!(demo.capture_eligible);
        assert_eq!(demo.capture_field_count, 1);
        let greet = loaded
            .entries
            .iter()
            .find(|entry| entry.trigger == "greet")
            .unwrap();
        assert_eq!(greet.capture_omission_reason.as_deref(), Some("scoped"));
        let suffix = loaded
            .entries
            .iter()
            .find(|entry| entry.trigger == "--")
            .unwrap();
        assert_eq!(suffix.match_mode, "suffix");
    }

    #[test]
    fn capture_field_count_includes_composed_stops() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("snippets.yml");
        fs::write(
            &path,
            "version: 1\nsnippets:\n  sub: 'Hi $1'\n  greet: '#[sub] $2$0'\n",
        )
        .unwrap();
        let loaded = load_snipstop_catalog(&SnipstopCatalogRequestWire {
            config_path: Some(path.display().to_string()),
            project_dir: None,
        })
        .unwrap();
        assert_eq!(loaded.schema_version, SNIPSTOP_WIRE_SCHEMA_VERSION);
        let greet = loaded
            .entries
            .iter()
            .find(|entry| entry.trigger == "greet")
            .unwrap();
        assert!(greet.capture_eligible);
        assert_eq!(greet.capture_field_count, 2);
    }

    #[test]
    fn move_plan_rewrites_scoped_callers_and_delete_guards_inbound_calls() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("snippets.yml");
        fs::write(
            &path,
            "version: 1\nsnippets:\n  demo: 'Demo'\nscopes:\n  sase:\n    helper: 'Helper'\n    greet: 'Use #[helper] now'\n",
        )
        .unwrap();

        let mut move_request = request(&path);
        move_request.scope = "sase".into();
        move_request.trigger = Some("helper".into());
        move_request.from_scope = Some("sase".into());
        move_request.from_trigger = Some("helper".into());
        move_request.to_scope = Some("global".into());
        move_request.to_trigger = Some("helper_public".into());
        let plan = plan_snipstop_move(&move_request).unwrap();
        assert!(plan
            .rewritten_callers
            .iter()
            .any(|caller| caller.trigger == "greet"));
        assert!(plan.unified_diff.contains("#[helper_public]"));

        let mut delete_request = request(&path);
        delete_request.trigger = Some("demo".into());
        fs::write(
            &path,
            "version: 1\nsnippets:\n  demo: 'Demo'\n  greet: 'Use #[demo] now'\n",
        )
        .unwrap();
        assert!(matches!(
            plan_snipstop_delete(&delete_request),
            Err(SnipstopBridgeError::Edit(
                EditError::HasInboundCallers { .. }
            ))
        ));
    }

    #[test]
    fn apply_reports_stale_digest_as_structured_conflict() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("snippets.yml");
        let original = "version: 1\nsnippets: {}\n";
        fs::write(&path, original).unwrap();
        let mut request = request(&path);
        request.expected_digest =
            Some(snipstop_content_digest(original.as_bytes()));
        fs::write(&path, format!("{original}# concurrent edit\n")).unwrap();

        let result = apply_snipstop_upsert(&request).unwrap();
        assert!(!result.source_saved);
        let conflict = result.conflict.unwrap();
        assert_eq!(conflict.path, path.display().to_string());
        assert_ne!(conflict.expected, conflict.actual);
    }

    #[test]
    fn chezmoi_apply_failure_reports_saved_source_for_one_key_retry() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("snippets.yml");
        fs::write(&path, "before").unwrap();
        let plan = MutationPlan {
            read_path: path.clone(),
            write_path: path.clone(),
            apply_target: Some(temp.path().join("target")),
            via_chezmoi: true,
            use_chezmoi: true,
            before_text: "before".into(),
            after_text: "after".into(),
            before_digest: snipstop_content_digest(b"before"),
            after_digest: snipstop_content_digest(b"after"),
            unified_diff: String::new(),
            rewritten_callers: Vec::new(),
            inbound_callers: Vec::new(),
            diagnostics: Vec::new(),
        };
        let result = apply_plan_with_runner(&plan, &plan.before_digest, |_| {
            Err("synthetic chezmoi failure".to_string())
        })
        .unwrap();
        assert!(result.source_saved);
        assert!(!result.chezmoi_applied);
        assert_eq!(
            result.apply_error.as_deref(),
            Some("synthetic chezmoi failure")
        );
        assert_eq!(fs::read_to_string(path).unwrap(), "after");
    }

    #[cfg(unix)]
    #[test]
    fn atomic_apply_accepts_a_directory_reached_through_a_symlink() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let real = temp.path().join("real");
        let linked = temp.path().join("linked");
        fs::create_dir(&real).unwrap();
        symlink(&real, &linked).unwrap();
        let path = linked.join("snippets.yml");
        let mut request = request(&path);
        request.trigger = Some("demo".into());

        let result = apply_snipstop_upsert(&request).unwrap();
        assert!(result.source_saved);
        assert!(real.join("snippets.yml").is_file());
    }
}
