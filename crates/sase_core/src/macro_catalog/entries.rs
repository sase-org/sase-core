use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    path::{Path, PathBuf},
};

use crate::editor::MacroInputHint;
use crate::{
    content_layout::MEMORY_NAMESPACE_SEGMENT, EditorMacroCatalogRequestWire,
    EditorMacroCatalogResponseWire, EditorSnippetCatalogRequestWire,
    EditorSnippetCatalogResponseWire, EditorSnippetCatalogStatsWire,
    EditorSnippetEntryWire, MobileHelperProjectContextWire,
    MobileHelperProjectScopeWire, MobileHelperResultWire,
    MobileHelperSkippedWire, MobileHelperStatusWire,
    MobileMacroCatalogEntryWire, MobileMacroCatalogStatsWire,
    MobileMacroInputWire, EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
};

use sha2::{Digest, Sha256};
use snipstop_core::catalog::{
    compose_catalog, validate_trigger_for_mode, MatchMode, SnippetDefinition,
    SnippetScope,
};
use snipstop_core::config::{
    resolve_config_path, LoadOptions, LoadedCatalog, PROJECT_OVERLAY_FILENAME,
};

use super::definition::filter_structured_sources;
use super::loader::CatalogLoader;
use super::types::*;
pub fn load_editor_macro_catalog(
    request: &EditorMacroCatalogRequestWire,
    options: &MacroCatalogLoadOptions,
) -> Result<EditorMacroCatalogResponseWire, MacroCatalogLoadError> {
    let root_dir = options.root_dir.clone().or_else(|| env::current_dir().ok());
    let mut options = options.clone();
    options.root_dir = root_dir;
    let loader = CatalogLoader::new(&options);
    let canonical_project =
        loader.canonical_project(request.project.as_deref());
    let entries = filter_structured_sources(
        loader.gather_structured_sources(canonical_project.as_deref())?,
        request,
        canonical_project.as_deref(),
    );
    let total_count = entries.len() as u64;
    let limited = request
        .limit
        .map(|limit| entries.iter().take(limit as usize).collect::<Vec<_>>())
        .unwrap_or_else(|| entries.iter().collect());
    let wire_entries = limited
        .into_iter()
        .map(|entry| structured_entry(entry, &loader))
        .collect::<Vec<_>>();

    Ok(EditorMacroCatalogResponseWire {
        schema_version: SCHEMA_VERSION,
        result: MobileHelperResultWire {
            status: MobileHelperStatusWire::Success,
            message: Some(format!("loaded {} macro(s)", wire_entries.len())),
            warnings: loader.placement_warnings(),
            skipped: Vec::<MobileHelperSkippedWire>::new(),
            partial_failure_count: None,
        },
        context: MobileHelperProjectContextWire {
            project: request.project.clone(),
            scope: if request.project.is_some() {
                MobileHelperProjectScopeWire::Explicit
            } else {
                MobileHelperProjectScopeWire::AllKnown
            },
        },
        stats: MobileMacroCatalogStatsWire {
            total_count,
            project_count: entries
                .iter()
                .filter_map(|entry| entry.project.as_deref())
                .collect::<BTreeSet<_>>()
                .len() as u64,
            skill_count: entries.iter().filter(|entry| entry.is_skill).count()
                as u64,
            memory_count: entries
                .iter()
                .filter(|entry| entry.memory_type.is_some())
                .count() as u64,
            pdf_requested: request.include_pdf,
        },
        entries: wire_entries,
        catalog_attachment: None,
    })
}

pub fn load_editor_snippet_catalog(
    request: &EditorSnippetCatalogRequestWire,
    options: &MacroCatalogLoadOptions,
) -> Result<EditorSnippetCatalogResponseWire, MacroCatalogLoadError> {
    load_editor_snippet_catalog_tracking_files(request, options, |_| {})
}

/// Report each Snipstop input before reading it, including missing files,
/// so a cache can detect changes during a load and later file creation.
pub fn load_editor_snippet_catalog_tracking_files(
    request: &EditorSnippetCatalogRequestWire,
    options: &MacroCatalogLoadOptions,
    mut track_file: impl FnMut(&Path),
) -> Result<EditorSnippetCatalogResponseWire, MacroCatalogLoadError> {
    let root_dir = options.root_dir.clone().or_else(|| env::current_dir().ok());
    let mut options = options.clone();
    options.root_dir = root_dir.clone();
    let loader = CatalogLoader::new(&options);
    let canonical_project =
        loader.canonical_project(request.project.as_deref());

    // Read-only macro overlay is the base layer. Snipstop definitions overlay
    // on top so Snipstop wins on trigger collisions. Legacy `ace.snippets`
    // is never read or merged.
    let mut macro_entries_by_trigger =
        BTreeMap::<String, EditorSnippetEntryWire>::new();
    let mut macro_definitions = Vec::<SnippetDefinition>::new();
    for macro_entry in loader
        .load_all_macros(canonical_project.as_deref())?
        .values()
    {
        let Some(entry) = snippet_entry_from_macro(macro_entry) else {
            continue;
        };
        if macro_entries_by_trigger.contains_key(&entry.trigger) {
            continue;
        }
        macro_definitions.push(SnippetDefinition {
            trigger: entry.trigger.clone(),
            template: entry.template.clone(),
            scope: SnippetScope::Global,
            match_mode: MatchMode::Word,
            capitalize: None,
        });
        macro_entries_by_trigger.insert(entry.trigger.clone(), entry);
    }
    let macro_overlay_digest = macro_overlay_digest(&macro_entries_by_trigger);

    let config_path = resolve_config_path(None)
        .map_err(|error| MacroCatalogLoadError::Read(error.to_string()))?
        .path;
    track_file(&config_path);
    let project_dir = resolve_snipstop_project_dir(
        &loader,
        canonical_project.as_deref(),
        track_file,
    );
    let loaded = LoadedCatalog::load(&LoadOptions {
        config_path: Some(config_path),
        project_dir,
        scope: Some("sase".to_string()),
        profile: None,
    })
    .map_err(|error| MacroCatalogLoadError::Read(error.to_string()))?;

    let capitalize_aliases = loaded.config.settings.capitalize_aliases;
    let mut combined = BTreeMap::<String, SnippetDefinition>::new();
    for definition in macro_definitions {
        combined.insert(definition.trigger.clone(), definition);
    }
    for (trigger, definition) in &loaded.composed.definitions {
        combined.insert(trigger.clone(), definition.clone());
    }
    let composed = compose_catalog(combined.into_values(), capitalize_aliases);

    let mut entries_by_trigger =
        BTreeMap::<String, EditorSnippetEntryWire>::new();
    for (trigger, definition) in &composed.definitions {
        let validation =
            validate_trigger_for_mode(trigger, definition.match_mode);
        if !validation.valid {
            continue;
        }
        let template = composed
            .templates
            .get(trigger)
            .cloned()
            .unwrap_or_else(|| definition.template.clone());
        if let Some(metadata) = loaded.metadata.get(trigger) {
            let source_path_display = metadata
                .source_path
                .as_deref()
                .map(display_snipstop_path)
                .or_else(|| {
                    loaded.config_path.as_deref().map(display_snipstop_path)
                });
            entries_by_trigger.insert(
                trigger.clone(),
                EditorSnippetEntryWire {
                    trigger: trigger.clone(),
                    template,
                    source: "snipstop".to_string(),
                    macro_name: None,
                    description: metadata.description.clone(),
                    source_path_display,
                    match_mode: definition.match_mode.to_string(),
                    scope: Some(definition.scope.name().to_string()),
                },
            );
        } else if let Some(macro_entry) =
            macro_entries_by_trigger.get(trigger).cloned()
        {
            let mut entry = macro_entry;
            entry.template = template;
            entries_by_trigger.insert(trigger.clone(), entry);
        }
    }
    for (alias, source) in &composed.alias_provenance {
        if entries_by_trigger.contains_key(alias) {
            continue;
        }
        let validation =
            composed.triggers.get(alias).cloned().unwrap_or_else(|| {
                validate_trigger_for_mode(alias, MatchMode::Word)
            });
        if !validation.valid {
            continue;
        }
        if let Some(source_entry) = entries_by_trigger.get(source).cloned() {
            let mut alias_entry = source_entry;
            alias_entry.trigger = alias.clone();
            if let Some(template) = composed.templates.get(alias) {
                alias_entry.template = template.clone();
            }
            entries_by_trigger.insert(alias.clone(), alias_entry);
        } else if let Some(macro_entry) =
            macro_entries_by_trigger.get(source).cloned()
        {
            let mut alias_entry = macro_entry;
            alias_entry.trigger = alias.clone();
            if let Some(template) = composed.templates.get(alias) {
                alias_entry.template = template.clone();
            }
            entries_by_trigger.insert(alias.clone(), alias_entry);
        }
    }

    let revision = Some(combined_revision_digest(
        &loaded.revision_digest,
        &macro_overlay_digest,
    ));
    let entries = entries_by_trigger.into_values().collect::<Vec<_>>();
    Ok(EditorSnippetCatalogResponseWire {
        schema_version: EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
        result: MobileHelperResultWire {
            status: MobileHelperStatusWire::Success,
            message: Some(format!("loaded {} snippet(s)", entries.len())),
            warnings: Vec::new(),
            skipped: Vec::<MobileHelperSkippedWire>::new(),
            partial_failure_count: None,
        },
        context: MobileHelperProjectContextWire {
            project: request.project.clone(),
            scope: if request.project.is_some() {
                MobileHelperProjectScopeWire::Explicit
            } else {
                MobileHelperProjectScopeWire::AllKnown
            },
        },
        stats: EditorSnippetCatalogStatsWire {
            total_count: entries.len() as u64,
        },
        revision,
        entries,
    })
}

fn macro_overlay_digest(
    entries: &BTreeMap<String, EditorSnippetEntryWire>,
) -> String {
    let mut hasher = Sha256::new();
    for (trigger, entry) in entries {
        hasher.update(trigger.as_bytes());
        hasher.update([0u8]);
        hasher.update(entry.template.as_bytes());
        hasher.update([0u8]);
    }
    hex::encode(hasher.finalize())
}

fn combined_revision_digest(revision: &str, macro_digest: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(revision.as_bytes());
    hasher.update([0u8]);
    hasher.update(macro_digest.as_bytes());
    hex::encode(hasher.finalize())
}

fn resolve_snipstop_project_dir(
    loader: &CatalogLoader,
    canonical_project: Option<&str>,
    mut track_file: impl FnMut(&Path),
) -> Option<PathBuf> {
    let mut has_overlay = |root: &Path| {
        let candidate = root.join(PROJECT_OVERLAY_FILENAME);
        track_file(&candidate);
        candidate.is_file()
    };

    if let Some(project) = canonical_project {
        let workspace = loader.known_workspaces.get(project)?;
        return has_overlay(workspace).then(|| workspace.clone());
    }

    if let Some(project) = loader.root_project() {
        if let Some(workspace) = loader.known_workspaces.get(project) {
            if has_overlay(workspace) {
                return Some(workspace.clone());
            }
        }
    }

    if let Some(root) = loader.root_dir.as_deref() {
        let is_sase_root = root.join(".sase").is_dir()
            || root.join("sase").join("sase.yml").is_file();
        if is_sase_root && has_overlay(root) {
            return Some(root.to_path_buf());
        }
    }
    None
}

fn display_snipstop_path(path: &std::path::Path) -> String {
    if let Ok(home) = std::env::var("HOME") {
        let home_path = std::path::PathBuf::from(home);
        if let Ok(relative) = path.strip_prefix(&home_path) {
            return format!("~/{}", relative.display());
        }
    }
    path.display().to_string()
}

pub(super) fn structured_entry(
    entry: &StructuredSource,
    loader: &CatalogLoader,
) -> MobileMacroCatalogEntryWire {
    let kind = workflow_kind(&entry.workflow);
    let reference_prefix = workflow_reference_prefix(&entry.workflow);
    MobileMacroCatalogEntryWire {
        name: entry.name.clone(),
        display_label: display_label(&entry.name),
        insertion: Some(format!("{reference_prefix}{}", entry.name)),
        reference_prefix: Some(reference_prefix.to_string()),
        kind: Some(entry_kind_value(entry, kind).to_string()),
        description: entry.description.clone(),
        source_bucket: entry.bucket.clone(),
        project: entry.project.clone(),
        tags: entry.workflow.tags.iter().cloned().collect(),
        task_dispatch: entry.workflow.task_dispatch.clone(),
        input_signature: format_inputs(&entry.workflow.inputs),
        inputs: structured_inputs(&entry.workflow.inputs),
        is_skill: entry.is_skill,
        skill_name: entry.skill_name.clone(),
        memory_type: entry.memory_type,
        content_preview: content_preview(&entry.content),
        source_path_display: loader.source_path_display(entry),
        definition_path: loader.definition_path(entry),
        definition_range: loader.definition_range(entry),
    }
}

fn structured_inputs(inputs: &[CatalogInput]) -> Vec<MobileMacroInputWire> {
    inputs
        .iter()
        .filter(|input| !input.is_step_input)
        .enumerate()
        .map(|(position, input)| MobileMacroInputWire {
            name: input.name.clone(),
            r#type: input.type_name.clone(),
            description: input.description.clone(),
            required: input.required,
            default_display: input.default_display.clone(),
            position: position as u32,
            repeatable: input.repeatable,
            keyword_only: input.keyword_only,
            choices: input.choices.clone(),
            named_type: input.named_type.clone(),
            value_role: input.value_role.clone(),
        })
        .collect()
}

pub(super) fn input_hint(
    position: usize,
    input: &CatalogInput,
) -> MacroInputHint {
    MacroInputHint {
        name: input.name.clone(),
        r#type: input.type_name.clone(),
        description: input.description.clone(),
        required: input.required,
        default_display: input.default_display.clone(),
        position: position as u32,
        repeatable: input.repeatable,
        keyword_only: input.keyword_only,
        choices: input.choices.clone(),
        named_type: input.named_type.clone(),
        value_role: input.value_role.clone(),
    }
}

fn format_inputs(inputs: &[CatalogInput]) -> Option<String> {
    let rows = inputs
        .iter()
        .filter(|input| !input.is_step_input)
        .map(|input| {
            let optional = if input.required { "" } else { "?" };
            let repeatable = if input.repeatable { "…" } else { "" };
            let hint = input_hint(0, input);
            let label =
                crate::editor::macro_arg_choices::macro_input_type_label(&hint);
            let keyword_only = if input.keyword_only { "=" } else { "" };
            format!(
                "{}{repeatable}{keyword_only}{optional}: {}",
                input.name, label
            )
        })
        .collect::<Vec<_>>();
    if rows.is_empty() {
        None
    } else {
        Some(format!("({})", rows.join(", ")))
    }
}

fn display_label(name: &str) -> String {
    let label = name.replace(['_', '-'], " ").trim().to_string();
    if label.is_empty() {
        name.to_string()
    } else {
        label
    }
}

fn content_preview(content: &str) -> Option<String> {
    let text = content.trim();
    if text.is_empty() {
        return None;
    }
    let mut iter = text.chars();
    let preview = iter
        .by_ref()
        .take(MAX_CONTENT_PREVIEW_CHARS)
        .collect::<String>();
    if iter.next().is_some() {
        Some(format!("{}...", preview.trim_end()))
    } else {
        Some(preview)
    }
}

fn workflow_kind(workflow: &CatalogWorkflow) -> WorkflowKind {
    let prompt_part_count = workflow
        .steps
        .iter()
        .filter(|step| step.kind == StepKind::PromptPart)
        .count();
    if workflow.steps.len() == 1 && prompt_part_count == 1 {
        WorkflowKind::SimpleMacro
    } else if prompt_part_count > 0 {
        WorkflowKind::EmbeddableWorkflow
    } else {
        WorkflowKind::StandaloneWorkflow
    }
}

/// User-facing kind for one catalog entry.
///
/// An xprompt memory renders as `memory` rather than as an ordinary xprompt;
/// `source_bucket` still carries provenance.
fn entry_kind_value(
    entry: &StructuredSource,
    kind: WorkflowKind,
) -> &'static str {
    if entry.memory_type.is_some() {
        return MEMORY_NAMESPACE_SEGMENT;
    }
    workflow_kind_value(kind)
}

fn workflow_kind_value(kind: WorkflowKind) -> &'static str {
    match kind {
        WorkflowKind::SimpleMacro => "macro",
        WorkflowKind::EmbeddableWorkflow => "embeddable_workflow",
        WorkflowKind::StandaloneWorkflow => "standalone_workflow",
    }
}

fn workflow_reference_prefix(workflow: &CatalogWorkflow) -> &'static str {
    match workflow_kind(workflow) {
        WorkflowKind::StandaloneWorkflow => "#!",
        _ => "#",
    }
}

pub(super) fn workflow_prompt_part(workflow: &CatalogWorkflow) -> String {
    workflow
        .steps
        .iter()
        .find_map(|step| step.prompt_part.clone())
        .unwrap_or_default()
}

fn snippet_entry_from_macro(
    xprompt: &CatalogMacro,
) -> Option<EditorSnippetEntryWire> {
    let snippet = xprompt.snippet.as_ref()?;
    let trigger = match snippet {
        CatalogSnippet::Enabled => xprompt
            .name
            .rsplit_once('/')
            .map(|(_, name)| name)
            .unwrap_or(xprompt.name.as_str())
            .to_string(),
        CatalogSnippet::Trigger(trigger) => trigger.clone(),
    };
    if !validate_trigger_for_mode(&trigger, MatchMode::Word).valid {
        return None;
    }
    let template =
        macro_to_snippet_template(&xprompt.content, &xprompt.inputs)?;
    Some(EditorSnippetEntryWire {
        trigger,
        template,
        source: "macro".to_string(),
        macro_name: Some(xprompt.name.clone()),
        description: xprompt.description.clone(),
        source_path_display: xprompt.source_path.clone(),
        match_mode: "word".to_string(),
        scope: None,
    })
}

fn macro_to_snippet_template(
    content: &str,
    inputs: &[CatalogInput],
) -> Option<String> {
    if content.contains("{%") || content.contains("{#") {
        return None;
    }

    let mut tabstop = 1usize;
    let mut input_values = BTreeMap::<&str, String>::new();
    for input in inputs.iter().filter(|input| !input.is_step_input) {
        let value = if input.required {
            let value = format!("${tabstop}");
            tabstop += 1;
            value
        } else {
            input.default_value.clone().unwrap_or_default()
        };
        input_values.insert(input.name.as_str(), value);
    }

    let mut rendered = String::new();
    let mut rest = content;
    while let Some(start) = rest.find("{{") {
        rendered.push_str(&rest[..start]);
        let after_start = &rest[start + 2..];
        let end = after_start.find("}}")?;
        let expr = after_start[..end].trim();
        if expr.is_empty() {
            return None;
        }
        let value = input_values.get(expr)?;
        rendered.push_str(value);
        rest = &after_start[end + 2..];
    }
    rendered.push_str(rest);

    Some(format!("{}$0", replace_legacy_placeholders(&rendered)))
}

fn replace_legacy_placeholders(content: &str) -> String {
    let mut rendered = String::new();
    let mut rest = content;
    while let Some(start) = rest.find('{') {
        rendered.push_str(&rest[..start]);
        let after_start = &rest[start + 1..];
        let Some(end) = after_start.find('}') else {
            rendered.push_str(&rest[start..]);
            return rendered;
        };
        let placeholder = &after_start[..end];
        if let Some(replacement) = legacy_placeholder_replacement(placeholder) {
            rendered.push_str(&replacement);
        } else {
            rendered.push('{');
            rendered.push_str(placeholder);
            rendered.push('}');
        }
        rest = &after_start[end + 1..];
    }
    rendered.push_str(rest);
    rendered
}

fn legacy_placeholder_replacement(placeholder: &str) -> Option<String> {
    let (number, default) = placeholder
        .split_once(':')
        .map(|(number, default)| (number, Some(default)))
        .unwrap_or((placeholder, None));
    if number.is_empty() || !number.chars().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    Some(
        default
            .map(str::to_string)
            .unwrap_or_else(|| format!("${number}")),
    )
}
