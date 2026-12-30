use super::actions::{detect_recent_paren_insertion, document_eligible};
use super::catalogs::{
    artifact_ref_catalog_signature, glossary_catalog_signature,
    load_artifact_ref_catalog, load_glossary_catalog,
};
use super::state::{
    ArtifactRefCache, ArtifactRefCatalog, ArtifactRefCatalogProject,
    CachedArtifactRefPayload, DocumentContext, GlossaryCache, GlossaryCatalog,
    MacroLspServer, OpenDocument, ServerConfig,
};
use super::*;
use sase_core::editor::sase_block::{
    analyze_sase_block, scan_sase_block, SaseBlockCatalogsWire,
};
use sase_core::project_tag::{resolve_project_tag, ProjectTagResolutionWire};

impl MacroLspServer {
    pub(super) fn current_config(&self) -> ServerConfig {
        self.config
            .read()
            .map(|config| config.clone())
            .unwrap_or_default()
    }

    pub(super) fn artifact_ref_catalog(
        &self,
        path: Option<&Path>,
    ) -> ArtifactRefCatalog {
        let signature = artifact_ref_catalog_signature(path);
        let now = Instant::now();
        if let Ok(cache) = self.artifact_ref_cache.read() {
            let fresh = cache.signature.as_ref() == Some(&signature)
                && cache.loaded_at.is_some_and(|loaded_at| {
                    now.saturating_duration_since(loaded_at)
                        < ARTIFACT_REF_CACHE_TTL
                });
            if fresh {
                return cache.catalog.clone();
            }
        }

        let catalog = load_artifact_ref_catalog(path);
        if let Ok(mut cache) = self.artifact_ref_cache.write() {
            cache.signature = Some(signature);
            cache.loaded_at = Some(now);
            cache.catalog = catalog.clone();
            cache.payloads.clear();
        }
        catalog
    }

    pub(super) fn glossary_catalog(
        &self,
        path: Option<&Path>,
    ) -> GlossaryCatalog {
        let signature = glossary_catalog_signature(path);
        let now = Instant::now();
        if let Ok(cache) = self.glossary_cache.read() {
            let fresh = cache.signature.as_ref() == Some(&signature)
                && cache.loaded_at.is_some_and(|loaded_at| {
                    now.saturating_duration_since(loaded_at)
                        < GLOSSARY_CACHE_TTL
                });
            if fresh {
                return cache.catalog.clone();
            }
        }

        let catalog = load_glossary_catalog(path);
        if let Ok(mut cache) = self.glossary_cache.write() {
            cache.signature = Some(signature);
            cache.loaded_at = Some(now);
            cache.catalog = catalog.clone();
        }
        catalog
    }

    pub(super) fn cached_at_reference_payload_inventory(
        &self,
        context: &AtReferenceContextWire,
        project: &ArtifactRefCatalogProject,
    ) -> Option<Arc<CachedArtifactRefPayload>> {
        if context.stage != AtReferenceStage::Payload {
            return None;
        }
        let kind = context.kind.as_deref()?;
        if kind == "bug" {
            return None;
        }
        let key = (project.key.clone(), kind.to_string());
        if let Ok(cache) = self.artifact_ref_cache.read() {
            if let Some(payload) = cache.payloads.get(&key) {
                return Some(Arc::clone(payload));
            }
        }

        let Ok(inventory) =
            editor_build_artifact_ref_payload_inventory(kind, &project.context)
        else {
            return None;
        };
        let payload = Arc::new(CachedArtifactRefPayload {
            index: AtReferencePayloadIndex::new(inventory.payloads),
            truncated_payloads: inventory.truncated_payloads,
        });
        if let Ok(mut cache) = self.artifact_ref_cache.write() {
            return Some(Arc::clone(
                cache
                    .payloads
                    .entry(key)
                    .or_insert_with(|| Arc::clone(&payload)),
            ));
        }
        Some(payload)
    }

    pub(super) fn invalidate_artifact_ref_cache(&self) {
        if let Ok(mut cache) = self.artifact_ref_cache.write() {
            *cache = ArtifactRefCache::default();
        }
    }

    pub(super) fn invalidate_glossary_cache(&self) {
        if let Ok(mut cache) = self.glossary_cache.write() {
            *cache = GlossaryCache::default();
        }
    }

    pub(super) fn open_document(
        &self,
        uri: &Uri,
        language_id: String,
        text: String,
    ) -> OpenDocument {
        let config = self.current_config();
        OpenDocument {
            eligible: document_eligible(uri, &language_id, &config),
            language_id,
            context: document_context(uri, &text),
            text,
            recent_paren_insertion: None,
            generation: 0,
            served_spacers: Vec::new(),
            pending_spacer: None,
            confirmed_spacer: None,
        }
    }

    pub(super) fn changed_document(
        &self,
        uri: &Uri,
        language_id: String,
        text: String,
        previous: Option<&OpenDocument>,
    ) -> OpenDocument {
        let config = self.current_config();
        let recent_paren_insertion = previous.and_then(|document| {
            detect_recent_paren_insertion(
                &document.text,
                &text,
                document.recent_paren_insertion,
            )
        });
        let generation = previous
            .map(|document| document.generation.wrapping_add(1))
            .unwrap_or(0);
        let served_spacers = previous
            .map(|document| document.served_spacers.clone())
            .unwrap_or_default();
        let mut pending_spacer =
            previous.and_then(|document| document.pending_spacer.clone());
        let mut confirmed_spacer =
            previous.and_then(|document| document.confirmed_spacer.clone());
        // Promote a pending acceptance when the new text contains its owned
        // spacer (plain acceptance, or a coalesced acceptance plus `(`/`()`).
        // Discard it when the new text no longer matches (stale/unrelated).
        if let Some(pending) = pending_spacer.clone() {
            let confirmed = super::spacer::AcceptArgs {
                uri: uri.to_string(),
                reference_text: pending.reference_text.clone(),
                reference_start: pending.reference_start,
                spacer_start: pending.spacer_start,
                has_optional_inputs: pending.has_optional_inputs,
            }
            .to_confirmed();
            if super::spacer::owned_spacer_byte(&text, &confirmed).is_some() {
                confirmed_spacer = Some(confirmed);
            } else {
                // Coalesced acceptance plus opener still contains the owned
                // space; `owned_spacer_byte` already covers `(` / `()` since
                // it only checks the reference plus single space prefix.
                // Anything else is stale.
            }
            // Pending is one-shot: it is consumed by this change either way.
            pending_spacer = None;
        }
        // Fold confirmed state across document changes. A normalized deletion
        // acknowledgement clears it; a still-owned spacer (plain or with an
        // opener) keeps it so completion and formatting cannot consume one
        // another's evidence; anything else invalidates it.
        if let Some(confirmed) = confirmed_spacer.clone() {
            if super::spacer::is_normalized_after_deletion(&text, &confirmed)
                || super::spacer::owned_spacer_byte(&text, &confirmed).is_none()
            {
                confirmed_spacer = None;
            }
        }
        OpenDocument {
            eligible: document_eligible(uri, &language_id, &config),
            language_id,
            context: document_context(uri, &text),
            text,
            recent_paren_insertion,
            generation,
            served_spacers,
            pending_spacer,
            confirmed_spacer,
        }
    }

    pub(super) fn document_for_uri(&self, uri: &Uri) -> Option<OpenDocument> {
        self.documents
            .read()
            .ok()
            .and_then(|documents| documents.get(&uri.to_string()).cloned())
    }

    /// Resolve the project for one open document. Virtual URI selectors and
    /// leading SASE-block project references are resolved only through the
    /// materialized project catalog. A bad explicit selector disables
    /// project catalogs for this document instead of falling back to the
    /// server workspace.
    pub(super) fn config_for_document(
        &self,
        context: &DocumentContext,
        text: &str,
    ) -> (ServerConfig, Option<Diagnostic>) {
        let mut config = self.current_config();
        if !context.virtual_uri {
            return (config, None);
        }

        let vcs =
            load_vcs_project_catalog(config.vcs_project_catalog.as_deref());
        let selected_target = if context.sase_block {
            let discovery = analyze_sase_block(
                text,
                &SaseBlockCatalogsWire {
                    project_targets: vcs.project_tags.clone(),
                    macros: Vec::new(),
                    macro_bodies: Default::default(),
                },
            );
            let leading = discovery
                .project_refs
                .iter()
                .filter(|project| project.leading && !project.nested)
                .collect::<Vec<_>>();
            if !leading.is_empty() {
                if leading.len() != 1 {
                    config.catalogs_allowed = false;
                    config.project_is_document_bound = true;
                    return (config, None);
                }
                let project = leading[0];
                if !project.resolved || project.disabled || project.ambiguous {
                    config.catalogs_allowed = false;
                    config.project_is_document_bound = true;
                    return (config, None);
                }
                project.identity.as_deref().and_then(|key| {
                    vcs.project_tags.iter().find(|target| target.key == key)
                })
            } else {
                match &context.project_request {
                    Some(Ok(requested)) => {
                        match resolve_project_tag(requested, &vcs.project_tags)
                        {
                            ProjectTagResolutionWire::Resolved {
                                target_index,
                            } => vcs.project_tags.get(target_index),
                            ProjectTagResolutionWire::Ambiguous { .. } => {
                                config.catalogs_allowed = false;
                                config.project_is_document_bound = true;
                                return (
                                    config,
                                    Some(virtual_project_diagnostic(
                                        requested,
                                        "matches more than one known project",
                                    )),
                                );
                            }
                            ProjectTagResolutionWire::Unknown { .. } => {
                                config.catalogs_allowed = false;
                                config.project_is_document_bound = true;
                                return (
                                    config,
                                    Some(virtual_project_diagnostic(
                                        requested,
                                        "is not a known project",
                                    )),
                                );
                            }
                        }
                    }
                    Some(Err(reason)) => {
                        config.catalogs_allowed = false;
                        config.project_is_document_bound = true;
                        return (
                            config,
                            Some(virtual_project_diagnostic(
                                "(invalid URI value)",
                                reason,
                            )),
                        );
                    }
                    None => None,
                }
            }
        } else {
            match &context.project_request {
                Some(Ok(requested)) => {
                    match resolve_project_tag(requested, &vcs.project_tags) {
                        ProjectTagResolutionWire::Resolved { target_index } => {
                            vcs.project_tags.get(target_index)
                        }
                        ProjectTagResolutionWire::Ambiguous { .. } => {
                            config.catalogs_allowed = false;
                            config.project_is_document_bound = true;
                            return (
                                config,
                                Some(virtual_project_diagnostic(
                                    requested,
                                    "matches more than one known project",
                                )),
                            );
                        }
                        ProjectTagResolutionWire::Unknown { .. } => {
                            config.catalogs_allowed = false;
                            config.project_is_document_bound = true;
                            return (
                                config,
                                Some(virtual_project_diagnostic(
                                    requested,
                                    "is not a known project",
                                )),
                            );
                        }
                    }
                }
                Some(Err(reason)) => {
                    config.catalogs_allowed = false;
                    config.project_is_document_bound = true;
                    return (
                        config,
                        Some(virtual_project_diagnostic(
                            "(invalid URI value)",
                            reason,
                        )),
                    );
                }
                None => None,
            }
        };

        let Some(target) = selected_target else {
            // An explicit but unresolvable leading ref is already reported by
            // analyze_sase_block. Do not use the URI project or workspace as
            // a fallback for it.
            if context.sase_block
                && context.block_scan.as_ref().is_some_and(|scan| {
                    scan.project_refs
                        .iter()
                        .any(|project| project.leading && !project.nested)
                })
            {
                config.catalogs_allowed = false;
                config.project_is_document_bound = true;
            }
            return (config, None);
        };
        if target.state.as_deref() == Some("disabled") {
            config.catalogs_allowed = false;
            config.project_is_document_bound = true;
            let requested = context
                .project_request
                .as_ref()
                .and_then(|request| request.as_ref().ok())
                .map(String::as_str)
                .unwrap_or(target.name.as_str());
            return (
                config,
                Some(virtual_project_diagnostic(requested, "is disabled")),
            );
        }

        config.project = Some(target.name.clone());
        config.catalogs_allowed = true;
        config.project_is_document_bound = true;
        if let Some(workspace_dir) = target
            .workspace_dir
            .as_deref()
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
        {
            config.root_dir = Some(workspace_dir);
        }
        let storage_key = if target.key.is_empty() {
            target.name.as_str()
        } else {
            target.key.as_str()
        };
        let root_key = config
            .root_dir
            .as_deref()
            .map(|path| path.to_string_lossy().into_owned())
            .unwrap_or_else(|| "default".to_string());
        config.catalog_key = format!("{root_key}|project={storage_key}");
        (config, None)
    }
    pub(super) async fn refresh_catalog_explicit(&self) {
        self.invalidate_artifact_ref_cache();
        self.invalidate_glossary_cache();
        let mut configs = HashMap::new();
        let config = self.current_config();
        configs.insert(config.catalog_key.clone(), config);
        let open_documents = self
            .documents
            .read()
            .map(|documents| documents.values().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        for document in open_documents {
            if !document.context.virtual_uri {
                continue;
            }
            let (config, _) =
                self.config_for_document(&document.context, &document.text);
            if config.catalogs_allowed {
                configs.entry(config.catalog_key.clone()).or_insert(config);
            }
        }

        // A user refresh invalidates every project/root partition, then
        // explicitly reloads the default and currently open virtual contexts.
        // Closed contexts refresh lazily when they are opened again.
        self.catalog_cache.invalidate_all();
        let mut macro_count = 0;
        let mut snippet_count = 0;
        for config in configs.values() {
            let macro_result = self
                .catalog_cache
                .refresh_explicit_with_policy(
                    config.catalog_key.clone(),
                    config.project.clone(),
                    config.root_dir.clone(),
                    config.accept_legacy_xprompt_names,
                )
                .await;
            let snippet_result = self
                .catalog_cache
                .refresh_snippets_explicit_with_policy(
                    config.catalog_key.clone(),
                    config.project.clone(),
                    config.root_dir.clone(),
                    config.accept_legacy_xprompt_names,
                )
                .await;
            match macro_result {
                Ok(entries) => macro_count += entries.len(),
                Err(error) => self.warn_once(&error).await,
            }
            match snippet_result {
                Ok(snippets) => snippet_count += snippets.len(),
                Err(error) => self.warn_once(&error).await,
            }
        }
        self.client
            .log_message(
                MessageType::INFO,
                format!(
                    "refreshed {macro_count} xprompt entries and {snippet_count} snippets across {} project contexts",
                    configs.len()
                ),
            )
            .await;
        self.request_semantic_tokens_refresh();
    }

    pub(super) async fn publish_document_diagnostics(
        &self,
        uri: Uri,
        document: OpenDocument,
    ) {
        let diagnostics = if document.eligible {
            self.diagnostics_for_uri_context(
                &uri,
                document.text,
                &document.context,
            )
            .await
        } else {
            Vec::new()
        };
        self.client
            .publish_diagnostics(uri, diagnostics, None)
            .await;
    }

    pub(super) async fn warn_once(&self, error: &CatalogFailure) {
        warn!("{}", error.message);
        if self.catalog_cache.should_warn(&error.class) {
            self.client
                .show_message(MessageType::WARNING, error.message.clone())
                .await;
        }
    }

    pub(super) fn request_semantic_tokens_refresh(&self) {
        let client = self.client.clone();
        tokio::spawn(async move {
            let _ = client.semantic_tokens_refresh().await;
        });
    }
}

pub(super) fn document_context(uri: &Uri, text: &str) -> DocumentContext {
    if uri.to_string().starts_with("file:") {
        return DocumentContext::default();
    }
    let params = virtual_uri_params(&uri.to_string());
    let project_values = params
        .iter()
        .filter(|(key, _)| key == "project")
        .collect::<Vec<_>>();
    let project_request = match project_values.as_slice() {
        [] => None,
        [(_, value)] => Some(value.clone()),
        _ => Some(Err("project is specified more than once".to_string())),
    };
    let sase_block = params.iter().any(|(key, value)| {
        key == "bob_block" && matches!(value, Ok(value) if value == "1")
    });
    let block_scan = sase_block.then(|| scan_sase_block(text));
    DocumentContext {
        virtual_uri: true,
        sase_block,
        project_request,
        block_scan,
    }
}

pub(super) fn file_path_for_uri(uri: &Uri) -> Option<PathBuf> {
    uri.to_string()
        .starts_with("file:")
        .then(|| uri.to_file_path().map(|path| path.into_owned()))
        .flatten()
}

fn virtual_uri_params(
    uri: &str,
) -> Vec<(String, std::result::Result<String, String>)> {
    let mut raw_sections = Vec::new();
    let fragment_start = uri.find('#');
    if let Some(query_start) = uri.find('?') {
        if fragment_start.is_none_or(|fragment| query_start < fragment) {
            let end = fragment_start.unwrap_or(uri.len());
            raw_sections.push(&uri[query_start + 1..end]);
        }
    }
    if let Some(fragment_start) = fragment_start {
        let fragment = &uri[fragment_start + 1..];
        if let Some(query_start) = fragment.find('?') {
            raw_sections.push(&fragment[query_start + 1..]);
        }
    }
    raw_sections
        .into_iter()
        .flat_map(|section| section.split('&'))
        .filter_map(|pair| {
            if pair.is_empty() {
                return None;
            }
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_decode(key).ok()?;
            Some((key, percent_decode(value)))
        })
        .collect()
}

fn percent_decode(value: &str) -> std::result::Result<String, String> {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let Some(hex) = bytes.get(index + 1..index + 3) else {
                return Err(
                    "project URI value has an incomplete percent escape"
                        .to_string(),
                );
            };
            let high = (hex[0] as char).to_digit(16);
            let low = (hex[1] as char).to_digit(16);
            let (Some(high), Some(low)) = (high, low) else {
                return Err("project URI value has an invalid percent escape"
                    .to_string());
            };
            decoded.push(((high << 4) | low) as u8);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded)
        .map_err(|_| "project URI value is not valid UTF-8".to_string())
}

fn virtual_project_diagnostic(project: &str, detail: &str) -> Diagnostic {
    Diagnostic {
        range: Range::new(Position::new(0, 0), Position::new(0, 0)),
        severity: Some(lsp_types::DiagnosticSeverity::ERROR),
        code: Some(lsp_types::NumberOrString::String(
            "invalid_virtual_project".to_string(),
        )),
        source: Some("sase-macro-lsp".to_string()),
        message: format!("Virtual document project `{project}` {detail}."),
        ..Default::default()
    }
}
