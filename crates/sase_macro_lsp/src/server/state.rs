use super::initialize::{
    artifact_ref_catalog_path, glossary_catalog_path, machine_catalog_path,
    model_catalog_path, vcs_project_catalog_path,
};
use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ServerConfig {
    pub(super) root_dir: Option<PathBuf>,
    pub(super) project: Option<String>,
    pub(super) catalog_key: String,
    /// Whether the selected project can safely supply macro and snippet
    /// catalogs for this document. Invalid virtual project selectors fail
    /// closed instead of falling back to the server's workspace catalog.
    pub(super) catalogs_allowed: bool,
    /// A virtual document explicitly selected its project. This lets
    /// project display names such as `#{project}` follow the URI context.
    pub(super) project_is_document_bound: bool,
    pub(super) snippet_support: bool,
    pub(super) allow_all_markdown: bool,
    /// Path to the materialized `vcs_project` completion catalog, captured from
    /// [`VCS_PROJECT_CATALOG_ENV`] at startup. The file itself is re-read fresh
    /// on each `+` completion request (see [`load_vcs_project_catalog`]).
    pub(super) vcs_project_catalog: Option<PathBuf>,
    /// Path to the materialized `%model` completion catalog, captured from
    /// [`MODEL_CATALOG_ENV`] at startup. The file itself is re-read fresh on
    /// each `%model` argument completion request.
    pub(super) model_catalog: Option<PathBuf>,
    /// Path to the materialized `%dispatch` machine catalog. Re-read fresh on
    /// each dispatch argument completion request.
    pub(super) machine_catalog: Option<PathBuf>,
    /// Path to the launcher-materialized artifact-reference catalog. The file
    /// and its enumerated payload inventories are cached briefly; path metadata
    /// changes and explicit refreshes invalidate the cache immediately.
    pub(super) artifact_ref_catalog: Option<PathBuf>,
    /// Path to the launcher-materialized project glossary catalog. Parsed
    /// catalogs are cached briefly and invalidated by file signature, explicit
    /// refresh, or watched project config changes.
    pub(super) glossary_catalog: Option<PathBuf>,
    /// Legacy-loading policy. Always true now that the rollout switch
    /// retired: retired `xprompt` definition sources and authored keys are
    /// accepted. Part of the catalog cache identity.
    pub(super) accept_legacy_xprompt_names: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            root_dir: std::env::current_dir().ok(),
            project: None,
            catalog_key: "default".to_string(),
            catalogs_allowed: true,
            project_is_document_bound: false,
            snippet_support: false,
            allow_all_markdown: false,
            vcs_project_catalog: vcs_project_catalog_path(),
            model_catalog: model_catalog_path(),
            machine_catalog: machine_catalog_path(),
            artifact_ref_catalog: artifact_ref_catalog_path(),
            glossary_catalog: glossary_catalog_path(),
            accept_legacy_xprompt_names: true,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct VcsProjectCatalog {
    pub(super) entries: Vec<VcsProjectEntry>,
    pub(super) workflow_names: Vec<String>,
    pub(super) namespaces: HashMap<String, Vec<VcsNamespaceEntry>>,
    /// The Python-owned accent palette (v5+ catalogs; empty otherwise).
    pub(super) accent_palette: Vec<String>,
    /// Tag-resolution targets (v5+ catalogs; empty otherwise).
    pub(super) project_tags: Vec<ProjectTagTargetWire>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct ArtifactRefCatalog {
    pub(super) default_project: Option<String>,
    pub(super) projects: Vec<ArtifactRefCatalogProject>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct ArtifactRefCatalogProject {
    pub(super) name: String,
    pub(super) key: String,
    #[serde(default)]
    pub(super) aliases: Vec<String>,
    pub(super) context: ArtifactRefContextWire,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ArtifactRefCatalogSignature {
    pub(super) path: Option<PathBuf>,
    pub(super) modified: Option<SystemTime>,
    pub(super) len: u64,
}

#[derive(Debug)]
pub(super) struct CachedArtifactRefPayload {
    pub(super) index: AtReferencePayloadIndex,
    pub(super) truncated_payloads: usize,
}

#[derive(Debug, Default)]
pub(super) struct ArtifactRefCache {
    pub(super) signature: Option<ArtifactRefCatalogSignature>,
    pub(super) loaded_at: Option<Instant>,
    pub(super) catalog: ArtifactRefCatalog,
    pub(super) payloads:
        HashMap<(String, String), Arc<CachedArtifactRefPayload>>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct GlossaryCatalog {
    pub(super) default_project: Option<String>,
    pub(super) projects: Vec<GlossaryCatalogProject>,
}

#[derive(Debug, Clone)]
pub(super) struct GlossaryCatalogProject {
    pub(super) key: String,
    pub(super) name: String,
    pub(super) aliases: Vec<String>,
    pub(super) config_path: String,
    pub(super) catalog: Arc<CompiledGlossaryCatalog>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct GlossaryCatalogProjectPayload {
    pub(super) schema_version: u32,
    pub(super) project: GlossaryCatalogProjectIdentity,
    pub(super) config_path: String,
    pub(super) entries: Vec<GlossaryEntryWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub(super) struct GlossaryCatalogProjectIdentity {
    pub(super) key: String,
    pub(super) name: String,
    #[serde(default)]
    pub(super) aliases: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct GlossaryCatalogSignature {
    pub(super) path: Option<PathBuf>,
    pub(super) modified: Option<SystemTime>,
    pub(super) len: u64,
}

#[derive(Debug, Default)]
pub(super) struct GlossaryCache {
    pub(super) signature: Option<GlossaryCatalogSignature>,
    pub(super) loaded_at: Option<Instant>,
    pub(super) catalog: GlossaryCatalog,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ServedSpacer {
    pub(super) reference_text: String,
    pub(super) reference_start: sase_core::EditorPosition,
    pub(super) spacer_start: sase_core::EditorPosition,
    pub(super) has_optional_inputs: bool,
    pub(super) served_generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ConfirmedSpacer {
    pub(super) reference_text: String,
    pub(super) reference_start: sase_core::EditorPosition,
    pub(super) spacer_start: sase_core::EditorPosition,
    pub(super) has_optional_inputs: bool,
}

#[derive(Debug, Clone)]
pub(super) struct OpenDocument {
    pub(super) text: String,
    pub(super) language_id: String,
    pub(super) context: DocumentContext,
    pub(super) eligible: bool,
    pub(super) recent_paren_insertion: Option<RecentParenInsertion>,
    pub(super) generation: u64,
    pub(super) served_spacers: Vec<ServedSpacer>,
    pub(super) pending_spacer: Option<ServedSpacer>,
    pub(super) confirmed_spacer: Option<ConfirmedSpacer>,
}

/// Context encoded by a non-file virtual document URI plus project references
/// found in its current SASE block text. The raw project selector is kept so
/// it can be resolved against the latest known-project catalog on each
/// request; block scans are rebuilt whenever the document changes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct DocumentContext {
    pub(super) virtual_uri: bool,
    pub(super) sase_block: bool,
    pub(super) project_request: Option<std::result::Result<String, String>>,
    pub(super) block_scan:
        Option<sase_core::editor::sase_block::SaseBlockScanWire>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RecentParenInsertion {
    pub(super) opener_idx: usize,
    pub(super) closer_idx: Option<usize>,
}

#[derive(Debug)]
pub struct MacroLspServer {
    pub(super) client: Client,
    pub(super) documents: RwLock<HashMap<String, OpenDocument>>,
    pub(super) catalog_cache: Arc<CatalogCache>,
    pub(super) artifact_ref_cache: RwLock<ArtifactRefCache>,
    pub(super) glossary_cache: RwLock<GlossaryCache>,
    pub(super) config: RwLock<ServerConfig>,
}

impl MacroLspServer {
    pub fn new(client: Client) -> Self {
        Self {
            client,
            documents: RwLock::new(HashMap::new()),
            catalog_cache: Arc::new(CatalogCache::command_backed()),
            artifact_ref_cache: RwLock::new(ArtifactRefCache::default()),
            glossary_cache: RwLock::new(GlossaryCache::default()),
            config: RwLock::new(ServerConfig::default()),
        }
    }

    pub fn with_bridge(
        client: Client,
        bridge: Arc<dyn HelperHostBridge>,
    ) -> Self {
        Self {
            client,
            documents: RwLock::new(HashMap::new()),
            catalog_cache: Arc::new(CatalogCache::new(bridge)),
            artifact_ref_cache: RwLock::new(ArtifactRefCache::default()),
            glossary_cache: RwLock::new(GlossaryCache::default()),
            config: RwLock::new(ServerConfig::default()),
        }
    }
}
