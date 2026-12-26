//! Shared host helper bridge plumbing for non-Python frontends.
//!
//! The command-backed bridge performs blocking subprocess I/O. Async callers,
//! including the macro LSP, should run calls on a blocking worker and apply
//! their own timeout policy around that task.

use std::{
    collections::BTreeMap,
    fmt,
    io::Write,
    path::PathBuf,
    process::{Command, Stdio},
    sync::Arc,
};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use thiserror::Error;

use crate::{
    content_layout::MemoryTierWire,
    editor::wire::{
        AgentCatalogRequest, AgentCatalogResponse, EditorRange,
        FinalizerCatalogRequest, FinalizerCatalogResponse,
        VcsRepoCatalogRequest, VcsRepoCatalogResponse,
    },
    task_type::TaskTypeSectionWire,
};

#[derive(Clone)]
pub struct DynHelperHostBridge(Arc<dyn HelperHostBridge>);

impl DynHelperHostBridge {
    pub fn new(bridge: Arc<dyn HelperHostBridge>) -> Self {
        Self(bridge)
    }

    pub fn list_changespec_tags(
        &self,
        request: &MobileChangeSpecTagListRequestWire,
    ) -> Result<MobileChangeSpecTagListResponseWire, HostBridgeError> {
        self.0.list_changespec_tags(request)
    }

    pub fn list_patch_tags(
        &self,
        request: &MobilePatchTagListRequestWire,
    ) -> Result<MobilePatchTagListResponseWire, HostBridgeError> {
        self.0.list_patch_tags(request)
    }

    pub fn macro_catalog(
        &self,
        request: &MobileMacroCatalogRequestWire,
    ) -> Result<MobileMacroCatalogResponseWire, HostBridgeError> {
        self.0.macro_catalog(request)
    }

    pub fn snippet_catalog(
        &self,
        request: &EditorSnippetCatalogRequestWire,
    ) -> Result<EditorSnippetCatalogResponseWire, HostBridgeError> {
        self.0.snippet_catalog(request)
    }

    pub fn agent_catalog(
        &self,
        request: &AgentCatalogRequest,
    ) -> Result<AgentCatalogResponse, HostBridgeError> {
        self.0.agent_catalog(request)
    }

    pub fn finalizer_catalog(
        &self,
        request: &FinalizerCatalogRequest,
    ) -> Result<FinalizerCatalogResponse, HostBridgeError> {
        self.0.finalizer_catalog(request)
    }

    pub fn vcs_repo_catalog(
        &self,
        request: &VcsRepoCatalogRequest,
    ) -> Result<VcsRepoCatalogResponse, HostBridgeError> {
        self.0.vcs_repo_catalog(request)
    }

    pub fn list_beads(
        &self,
        request: &MobileBeadListRequestWire,
    ) -> Result<MobileBeadListResponseWire, HostBridgeError> {
        self.0.list_beads(request)
    }

    pub fn show_bead(
        &self,
        request: &MobileBeadShowRequestWire,
    ) -> Result<MobileBeadShowResponseWire, HostBridgeError> {
        self.0.show_bead(request)
    }

    pub fn update_start(
        &self,
        request: &MobileUpdateStartRequestWire,
    ) -> Result<MobileUpdateStartResponseWire, HostBridgeError> {
        self.0.update_start(request)
    }

    pub fn update_status(
        &self,
        request: &MobileUpdateStatusRequestWire,
    ) -> Result<MobileUpdateStatusResponseWire, HostBridgeError> {
        self.0.update_status(request)
    }
}

impl fmt::Debug for DynHelperHostBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynHelperHostBridge")
            .finish_non_exhaustive()
    }
}

pub trait HelperHostBridge: Send + Sync {
    fn list_changespec_tags(
        &self,
        _request: &MobileChangeSpecTagListRequestWire,
    ) -> Result<MobileChangeSpecTagListResponseWire, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }

    fn list_patch_tags(
        &self,
        request: &MobilePatchTagListRequestWire,
    ) -> Result<MobilePatchTagListResponseWire, HostBridgeError> {
        self.list_changespec_tags(&MobileChangeSpecTagListRequestWire::from(
            request,
        ))
        .map(MobilePatchTagListResponseWire::from)
    }

    fn macro_catalog(
        &self,
        _request: &MobileMacroCatalogRequestWire,
    ) -> Result<MobileMacroCatalogResponseWire, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }

    fn snippet_catalog(
        &self,
        _request: &EditorSnippetCatalogRequestWire,
    ) -> Result<EditorSnippetCatalogResponseWire, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }

    fn agent_catalog(
        &self,
        _request: &AgentCatalogRequest,
    ) -> Result<AgentCatalogResponse, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }

    fn finalizer_catalog(
        &self,
        _request: &FinalizerCatalogRequest,
    ) -> Result<FinalizerCatalogResponse, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }

    fn vcs_repo_catalog(
        &self,
        _request: &VcsRepoCatalogRequest,
    ) -> Result<VcsRepoCatalogResponse, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }

    fn list_beads(
        &self,
        _request: &MobileBeadListRequestWire,
    ) -> Result<MobileBeadListResponseWire, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }

    fn show_bead(
        &self,
        _request: &MobileBeadShowRequestWire,
    ) -> Result<MobileBeadShowResponseWire, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }

    fn update_start(
        &self,
        _request: &MobileUpdateStartRequestWire,
    ) -> Result<MobileUpdateStartResponseWire, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }

    fn update_status(
        &self,
        _request: &MobileUpdateStatusRequestWire,
    ) -> Result<MobileUpdateStatusResponseWire, HostBridgeError> {
        Err(HostBridgeError::BridgeUnavailable(
            "helper_bridge".to_string(),
        ))
    }
}

#[derive(Debug, Default)]
pub struct UnavailableHelperHostBridge;

impl HelperHostBridge for UnavailableHelperHostBridge {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandHelperHostBridge {
    command: Vec<String>,
    sase_home: Option<PathBuf>,
}

impl CommandHelperHostBridge {
    pub fn new(command: Vec<String>) -> Self {
        Self {
            command,
            sase_home: None,
        }
    }

    pub fn new_with_sase_home(
        command: Vec<String>,
        sase_home: impl Into<PathBuf>,
    ) -> Self {
        Self {
            command,
            sase_home: Some(sase_home.into()),
        }
    }

    pub fn default_command() -> Vec<String> {
        std::env::var("SASE_MOBILE_HELPER_BRIDGE_COMMAND")
            .ok()
            .and_then(|raw| split_command_words(&raw).ok())
            .filter(|parts| !parts.is_empty())
            .or_else(|| {
                std::env::var("SASE_MOBILE_AGENT_BRIDGE_COMMAND")
                    .ok()
                    .and_then(|raw| split_command_words(&raw).ok())
                    .filter(|parts| !parts.is_empty())
            })
            .unwrap_or_else(|| vec!["sase".to_string()])
    }

    fn invoke<Request, Response>(
        &self,
        namespace: &str,
        operation: &str,
        request: &Request,
    ) -> Result<Response, HostBridgeError>
    where
        Request: Serialize,
        Response: DeserializeOwned,
    {
        let (program, fixed_args) =
            self.command.split_first().ok_or_else(|| {
                HostBridgeError::BridgeUnavailable("helper_bridge".to_string())
            })?;
        let mut command = Command::new(program);
        command
            .args(fixed_args)
            .args([namespace, "helper-bridge", operation])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(sase_home) = &self.sase_home {
            command.env("SASE_HOME", sase_home);
        }
        let mut child = command.spawn().map_err(|_| {
            HostBridgeError::BridgeUnavailable("helper_bridge".to_string())
        })?;

        {
            let Some(mut stdin) = child.stdin.take() else {
                return Err(HostBridgeError::BridgeUnavailable(format!(
                    "helper_bridge:{operation}:stdin"
                )));
            };
            serde_json::to_writer(&mut stdin, request).map_err(|_| {
                HostBridgeError::BridgeUnavailable(format!(
                    "helper_bridge:{operation}:encode"
                ))
            })?;
            stdin.write_all(b"\n").map_err(|_| {
                HostBridgeError::BridgeUnavailable(format!(
                    "helper_bridge:{operation}:stdin"
                ))
            })?;
        }

        let output = child.wait_with_output().map_err(|_| {
            HostBridgeError::BridgeUnavailable(format!(
                "helper_bridge:{operation}:exit"
            ))
        })?;
        if !output.status.success() {
            if output.status.code() == Some(4) {
                if operation == "update-start" {
                    return Err(HostBridgeError::UpdateAlreadyRunning(
                        "update".to_string(),
                    ));
                }
                if operation == "update-status" {
                    return Err(HostBridgeError::UpdateJobNotFound(
                        "update".to_string(),
                    ));
                }
                return Err(HostBridgeError::HelperNotFound(format!(
                    "helper_bridge:{operation}"
                )));
            }
            return Err(HostBridgeError::BridgeUnavailable(format!(
                "helper_bridge:{operation}"
            )));
        }
        serde_json::from_slice(&output.stdout).map_err(|_| {
            HostBridgeError::BridgeUnavailable(format!(
                "helper_bridge:{operation}:invalid_json"
            ))
        })
    }

    fn invoke_mobile<Request, Response>(
        &self,
        operation: &str,
        request: &Request,
    ) -> Result<Response, HostBridgeError>
    where
        Request: Serialize,
        Response: DeserializeOwned,
    {
        self.invoke("mobile", operation, request)
    }

    fn invoke_editor<Request, Response>(
        &self,
        operation: &str,
        request: &Request,
    ) -> Result<Response, HostBridgeError>
    where
        Request: Serialize,
        Response: DeserializeOwned,
    {
        self.invoke("editor", operation, request)
    }
}

impl HelperHostBridge for CommandHelperHostBridge {
    fn agent_catalog(
        &self,
        request: &AgentCatalogRequest,
    ) -> Result<AgentCatalogResponse, HostBridgeError> {
        self.invoke_editor("agent-catalog", request)
    }

    fn finalizer_catalog(
        &self,
        request: &FinalizerCatalogRequest,
    ) -> Result<FinalizerCatalogResponse, HostBridgeError> {
        self.invoke_editor("finalizer-catalog", request)
    }

    fn list_changespec_tags(
        &self,
        request: &MobileChangeSpecTagListRequestWire,
    ) -> Result<MobileChangeSpecTagListResponseWire, HostBridgeError> {
        self.invoke_mobile("changespec-tags", request)
    }

    fn macro_catalog(
        &self,
        request: &MobileMacroCatalogRequestWire,
    ) -> Result<MobileMacroCatalogResponseWire, HostBridgeError> {
        self.invoke_mobile("macro-catalog", request)
    }

    fn snippet_catalog(
        &self,
        request: &EditorSnippetCatalogRequestWire,
    ) -> Result<EditorSnippetCatalogResponseWire, HostBridgeError> {
        self.invoke_editor("snippet-catalog", request)
    }

    fn vcs_repo_catalog(
        &self,
        request: &VcsRepoCatalogRequest,
    ) -> Result<VcsRepoCatalogResponse, HostBridgeError> {
        self.invoke_editor("vcs-repo-catalog", request)
    }

    fn list_beads(
        &self,
        request: &MobileBeadListRequestWire,
    ) -> Result<MobileBeadListResponseWire, HostBridgeError> {
        self.invoke_mobile("beads-list", request)
    }

    fn show_bead(
        &self,
        request: &MobileBeadShowRequestWire,
    ) -> Result<MobileBeadShowResponseWire, HostBridgeError> {
        self.invoke_mobile("beads-show", request)
    }

    fn update_start(
        &self,
        request: &MobileUpdateStartRequestWire,
    ) -> Result<MobileUpdateStartResponseWire, HostBridgeError> {
        self.invoke_mobile("update-start", request)
    }

    fn update_status(
        &self,
        request: &MobileUpdateStatusRequestWire,
    ) -> Result<MobileUpdateStatusResponseWire, HostBridgeError> {
        self.invoke_mobile("update-status", request)
    }
}

#[derive(Debug, Clone)]
pub struct StaticHelperHostBridge {
    pub agent_catalog_response: AgentCatalogResponse,
    pub finalizer_catalog_response: FinalizerCatalogResponse,
    pub changespec_tags_response: MobileChangeSpecTagListResponseWire,
    pub macro_catalog_response: MobileMacroCatalogResponseWire,
    pub snippet_catalog_response: EditorSnippetCatalogResponseWire,
    pub vcs_repo_catalog_response: VcsRepoCatalogResponse,
    pub bead_list_response: MobileBeadListResponseWire,
    pub bead_show_response: MobileBeadShowResponseWire,
    pub update_start_response: MobileUpdateStartResponseWire,
    pub update_status_response: MobileUpdateStatusResponseWire,
}

impl HelperHostBridge for StaticHelperHostBridge {
    fn agent_catalog(
        &self,
        _request: &AgentCatalogRequest,
    ) -> Result<AgentCatalogResponse, HostBridgeError> {
        Ok(self.agent_catalog_response.clone())
    }

    fn finalizer_catalog(
        &self,
        _request: &FinalizerCatalogRequest,
    ) -> Result<FinalizerCatalogResponse, HostBridgeError> {
        Ok(self.finalizer_catalog_response.clone())
    }

    fn list_changespec_tags(
        &self,
        _request: &MobileChangeSpecTagListRequestWire,
    ) -> Result<MobileChangeSpecTagListResponseWire, HostBridgeError> {
        Ok(self.changespec_tags_response.clone())
    }

    fn macro_catalog(
        &self,
        _request: &MobileMacroCatalogRequestWire,
    ) -> Result<MobileMacroCatalogResponseWire, HostBridgeError> {
        Ok(self.macro_catalog_response.clone())
    }

    fn snippet_catalog(
        &self,
        _request: &EditorSnippetCatalogRequestWire,
    ) -> Result<EditorSnippetCatalogResponseWire, HostBridgeError> {
        Ok(self.snippet_catalog_response.clone())
    }

    fn vcs_repo_catalog(
        &self,
        _request: &VcsRepoCatalogRequest,
    ) -> Result<VcsRepoCatalogResponse, HostBridgeError> {
        Ok(self.vcs_repo_catalog_response.clone())
    }

    fn list_beads(
        &self,
        _request: &MobileBeadListRequestWire,
    ) -> Result<MobileBeadListResponseWire, HostBridgeError> {
        Ok(self.bead_list_response.clone())
    }

    fn show_bead(
        &self,
        _request: &MobileBeadShowRequestWire,
    ) -> Result<MobileBeadShowResponseWire, HostBridgeError> {
        Ok(self.bead_show_response.clone())
    }

    fn update_start(
        &self,
        _request: &MobileUpdateStartRequestWire,
    ) -> Result<MobileUpdateStartResponseWire, HostBridgeError> {
        Ok(self.update_start_response.clone())
    }

    fn update_status(
        &self,
        _request: &MobileUpdateStatusRequestWire,
    ) -> Result<MobileUpdateStatusResponseWire, HostBridgeError> {
        Ok(self.update_status_response.clone())
    }
}

#[derive(Debug, Error)]
pub enum HostBridgeError {
    #[error("agent bridge is unavailable: {0}")]
    BridgeUnavailable(String),
    #[error("agent not found: {0}")]
    AgentNotFound(String),
    #[error("agent is not running: {0}")]
    AgentNotRunning(String),
    #[error("agent launch failed: {0}")]
    LaunchFailed(String),
    #[error("invalid image upload: {0}")]
    InvalidUpload(String),
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    #[error("helper result not found: {0}")]
    HelperNotFound(String),
    #[error("update is already running: {0}")]
    UpdateAlreadyRunning(String),
    #[error("update job not found: {0}")]
    UpdateJobNotFound(String),
    #[error("failed to read notifications: {0}")]
    ReadNotifications(String),
    #[error("notification not found: {0}")]
    NotificationMissing(String),
    #[error("failed to read pending actions: {0}")]
    ReadPendingActions(String),
    #[error("action prefix not found: {0}")]
    ActionMissing(String),
    #[error("action prefix is ambiguous: {0}")]
    AmbiguousPrefix(String),
    #[error("unsupported action: {0}")]
    UnsupportedAction(String),
    #[error("action already handled: {0}")]
    ActionAlreadyHandled(String),
    #[error("action is stale: {0}")]
    ActionStale(String),
    #[error("missing action target: {0}")]
    MissingTarget(String),
    #[error("invalid action request: {0}")]
    InvalidActionRequest(String),
    #[error("failed to write response: {0}")]
    WriteResponse(String),
}

pub fn split_command_words(raw: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut current = String::new();
    let mut chars = raw.chars().peekable();
    let mut quote: Option<char> = None;

    while let Some(ch) = chars.next() {
        match (quote, ch) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), '\\') => {
                if let Some(next) = chars.next() {
                    current.push(next);
                }
            }
            (Some(_), c) => current.push(c),
            (None, '\'' | '"') => quote = Some(ch),
            (None, '\\') => {
                if let Some(next) = chars.next() {
                    current.push(next);
                }
            }
            (None, c) if c.is_whitespace() => {
                if !current.is_empty() {
                    words.push(std::mem::take(&mut current));
                }
            }
            (None, c) => current.push(c),
        }
    }

    if let Some(q) = quote {
        return Err(format!("unterminated quote {q}"));
    }
    if !current.is_empty() {
        words.push(current);
    }
    Ok(words)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileHelperResultWire {
    pub status: MobileHelperStatusWire,
    pub message: Option<String>,
    pub warnings: Vec<String>,
    pub skipped: Vec<MobileHelperSkippedWire>,
    pub partial_failure_count: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MobileHelperStatusWire {
    Success,
    PartialSuccess,
    Skipped,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileHelperSkippedWire {
    pub target: Option<String>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileHelperProjectContextWire {
    pub project: Option<String>,
    pub scope: MobileHelperProjectScopeWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MobileHelperProjectScopeWire {
    Explicit,
    DeviceDefault,
    AllKnown,
    Unspecified,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileChangeSpecTagListRequestWire {
    pub schema_version: u32,
    pub project: Option<String>,
    pub limit: Option<u32>,
    pub device_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileChangeSpecTagListResponseWire {
    pub schema_version: u32,
    pub result: MobileHelperResultWire,
    pub context: MobileHelperProjectContextWire,
    pub tags: Vec<MobileChangeSpecTagEntryWire>,
    pub total_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileChangeSpecTagEntryWire {
    pub tag: String,
    pub project: Option<String>,
    #[serde(rename = "changespec", alias = "patch")]
    pub patch: String,
    pub title: Option<String>,
    pub status: String,
    pub workflow: Option<String>,
    pub source_path_display: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobilePatchTagListRequestWire {
    pub schema_version: u32,
    pub project: Option<String>,
    pub limit: Option<u32>,
    pub device_id: Option<String>,
}

impl From<&MobilePatchTagListRequestWire>
    for MobileChangeSpecTagListRequestWire
{
    fn from(request: &MobilePatchTagListRequestWire) -> Self {
        Self {
            schema_version: request.schema_version,
            project: request.project.clone(),
            limit: request.limit,
            device_id: request.device_id.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobilePatchTagListResponseWire {
    pub schema_version: u32,
    pub result: MobileHelperResultWire,
    pub context: MobileHelperProjectContextWire,
    pub tags: Vec<MobilePatchTagEntryWire>,
    pub total_count: u64,
}

impl From<MobileChangeSpecTagListResponseWire>
    for MobilePatchTagListResponseWire
{
    fn from(response: MobileChangeSpecTagListResponseWire) -> Self {
        Self {
            schema_version: response.schema_version,
            result: response.result,
            context: response.context,
            tags: response.tags.into_iter().map(Into::into).collect(),
            total_count: response.total_count,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobilePatchTagEntryWire {
    pub tag: String,
    pub project: Option<String>,
    #[serde(rename = "patch", alias = "changespec")]
    pub patch: String,
    pub title: Option<String>,
    pub status: String,
    pub workflow: Option<String>,
    pub source_path_display: Option<String>,
}

impl From<MobileChangeSpecTagEntryWire> for MobilePatchTagEntryWire {
    fn from(entry: MobileChangeSpecTagEntryWire) -> Self {
        Self {
            tag: entry.tag,
            project: entry.project,
            patch: entry.patch,
            title: entry.title,
            status: entry.status,
            workflow: entry.workflow,
            source_path_display: entry.source_path_display,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileMacroCatalogRequestWire {
    pub schema_version: u32,
    pub project: Option<String>,
    pub source: Option<String>,
    pub tag: Option<String>,
    pub query: Option<String>,
    pub include_pdf: bool,
    pub limit: Option<u32>,
    pub device_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileMacroCatalogResponseWire {
    pub schema_version: u32,
    pub result: MobileHelperResultWire,
    pub context: MobileHelperProjectContextWire,
    pub entries: Vec<MobileMacroCatalogEntryWire>,
    pub stats: MobileMacroCatalogStatsWire,
    pub catalog_attachment: Option<MobileMacroCatalogAttachmentWire>,
}

pub type EditorMacroCatalogRequestWire = MobileMacroCatalogRequestWire;
pub type EditorMacroCatalogResponseWire = MobileMacroCatalogResponseWire;
pub type EditorMacroCatalogEntryWire = MobileMacroCatalogEntryWire;
pub type EditorMacroCatalogStatsWire = MobileMacroCatalogStatsWire;

/// Owning schema for the editor snippet-catalog wire. Bumped to 2 when
/// `EditorSnippetEntryWire.xprompt_name` became `macro_name` with kind
/// `macro`; unrelated mobile/fleet families stay on their own versions.
pub const EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION: u32 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditorSnippetCatalogRequestWire {
    pub schema_version: u32,
    pub project: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditorSnippetCatalogResponseWire {
    pub schema_version: u32,
    pub result: MobileHelperResultWire,
    pub context: MobileHelperProjectContextWire,
    pub entries: Vec<EditorSnippetEntryWire>,
    pub stats: EditorSnippetCatalogStatsWire,
    #[serde(default)]
    pub revision: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditorSnippetEntryWire {
    pub trigger: String,
    pub template: String,
    pub source: String,
    #[serde(default)]
    pub macro_name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub source_path_display: Option<String>,
    #[serde(default = "default_snippet_match_mode")]
    pub match_mode: String,
    #[serde(default)]
    pub scope: Option<String>,
}

fn default_snippet_match_mode() -> String {
    "word".to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditorSnippetCatalogStatsWire {
    pub total_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileMacroCatalogEntryWire {
    pub name: String,
    pub display_label: String,
    pub insertion: Option<String>,
    pub reference_prefix: Option<String>,
    pub kind: Option<String>,
    pub description: Option<String>,
    pub source_bucket: String,
    pub project: Option<String>,
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_dispatch: Option<crate::macro_catalog::TaskDispatchWire>,
    pub input_signature: Option<String>,
    #[serde(default)]
    pub inputs: Vec<MobileMacroInputWire>,
    pub is_skill: bool,
    /// Provider skill name for a skill source (`foo` for reference name
    /// `skill/foo`). Absent for everything that is not a skill; older payloads
    /// that predate the split simply omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill_name: Option<String>,
    /// Tier of the SASE memory note behind a macro memory (`core` or
    /// `reference`; legacy `short`/`long` payloads still accepted), absent for
    /// every other entry. A non-null value is the authoritative marker that
    /// `kind` is `memory`; older payloads that predate macro memories simply
    /// omit the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_type: Option<MemoryTierWire>,
    pub content_preview: Option<String>,
    pub source_path_display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition_range: Option<EditorRange>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileInputChoiceWire {
    pub value: String,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileMacroInputWire {
    pub name: String,
    #[serde(rename = "type")]
    pub r#type: String,
    #[serde(default)]
    pub description: Option<String>,
    pub required: bool,
    pub default_display: Option<String>,
    pub position: u32,
    #[serde(default)]
    pub repeatable: bool,
    #[serde(default)]
    pub keyword_only: bool,
    #[serde(default)]
    pub choices: Vec<MobileInputChoiceWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub named_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_role: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileMacroCatalogStatsWire {
    pub total_count: u64,
    pub project_count: u64,
    pub skill_count: u64,
    /// How many entries are macro memories. Additive: payloads written
    /// before macro memories existed deserialize as zero.
    #[serde(default)]
    pub memory_count: u64,
    pub pdf_requested: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileMacroCatalogAttachmentWire {
    pub display_name: String,
    pub content_type: Option<String>,
    pub byte_size: Option<u64>,
    pub path_display: Option<String>,
    pub generated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileBeadListRequestWire {
    pub schema_version: u32,
    pub project: Option<String>,
    pub all_projects: bool,
    pub status: Option<String>,
    pub bead_type: Option<String>,
    pub tier: Option<String>,
    pub include_closed: bool,
    pub limit: Option<u32>,
    pub device_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileBeadListResponseWire {
    pub schema_version: u32,
    pub result: MobileHelperResultWire,
    pub context: MobileHelperProjectContextWire,
    pub beads: Vec<MobileBeadSummaryWire>,
    pub total_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileBeadShowRequestWire {
    pub schema_version: u32,
    pub bead_id: String,
    pub project: Option<String>,
    pub all_projects: bool,
    pub device_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileBeadShowResponseWire {
    pub schema_version: u32,
    pub result: MobileHelperResultWire,
    pub context: MobileHelperProjectContextWire,
    pub bead: MobileBeadDetailWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileBeadSummaryWire {
    pub id: String,
    pub title: String,
    pub status: String,
    pub bead_type: String,
    pub tier: Option<String>,
    pub project: Option<String>,
    pub parent_id: Option<String>,
    pub assignee: Option<String>,
    pub updated_at: Option<String>,
    pub dependency_count: u64,
    pub block_count: u64,
    pub child_count: u64,
    pub plan_path_display: Option<String>,
    pub changespec_name: Option<String>,
    pub changespec_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileBeadDetailWire {
    pub summary: MobileBeadSummaryWire,
    pub description: Option<String>,
    pub notes: Option<String>,
    pub design_path_display: Option<String>,
    pub dependencies: Vec<String>,
    pub blocks: Vec<String>,
    pub children: Vec<String>,
    pub workspace_display: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub task_type_fields: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub task_type_sections: Vec<TaskTypeSectionWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileUpdateStartRequestWire {
    pub schema_version: u32,
    pub request_id: Option<String>,
    pub device_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileUpdateStartResponseWire {
    pub schema_version: u32,
    pub result: MobileHelperResultWire,
    pub job: MobileUpdateJobWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileUpdateStatusRequestWire {
    pub schema_version: u32,
    pub job_id: String,
    pub device_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileUpdateStatusResponseWire {
    pub schema_version: u32,
    pub result: MobileHelperResultWire,
    pub job: MobileUpdateJobWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileUpdateJobWire {
    pub job_id: String,
    pub status: MobileUpdateJobStatusWire,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub message: Option<String>,
    pub log_path_display: Option<String>,
    pub completion_path_display: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MobileUpdateJobStatusWire {
    Queued,
    Running,
    Succeeded,
    Failed,
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use serde_json::json;

    use super::*;
    use crate::task_type::TaskTypeSectionPartWire;

    fn helper_result() -> MobileHelperResultWire {
        MobileHelperResultWire {
            status: MobileHelperStatusWire::Success,
            message: None,
            warnings: Vec::new(),
            skipped: Vec::new(),
            partial_failure_count: None,
        }
    }

    fn helper_context() -> MobileHelperProjectContextWire {
        MobileHelperProjectContextWire {
            project: Some("sase".to_string()),
            scope: MobileHelperProjectScopeWire::Explicit,
        }
    }

    fn empty_bead_summary() -> MobileBeadSummaryWire {
        MobileBeadSummaryWire {
            id: "sase-1".to_string(),
            title: "Example".to_string(),
            status: "open".to_string(),
            bead_type: "phase".to_string(),
            tier: None,
            project: Some("sase".to_string()),
            parent_id: None,
            assignee: None,
            updated_at: None,
            dependency_count: 0,
            block_count: 0,
            child_count: 0,
            plan_path_display: None,
            changespec_name: None,
            changespec_status: None,
            task_type: None,
        }
    }

    #[test]
    fn empty_task_type_mobile_fields_are_omitted() {
        let summary = empty_bead_summary();
        let summary_json = serde_json::to_value(&summary).unwrap();
        assert!(summary_json.get("task_type").is_none());

        let detail = MobileBeadDetailWire {
            summary,
            description: None,
            notes: None,
            design_path_display: None,
            dependencies: Vec::new(),
            blocks: Vec::new(),
            children: Vec::new(),
            workspace_display: None,
            task_type_fields: BTreeMap::new(),
            task_type_sections: Vec::new(),
        };
        let detail_json = serde_json::to_value(&detail).unwrap();
        assert!(detail_json.get("task_type_fields").is_none());
        assert!(detail_json.get("task_type_sections").is_none());
    }

    #[test]
    fn populated_task_type_mobile_fields_serialize() {
        let mut summary = empty_bead_summary();
        summary.task_type = Some("bob".to_string());
        let summary_json = serde_json::to_value(&summary).unwrap();
        assert_eq!(summary_json["task_type"], json!("bob"));

        let detail = MobileBeadDetailWire {
            summary,
            description: None,
            notes: None,
            design_path_display: None,
            dependencies: Vec::new(),
            blocks: Vec::new(),
            children: Vec::new(),
            workspace_display: None,
            task_type_fields: BTreeMap::from([(
                "bob_task".to_string(),
                "Do the thing".to_string(),
            )]),
            task_type_sections: vec![TaskTypeSectionWire {
                field: "bob_task".to_string(),
                label: "Bob Task".to_string(),
                value: "Do the thing\n\nThe Goal:".to_string(),
                quoted_data: true,
                fence: Some("````".to_string()),
                glyph: Some("◆".to_string()),
                accent_color: Some("#D7AFFF".to_string()),
                parts: vec![
                    TaskTypeSectionPartWire {
                        heading: None,
                        text: "Do the thing".to_string(),
                    },
                    TaskTypeSectionPartWire {
                        heading: Some("The Goal".to_string()),
                        text: String::new(),
                    },
                ],
            }],
        };
        let detail_json = serde_json::to_value(&detail).unwrap();
        assert_eq!(detail_json["task_type_fields"]["bob_task"], "Do the thing");
        assert_eq!(detail_json["task_type_sections"][0]["field"], "bob_task");
        assert_eq!(detail_json["task_type_sections"][0]["fence"], "````");
        assert_eq!(
            detail_json["task_type_sections"][0]["parts"],
            json!([
                {"text": "Do the thing"},
                {"heading": "The Goal", "text": ""},
            ])
        );
        let decoded: MobileBeadDetailWire =
            serde_json::from_value(detail_json.clone()).unwrap();
        assert_eq!(decoded, detail);

        // A helper that predates parts sends none, and none are added.
        let mut legacy_json = detail_json;
        legacy_json["task_type_sections"][0]
            .as_object_mut()
            .unwrap()
            .remove("parts");
        let legacy: MobileBeadDetailWire =
            serde_json::from_value(legacy_json.clone()).unwrap();
        assert!(legacy.task_type_sections[0].parts.is_empty());
        assert_eq!(serde_json::to_value(&legacy).unwrap(), legacy_json);
    }

    fn static_bridge() -> StaticHelperHostBridge {
        StaticHelperHostBridge {
            agent_catalog_response: AgentCatalogResponse {
                schema_version: 1,
                status: "ok".to_string(),
                message: String::new(),
                entries: Vec::new(),
                beads: Vec::new(),
            },
            finalizer_catalog_response: FinalizerCatalogResponse::ok_empty(),
            changespec_tags_response: MobileChangeSpecTagListResponseWire {
                schema_version: 1,
                result: helper_result(),
                context: helper_context(),
                tags: Vec::new(),
                total_count: 0,
            },
            macro_catalog_response: MobileMacroCatalogResponseWire {
                schema_version: 1,
                result: helper_result(),
                context: helper_context(),
                entries: vec![MobileMacroCatalogEntryWire {
                    name: "bd/work_phase_bead".to_string(),
                    display_label: "Work phase bead".to_string(),
                    insertion: Some("#bd/work_phase_bead".to_string()),
                    reference_prefix: Some("#".to_string()),
                    kind: Some("prompt".to_string()),
                    description: Some(
                        "Work an assigned phase bead".to_string(),
                    ),
                    source_bucket: "builtin".to_string(),
                    project: None,
                    tags: vec!["beads".to_string()],
                    task_dispatch: None,
                    input_signature: Some("bead_id".to_string()),
                    inputs: vec![MobileMacroInputWire {
                        name: "bead_id".to_string(),
                        r#type: "word".to_string(),
                        description: None,
                        required: true,
                        default_display: None,
                        position: 0,
                        repeatable: false,
                        keyword_only: false,
                        choices: Vec::new(),
                        named_type: None,
                        value_role: None,
                    }],
                    is_skill: false,
                    skill_name: None,
                    memory_type: None,
                    content_preview: Some("Complete the bead".to_string()),
                    source_path_display: Some(
                        "macros/bd/work_phase_bead.md".to_string(),
                    ),
                    definition_path: Some(
                        "/tmp/sase/macros/bd/work_phase_bead.md".to_string(),
                    ),
                    definition_range: None,
                }],
                stats: MobileMacroCatalogStatsWire {
                    total_count: 1,
                    project_count: 0,
                    skill_count: 0,
                    memory_count: 0,
                    pdf_requested: false,
                },
                catalog_attachment: None,
            },
            snippet_catalog_response: EditorSnippetCatalogResponseWire {
                schema_version: EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
                result: helper_result(),
                context: helper_context(),
                entries: vec![EditorSnippetEntryWire {
                    trigger: "fix".to_string(),
                    template: "Fix $1$0".to_string(),
                    source: "snipstop".to_string(),
                    macro_name: None,
                    description: Some("Fix snippet".to_string()),
                    source_path_display: Some(
                        "~/.config/snipstop/snippets.yml".to_string(),
                    ),
                    match_mode: "word".to_string(),
                    scope: Some("global".to_string()),
                }],
                revision: None,
                stats: EditorSnippetCatalogStatsWire { total_count: 1 },
            },
            vcs_repo_catalog_response: VcsRepoCatalogResponse {
                schema_version: 1,
                status: "ok".to_string(),
                error_kind: None,
                message: String::new(),
                provider_display: "GitHub".to_string(),
                stale: false,
                entries: vec![crate::editor::VcsRepoEntry {
                    name: "sase".to_string(),
                    r#ref: "bbugyi200/sase".to_string(),
                    description: "Structured Agentic Software Engineering"
                        .to_string(),
                    visibility: "private".to_string(),
                    is_fork: false,
                    is_archived: false,
                    pushed_at: Some("2026-07-07T18:00:00Z".to_string()),
                }],
            },
            bead_list_response: MobileBeadListResponseWire {
                schema_version: 1,
                result: helper_result(),
                context: helper_context(),
                beads: Vec::new(),
                total_count: 0,
            },
            bead_show_response: MobileBeadShowResponseWire {
                schema_version: 1,
                result: helper_result(),
                context: helper_context(),
                bead: MobileBeadDetailWire {
                    summary: empty_bead_summary(),
                    description: None,
                    notes: None,
                    design_path_display: None,
                    dependencies: Vec::new(),
                    blocks: Vec::new(),
                    children: Vec::new(),
                    workspace_display: None,
                    task_type_fields: BTreeMap::new(),
                    task_type_sections: Vec::new(),
                },
            },
            update_start_response: MobileUpdateStartResponseWire {
                schema_version: 1,
                result: helper_result(),
                job: MobileUpdateJobWire {
                    job_id: "job_1".to_string(),
                    status: MobileUpdateJobStatusWire::Running,
                    started_at: None,
                    finished_at: None,
                    message: None,
                    log_path_display: None,
                    completion_path_display: None,
                },
            },
            update_status_response: MobileUpdateStatusResponseWire {
                schema_version: 1,
                result: helper_result(),
                job: MobileUpdateJobWire {
                    job_id: "job_1".to_string(),
                    status: MobileUpdateJobStatusWire::Succeeded,
                    started_at: None,
                    finished_at: None,
                    message: None,
                    log_path_display: None,
                    completion_path_display: None,
                },
            },
        }
    }

    #[test]
    fn static_helper_bridge_returns_structured_catalog_response() {
        let bridge = DynHelperHostBridge::new(Arc::new(static_bridge()));
        let response = bridge
            .macro_catalog(&MobileMacroCatalogRequestWire {
                schema_version: 1,
                project: Some("sase".to_string()),
                source: None,
                tag: None,
                query: Some("phase".to_string()),
                include_pdf: false,
                limit: Some(20),
                device_id: None,
            })
            .unwrap();

        assert_eq!(
            serde_json::to_value(response).unwrap(),
            json!({
                "schema_version": 1,
                "result": {
                    "status": "success",
                    "message": null,
                    "warnings": [],
                    "skipped": [],
                    "partial_failure_count": null
                },
                "context": {
                    "project": "sase",
                    "scope": "explicit"
                },
                "entries": [{
                    "name": "bd/work_phase_bead",
                    "display_label": "Work phase bead",
                    "insertion": "#bd/work_phase_bead",
                    "reference_prefix": "#",
                    "kind": "prompt",
                    "description": "Work an assigned phase bead",
                    "source_bucket": "builtin",
                    "project": null,
                    "tags": ["beads"],
                    "input_signature": "bead_id",
                    "inputs": [{
                        "name": "bead_id",
                        "type": "word",
                        "description": null,
                        "required": true,
                        "default_display": null,
                        "position": 0,
                        "repeatable": false,
                        "keyword_only": false,
                        "choices": []
                    }],
                    "is_skill": false,
                    "content_preview": "Complete the bead",
                    "source_path_display": "macros/bd/work_phase_bead.md",
                    "definition_path": "/tmp/sase/macros/bd/work_phase_bead.md"
                }],
                "stats": {
                    "total_count": 1,
                    "project_count": 0,
                    "skill_count": 0,
                    "memory_count": 0,
                    "pdf_requested": false
                },
                "catalog_attachment": null
            })
        );
    }

    #[test]
    fn static_helper_bridge_returns_snippet_catalog_response() {
        let bridge = DynHelperHostBridge::new(Arc::new(static_bridge()));
        let response = bridge
            .snippet_catalog(&EditorSnippetCatalogRequestWire {
                schema_version: EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
                project: Some("sase".to_string()),
            })
            .unwrap();

        assert_eq!(
            serde_json::to_value(response).unwrap(),
            json!({
                "schema_version": EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
                "result": {
                    "status": "success",
                    "message": null,
                    "warnings": [],
                    "skipped": [],
                    "partial_failure_count": null
                },
                "context": {
                    "project": "sase",
                    "scope": "explicit"
                },
                "entries": [{
                    "trigger": "fix",
                    "template": "Fix $1$0",
                    "source": "snipstop",
                    "macro_name": null,
                    "description": "Fix snippet",
                    "source_path_display": "~/.config/snipstop/snippets.yml",
                    "match_mode": "word",
                    "scope": "global"
                }],
                "revision": null,
                "stats": {"total_count": 1}
            })
        );
    }

    #[test]
    fn static_helper_bridge_returns_vcs_repo_catalog_response() {
        let bridge = DynHelperHostBridge::new(Arc::new(static_bridge()));
        let response = bridge
            .vcs_repo_catalog(&VcsRepoCatalogRequest {
                schema_version: 1,
                workflow: "gh".to_string(),
                namespace: "bbugyi200".to_string(),
            })
            .unwrap();

        assert_eq!(response.status, "ok");
        assert_eq!(response.provider_display, "GitHub");
        assert_eq!(response.entries[0].name, "sase");
        assert_eq!(response.entries[0].r#ref, "bbugyi200/sase");
    }

    #[test]
    fn static_helper_bridge_returns_finalizer_catalog_response() {
        let mut bridge = static_bridge();
        bridge.finalizer_catalog_response = FinalizerCatalogResponse {
            schema_version: 1,
            status: "ok".to_string(),
            message: String::new(),
            entries: vec![crate::editor::DirectiveFinalizerEntry {
                value: "commit".to_string(),
                provider_ref: "builtin@commit".to_string(),
                required: true,
                documentation: "Commit attributable repository changes"
                    .to_string(),
                ..Default::default()
            }],
        };
        let bridge = DynHelperHostBridge::new(Arc::new(bridge));
        let response = bridge
            .finalizer_catalog(&FinalizerCatalogRequest {
                schema_version: 1,
                project: Some("sase".to_string()),
            })
            .unwrap();

        assert_eq!(response.status, "ok");
        assert_eq!(response.entries[0].value, "commit");
        assert!(response.entries[0].required);
        assert_eq!(response.entries[0].provider_ref, "builtin@commit");
    }

    #[test]
    fn finalizer_catalog_wire_accepts_legacy_and_extended_entry_json() {
        let legacy: crate::editor::DirectiveFinalizerEntry =
            serde_json::from_value(json!({
                "value": "commit",
                "display": "commit",
                "detail": "builtin@commit",
                "documentation": "Commit changes"
            }))
            .unwrap();
        assert_eq!(legacy.value, "commit");
        assert!(!legacy.required);
        assert!(!legacy.is_default);
        assert!(legacy.after.is_empty());
        assert_eq!(legacy.provider_ref, "");

        let extended: crate::editor::DirectiveFinalizerEntry =
            serde_json::from_value(json!({
                "value": "commit",
                "provider_ref": "builtin@commit",
                "required": true,
                "default": true,
                "after": ["lint"],
                "max_attempts": 2,
                "provenance_id": "user",
                "unknown_future_field": "ignored"
            }))
            .unwrap();
        assert!(extended.required);
        assert!(extended.is_default);
        assert_eq!(extended.after, ["lint"]);
        assert_eq!(extended.max_attempts, Some(2));
        assert_eq!(extended.provenance_id.as_deref(), Some("user"));

        let response: FinalizerCatalogResponse =
            serde_json::from_value(json!({
                "schema_version": 1,
                "status": "ok",
                "entries": [{"value": "lint"}]
            }))
            .unwrap();
        assert_eq!(response.message, "");
        assert_eq!(response.entries[0].value, "lint");
    }

    #[test]
    fn snippet_catalog_wire_accepts_minimal_entry_json() {
        let response: EditorSnippetCatalogResponseWire =
            serde_json::from_value(json!({
                "schema_version": EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
                "result": {
                    "status": "success",
                    "message": "loaded 1 snippet(s)",
                    "warnings": [],
                    "skipped": [],
                    "partial_failure_count": null
                },
                "context": {
                    "project": null,
                    "scope": "all_known"
                },
                "entries": [{
                    "trigger": "ship",
                    "template": "Ship $1$0",
                    "source": "macro"
                }],
                "stats": {"total_count": 1}
            }))
            .unwrap();

        assert_eq!(response.entries[0].trigger, "ship");
        assert_eq!(response.entries[0].macro_name, None);
        assert_eq!(
            response.schema_version,
            EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION
        );
        let value = serde_json::to_value(&response).unwrap();
        assert!(
            value
                .get("entries")
                .and_then(|entries| entries.get(0))
                .is_some_and(|entry| entry.get("xprompt_name").is_none()),
            "retired output key must be absent: {value}"
        );
        assert_eq!(
            value,
            json!({
                "schema_version": EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
                "result": {
                    "status": "success",
                    "message": "loaded 1 snippet(s)",
                    "warnings": [],
                    "skipped": [],
                    "partial_failure_count": null
                },
                "context": {
                    "project": null,
                    "scope": "all_known"
                },
                "entries": [{
                    "trigger": "ship",
                    "template": "Ship $1$0",
                    "source": "macro",
                    "macro_name": null,
                    "description": null,
                    "source_path_display": null,
                    "match_mode": "word",
                    "scope": null
                }],
                "stats": {"total_count": 1},
                "revision": null
            })
        );
    }

    /// Run a just-written helper script through `/bin/sh` rather than making
    /// it executable and exec-ing it directly.
    ///
    /// Exec-ing a file this process only just finished writing races every
    /// other thread in the test binary: a concurrent `Command::spawn` forks
    /// between `fs::write`'s open and close, the forked child inherits the
    /// write descriptor, and the exec here fails with `ETXTBSY`. Passing the
    /// script as an argument means nothing ever execs it.
    #[cfg(unix)]
    fn sh_bridge_command(script: &std::path::Path) -> Vec<String> {
        vec!["/bin/sh".to_string(), script.to_string_lossy().into_owned()]
    }

    #[cfg(unix)]
    #[test]
    fn command_helper_bridge_invokes_editor_snippet_catalog() {
        use std::fs;

        let temp = tempfile::tempdir().unwrap();
        let script = temp.path().join("helper");
        fs::write(
            &script,
            r#"#!/bin/sh
if [ "$1" != "editor" ] || [ "$2" != "helper-bridge" ] || [ "$3" != "snippet-catalog" ]; then
  exit 7
fi
cat >/dev/null
printf '%s\n' '{"schema_version":2,"result":{"status":"success","message":null,"warnings":[],"skipped":[],"partial_failure_count":null},"context":{"project":"sase","scope":"explicit"},"entries":[{"trigger":"fix","template":"Fix $1$0","source":"snipstop","macro_name":null,"description":null,"source_path_display":"~/.config/snipstop/snippets.yml","match_mode":"word","scope":"global"}],"revision":null,"stats":{"total_count":1}}'
"#,
        )
        .unwrap();

        let bridge = CommandHelperHostBridge::new(sh_bridge_command(&script));
        let response = bridge
            .snippet_catalog(&EditorSnippetCatalogRequestWire {
                schema_version: EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
                project: Some("sase".to_string()),
            })
            .unwrap();

        assert_eq!(response.entries[0].trigger, "fix");
    }

    #[cfg(unix)]
    #[test]
    fn command_helper_bridge_invokes_editor_vcs_repo_catalog() {
        use std::fs;

        let temp = tempfile::tempdir().unwrap();
        let script = temp.path().join("helper");
        fs::write(
            &script,
            r#"#!/bin/sh
if [ "$1" != "editor" ] || [ "$2" != "helper-bridge" ] || [ "$3" != "vcs-repo-catalog" ]; then
  exit 7
fi
cat >"$0.request.json"
printf '%s\n' '{"schema_version":1,"status":"ok","error_kind":null,"message":"","provider_display":"GitHub","stale":false,"entries":[{"name":"sase","ref":"bbugyi200/sase","description":"SASE repo","visibility":"private","is_fork":false,"is_archived":false,"pushed_at":"2026-07-07T18:00:00Z"}]}'
"#,
        )
        .unwrap();

        let bridge = CommandHelperHostBridge::new(sh_bridge_command(&script));
        let response = bridge
            .vcs_repo_catalog(&VcsRepoCatalogRequest {
                schema_version: 1,
                workflow: "gh".to_string(),
                namespace: "bbugyi200".to_string(),
            })
            .unwrap();

        assert_eq!(response.entries[0].r#ref, "bbugyi200/sase");
        let request: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(format!(
                "{}.request.json",
                script.to_string_lossy()
            ))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(request["workflow"], "gh");
        assert_eq!(request["namespace"], "bbugyi200");
    }

    #[cfg(unix)]
    #[test]
    fn command_helper_bridge_invokes_editor_finalizer_catalog() {
        use std::fs;

        let temp = tempfile::tempdir().unwrap();
        let script = temp.path().join("helper");
        fs::write(
            &script,
            r#"#!/bin/sh
if [ "$1" != "editor" ] || [ "$2" != "helper-bridge" ] || [ "$3" != "finalizer-catalog" ]; then
  exit 7
fi
cat >"$0.request.json"
printf '%s\n' '{"schema_version":1,"status":"ok","message":"","entries":[{"value":"commit","provider_ref":"builtin@commit","required":true}]}'
"#,
        )
        .unwrap();

        let bridge = CommandHelperHostBridge::new(sh_bridge_command(&script));
        let response = bridge
            .finalizer_catalog(&FinalizerCatalogRequest {
                schema_version: 1,
                project: Some("sase".to_string()),
            })
            .unwrap();

        assert_eq!(response.entries[0].value, "commit");
        assert!(response.entries[0].required);
        let request: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(format!(
                "{}.request.json",
                script.to_string_lossy()
            ))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(request["schema_version"], 1);
        assert_eq!(request["project"], "sase");
    }

    #[test]
    fn macro_catalog_entry_wire_accepts_old_and_new_definition_path_json() {
        let old_json = json!({
            "name": "review",
            "display_label": "review",
            "insertion": "#review",
            "reference_prefix": "#",
            "kind": "macro",
            "description": null,
            "source_bucket": "project",
            "project": null,
            "tags": [],
            "input_signature": null,
            "inputs": [{
                "name": "path",
                "type": "path",
                "required": true,
                "default_display": null,
                "position": 0
            }],
            "is_skill": false,
            "content_preview": null,
            "source_path_display": "sase/macros/review.md"
        });
        let old_entry: MobileMacroCatalogEntryWire =
            serde_json::from_value(old_json).unwrap();
        assert_eq!(old_entry.definition_path, None);
        assert_eq!(old_entry.definition_range, None);
        assert_eq!(old_entry.inputs[0].description, None);
        assert!(!old_entry.inputs[0].repeatable);
        assert!(!old_entry.inputs[0].keyword_only);
        assert_eq!(
            serde_json::to_value(&old_entry).unwrap(),
            json!({
                "name": "review",
                "display_label": "review",
                "insertion": "#review",
                "reference_prefix": "#",
                "kind": "macro",
                "description": null,
                "source_bucket": "project",
                "project": null,
                "tags": [],
                "input_signature": null,
                "inputs": [{
                    "name": "path",
                    "type": "path",
                    "description": null,
                    "required": true,
                    "default_display": null,
                    "position": 0,
                    "repeatable": false,
                    "keyword_only": false,
                    "choices": []
                }],
                "is_skill": false,
                "content_preview": null,
                "source_path_display": "sase/macros/review.md"
            })
        );

        let new_entry: MobileMacroCatalogEntryWire =
            serde_json::from_value(json!({
                "name": "review",
                "display_label": "review",
                "insertion": "#review",
                "reference_prefix": "#",
                "kind": "macro",
                "description": null,
                "source_bucket": "project",
                "project": null,
                "tags": [],
                "input_signature": null,
                "inputs": [],
                "is_skill": false,
                "content_preview": null,
                "source_path_display": "sase/macros/review.md",
                "definition_path": "/workspace/sase/macros/review.md",
                "definition_range": {
                    "start": {"line": 8, "character": 2},
                    "end": {"line": 8, "character": 8}
                }
            }))
            .unwrap();
        assert_eq!(
            new_entry.definition_path.as_deref(),
            Some("/workspace/sase/macros/review.md")
        );
        assert_eq!(
            new_entry.definition_range.map(|range| range.start.line),
            Some(8)
        );
    }

    #[test]
    fn patch_tag_entry_serializes_canonical_patch_key() {
        let entry = MobilePatchTagEntryWire {
            tag: "#gh:feature".to_string(),
            project: Some("sase".to_string()),
            patch: "feature".to_string(),
            title: Some("Feature".to_string()),
            status: "WIP".to_string(),
            workflow: Some("gh".to_string()),
            source_path_display: None,
        };
        let value = serde_json::to_value(&entry).unwrap();
        assert_eq!(value["patch"], "feature");
        assert!(value.get("changespec").is_none());
        let from_legacy: MobilePatchTagEntryWire =
            serde_json::from_value(json!({
                "tag": "#gh:feature",
                "project": "sase",
                "changespec": "feature",
                "title": "Feature",
                "status": "WIP",
                "workflow": "gh",
                "source_path_display": null
            }))
            .unwrap();
        assert_eq!(from_legacy.patch, "feature");
    }
}
