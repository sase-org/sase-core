use std::{path::PathBuf, sync::Arc};

use lsp_types::{CompletionResponse, GotoDefinitionResponse, Position, Uri};
use sase_core::{
    AgentCatalogRequest, AgentCatalogResponse, EditorSnippetCatalogRequestWire,
    EditorSnippetCatalogResponseWire, FinalizerCatalogRequest,
    FinalizerCatalogResponse, HelperHostBridge, HostBridgeError,
    MobileMacroCatalogRequestWire, MobileMacroCatalogResponseWire,
    StaticHelperHostBridge,
};
use tower_lsp_server::{LspService, UriExt};

use super::super::state::ServerConfig;
use super::super::MacroLspServer;
use super::support::*;

#[derive(Debug, Clone)]
struct ProjectCatalogBridge {
    alpha: StaticHelperHostBridge,
    beta: StaticHelperHostBridge,
}

impl HelperHostBridge for ProjectCatalogBridge {
    fn agent_catalog(
        &self,
        request: &AgentCatalogRequest,
    ) -> Result<AgentCatalogResponse, HostBridgeError> {
        self.alpha.agent_catalog(request)
    }

    fn finalizer_catalog(
        &self,
        request: &FinalizerCatalogRequest,
    ) -> Result<FinalizerCatalogResponse, HostBridgeError> {
        self.alpha.finalizer_catalog(request)
    }

    fn macro_catalog(
        &self,
        request: &MobileMacroCatalogRequestWire,
    ) -> Result<MobileMacroCatalogResponseWire, HostBridgeError> {
        match request.project.as_deref() {
            Some("beta") => self.beta.macro_catalog(request),
            _ => self.alpha.macro_catalog(request),
        }
    }

    fn snippet_catalog(
        &self,
        request: &EditorSnippetCatalogRequestWire,
    ) -> Result<EditorSnippetCatalogResponseWire, HostBridgeError> {
        match request.project.as_deref() {
            Some("beta") => self.beta.snippet_catalog(request),
            _ => self.alpha.snippet_catalog(request),
        }
    }
}

fn project_bridge(root: &std::path::Path) -> ProjectCatalogBridge {
    let alpha_definition = root.join("alpha/macros.md");
    let beta_definition = root.join("beta/macros.md");
    std::fs::create_dir_all(alpha_definition.parent().unwrap()).unwrap();
    std::fs::create_dir_all(beta_definition.parent().unwrap()).unwrap();
    std::fs::write(&alpha_definition, "alpha definition").unwrap();
    std::fs::write(&beta_definition, "beta definition").unwrap();
    let mut alpha_macro = catalog_entry(
        "macro_alpha",
        "#macro_alpha",
        None,
        Vec::new(),
        Some(alpha_definition.to_string_lossy().into_owned()),
    );
    let mut swarm = catalog_entry(
        "research_swarm",
        "#research_swarm",
        Some("(prompt: text, bead_id: word, plan: bool, linker: bool)".into()),
        vec![
            input_hint("prompt", "text", true, 0),
            input_hint("bead_id", "word", false, 1),
            input_hint("plan", "bool", false, 2),
            input_hint("linker", "bool", false, 3),
        ],
        None,
    );
    swarm.tags = vec!["swarm".to_string()];
    swarm.task_dispatch = Some(
        serde_json::from_value(serde_json::json!({
            "prompt_input": "prompt",
            "bead_input": "bead_id",
            "delivery_kind": "research",
            "output_stores": ["research"],
            "plan_arg": "plan",
            "linker_args": ["linker"]
        }))
        .unwrap(),
    );
    alpha_macro.tags.clear();

    ProjectCatalogBridge {
        alpha: bridge_with_catalog_and_snippets(
            vec![alpha_macro, swarm],
            vec![snippet_entry("shared", "hello #{project}", "snipstop")],
        ),
        beta: bridge_with_catalog_and_snippets(
            vec![catalog_entry(
                "macro_beta",
                "#macro_beta",
                None,
                Vec::new(),
                Some(beta_definition.to_string_lossy().into_owned()),
            )],
            vec![snippet_entry("shared", "goodbye #{project}", "snipstop")],
        ),
    }
}

fn project_catalog_file(directory: &tempfile::TempDir) -> PathBuf {
    let path = directory.path().join("projects.json");
    std::fs::write(
        &path,
        serde_json::to_vec(&serde_json::json!({
            "schema_version": 5,
            "workflow_names": ["gh"],
            "entries": [],
            "namespaces": {},
            "accent_palette": [],
            "project_tags": [
                {
                    "key": "alpha-key",
                    "name": "alpha",
                    "aliases": ["alpha team"],
                    "workflow_type": "gh",
                    "state": "enabled",
                    "workspace_dir": null
                },
                {
                    "key": "beta-key",
                    "name": "beta",
                    "aliases": [],
                    "workflow_type": "gh",
                    "state": "enabled",
                    "workspace_dir": null
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    path
}

fn server_with_projects(
    directory: &tempfile::TempDir,
) -> (LspService<MacroLspServer>, PathBuf) {
    let project_catalog = project_catalog_file(directory);
    let bridge = Arc::new(project_bridge(directory.path()));
    let (service, _) = LspService::new(move |client| {
        MacroLspServer::with_bridge(client, bridge)
    });
    let server = service.inner();
    *server.config.write().unwrap() = ServerConfig {
        root_dir: Some(directory.path().join("trusted-root")),
        project: Some("default-project".to_string()),
        catalog_key: directory
            .path()
            .join("trusted-root")
            .display()
            .to_string(),
        vcs_project_catalog: Some(project_catalog.clone()),
        snippet_support: true,
        ..ServerConfig::default()
    };
    (service, project_catalog)
}

fn labels(response: CompletionResponse) -> Vec<String> {
    match response {
        CompletionResponse::Array(items) => {
            items.into_iter().map(|item| item.label).collect()
        }
        CompletionResponse::List(list) => {
            list.items.into_iter().map(|item| item.label).collect()
        }
    }
}

fn completion_text(item: &lsp_types::CompletionItem) -> Option<&str> {
    match item.text_edit.as_ref()? {
        lsp_types::CompletionTextEdit::Edit(edit) => Some(&edit.new_text),
        lsp_types::CompletionTextEdit::InsertAndReplace(edit) => {
            Some(&edit.new_text)
        }
    }
}

#[tokio::test]
async fn virtual_uris_keep_project_catalogs_and_snippets_isolated() {
    let directory = tempfile::tempdir().unwrap();
    let (service, _) = server_with_projects(&directory);
    let server = service.inner();
    let alpha_uri: Uri =
        "sase-block://capture?project=alpha%20team&bob_block=1"
            .parse()
            .unwrap();
    let beta_uri: Uri = "sase-block://vault/note#42?project=beta&bob_block=1"
        .parse()
        .unwrap();
    let alpha = server.open_document(
        &alpha_uri,
        "markdown".to_string(),
        "#ma".to_string(),
    );
    let beta = server.open_document(
        &beta_uri,
        "markdown".to_string(),
        "#ma".to_string(),
    );
    assert!(
        alpha.eligible,
        "context={:?}, uri={alpha_uri:?}",
        alpha.context
    );
    assert!(
        beta.eligible,
        "context={:?}, uri={beta_uri:?}",
        beta.context
    );
    assert!(alpha.context.sase_block);
    assert!(beta.context.sase_block);
    server
        .documents
        .write()
        .unwrap()
        .insert(alpha_uri.to_string(), alpha.clone());
    server
        .documents
        .write()
        .unwrap()
        .insert(beta_uri.to_string(), beta.clone());

    // Interleave requests in one server. Each URI loads and reuses its own
    // trusted-root/project cache entry.
    let alpha_labels = labels(
        server
            .completion_for_uri_document(
                &alpha_uri,
                &alpha,
                Position::new(0, 3),
                None,
                None,
            )
            .await
            .unwrap(),
    );
    let beta_labels = labels(
        server
            .completion_for_uri_document(
                &beta_uri,
                &beta,
                Position::new(0, 3),
                None,
                None,
            )
            .await
            .unwrap(),
    );
    let alpha_again = labels(
        server
            .completion_for_uri_document(
                &alpha_uri,
                &alpha,
                Position::new(0, 3),
                None,
                None,
            )
            .await
            .unwrap(),
    );
    assert!(alpha_labels
        .iter()
        .any(|label| label.contains("macro_alpha")));
    assert!(!alpha_labels
        .iter()
        .any(|label| label.contains("macro_beta")));
    assert!(beta_labels.iter().any(|label| label.contains("macro_beta")));
    assert!(!beta_labels
        .iter()
        .any(|label| label.contains("macro_alpha")));
    assert_eq!(alpha_again, alpha_labels);

    let alpha_definition = directory.path().join("alpha/macros.md");
    let beta_definition = directory.path().join("beta/macros.md");
    for (uri, document, expected_hover, expected_path) in [
        (&alpha_uri, &alpha, "macro_alpha prompt", &alpha_definition),
        (&beta_uri, &beta, "macro_beta prompt", &beta_definition),
    ] {
        let macro_text = if expected_hover.contains("alpha") {
            "#macro_alpha"
        } else {
            "#macro_beta"
        };
        let hover = server
            .hover_for_uri_document(
                uri,
                macro_text.to_string(),
                Position::new(0, 3),
                &document.language_id,
                &document.context,
            )
            .await
            .expect("project-specific macro hover");
        assert!(
            serde_json::to_string(&hover)
                .unwrap()
                .contains(expected_hover),
            "{hover:?}"
        );
        let definition = server
            .definition_for_uri_text(
                macro_text.to_string(),
                Position::new(0, 3),
                &document.context,
            )
            .await
            .expect("project-specific macro definition");
        let GotoDefinitionResponse::Scalar(location) = definition else {
            panic!("expected one macro definition");
        };
        assert_eq!(
            location.uri,
            Uri::from_file_path(expected_path.as_path()).unwrap()
        );
    }

    let alpha_snippet_document = server.open_document(
        &alpha_uri,
        "markdown".to_string(),
        "sh".to_string(),
    );
    let alpha_snippet = server
        .completion_for_uri_document(
            &alpha_uri,
            &alpha_snippet_document,
            Position::new(0, 2),
            None,
            None,
        )
        .await
        .unwrap();
    let CompletionResponse::Array(items) = alpha_snippet else {
        panic!("expected snippet completion array");
    };
    assert_eq!(
        completion_text(
            items.iter().find(|item| item.label == "shared").unwrap()
        ),
        Some("hello alpha")
    );

    let beta_snippet_document = server.open_document(
        &beta_uri,
        "markdown".to_string(),
        "sh".to_string(),
    );
    let beta_snippet = server
        .completion_for_uri_document(
            &beta_uri,
            &beta_snippet_document,
            Position::new(0, 2),
            None,
            None,
        )
        .await
        .unwrap();
    let CompletionResponse::Array(items) = beta_snippet else {
        panic!("expected snippet completion array");
    };
    assert_eq!(
        completion_text(
            items.iter().find(|item| item.label == "shared").unwrap()
        ),
        Some("goodbye beta")
    );

    let (alpha_config, _) =
        server.config_for_document(&alpha.context, &alpha.text);
    assert_eq!(
        alpha_config.root_dir,
        Some(directory.path().join("trusted-root"))
    );

    // Explicit refresh reloads the default and each open virtual project
    // partition. Closing and reopening recomputes the URI context.
    server.refresh_catalog_explicit().await;
    let refreshed_beta = labels(
        server
            .completion_for_uri_document(
                &beta_uri,
                &beta,
                Position::new(0, 3),
                None,
                None,
            )
            .await
            .unwrap(),
    );
    assert!(refreshed_beta
        .iter()
        .any(|label| label.contains("macro_beta")));

    server
        .documents
        .write()
        .unwrap()
        .remove(&alpha_uri.to_string());
    let reopened = server.open_document(
        &alpha_uri,
        "markdown".to_string(),
        "#ma".to_string(),
    );
    assert!(reopened.context.sase_block);
    server
        .documents
        .write()
        .unwrap()
        .insert(alpha_uri.to_string(), reopened.clone());
    let reopened_labels = labels(
        server
            .completion_for_uri_document(
                &alpha_uri,
                &reopened,
                Position::new(0, 3),
                None,
                None,
            )
            .await
            .unwrap(),
    );
    assert!(reopened_labels
        .iter()
        .any(|label| label.contains("macro_alpha")));
}

#[tokio::test]
async fn block_context_recomputes_leading_projects_and_rejects_unknowns() {
    let directory = tempfile::tempdir().unwrap();
    let (service, _) = server_with_projects(&directory);
    let server = service.inner();
    let uri: Uri = "sase-block://capture?project=alpha&bob_block=1"
        .parse()
        .unwrap();
    let with_override = server.open_document(
        &uri,
        "markdown".to_string(),
        "+beta #macro".to_string(),
    );
    let (selected, _) =
        server.config_for_document(&with_override.context, &with_override.text);
    assert_eq!(selected.project.as_deref(), Some("beta"));
    assert!(selected.catalog_key.ends_with("project=beta-key"));

    let cleared = server.changed_document(
        &uri,
        "markdown".to_string(),
        "#macro".to_string(),
        Some(&with_override),
    );
    let (selected, _) =
        server.config_for_document(&cleared.context, &cleared.text);
    assert_eq!(selected.project.as_deref(), Some("alpha"));
    assert!(selected.catalog_key.ends_with("project=alpha-key"));

    let invalid_uri: Uri = "sase-block://capture?project=unknown&bob_block=1"
        .parse()
        .unwrap();
    let invalid = server.open_document(
        &invalid_uri,
        "markdown".to_string(),
        "#ma".to_string(),
    );
    let (invalid_config, diagnostic) =
        server.config_for_document(&invalid.context, &invalid.text);
    assert!(!invalid_config.catalogs_allowed);
    assert_eq!(
        diagnostic.as_ref().and_then(|value| value.code.as_ref()),
        Some(&lsp_types::NumberOrString::String(
            "invalid_virtual_project".to_string()
        ))
    );
    let diagnostics = server
        .diagnostics_for_uri_context(
            &invalid_uri,
            invalid.text.clone(),
            &invalid.context,
        )
        .await;
    assert!(diagnostics_contain_code(
        &diagnostics,
        "invalid_virtual_project"
    ));
    let labels = labels(
        server
            .completion_for_uri_document(
                &invalid_uri,
                &invalid,
                Position::new(0, 3),
                None,
                None,
            )
            .await
            .unwrap(),
    );
    assert!(!labels.iter().any(|label| label.contains("macro_alpha")));
    assert!(!labels.iter().any(|label| label.contains("macro_beta")));
}

#[tokio::test]
async fn block_scope_offers_bead_id_and_allows_dispatch_prompt_supply() {
    let directory = tempfile::tempdir().unwrap();
    let (service, _) = server_with_projects(&directory);
    let server = service.inner();
    let uri: Uri = "sase-block://capture?project=alpha&bob_block=1"
        .parse()
        .unwrap();
    let text = "{{ be }}";
    let document =
        server.open_document(&uri, "markdown".to_string(), text.to_string());
    let response = server
        .completion_for_uri_document(
            &uri,
            &document,
            Position::new(0, 5),
            None,
            None,
        )
        .await
        .unwrap();
    assert!(labels(response).iter().any(|label| label == "bead_id"));

    let text = "#research_swarm";
    let document =
        server.open_document(&uri, "markdown".to_string(), text.to_string());
    let diagnostics = server
        .diagnostics_for_uri_context(&uri, text.to_string(), &document.context)
        .await;
    assert!(!diagnostics_contain_code(
        &diagnostics,
        "missing_required_arg"
    ));
    assert!(!diagnostics_contain_code(
        &diagnostics,
        "missing_task_dispatch"
    ));

    let text = "😀 #unknown_macro";
    let document =
        server.open_document(&uri, "markdown".to_string(), text.to_string());
    let (config, _) = server.config_for_document(&document.context, text);
    assert!(config.catalogs_allowed);
    let diagnostics = server
        .diagnostics_for_uri_context(&uri, text.to_string(), &document.context)
        .await;
    let unknown_macro = diagnostics
        .iter()
        .find(|diagnostic| {
            matches!(
                diagnostic.code.as_ref(),
                Some(lsp_types::NumberOrString::String(code))
                    if code == "unknown_macro"
            )
        })
        .expect("unknown macro diagnostic");
    // The emoji occupies two UTF-16 code units, followed by one space.
    assert_eq!(unknown_macro.range.start.character, 3);
}

#[tokio::test]
async fn repeated_leading_override_shows_diagnostic_and_disables_catalogs() {
    let directory = tempfile::tempdir().unwrap();
    let (service, _) = server_with_projects(&directory);
    let server = service.inner();
    let uri: Uri = "sase-block://capture?project=alpha&bob_block=1"
        .parse()
        .unwrap();
    let text = "+alpha +alpha #macro_alpha";
    let document =
        server.open_document(&uri, "markdown".to_string(), text.to_string());
    let (config, _) = server.config_for_document(&document.context, text);
    assert!(!config.catalogs_allowed);
    let diagnostics = server
        .diagnostics_for_uri_context(&uri, text.to_string(), &document.context)
        .await;
    assert!(diagnostics_contain_code(
        &diagnostics,
        "multiple_leading_overrides"
    ));
}

#[tokio::test]
async fn a_block_may_start_several_agents() {
    let directory = tempfile::tempdir().unwrap();
    let (service, _) = server_with_projects(&directory);
    let server = service.inner();
    let uri: Uri = "sase-block://capture?project=alpha&bob_block=1"
        .parse()
        .unwrap();
    for (text, expected) in [
        (
            "%id:fix %{%m:opus | %m:sonnet} Fix it.\n---\n%wait\nPick one.",
            None,
        ),
        ("%m:opus Fix it.\n---\n%m:sonnet Check it.", None),
        ("%{one | two", Some("unclosed_alternation")),
        ("%clan:team Fix it.", Some("user_identity_directive")),
        (
            "Fix it.\n---\n+beta Check it.",
            Some("misplaced_project_override"),
        ),
    ] {
        let document = server.open_document(
            &uri,
            "markdown".to_string(),
            text.to_string(),
        );
        let diagnostics = server
            .diagnostics_for_uri_context(
                &uri,
                text.to_string(),
                &document.context,
            )
            .await;
        match expected {
            None => assert!(diagnostics.is_empty(), "{text}: {diagnostics:?}"),
            Some(code) => assert!(
                diagnostics_contain_code(&diagnostics, code),
                "{text}: {diagnostics:?}"
            ),
        }
    }
}
