//! Completion inside Bob's virtual recipe documents (`bob_block=1`): macros
//! still complete after a directive value, and automatic requests in prose
//! stay quiet.

use std::sync::Arc;

use lsp_types::{CompletionResponse, CompletionTriggerKind, Position, Uri};
use sase_core::native::env::TestEnvGuard;
use tower_lsp_server::LspService;

use super::super::state::ServerConfig;
use super::super::MacroLspServer;
use super::support::*;

/// The capture panel puts its marker in the query, Obsidian in the fragment.
const RECIPE_URIS: [&str; 2] = [
    "sase-block://capture/1?bob_block=1",
    "sase-block://note#2?bob_block=1",
];
const PLAIN_URI: &str = "sase-block://note#2";

const AUTOMATIC: Option<CompletionTriggerKind> =
    Some(CompletionTriggerKind::TRIGGER_CHARACTER);
const INVOKED: Option<CompletionTriggerKind> =
    Some(CompletionTriggerKind::INVOKED);

const HISTORY_ROW: &str = "docs/palette.md";
const SNIPPET_ROW: &str = "apply";

/// Prose that falls back to file history or to snippets, with the one row
/// the fallback returns.
const PROSE: [(&str, &str); 6] = [
    ("note:", HISTORY_ROW),
    ("a,", HISTORY_ROW),
    ("fix (", HISTORY_ROW),
    ("50%", HISTORY_ROW),
    ("#paint ", HISTORY_ROW),
    ("fix (a", SNIPPET_ROW),
];

struct Fixture {
    service: LspService<MacroLspServer>,
    _directory: tempfile::TempDir,
    _env: TestEnvGuard,
}

impl Fixture {
    /// A server with one project (`demo`), one macro (`#paint`), one snippet
    /// and one file-history row, all isolated from the real home directory.
    fn new() -> Self {
        let env = TestEnvGuard::new();
        let directory = tempfile::tempdir().unwrap();
        env.set("HOME", directory.path());
        std::fs::create_dir(directory.path().join(".sase")).unwrap();
        std::fs::write(
            directory.path().join(".sase/file_reference_history.json"),
            serde_json::json!({ "paths": [HISTORY_ROW] }).to_string(),
        )
        .unwrap();
        let root = directory.path().join("root");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("sketch.md"), "sketch").unwrap();
        let project_catalog = directory.path().join("projects.json");
        std::fs::write(
            &project_catalog,
            serde_json::json!({
                "schema_version": 5,
                "workflow_names": ["gh"],
                "entries": [],
                "namespaces": {},
                "accent_palette": [],
                "project_tags": [{
                    "key": "demo-key",
                    "name": "demo",
                    "aliases": [],
                    "workflow_type": "gh",
                    "state": "enabled",
                    "workspace_dir": null
                }]
            })
            .to_string(),
        )
        .unwrap();
        let bridge = Arc::new(bridge_with_catalog_and_snippets(
            vec![catalog_entry("paint", "#paint", None, Vec::new(), None)],
            vec![snippet_entry(SNIPPET_ROW, "apply $1", "snipstop")],
        ));
        let (service, _) = LspService::new(move |client| {
            MacroLspServer::with_bridge(client, bridge)
        });
        *service.inner().config.write().unwrap() = ServerConfig {
            root_dir: Some(root),
            vcs_project_catalog: Some(project_catalog),
            snippet_support: true,
            ..ServerConfig::default()
        };
        Self {
            service,
            _directory: directory,
            _env: env,
        }
    }

    /// Labels offered with the caret at the end of the one-line `text`.
    async fn labels(
        &self,
        uri: &str,
        text: &str,
        trigger: Option<CompletionTriggerKind>,
    ) -> Vec<String> {
        let server = self.service.inner();
        let uri: Uri = uri.parse().unwrap();
        let document = server.open_document(
            &uri,
            "markdown".to_string(),
            text.to_string(),
        );
        let character = text.encode_utf16().count() as u32;
        let items = match server
            .completion_for_uri_document(
                &uri,
                &document,
                Position::new(0, character),
                trigger,
                None,
            )
            .await
        {
            None => Vec::new(),
            Some(CompletionResponse::Array(items)) => items,
            Some(CompletionResponse::List(list)) => list.items,
        };
        items.into_iter().map(|item| item.label).collect()
    }
}

#[tokio::test]
async fn macros_complete_after_a_directive_value() {
    let fixture = Fixture::new();
    for uri in RECIPE_URIS {
        for trigger in [AUTOMATIC, INVOKED, None] {
            let alone = fixture.labels(uri, "#p", trigger).await;
            assert!(alone.iter().any(|label| label == "#paint"), "{alone:?}");
            for text in [
                "%m:opal #p",
                "%effort:high #p",
                "%m:\"a b\" #p",
                "+demo %m:opal #p",
                "\u{1F642} %m:opal #p",
            ] {
                assert_eq!(
                    fixture.labels(uri, text, trigger).await,
                    alone,
                    "{uri} {text}"
                );
            }
        }
        let unknown =
            fixture.labels(uri, "+nowhere %m:opal #p", AUTOMATIC).await;
        assert!(
            !unknown.iter().any(|label| label == "#paint"),
            "an unknown leading project keeps its catalog closed: {unknown:?}"
        );
    }
}

#[tokio::test]
async fn automatic_requests_stay_quiet_in_recipe_prose() {
    let fixture = Fixture::new();
    for uri in RECIPE_URIS {
        for (text, row) in PROSE {
            for automatic in [
                CompletionTriggerKind::TRIGGER_CHARACTER,
                CompletionTriggerKind::TRIGGER_FOR_INCOMPLETE_COMPLETIONS,
            ] {
                let labels = fixture.labels(uri, text, Some(automatic)).await;
                assert_eq!(labels, Vec::<String>::new(), "{uri} {text}");
            }
            for trigger in [INVOKED, None] {
                let labels = fixture.labels(uri, text, trigger).await;
                assert_eq!(labels, [row], "{uri} {text} {trigger:?}");
            }
        }
    }
}

#[tokio::test]
async fn automatic_requests_keep_prose_fallbacks_outside_recipes() {
    let fixture = Fixture::new();
    for (text, row) in PROSE {
        for trigger in [AUTOMATIC, INVOKED, None] {
            let labels = fixture.labels(PLAIN_URI, text, trigger).await;
            assert_eq!(labels, [row], "{text} {trigger:?}");
        }
    }
}

#[tokio::test]
async fn automatic_requests_keep_real_recipe_completions() {
    let fixture = Fixture::new();
    for uri in RECIPE_URIS {
        for (text, row) in [
            ("%", "%model"),
            ("%m:opal %", "%model"),
            ("%{a | %", "%model"),
            ("%effort:", "high"),
            ("./sk", "sketch.md"),
        ] {
            let labels = fixture.labels(uri, text, AUTOMATIC).await;
            assert!(
                labels.iter().any(|label| label.contains(row)),
                "{uri} {text}: {labels:?}"
            );
        }
    }
}

#[tokio::test]
async fn recipes_hide_directives_that_blocks_refuse() {
    let fixture = Fixture::new();
    let refused = ["%repeat", "%dispatch", "%clan", "%proc", "%if::"];
    for snippet_support in [true, false] {
        fixture
            .service
            .inner()
            .config
            .write()
            .unwrap()
            .snippet_support = snippet_support;
        for uri in RECIPE_URIS {
            for trigger in [AUTOMATIC, INVOKED, None] {
                let labels = fixture.labels(uri, "%", trigger).await;
                for name in refused {
                    assert!(
                        !labels.iter().any(|label| label.starts_with(name)),
                        "{uri} {name}: {labels:?}"
                    );
                }
                for kept in ["%if", "%if(should_run=...)", "%id", "%wait"] {
                    assert!(
                        labels.iter().any(|label| label == kept),
                        "{uri} {kept}: {labels:?}"
                    );
                }
            }
            assert_eq!(
                fixture.labels(uri, "%rep", INVOKED).await,
                Vec::<String>::new()
            );
        }
        let plain = fixture.labels(PLAIN_URI, "%", INVOKED).await;
        for name in refused {
            assert!(
                plain.iter().any(|label| label.starts_with(name)),
                "{name}: {plain:?}"
            );
        }
    }
}
