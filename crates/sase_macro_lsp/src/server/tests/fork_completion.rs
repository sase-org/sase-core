//! Accepting a row inside a fork (`%{ a | b }`) changes only the value at the
//! caret.

use std::sync::Arc;

use lsp_types::{CompletionItem, CompletionTextEdit, Position, TextEdit};
use sase_core::native::env::TestEnvGuard;
use sase_core::DocumentSnapshot;
use tower_lsp_server::LspService;

use super::super::state::ServerConfig;
use super::super::MacroLspServer;
use super::support::*;

struct Fixture {
    service: LspService<MacroLspServer>,
    _directory: tempfile::TempDir,
    _env: TestEnvGuard,
}

impl Fixture {
    fn new() -> Self {
        let env = TestEnvGuard::new();
        let directory = tempfile::tempdir().unwrap();
        env.set("HOME", directory.path());
        std::fs::create_dir(directory.path().join(".sase")).unwrap();
        std::fs::write(
            directory.path().join(".sase/file_reference_history.json"),
            serde_json::json!({ "paths": ["docs/palette.md"] }).to_string(),
        )
        .unwrap();
        let model_catalog = directory.path().join("models.json");
        write_model_catalog_with_providers(&model_catalog);
        let project_catalog = directory.path().join("projects.json");
        write_vcs_ref_catalog(&project_catalog);
        let mut mode = input_hint("mode", "word", true, 0);
        mode.value_role = Some("model".to_string());
        let bridge =
            Arc::new(bridge_with_catalog_entries(vec![catalog_entry(
                "paint",
                "#paint",
                None,
                vec![mode],
                None,
            )]));
        let (service, _) = LspService::new(move |client| {
            MacroLspServer::with_bridge(client, bridge)
        });
        *service.inner().config.write().unwrap() = ServerConfig {
            root_dir: Some(directory.path().to_path_buf()),
            model_catalog: Some(model_catalog),
            vcs_project_catalog: Some(project_catalog),
            ..ServerConfig::default()
        };
        Self {
            service,
            _directory: directory,
            _env: env,
        }
    }

    async fn items(&self, text: &str, caret: usize) -> Vec<CompletionItem> {
        let position = DocumentSnapshot::new(text)
            .byte_offset_to_position(caret)
            .unwrap();
        self.service
            .inner()
            .completion_for_text(
                text.to_string(),
                Position::new(position.line, position.character),
            )
            .await
            .map(completion_items)
            .unwrap_or_default()
    }

    /// The text after accepting the row labelled `label` at the `▮` caret.
    async fn accept(&self, marked: &str, label: &str) -> String {
        let caret = marked.find('▮').unwrap();
        let text = marked.replace('▮', "");
        let items = self.items(&text, caret).await;
        let item = items
            .iter()
            .find(|item| item.label == label)
            .unwrap_or_else(|| panic!("no {label} row in {marked}"));
        apply(&text, &edits(item))
    }
}

fn edits(item: &CompletionItem) -> Vec<TextEdit> {
    let mut edits = item.additional_text_edits.clone().unwrap_or_default();
    if let Some(CompletionTextEdit::Edit(edit)) = &item.text_edit {
        edits.push(edit.clone());
    }
    edits
}

fn byte_range(text: &str, edit: &TextEdit) -> (usize, usize) {
    let document = DocumentSnapshot::new(text);
    let offset = |position: Position| {
        document
            .position_to_byte_offset(sase_core::EditorPosition {
                line: position.line,
                character: position.character,
            })
            .unwrap()
    };
    (offset(edit.range.start), offset(edit.range.end))
}

fn apply(text: &str, edits: &[TextEdit]) -> String {
    let mut spans: Vec<_> = edits
        .iter()
        .map(|edit| (byte_range(text, edit), edit.new_text.as_str()))
        .collect();
    spans.sort_by_key(|(range, _)| std::cmp::Reverse(*range));
    let mut out = text.to_string();
    for ((start, end), new_text) in spans {
        out.replace_range(start..end, new_text);
    }
    out
}

#[tokio::test]
async fn every_caret_in_a_fork_keeps_the_text_outside_its_value() {
    let fixture = Fixture::new();
    // Each case lists every value that a row may replace.
    let cases: [(&str, &[&str]); 19] = [
        ("%{%m:op|%m:gpt}", &["%m", "op", "gpt"]),
        ("%{%m:op|%m:gpt} Fix it", &["%m", "op", "gpt", "Fix", "it"]),
        ("%{%m:op|%m:gpt", &["%m", "op", "gpt"]),
        (
            "%{fast=%m:op|b=%e:hi}",
            &["fast", "%m", "op", "b", "%e", "hi"],
        ),
        ("%m:%{op|gpt|}", &["%m", "op", "gpt"]),
        ("%m:%{op | gpt", &["%m", "op", "gpt"]),
        ("%e:%{lo|hi}", &["%e", "lo", "hi"]),
        ("%{a|%{%m:op|%m:gpt}|c}", &["a", "%m", "op", "gpt", "c"]),
        ("%(%m:op,%m:gpt)", &["%m", "op", "gpt"]),
        ("%alt(%m:op,%e:hi)", &["%alt", "%m", "op", "%e", "hi"]),
        ("%{%m(op)|%m(gpt}", &["%m", "op", "gpt"]),
        ("%{%m:\"op\"|%m:`gpt`}", &["%m", "\"op\"", "`gpt`"]),
        ("%{%m:\"op|%m:gpt}", &["%m", "\"op", "gpt"]),
        ("%{é%m|🙂 %m:op|%m:gpt}", &["é", "%m", "op", "gpt"]),
        ("%{==gp|%m:op}", &["==gp", "%m", "op"]),
        ("%{#paint:op|%m:gpt}", &["#paint", "op", "%m", "gpt"]),
        (
            "%{ #paint(mode=op|%m:gpt}",
            &["#paint", "mode", "op", "%m", "gpt"],
        ),
        ("%{#gh:sa|%m:gpt}", &["#gh", "sa", "%m", "gpt"]),
        ("%m:op%{x|y}", &["%m", "op", "x", "y"]),
    ];
    for (text, values) in cases {
        let mut accepted = 0;
        for (caret, _) in text.char_indices().chain([(text.len(), ' ')]) {
            for item in fixture.items(text, caret).await {
                for edit in edits(&item) {
                    let (start, end) = byte_range(text, &edit);
                    let replaced = &text[start..end];
                    assert!(
                        start <= caret && caret <= end,
                        "{text} at {caret}: {} edits elsewhere",
                        item.label
                    );
                    assert!(
                        values.iter().any(|value| value.contains(replaced)),
                        "{text} at {caret}: {} replaces {replaced:?}",
                        item.label
                    );
                    accepted += 1;
                }
            }
        }
        assert!(accepted > 0, "{text} offers nothing");
    }
}

#[tokio::test]
async fn accepting_a_model_keeps_the_other_branches() {
    let fixture = Fixture::new();
    for (marked, expected) in [
        ("%{%m:op▮|%m:sonnet}", "%{%m:opus|%m:sonnet}"),
        ("%{%m:sonnet | %m:op▮}", "%{%m:sonnet | %m:opus}"),
        ("%m:%{sonnet | ▮}", "%m:%{sonnet | opus}"),
        ("%m:%{sonnet | ▮", "%m:%{sonnet | opus"),
        ("%{fast=%m:op▮ | b}", "%{fast=%m:opus | b}"),
        ("%{sonnet|==op▮}", "%{sonnet|%m:opus}"),
        ("%m:%{==op▮|sonnet}", "%m:%{opus|sonnet}"),
        ("%{ #paint:op▮|b }", "%{ #paint:opus|b }"),
    ] {
        assert_eq!(fixture.accept(marked, "opus").await, expected, "{marked}");
    }
    assert_eq!(
        fixture.accept("%e:%{low | ▮}", "high").await,
        "%e:%{low | high}"
    );
}
