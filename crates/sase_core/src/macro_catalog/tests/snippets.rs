use std::env;
use std::fs;

use crate::macro_catalog::SNIPSTOP_ENV_LOCK;
use crate::EditorSnippetCatalogResponseWire;

use super::*;

struct SnipstopGuard {
    prev: Option<std::ffi::OsString>,
}

impl SnipstopGuard {
    fn set(path: &std::path::Path) -> Self {
        let prev = env::var_os("SNIPSTOP_CONFIG");
        unsafe {
            env::set_var("SNIPSTOP_CONFIG", path);
        }
        Self { prev }
    }
}

impl Drop for SnipstopGuard {
    fn drop(&mut self) {
        unsafe {
            if let Some(prev) = self.prev.take() {
                env::set_var("SNIPSTOP_CONFIG", prev);
            } else {
                env::remove_var("SNIPSTOP_CONFIG");
            }
        }
    }
}

fn write_snipstop_config(dir: &std::path::Path, yaml: &str) -> PathBuf {
    let path = dir.join("snippets.yml");
    fs::write(&path, yaml).unwrap();
    path
}

fn load_with_snipstop(
    root: &std::path::Path,
    yaml: &str,
    project: Option<String>,
) -> EditorSnippetCatalogResponseWire {
    let path = write_snipstop_config(root, yaml);
    let _guard = SnipstopGuard::set(&path);
    load_editor_snippet_catalog(
        &EditorSnippetCatalogRequestWire {
            schema_version: EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION,
            project,
        },
        &MacroCatalogLoadOptions::new(Some(root.to_path_buf())),
    )
    .unwrap()
}

#[test]
fn loads_snipstop_catalog_with_macro_overlay() {
    let _lock = SNIPSTOP_ENV_LOCK.lock().unwrap();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let legacy_dir = root.join("sase/xprompts");
    fs::create_dir_all(&legacy_dir).unwrap();
    fs::write(
        legacy_dir.join("review.md"),
        "---\nsnippet: true\ndescription: Review code\ninput:\n  language: word\n  focus:\n    type: line\n    default: correctness\n---\nReview this {{ language }} code for {{ focus }}.\n",
    )
    .unwrap();
    fs::write(
        legacy_dir.join("skip.md"),
        "---\nsnippet: bad-trigger!\n---\nBody",
    )
    .unwrap();
    fs::write(
        legacy_dir.join("demo.md"),
        "---\nsnippet: true\ndescription: Demo macro\n---\nDemo body $0",
    )
    .unwrap();

    let yaml = r#"version: 1
settings:
  capitalize_aliases: true
  chezmoi: false
snippets:
  greet: "Hello $1$0"
  review: "Snipstop review $0"
scopes:
  sase:
    todo: "Todo $1$0"
"#;
    let response = load_with_snipstop(root, yaml, None);
    let by_trigger = response
        .entries
        .iter()
        .map(|entry| (entry.trigger.as_str(), entry))
        .collect::<BTreeMap<_, _>>();

    assert_eq!(
        response.schema_version,
        EDITOR_SNIPPET_CATALOG_WIRE_SCHEMA_VERSION
    );
    // Snipstop wins on trigger collisions.
    assert_eq!(by_trigger["review"].template, "Snipstop review $0");
    assert_eq!(by_trigger["review"].source, "snipstop");
    assert_eq!(by_trigger["review"].match_mode, "word");
    assert_eq!(by_trigger["review"].scope.as_deref(), Some("global"));
    // Macro-only triggers remain as the read-only base layer.
    assert_eq!(by_trigger["demo"].source, "macro");
    assert_eq!(by_trigger["demo"].scope, None);
    // Snipstop triggers are present with scope metadata.
    assert_eq!(by_trigger["greet"].source, "snipstop");
    assert_eq!(by_trigger["todo"].scope.as_deref(), Some("sase"));
    // Capitalized alias from Snipstop compose.
    assert!(by_trigger.contains_key("Greet"));
    assert!(!by_trigger.contains_key("bad-trigger!"));
    assert!(response.revision.is_some());
    let value = serde_json::to_value(&response).unwrap();
    assert!(
        value["entries"].as_array().is_some_and(|entries| entries
            .iter()
            .all(|entry| entry.get("xprompt_name").is_none())),
        "retired output key must be absent"
    );
}

#[test]
fn converts_native_macro_snippet_templates() {
    let _lock = SNIPSTOP_ENV_LOCK.lock().unwrap();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let legacy_dir = root.join("sase/xprompts");
    fs::create_dir_all(&legacy_dir).unwrap();
    fs::write(
        legacy_dir.join("fix.md"),
        "---\nsnippet: fixit\ndescription: Fix a bug\ninput:\n  bug: word\n  area:\n    type: line\n    default: parser\n  empty:\n    type: line\n    default:\n---\nfix {{ bug }} in {{ area }}{{ empty }}. Then {2} or {3:done}.",
    )
    .unwrap();
    fs::write(
        legacy_dir.join("complex.md"),
        "---\nsnippet: true\n---\n{% if enabled %}skip{% endif %}",
    )
    .unwrap();

    let yaml = "version: 1\nsettings:\n  chezmoi: false\nsnippets: {}\n";
    let response = load_with_snipstop(root, yaml, None);
    let by_trigger = response
        .entries
        .iter()
        .map(|entry| (entry.trigger.as_str(), entry))
        .collect::<BTreeMap<_, _>>();

    assert_eq!(
        by_trigger["fixit"].template,
        "fix $1 in parser. Then $2 or done.$0"
    );
    assert_eq!(by_trigger["fixit"].macro_name.as_deref(), Some("fix"));
    assert_eq!(
        by_trigger["Fixit"].template,
        "Fix $1 in parser. Then $2 or done.$0"
    );
    assert_eq!(by_trigger["Fixit"].source, by_trigger["fixit"].source);
    assert_eq!(
        by_trigger["Fixit"].macro_name,
        by_trigger["fixit"].macro_name
    );
    assert_eq!(
        by_trigger["Fixit"].source_path_display,
        by_trigger["fixit"].source_path_display
    );
    assert!(!by_trigger.contains_key("complex"));
}

#[test]
fn legacy_ace_snippets_are_ignored() {
    let _lock = SNIPSTOP_ENV_LOCK.lock().unwrap();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    fs::create_dir_all(root.join("sase")).unwrap();
    fs::write(
        root.join("sase/sase.yml"),
        "ace:\n  snippets:\n    legacy_only: Legacy $0\n",
    )
    .unwrap();

    let yaml = "version: 1\nsettings:\n  chezmoi: false\nsnippets:\n  greet: \"Hello $0\"\n";
    let response = load_with_snipstop(root, yaml, None);
    let triggers = response
        .entries
        .iter()
        .map(|entry| entry.trigger.as_str())
        .collect::<Vec<_>>();
    assert!(!triggers.contains(&"legacy_only"));
    assert!(triggers.contains(&"greet"));
    for entry in &response.entries {
        assert_ne!(entry.source_path_display.as_deref(), Some("ace.snippets"));
    }
}

#[test]
fn snipstop_suffix_trigger_carries_match_mode() {
    let _lock = SNIPSTOP_ENV_LOCK.lock().unwrap();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let yaml = r#"version: 1
settings:
  chezmoi: false
snippets:
  "--":
    body: "—"
    match: suffix
    description: "Em dash"
"#;
    let response = load_with_snipstop(root, yaml, None);
    let by_trigger = response
        .entries
        .iter()
        .map(|entry| (entry.trigger.as_str(), entry))
        .collect::<BTreeMap<_, _>>();
    let entry = by_trigger["--"];
    assert_eq!(entry.match_mode, "suffix");
    assert_eq!(entry.template, "—");
}

#[test]
fn snipstop_rich_default_template_is_preserved() {
    let _lock = SNIPSTOP_ENV_LOCK.lock().unwrap();
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();

    let yaml = "version: 1\nsettings:\n  chezmoi: false\nsnippets:\n  greet: \"Hello ${1:world}$0\"\n";
    let response = load_with_snipstop(root, yaml, None);
    let by_trigger = response
        .entries
        .iter()
        .map(|entry| (entry.trigger.as_str(), entry))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(by_trigger["greet"].template, "Hello ${1:world}$0");
}
