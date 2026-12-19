use std::path::{Path, PathBuf};

use super::token::{
    extract_token_at_position, macro_reference_name,
    slash_skill_reference_name, DocumentSnapshot,
};
use super::wire::{EditorPosition, EditorRange, MacroAssistEntry};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefinitionTarget {
    pub path: PathBuf,
    pub range: Option<EditorRange>,
}

pub fn definition_at_position(
    document: &DocumentSnapshot,
    position: EditorPosition,
    entries: &[MacroAssistEntry],
) -> Option<DefinitionTarget> {
    let token = extract_token_at_position(document, position)?;
    let entry = entry_for_token(&token.text, entries)?;
    let path = definition_path(entry.definition_path.as_deref()?)?;
    Some(DefinitionTarget {
        path,
        range: entry.definition_range,
    })
}

fn entry_for_token<'a>(
    token: &str,
    entries: &'a [MacroAssistEntry],
) -> Option<&'a MacroAssistEntry> {
    if let Some(name) = macro_reference_name(token) {
        return entries.iter().find(|entry| entry.name == name);
    }
    if let Some(name) = slash_skill_reference_name(token) {
        return entries.iter().find(|entry| {
            entry.is_skill && entry.skill_name.as_deref() == Some(name)
        });
    }
    None
}

fn definition_path(raw: &str) -> Option<PathBuf> {
    let raw = raw.trim();
    if raw.is_empty()
        || raw.contains('\n')
        || raw.contains('\r')
        || looks_like_uri(raw)
    {
        return None;
    }
    let path = Path::new(raw);
    // Preserve the catalog-supplied path verbatim instead of canonicalizing
    // it. The result is echoed back to LSP clients as a definition URI, and
    // clients match URIs by string: a resolved `/private/tmp/...` URI for a
    // path the client knows as `/tmp/...` breaks go-to-definition wherever a
    // temp root has a symlinked ancestor (every macOS temp dir). Existence is
    // still validated; only the form is preserved.
    path.is_file().then(|| path.to_path_buf())
}

fn looks_like_uri(value: &str) -> bool {
    if value.starts_with("file:") || value.contains("://") {
        return true;
    }
    let Some(colon) = value.find(':') else {
        return false;
    };
    let scheme = &value[..colon];
    if scheme.len() == 1 && cfg!(windows) {
        return false;
    }
    !scheme.is_empty()
        && scheme.chars().all(|ch| {
            ch.is_ascii_alphanumeric() || matches!(ch, '+' | '-' | '.')
        })
        && scheme
            .chars()
            .next()
            .is_some_and(|ch| ch.is_ascii_alphabetic())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::tempdir;

    use super::*;
    use crate::editor::wire::MacroInputHint;

    fn pos(character: u32) -> EditorPosition {
        EditorPosition { line: 0, character }
    }

    fn entry(
        name: &str,
        insertion: &str,
        definition_path: Option<String>,
        is_skill: bool,
    ) -> MacroAssistEntry {
        MacroAssistEntry {
            name: name.to_string(),
            display_label: name.to_string(),
            insertion: insertion.to_string(),
            reference_prefix: if insertion.starts_with("#!") {
                "#!".to_string()
            } else {
                "#".to_string()
            },
            kind: None,
            source_bucket: "test".to_string(),
            project: None,
            tags: Vec::new(),
            task_dispatch: None,
            input_signature: None,
            inputs: Vec::<MacroInputHint>::new(),
            content_preview: None,
            description: None,
            source_path_display: Some("display-only.md".to_string()),
            definition_path,
            definition_range: None,
            is_skill,
            skill_name: is_skill.then(|| {
                name.rsplit_once('/')
                    .map_or(name, |(_, tail)| tail)
                    .to_string()
            }),
            memory_type: None,
        }
    }

    fn entry_with_range(
        name: &str,
        insertion: &str,
        definition_path: Option<String>,
        range: EditorRange,
    ) -> MacroAssistEntry {
        let mut entry = entry(name, insertion, definition_path, false);
        entry.definition_range = Some(range);
        entry
    }

    #[test]
    fn resolves_inline_and_standalone_xprompt_definitions() {
        let temp = tempdir().unwrap();
        let inline_path = temp.path().join("review.md");
        let standalone_path = temp.path().join("workflow.md");
        fs::write(&inline_path, "review").unwrap();
        fs::write(&standalone_path, "workflow").unwrap();
        let entries = vec![
            entry(
                "review",
                "#review",
                Some(inline_path.to_string_lossy().into_owned()),
                false,
            ),
            entry(
                "workflow",
                "#!workflow",
                Some(standalone_path.to_string_lossy().into_owned()),
                false,
            ),
        ];

        let inline = definition_at_position(
            &DocumentSnapshot::new("run #review now"),
            pos(6),
            &entries,
        )
        .unwrap();
        let standalone = definition_at_position(
            &DocumentSnapshot::new("#!workflow"),
            pos(3),
            &entries,
        )
        .unwrap();

        assert_eq!(inline.path, inline_path);
        assert_eq!(standalone.path, standalone_path);
        assert_eq!(inline.range, None);
    }

    #[test]
    fn navigates_from_a_memory_reference_to_the_memory_note() {
        let temp = tempdir().unwrap();
        let note_path = temp.path().join("glossary.md");
        fs::write(&note_path, "---\ntype: long\n---\nGlossary body").unwrap();
        let mut memory = entry(
            "memory/glossary",
            "#memory/glossary",
            Some(note_path.to_string_lossy().into_owned()),
            false,
        );
        memory.memory_type =
            Some(crate::content_layout::MemoryTierWire::Reference);
        let entries = vec![memory];

        let target = definition_at_position(
            &DocumentSnapshot::new("see #memory/glossary"),
            pos(8),
            &entries,
        )
        .unwrap();

        assert_eq!(target.path, note_path);
        // The bare name is not a reference, so it navigates nowhere.
        assert!(definition_at_position(
            &DocumentSnapshot::new("see #glossary"),
            pos(8),
            &entries,
        )
        .is_none());
    }

    #[test]
    fn resolves_namespaced_shorthand_and_slash_skill_definitions() {
        let temp = tempdir().unwrap();
        let namespaced_path = temp.path().join("ns.md");
        let skill_path = temp.path().join("skill.md");
        fs::write(&namespaced_path, "namespaced").unwrap();
        fs::write(&skill_path, "skill").unwrap();
        let entries = vec![
            entry(
                "bd/work_phase_bead",
                "#bd/work_phase_bead",
                Some(namespaced_path.to_string_lossy().into_owned()),
                false,
            ),
            entry(
                "skill/sase_plan",
                "#skill/sase_plan",
                Some(skill_path.to_string_lossy().into_owned()),
                true,
            ),
        ];

        let namespaced = definition_at_position(
            &DocumentSnapshot::new("#bd__work_phase_bead"),
            pos(8),
            &entries,
        )
        .unwrap();
        let slash = definition_at_position(
            &DocumentSnapshot::new("/sase_plan"),
            pos(3),
            &entries,
        )
        .unwrap();

        // The namespaced xprompt reference navigates to the same source.
        let namespaced_skill = definition_at_position(
            &DocumentSnapshot::new("#skill/sase_plan"),
            pos(3),
            &entries,
        )
        .unwrap();

        assert_eq!(namespaced.path, namespaced_path);
        assert_eq!(slash.path, skill_path);
        assert_eq!(namespaced_skill.path, skill_path);
        // The pre-cutover bare reference does not resolve.
        assert_eq!(
            definition_at_position(
                &DocumentSnapshot::new("#sase_plan"),
                pos(3),
                &entries,
            ),
            None
        );
    }

    #[test]
    fn returns_none_for_missing_entries_or_source_targets() {
        let temp = tempdir().unwrap();
        let missing_path = temp.path().join("missing.md");
        let entries = vec![
            entry("known", "#known", None, false),
            entry(
                "gone",
                "#gone",
                Some(missing_path.to_string_lossy().into_owned()),
                false,
            ),
        ];

        assert_eq!(
            definition_at_position(
                &DocumentSnapshot::new("#unknown"),
                pos(3),
                &entries,
            ),
            None
        );
        assert_eq!(
            definition_at_position(
                &DocumentSnapshot::new("#known"),
                pos(3),
                &entries,
            ),
            None
        );
        assert_eq!(
            definition_at_position(
                &DocumentSnapshot::new("#gone"),
                pos(3),
                &entries
            ),
            None
        );
    }

    #[test]
    fn validates_local_file_definition_paths_conservatively() {
        let temp = tempdir().unwrap();
        let source_path = temp.path().join("sase/xprompts/global.md");
        let directory_path = temp.path().join("dir");
        fs::create_dir_all(source_path.parent().unwrap()).unwrap();
        fs::write(&source_path, "global").unwrap();
        fs::create_dir(&directory_path).unwrap();

        assert_eq!(
            definition_path(&source_path.to_string_lossy()).unwrap(),
            source_path
        );
        assert_eq!(definition_path(""), None);
        assert_eq!(definition_path("file:///tmp/source.md"), None);
        assert_eq!(definition_path("plugin:module/name"), None);
        assert_eq!(definition_path("/tmp/source.md\n"), None);
        assert_eq!(definition_path(&directory_path.to_string_lossy()), None);
    }

    #[test]
    fn preserves_catalog_definition_range() {
        let temp = tempdir().unwrap();
        let source_path = temp.path().join("sase/sase.yml");
        fs::create_dir_all(source_path.parent().unwrap()).unwrap();
        fs::write(&source_path, "xprompts:\n  review:\n    content: body\n")
            .unwrap();
        let range = EditorRange {
            start: EditorPosition {
                line: 1,
                character: 2,
            },
            end: EditorPosition {
                line: 1,
                character: 8,
            },
        };
        let entries = vec![entry_with_range(
            "review",
            "#review",
            Some(source_path.to_string_lossy().into_owned()),
            range,
        )];

        let target = definition_at_position(
            &DocumentSnapshot::new("#review"),
            pos(3),
            &entries,
        )
        .unwrap();

        assert_eq!(target.range, Some(range));
    }

    #[test]
    fn preserves_symlinked_ancestor_in_definition_path() {
        // Reproduces the macOS `/tmp` -> `/private/tmp` disagreement on any
        // platform: the supplied path goes through a symlinked ancestor, and
        // the target must echo it verbatim so client URI string-matching
        // keeps working.
        let temp = tempdir().unwrap();
        let real_dir = temp.path().join("real");
        fs::create_dir(&real_dir).unwrap();
        let source_path = real_dir.join("aliased.md");
        fs::write(&source_path, "aliased").unwrap();
        let link_dir = temp.path().join("link");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&real_dir, &link_dir).unwrap();
        #[cfg(windows)]
        std::os::windows::fs::symlink_dir(&real_dir, &link_dir).unwrap();
        let supplied = link_dir.join("aliased.md");
        assert!(supplied.is_file());
        assert_ne!(
            supplied.canonicalize().unwrap(),
            supplied,
            "fixture needs a symlinked ancestor to prove anything"
        );

        let entries = vec![entry(
            "aliased",
            "#aliased",
            Some(supplied.to_string_lossy().into_owned()),
            false,
        )];
        let target = definition_at_position(
            &DocumentSnapshot::new("#aliased"),
            pos(3),
            &entries,
        )
        .unwrap();
        assert_eq!(target.path, supplied);
    }
}
