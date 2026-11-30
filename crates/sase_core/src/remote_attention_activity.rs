//! Semantic vs corroboration activity for remote-attention inbox rows.
//!
//! Leaf module: notifications store merge and fleet inbox policy both use
//! these decisions without importing each other.

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use std::sync::OnceLock;

/// Whether an inbox refresh is reviewable activity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemoteAttentionActivity {
    Quiet,
    Resurface,
}

/// Result of comparing two stored fleet entries after stripping known
/// corroboration and age decorations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyPresentationChange {
    Unchanged,
    Changed,
    Unknown,
}

const VOLATILE_ENTRY_KEYS: [&str; 2] = ["observed_at_unix", "revision"];

/// Decide whether a refresh is quiet corroboration or reviewable activity.
///
/// Both sides having an equal semantic digest is always quiet, even when the
/// raw revision moved. A newly appearing digest is a quiet baseline when the
/// raw revision is unchanged; a raw-revision change then uses the legacy
/// presentation comparison. Missing or unparseable entries resurface when
/// the raw revision changed (conservative legacy behavior).
pub fn decide_remote_attention_activity(
    on_disk_semantic: Option<&str>,
    incoming_semantic: Option<&str>,
    raw_revision_changed: bool,
    on_disk_entry_json: Option<&str>,
    incoming_entry_json: Option<&str>,
) -> RemoteAttentionActivity {
    let on_disk_semantic = nonempty(on_disk_semantic);
    let incoming_semantic = nonempty(incoming_semantic);
    match (on_disk_semantic, incoming_semantic) {
        (Some(left), Some(right)) => {
            if left == right {
                RemoteAttentionActivity::Quiet
            } else {
                RemoteAttentionActivity::Resurface
            }
        }
        (None, Some(_)) => {
            if !raw_revision_changed {
                RemoteAttentionActivity::Quiet
            } else {
                resurface_if_legacy_changed(
                    on_disk_entry_json,
                    incoming_entry_json,
                )
            }
        }
        (None, None) => {
            if raw_revision_changed {
                RemoteAttentionActivity::Resurface
            } else {
                RemoteAttentionActivity::Quiet
            }
        }
        (Some(_), None) => {
            if raw_revision_changed {
                RemoteAttentionActivity::Resurface
            } else {
                RemoteAttentionActivity::Quiet
            }
        }
    }
}

/// Compare two fleet-entry JSON payloads after removing known volatile
/// corroboration and age decorations from title and summary.
pub fn compare_legacy_bead_presentation(
    left_json: &str,
    right_json: &str,
) -> LegacyPresentationChange {
    let Ok(mut left) = serde_json::from_str::<JsonValue>(left_json) else {
        return LegacyPresentationChange::Unknown;
    };
    let Ok(mut right) = serde_json::from_str::<JsonValue>(right_json) else {
        return LegacyPresentationChange::Unknown;
    };
    if !left.is_object() || !right.is_object() {
        return LegacyPresentationChange::Unknown;
    }
    normalize_entry(&mut left);
    normalize_entry(&mut right);
    if left == right {
        LegacyPresentationChange::Unchanged
    } else {
        LegacyPresentationChange::Changed
    }
}

fn resurface_if_legacy_changed(
    on_disk_entry_json: Option<&str>,
    incoming_entry_json: Option<&str>,
) -> RemoteAttentionActivity {
    let (Some(left), Some(right)) = (on_disk_entry_json, incoming_entry_json)
    else {
        return RemoteAttentionActivity::Resurface;
    };
    match compare_legacy_bead_presentation(left, right) {
        LegacyPresentationChange::Unchanged => RemoteAttentionActivity::Quiet,
        LegacyPresentationChange::Changed
        | LegacyPresentationChange::Unknown => {
            RemoteAttentionActivity::Resurface
        }
    }
}

fn nonempty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

fn normalize_entry(value: &mut JsonValue) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    for key in VOLATILE_ENTRY_KEYS {
        object.remove(key);
    }
    for field in ["title", "summary"] {
        if let Some(text) = object.get(field).and_then(JsonValue::as_str) {
            let normalized = normalize_bead_summary_text(text);
            object.insert(field.to_string(), JsonValue::String(normalized));
        }
    }
}

fn normalize_bead_summary_text(value: &str) -> String {
    let mut text = post_close_badge_re().replace_all(value, "").into_owned();
    text = plus_one_badge_re().replace_all(&text, "").into_owned();
    text = plus_one_reports_re().replace_all(&text, "").into_owned();
    relative_age_re().replace_all(&text, "").into_owned()
}

fn plus_one_badge_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r" \[\+\d+\]").expect("static plus-one badge"))
}

fn post_close_badge_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r" \[\+\d+ after close\]")
            .expect("static post-close plus-one badge")
    })
}

fn plus_one_reports_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r" \(\d+ \+1 reports?\)").expect("static plus-one reports")
    })
}

fn relative_age_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r" · (?:\d+[smhdwy] ago|just now)")
            .expect("static relative age")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(title: &str, summary: &str, revision: u64) -> String {
        serde_json::to_string(&serde_json::json!({
            "kind": "gate",
            "title": title,
            "summary": summary,
            "revision": revision,
            "observed_at_unix": 10.0,
            "options": [{"id": "launch", "label": "Launch"}],
        }))
        .unwrap()
    }

    #[test]
    fn equal_semantic_digest_is_quiet_when_raw_revision_moves() {
        assert_eq!(
            decide_remote_attention_activity(
                Some("abc"),
                Some("abc"),
                true,
                None,
                None,
            ),
            RemoteAttentionActivity::Quiet
        );
    }

    #[test]
    fn changed_semantic_digest_resurfaces() {
        assert_eq!(
            decide_remote_attention_activity(
                Some("abc"),
                Some("def"),
                false,
                None,
                None,
            ),
            RemoteAttentionActivity::Resurface
        );
    }

    #[test]
    fn adopting_a_semantic_baseline_is_quiet_when_raw_revision_is_unchanged() {
        assert_eq!(
            decide_remote_attention_activity(
                None,
                Some("abc"),
                false,
                Some(&entry("same", "same", 1)),
                Some(&entry("same", "same", 1)),
            ),
            RemoteAttentionActivity::Quiet
        );
    }

    #[test]
    fn plus_one_only_legacy_summary_is_quiet() {
        let old = entry("Fix it", "sase-1abc — Fix it", 1);
        let new = entry("Fix it", "sase-1abc [+2] — Fix it", 2);
        assert_eq!(
            compare_legacy_bead_presentation(&old, &new),
            LegacyPresentationChange::Unchanged
        );
        assert_eq!(
            decide_remote_attention_activity(
                None,
                Some("abc"),
                true,
                Some(&old),
                Some(&new),
            ),
            RemoteAttentionActivity::Quiet
        );
    }

    #[test]
    fn title_edit_is_a_legacy_change() {
        let old = entry("Fix it", "sase-1abc — Fix it", 1);
        let new = entry("Fix it now", "sase-1abc — Fix it now", 2);
        assert_eq!(
            compare_legacy_bead_presentation(&old, &new),
            LegacyPresentationChange::Changed
        );
        assert_eq!(
            decide_remote_attention_activity(
                None,
                Some("abc"),
                true,
                Some(&old),
                Some(&new),
            ),
            RemoteAttentionActivity::Resurface
        );
    }

    #[test]
    fn missing_semantics_resurfaces_on_raw_revision_change() {
        assert_eq!(
            decide_remote_attention_activity(
                None,
                None,
                true,
                Some(&entry("same", "same", 1)),
                Some(&entry("same", "same", 2)),
            ),
            RemoteAttentionActivity::Resurface
        );
    }

    #[test]
    fn reopen_badge_is_not_stripped() {
        let old = entry("Fix it", "sase-1abc — Fix it", 1);
        let new = entry("Fix it", "sase-1abc [↺1] — Fix it", 2);
        assert_eq!(
            compare_legacy_bead_presentation(&old, &new),
            LegacyPresentationChange::Changed
        );
    }

    #[test]
    fn unparseable_legacy_entries_resurface() {
        assert_eq!(
            compare_legacy_bead_presentation("not-json", "{}"),
            LegacyPresentationChange::Unknown
        );
        assert_eq!(
            decide_remote_attention_activity(
                None,
                Some("abc"),
                true,
                Some("not-json"),
                Some("{}"),
            ),
            RemoteAttentionActivity::Resurface
        );
    }

    #[test]
    fn relative_age_and_post_close_badges_are_ignored() {
        let old =
            entry("Fix it", "sase-1abc — Fix it · 3d ago (2 +1 reports)", 1);
        let new = entry(
            "Fix it",
            "sase-1abc [+1 after close] — Fix it · just now",
            2,
        );
        assert_eq!(
            compare_legacy_bead_presentation(&old, &new),
            LegacyPresentationChange::Unchanged
        );
    }
}
