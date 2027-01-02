//! What a repo may inherit from its parent, and how to read the copy.
//!
//! `sase init` writes a parent's shared settings to the child's
//! `sase/inherited.yml`. Python reads that file as the `inherited` config
//! layer, just below the repo's own `sase.yml`. The file can be edited by hand
//! and skips the trust check on project commands, so every read keeps only the
//! settings on the approved list here.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::runner_capacity::merge_agent_role;

/// The layer kind of a repo's `sase/inherited.yml`.
pub(crate) const INHERITED_LAYER_KIND: &str = "inherited";

/// The approved list. `*` stands for one role name.
const INHERITABLE_SETTINGS: [[&str; 3]; 1] = [["roles", "*", "weight"]];

/// The facts that `sase init` writes beside `settings`.
const DOCUMENT_KEYS: [&str; 5] =
    ["from", "lineage", "parent", "parent_commit", "settings"];

/// The decoded `inherited.yml`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InheritedConfigRequestWire {
    #[serde(default)]
    pub document: Value,
}

/// One setting in the file that has no effect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InheritedConfigIgnoredWire {
    pub path: String,
    /// `not_inheritable` or `invalid_value`.
    pub reason: String,
}

/// The part of the file that SASE uses.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InheritedConfigWire {
    /// The approved settings, in the shape of a config layer.
    pub settings: Value,
    /// The name of the repo that set each setting, by dotted path.
    pub sources: BTreeMap<String, String>,
    pub ignored: Vec<InheritedConfigIgnoredWire>,
}

/// Return whether the setting at `path` is on the approved list.
pub fn is_inheritable_setting(path: &[&str]) -> bool {
    INHERITABLE_SETTINGS.iter().any(|approved| {
        approved.len() == path.len() && matches_prefix(approved, path)
    })
}

/// Keep the approved settings of a decoded `inherited.yml`.
pub fn read_inherited_config(
    request: &InheritedConfigRequestWire,
) -> InheritedConfigWire {
    let mut out = InheritedConfigWire {
        settings: Value::Object(Map::new()),
        sources: BTreeMap::new(),
        ignored: Vec::new(),
    };
    let Some(document) = request.document.as_object() else {
        return out;
    };
    for key in document.keys() {
        if !DOCUMENT_KEYS.contains(&key.as_str()) {
            out.ignore(key.clone(), "not_inheritable");
        }
    }
    match document.get("settings") {
        None | Some(Value::Null) => {}
        Some(Value::Object(settings)) => {
            let kept = out.keep_approved(settings, &[], document);
            out.settings = Value::Object(kept);
        }
        Some(_) => out.ignore("settings".to_string(), "invalid_value"),
    }
    out.ignored.sort_by(|a, b| a.path.cmp(&b.path));
    out
}

impl InheritedConfigWire {
    fn ignore(&mut self, path: String, reason: &str) {
        self.ignored.push(InheritedConfigIgnoredWire {
            path,
            reason: reason.to_string(),
        });
    }

    fn keep_approved(
        &mut self,
        settings: &Map<String, Value>,
        parents: &[&str],
        document: &Map<String, Value>,
    ) -> Map<String, Value> {
        let mut kept = Map::new();
        for (key, value) in settings {
            let path: Vec<&str> =
                parents.iter().copied().chain([key.as_str()]).collect();
            let name = path.join(".");
            if is_inheritable_setting(&path) {
                // Every approved setting is a weight so far.
                if value.as_f64().is_some_and(|n| n.is_finite() && n > 0.0) {
                    if let Some(source) = source_repo(document, &name) {
                        self.sources.insert(name, source);
                    }
                    kept.insert(key.clone(), value.clone());
                } else {
                    self.ignore(name, "invalid_value");
                }
                continue;
            }
            let leads_to_approved = INHERITABLE_SETTINGS
                .iter()
                .any(|approved| matches_prefix(approved, &path));
            match value.as_object() {
                Some(nested) if leads_to_approved => {
                    let nested = self.keep_approved(nested, &path, document);
                    if !nested.is_empty() {
                        kept.insert(key.clone(), Value::Object(nested));
                    }
                }
                _ => self.ignore(name, "not_inheritable"),
            }
        }
        kept
    }
}

fn matches_prefix(approved: &[&str], path: &[&str]) -> bool {
    path.len() <= approved.len()
        && approved.iter().zip(path).all(|(want, have)| match *want {
            "*" => merge_agent_role(None, have).is_ok_and(|name| name == *have),
            want => want == *have,
        })
}

/// Name the repo a setting came from: its `from` row, or else the parent.
fn source_repo(document: &Map<String, Value>, path: &str) -> Option<String> {
    let recorded = document
        .get("from")
        .and_then(|from| from.get(path)?.get("repo")?.as_str());
    let parent = || {
        let address = document.get("parent")?.as_str()?;
        address.rsplit(['/', ':']).next()
    };
    recorded
        .or_else(parent)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn read(document: Value) -> InheritedConfigWire {
        read_inherited_config(&InheritedConfigRequestWire { document })
    }

    fn ignored(config: &InheritedConfigWire) -> Vec<(&str, &str)> {
        config
            .ignored
            .iter()
            .map(|item| (item.path.as_str(), item.reason.as_str()))
            .collect()
    }

    #[test]
    fn approved_settings_are_kept_with_the_repo_that_set_them() {
        let config = read(json!({
            "parent": "gh:bugyi-life/dev",
            "parent_commit": "3f2c9ab",
            "lineage": ["life", "dev", "bob-cli"],
            "settings": {"roles": {"worker": {"weight": 4}, "planner": {"weight": 1.5}}},
            "from": {"roles.worker.weight": {"repo": "life"}},
        }));
        assert_eq!(
            config.settings,
            json!({"roles": {"worker": {"weight": 4}, "planner": {"weight": 1.5}}})
        );
        // A setting without a `from` row came from the direct parent.
        assert_eq!(config.sources["roles.worker.weight"], "life");
        assert_eq!(config.sources["roles.planner.weight"], "dev");
        assert!(config.ignored.is_empty());
    }

    #[test]
    fn commands_and_unlisted_settings_have_no_effect() {
        let config = read(json!({
            "tools": {"entries": [{"argv": ["sh"]}]},
            "settings": {
                "commit_hooks": {"before": "sh"},
                "roles": {
                    "worker": {"capacity": 5, "weight": 4},
                    "Bad Name": {"weight": 4},
                },
            },
        }));
        assert_eq!(
            config.settings,
            json!({"roles": {"worker": {"weight": 4}}})
        );
        assert_eq!(
            ignored(&config),
            [
                ("commit_hooks", "not_inheritable"),
                ("roles.Bad Name", "not_inheritable"),
                ("roles.worker.capacity", "not_inheritable"),
                ("tools", "not_inheritable"),
            ]
        );
    }

    #[test]
    fn a_value_that_is_not_a_weight_is_ignored() {
        for value in [
            json!(null),
            json!(0),
            json!(-1),
            json!(true),
            json!("4"),
            json!({"command": "sh"}),
        ] {
            let config = read(
                json!({"settings": {"roles": {"worker": {"weight": value}}}}),
            );
            assert_eq!(config.settings, json!({}));
            assert_eq!(
                ignored(&config),
                [("roles.worker.weight", "invalid_value")]
            );
        }
    }

    #[test]
    fn a_malformed_file_sets_nothing() {
        for document in [json!(null), json!([1]), json!("x"), json!({})] {
            assert_eq!(read(document).settings, json!({}));
        }
        let config = read(json!({"settings": ["x"]}));
        assert_eq!(ignored(&config), [("settings", "invalid_value")]);
        let config = read(json!({"settings": {"roles": 4}}));
        assert_eq!(ignored(&config), [("roles", "not_inheritable")]);
    }
}
