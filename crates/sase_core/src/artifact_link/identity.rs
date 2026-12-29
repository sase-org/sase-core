//! Shared record of the project keys a renamed project used before.
//!
//! Artifact-link events are immutable and carry the project key they were
//! written under. A document sidecar whose project was renamed states its
//! former keys in one committed record, so readers can accept those events
//! without rewriting them. Without a record only the current key is accepted.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use super::events::{
    canonical_json_for_serializable, ensure_integer_only_json,
    validate_project_key,
};
use super::wire::ArtifactLinkError;

pub const ARTIFACT_LINK_PROJECT_IDENTITY_WIRE_SCHEMA_VERSION: u64 = 1;

/// Longest directory name that common filesystems accept.
const MAX_PROJECT_DIRECTORY_NAME_BYTES: usize = 255;

/// The current project key and every key the project used before a rename.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactLinkProjectIdentityWire {
    pub schema_version: u64,
    pub project_key: String,
    pub former_project_keys: Vec<String>,
}

/// The record to install for one adoption and its exact file content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactLinkProjectIdentityAdoptionWire {
    pub record: ArtifactLinkProjectIdentityWire,
    pub canonical_json: String,
    /// False when the existing record already states this adoption.
    pub changed: bool,
}

/// Parse one record, requiring its exact canonical bytes.
pub fn parse_artifact_link_project_identity(
    json: &str,
) -> Result<ArtifactLinkProjectIdentityWire, ArtifactLinkError> {
    let value: JsonValue = serde_json::from_str(json).map_err(|error| {
        validation(format!(
            "artifact-link project identity JSON is invalid: {error}"
        ))
    })?;
    ensure_integer_only_json(&value, "$")?;
    let record: ArtifactLinkProjectIdentityWire = serde_json::from_value(value)
        .map_err(|error| {
            validation(format!(
                "artifact-link project identity has invalid fields: {error}"
            ))
        })?;
    if json != artifact_link_project_identity_canonical_json(&record)? {
        return Err(validation(
            "artifact-link project identity is not canonical sorted JSON with exactly one trailing newline",
        ));
    }
    Ok(record)
}

/// Return the exact file content for one valid record.
pub fn artifact_link_project_identity_canonical_json(
    record: &ArtifactLinkProjectIdentityWire,
) -> Result<String, ArtifactLinkError> {
    validate_record(record)?;
    canonical_json_for_serializable(record)
}

/// Return the project keys to accept, current key first.
///
/// A record that names another project is an error, never extra access.
pub fn artifact_link_project_identity_accepted_keys(
    project_key: &str,
    record: Option<&ArtifactLinkProjectIdentityWire>,
) -> Result<Vec<String>, ArtifactLinkError> {
    validate_directory_key("project_key", project_key)?;
    let mut accepted = vec![project_key.to_string()];
    if let Some(record) = record {
        validate_record(record)?;
        if record.project_key != project_key {
            return Err(validation(format!(
                "artifact-link project identity names project `{}`, not `{project_key}`",
                record.project_key
            )));
        }
        accepted.extend(record.former_project_keys.iter().cloned());
    }
    Ok(accepted)
}

/// Record that `project_key` used to be `former_key`.
///
/// `existing` may already name `project_key`, or it may name `former_key` when
/// the project was renamed again. Any other project is refused.
pub fn adopt_artifact_link_project_identity(
    project_key: &str,
    former_key: &str,
    existing: Option<&ArtifactLinkProjectIdentityWire>,
) -> Result<ArtifactLinkProjectIdentityAdoptionWire, ArtifactLinkError> {
    validate_directory_key("project_key", project_key)?;
    validate_directory_key("former project key", former_key)?;
    if project_key == former_key {
        return Err(validation(format!(
            "artifact-link project `{project_key}` cannot adopt its own key"
        )));
    }
    let mut former_keys = BTreeSet::from([former_key.to_string()]);
    if let Some(existing) = existing {
        validate_record(existing)?;
        if existing.project_key != project_key
            && existing.project_key != former_key
        {
            return Err(validation(format!(
                "existing artifact-link project identity names unrelated project `{}`; expected `{project_key}` or `{former_key}`",
                existing.project_key
            )));
        }
        former_keys.extend(existing.former_project_keys.iter().cloned());
    }
    // A project renamed back to an earlier key no longer has it as a former key.
    former_keys.remove(project_key);
    let record = ArtifactLinkProjectIdentityWire {
        schema_version: ARTIFACT_LINK_PROJECT_IDENTITY_WIRE_SCHEMA_VERSION,
        project_key: project_key.to_string(),
        former_project_keys: former_keys.into_iter().collect(),
    };
    let canonical_json =
        artifact_link_project_identity_canonical_json(&record)?;
    Ok(ArtifactLinkProjectIdentityAdoptionWire {
        changed: existing != Some(&record),
        record,
        canonical_json,
    })
}

fn validate_record(
    record: &ArtifactLinkProjectIdentityWire,
) -> Result<(), ArtifactLinkError> {
    if record.schema_version
        != ARTIFACT_LINK_PROJECT_IDENTITY_WIRE_SCHEMA_VERSION
    {
        return Err(validation(format!(
            "unsupported artifact-link project identity schema_version {}; expected {}",
            record.schema_version,
            ARTIFACT_LINK_PROJECT_IDENTITY_WIRE_SCHEMA_VERSION
        )));
    }
    validate_directory_key("project_key", &record.project_key)?;
    if record.former_project_keys.is_empty() {
        return Err(validation("former_project_keys must not be empty"));
    }
    for key in &record.former_project_keys {
        validate_directory_key("former_project_keys", key)?;
        if *key == record.project_key {
            return Err(validation(format!(
                "former_project_keys must not contain the current project_key `{key}`"
            )));
        }
    }
    if !record
        .former_project_keys
        .windows(2)
        .all(|pair| pair[0] < pair[1])
    {
        return Err(validation(
            "former_project_keys must be sorted and unique",
        ));
    }
    Ok(())
}

/// Require an event project key that is also one safe directory name.
///
/// The event validator trims its input and accepts `.` and `..`. Keys here
/// select a directory of private project state, so neither is allowed.
fn validate_directory_key(
    label: &str,
    value: &str,
) -> Result<(), ArtifactLinkError> {
    let canonical = validate_project_key(value)
        .map_err(|error| validation(format!("{label}: {error}")))?;
    if canonical != value {
        return Err(validation(format!(
            "{label} must not have surrounding whitespace"
        )));
    }
    if matches!(value, "." | "..")
        || value.len() > MAX_PROJECT_DIRECTORY_NAME_BYTES
    {
        return Err(validation(format!(
            "{label} must be a safe single directory name"
        )));
    }
    Ok(())
}

fn validation(message: impl Into<String>) -> ArtifactLinkError {
    ArtifactLinkError::validation(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    const OLD: &str = "gh_acme__old";
    const MID: &str = "gh_acme__mid";
    const NEW: &str = "gh_acme__new";

    fn record(
        project_key: &str,
        former: &[&str],
    ) -> ArtifactLinkProjectIdentityWire {
        ArtifactLinkProjectIdentityWire {
            schema_version: ARTIFACT_LINK_PROJECT_IDENTITY_WIRE_SCHEMA_VERSION,
            project_key: project_key.to_string(),
            former_project_keys: former
                .iter()
                .map(|key| key.to_string())
                .collect(),
        }
    }

    #[test]
    fn record_round_trips_through_canonical_json() {
        let adopted =
            adopt_artifact_link_project_identity(NEW, OLD, None).unwrap();
        assert!(adopted.changed);
        assert_eq!(adopted.record, record(NEW, &[OLD]));
        assert_eq!(
            adopted.canonical_json,
            "{\"former_project_keys\":[\"gh_acme__old\"],\"project_key\":\"gh_acme__new\",\"schema_version\":1}\n"
        );
        assert_eq!(
            parse_artifact_link_project_identity(&adopted.canonical_json)
                .unwrap(),
            adopted.record
        );
    }

    #[test]
    fn parse_rejects_malformed_and_noncanonical_records() {
        for (json, expected) in [
            ("{", "JSON is invalid"),
            ("[]\n", "invalid fields"),
            (
                "{\"former_project_keys\":[\"a\"],\"note\":\"x\",\"project_key\":\"b\",\"schema_version\":1}\n",
                "invalid fields",
            ),
            (
                "{\"former_project_keys\":[\"a\"],\"schema_version\":1}\n",
                "invalid fields",
            ),
            (
                "{\"former_project_keys\":[\"a\"],\"project_key\":\"b\",\"schema_version\":2}\n",
                "schema_version 2",
            ),
            (
                "{\"former_project_keys\":[\"a\"],\"project_key\":\"b\",\"schema_version\":1.0}\n",
                "$.schema_version",
            ),
            (
                "{\"former_project_keys\":[],\"project_key\":\"b\",\"schema_version\":1}\n",
                "must not be empty",
            ),
            (
                "{\"former_project_keys\":[\"c\",\"a\"],\"project_key\":\"b\",\"schema_version\":1}\n",
                "sorted and unique",
            ),
            (
                "{\"former_project_keys\":[\"a\",\"a\"],\"project_key\":\"b\",\"schema_version\":1}\n",
                "sorted and unique",
            ),
            (
                "{\"former_project_keys\":[\"a\",\"b\"],\"project_key\":\"b\",\"schema_version\":1}\n",
                "current project_key",
            ),
            // Valid content in the wrong bytes: order, spacing, no newline,
            // and a repeated field that the parser would otherwise collapse.
            (
                "{\"project_key\":\"b\",\"former_project_keys\":[\"a\"],\"schema_version\":1}\n",
                "not canonical",
            ),
            (
                "{\"former_project_keys\": [\"a\"], \"project_key\": \"b\", \"schema_version\": 1}\n",
                "not canonical",
            ),
            (
                "{\"former_project_keys\":[\"a\"],\"project_key\":\"b\",\"schema_version\":1}",
                "not canonical",
            ),
            (
                "{\"former_project_keys\":[\"a\"],\"project_key\":\"c\",\"project_key\":\"b\",\"schema_version\":1}\n",
                "not canonical",
            ),
        ] {
            let error = parse_artifact_link_project_identity(json)
                .unwrap_err()
                .to_string();
            assert!(error.contains(expected), "{json:?}: {error}");
        }
    }

    #[test]
    fn keys_must_be_safe_directory_names() {
        let long = "a".repeat(256);
        for key in [
            "",
            " ",
            ".",
            "..",
            "a/b",
            "../a",
            "A",
            "a b",
            " a",
            "a\n",
            "é",
            long.as_str(),
        ] {
            assert!(
                adopt_artifact_link_project_identity(NEW, key, None).is_err(),
                "former {key:?}"
            );
            assert!(
                adopt_artifact_link_project_identity(key, OLD, None).is_err(),
                "current {key:?}"
            );
            assert!(
                artifact_link_project_identity_accepted_keys(key, None)
                    .is_err(),
                "accepted {key:?}"
            );
            assert!(
                artifact_link_project_identity_canonical_json(&record(
                    NEW,
                    &[key]
                ))
                .is_err(),
                "record {key:?}"
            );
        }
    }

    #[test]
    fn accepted_keys_need_a_record_for_this_project() {
        assert_eq!(
            artifact_link_project_identity_accepted_keys(NEW, None).unwrap(),
            [NEW]
        );
        assert_eq!(
            artifact_link_project_identity_accepted_keys(
                NEW,
                Some(&record(NEW, &[MID, OLD]))
            )
            .unwrap(),
            [NEW, MID, OLD]
        );
        // Being listed as a former key grants nothing.
        for other in [record(OLD, &[NEW]), record(MID, &[OLD])] {
            let error =
                artifact_link_project_identity_accepted_keys(NEW, Some(&other))
                    .unwrap_err()
                    .to_string();
            assert!(error.contains("names project"), "{error}");
        }
    }

    #[test]
    fn adopting_again_returns_the_same_record() {
        let first =
            adopt_artifact_link_project_identity(NEW, OLD, None).unwrap();
        let again =
            adopt_artifact_link_project_identity(NEW, OLD, Some(&first.record))
                .unwrap();
        assert!(!again.changed);
        assert_eq!(again.record, first.record);
        assert_eq!(again.canonical_json, first.canonical_json);
    }

    #[test]
    fn second_rename_carries_former_keys_forward() {
        let adopted = adopt_artifact_link_project_identity(
            NEW,
            MID,
            Some(&record(MID, &[OLD])),
        )
        .unwrap();
        assert!(adopted.changed);
        assert_eq!(adopted.record, record(NEW, &[MID, OLD]));
    }

    #[test]
    fn renaming_back_drops_the_restored_key() {
        let adopted = adopt_artifact_link_project_identity(
            OLD,
            NEW,
            Some(&record(NEW, &[MID, OLD])),
        )
        .unwrap();
        assert!(adopted.changed);
        assert_eq!(adopted.record, record(OLD, &[MID, NEW]));
    }

    #[test]
    fn a_missed_earlier_key_can_be_added_later() {
        let adopted = adopt_artifact_link_project_identity(
            NEW,
            OLD,
            Some(&record(NEW, &[MID])),
        )
        .unwrap();
        assert!(adopted.changed);
        assert_eq!(adopted.record, record(NEW, &[MID, OLD]));
    }

    #[test]
    fn adoption_refuses_equal_keys_and_unrelated_records() {
        let error = adopt_artifact_link_project_identity(NEW, NEW, None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("its own key"), "{error}");
        // Listing the former key does not make another project's record ours.
        let error = adopt_artifact_link_project_identity(
            NEW,
            OLD,
            Some(&record(MID, &[OLD])),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("unrelated project"), "{error}");
    }
}
