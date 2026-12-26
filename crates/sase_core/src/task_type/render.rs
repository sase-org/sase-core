//! Pure Markdown rendering of a task-type body template and promoted sections.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::error::TaskTypeError;
use super::parts::split_headed;
use super::spec::{
    field_has_role, tokenize_body_template, validate_task_type_spec, BodyToken,
    TaskTypeSpecWire,
};

/// Minimum fence length for quoted section data. One longer than a nested
/// CommonMark triple-backtick block, matching swarm-brief fencing.
const MIN_QUOTED_DATA_FENCE_LEN: usize = 4;

/// One non-blank `section` field, in spec-declared order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskTypeSectionWire {
    pub field: String,
    pub label: String,
    pub value: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub quoted_data: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub glyph: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accent_color: Option<String>,
    /// The value split at its headings. Empty unless the field is `headed`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<TaskTypeSectionPartWire>,
}

/// One titled part of a headed section value.
///
/// Only the first part, which starts with the title, has no heading.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskTypeSectionPartWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub heading: Option<String>,
    pub text: String,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Render the Markdown block appended below a bead's description.
///
/// Empty output when the spec declares no `body_template`. Placeholders are
/// substituted verbatim and never re-scanned.
pub fn render_task_type_body(
    spec: &TaskTypeSpecWire,
    values: &BTreeMap<String, String>,
) -> Result<String, TaskTypeError> {
    validate_task_type_spec(spec)?;
    let Some(template) = spec.body_template.as_deref() else {
        return Ok(String::new());
    };
    if template.is_empty() {
        return Ok(String::new());
    }
    let mut rendered = String::with_capacity(template.len());
    for token in tokenize_body_template(template)? {
        match token {
            BodyToken::Literal(literal) => rendered.push_str(literal),
            BodyToken::Placeholder(name) => {
                let Some(value) = values.get(name) else {
                    return Err(TaskTypeError::validation(format!(
                        "missing value for body_template placeholder '{name}'"
                    )));
                };
                rendered.push_str(value);
            }
        }
    }
    Ok(rendered)
}

/// Render non-blank section fields in declared order.
///
/// Each entry carries the field name, a label (falling back to a title-cased
/// name), the exact stored value, `quoted_data`, the spec glyph and accent,
/// and a fence when quoted. The fence is one backtick longer than the
/// longest run in the value, with a minimum of four. A `headed` field also
/// gets its value split into parts.
pub fn render_task_type_sections(
    spec: &TaskTypeSpecWire,
    values: &BTreeMap<String, String>,
) -> Result<Vec<TaskTypeSectionWire>, TaskTypeError> {
    validate_task_type_spec(spec)?;
    let mut sections = Vec::new();
    for field in &spec.fields {
        if !field_has_role(field, "section") {
            continue;
        }
        let Some(value) = values.get(&field.name) else {
            continue;
        };
        if value.trim().is_empty() {
            continue;
        }
        let label = field
            .label
            .clone()
            .unwrap_or_else(|| title_case_field_name(&field.name));
        let fence = field.quoted_data.then(|| backtick_fence(value));
        let parts = if field.headed {
            section_parts(value)
        } else {
            Vec::new()
        };
        sections.push(TaskTypeSectionWire {
            field: field.name.clone(),
            label,
            value: value.clone(),
            quoted_data: field.quoted_data,
            fence,
            glyph: spec.glyph.clone(),
            accent_color: spec.accent_color.clone(),
            parts,
        });
    }
    Ok(sections)
}

fn section_parts(value: &str) -> Vec<TaskTypeSectionPartWire> {
    split_headed(value)
        .into_iter()
        .map(|(heading, text)| TaskTypeSectionPartWire {
            heading: heading.map(str::to_string),
            text: text.to_string(),
        })
        .collect()
}

fn title_case_field_name(name: &str) -> String {
    name.split('_')
        .filter(|word| !word.is_empty())
        .map(|word| {
            let mut chars = word.chars();
            match chars.next() {
                Some(first) => {
                    first.to_uppercase().collect::<String>() + chars.as_str()
                }
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn backtick_fence(value: &str) -> String {
    let length = longest_backtick_run(value)
        .saturating_add(1)
        .max(MIN_QUOTED_DATA_FENCE_LEN);
    "`".repeat(length)
}

fn longest_backtick_run(value: &str) -> usize {
    let mut longest = 0;
    let mut current = 0;
    for ch in value.chars() {
        if ch == '`' {
            current += 1;
            longest = longest.max(current);
        } else {
            current = 0;
        }
    }
    longest
}

#[cfg(test)]
mod tests {
    use super::super::spec::valid_spec;
    use super::*;

    fn values(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    #[test]
    fn renders_placeholders_verbatim() {
        let spec = valid_spec();
        let rendered = render_task_type_body(
            &spec,
            &values(&[
                ("node_id", "tests/foo.py::test_bar"),
                ("evidence", "failed then passed"),
            ]),
        )
        .unwrap();
        assert_eq!(
            rendered,
            "## Flake report\n\n- **Test:** `tests/foo.py::test_bar`\n\nfailed then passed\n"
        );
    }

    #[test]
    fn does_not_rescan_substituted_values() {
        let spec = valid_spec();
        let rendered = render_task_type_body(
            &spec,
            &values(&[("node_id", "{{ evidence }}"), ("evidence", "plain")]),
        )
        .unwrap();
        assert!(rendered.contains("`{{ evidence }}`"));
        assert!(rendered.ends_with("plain\n"));
    }

    #[test]
    fn empty_without_template() {
        let mut spec = valid_spec();
        spec.body_template = None;
        spec.fields.retain(|field| field.name != "evidence");
        assert_eq!(render_task_type_body(&spec, &BTreeMap::new()).unwrap(), "");
    }

    #[test]
    fn missing_placeholder_value_is_an_error() {
        let spec = valid_spec();
        let error = render_task_type_body(
            &spec,
            &values(&[("node_id", "tests/foo.py::test_bar")]),
        )
        .unwrap_err();
        assert!(error.message.contains("evidence"));
    }

    fn section_spec() -> TaskTypeSpecWire {
        let mut spec = valid_spec();
        spec.fields.push(super::super::spec::TaskTypeFieldSpecWire {
            name: "bob_task".to_string(),
            label: Some("Bob Task".to_string()),
            field_type: "string".to_string(),
            required: false,
            role: vec!["data".to_string(), "section".to_string()],
            quoted_data: true,
            headed: false,
            mutable: false,
            help: None,
            pattern: None,
            max_length: None,
            values: Vec::new(),
            minimum: None,
            maximum: None,
        });
        spec.fields.push(super::super::spec::TaskTypeFieldSpecWire {
            name: "requested_changes".to_string(),
            label: None,
            field_type: "string".to_string(),
            required: false,
            role: vec!["section".to_string()],
            quoted_data: false,
            headed: false,
            mutable: false,
            help: None,
            pattern: None,
            max_length: None,
            values: Vec::new(),
            minimum: None,
            maximum: None,
        });
        spec
    }

    #[test]
    fn renders_non_blank_sections_in_declared_order() {
        let spec = section_spec();
        let sections = render_task_type_sections(
            &spec,
            &values(&[
                ("bob_task", "Task: do the thing"),
                ("requested_changes", "Please also cover the retry path."),
                ("node_id", "tests/foo.py::test_bar"),
            ]),
        )
        .unwrap();
        assert_eq!(sections.len(), 2);
        assert_eq!(sections[0].field, "bob_task");
        assert_eq!(sections[0].label, "Bob Task");
        assert_eq!(sections[0].value, "Task: do the thing");
        assert!(sections[0].quoted_data);
        assert_eq!(sections[0].fence.as_deref(), Some("````"));
        assert_eq!(sections[0].glyph.as_deref(), Some("≈"));
        assert_eq!(sections[0].accent_color.as_deref(), Some("#00D7D7"));
        assert_eq!(sections[1].field, "requested_changes");
        assert_eq!(sections[1].label, "Requested Changes");
        assert!(!sections[1].quoted_data);
        assert_eq!(sections[1].fence, None);
    }

    #[test]
    fn skips_blank_and_missing_section_values() {
        let spec = section_spec();
        let sections = render_task_type_sections(
            &spec,
            &values(&[("bob_task", "   \n"), ("node_id", "tests/foo.py::x")]),
        )
        .unwrap();
        assert!(sections.is_empty());
    }

    #[test]
    fn quoted_triple_backtick_value_gets_a_longer_fence() {
        let spec = section_spec();
        let nested = "Intro\n```python\nprint(1)\n```\nOutro";
        let sections =
            render_task_type_sections(&spec, &values(&[("bob_task", nested)]))
                .unwrap();
        assert_eq!(sections[0].fence.as_deref(), Some("````"));
        assert_eq!(sections[0].value, nested);

        let longer = "outer\n````\nstill fenced\n````\n";
        let sections =
            render_task_type_sections(&spec, &values(&[("bob_task", longer)]))
                .unwrap();
        assert_eq!(sections[0].fence.as_deref(), Some("`````"));
    }

    #[test]
    fn headed_section_carries_parts_beside_its_whole_value() {
        let mut spec = section_spec();
        spec.fields[2].headed = true;
        let value = "Ship it:\n\nNotes:\n```sh\nls\n```\n\nThe Goal:";
        let sections = render_task_type_sections(
            &spec,
            &values(&[("bob_task", value), ("requested_changes", value)]),
        )
        .unwrap();
        assert_eq!(sections[0].value, value);
        assert_eq!(sections[0].fence.as_deref(), Some("````"));
        let encoded = serde_json::to_value(&sections).unwrap();
        assert_eq!(
            encoded[0]["parts"],
            serde_json::json!([
                {"text": "Ship it:"},
                {"heading": "Notes", "text": "```sh\nls\n```"},
                {"heading": "The Goal", "text": ""},
            ])
        );
        // The same value in a field without the mark stays whole.
        assert!(sections[1].parts.is_empty());
        assert!(!encoded[1].as_object().unwrap().contains_key("parts"));
        let decoded: Vec<TaskTypeSectionWire> =
            serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, sections);
    }

    #[test]
    fn headed_section_without_headings_is_one_part() {
        let mut spec = section_spec();
        spec.fields[2].headed = true;
        let sections = render_task_type_sections(
            &spec,
            &values(&[("bob_task", "Title\nTask: a.md#^b")]),
        )
        .unwrap();
        assert_eq!(
            sections[0].parts,
            [TaskTypeSectionPartWire {
                heading: None,
                text: "Title\nTask: a.md#^b".to_string(),
            }]
        );
    }

    #[test]
    fn omitted_quoted_data_is_absent_from_section_json() {
        let spec = section_spec();
        let sections = render_task_type_sections(
            &spec,
            &values(&[(
                "requested_changes",
                "Please also cover the retry path.",
            )]),
        )
        .unwrap();
        let encoded = serde_json::to_value(&sections[0]).unwrap();
        assert!(!encoded.as_object().unwrap().contains_key("quoted_data"));
        assert!(!encoded.as_object().unwrap().contains_key("fence"));
    }
}
