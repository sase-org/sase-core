//! The declaration travels with the resolved definition, independent of the
//! macro name, body preview, and any shadowed definitions.
use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_yaml::Value;
use thiserror::Error;

use crate::editor::MacroInputHint;
use crate::macro_input_types::parse_bool_input;

use super::parsing::is_jinja_identifier;

/// All fields are required when a definition opts into task dispatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskDispatchWire {
    pub prompt_input: String,
    pub bead_input: String,
    pub delivery_kind: String,
    pub output_stores: Vec<String>,
    pub plan_arg: String,
    pub linker_args: Vec<String>,
}

/// The closed set of declaration keys and their editor documentation.
pub const TASK_DISPATCH_FIELDS: &[(&str, &str)] = &[
    ("prompt_input", "Name of the text input that receives the task brief and any prompt framing."),
    ("bead_input", "Name of the optional word input that receives the assigned bead ID."),
    ("delivery_kind", "The task delivery contract. Currently only `research` is supported."),
    ("output_stores", "A non-empty list of distinct output stores drawn from `research` and `agents`."),
    ("plan_arg", "Name of the boolean input that requests a plan independently of the linker."),
    ("linker_args", "A non-empty list of distinct boolean inputs that request a linker when enabled."),
];

/// A path relative to `task_dispatch` lets editors locate the offending
/// value, including one member of a block or flow sequence.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{message}")]
pub struct TaskDispatchError {
    pub field: String,
    pub index: Option<usize>,
    message: String,
}

fn invalid(
    field: &str,
    index: Option<usize>,
    message: impl Into<String>,
) -> TaskDispatchError {
    let path = match index {
        Some(i) => format!(".{field}[{i}]"),
        None if field.is_empty() => String::new(),
        None => format!(".{field}"),
    };
    TaskDispatchError {
        field: field.into(),
        index,
        message: format!("task_dispatch{path}: {}", message.into()),
    }
}

/// Decode YAML without coercing numbers or booleans into input names.
pub(crate) fn parse_task_dispatch(
    value: &Value,
    inputs: &[MacroInputHint],
) -> Result<TaskDispatchWire, TaskDispatchError> {
    let fields = value
        .as_mapping()
        .ok_or_else(|| invalid("", None, "expected a mapping"))?;
    for key in fields.keys() {
        let name = key
            .as_str()
            .ok_or_else(|| invalid("", None, "expected string keys"))?;
        if !TASK_DISPATCH_FIELDS.iter().any(|(key, _)| *key == name) {
            return Err(invalid(name, None, "unknown field"));
        }
    }
    let required = |key: &str| {
        fields
            .get(key)
            .ok_or_else(|| invalid(key, None, "missing required field"))
    };
    let scalar = |key: &str| {
        required(key)?
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| invalid(key, None, "expected a string"))
    };
    let list = |key: &str| {
        required(key)?
            .as_sequence()
            .ok_or_else(|| {
                invalid(key, None, "expected a sequence of strings")
            })?
            .iter()
            .enumerate()
            .map(|(i, value)| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| invalid(key, Some(i), "expected a string"))
            })
            .collect::<Result<Vec<_>, _>>()
    };
    let dispatch = TaskDispatchWire {
        prompt_input: scalar("prompt_input")?,
        bead_input: scalar("bead_input")?,
        delivery_kind: scalar("delivery_kind")?,
        output_stores: list("output_stores")?,
        plan_arg: scalar("plan_arg")?,
        linker_args: list("linker_args")?,
    };
    validate_task_dispatch(&dispatch, inputs)?;
    Ok(dispatch)
}

/// Check a parsed declaration against the effective definition's explicit
/// inputs. Callers receiving an external catalog can recheck it for drift.
pub fn validate_task_dispatch(
    dispatch: &TaskDispatchWire,
    inputs: &[MacroInputHint],
) -> Result<(), TaskDispatchError> {
    if dispatch.delivery_kind != "research" {
        return Err(invalid("delivery_kind", None, "expected `research`"));
    }
    if dispatch.output_stores.is_empty() {
        return Err(invalid(
            "output_stores",
            None,
            "expected at least one output store",
        ));
    }
    let mut stores = HashSet::new();
    for (i, store) in dispatch.output_stores.iter().enumerate() {
        if !matches!(store.as_str(), "research" | "agents") {
            return Err(invalid(
                "output_stores",
                Some(i),
                "expected `research` or `agents`",
            ));
        }
        if !stores.insert(store) {
            return Err(invalid(
                "output_stores",
                Some(i),
                format!("duplicate store `{store}`"),
            ));
        }
    }
    if dispatch.linker_args.is_empty() {
        return Err(invalid(
            "linker_args",
            None,
            "expected at least one linker control",
        ));
    }
    let roles = [
        ("prompt_input", None, &dispatch.prompt_input, "text"),
        ("bead_input", None, &dispatch.bead_input, "word"),
        ("plan_arg", None, &dispatch.plan_arg, "bool"),
    ];
    let linker_roles = dispatch
        .linker_args
        .iter()
        .enumerate()
        .map(|(i, name)| ("linker_args", Some(i), name, "bool"));
    let mut assigned = HashSet::new();
    for (field, index, name, expected) in roles.into_iter().chain(linker_roles)
    {
        if !is_jinja_identifier(name) {
            return Err(invalid(field, index, "expected an input identifier"));
        }
        if !assigned.insert(name) {
            return Err(invalid(
                field,
                index,
                format!("input `{name}` already has a dispatch role"),
            ));
        }
        let mut matching = inputs.iter().filter(|input| input.name == *name);
        let Some(input) = matching.next() else {
            return Err(invalid(
                field,
                index,
                format!("unknown input `{name}`"),
            ));
        };
        if matching.next().is_some() {
            return Err(invalid(
                field,
                index,
                format!("duplicate input `{name}`"),
            ));
        }
        if input.r#type != expected
            || input.named_type.is_some()
            || input.repeatable
        {
            return Err(invalid(
                field,
                index,
                format!("input `{name}` must be a single `{expected}`"),
            ));
        }
        if expected == "bool"
            && input
                .default_display
                .as_deref()
                .is_some_and(|raw| parse_bool_input(raw).is_none())
        {
            return Err(invalid(
                field,
                index,
                format!("input `{name}` needs a boolean or null default"),
            ));
        }
        if field == "bead_input" && input.required {
            return Err(invalid(
                field,
                index,
                format!(
                    "input `{name}` must be optional (use `default: null`)"
                ),
            ));
        }
    }
    Ok(())
}
