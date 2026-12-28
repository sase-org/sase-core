//! Check the base job and each target's effective standing policy.

use super::{
    child_path, diagnostic, unknown_keys, validate_optional_type,
    validate_positive_integer, AxeConfigValidationRequestWire,
    ChopForEachConfigWire, ConfigDiagnosticWire, Map, Value,
};

pub(super) fn validate_targets(
    request: &AxeConfigValidationRequestWire,
    config: &Map<String, Value>,
    path: &str,
    diagnostics: &mut Vec<ConfigDiagnosticWire>,
) {
    validate_policy(request, config, path, false, diagnostics);
    let standing = config.contains_key("standing");
    let for_each = config.get("for_each");
    let targets = match for_each
        .map(|value| {
            serde_json::from_value::<ChopForEachConfigWire>(value.clone())
        })
        .transpose()
    {
        Err(error) => {
            diagnostics.push(diagnostic(
                request,
                "invalid_for_each",
                &child_path(path, "for_each"),
                &error.to_string(),
            ));
            return;
        }
        Ok(Some(ChopForEachConfigWire::Source { source, .. }))
            if source == "projects" =>
        {
            return
        }
        Ok(Some(ChopForEachConfigWire::Literal { targets }))
            if !targets.is_empty() =>
        {
            targets
        }
        _ => {
            if standing {
                diagnostics.push(missing_project(request, path));
            }
            return;
        }
    };

    let rows_path = if for_each.is_some_and(Value::is_array) {
        child_path(path, "for_each")
    } else {
        child_path(path, "for_each.targets")
    };
    for (index, row) in targets.iter().enumerate() {
        let row_path = format!("{rows_path}[{index}]");
        let key = if row.contains_key("overrides") {
            "overrides"
        } else {
            "_overrides"
        };
        let overrides = row.get(key).and_then(Value::as_object);
        if let Some(values) = overrides {
            validate_policy(
                request,
                values,
                &child_path(&row_path, key),
                standing,
                diagnostics,
            );
        }
        if standing
            || overrides.is_some_and(|values| values.contains_key("standing"))
        {
            let project = match row.get("target") {
                Some(target) => target.get("project"),
                None => row.get("project"),
            };
            if project
                .and_then(Value::as_str)
                .is_none_or(|value| value.trim().is_empty())
            {
                diagnostics.push(missing_project(request, &row_path));
            }
        }
    }
}

fn missing_project(
    request: &AxeConfigValidationRequestWire,
    path: &str,
) -> ConfigDiagnosticWire {
    diagnostic(
        request, "standing_requires_project", path,
        "standing jobs require for_each with source: projects or a project on every standing target",
    )
}

fn validate_policy(
    request: &AxeConfigValidationRequestWire,
    config: &Map<String, Value>,
    path: &str,
    inherited_standing: bool,
    diagnostics: &mut Vec<ConfigDiagnosticWire>,
) {
    if let Some(value) = config.get("standing") {
        if !value.as_str().is_some_and(is_standing_slug) {
            diagnostics.push(diagnostic(
                request, "invalid_standing", &child_path(path, "standing"),
                "standing must be a slug of at most 64 lowercase letters or digits with optional hyphen or underscore separators",
            ));
        }
    }
    let Some(value) = config.get("runs") else {
        return;
    };
    let path = &child_path(path, "runs");
    if !inherited_standing && !config.contains_key("standing") {
        diagnostics.push(diagnostic(
            request,
            "runs_requires_standing",
            path,
            "runs requires a standing task",
        ));
    }
    let Some(runs) = value.as_object() else {
        diagnostics.push(diagnostic(
            request,
            "type_mismatch",
            path,
            "runs must be an object",
        ));
        return;
    };
    unknown_keys(
        request,
        runs,
        &["per_day", "review", "observe"],
        path,
        diagnostics,
    );
    if let Some(limit) = runs.get("per_day") {
        validate_positive_integer(
            request,
            limit,
            &child_path(path, "per_day"),
            diagnostics,
        );
    }
    if let Some(review) = runs.get("review") {
        if !matches!(review.as_str(), Some("misses" | "each")) {
            diagnostics.push(diagnostic(
                request,
                "invalid_review",
                &child_path(path, "review"),
                "review must be misses or each",
            ));
        }
    }
    validate_optional_type(
        request,
        runs.get("observe"),
        &child_path(path, "observe"),
        "boolean",
        Value::is_boolean,
        diagnostics,
    );
}

fn is_standing_slug(value: &str) -> bool {
    value.len() <= 64
        && value.split(['-', '_']).all(|part| {
            !part.is_empty()
                && part
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        })
}
