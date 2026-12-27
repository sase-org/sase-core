//! Normalize llm_provider.pacing against the caller's provider registry.
//! A malformed setting disables the whole policy with one actionable error.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsagePacingConfigWire {
    pub enabled: bool,
    /// One group per rank. Empty means derive ranks from @xlarge.
    pub prefer: Vec<Vec<String>>,
    pub reserve_percent: f64,
}

impl Default for UsagePacingConfigWire {
    fn default() -> Self {
        Self {
            enabled: false,
            prefer: Vec::new(),
            reserve_percent: 5.0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsagePacingDiagnosticWire {
    pub path: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UsagePacingConfigValidationWire {
    pub config: UsagePacingConfigWire,
    pub diagnostics: Vec<UsagePacingDiagnosticWire>,
}

pub fn validate_usage_pacing_config(
    pacing: Option<&Value>,
    known_providers: &[String],
) -> UsagePacingConfigValidationWire {
    match parse_config(pacing, known_providers) {
        Ok(config) => UsagePacingConfigValidationWire {
            config,
            diagnostics: Vec::new(),
        },
        Err(error) => UsagePacingConfigValidationWire {
            config: UsagePacingConfigWire::default(),
            diagnostics: vec![error],
        },
    }
}

fn diagnostic(
    path: &str,
    message: impl Into<String>,
) -> UsagePacingDiagnosticWire {
    UsagePacingDiagnosticWire {
        path: format!("llm_provider.{path}"),
        message: message.into(),
    }
}

fn parse_config(
    pacing: Option<&Value>,
    known_providers: &[String],
) -> Result<UsagePacingConfigWire, UsagePacingDiagnosticWire> {
    let mut config = UsagePacingConfigWire::default();
    let Some(raw) = pacing else { return Ok(config) };
    let fields = raw
        .as_object()
        .ok_or_else(|| diagnostic("pacing", "must be an object"))?;
    for (key, value) in fields {
        match key.as_str() {
            "enabled" => {
                config.enabled = value.as_bool().ok_or_else(|| {
                    diagnostic("pacing.enabled", "must be a boolean")
                })?;
            }
            "reserve_percent" => {
                config.reserve_percent = value
                    .as_f64()
                    .filter(|r| (0.0..=50.0).contains(r))
                    .ok_or_else(|| {
                        diagnostic(
                            "pacing.reserve_percent",
                            "must be a number from 0 to 50",
                        )
                    })?;
            }
            "prefer" => config.prefer = preferences(value, known_providers)?,
            _ => {
                return Err(diagnostic(
                    &format!("pacing.{key}"),
                    "unknown pacing setting",
                ))
            }
        }
    }
    Ok(config)
}

fn preferences(
    value: &Value,
    known_providers: &[String],
) -> Result<Vec<Vec<String>>, UsagePacingDiagnosticWire> {
    let ranks = value.as_array().ok_or_else(|| {
        diagnostic("pacing.prefer", "must be a list of providers or groups")
    })?;
    let mut seen = BTreeSet::new();
    let mut groups = Vec::new();
    for (index, rank) in ranks.iter().enumerate() {
        let path = format!("pacing.prefer[{index}]");
        let names = match rank {
            Value::Array(group) if group.is_empty() => {
                return Err(diagnostic(
                    &path,
                    "a preference group cannot be empty",
                ));
            }
            Value::Array(group) => group.as_slice(),
            name => std::slice::from_ref(name),
        };
        let mut group = Vec::new();
        for name in names {
            let provider = name
                .as_str()
                .ok_or_else(|| diagnostic(&path, "expected a provider name"))?;
            if !known_providers.iter().any(|p| p == provider) {
                return Err(diagnostic(
                    &path,
                    format!("unknown provider {provider:?}"),
                ));
            }
            if !seen.insert(provider) {
                return Err(diagnostic(
                    &path,
                    format!("repeated provider {provider:?}"),
                ));
            }
            group.push(provider.to_owned());
        }
        groups.push(group);
    }
    Ok(groups)
}
