use super::super::{
    UsageApplicabilityWire, UsageIndicatorPeriodKind, UsageIndicatorScopeKind,
    UsageIndicatorScopeWire, UsageWindowObservationWire,
    PERIOD_TOLERANCE_SECONDS,
};

pub(super) const SESSION_SECONDS: f64 = 5.0 * 60.0 * 60.0;
pub(in crate::provider_usage) const WEEK_SECONDS: f64 =
    7.0 * 24.0 * 60.0 * 60.0;
pub(super) const MONTH_SECONDS: f64 = 30.0 * 24.0 * 60.0 * 60.0;

pub(super) struct WindowClassification {
    pub period_kind: &'static str,
    pub scope_kind: &'static str,
    pub scope_label: String,
    pub weekly_all: i64,
}

pub(super) fn classify_window(
    provider: &str,
    window: &UsageWindowObservationWire,
) -> WindowClassification {
    classify_window_parts(
        provider,
        &window.key,
        window.duration_seconds,
        &window.applicability,
    )
}

pub(super) fn classify_window_parts(
    provider: &str,
    key: &str,
    duration_seconds: Option<f64>,
    applicability: &UsageApplicabilityWire,
) -> WindowClassification {
    let (scope_kind, scope_label) = scope_parts(applicability);
    WindowClassification {
        period_kind: period_kind(
            provider,
            key,
            duration_seconds,
            applicability,
        ),
        scope_kind,
        scope_label,
        weekly_all: i64::from(is_weekly_all_window(
            provider,
            key,
            duration_seconds,
            applicability,
        )),
    }
}

pub(super) fn period_kind_enum(raw: &str) -> UsageIndicatorPeriodKind {
    match raw {
        "session" => UsageIndicatorPeriodKind::Session,
        "weekly" => UsageIndicatorPeriodKind::Weekly,
        "monthly" => UsageIndicatorPeriodKind::Monthly,
        "duration" => UsageIndicatorPeriodKind::Duration,
        _ => UsageIndicatorPeriodKind::Unknown,
    }
}

pub(super) fn nominal_period_duration(
    kind: UsageIndicatorPeriodKind,
) -> Option<f64> {
    match kind {
        UsageIndicatorPeriodKind::Session => Some(SESSION_SECONDS),
        UsageIndicatorPeriodKind::Weekly => Some(WEEK_SECONDS),
        UsageIndicatorPeriodKind::Monthly => Some(MONTH_SECONDS),
        UsageIndicatorPeriodKind::Duration
        | UsageIndicatorPeriodKind::Unknown => None,
    }
}

pub(super) fn scope_wire_from_parts(
    provider: &str,
    key: &str,
    scope_kind: &str,
    scope_label: &str,
) -> UsageIndicatorScopeWire {
    if provider == "claude"
        && scope_kind == "product"
        && scope_label == "claude"
        && matches!(key, "session" | "weekly")
    {
        return UsageIndicatorScopeWire {
            kind: UsageIndicatorScopeKind::AllModels,
            product: Some("claude".to_string()),
            family: None,
            model_ids: Vec::new(),
            vendor_label: None,
            vendor_id: None,
        };
    }
    match scope_kind {
        "all_models" => UsageIndicatorScopeWire {
            kind: UsageIndicatorScopeKind::AllModels,
            product: None,
            family: None,
            model_ids: Vec::new(),
            vendor_label: None,
            vendor_id: None,
        },
        "product" => UsageIndicatorScopeWire {
            kind: UsageIndicatorScopeKind::Product,
            product: (!scope_label.is_empty()).then(|| scope_label.to_string()),
            family: None,
            model_ids: Vec::new(),
            vendor_label: None,
            vendor_id: None,
        },
        "models" => UsageIndicatorScopeWire {
            kind: UsageIndicatorScopeKind::Models,
            product: None,
            family: None,
            model_ids: scope_label
                .split(',')
                .filter(|id| !id.is_empty())
                .map(str::to_string)
                .collect(),
            vendor_label: None,
            vendor_id: None,
        },
        "model_family" => UsageIndicatorScopeWire {
            kind: UsageIndicatorScopeKind::ModelFamily,
            product: None,
            family: (!scope_label.is_empty()).then(|| scope_label.to_string()),
            model_ids: Vec::new(),
            vendor_label: None,
            vendor_id: None,
        },
        _ => UsageIndicatorScopeWire {
            kind: UsageIndicatorScopeKind::Unknown,
            product: None,
            family: None,
            model_ids: Vec::new(),
            vendor_label: (!scope_label.is_empty())
                .then(|| scope_label.to_string()),
            vendor_id: None,
        },
    }
}

pub(super) fn scope_wire_from_applicability(
    provider: &str,
    key: &str,
    applicability: &UsageApplicabilityWire,
) -> UsageIndicatorScopeWire {
    if is_all_model_scope(provider, key, applicability) {
        let product = match applicability {
            UsageApplicabilityWire::Product { product, .. } => {
                Some(product.clone())
            }
            _ => None,
        };
        return UsageIndicatorScopeWire {
            kind: UsageIndicatorScopeKind::AllModels,
            product,
            family: None,
            model_ids: Vec::new(),
            vendor_label: None,
            vendor_id: None,
        };
    }
    match applicability {
        UsageApplicabilityWire::Account => UsageIndicatorScopeWire {
            kind: UsageIndicatorScopeKind::AllModels,
            product: None,
            family: None,
            model_ids: Vec::new(),
            vendor_label: None,
            vendor_id: None,
        },
        UsageApplicabilityWire::Product { product, model_ids } => {
            UsageIndicatorScopeWire {
                kind: UsageIndicatorScopeKind::Product,
                product: Some(product.clone()),
                family: None,
                model_ids: model_ids.clone(),
                vendor_label: None,
                vendor_id: None,
            }
        }
        UsageApplicabilityWire::Models { model_ids } => {
            UsageIndicatorScopeWire {
                kind: UsageIndicatorScopeKind::Models,
                product: None,
                family: None,
                model_ids: model_ids.clone(),
                vendor_label: None,
                vendor_id: None,
            }
        }
        UsageApplicabilityWire::ModelFamily { family, model_ids } => {
            UsageIndicatorScopeWire {
                kind: UsageIndicatorScopeKind::ModelFamily,
                product: None,
                family: Some(family.clone()),
                model_ids: model_ids.clone(),
                vendor_label: None,
                vendor_id: None,
            }
        }
        UsageApplicabilityWire::Unknown {
            vendor_label,
            vendor_id,
        } => UsageIndicatorScopeWire {
            kind: UsageIndicatorScopeKind::Unknown,
            product: None,
            family: None,
            model_ids: Vec::new(),
            vendor_label: vendor_label.clone(),
            vendor_id: vendor_id.clone(),
        },
    }
}

pub(in crate::provider_usage) fn period_kind(
    provider: &str,
    key: &str,
    duration_seconds: Option<f64>,
    applicability: &UsageApplicabilityWire,
) -> &'static str {
    if provider == "claude" && key == "session" {
        return "session";
    }
    if duration_matches(duration_seconds, SESSION_SECONDS) == Some(true) {
        return "session";
    }
    if is_weekly_window(provider, key, duration_seconds, applicability) {
        return "weekly";
    }
    if is_monthly_window(provider, key, duration_seconds, applicability) {
        return "monthly";
    }
    if duration_seconds.is_some() {
        "duration"
    } else {
        "unknown"
    }
}

fn scope_parts(
    applicability: &UsageApplicabilityWire,
) -> (&'static str, String) {
    match applicability {
        UsageApplicabilityWire::Account => ("all_models", String::new()),
        UsageApplicabilityWire::Product { product, .. } => {
            ("product", product.clone())
        }
        UsageApplicabilityWire::Models { model_ids } => {
            let mut ids = model_ids.clone();
            ids.sort();
            ("models", ids.join(","))
        }
        UsageApplicabilityWire::ModelFamily { family, .. } => {
            ("model_family", family.clone())
        }
        UsageApplicabilityWire::Unknown {
            vendor_label,
            vendor_id,
        } => (
            "unknown",
            vendor_label
                .clone()
                .or_else(|| vendor_id.clone())
                .unwrap_or_default(),
        ),
    }
}

fn is_weekly_all_window(
    provider: &str,
    key: &str,
    duration_seconds: Option<f64>,
    applicability: &UsageApplicabilityWire,
) -> bool {
    (is_all_model_scope(provider, key, applicability)
        && is_weekly_window(provider, key, duration_seconds, applicability))
        || (provider == "agy"
            && key == "gemini-weekly"
            && matches!(
                applicability,
                UsageApplicabilityWire::ModelFamily { family, .. }
                    if family == "gemini"
            )
            && is_weekly_window(provider, key, duration_seconds, applicability))
}

fn is_weekly_window(
    provider: &str,
    key: &str,
    duration_seconds: Option<f64>,
    applicability: &UsageApplicabilityWire,
) -> bool {
    if duration_matches(duration_seconds, WEEK_SECONDS) == Some(true) {
        return true;
    }
    if duration_matches(duration_seconds, WEEK_SECONDS) == Some(false) {
        return false;
    }
    (provider == "claude"
        && ((key == "weekly" && is_claude_product_scope(applicability))
            || (key.starts_with("weekly:")
                && (is_claude_product_scope(applicability)
                    || matches!(
                        applicability,
                        UsageApplicabilityWire::Models { .. }
                    )))))
        || (provider == "grok"
            && key == "included_weekly"
            && matches!(applicability, UsageApplicabilityWire::Account))
        || (provider == "muse"
            && key == "weekly"
            && matches!(applicability, UsageApplicabilityWire::Account))
}

fn is_monthly_window(
    provider: &str,
    key: &str,
    duration_seconds: Option<f64>,
    applicability: &UsageApplicabilityWire,
) -> bool {
    if duration_matches(duration_seconds, MONTH_SECONDS) == Some(true) {
        return true;
    }
    if duration_matches(duration_seconds, MONTH_SECONDS) == Some(false) {
        return false;
    }
    provider == "grok"
        && key == "included_monthly"
        && matches!(applicability, UsageApplicabilityWire::Account)
}

pub(in crate::provider_usage) fn is_all_model_scope(
    provider: &str,
    key: &str,
    applicability: &UsageApplicabilityWire,
) -> bool {
    match applicability {
        UsageApplicabilityWire::Account => true,
        UsageApplicabilityWire::Product { product, model_ids } => {
            provider == "claude"
                && product == "claude"
                && model_ids.is_empty()
                && matches!(key, "session" | "weekly")
        }
        _ => false,
    }
}

fn is_claude_product_scope(applicability: &UsageApplicabilityWire) -> bool {
    matches!(
        applicability,
        UsageApplicabilityWire::Product { product, .. } if product == "claude"
    )
}

fn duration_matches(duration: Option<f64>, expected: f64) -> Option<bool> {
    duration
        .map(|duration| (duration - expected).abs() <= PERIOD_TOLERANCE_SECONDS)
}
