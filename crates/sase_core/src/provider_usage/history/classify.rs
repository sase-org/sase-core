use super::super::{
    UsageApplicabilityWire, UsageWindowObservationWire,
    PERIOD_TOLERANCE_SECONDS,
};

const WEEK_SECONDS: f64 = 7.0 * 24.0 * 60.0 * 60.0;
const MONTH_SECONDS: f64 = 30.0 * 24.0 * 60.0 * 60.0;
const SESSION_SECONDS: f64 = 5.0 * 60.0 * 60.0;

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
    let (scope_kind, scope_label) = scope_parts(window);
    WindowClassification {
        period_kind: period_kind(provider, window),
        scope_kind,
        scope_label,
        weekly_all: i64::from(is_weekly_all_window(provider, window)),
    }
}

fn period_kind(
    provider: &str,
    window: &UsageWindowObservationWire,
) -> &'static str {
    let key = window.key.as_str();
    if provider == "claude" && key == "session" {
        return "session";
    }
    if duration_matches(window.duration_seconds, SESSION_SECONDS) == Some(true)
    {
        return "session";
    }
    if is_weekly_window(provider, window) {
        return "weekly";
    }
    if is_monthly_window(provider, window) {
        return "monthly";
    }
    if window.duration_seconds.is_some() {
        "duration"
    } else {
        "unknown"
    }
}

fn scope_parts(window: &UsageWindowObservationWire) -> (&'static str, String) {
    match &window.applicability {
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
    window: &UsageWindowObservationWire,
) -> bool {
    (is_all_model_scope(provider, window) && is_weekly_window(provider, window))
        || (provider == "agy"
            && window.key == "gemini-weekly"
            && matches!(
                &window.applicability,
                UsageApplicabilityWire::ModelFamily { family, .. }
                    if family == "gemini"
            )
            && is_weekly_window(provider, window))
}

fn is_weekly_window(
    provider: &str,
    window: &UsageWindowObservationWire,
) -> bool {
    if duration_matches(window.duration_seconds, WEEK_SECONDS) == Some(true) {
        return true;
    }
    if duration_matches(window.duration_seconds, WEEK_SECONDS) == Some(false) {
        return false;
    }
    let key = window.key.as_str();
    (provider == "claude"
        && ((key == "weekly" && is_claude_product_scope(window))
            || (key.starts_with("weekly:")
                && (is_claude_product_scope(window)
                    || matches!(
                        window.applicability,
                        UsageApplicabilityWire::Models { .. }
                    )))))
        || (provider == "grok"
            && key == "included_weekly"
            && matches!(window.applicability, UsageApplicabilityWire::Account))
        || (provider == "muse"
            && key == "weekly"
            && matches!(window.applicability, UsageApplicabilityWire::Account))
}

fn is_monthly_window(
    provider: &str,
    window: &UsageWindowObservationWire,
) -> bool {
    if duration_matches(window.duration_seconds, MONTH_SECONDS) == Some(true) {
        return true;
    }
    if duration_matches(window.duration_seconds, MONTH_SECONDS) == Some(false) {
        return false;
    }
    provider == "grok"
        && window.key == "included_monthly"
        && matches!(window.applicability, UsageApplicabilityWire::Account)
}

fn is_all_model_scope(
    provider: &str,
    window: &UsageWindowObservationWire,
) -> bool {
    match &window.applicability {
        UsageApplicabilityWire::Account => true,
        UsageApplicabilityWire::Product { product, model_ids } => {
            provider == "claude"
                && product == "claude"
                && model_ids.is_empty()
                && matches!(window.key.as_str(), "session" | "weekly")
        }
        _ => false,
    }
}

fn is_claude_product_scope(window: &UsageWindowObservationWire) -> bool {
    matches!(
        &window.applicability,
        UsageApplicabilityWire::Product { product, .. } if product == "claude"
    )
}

fn duration_matches(duration: Option<f64>, expected: f64) -> Option<bool> {
    duration
        .map(|duration| (duration - expected).abs() <= PERIOD_TOLERANCE_SECONDS)
}
