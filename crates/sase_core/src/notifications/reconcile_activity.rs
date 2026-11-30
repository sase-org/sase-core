//! Quiet vs Resurface merge for field-scoped notification reconcile writes.

use super::wire::{NotificationReconcileRequestWire, NotificationWire};
use crate::remote_attention_activity::{
    decide_remote_attention_activity, RemoteAttentionActivity,
};

/// Whether the input row's `read`/`dismissed`/`resurfaced_at` should win.
///
/// Unrelated writers omit `semantic_change_key` and `legacy_entry_key`, so a
/// raw-revision change still resurfaces exactly as today. When those keys are
/// set, equal semantic digests stay quiet even if the raw revision moved.
pub(crate) fn input_browsing_wins(
    request: &NotificationReconcileRequestWire,
    on_disk: &NotificationWire,
    input: &NotificationWire,
    raw_revision_changed: bool,
) -> bool {
    let semantic_key = request
        .semantic_change_key
        .as_deref()
        .filter(|key| !key.is_empty());
    let legacy_key = request
        .legacy_entry_key
        .as_deref()
        .filter(|key| !key.is_empty());
    if semantic_key.is_none() && legacy_key.is_none() {
        return raw_revision_changed;
    }
    decide_remote_attention_activity(
        action_data(on_disk, semantic_key),
        action_data(input, semantic_key),
        raw_revision_changed,
        action_data(on_disk, legacy_key),
        action_data(input, legacy_key),
    ) == RemoteAttentionActivity::Resurface
}

fn action_data<'a>(
    row: &'a NotificationWire,
    key: Option<&str>,
) -> Option<&'a str> {
    key.and_then(|key| row.action_data.get(key))
        .map(String::as_str)
}
