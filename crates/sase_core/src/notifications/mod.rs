//! Notification store, rules, and snapshot reads.
pub mod ack;
pub(crate) mod generation;
pub mod mobile;
mod payloads;
pub mod pending_actions;
mod reconcile_activity;
pub mod rules;
pub mod store;
pub mod tabs;
pub mod wire;

pub use ack::{ack_agent_completions, read_unread_completion_index};
pub use mobile::{
    gate_version_from_envelope, mobile_action_detail_from_notification,
    mobile_attachment_manifest_from_path, mobile_notification_card_from_wire,
    mobile_notification_error_from_wire,
    mobile_notification_priority_from_wire, mobile_question_items_from_value,
    pending_action_identity, plan_question_action_response,
    plan_question_action_response_from_bytes, question_version_from_bytes,
    resolve_notification_prefix, validate_action_identity_fields,
    validate_gate_action_request, validate_question_action_request,
    ActionResultWire, GateActionRequestWire, GateBranchWire,
    GateFeedbackModeWire, GateOptionWire, GateSubmitWire,
    MobileActionDetailWire, MobileActionKindWire,
    MobileActionPlanErrorCodeWire, MobileActionPlanErrorWire,
    MobileActionStateWire, MobileActionSummaryWire, MobileAttachmentKindWire,
    MobileAttachmentManifestWire, MobileGateInputFieldWire,
    MobileNotificationCardWire, MobileNotificationDetailResponseWire,
    MobileNotificationListRequestWire, MobileNotificationListResponseWire,
    MobileQuestionItemWire, MobileQuestionOptionWire,
    PendingActionIdentityWire, PendingActionPrefixResolutionWire,
    QuestionActionChoiceWire, QuestionActionRequestWire,
    MOBILE_NOTIFICATION_WIRE_SCHEMA_VERSION,
};
pub use pending_actions::{
    cleanup_stale_pending_actions, current_unix_time,
    legacy_telegram_pending_actions_path, mark_pending_action_handled,
    merge_pending_action_transport, pending_action_from_notification,
    pending_action_state_for_notification, pending_action_state_from_store,
    pending_action_store_path, pending_action_transport,
    read_pending_action_store, register_pending_action, remove_pending_action,
    resolve_pending_action_prefix, PendingActionStoreWire,
    PendingActionTransportRequestWire, PendingActionTransportWire,
    PendingActionWire, DEFAULT_PENDING_ACTION_PREFIX_LEN,
    DEFAULT_PENDING_ACTION_STALE_SECONDS,
    PENDING_ACTION_STORE_WIRE_SCHEMA_VERSION,
};
pub use rules::{
    resolve_notification_deliveries, resolve_notification_delivery,
    NotificationDeliveryWire, NotificationRuleMatchWire, NotificationRuleWire,
    NotificationSoundWire,
};
pub use store::{
    append_notification, append_notification_counts,
    append_notification_counts_with_options, append_notification_plus_one,
    append_notification_with_options, apply_notification_state_update,
    apply_notification_state_update_counts, compact_notification_store,
    read_current_notifications_snapshot, read_notifications_snapshot,
    read_notifications_snapshot_with_options, reconcile_notification_rows,
    resolve_notification_payloads, rewrite_notifications,
    rewrite_notifications_counts, upsert_notification,
};
pub use tabs::{
    classify_notification_tabs, tab_key_for, tab_label, DONE_TAB_KEY,
    ERRORS_TAB_KEY, GENERAL_TAB_KEY, HITL_TAB_KEY, MUTED_TAB_KEY,
    SNOOZED_TAB_KEY,
};
pub use wire::{
    notification_activity_at, notification_activity_cursor,
    NotificationAckOutcomeWire, NotificationAckRequestWire,
    NotificationAgentKeyWire, NotificationAppendRequestWire,
    NotificationCompactionOutcomeWire, NotificationCompactionRequestWire,
    NotificationCountsWire, NotificationPlusOneActionWire,
    NotificationPlusOneOutcomeWire, NotificationPlusOneRequestWire,
    NotificationPlusOneWire, NotificationReconcileOutcomeWire,
    NotificationReconcileRequestWire, NotificationStateUpdateWire,
    NotificationStoreSnapshotWire, NotificationStoreStatsWire,
    NotificationTabClassificationWire, NotificationTabWire,
    NotificationUpdateOutcomeWire, NotificationUpsertActionWire,
    NotificationUpsertOutcomeWire, NotificationUpsertRequestWire,
    NotificationWire, UnreadCompletionIndexRowWire, UnreadCompletionIndexWire,
    NOTIFICATION_PLUS_ONE_MAX_ENTRIES, NOTIFICATION_PLUS_ONE_NOTE_MAX_CHARS,
    NOTIFICATION_STORE_WIRE_SCHEMA_VERSION,
    NOTIFICATION_WAIT_CHECKS_PLUS_ONE_MAX_ENTRIES,
    NOTIFICATION_WAIT_CHECKS_SENDER,
};
