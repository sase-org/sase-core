//! Trusted-host task-image import decision: allow/deny matrix.
//!
//! The generic [`crate::note_attachment::attachment_audience_decision`]
//! table is untouched: ordinary stdin and vault media still fail private
//! there, and an agent cannot widen. This table only ever publishes a
//! verified task image for the trusted host with owner authorization.

use crate::note_attachment::{
    task_image_import_audience_decision, AttachmentClassWire,
    AttachmentScanHitKindWire, AttachmentScanHitWire,
    AttachmentScanOutcomeWire, AttachmentScanWire, TaskImageImportCallerWire,
    TaskImageImportDecisionWire, TaskImageImportDestinationWire,
    TaskImageImportFactsWire, TaskImageImportOutcomeWire,
    TaskImageImportRuleWire, ATTACHMENT_SCANNER_RULES_VERSION,
};

fn base_facts() -> TaskImageImportFactsWire {
    TaskImageImportFactsWire {
        caller: TaskImageImportCallerWire::Host,
        destination: TaskImageImportDestinationWire::Public,
        owner_authorized: true,
        writer: "bbugyi200.athena.bob-dispatch".to_string(),
        path: Some("/tmp/bob-task/shot.png".to_string()),
        home: "/home/bryan".to_string(),
        sase_home: "/home/bryan/.sase".to_string(),
        extra_sensitive_patterns: Vec::new(),
        size_bytes: 188416,
        public_max_bytes: 25 * 1024 * 1024,
        class: AttachmentClassWire::Image,
        image_probed: true,
        descriptor_valid: true,
        // Readable binary image bytes skip the text scanner; that skip is
        // normal and must not refuse.
        scan: Some(AttachmentScanWire {
            outcome: AttachmentScanOutcomeWire::Skipped,
            hit: None,
            bytes_scanned: 188416,
            rules_version: ATTACHMENT_SCANNER_RULES_VERSION,
        }),
        unreadable: false,
    }
}

fn decide(facts: &TaskImageImportFactsWire) -> TaskImageImportDecisionWire {
    task_image_import_audience_decision(facts)
}

#[test]
fn approved_public_import_publishes() {
    let decision = decide(&base_facts());
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Public);
    assert_eq!(decision.rule, TaskImageImportRuleWire::ApprovedPublicImport);
    assert_eq!(
        decision.rule.as_str(),
        "task_image_import_approved_public_import"
    );
}

#[test]
fn agent_caller_refuses() {
    let mut facts = base_facts();
    facts.caller = TaskImageImportCallerWire::Agent;
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
    assert_eq!(decision.rule, TaskImageImportRuleWire::AgentCaller);
}

#[test]
fn unknown_destination_refuses() {
    let mut facts = base_facts();
    facts.destination = TaskImageImportDestinationWire::Unknown;
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
    assert_eq!(decision.rule, TaskImageImportRuleWire::UnknownDestination);
}

#[test]
fn missing_writer_refuses() {
    for writer in ["", "   "] {
        let mut facts = base_facts();
        facts.writer = writer.to_string();
        let decision = decide(&facts);
        assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
        assert_eq!(decision.rule, TaskImageImportRuleWire::MissingWriter);
    }
}

#[test]
fn missing_authorization_refuses() {
    let mut facts = base_facts();
    facts.owner_authorized = false;
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
    assert_eq!(decision.rule, TaskImageImportRuleWire::MissingAuthorization);
}

#[test]
fn sensitive_path_refuses() {
    let mut facts = base_facts();
    facts.path = Some("/home/bryan/.ssh/id_ed25519".to_string());
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
    assert_eq!(decision.rule, TaskImageImportRuleWire::SensitivePath);
    assert!(!decision.reason.contains(".ssh"));

    facts.path = Some("/home/bryan/.sase/telegram_bot_token".to_string());
    let decision = decide(&facts);
    assert_eq!(decision.rule, TaskImageImportRuleWire::SensitivePath);
}

#[test]
fn scan_hit_refuses() {
    let mut facts = base_facts();
    facts.scan = Some(AttachmentScanWire {
        outcome: AttachmentScanOutcomeWire::Hit,
        hit: Some(AttachmentScanHitWire {
            kind: AttachmentScanHitKindWire::CredentialPattern,
            rule_id: "github-token".to_string(),
            line: 1,
        }),
        bytes_scanned: 100,
        rules_version: ATTACHMENT_SCANNER_RULES_VERSION,
    });
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
    assert_eq!(decision.rule, TaskImageImportRuleWire::ScanHit);
}

#[test]
fn unreadable_object_refuses_despite_binary_skip() {
    // A scanner `skipped` on readable binary bytes is normal (see the
    // approved case above). An object that could not be read refuses.
    let mut facts = base_facts();
    facts.unreadable = true;
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
    assert_eq!(decision.rule, TaskImageImportRuleWire::UnreadableObject);
}

#[test]
fn failed_descriptor_validation_refuses() {
    let mut facts = base_facts();
    facts.descriptor_valid = false;
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
    assert_eq!(decision.rule, TaskImageImportRuleWire::InvalidImage);
}

#[test]
fn extension_alone_never_proves_an_image() {
    // Same `.png` name, but the bytes were never probed as an image.
    let mut facts = base_facts();
    facts.image_probed = false;
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
    assert_eq!(decision.rule, TaskImageImportRuleWire::InvalidImage);

    // Probed, but the probed class is not an image.
    let mut facts = base_facts();
    facts.class = AttachmentClassWire::Text;
    facts.scan = Some(AttachmentScanWire {
        outcome: AttachmentScanOutcomeWire::Clean,
        hit: None,
        bytes_scanned: 1024,
        rules_version: ATTACHMENT_SCANNER_RULES_VERSION,
    });
    let decision = decide(&facts);
    assert_eq!(decision.rule, TaskImageImportRuleWire::NonImageMedia);
}

#[test]
fn over_cap_public_bytes_refuse() {
    let mut facts = base_facts();
    facts.size_bytes = 26 * 1024 * 1024;
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Refuse);
    assert_eq!(decision.rule, TaskImageImportRuleWire::OverCap);
}

#[test]
fn private_destination_uses_private_storage_only() {
    let mut facts = base_facts();
    facts.destination = TaskImageImportDestinationWire::Private;
    let decision = decide(&facts);
    assert_eq!(decision.outcome, TaskImageImportOutcomeWire::Private);
    assert_eq!(decision.rule, TaskImageImportRuleWire::PrivateDestination);
}

#[test]
fn reasons_never_carry_a_path_or_value() {
    let mut facts = base_facts();
    facts.path = Some("/home/bryan/.ssh/id_ed25519".to_string());
    let decision = decide(&facts);
    assert_eq!(decision.reason, "sensitive path");
}
