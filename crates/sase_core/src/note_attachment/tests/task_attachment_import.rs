//! First-match policy for task-mirror imports.

use crate::note_attachment::{
    task_attachment_import_audience_decision as decide,
    AttachmentClassWire as Class, AttachmentScanOutcomeWire as Scan,
    AttachmentScanWire, TaskAttachmentImportCallerWire as Caller,
    TaskAttachmentImportDestinationWire as Destination,
    TaskAttachmentImportFactsWire as Facts,
    TaskAttachmentImportOutcomeWire as Outcome,
    TaskAttachmentImportPurposeWire as Purpose,
    TaskAttachmentImportRuleWire as Rule, ATTACHMENT_SCANNER_RULES_VERSION,
};

fn scan(outcome: Scan) -> AttachmentScanWire {
    AttachmentScanWire {
        outcome,
        hit: None,
        bytes_scanned: 100,
        rules_version: ATTACHMENT_SCANNER_RULES_VERSION,
    }
}

fn verified() -> Facts {
    Facts {
        caller: Caller::Agent,
        purpose: Purpose::TaskMirror,
        destination: Destination::Public,
        owner_authorized: true,
        writer: "dispatch".into(),
        home: "/home/user".into(),
        sase_home: "/home/user/.sase".into(),
        size_bytes: 100,
        public_max_bytes: 100,
        class: Class::Video,
        mime_type: "video/mp4".into(),
        content_verified: true,
        descriptor_valid: true,
        scan: Some(scan(Scan::Skipped)),
        ..Facts::default()
    }
}

fn check(facts: &Facts, outcome: Outcome, rule: Rule) {
    let decision = decide(facts);
    assert_eq!(decision.rule, rule);
    assert_eq!(decision.outcome, outcome);
    assert_eq!(
        rule.as_str(),
        format!(
            "task_attachment_import_{}",
            serde_json::to_value(rule).unwrap().as_str().unwrap()
        )
    );
}

#[test]
fn first_refusal_wins_until_all_public_requirements_are_met() {
    // Repair one fact at a time. Every lower-priority failure remains.
    let mut facts = Facts {
        purpose: Purpose::Unknown,
        destination: Destination::Unknown,
        writer: "   ".into(),
        owner_authorized: false,
        path: Some("/home/user/.ssh/key".into()),
        scan: Some(scan(Scan::Hit)),
        unreadable: true,
        descriptor_valid: false,
        class: Class::Binary,
        content_verified: false,
        public_max_bytes: 99,
        ..verified()
    };
    check(&facts, Outcome::Refuse, Rule::UnknownPurpose);
    facts.purpose = Purpose::TaskMirror;
    check(&facts, Outcome::Refuse, Rule::UnknownDestination);
    facts.destination = Destination::Public;
    check(&facts, Outcome::Refuse, Rule::MissingWriter);
    facts.writer = "dispatch".into();
    check(&facts, Outcome::Refuse, Rule::MissingAuthorization);
    facts.owner_authorized = true;
    check(&facts, Outcome::Refuse, Rule::SensitivePath);
    facts.path = None;
    check(&facts, Outcome::Refuse, Rule::ScanHit);
    facts.scan = None;
    check(&facts, Outcome::Refuse, Rule::UnreadableObject);
    facts.unreadable = false;
    check(&facts, Outcome::Refuse, Rule::InvalidDescriptor);
    facts.descriptor_valid = true;
    check(&facts, Outcome::Refuse, Rule::UnsupportedMedia);
    facts.class = Class::Text;
    facts.mime_type = "text/plain".into();
    check(&facts, Outcome::Refuse, Rule::UnverifiedContent);
    facts.content_verified = true;
    check(&facts, Outcome::Refuse, Rule::CleanScanRequired);
    facts.scan = Some(scan(Scan::Clean));
    check(&facts, Outcome::Refuse, Rule::OverCap);
    facts.public_max_bytes = facts.size_bytes;
    check(&facts, Outcome::Public, Rule::ApprovedPublicMirrorImport);
}

#[test]
fn authorization_and_caps_follow_caller_and_destination() {
    for caller in [Caller::Agent, Caller::Host] {
        let mut facts = Facts {
            caller,
            ..verified()
        };
        check(&facts, Outcome::Public, Rule::ApprovedPublicMirrorImport);
        facts.owner_authorized = false;
        check(&facts, Outcome::Refuse, Rule::MissingAuthorization);
        facts.destination = Destination::Private;
        facts.public_max_bytes = 0;
        if caller == Caller::Host {
            check(&facts, Outcome::Refuse, Rule::MissingAuthorization);
            facts.owner_authorized = true;
        }
        check(&facts, Outcome::Private, Rule::PrivateDestination);
        facts.purpose = Purpose::Unknown;
        check(&facts, Outcome::Refuse, Rule::UnknownPurpose);
    }
}

#[test]
fn only_verified_mirror_media_are_admitted() {
    for (class, mime) in [
        (Class::Image, "image/heic"),
        (Class::Video, "video/mp4"),
        (Class::Audio, "audio/mpeg"),
        (Class::Pdf, "application/pdf"),
    ] {
        let mut facts = Facts {
            class,
            mime_type: mime.into(),
            ..verified()
        };
        check(&facts, Outcome::Public, Rule::ApprovedPublicMirrorImport);
        facts.scan = None;
        check(&facts, Outcome::Public, Rule::ApprovedPublicMirrorImport);
        facts.content_verified = false;
        check(&facts, Outcome::Refuse, Rule::UnverifiedContent);
    }
    for class in [Class::Archive, Class::Binary] {
        check(
            &Facts {
                class,
                ..verified()
            },
            Outcome::Refuse,
            Rule::UnsupportedMedia,
        );
    }
}

#[test]
fn text_and_svg_require_clean_scans_even_in_private() {
    for (class, mime) in [
        (Class::Text, "text/markdown"),
        (Class::Image, "image/svg+xml"),
        (Class::Image, "IMAGE/SVG+XML"),
        (Class::Image, ""),
    ] {
        let mut facts = Facts {
            class,
            mime_type: mime.into(),
            ..verified()
        };
        for destination in [Destination::Public, Destination::Private] {
            facts.destination = destination;
            facts.scan = None;
            check(&facts, Outcome::Refuse, Rule::CleanScanRequired);
            facts.scan = Some(scan(Scan::Skipped));
            check(&facts, Outcome::Refuse, Rule::CleanScanRequired);
            facts.scan = Some(scan(Scan::Hit));
            check(&facts, Outcome::Refuse, Rule::ScanHit);
            facts.scan = Some(scan(Scan::Clean));
            if destination == Destination::Public {
                check(
                    &facts,
                    Outcome::Public,
                    Rule::ApprovedPublicMirrorImport,
                );
            } else {
                check(&facts, Outcome::Private, Rule::PrivateDestination);
            }
        }
    }
}

#[test]
fn sensitive_reasons_hide_paths_patterns_and_values() {
    for path in [
        "/home/user/.ssh/key",
        "/home/user/.sase/telegram_bot_token",
        "/media/personal.clip",
    ] {
        let facts = Facts {
            path: Some(path.into()),
            extra_sensitive_patterns: vec!["*.clip".into()],
            destination: Destination::Private,
            ..verified()
        };
        check(&facts, Outcome::Refuse, Rule::SensitivePath);
        assert_eq!(decide(&facts).reason, "sensitive path");
    }
}
