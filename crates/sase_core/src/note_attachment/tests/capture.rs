//! Prompt-capture decision tests: every rule, precedence, and missing facts.

use crate::note_attachment::{
    prompt_capture_audience_decision, AttachmentAudienceCheckoutWire,
    AttachmentRemoteVisibilityWire, PromptCaptureAudienceFactsWire,
    PromptCaptureAudienceRuleWire,
};

const PUBLIC: AttachmentRemoteVisibilityWire =
    AttachmentRemoteVisibilityWire::Public;
const PRIVATE: AttachmentRemoteVisibilityWire =
    AttachmentRemoteVisibilityWire::Private;
const UNKNOWN: AttachmentRemoteVisibilityWire =
    AttachmentRemoteVisibilityWire::Unknown;

/// Bytes that are already public, aimed at a public sidecar.
fn public_facts() -> PromptCaptureAudienceFactsWire {
    PromptCaptureAudienceFactsWire {
        destination_visibility: PUBLIC,
        path: Some("/work/repo/README.md".to_string()),
        home: "/home/user".to_string(),
        sase_home: "/home/user/.sase".to_string(),
        extra_sensitive_patterns: Vec::new(),
        checkout: Some(AttachmentAudienceCheckoutWire {
            root: "/work/repo".to_string(),
            remote_visibility: PUBLIC,
            ignored: false,
            tracked_identical_to_remote: true,
        }),
    }
}

fn assert_rule(
    facts: &PromptCaptureAudienceFactsWire,
    publishable: bool,
    rule: PromptCaptureAudienceRuleWire,
) {
    let decision = prompt_capture_audience_decision(facts);
    assert_eq!(decision.rule, rule, "{facts:?}");
    assert_eq!(decision.publishable, publishable, "{facts:?}");
}

#[test]
fn public_evidence_publishes_to_any_destination() {
    for destination in [PUBLIC, UNKNOWN] {
        let mut facts = public_facts();
        facts.destination_visibility = destination;
        assert_rule(
            &facts,
            true,
            PromptCaptureAudienceRuleWire::PublicEvidence,
        );
    }
}

#[test]
fn private_destination_wins_over_every_other_rule() {
    let mut facts = public_facts();
    facts.destination_visibility = PRIVATE;
    facts.path = Some("/home/user/.ssh/id_ed25519".to_string());
    facts.checkout = None;
    assert_rule(
        &facts,
        true,
        PromptCaptureAudienceRuleWire::DestinationPrivate,
    );
    assert_rule(
        &PromptCaptureAudienceFactsWire {
            destination_visibility: PRIVATE,
            ..Default::default()
        },
        true,
        PromptCaptureAudienceRuleWire::DestinationPrivate,
    );
}

#[test]
fn sensitive_paths_withhold_even_with_public_evidence() {
    for path in [
        "/home/user/.ssh/config",
        "/work/repo/.env",
        "/work/repo/tests/server.pem",
        "/home/user/.sase/telegram_bot_token",
    ] {
        let mut facts = public_facts();
        facts.path = Some(path.to_string());
        assert_rule(
            &facts,
            false,
            PromptCaptureAudienceRuleWire::SensitivePath,
        );
    }
    let mut facts = public_facts();
    facts.path = Some("/work/repo/diary.txt".to_string());
    facts.extra_sensitive_patterns = vec!["diary*".to_string()];
    assert_rule(&facts, false, PromptCaptureAudienceRuleWire::SensitivePath);
}

#[test]
fn missing_ignored_or_changed_source_has_no_public_evidence() {
    for destination in [PUBLIC, UNKNOWN] {
        let mut outside = public_facts();
        outside.destination_visibility = destination;
        outside.checkout = None;

        let mut ignored = public_facts();
        ignored.destination_visibility = destination;
        ignored.checkout.as_mut().unwrap().ignored = true;

        let mut changed = public_facts();
        changed.destination_visibility = destination;
        changed
            .checkout
            .as_mut()
            .unwrap()
            .tracked_identical_to_remote = false;

        for facts in [outside, ignored, changed] {
            assert_rule(
                &facts,
                false,
                PromptCaptureAudienceRuleWire::NoPublicEvidence,
            );
        }
    }
}

#[test]
fn identical_bytes_from_an_unverified_source_withhold() {
    for source in [PRIVATE, UNKNOWN] {
        let mut facts = public_facts();
        facts.checkout.as_mut().unwrap().remote_visibility = source;
        assert_rule(
            &facts,
            false,
            PromptCaptureAudienceRuleWire::SourceNotPublic,
        );
    }
}

#[test]
fn facts_that_prevent_the_sensitive_check_withhold() {
    for blank in ["", "  "] {
        let mut no_path = public_facts();
        no_path.path = Some(blank.to_string());
        let mut no_home = public_facts();
        no_home.home = blank.to_string();
        let mut no_sase_home = public_facts();
        no_sase_home.sase_home = blank.to_string();
        for facts in [no_path, no_home, no_sase_home] {
            assert_rule(
                &facts,
                false,
                PromptCaptureAudienceRuleWire::NoPublicEvidence,
            );
        }
    }
    let mut facts = public_facts();
    facts.path = None;
    assert_rule(
        &facts,
        false,
        PromptCaptureAudienceRuleWire::NoPublicEvidence,
    );
}

#[test]
fn an_empty_payload_withholds() {
    let facts: PromptCaptureAudienceFactsWire =
        serde_json::from_str("{}").unwrap();
    assert_rule(
        &facts,
        false,
        PromptCaptureAudienceRuleWire::NoPublicEvidence,
    );
    // A checkout that omits its facts proves nothing either.
    let facts: PromptCaptureAudienceFactsWire = serde_json::from_str(
        r#"{"path": "/w/a", "home": "/h", "sase_home": "/h/.sase",
            "checkout": {"root": "/w"}}"#,
    )
    .unwrap();
    assert_rule(
        &facts,
        false,
        PromptCaptureAudienceRuleWire::NoPublicEvidence,
    );
}

#[test]
fn reasons_never_carry_a_path_or_pattern() {
    let mut facts = public_facts();
    facts.path = Some("/home/user/private/diary.txt".to_string());
    facts.extra_sensitive_patterns = vec!["diary*".to_string()];
    let sensitive = prompt_capture_audience_decision(&facts);
    assert_eq!(sensitive.reason, "sensitive path");
    facts.extra_sensitive_patterns.clear();
    facts.checkout = None;
    let missing = prompt_capture_audience_decision(&facts);
    assert_eq!(missing.reason, "no public evidence");
}
