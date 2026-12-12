//! Ordered prompt-capture audience decision
//! (`prompt_capture_audience_decision`).
//!
//! A launch copies each referenced local file into a workspace pool. This
//! table says whether those pooled bytes may enter the agents sidecar. It is
//! deliberately narrower than [`super::attachment_audience_decision`]: only a
//! verified private destination, or bytes that are already public, publish.
//! Python gathers facts; core decides so every frontend agrees. Missing or
//! unknown facts withhold. Reasons stay generic: they never carry a path, a
//! pattern, or a value.

use serde::{Deserialize, Serialize};

use super::audience::{
    AttachmentAudienceCheckoutWire, AttachmentRemoteVisibilityWire,
};
use super::manifest::attachment_sensitive_path_reason;
use super::zones::is_sase_secret_file;

/// Facts Python gathers for one pooled prompt capture.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PromptCaptureAudienceFactsWire {
    /// Probed visibility of the sidecar remote, never the configured one.
    #[serde(default)]
    pub destination_visibility: AttachmentRemoteVisibilityWire,
    /// Resolved absolute source path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default)]
    pub home: String,
    #[serde(default)]
    pub sase_home: String,
    #[serde(default)]
    pub extra_sensitive_patterns: Vec<String>,
    /// Git facts for the captured bytes, when they came from a checkout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<AttachmentAudienceCheckoutWire>,
}

/// First-match rule that produced the outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PromptCaptureAudienceRuleWire {
    DestinationPrivate,
    SensitivePath,
    NoPublicEvidence,
    SourceNotPublic,
    PublicEvidence,
}

/// Decision returned to Python.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromptCaptureAudienceDecisionWire {
    pub publishable: bool,
    pub rule: PromptCaptureAudienceRuleWire,
    pub reason: String,
}

fn decide(
    publishable: bool,
    rule: PromptCaptureAudienceRuleWire,
    reason: &str,
) -> PromptCaptureAudienceDecisionWire {
    PromptCaptureAudienceDecisionWire {
        publishable,
        rule,
        reason: reason.to_string(),
    }
}

/// The facts needed to run the sensitive-path check, when all are present.
fn checkable_path(facts: &PromptCaptureAudienceFactsWire) -> Option<&str> {
    if facts.home.trim().is_empty() || facts.sase_home.trim().is_empty() {
        return None;
    }
    facts.path.as_deref().filter(|path| !path.trim().is_empty())
}

/// Decide whether pooled prompt-capture bytes may enter the agents sidecar.
///
/// First match wins. The secret scan is a separate, additional requirement
/// for text and is not part of this table.
pub fn prompt_capture_audience_decision(
    facts: &PromptCaptureAudienceFactsWire,
) -> PromptCaptureAudienceDecisionWire {
    if facts.destination_visibility == AttachmentRemoteVisibilityWire::Private {
        return decide(
            true,
            PromptCaptureAudienceRuleWire::DestinationPrivate,
            "destination is verified private",
        );
    }

    // A path that cannot be checked for sensitivity is missing evidence.
    let Some(path) = checkable_path(facts) else {
        return decide(
            false,
            PromptCaptureAudienceRuleWire::NoPublicEvidence,
            "no public evidence",
        );
    };
    if attachment_sensitive_path_reason(
        path,
        &facts.home,
        &facts.extra_sensitive_patterns,
    )
    .is_some()
        || is_sase_secret_file(path, &facts.sase_home)
    {
        return decide(
            false,
            PromptCaptureAudienceRuleWire::SensitivePath,
            "sensitive path",
        );
    }

    let Some(checkout) = facts.checkout.as_ref().filter(|checkout| {
        checkout.tracked_identical_to_remote && !checkout.ignored
    }) else {
        return decide(
            false,
            PromptCaptureAudienceRuleWire::NoPublicEvidence,
            "no public evidence",
        );
    };
    if checkout.remote_visibility != AttachmentRemoteVisibilityWire::Public {
        return decide(
            false,
            PromptCaptureAudienceRuleWire::SourceNotPublic,
            "source repository is not verified public",
        );
    }

    decide(
        true,
        PromptCaptureAudienceRuleWire::PublicEvidence,
        "already public",
    )
}
