//! Lender eligibility: when an on-demand clone may share Git objects.

use super::paths::{
    is_under, normalize_existing, path_is_in_sase_repos, path_is_under_any,
    paths_equal,
};
use super::plan::{
    plan_git_object_sharing, GitObjectSharingPlanRequestWire,
    GIT_OBJECT_SHARING_WIRE_SCHEMA_VERSION,
};
use super::policy_wire::{
    require_policy_schema, GitObjectLenderCandidateWire,
    GitObjectLenderDecisionWire, GitObjectLenderRequestWire,
    GitObjectSharingPolicyError, GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
    LENDER_MODE_NONE, LENDER_MODE_PRIMARY, LENDER_MODE_PROTECTED_STORE,
    LENDER_REASON_ALTERNATE_CHAIN, LENDER_REASON_FOREIGN_ALTERNATES,
    LENDER_REASON_INCOMPLETE_EVIDENCE, LENDER_REASON_INELIGIBLE_ROLE,
    LENDER_REASON_MISSING_LENDER, LENDER_REASON_PRIMARY_WORKSPACE,
    LENDER_REASON_PROTECTED_STORE, LENDER_REASON_REDIRECTED_OBJECT_DIR,
    LENDER_REASON_SASE_REPOS, LENDER_REASON_SELF,
    LENDER_REASON_SHARING_DISABLED, LENDER_REASON_UNKNOWN_ROLE,
    LENDER_REASON_UNTRUSTED_PATH, LENDER_REASON_VERIFIED_PRIMARY,
    LENDER_REASON_WORKSPACE_LOCAL,
};
use std::path::Path;

const PROTECTED_STORE_ROLES: &[&str] = &["github", "research"];
const PRIMARY_LENDER_ROLES: &[&str] = &["linked", "external", "registered"];
const INELIGIBLE_ROLES: &[&str] = &[
    "primary",
    "managed",
    "auto",
    "automatic",
    "hidden",
    "beads",
    "plans",
];

pub fn decide_git_object_lender(
    request: &GitObjectLenderRequestWire,
) -> Result<GitObjectLenderDecisionWire, GitObjectSharingPolicyError> {
    require_policy_schema(request.schema_version)?;
    if request.workspace_num < 0 {
        return Err(GitObjectSharingPolicyError::invalid(
            "workspace_num must be >= 0",
        ));
    }
    if !request.share_git_objects {
        return Ok(none(
            LENDER_REASON_SHARING_DISABLED,
            "host workspace.share_git_objects is off",
        ));
    }
    if request.workspace_num <= 1 {
        return Ok(none(
            LENDER_REASON_PRIMARY_WORKSPACE,
            "sharing requires the actual host workspace number above 1",
        ));
    }
    let role = request.repo_role.trim().to_ascii_lowercase();
    if role.is_empty() || role == "unknown" {
        return Ok(none(
            LENDER_REASON_UNKNOWN_ROLE,
            "on-demand role is unknown",
        ));
    }
    if INELIGIBLE_ROLES.contains(&role.as_str()) {
        return Ok(none(
            LENDER_REASON_INELIGIBLE_ROLE,
            format!("role {role} is not an eligible on-demand clone"),
        ));
    }
    let known = PROTECTED_STORE_ROLES.contains(&role.as_str())
        || PRIMARY_LENDER_ROLES.contains(&role.as_str());
    if !known {
        return Ok(none(
            LENDER_REASON_UNKNOWN_ROLE,
            format!("unsupported on-demand role {role}"),
        ));
    }
    if uses_protected_store(request, &role) {
        return Ok(protected_store());
    }
    verify_primary_lender(request)
}

fn uses_protected_store(
    request: &GitObjectLenderRequestWire,
    role: &str,
) -> bool {
    if PROTECTED_STORE_ROLES.contains(&role) || request.primary_under_sase_repos
    {
        return true;
    }
    if let Some(candidate) = request.candidate.as_ref() {
        lender_in_sase_repos(request, candidate)
    } else {
        false
    }
}

fn verify_primary_lender(
    request: &GitObjectLenderRequestWire,
) -> Result<GitObjectLenderDecisionWire, GitObjectSharingPolicyError> {
    let Some(candidate) = request.candidate.as_ref() else {
        return Ok(none(
            LENDER_REASON_MISSING_LENDER,
            "no candidate primary checkout was observed",
        ));
    };
    let checkout = candidate.checkout_dir.trim();
    if checkout.is_empty() {
        return Ok(none(
            LENDER_REASON_MISSING_LENDER,
            "candidate checkout path is empty",
        ));
    }
    if !request.target_checkout_dir.trim().is_empty()
        && paths_equal(checkout, &request.target_checkout_dir)
    {
        return Ok(none(
            LENDER_REASON_SELF,
            "a checkout cannot borrow from itself",
        ));
    }
    if lender_in_sase_repos(request, candidate) {
        return Ok(none(
            LENDER_REASON_SASE_REPOS,
            "lender is inside a sase/repos subtree",
        ));
    }
    if is_workspace_local(request, checkout) {
        return Ok(none(
            LENDER_REASON_WORKSPACE_LOCAL,
            "workspace-local clones cannot be lenders",
        ));
    }
    if !candidate.trusted
        || (!request.trusted_roots.is_empty()
            && !path_is_under_any(checkout, &request.trusted_roots))
    {
        return Ok(none(
            LENDER_REASON_UNTRUSTED_PATH,
            "lender path is not a trusted top-level managed checkout",
        ));
    }
    if request.trusted_roots.is_empty() {
        return Ok(none(
            LENDER_REASON_INCOMPLETE_EVIDENCE,
            "trusted roots were not observed",
        ));
    }
    if !candidate.checkout_exists || !candidate.object_dir_exists {
        return Ok(none(
            LENDER_REASON_INCOMPLETE_EVIDENCE,
            "candidate checkout or object directory was not observed",
        ));
    }
    if candidate.common_git_dir.trim().is_empty()
        || candidate.object_dir.trim().is_empty()
    {
        return Ok(none(
            LENDER_REASON_INCOMPLETE_EVIDENCE,
            "common Git dir and object dir must both be observed",
        ));
    }
    if redirected_object_dir(candidate) {
        return Ok(none(
            LENDER_REASON_REDIRECTED_OBJECT_DIR,
            "object directory does not match the common Git dir",
        ));
    }
    if !candidate.alternates_observed {
        return Ok(none(
            LENDER_REASON_INCOMPLETE_EVIDENCE,
            "lender alternates were not observed",
        ));
    }
    match classify_lender_alternates(candidate) {
        LenderAlternateClass::Standalone => Ok(primary_lender(candidate)),
        LenderAlternateClass::Foreign => Ok(none(
            LENDER_REASON_FOREIGN_ALTERNATES,
            "lender carries foreign alternates",
        )),
        LenderAlternateClass::Chain => Ok(none(
            LENDER_REASON_ALTERNATE_CHAIN,
            "lender is already an alternate chain",
        )),
        LenderAlternateClass::Broken => Ok(none(
            LENDER_REASON_INCOMPLETE_EVIDENCE,
            "lender alternates could not be classified",
        )),
    }
}

fn lender_in_sase_repos(
    request: &GitObjectLenderRequestWire,
    candidate: &GitObjectLenderCandidateWire,
) -> bool {
    let checkout = candidate.checkout_dir.trim();
    let object_dir = candidate.object_dir.trim();
    path_is_in_sase_repos(checkout)
        || (!object_dir.is_empty() && path_is_in_sase_repos(object_dir))
        || path_is_under_any(checkout, &request.sase_repos_roots)
        || (!object_dir.is_empty()
            && path_is_under_any(object_dir, &request.sase_repos_roots))
}

fn is_workspace_local(
    request: &GitObjectLenderRequestWire,
    checkout: &str,
) -> bool {
    let workspace = request.workspace_root.trim();
    if workspace.is_empty() || !is_under(checkout, workspace) {
        return false;
    }
    let managed = request.managed_checkout_dir.trim();
    if !managed.is_empty() && paths_equal(checkout, managed) {
        return false;
    }
    !paths_equal(checkout, workspace)
}

fn redirected_object_dir(candidate: &GitObjectLenderCandidateWire) -> bool {
    let object_dir = candidate.object_dir.trim();
    let common = candidate.common_git_dir.trim();
    if object_dir.is_empty() || common.is_empty() {
        return true;
    }
    let expected = normalize_existing(common).join("objects");
    let actual = normalize_existing(object_dir);
    expected != actual
}

enum LenderAlternateClass {
    Standalone,
    Foreign,
    Chain,
    Broken,
}

fn classify_lender_alternates(
    candidate: &GitObjectLenderCandidateWire,
) -> LenderAlternateClass {
    let object_dir = candidate.object_dir.trim();
    let checkout = candidate.checkout_dir.trim();
    let alternates_file = if candidate.alternates_file.trim().is_empty() {
        Path::new(object_dir)
            .join("info/alternates")
            .to_string_lossy()
            .into_owned()
    } else {
        candidate.alternates_file.trim().to_string()
    };
    let request = GitObjectSharingPlanRequestWire {
        schema_version: GIT_OBJECT_SHARING_WIRE_SCHEMA_VERSION,
        operation: "classify".to_string(),
        checkout_dir: checkout.to_string(),
        object_dir: object_dir.to_string(),
        alternates_file,
        primary_checkout_dir: checkout.to_string(),
        primary_object_dir: object_dir.to_string(),
        alternates: candidate.alternates.clone(),
        config_enabled: false,
        config_primary_objects: None,
        mutation_context: None,
        checkout_clean: None,
        fresh_claim_status: None,
        fresh_occupant_status: None,
    };
    let Ok(plan) = plan_git_object_sharing(&request) else {
        return LenderAlternateClass::Broken;
    };
    if plan.status == "absent" && plan.alternates.is_empty() {
        return LenderAlternateClass::Standalone;
    }
    if !plan.foreign_alternates.is_empty() && plan.owned_alternates.is_empty() {
        return LenderAlternateClass::Foreign;
    }
    LenderAlternateClass::Chain
}

fn protected_store() -> GitObjectLenderDecisionWire {
    GitObjectLenderDecisionWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        share: true,
        mode: LENDER_MODE_PROTECTED_STORE.to_string(),
        reason: LENDER_REASON_PROTECTED_STORE.to_string(),
        detail:
            "GitHub and primaries nested under sase/repos use a protected store"
                .to_string(),
        lender_checkout_dir: None,
        lender_object_dir: None,
    }
}

fn primary_lender(
    candidate: &GitObjectLenderCandidateWire,
) -> GitObjectLenderDecisionWire {
    GitObjectLenderDecisionWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        share: true,
        mode: LENDER_MODE_PRIMARY.to_string(),
        reason: LENDER_REASON_VERIFIED_PRIMARY.to_string(),
        detail: "verified standalone top-level primary checkout".to_string(),
        lender_checkout_dir: Some(candidate.checkout_dir.trim().to_string()),
        lender_object_dir: Some(candidate.object_dir.trim().to_string()),
    }
}

fn none(
    reason: &str,
    detail: impl Into<String>,
) -> GitObjectLenderDecisionWire {
    GitObjectLenderDecisionWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        share: false,
        mode: LENDER_MODE_NONE.to_string(),
        reason: reason.to_string(),
        detail: detail.into(),
        lender_checkout_dir: None,
        lender_object_dir: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    fn base_request() -> GitObjectLenderRequestWire {
        GitObjectLenderRequestWire {
            schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
            share_git_objects: true,
            workspace_num: 3,
            repo_role: "linked".to_string(),
            target_checkout_dir: "/work/ws3/sase/repos/linked/tools"
                .to_string(),
            workspace_root: "/work/ws3".to_string(),
            managed_checkout_dir: "/work/ws3".to_string(),
            trusted_roots: vec!["/trusted".to_string()],
            sase_repos_roots: vec!["/work/ws3/sase/repos".to_string()],
            primary_under_sase_repos: false,
            candidate: None,
        }
    }

    fn standalone_candidate(root: &Path) -> GitObjectLenderCandidateWire {
        let checkout = root.join("primary");
        let git = checkout.join(".git");
        let objects = git.join("objects");
        fs::create_dir_all(&objects).unwrap();
        GitObjectLenderCandidateWire {
            checkout_dir: checkout.to_string_lossy().into_owned(),
            object_dir: objects.to_string_lossy().into_owned(),
            common_git_dir: git.to_string_lossy().into_owned(),
            alternates_file: objects
                .join("info/alternates")
                .to_string_lossy()
                .into_owned(),
            alternates: Vec::new(),
            alternates_observed: true,
            checkout_exists: true,
            object_dir_exists: true,
            trusted: true,
        }
    }

    #[test]
    fn off_switch_unknown_role_and_workspace_one_refuse() {
        let mut request = base_request();
        request.share_git_objects = false;
        let decision = decide_git_object_lender(&request).unwrap();
        assert!(!decision.share);
        assert_eq!(decision.reason, LENDER_REASON_SHARING_DISABLED);

        request.share_git_objects = true;
        request.workspace_num = 1;
        let decision = decide_git_object_lender(&request).unwrap();
        assert_eq!(decision.reason, LENDER_REASON_PRIMARY_WORKSPACE);

        request.workspace_num = 2;
        request.repo_role = "mystery".to_string();
        let decision = decide_git_object_lender(&request).unwrap();
        assert_eq!(decision.reason, LENDER_REASON_UNKNOWN_ROLE);

        request.repo_role = "auto".to_string();
        let decision = decide_git_object_lender(&request).unwrap();
        assert_eq!(decision.reason, LENDER_REASON_INELIGIBLE_ROLE);
    }

    #[test]
    fn workspace_two_is_not_a_special_clone_signal() {
        let temp = tempdir().unwrap();
        let mut request = base_request();
        request.workspace_num = 2;
        request.trusted_roots =
            vec![temp.path().to_string_lossy().into_owned()];
        request.candidate = Some(standalone_candidate(temp.path()));
        let decision = decide_git_object_lender(&request).unwrap();
        assert!(decision.share);
        assert_eq!(decision.mode, LENDER_MODE_PRIMARY);
        request.workspace_num = 17;
        let other = decide_git_object_lender(&request).unwrap();
        assert_eq!(other.mode, LENDER_MODE_PRIMARY);
    }

    #[test]
    fn github_and_nested_primaries_use_protected_store() {
        let mut request = base_request();
        request.repo_role = "github".to_string();
        let decision = decide_git_object_lender(&request).unwrap();
        assert!(decision.share);
        assert_eq!(decision.mode, LENDER_MODE_PROTECTED_STORE);

        request.repo_role = "linked".to_string();
        request.primary_under_sase_repos = true;
        let nested = decide_git_object_lender(&request).unwrap();
        assert_eq!(nested.mode, LENDER_MODE_PROTECTED_STORE);
    }

    #[cfg(unix)]
    #[test]
    fn symlink_into_sase_repos_is_rejected_as_lender() {
        let temp = tempdir().unwrap();
        let real = temp.path().join("ws/sase/repos/research");
        fs::create_dir_all(real.join(".git/objects")).unwrap();
        let alias = temp.path().join("alias-primary");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        let mut request = base_request();
        request.trusted_roots =
            vec![temp.path().to_string_lossy().into_owned()];
        request.candidate = Some(GitObjectLenderCandidateWire {
            checkout_dir: alias.to_string_lossy().into_owned(),
            object_dir: real
                .join(".git/objects")
                .to_string_lossy()
                .into_owned(),
            common_git_dir: real.join(".git").to_string_lossy().into_owned(),
            alternates_file: String::new(),
            alternates: Vec::new(),
            alternates_observed: true,
            checkout_exists: true,
            object_dir_exists: true,
            trusted: true,
        });
        let decision = decide_git_object_lender(&request).unwrap();
        assert!(decision.share);
        assert_eq!(decision.mode, LENDER_MODE_PROTECTED_STORE);
    }

    #[test]
    fn self_untrusted_local_and_foreign_alternates_are_rejected() {
        let temp = tempdir().unwrap();
        let candidate = standalone_candidate(temp.path());
        let mut request = base_request();
        request.trusted_roots =
            vec![temp.path().to_string_lossy().into_owned()];
        request.target_checkout_dir = candidate.checkout_dir.clone();
        request.candidate = Some(candidate.clone());
        let self_hit = decide_git_object_lender(&request).unwrap();
        assert_eq!(self_hit.reason, LENDER_REASON_SELF);

        request.target_checkout_dir = "/elsewhere".to_string();
        let mut untrusted = candidate.clone();
        untrusted.trusted = false;
        request.candidate = Some(untrusted);
        let untrusted_hit = decide_git_object_lender(&request).unwrap();
        assert_eq!(untrusted_hit.reason, LENDER_REASON_UNTRUSTED_PATH);

        let local_root = temp.path().join("ws3");
        fs::create_dir_all(local_root.join("nested/.git/objects")).unwrap();
        request.workspace_root = local_root.to_string_lossy().into_owned();
        request.managed_checkout_dir =
            local_root.to_string_lossy().into_owned();
        request.trusted_roots = vec![local_root.to_string_lossy().into_owned()];
        request.candidate = Some(GitObjectLenderCandidateWire {
            checkout_dir: local_root
                .join("nested")
                .to_string_lossy()
                .into_owned(),
            object_dir: local_root
                .join("nested/.git/objects")
                .to_string_lossy()
                .into_owned(),
            common_git_dir: local_root
                .join("nested/.git")
                .to_string_lossy()
                .into_owned(),
            alternates_file: String::new(),
            alternates: Vec::new(),
            alternates_observed: true,
            checkout_exists: true,
            object_dir_exists: true,
            trusted: true,
        });
        let local = decide_git_object_lender(&request).unwrap();
        assert_eq!(local.reason, LENDER_REASON_WORKSPACE_LOCAL);

        let mut chain = standalone_candidate(temp.path());
        let foreign = temp.path().join("foreign/objects");
        fs::create_dir_all(&foreign).unwrap();
        chain.alternates = vec![foreign.to_string_lossy().into_owned()];
        request.workspace_root = "/work/ws3".to_string();
        request.managed_checkout_dir = "/work/ws3".to_string();
        request.trusted_roots =
            vec![temp.path().to_string_lossy().into_owned()];
        request.candidate = Some(chain);
        let foreign_hit = decide_git_object_lender(&request).unwrap();
        assert_eq!(foreign_hit.reason, LENDER_REASON_FOREIGN_ALTERNATES);
    }

    #[cfg(unix)]
    #[test]
    fn redirected_object_dir_is_rejected() {
        let temp = tempdir().unwrap();
        let mut candidate = standalone_candidate(temp.path());
        let other = temp.path().join("other-objects");
        fs::create_dir_all(&other).unwrap();
        candidate.object_dir = other.to_string_lossy().into_owned();
        let mut request = base_request();
        request.trusted_roots =
            vec![temp.path().to_string_lossy().into_owned()];
        request.candidate = Some(candidate);
        let decision = decide_git_object_lender(&request).unwrap();
        assert_eq!(decision.reason, LENDER_REASON_REDIRECTED_OBJECT_DIR);
    }
}
