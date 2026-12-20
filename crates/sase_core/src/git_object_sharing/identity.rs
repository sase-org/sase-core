//! Protected-store identity: versioned, path-safe keys from observed facts.

use super::paths::normalize_existing;
use super::policy_wire::{
    require_policy_schema, GitObjectSharingPolicyError,
    GitObjectStoreKeyDecisionWire, GitObjectStoreKeyRequestWire,
    GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION, STORE_IDENTITY_LOCAL,
    STORE_IDENTITY_REMOTE,
};

#[derive(Debug, Clone, PartialEq, Eq)]
struct HostedIdentity {
    host: String,
    owner: String,
    repo: String,
}

pub fn git_object_store_key(
    request: &GitObjectStoreKeyRequestWire,
) -> Result<GitObjectStoreKeyDecisionWire, GitObjectSharingPolicyError> {
    require_policy_schema(request.schema_version)?;
    let user = required_segment(&request.effective_user, "effective_user")?;
    let machine = required_segment(&request.host, "host")?;
    let provider = required_segment(&request.provider, "provider")?;
    let _ = request.workspace_num;

    let urls: Vec<&str> = request
        .remote_urls
        .iter()
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .collect();
    for url in &urls {
        if looks_credential_bearing(url) && hosted_identity(url).is_none() {
            return Err(GitObjectSharingPolicyError::invalid(
                "credential-bearing URL is not a usable store identity",
            ));
        }
    }

    let parsed_from_urls = identities_from_urls(&urls)?;
    let declared = declared_hosted(request)?;
    let local_path = request.local_canonical_path.trim();

    if let Some(hosted) = merge_hosted(parsed_from_urls, declared)? {
        if provider.eq_ignore_ascii_case("local") {
            return Err(GitObjectSharingPolicyError::invalid(
                "local provider cannot key a hosted remote",
            ));
        }
        if !local_path.is_empty() {
            return Err(GitObjectSharingPolicyError::invalid(
                "hosted identity cannot also carry a local canonical path",
            ));
        }
        return Ok(remote_decision(user, machine, provider, hosted));
    }

    if local_path.is_empty() {
        return Err(GitObjectSharingPolicyError::invalid(
            "store identity needs a hosted owner/repo or a canonical local path",
        ));
    }
    if !provider.eq_ignore_ascii_case("local") {
        return Err(GitObjectSharingPolicyError::invalid(
            "canonical local path requires provider local",
        ));
    }
    if looks_like_basename_only(local_path) {
        return Err(GitObjectSharingPolicyError::invalid(
            "local store identity cannot be a basename",
        ));
    }
    let canonical = normalize_existing(local_path);
    let canonical = canonical.to_string_lossy().into_owned();
    if canonical.is_empty() {
        return Err(GitObjectSharingPolicyError::invalid(
            "canonical local path is empty",
        ));
    }
    let encoded = path_safe_segment(&canonical);
    let key = format!("v1/{user}/{machine}/local/{encoded}");
    Ok(GitObjectStoreKeyDecisionWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        key,
        identity_kind: STORE_IDENTITY_LOCAL.to_string(),
        provider: "local".to_string(),
        remote_host: String::new(),
        owner: None,
        repo: None,
        canonical,
        detail: "keyed by canonical local repository path".to_string(),
    })
}

fn remote_decision(
    user: String,
    machine: String,
    provider: String,
    hosted: HostedIdentity,
) -> GitObjectStoreKeyDecisionWire {
    let provider_seg = path_safe_segment(&provider.to_ascii_lowercase());
    let host_seg = path_safe_segment(&hosted.host);
    let owner_seg = path_safe_segment(&hosted.owner);
    let repo_seg = path_safe_segment(&hosted.repo);
    let key = format!(
        "v1/{user}/{machine}/{provider_seg}/{host_seg}/{owner_seg}/{repo_seg}"
    );
    let canonical = format!(
        "{provider_seg}:{}:{}/{}",
        hosted.host, hosted.owner, hosted.repo
    );
    GitObjectStoreKeyDecisionWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        key,
        identity_kind: STORE_IDENTITY_REMOTE.to_string(),
        provider: provider.to_ascii_lowercase(),
        remote_host: hosted.host.clone(),
        owner: Some(hosted.owner.clone()),
        repo: Some(hosted.repo.clone()),
        canonical,
        detail: "keyed by user, host, provider, and normalized remote"
            .to_string(),
    }
}

fn required_segment(
    value: &str,
    field: &str,
) -> Result<String, GitObjectSharingPolicyError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(GitObjectSharingPolicyError::invalid(format!(
            "{field} must be non-empty"
        )));
    }
    Ok(path_safe_segment(trimmed))
}

fn declared_hosted(
    request: &GitObjectStoreKeyRequestWire,
) -> Result<Option<HostedIdentity>, GitObjectSharingPolicyError> {
    let host = request.remote_host.trim();
    let owner = request.owner.trim();
    let repo = request.repo.trim();
    if host.is_empty() && owner.is_empty() && repo.is_empty() {
        return Ok(None);
    }
    if host.is_empty() || owner.is_empty() || repo.is_empty() {
        return Err(GitObjectSharingPolicyError::invalid(
            "remote host, owner, and repo must be supplied together",
        ));
    }
    identity_from_parts(host, owner, repo).map(Some)
}

fn merge_hosted(
    from_urls: Option<HostedIdentity>,
    declared: Option<HostedIdentity>,
) -> Result<Option<HostedIdentity>, GitObjectSharingPolicyError> {
    match (from_urls, declared) {
        (None, None) => Ok(None),
        (Some(value), None) | (None, Some(value)) => Ok(Some(value)),
        (Some(left), Some(right)) if left == right => Ok(Some(left)),
        (Some(_), Some(_)) => Err(GitObjectSharingPolicyError::invalid(
            "declared remote identity does not match normalized URLs",
        )),
    }
}

fn identities_from_urls(
    urls: &[&str],
) -> Result<Option<HostedIdentity>, GitObjectSharingPolicyError> {
    let mut found: Option<HostedIdentity> = None;
    for url in urls {
        if is_file_url(url) || looks_like_local_path(url) {
            if found.is_some() {
                return Err(GitObjectSharingPolicyError::invalid(
                    "hosted remotes cannot mix with local paths",
                ));
            }
            continue;
        }
        let identity = hosted_identity(url).ok_or_else(|| {
            GitObjectSharingPolicyError::invalid(format!(
                "remote URL is not a usable hosted identity: {url}"
            ))
        })?;
        match &found {
            None => found = Some(identity),
            Some(existing) if existing == &identity => {}
            Some(_) => {
                return Err(GitObjectSharingPolicyError::invalid(
                    "remote URLs do not converge on one hosted identity",
                ));
            }
        }
    }
    Ok(found)
}

fn identity_from_parts(
    host: &str,
    owner: &str,
    repo: &str,
) -> Result<HostedIdentity, GitObjectSharingPolicyError> {
    let host = normalize_host(host).ok_or_else(|| {
        GitObjectSharingPolicyError::invalid("remote host is empty")
    })?;
    let owner = normalize_component(owner).ok_or_else(|| {
        GitObjectSharingPolicyError::invalid("owner is not a usable component")
    })?;
    let repo =
        normalize_component(strip_git_suffix(repo)).ok_or_else(|| {
            GitObjectSharingPolicyError::invalid(
                "repo is not a usable component",
            )
        })?;
    Ok(HostedIdentity { host, owner, repo })
}

fn hosted_identity(value: &str) -> Option<HostedIdentity> {
    let raw = value.trim();
    if raw.is_empty() || is_file_url(raw) {
        return None;
    }
    let (host, path) = if let Some(rest) = strip_scheme(raw, "https://")
        .or_else(|| strip_scheme(raw, "http://"))
        .or_else(|| strip_scheme(raw, "ssh://"))
        .or_else(|| strip_scheme(raw, "git://"))
    {
        split_url_host_path(rest)?
    } else {
        split_scp_like(raw)?
    };
    let host = normalize_host(&host)?;
    let (owner, repo) = split_owner_repo(&path)?;
    Some(HostedIdentity {
        host,
        owner: owner.to_ascii_lowercase(),
        repo: repo.to_ascii_lowercase(),
    })
}

fn strip_scheme<'a>(value: &'a str, scheme: &str) -> Option<&'a str> {
    if value.len() < scheme.len() {
        return None;
    }
    let (head, tail) = value.split_at(scheme.len());
    if head.eq_ignore_ascii_case(scheme) {
        Some(tail)
    } else {
        None
    }
}

fn split_url_host_path(value: &str) -> Option<(String, String)> {
    let (authority, path) = value.split_once('/')?;
    let authority = strip_userinfo(authority);
    if authority.is_empty() || path.trim().is_empty() {
        return None;
    }
    Some((authority.to_string(), path.to_string()))
}

fn split_scp_like(value: &str) -> Option<(String, String)> {
    if value.contains("://") {
        return None;
    }
    let colon = value.find(':')?;
    let slash = value.find('/');
    if slash.is_some_and(|index| index < colon) {
        return None;
    }
    let host_part = &value[..colon];
    let path_part = value.get(colon + 1..)?;
    if path_part.is_empty() || path_part.starts_with('/') {
        return None;
    }
    let host = strip_userinfo(host_part);
    if host.is_empty() {
        return None;
    }
    Some((host.to_string(), path_part.to_string()))
}

fn strip_userinfo(authority: &str) -> &str {
    authority.rsplit('@').next().unwrap_or(authority)
}

fn normalize_host(value: &str) -> Option<String> {
    let trimmed = value.trim().trim_matches(['[', ']']);
    if trimmed.is_empty() {
        return None;
    }
    let (name, port) = split_host_port(trimmed);
    let name = name.trim().trim_matches(['[', ']']).to_ascii_lowercase();
    if name.is_empty() {
        return None;
    }
    match port {
        Some(port) if !matches!(port, 22 | 80 | 443) => {
            Some(format!("{name}:{port}"))
        }
        _ => Some(name),
    }
}

fn split_host_port(value: &str) -> (&str, Option<u16>) {
    if let Some(stripped) = value.strip_prefix('[') {
        if let Some((host, rest)) = stripped.split_once(']') {
            let port = rest
                .strip_prefix(':')
                .and_then(|port| port.parse::<u16>().ok());
            return (host, port);
        }
    }
    if let Some((host, port)) = value.rsplit_once(':') {
        if let Ok(port) = port.parse::<u16>() {
            return (host, Some(port));
        }
    }
    (value, None)
}

fn split_owner_repo(value: &str) -> Option<(String, String)> {
    let path = value.trim().trim_matches('/');
    if path.is_empty() || path.starts_with('.') || path.contains('\\') {
        return None;
    }
    let parts: Vec<&str> =
        path.split('/').filter(|part| !part.is_empty()).collect();
    if parts.len() != 2 {
        return None;
    }
    let owner = normalize_component(parts[0])?;
    let repo = normalize_component(strip_git_suffix(parts[1]))?;
    Some((owner, repo))
}

fn normalize_component(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains(':')
        || trimmed.contains('\0')
        || trimmed.chars().any(char::is_whitespace)
    {
        return None;
    }
    Some(trimmed.to_ascii_lowercase())
}

fn strip_git_suffix(value: &str) -> &str {
    if let Some(prefix) = value.get(..value.len().saturating_sub(4)) {
        if value
            .get(value.len().saturating_sub(4)..)
            .is_some_and(|suffix| suffix.eq_ignore_ascii_case(".git"))
        {
            return prefix;
        }
    }
    value
}

fn is_file_url(value: &str) -> bool {
    strip_scheme(value, "file://").is_some()
}

fn looks_like_local_path(value: &str) -> bool {
    value.starts_with('/')
        || value.starts_with("./")
        || value.starts_with("../")
        || value.starts_with('~')
}

fn looks_like_basename_only(value: &str) -> bool {
    let trimmed = value.trim().trim_end_matches('/');
    !trimmed.is_empty()
        && !trimmed.contains('/')
        && !trimmed.contains('\\')
        && !trimmed.starts_with('.')
}

fn looks_credential_bearing(value: &str) -> bool {
    if let Some(rest) = strip_scheme(value, "https://")
        .or_else(|| strip_scheme(value, "http://"))
        .or_else(|| strip_scheme(value, "ssh://"))
    {
        if let Some((authority, _)) = rest.split_once('/') {
            return authority.contains('@') && authority.contains(':');
        }
    }
    false
}

fn path_safe_segment(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'.' | b'_' | b'-' => {
                out.push(byte as char);
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::git_object_sharing::GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION;

    fn request(provider: &str, urls: &[&str]) -> GitObjectStoreKeyRequestWire {
        GitObjectStoreKeyRequestWire {
            schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
            effective_user: "bryan".to_string(),
            host: "apollo".to_string(),
            provider: provider.to_string(),
            remote_urls: urls.iter().map(|value| value.to_string()).collect(),
            remote_host: String::new(),
            owner: String::new(),
            repo: String::new(),
            local_canonical_path: String::new(),
            workspace_num: None,
        }
    }

    #[test]
    fn equivalent_transports_converge() {
        let urls = [
            "git@github.com:Sase-Org/Sase-Core.git",
            "ssh://git@github.com/sase-org/sase-core.git",
            "https://github.com/sase-org/sase-core",
            "https://github.com/sase-org/sase-core.git",
            "https://user:token@github.com/sase-org/sase-core.git",
        ];
        let keys: Vec<String> = urls
            .iter()
            .map(|url| {
                git_object_store_key(&request("github", &[url]))
                    .unwrap()
                    .key
            })
            .collect();
        for key in &keys {
            assert_eq!(key, &keys[0]);
            assert!(!key.contains("token"));
            assert!(!key.contains("user"));
            assert!(!key.contains("%40"));
        }
    }

    #[test]
    fn enterprise_host_stays_distinct() {
        let public = git_object_store_key(&request(
            "github",
            &["git@github.com:acme/tools.git"],
        ))
        .unwrap();
        let enterprise = git_object_store_key(&request(
            "github",
            &["git@github.example.com:acme/tools.git"],
        ))
        .unwrap();
        assert_ne!(public.key, enterprise.key);
        assert!(enterprise.key.contains("github.example.com"));
    }

    #[test]
    fn workspace_number_is_ignored() {
        let mut left = request("github", &["git@github.com:acme/tools.git"]);
        left.workspace_num = Some(2);
        let mut right = left.clone();
        right.workspace_num = Some(99);
        assert_eq!(
            git_object_store_key(&left).unwrap().key,
            git_object_store_key(&right).unwrap().key
        );
    }

    #[test]
    fn basename_and_credentials_are_rejected_as_identity() {
        let err = git_object_store_key(&request("github", &["repo.git"]))
            .unwrap_err();
        assert!(err.to_string().contains("usable hosted identity"));
        let mut local = request("local", &[]);
        local.local_canonical_path = "repo.git".to_string();
        let err = git_object_store_key(&local).unwrap_err();
        assert!(err.to_string().contains("basename"));
    }

    #[test]
    fn distinct_users_and_hosts_do_not_collide() {
        let mut other = request("github", &["git@github.com:acme/tools.git"]);
        other.effective_user = "other".to_string();
        let base = git_object_store_key(&request(
            "github",
            &["git@github.com:acme/tools.git"],
        ))
        .unwrap();
        assert_ne!(base.key, git_object_store_key(&other).unwrap().key);
        other.effective_user = "bryan".to_string();
        other.host = "athena".to_string();
        assert_ne!(base.key, git_object_store_key(&other).unwrap().key);
    }
}
