//! Protected-store identity: versioned, path-safe keys from observed facts.

use std::path::Path;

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
    let user = component(&request.effective_user, "effective_user")?;
    let machine = component(&request.host, "host")?;
    let provider =
        component(&request.provider, "provider")?.to_ascii_lowercase();

    // Check every observation against the same kind of identity, even when
    // the first URL is local or the only hosted evidence is a declaration.
    let mut hosted = declared_hosted(request)?;
    if provider == "local" {
        if hosted.is_some() {
            return Err(GitObjectSharingPolicyError::invalid(
                "local provider cannot key a hosted remote",
            ));
        }
        return local_decision(user, machine, request);
    }
    if !request.local_canonical_path.is_empty() {
        return Err(GitObjectSharingPolicyError::invalid(
            "hosted identity cannot also carry a local canonical path",
        ));
    }
    for url in &request.remote_urls {
        let identity = hosted_identity(url).ok_or_else(|| {
            GitObjectSharingPolicyError::invalid(
                "remote URL is not a usable hosted identity",
            )
        })?;
        if hosted.as_ref().is_some_and(|other| other != &identity) {
            return Err(GitObjectSharingPolicyError::invalid(
                "remote identities do not agree",
            ));
        }
        hosted = Some(identity);
    }
    let hosted = hosted.ok_or_else(|| {
        GitObjectSharingPolicyError::invalid("missing hosted identity")
    })?;
    Ok(remote_decision(user, machine, provider, hosted))
}

fn local_decision(
    user: &str,
    machine: &str,
    request: &GitObjectStoreKeyRequestWire,
) -> Result<GitObjectStoreKeyDecisionWire, GitObjectSharingPolicyError> {
    let canonical = local_directory(&request.local_canonical_path)?;
    for url in &request.remote_urls {
        let path = match url.split_once("://") {
            None => url.as_str(),
            // Only unescaped file URLs with a local authority. Interpreting
            // URL escapes as literal filenames can select a different repo.
            Some((scheme, rest))
                if scheme.eq_ignore_ascii_case("file")
                    && !rest.contains('%') =>
            {
                rest.strip_prefix("localhost").unwrap_or(rest)
            }
            _ => {
                return Err(GitObjectSharingPolicyError::invalid(
                    "local provider requires local paths or file URLs",
                ))
            }
        };
        if local_directory(path)? != canonical {
            return Err(GitObjectSharingPolicyError::invalid(
                "local URLs must resolve to the canonical repository path",
            ));
        }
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

fn local_directory(value: &str) -> Result<String, GitObjectSharingPolicyError> {
    let path = Path::new(value);
    if !path.is_absolute() {
        return Err(GitObjectSharingPolicyError::invalid(
            "local identity requires an absolute path, not a basename or relative path",
        ));
    }
    // Comparison helpers for prospective checkouts allow lexical fallbacks.
    // A store key needs an existing target and a lossless spelling instead.
    let invalid = || {
        GitObjectSharingPolicyError::invalid(
            "local identity requires a verifiable repository directory",
        )
    };
    let safe = |s: &str| {
        !s.contains(['?', '#', '@']) && !s.chars().any(char::is_control)
    };
    if !safe(value) {
        return Err(invalid());
    }
    let canonical = path.canonicalize().map_err(|_| invalid())?;
    if !canonical.is_dir() || canonical.parent().is_none() {
        return Err(invalid());
    }
    let canonical =
        canonical.to_str().filter(|s| safe(s)).ok_or_else(invalid)?;
    Ok(canonical.to_owned())
}

fn remote_decision(
    user: &str,
    machine: &str,
    provider: String,
    hosted: HostedIdentity,
) -> GitObjectStoreKeyDecisionWire {
    let HostedIdentity { host, owner, repo } = hosted;
    let host_seg = path_safe_segment(&host);
    let key =
        format!("v1/{user}/{machine}/{provider}/{host_seg}/{owner}/{repo}");
    let canonical = format!("{provider}:{host}:{owner}/{repo}");
    GitObjectStoreKeyDecisionWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        key,
        identity_kind: STORE_IDENTITY_REMOTE.to_string(),
        provider,
        remote_host: host,
        owner: Some(owner),
        repo: Some(repo),
        canonical,
        detail: "keyed by user, host, provider, and normalized remote"
            .to_string(),
    }
}

fn safe_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-')
}

fn component<'a>(
    value: &'a str,
    field: &str,
) -> Result<&'a str, GitObjectSharingPolicyError> {
    if matches!(value, "" | "." | "..") || !value.bytes().all(safe_byte) {
        return Err(GitObjectSharingPolicyError::invalid(format!(
            "{field} is not a usable component"
        )));
    }
    Ok(value)
}

fn declared_hosted(
    request: &GitObjectStoreKeyRequestWire,
) -> Result<Option<HostedIdentity>, GitObjectSharingPolicyError> {
    let host = &request.remote_host;
    let owner = &request.owner;
    let repo = &request.repo;
    if host.is_empty() && owner.is_empty() && repo.is_empty() {
        return Ok(None);
    }
    identity_from_parts(host, owner, repo, None).map(Some)
}

fn identity_from_parts(
    host: &str,
    owner: &str,
    repo: &str,
    default_port: Option<u16>,
) -> Result<HostedIdentity, GitObjectSharingPolicyError> {
    let host = normalize_host(host, default_port).ok_or_else(|| {
        GitObjectSharingPolicyError::invalid("remote host is invalid")
    })?;
    let owner = component(owner, "owner")?.to_ascii_lowercase();
    let repo = repo.to_ascii_lowercase();
    let repo = component(repo.strip_suffix(".git").unwrap_or(&repo), "repo")?
        .to_owned();
    Ok(HostedIdentity { host, owner, repo })
}

fn hosted_identity(value: &str) -> Option<HostedIdentity> {
    if value.contains(['?', '#', '\\'])
        || value.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return None;
    }
    let (authority, path, default_port) = match value.split_once("://") {
        Some((scheme, rest)) => {
            let port = match scheme.to_ascii_lowercase().as_str() {
                "https" => 443,
                "http" => 80,
                "ssh" => 22,
                "git" => 9418,
                _ => return None,
            };
            let (authority, path) = rest.split_once('/')?;
            (authority, path, port)
        }
        None => {
            let (authority, path) = value.split_once(':')?;
            if authority.contains('/') {
                return None;
            }
            (authority, path, 22)
        }
    };
    // Only a URL authority may carry userinfo. Never pass it to the key,
    // the canonical metadata, or an error message.
    let host = match authority.split_once('@') {
        Some(("", _)) => return None,
        Some((_, host)) => host,
        None => authority,
    };
    let path = path.strip_suffix('/').unwrap_or(path);
    let (owner, repo) = path.split_once('/')?;
    identity_from_parts(host, owner, repo, Some(default_port)).ok()
}

fn normalize_host(value: &str, default_port: Option<u16>) -> Option<String> {
    let (name, port) = if let Some(rest) = value.strip_prefix('[') {
        let (address, suffix) = rest.split_once(']')?;
        let address = address.parse::<std::net::Ipv6Addr>().ok()?;
        let port = if suffix.is_empty() {
            None
        } else {
            Some(suffix.strip_prefix(':')?)
        };
        (format!("[{address}]"), port)
    } else {
        let (name, port) = match value.split_once(':') {
            Some((name, port)) => (name, Some(port)),
            None => (value, None),
        };
        if name
            .split('.')
            .any(|label| label.is_empty() || !label.bytes().all(safe_byte))
        {
            return None;
        }
        (name.to_ascii_lowercase(), port)
    };
    let Some(port) = port else { return Some(name) };
    if !port.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let port = port.parse::<u16>().ok()?;
    match port {
        0 => None,
        _ if Some(port) == default_port => Some(name),
        _ => Some(format!("{name}:{port}")),
    }
}

fn path_safe_segment(value: &str) -> String {
    let mut out = String::new();
    for byte in value.bytes() {
        if safe_byte(byte) {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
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

    fn declared() -> GitObjectStoreKeyRequestWire {
        let mut facts = request("GitHub", &[]);
        facts.remote_host = "GitHub.com".into();
        facts.owner = "Sase-Org".into();
        facts.repo = "Sase-Core.GIT".into();
        facts
    }

    #[test]
    fn equivalent_transports_converge_without_exposing_userinfo() {
        let urls = [
            "git@github.com:Sase-Org/Sase-Core.git",
            "ssh://git@github.com:22/sase-org/sase-core.git",
            "https://github.com/sase-org/sase-core",
            "https://user:token@github.com:443/sase-org/sase-core.git",
            "https://token@github.com/sase-org/sase-core.git",
        ];
        let expected = git_object_store_key(&declared()).unwrap();
        assert_eq!(
            expected.key,
            "v1/bryan/apollo/github/github.com/sase-org/sase-core"
        );
        assert_eq!(expected.canonical, "github:github.com:sase-org/sase-core");
        for url in urls {
            assert_eq!(
                git_object_store_key(&request("github", &[url])).unwrap(),
                expected
            );
        }
        let mut facts = declared();
        facts.remote_urls = urls.map(String::from).into();
        assert_eq!(git_object_store_key(&facts).unwrap(), expected);
        facts.owner = "other".into();
        assert!(git_object_store_key(&facts).is_err());
    }

    #[test]
    fn unsafe_components_are_rejected_in_all_identity_fields() {
        for value in [
            "",
            ".",
            "..",
            " .. ",
            "../x",
            "a/b",
            "a\\b",
            "x\0y",
            "x?token",
            "x#token",
            "user:token@host",
        ] {
            for field in [
                "effective_user",
                "host",
                "provider",
                "remote_host",
                "owner",
                "repo",
            ] {
                let mut input = serde_json::to_value(declared()).unwrap();
                input[field] = value.into();
                let facts = serde_json::from_value(input).unwrap();
                let err = git_object_store_key(&facts).expect_err(field);
                assert!(!err.to_string().contains("token"));
            }
        }
    }

    #[test]
    fn invalid_urls_do_not_leak_into_diagnostics() {
        for url in [
            "https://token@github.com",
            "https://user:token@github.com/org",
            "https://token@bad@github.com/org/repo",
            "https://github.com/org/repo.git?access_token=secret",
            "https://github.com?token=secret/org/repo",
            "git@github.com:org/repo.git#token",
            "ssh://user:token@github.com:bad/org/repo",
            "ssh://git@.:22/org/repo",
            "https://../org/repo",
            "git@..:org/repo",
            "https://github.com/org/...git",
            "https://github.com/org//repo",
            "https://github.com/%2e%2e/repo",
            "https://github.com/org/token@example.com",
            "https://github.com/org/repo\n",
            "ftp://token@github.com/org/repo",
            "malformé-token",
            "",
        ] {
            let err =
                git_object_store_key(&request("github", &[url])).unwrap_err();
            assert_eq!(
                err.to_string(),
                "remote URL is not a usable hosted identity"
            );
        }
    }

    #[test]
    fn local_and_hosted_facts_never_mix() {
        let remote = "git@github.com:sase-org/sase-core.git";
        for local in [
            "/tmp/repo",
            "file:///tmp/repo",
            "./repo",
            "../repo",
            "~/repo",
        ] {
            for urls in [[local, remote], [remote, local]] {
                assert!(
                    git_object_store_key(&request("github", &urls)).is_err()
                );
            }
            let mut facts = declared();
            facts.remote_urls.push(local.into());
            assert!(git_object_store_key(&facts).is_err());
        }
        let temp = tempfile::tempdir().unwrap();
        let mut facts = declared();
        facts.local_canonical_path = temp.path().to_str().unwrap().into();
        assert!(git_object_store_key(&facts).is_err());
        facts.provider = "local".into();
        assert!(git_object_store_key(&facts).is_err());
        let mut local = request("local", &[remote]);
        local.local_canonical_path = facts.local_canonical_path;
        assert!(git_object_store_key(&local).is_err());
    }

    #[test]
    fn local_identity_requires_one_verified_absolute_directory() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("work tree");
        std::fs::create_dir(&repo).unwrap();
        let file = temp.path().join("file");
        std::fs::write(&file, "").unwrap();
        let mut facts = request("local", &[]);
        let missing = temp.path().join("missing/../work tree");
        for path in [
            "",
            ".",
            "..",
            "./crates",
            "crates/sase_core",
            "/",
            file.to_str().unwrap(),
            missing.to_str().unwrap(),
        ] {
            facts.local_canonical_path = path.into();
            assert!(git_object_store_key(&facts).is_err());
        }
        let path = repo.to_str().unwrap();
        facts.local_canonical_path = path.into();
        let expected = git_object_store_key(&facts).unwrap();
        assert_eq!(
            expected.canonical,
            repo.canonicalize().unwrap().to_str().unwrap()
        );
        assert_eq!(expected.key.split('/').count(), 5);
        assert!(expected.key.starts_with("v1/bryan/apollo/local/%2F"));
        assert!(expected.key.ends_with("work%20tree"));
        facts.remote_urls = vec![path.into(), format!("file://{path}")];
        assert_eq!(git_object_store_key(&facts).unwrap(), expected);
        #[cfg(unix)]
        {
            let alias = temp.path().join("alias");
            std::os::unix::fs::symlink(&repo, &alias).unwrap();
            facts.local_canonical_path = alias.to_str().unwrap().into();
            assert_eq!(git_object_store_key(&facts).unwrap(), expected);
        }
        for url in [
            temp.path().to_str().unwrap().to_owned(),
            format!("file://elsewhere{path}"),
            format!("file://{path}?token"),
            format!("{path}#token"),
            "./work tree".into(),
        ] {
            facts.remote_urls = vec![path.into(), url];
            assert!(git_object_store_key(&facts).is_err());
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
        let other_port = git_object_store_key(&request(
            "github",
            &["ssh://git@github.example.com:443/acme/tools.git"],
        ))
        .unwrap();
        assert_ne!(enterprise.key, other_port.key);
        assert!(other_port.key.contains("github.example.com%3A443"));
        let mut conflicting = declared();
        conflicting.remote_urls =
            vec!["git@github.example.com:sase-org/sase-core.git".into()];
        assert!(git_object_store_key(&conflicting).is_err());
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
