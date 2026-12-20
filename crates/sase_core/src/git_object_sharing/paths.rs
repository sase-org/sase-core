//! Path comparison helpers for lender and store identity checks.
//!
//! Both sides of a comparison are canonicalized, or neither side is. On
//! macOS `/tmp` and `/var` are often symlinks, so a symlinked ancestor is
//! not evidence of an attack.

use std::path::{Component, Path, PathBuf};

pub(crate) fn normalize_path(path: &Path) -> PathBuf {
    if let Ok(canonical) = path.canonicalize() {
        return canonical;
    }
    let lexical = lexical_normalize(path);
    lexical.canonicalize().unwrap_or(lexical)
}

pub(crate) fn normalize_existing(path: &str) -> PathBuf {
    normalize_path(Path::new(path.trim()))
}

pub(crate) fn paths_equal(left: &str, right: &str) -> bool {
    let left = left.trim();
    let right = right.trim();
    if left.is_empty() || right.is_empty() {
        return false;
    }
    normalize_existing(left) == normalize_existing(right)
}

pub(crate) fn is_under(child: &str, parent: &str) -> bool {
    let child = child.trim();
    let parent = parent.trim();
    if child.is_empty() || parent.is_empty() {
        return false;
    }
    let child = normalize_existing(child);
    let parent = normalize_existing(parent);
    child == parent || child.starts_with(&parent)
}

pub(crate) fn contains_sase_repos(path: &Path) -> bool {
    let names: Vec<&str> = path
        .components()
        .filter_map(|component| match component {
            Component::Normal(name) => name.to_str(),
            _ => None,
        })
        .collect();
    names
        .windows(2)
        .any(|window| window[0] == "sase" && window[1] == "repos")
}

pub(crate) fn path_is_in_sase_repos(path: &str) -> bool {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        return false;
    }
    let presented = Path::new(trimmed);
    if contains_sase_repos(presented) {
        return true;
    }
    contains_sase_repos(&normalize_path(presented))
}

pub(crate) fn path_is_under_any(path: &str, roots: &[String]) -> bool {
    roots.iter().any(|root| is_under(path, root))
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    normalized.push("..");
                }
            }
            Component::Normal(value) => normalized.push(value),
        }
    }
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn sibling_names_are_not_under_each_other() {
        assert!(!is_under("/work-other/repo", "/work"));
        assert!(is_under("/work/repo", "/work"));
    }

    #[cfg(unix)]
    #[test]
    fn symlink_into_sase_repos_is_detected() {
        let temp = tempdir().unwrap();
        let real = temp.path().join("workspace/sase/repos/research");
        fs::create_dir_all(&real).unwrap();
        let alias = temp.path().join("alias");
        std::os::unix::fs::symlink(&real, &alias).unwrap();
        assert!(path_is_in_sase_repos(alias.to_str().unwrap()));
        assert!(!path_is_in_sase_repos(
            temp.path().join("workspace").to_str().unwrap()
        ));
    }
}
