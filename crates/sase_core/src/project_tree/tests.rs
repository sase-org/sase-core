use super::*;
use serde_json::json;

fn address(name: &str) -> ProjectTreeAddressWire {
    ProjectTreeAddressWire {
        identity: format!("github.com/org/{name}"),
        address: format!("gh:org/{name}"),
        name: name.to_string(),
        visibility: ProjectTreeVisibilityWire::Public,
    }
}

fn repo(
    name: &str,
    repo_type: ProjectTreeRepoTypeWire,
    parent: Option<&str>,
) -> ProjectTreeRepoWire {
    ProjectTreeRepoWire {
        key: format!("gh_org__{name}"),
        name: name.to_string(),
        repo: Some(address(name)),
        repo_type: Some(repo_type),
        parent: parent.map(address),
        summary: String::new(),
        on_machine: true,
        enabled: true,
        linked_children: vec![],
        config_error: String::new(),
    }
}

fn area(name: &str, parent: Option<&str>) -> ProjectTreeRepoWire {
    repo(name, ProjectTreeRepoTypeWire::Area, parent)
}

fn project(name: &str, parent: Option<&str>) -> ProjectTreeRepoWire {
    repo(name, ProjectTreeRepoTypeWire::Project, parent)
}

fn build(repos: Vec<ProjectTreeRepoWire>) -> ProjectTreeWire {
    build_project_tree(&ProjectTreeInputWire {
        schema_version: PROJECT_TREE_WIRE_SCHEMA_VERSION,
        repos,
    })
    .unwrap()
}

fn node<'a>(tree: &'a ProjectTreeWire, name: &str) -> &'a ProjectTreeNodeWire {
    tree.nodes.iter().find(|node| node.name == name).unwrap()
}

fn names(tree: &ProjectTreeWire) -> Vec<&str> {
    tree.nodes.iter().map(|node| node.name.as_str()).collect()
}

fn errors(tree: &ProjectTreeWire) -> Vec<&ProjectTreeProblemWire> {
    tree.problems
        .iter()
        .filter(|problem| problem.severity == ProjectTreeSeverityWire::Error)
        .collect()
}

#[test]
fn a_missing_parent_gets_a_stand_in_named_after_its_repo() {
    let tree = build(vec![
        project("sase", Some("dev")),
        area("dev", Some("life")),
        area("fleet", Some("dev")),
        project("sase-bob", None),
    ]);

    assert_eq!(names(&tree), ["life", "dev", "fleet", "sase", "sase-bob"]);
    let life = node(&tree, "life");
    assert!(!life.on_machine);
    assert_eq!(life.id, "github.com/org/life");
    assert_eq!(life.repo_type, Some(ProjectTreeRepoTypeWire::Area));
    assert_eq!(life.children, ["gh_org__dev"]);
    assert_eq!(
        node(&tree, "sase").lineage,
        ["github.com/org/life", "gh_org__dev", "gh_org__sase"]
    );
    assert_eq!(tree.roots, ["github.com/org/life", "gh_org__sase-bob"]);
    assert_eq!(tree.problems.len(), 1);
    let remark = &tree.problems[0];
    assert_eq!(remark.kind, ProjectTreeProblemKindWire::NoParent);
    assert_eq!(remark.severity, ProjectTreeSeverityWire::Remark);
    assert_eq!(remark.repos, ["gh_org__sase-bob"]);
}

#[test]
fn a_stand_in_with_only_projects_has_no_known_type() {
    let tree = build(vec![project("sase", Some("dev"))]);
    assert_eq!(node(&tree, "dev").repo_type, None);
    assert!(errors(&tree).is_empty());
}

#[test]
fn order_is_parents_first_and_ignores_the_input_order() {
    let mut repos = vec![
        project("bob-cli", Some("dev")),
        project("Alpha", Some("dev")),
        area("dev", Some("life")),
        area("life", None),
        project("core", Some("bob-cli")),
        area("body", Some("life")),
    ];
    let expected = build(repos.clone());
    assert_eq!(
        names(&expected),
        ["life", "body", "dev", "Alpha", "bob-cli", "core"]
    );
    for _ in 0..repos.len() {
        repos.rotate_left(1);
        assert_eq!(build(repos.clone()), expected);
    }
    repos.reverse();
    assert_eq!(build(repos), expected);
}

#[test]
fn repos_in_a_loop_have_no_parent_and_are_reported_once() {
    let tree = build(vec![
        area("b", Some("c")),
        area("c", Some("a")),
        area("a", Some("b")),
        project("below", Some("c")),
        project("self", Some("self")),
    ]);

    for name in ["a", "b", "c", "self"] {
        let node = node(&tree, name);
        assert!(node.in_loop, "{name}");
        assert_eq!(node.parent, None, "{name}");
        assert_eq!(node.lineage.len(), 1, "{name}");
    }
    let below = node(&tree, "below");
    assert!(!below.in_loop);
    assert_eq!(below.lineage, ["gh_org__c", "gh_org__below"]);

    let errors = errors(&tree);
    assert_eq!(errors.len(), 2);
    assert_eq!(errors.len(), tree.problems.len());
    assert!(errors
        .iter()
        .all(|e| e.kind == ProjectTreeProblemKindWire::Loop));
    assert_eq!(
        errors[0].message,
        "These parents form a loop: a → b → c → a."
    );
    assert_eq!(errors[0].repos, ["gh_org__a", "gh_org__b", "gh_org__c"]);
    assert_eq!(errors[1].message, "self names itself as its parent.");
}

#[test]
fn an_area_under_a_project_is_an_error_but_keeps_its_place() {
    let tree = build(vec![project("sase", None), area("fleet", Some("sase"))]);
    assert_eq!(node(&tree, "fleet").parent.as_deref(), Some("gh_org__sase"));
    let errors = errors(&tree);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].kind, ProjectTreeProblemKindWire::AreaUnderProject);
    assert_eq!(errors[0].repos, ["gh_org__fleet", "gh_org__sase"]);
}

#[test]
fn a_shared_address_is_reported_and_resolves_to_the_enabled_project() {
    let mut old = area("dev", None);
    old.key = "a_old".into();
    old.name = "dev-old".into();
    old.enabled = false;
    let mut repos = vec![
        old,
        area("dev", None),
        project("sase", Some("dev")),
        project("bob", Some("dev")),
    ];
    let tree = build(repos.clone());
    assert!(errors(&tree).is_empty(), "a disabled copy is fine");
    assert_eq!(node(&tree, "sase").parent.as_deref(), Some("gh_org__dev"));
    assert!(node(&tree, "dev-old").children.is_empty());

    repos[0].enabled = true;
    let tree = build(repos);
    let errors = errors(&tree);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].kind, ProjectTreeProblemKindWire::DuplicateAddress);
    assert_eq!(
        errors[0].message,
        "dev, dev-old share the address gh:org/dev."
    );
    assert_eq!(node(&tree, "sase").parent, node(&tree, "bob").parent);
}

#[test]
fn bad_settings_are_an_error_instead_of_a_no_parent_remark() {
    let mut broken = project("sase", None);
    broken.repo_type = None;
    broken.config_error = "parent \"nope\" is not a repo address".into();
    let tree = build(vec![broken]);
    assert_eq!(tree.problems.len(), 1);
    assert_eq!(tree.problems[0].kind, ProjectTreeProblemKindWire::BadConfig);
    assert_eq!(
        tree.problems[0].message,
        "sase: parent \"nope\" is not a repo address"
    );
}

#[test]
fn a_disabled_project_gets_no_remark() {
    let mut old = project("old", None);
    old.enabled = false;
    assert!(build(vec![old]).problems.is_empty());
}

#[test]
fn a_linked_repo_that_is_also_a_child_project_is_listed_once() {
    let mut sase = project("sase", None);
    sase.linked_children = ["core", "listen"]
        .iter()
        .map(|name| ProjectTreeLinkedWire {
            name: name.to_string(),
            repo: Some(address(name)),
        })
        .chain([ProjectTreeLinkedWire {
            name: "no-address".into(),
            repo: None,
        }])
        .collect();
    let tree = build(vec![sase, project("listen", Some("sase"))]);
    let linked: Vec<&str> = node(&tree, "sase")
        .linked_children
        .iter()
        .map(|linked| linked.name.as_str())
        .collect();
    assert_eq!(linked, ["core", "no-address"]);
}

#[test]
fn a_repo_known_from_elsewhere_replaces_the_stand_in() {
    let mut life = area("life", None);
    life.on_machine = false;
    life.summary = "Everything".into();
    let tree = build(vec![life, area("dev", Some("life"))]);
    assert_eq!(names(&tree), ["life", "dev"]);
    assert_eq!(node(&tree, "life").summary, "Everything");
}

#[test]
fn malformed_requests_are_refused() {
    let input = |schema_version, repos| ProjectTreeInputWire {
        schema_version,
        repos,
    };
    assert_eq!(
        build_project_tree(&input(9, vec![])),
        Err(ProjectTreeError::UnsupportedSchema {
            actual: 9,
            expected: PROJECT_TREE_WIRE_SCHEMA_VERSION
        })
    );
    assert_eq!(
        build_project_tree(&input(1, vec![area("a", None), area("a", None)])),
        Err(ProjectTreeError::DuplicateKey("gh_org__a".into()))
    );
}

#[test]
fn only_the_key_and_name_are_required_on_the_wire() {
    let input: ProjectTreeInputWire = serde_json::from_value(json!({
        "schema_version": 1,
        "repos": [{"key": "k", "name": "n"}]
    }))
    .unwrap();
    let tree = build_project_tree(&input).unwrap();
    assert!(tree.nodes[0].on_machine && tree.nodes[0].enabled);
    let wire = serde_json::to_value(&tree).unwrap();
    assert_eq!(wire["problems"][0]["kind"], "no_parent");
    assert_eq!(wire["problems"][0]["severity"], "remark");
    assert_eq!(wire["nodes"][0]["parent"], json!(null));
}
