use super::*;
use ConfiguredProjectStatusWire::{Conflict, Invalid, NotSetUp, Ready, Update};

fn strings(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| s.to_string()).collect()
}

fn entry(name: &str) -> ConfiguredProjectEntryWire {
    ConfiguredProjectEntryWire {
        name: name.into(),
        repo: format!("gh:org/{name}"),
        target: Some(ProjectOnboardingTargetWire {
            workflow_type: "gh".into(),
            repo_ref: format!("org/{name}"),
            identity_key: format!("github.com/org/{name}"),
            project_key_base: format!("gh_org__{name}"),
            checkout_dir: format!("/projects/{name}"),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn record(name: &str) -> ConfiguredProjectRecordWire {
    let target = entry(name).target.unwrap();
    ConfiguredProjectRecordWire {
        project: ProjectOnboardingProjectFactsWire {
            key: target.project_key_base,
            name: name.into(),
            state: PROJECT_STATE_ENABLED.into(),
            ..Default::default()
        },
        launchable: true,
        workflow_type: Some(target.workflow_type),
        workspace_dir: Some(target.checkout_dir),
        origin_identity: Some(target.identity_key),
        ..Default::default()
    }
}

fn catalog(
    entries: Vec<ConfiguredProjectEntryWire>,
    records: Vec<ConfiguredProjectRecordWire>,
) -> ConfiguredProjectsInputWire {
    ConfiguredProjectsInputWire {
        schema_version: PROJECT_ONBOARDING_WIRE_SCHEMA_VERSION,
        entries,
        records,
    }
}

fn rows(input: &ConfiguredProjectsInputWire) -> Vec<ConfiguredProjectRowWire> {
    match_configured_projects(input).unwrap().rows
}

#[test]
fn preserves_order_and_local_aliases_with_only_new_spellings_for_catalog() {
    let mut renamed = entry("fleet");
    renamed.name = "newname".into();
    renamed.aliases =
        strings(&["tailnet", "Alpha", "alpha", "NEWNAME", "gh_org__fleet"]);
    let mut local = record("fleet");
    local.project.aliases = strings(&["Tailnet", "zulu"]);
    let mut broken = entry("broken");
    broken.target = None;
    broken.parse_error = Some("unknown provider".into());
    let result = rows(&catalog(
        vec![entry("old"), broken, renamed, entry("next")],
        vec![local, record("old")],
    ));
    assert_eq!(result[0].status, Ready);
    assert_eq!(result[1].status, Invalid);
    assert!(result[1].message.contains("unknown provider"));
    assert_eq!(result[2].status, Update);
    assert_eq!(result[2].record_index, Some(0));
    assert_eq!(result[2].aliases, ["Alpha", "Tailnet", "zulu"]);
    assert_eq!(result[2].extra_spellings, ["newname", "Alpha"]);
    assert_eq!(result[3].status, NotSetUp);
    assert_eq!(result[3].project_key, "gh_org__next");
    assert!(result[3].extra_spellings.is_empty());
}

#[test]
fn rejects_invalid_tags_and_repeated_names_or_repositories_per_row() {
    let mut bad = entry("bad");
    bad.aliases = strings(&["good", "bad/path"]);
    let mut duplicate = entry("bob");
    duplicate.name = "other".into();
    duplicate.target.as_mut().unwrap().identity_key =
        "GITHUB.COM/Org/BOB".into();
    let mut repeated = entry("separate");
    repeated.name = "FLEET".into();
    let result = rows(&catalog(
        vec![
            entry("no-"),
            bad,
            entry("fleet"),
            repeated,
            entry("bob"),
            duplicate,
        ],
        vec![],
    ));
    for row in &result {
        assert_eq!(row.status, Invalid);
        assert!(!row.message.is_empty() && !row.hint.is_empty());
        assert!(row.aliases.is_empty());
    }
    for row in &result[2..4] {
        assert!(
            row.message.contains("+fleet") && row.message.contains("+FLEET")
        );
    }
    for row in &result[4..] {
        assert!(row.message.contains("+bob") && row.message.contains("+other"));
    }
}

#[test]
fn observed_origin_finds_a_suffixed_key_and_ignores_siblings() {
    let mut sibling = record("fleet");
    sibling.project.state = PROJECT_STATE_SIBLING.into();
    let mut local = record("fleet");
    local.project.key.push_str("-2");
    local.workspace_dir = Some("/elsewhere".into());
    local.origin_identity = Some("github.com/ORG/Fleet".into());
    let input = catalog(vec![entry("fleet")], vec![sibling, local]);
    let result = &rows(&input)[0];
    assert_eq!(result.status, Ready);
    assert_eq!(result.project_key, "gh_org__fleet-2");
    assert_eq!(result.record_index, Some(1));
    let matched =
        match_project_onboarding_record(&ProjectOnboardingMatchInputWire {
            schema_version: 1,
            target: entry("fleet").target.unwrap(),
            records: input.records,
        })
        .unwrap();
    assert_eq!(matched.record_index, Some(1));
    assert!(matched.blocker.is_none());
}

#[test]
fn incompatible_or_ambiguous_records_also_block_apply() {
    let mut foreign = record("fleet");
    foreign.origin_identity = Some("enterprise.example/org/fleet".into());
    let mut path = record("different");
    path.workspace_dir = Some("/projects/fleet/".into());
    let mut provider = record("fleet");
    provider.workflow_type = Some("git".into());
    let mut second = record("other");
    second.origin_identity = record("fleet").origin_identity;
    for records in [
        vec![foreign],
        vec![provider],
        vec![path.clone()],
        vec![record("fleet"), path],
        vec![second.clone(), record("fleet")],
        vec![record("fleet"), second],
    ] {
        let input = catalog(vec![entry("fleet")], records);
        assert_eq!(rows(&input)[0].status, Conflict);
        let matched =
            match_project_onboarding_record(&ProjectOnboardingMatchInputWire {
                schema_version: 1,
                target: entry("fleet").target.unwrap(),
                records: input.records,
            })
            .unwrap();
        assert!(matched.record_index.is_none());
        assert_eq!(matched.blocker.unwrap().code, BLOCKER_CHECKOUT_CONFLICT);
    }
}

#[test]
fn a_taken_name_keeps_the_record_key_and_names_both_repositories() {
    let mut rename = entry("old");
    rename.name = "Fleet".into();
    let result =
        &rows(&catalog(vec![rename], vec![record("old"), record("fleet")]))[0];
    assert_eq!(result.status, Conflict);
    assert_eq!(result.project_key, "gh_org__old");
    assert!(
        result.message.contains("org/old")
            && result.message.contains("org/fleet")
    );
}

fn bare(path: &str) -> ConfiguredProjectEntryWire {
    ConfiguredProjectEntryWire {
        name: "fleet".into(),
        repo: format!("git:{path}"),
        target: Some(ProjectOnboardingTargetWire {
            workflow_type: "git".into(),
            identity_key: format!("git:{path}"),
            repo_ref: path.into(),
            project_key_base: "fleet".into(),
            checkout_dir: "/projects/git/fleet".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn git_paths_are_not_basenames_or_case_insensitive_names() {
    let mut local = record("fleet");
    local.project.key = "fleet".into();
    local.workflow_type = Some("git".into());
    local.origin_identity = Some("git:/a/fleet.git".into());
    for path in ["/b/fleet.git", "/A/fleet.git"] {
        assert_eq!(
            rows(&catalog(vec![bare(path)], vec![local.clone()]))[0].status,
            Conflict
        );
    }
    assert_eq!(
        rows(&catalog(vec![bare("/a/fleet.git")], vec![local]))[0].status,
        Ready
    );
}

#[test]
fn key_preview_uses_local_claims_before_checking_future_names_and_aliases() {
    let mut owner = record("owner");
    owner.project.aliases = strings(&["Gh_org__Fleet", "TAKEN"]);
    let mut fleet = entry("fleet");
    fleet.aliases = strings(&["taken", "HoMe", "gh_org__bob", "Bob", "free"]);
    let result = rows(&catalog(
        vec![fleet, entry("bob"), entry("HOME")],
        vec![owner.clone()],
    ));
    assert_eq!(result[0].status, NotSetUp);
    assert_eq!(result[0].project_key, "gh_org__fleet-2");
    assert_eq!(result[0].aliases, ["free"]);
    assert_eq!(
        result[0].skipped_aliases,
        ["Bob", "HoMe", "gh_org__bob", "taken"]
    );
    assert!(!result[0].message.is_empty() && !result[0].hint.is_empty());
    assert_eq!(result[1].status, NotSetUp);
    assert_eq!(result[2].status, Conflict);
    owner.project.aliases.push("FlEeT".into());
    let mut git = bare("/a/fleet.git");
    git.name = "other".into();
    assert_eq!(rows(&catalog(vec![git], vec![owner]))[0].status, Conflict);
}

#[test]
fn shared_aliases_and_projected_key_collisions_have_no_first_winner() {
    let mut one = entry("one");
    one.aliases = strings(&["shared", "shared"]);
    let mut two = entry("two");
    two.aliases = strings(&["SHARED"]);
    for entries in [
        vec![one.clone(), two.clone()],
        vec![two.clone(), one.clone()],
    ] {
        for row in rows(&catalog(entries, vec![])) {
            assert!(row.aliases.is_empty());
            assert_eq!(row.skipped_aliases.len(), 1);
            assert_eq!(row.status, NotSetUp);
        }
    }
    let mut local = record("one");
    local.project.aliases = strings(&["Shared"]);
    let result = rows(&catalog(vec![one.clone(), two.clone()], vec![local]));
    assert_eq!(result[0].aliases, ["Shared"]);
    assert_eq!(result[0].status, Ready);
    assert_eq!(result[1].skipped_aliases, ["SHARED"]);

    two.name = "GH_org__One".into();
    for row in rows(&catalog(vec![two, one], vec![])) {
        assert_eq!(row.status, Conflict);
    }
}

fn automatic() -> AutomaticProjectAddInputWire {
    AutomaticProjectAddInputWire {
        catalog: catalog(vec![entry("fleet")], vec![]),
        expected: ConfiguredProjectBindingWire {
            name: "fleet".into(),
            workflow_type: "gh".into(),
            identity_key: "github.com/org/fleet".into(),
            project_key: "gh_org__fleet".into(),
        },
        requires_management: true,
        remote: ProjectOnboardingRemoteFactsWire {
            status: REMOTE_FOUND.into(),
            ..Default::default()
        },
        local_managed: None,
    }
}

fn blocked(
    input: &AutomaticProjectAddInputWire,
) -> ProjectOnboardingBlockerWire {
    check_automatic_project_add(input).unwrap().blocker.unwrap()
}

#[test]
fn missing_checkout_is_repairable_but_automatic_add_never_reenables() {
    let mut input = automatic();
    let mut local = record("fleet");
    local.launchable = false;
    local.workspace_dir = None;
    local.origin_identity = None;
    local.workflow_type = None;
    input.catalog.records.push(local);
    let result = &rows(&input.catalog)[0];
    assert_eq!(result.status, Conflict);
    assert!(result.hint.contains("Repair"));
    input.catalog.records[0].project.state = PROJECT_STATE_DISABLED.into();
    let result = &rows(&input.catalog)[0];
    assert_eq!(result.status, Ready);
    assert_eq!(result.record_index, Some(0));
    assert_eq!(blocked(&input).code, "project_disabled");
    let manual =
        match_project_onboarding_record(&ProjectOnboardingMatchInputWire {
            schema_version: 1,
            target: entry("fleet").target.unwrap(),
            records: input.catalog.records,
        })
        .unwrap();
    assert_eq!(manual.record_index, Some(0));
    assert!(manual.blocker.is_none());
}

#[test]
fn automatic_add_checks_fresh_provider_identity_and_allocated_key() {
    let mut input = automatic();
    assert!(check_automatic_project_add(&input)
        .unwrap()
        .blocker
        .is_none());
    input.catalog.records.push(record("fleet"));
    let registered = check_automatic_project_add(&input).unwrap();
    assert!(registered.blocker.is_none());
    assert_eq!(registered.record_index, Some(0));
    input.catalog.records[0].project.key.push_str("-2");
    assert_eq!(blocked(&input).code, "target_changed");
    input.catalog.records.clear();
    input.expected.workflow_type = "git".into();
    assert_eq!(blocked(&input).code, "target_changed");
    input.expected.workflow_type = "gh".into();
    input.catalog.entries[0]
        .target
        .as_mut()
        .unwrap()
        .identity_key = "ghe.example/org/fleet".into();
    assert_eq!(blocked(&input).code, "target_changed");
    input.catalog.entries.clear();
    assert_eq!(blocked(&input).code, "target_changed");
}

#[test]
fn required_marker_is_checked_independently_of_manual_setup_policy() {
    let mut input = automatic();
    input.remote.sase_managed = Some(false);
    let problem = blocked(&input);
    assert_eq!(problem.code, "not_managed");
    assert!(problem.hint.contains("sase project add fleet --setup"));
    input.requires_management = false;
    assert!(check_automatic_project_add(&input)
        .unwrap()
        .blocker
        .is_none());
    input.requires_management = true;
    input.remote.sase_managed = None;
    assert!(check_automatic_project_add(&input)
        .unwrap()
        .blocker
        .is_none());
    input.catalog.records.push(record("fleet"));
    input.local_managed = Some(false);
    assert_eq!(blocked(&input).code, "not_managed");
}

#[test]
fn same_repository_name_on_another_host_is_not_a_duplicate_identity() {
    let public = entry("fleet");
    let mut private = entry("fleet");
    private.name = "internal".into();
    private.repo = "gh:enterprise.example/org/fleet".into();
    let target = private.target.as_mut().unwrap();
    target.identity_key = "enterprise.example/org/fleet".into();
    target.checkout_dir = "/internal/fleet".into();
    let mut input = catalog(vec![public, private], vec![]);
    // Both claim the same projected key, even though the hosts differ.
    assert!(rows(&input).iter().all(|r| r.status == Conflict));
    input.entries[1].target.as_mut().unwrap().project_key_base =
        "private_fleet".into();
    assert!(rows(&input).iter().all(|r| r.status == NotSetUp));
}

#[test]
fn a_path_match_does_not_establish_an_origin_for_automatic_add() {
    let mut input = automatic();
    let mut local = record("fleet");
    local.origin_identity = None;
    local.project.key = "other".into();
    input.expected.project_key = local.project.key.clone();
    input.catalog.records.push(local);
    assert_eq!(rows(&input.catalog)[0].record_index, Some(0));
    assert_eq!(blocked(&input).code, "target_changed");
    input.catalog.records[0].origin_identity = Some(String::new());
    assert_eq!(rows(&input.catalog)[0].status, Conflict);
}

#[test]
fn a_registered_project_can_gain_a_missing_alias_without_a_rename() {
    let mut configured = entry("fleet");
    configured.aliases = strings(&["local", "tailnet"]);
    let mut local = record("fleet");
    local.project.aliases = strings(&["Local", "private"]);
    let result = &rows(&catalog(vec![configured], vec![local]))[0];
    assert_eq!(result.status, Update);
    assert_eq!(result.extra_spellings, ["tailnet"]);
    assert_eq!(result.aliases, ["Local", "private", "tailnet"]);
}
