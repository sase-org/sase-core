//! Prompt-start scanning, clusters, and workspace-target errors.

use super::super::prompt_start::{
    prompt_segments, prompt_start, prompt_start_context,
};
use super::super::{
    expand_project_tags, find_project_tag_clusters, project_tag_errors,
    rewrite_project_tag_clusters, ProjectTagErrorCodeWire,
    ProjectTagResolutionWire, ProjectTagTargetWire,
};
use super::{catalog, target};
use crate::agent_launch::plan_agent_launch_fanout;

const SASE: &str = "#gh:gh_sase-org__sase";
const BOB: &str = "#git:gh_bobs-org__bob-cli";

/// The text after the leading directives of each segment.
fn bodies(text: &str) -> Vec<&str> {
    let context = prompt_start_context(text);
    prompt_segments(text, &context)
        .into_iter()
        .map(|(start, end)| {
            &text[prompt_start(text, &context, start, end).body..end]
        })
        .collect()
}

fn cluster_sources(text: &str) -> Vec<&str> {
    find_project_tag_clusters(text, None)
        .iter()
        .map(|cluster| &text[cluster.start..cluster.end])
        .collect()
}

fn rewrite(text: &str) -> String {
    rewrite_project_tag_clusters(text, &catalog()).text
}

fn errors(text: &str) -> Vec<(ProjectTagErrorCodeWire, String)> {
    let workflows = ["gh".to_string(), "git".to_string()];
    project_tag_errors(text, &catalog(), &workflows)
        .into_iter()
        .map(|error| (error.code, text[error.start..error.end].to_string()))
        .collect()
}

fn messages(text: &str) -> Vec<String> {
    let workflows = ["gh".to_string(), "git".to_string()];
    project_tag_errors(text, &catalog(), &workflows)
        .into_iter()
        .map(|error| error.message)
        .collect()
}

#[test]
fn prompt_start_skips_every_leading_directive_form() {
    for prefix in [
        "",
        "  \n\t",
        "%auto ",
        "%auto+ ",
        "%m:opus ",
        "%m:`odd value with spaces` ",
        "%queue(capacity=5) ",
        "%wait(a,\n  b,\n  c)\n",
        "%id(foo, note=\"a ) b\") ",
        "%m:%{opus | sonnet} ",
        "%m:%{opus | sonnet}@high ",
        "%m:%(opus, sonnet) ",
        "%{%m:opus | %m:sonnet} ",
        "%{a | b}%{c | d} ",
        "%alt(a, b) ",
        "%auto %m:opus\n%r:3\n",
        "%if::\n```bash\ntest -f +x\n```\n",
        "%proc(timeout=5m)::\n\n```\nmake\n```\n",
        "%clan(audit):: What this clan is for\n",
        "%clan:audit:: What this clan\n  is for\n\n",
        "%macros_enabled:false\nold\n---\n+sase chat\n%macros_enabled:true\n",
        "---\ntitle: x\n---\n",
        "---\r\ntitle: x\r\n---\r\n%auto\r\n",
    ] {
        let text = format!("{prefix}+bob-cli +sase do x");
        assert_eq!(bodies(&text), vec!["+bob-cli +sase do x"], "{text:?}");
        assert_eq!(cluster_sources(&text), vec!["+bob-cli +sase"], "{text:?}");
    }
}

#[test]
fn prompt_start_stops_at_prose_and_unfinished_directives() {
    for text in [
        "do %auto x",
        "50% of it",
        "%wait(a, b",
        "%m:%{opus | sonnet",
        "%{a | b}glued text",
        "%auto, then",
        "%auto",
        "```\n+sase +bob-cli\n```",
        "`%auto` x",
    ] {
        assert_eq!(bodies(text), vec![text], "{text:?}");
    }
}

#[test]
fn segments_ignore_separators_inside_literal_zones() {
    assert_eq!(bodies("a\n---\nb\n---  \nc"), vec!["a\n", "b\n", "c"]);
    assert_eq!(bodies("a\r\n---\r\n%auto b"), vec!["a\r\n", "b"]);
    assert_eq!(
        bodies("```yaml\n---\nx: 1\n```\n---\nb"),
        vec!["```yaml\n---\nx: 1\n```\n", "b"]
    );
}

#[test]
fn clusters_are_found_per_segment_at_the_prompt_start_only() {
    for (text, expected) in [
        ("+bob-cli +sase do x", vec!["+bob-cli +sase"]),
        ("+bob-cli\n\n+sase\ndo x", vec!["+bob-cli\n\n+sase"]),
        ("+a +b +c", vec!["+a +b +c"]),
        ("%auto +bob-cli +sase #pr:foo do x", vec!["+bob-cli +sase"]),
        (
            "+bob-cli +sase do x\n---\n+home do y",
            vec!["+bob-cli +sase"],
        ),
        (
            "+bob-cli +sase do x\n---\n%auto +home +notes do y",
            vec!["+bob-cli +sase", "+home +notes"],
        ),
        // A cold catalog can never hide a cluster, typo or not.
        ("+bob-cli +ssae do x", vec!["+bob-cli +ssae"]),
        // Not clusters: one tag, prose between, a later line, a branch.
        ("+sase do x", vec![]),
        ("+sase and +bob-cli", vec![]),
        ("do x\n+sase +bob-cli", vec![]),
        ("%{+sase +bob-cli | +home} do x", vec![]),
        ("+sase, +bob-cli do x", vec![]),
        ("+sase\n---\n+bob-cli", vec![]),
        // Literal zones stay inert.
        ("`+sase +bob-cli` do x", vec![]),
        ("```\n+sase +bob-cli\n```", vec![]),
        ("---\ntags: +sase +bob-cli\n---\ndo x", vec![]),
        ("+sase `+bob-cli` do x", vec![]),
        (
            "+sase +notes do it like `+bob-cli +home` does",
            vec!["+sase +notes"],
        ),
    ] {
        assert_eq!(cluster_sources(text), expected, "{text:?}");
    }
}

#[test]
fn clusters_report_member_spans_and_resolutions() {
    let text = "é 值\n---\n%auto +bob-cli +SA do x\n---\nlater";
    let targets = catalog();
    let clusters = find_project_tag_clusters(text, Some(&targets));
    assert_eq!(clusters.len(), 1);
    let cluster = &clusters[0];
    assert_eq!(&text[cluster.start..cluster.end], "+bob-cli +SA");
    assert_eq!(
        &text[cluster.segment_start..cluster.segment_end],
        "%auto +bob-cli +SA do x\n"
    );
    let members = cluster
        .members
        .iter()
        .map(|member| {
            assert_eq!(&text[member.name_start..member.end], member.name);
            (
                &text[member.start..member.end],
                member.resolution.clone().unwrap(),
                member.replacement.as_deref(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        members,
        vec![
            (
                "+bob-cli",
                ProjectTagResolutionWire::Resolved { target_index: 1 },
                Some(BOB),
            ),
            (
                "+SA",
                ProjectTagResolutionWire::Resolved { target_index: 0 },
                Some(SASE),
            ),
        ]
    );
    let cold = find_project_tag_clusters(text, None);
    assert!(cold[0].members.iter().all(|member| {
        member.resolution.is_none() && member.replacement.is_none()
    }));
}

#[test]
fn rewrite_turns_clusters_into_groups_and_is_idempotent() {
    for (text, expected) in [
        ("+bob-cli +sase do x", format!("%{{{BOB} | {SASE}}} do x")),
        (
            "%m:%{opus | sonnet} +bob-cli +sase do x",
            format!("%m:%{{opus | sonnet}} %{{{BOB} | {SASE}}} do x"),
        ),
        (
            "+bob-cli\r\n+sase\r\ndo é",
            format!("%{{{BOB} | {SASE}}}\r\ndo é"),
        ),
        (
            "+sase +notes +bob-cli",
            format!("%{{{SASE} | #git:git_notes | {BOB}}}"),
        ),
        (
            "值 +sase x\n---\n+sa +notes y",
            format!("值 +sase x\n---\n%{{{SASE} | #git:git_notes}} y"),
        ),
        (
            "+bob-cli +sase like `+notes +home`",
            format!("%{{{BOB} | {SASE}}} like `+notes +home`"),
        ),
    ] {
        let rewritten = rewrite(text);
        assert_eq!(rewritten, expected, "{text:?}");
        assert_eq!(rewrite(&rewritten), rewritten, "twice: {text:?}");
    }
}

#[test]
fn rewrite_leaves_unlaunchable_text_byte_for_byte() {
    for text in [
        "",
        "do x\r\n",
        "+sase do x",
        "%{+sase | +bob-cli} do x",
        // Unknown, repeated, and provider-less members.
        "+bob-cli +ssae do x",
        "+sase +SASE do x",
        "+sase +sa do x",
        "+sase +home do x",
        // Rewriting only `+sase +notes` would drop `bob-cli` silently.
        "+sase +notes, +bob-cli do x",
        "+sase +notes +bob-cli, do x",
    ] {
        let rewritten = rewrite_project_tag_clusters(text, &catalog());
        assert_eq!(rewritten.text, text, "{text:?}");
        assert!(rewritten.clusters.is_empty(), "{text:?}");
    }
}

#[test]
fn rewritten_clusters_launch_once_per_project() {
    for (text, expected) in [
        (
            "+bob-cli +sase do x",
            vec![format!("{BOB} do x"), format!("{SASE} do x")],
        ),
        (
            "%m:%{opus | sonnet} +bob-cli +sase do x",
            vec![
                format!("%m:opus {BOB} do x"),
                format!("%m:opus {SASE} do x"),
                format!("%m:sonnet {BOB} do x"),
                format!("%m:sonnet {SASE} do x"),
            ],
        ),
    ] {
        let plan = plan_agent_launch_fanout(&rewrite(text), None).unwrap();
        let prompts = plan
            .slots
            .into_iter()
            .map(|slot| slot.prompt)
            .collect::<Vec<_>>();
        assert_eq!(prompts, expected, "{text:?}");
    }
}

#[test]
fn expansion_keeps_clusters_as_typed_and_marks_them() {
    let text = "+bob-cli +sase port +notes\n---\n+sase y";
    let expanded = expand_project_tags(text, &catalog());
    assert_eq!(
        expanded.text,
        format!("+bob-cli +sase port #git:git_notes\n---\n{SASE} y")
    );
    assert_eq!(
        expanded
            .tags
            .iter()
            .map(|tag| tag.in_cluster)
            .collect::<Vec<_>>(),
        vec![true, true, false, false]
    );
    // The entry still says which ref the tag stands for, so callers that
    // ask "does this segment name a workspace" keep getting a yes.
    assert_eq!(expanded.tags[0].replacement.as_deref(), Some(BOB));
    // Expanding rewritten text changes nothing more.
    let rewritten = rewrite("+bob-cli +sase do x");
    assert_eq!(expand_project_tags(&rewritten, &catalog()).text, rewritten);
}

#[test]
fn launchable_targets_report_no_errors() {
    for text in [
        "do x",
        "+sase do x",
        "+bob-cli +sase do x",
        "%auto +bob-cli +sase #pr:foo do x",
        "%m:%{opus | sonnet} +bob-cli +sase do x",
        "+bob-cli +sase #research_swarm: foo",
        "%r:3 +bob-cli +sase do x",
        "+bob-cli +sase do x\n---\n+notes do y",
        "+sase do it like `+bob-cli` does",
        "+sase see\n```\n+bob-cli, +notes\n```",
        "%{+bob-cli | +sase} do x",
        "%{+bob-cli | #gh:my_pr} do x",
        "%{a=+bob-cli | b=#gh:my_pr} do x",
        "%{%m:opus +bob-cli | %m:sonnet +sase} do x",
        "%{pick %{+sase | +bob-cli} | +notes} audit",
        // Only one of these groups picks a project.
        "%{+bob-cli | +sase} %{a | b} do x",
        "%{+bob-cli | +sase} fix %{%m:opus | %m:sonnet}",
        // Groups that share a branch name vary together, so each agent still
        // gets one project. The last pair is linked by the group between.
        "%{x=+sase | y=fast} %{x=slow | y=+bob-cli} do x",
        "%{x= +sase | y=fast} %{x=slow | y= +bob-cli} do x",
        "%{x=#gh:a | y=fast} %{x=slow | y= +bob-cli} do x",
        "%{x= +sase | a} %{x=b | y=c} %{y= +bob-cli | d} do x",
        // Unknown prose tags are plain text.
        "+sase chmod +x it",
        "fix +x, +y",
        "+x, +y",
        // Existing `#`-only behavior is out of scope.
        "#gh:a #gh:b do x",
        "#gh:a %{#gh:b | #gh:c} do x",
        "%{#gh:a | #gh:b} %{#gh:c | #gh:d} do x",
        // The unknown tag is the per-tag check's error.
        "+bob-cli +ssae do x",
    ] {
        assert_eq!(errors(text), vec![], "{text:?}");
    }
}

#[test]
fn unlaunchable_targets_report_code_and_span() {
    use ProjectTagErrorCodeWire::*;
    for (text, expected) in [
        (
            "+sase port the retry logic from +bob-cli",
            vec![(ExtraWorkspaceTarget, "+bob-cli")],
        ),
        (
            "+sase +notes port it from +bob-cli",
            vec![(ExtraWorkspaceTarget, "+bob-cli")],
        ),
        (
            "do +sase then +notes",
            vec![(ExtraWorkspaceTarget, "+notes")],
        ),
        (
            "+sase review #gh:my_pr",
            vec![(ExtraWorkspaceTarget, "#gh:my_pr")],
        ),
        ("+sase +SASE do x", vec![(DuplicateProjectTag, "+SASE")]),
        ("+sase +notes +sa do x", vec![(DuplicateProjectTag, "+sa")]),
        (
            "+sase #gh:my_pr do x",
            vec![(WorkspaceRefBesideTag, "+sase #gh:my_pr")],
        ),
        (
            "#gh:my_pr +sase +notes do x",
            vec![(WorkspaceRefBesideTag, "#gh:my_pr +sase +notes")],
        ),
        (
            "+sase %{+bob-cli | +home} do x",
            vec![(TargetInsideAndOutsideGroup, "+sase")],
        ),
        (
            "%{+bob-cli | +sase} do +home x",
            vec![(TargetInsideAndOutsideGroup, "+home")],
        ),
        (
            "%{+bob-cli | fix %{#gh:a | b}} do #gh:c",
            vec![(TargetInsideAndOutsideGroup, "#gh:c")],
        ),
        // Two groups side by side both pick a project.
        (
            "%{+sase | +bob-cli} %{+notes | +home} do x",
            vec![(TargetInsideAndOutsideGroup, "%{+notes | +home}")],
        ),
        (
            "%{+sase | a} fix %{b | #gh:c}",
            vec![(TargetInsideAndOutsideGroup, "%{b | #gh:c}")],
        ),
        (
            "%{+sase | a} %{+notes | b} %{+home | c} do x",
            vec![
                (TargetInsideAndOutsideGroup, "%{+notes | b}"),
                (TargetInsideAndOutsideGroup, "%{+home | c}"),
            ],
        ),
        (
            "%{x= +sase | y=a} %{x= +notes | y=b} do x",
            vec![(TargetInsideAndOutsideGroup, "%{x= +notes | y=b}")],
        ),
        (
            "%{x= +sase | +notes} %{z= +home | b} do x",
            vec![(TargetInsideAndOutsideGroup, "%{z= +home | b}")],
        ),
        (
            "%{go %{+sase | a} %{+notes | b} | c} do x",
            vec![(TargetInsideAndOutsideGroup, "%{+notes | b}")],
        ),
        (
            "%{+sase +notes | +home} do x",
            vec![(AdjacentTagsInBranch, "+sase +notes")],
        ),
        (
            "%{%m:opus +sase +notes do | +home} x",
            vec![(AdjacentTagsInBranch, "+sase +notes")],
        ),
        (
            "%{do +sase or +notes | +home} x",
            vec![(ExtraWorkspaceTarget, "+notes")],
        ),
        (
            "+bob-cli, +sase do x",
            vec![(CommaJoinedProjectTags, "+bob-cli, +sase")],
        ),
        (
            "+bob-cli,+sase do x",
            vec![(CommaJoinedProjectTags, "+bob-cli,+sase")],
        ),
        (
            "+bob-cli +sase +notes, do x",
            vec![(CommaJoinedProjectTags, "+bob-cli +sase +notes")],
        ),
        // Each segment is checked on its own; spans stay absolute.
        (
            "é +sase\r\n---\r\n%auto +sase +Sase y\r\n---\r\n+notes z",
            vec![(DuplicateProjectTag, "+Sase")],
        ),
    ] {
        let expected = expected
            .into_iter()
            .map(|(code, source)| (code, source.to_string()))
            .collect::<Vec<_>>();
        assert_eq!(errors(text), expected, "{text:?}");
    }
}

#[test]
fn error_messages_show_the_fix() {
    for (text, fragments) in [
        (
            "+sase port it from +bob-cli",
            vec!["`+bob-cli`", "`+sase`", "side by side", "backticks"],
        ),
        ("+sase +SASE do x", vec!["`+SASE`", "`%repeat:2`"]),
        ("+sase #gh:my_pr do x", vec!["`%{+sase | #gh:my_pr}`"]),
        (
            "+sase %{+bob-cli | +home} do x",
            vec!["`+sase`", "`%{+bob-cli | +home}`", "not both"],
        ),
        (
            "%{+sase | +notes} %{+bob-cli | +home} do x",
            vec!["`%{+sase | +notes}`", "`%{+bob-cli | +home}`", "same group"],
        ),
        ("%{+sase +notes | +home} do x", vec!["`+sase | +notes`"]),
        ("+bob-cli, +sase do x", vec!["`+bob-cli +sase`"]),
    ] {
        let found = messages(text);
        assert_eq!(found.len(), 1, "{text:?}: {found:?}");
        for fragment in fragments {
            assert!(found[0].contains(fragment), "{fragment}: {}", found[0]);
        }
    }
}

#[test]
fn error_codes_spell_the_same_on_the_wire_and_in_rust() {
    use ProjectTagErrorCodeWire::*;
    for code in [
        DuplicateProjectTag,
        WorkspaceRefBesideTag,
        ExtraWorkspaceTarget,
        TargetInsideAndOutsideGroup,
        AdjacentTagsInBranch,
        CommaJoinedProjectTags,
    ] {
        assert_eq!(serde_json::to_value(code).unwrap(), code.as_str());
    }
}

#[test]
fn duplicate_check_compares_targets_not_spellings() {
    // Two projects that differ only in case are two projects.
    let targets: Vec<ProjectTagTargetWire> = vec![
        target("k1", "Sase", &[], Some("gh")),
        target("k2", "sase", &[], Some("gh")),
    ];
    assert!(project_tag_errors("+Sase +sase do x", &targets, &[]).is_empty());
    assert_eq!(
        rewrite_project_tag_clusters("+Sase +sase do x", &targets).text,
        "%{#gh:k1 | #gh:k2} do x"
    );
}
