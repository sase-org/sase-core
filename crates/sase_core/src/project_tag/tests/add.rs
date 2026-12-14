//! Add mode: what the add key does to each prompt shape.

use crate::editor::CompletionAcceptStatusWire;

use super::super::{
    add_project_tag_selection, apply_project_tag_selection, project_tag_errors,
    project_tag_trigger, rewrite_project_tag_clusters, ProjectTagApplyWire,
};
use super::catalog;

fn workflows() -> Vec<String> {
    vec!["gh".to_string(), "git".to_string()]
}

/// Accept `insertion` at the `‸` marker in Add mode.
fn accept(marked: &str, insertion: &str) -> ProjectTagApplyWire {
    let cursor = marked.find('‸').unwrap();
    let text = marked.replace('‸', "");
    let trigger = project_tag_trigger(&text, cursor)
        .unwrap_or_else(|| panic!("expected trigger for {marked:?}"));
    add_project_tag_selection(
        &text,
        (trigger.start, trigger.end),
        insertion,
        &workflows(),
        &catalog(),
    )
}

/// The new prompt with the caret marked as `‸`.
fn marked(applied: &ProjectTagApplyWire) -> String {
    let mut text = applied.text.clone();
    text.insert(applied.cursor, '‸');
    text
}

fn add(prompt: &str, insertion: &str) -> String {
    let applied = accept(prompt, insertion);
    assert_eq!(
        (applied.status, &applied.message),
        (CompletionAcceptStatusWire::Applied, &None),
        "{prompt:?}"
    );
    marked(&applied)
}

fn refusal(prompt: &str, insertion: &str) -> String {
    let applied = accept(prompt, insertion);
    assert_eq!(
        applied.status,
        CompletionAcceptStatusWire::Refused,
        "{prompt:?}"
    );
    assert_eq!(marked(&applied), prompt, "{prompt:?} changed");
    applied.message.unwrap()
}

#[test]
fn add_puts_the_tag_after_the_last_leading_one() {
    for (prompt, expected) in [
        ("+bob-cli do x +sa‸", "+bob-cli +sase ‸do x "),
        ("+bob-cli +sa‸", "+bob-cli +sase ‸"),
        ("+bob-cli +sa‸ do x", "+bob-cli +sase ‸do x"),
        ("+bob-cli +notes do x +sa‸", "+bob-cli +notes +sase ‸do x "),
        // The query sits inside the cluster, before its last tag.
        ("+bob-cli +sa‸ +notes do x", "+bob-cli +notes +sase ‸do x"),
        ("+sa‸ +bob-cli do x", "+bob-cli +sase ‸do x"),
        // Directives and whole groups may come first.
        (
            "%auto %m:%{opus | sonnet} +bob-cli do x +sa‸",
            "%auto %m:%{opus | sonnet} +bob-cli +sase ‸do x ",
        ),
        (
            "%{Fix | Add} +bob-cli it +sa‸",
            "%{Fix | Add} +bob-cli +sase ‸it ",
        ),
        // Line breaks around the cluster survive.
        ("+bob-cli\ndo x +sa‸", "+bob-cli +sase ‸\ndo x "),
        ("+bob-cli\r\ndo x +sa‸", "+bob-cli +sase ‸\r\ndo x "),
        ("+bob-cli\n+sa‸\n\ndo x", "+bob-cli\n+sase ‸\n\ndo x"),
        ("+bob-cli\n+sa‸ do x", "+bob-cli\n+sase ‸do x"),
        ("+bob-cli\tdo x +sa‸", "+bob-cli\t+sase ‸do x "),
        ("+bob-cli é +sa‸ ü", "+bob-cli +sase ‸é ü"),
        // Tags in code spans are mentions, not targets.
        (
            "+bob-cli do it like `+notes` does +sa‸",
            "+bob-cli +sase ‸do it like `+notes` does ",
        ),
        // Segments are independent.
        (
            "+notes a\n---\n+bob-cli b +sa‸\n---\n+sase c",
            "+notes a\n---\n+bob-cli +sase ‸b \n---\n+sase c",
        ),
    ] {
        assert_eq!(add(prompt, "+sase "), expected, "{prompt:?}");
    }
}

#[test]
fn repeated_adds_build_one_launchable_cluster() {
    let mut prompt = "Fix the tests".to_string();
    for (query, insertion) in
        [("+bo", "+bob-cli "), ("+sa", "+sase "), ("+no", "+notes ")]
    {
        let caret = prompt.find('‸').unwrap_or(0);
        prompt = prompt.replace('‸', "");
        prompt.insert_str(caret, &format!("{query}‸ "));
        prompt = add(&prompt, insertion);
    }
    assert_eq!(prompt, "+bob-cli +sase +notes ‸Fix the tests");
    let text = prompt.replace('‸', "");
    assert_eq!(project_tag_errors(&text, &catalog(), &workflows()), vec![]);
    assert_eq!(
        rewrite_project_tag_clusters(&text, &catalog()).text,
        "%{#git:gh_bobs-org__bob-cli | #gh:gh_sase-org__sase | \
         #git:git_notes} Fix the tests"
    );
}

#[test]
fn add_without_a_target_is_a_replace() {
    for prompt in [
        "+sa‸",
        "+sa‸ do x",
        "do x +sa‸",
        "\n do x +sa‸\n",
        "%auto %m:%{opus | sonnet} do x +sa‸",
        "%{Fix | Add} it +sa‸",
        "---\ntitle: +notes\n---\ndo x +sa‸",
        "+notes a\n---\ndo x +sa‸",
        "# Heading +sa‸",
        "chmod +x file +sa‸",
        // Inside a branch, the branch is the edit boundary.
        "%{+bob-cli | +sa‸}",
        "%{+bob-cli | +sa‸} +notes",
    ] {
        let cursor = prompt.find('‸').unwrap();
        let text = prompt.replace('‸', "");
        let trigger = project_tag_trigger(&text, cursor).unwrap();
        let replaced = apply_project_tag_selection(
            &text,
            (trigger.start, trigger.end),
            "+sase ",
            &workflows(),
            &catalog(),
        );
        assert_eq!(accept(prompt, "+sase "), replaced, "{prompt:?}");
        assert!(replaced.text.contains("+sase "), "{prompt:?}");
    }
}

#[test]
fn add_reports_a_project_that_is_already_there() {
    for (prompt, expected, spelling) in [
        ("+sase do x +sa‸", "+sase do x ‸", ""),
        ("+sase +sa‸ do x", "+sase ‸do x", ""),
        ("+bob-cli +sase do x +sa‸", "+bob-cli +sase do x ‸", ""),
        ("+SASE do x +sa‸", "+SASE do x ‸", ""),
        // An alias names the same project.
        ("+sa do x +sas‸", "+sa do x ‸", " as +sa"),
        ("fix the +sase tests +sa‸", "fix the +sase tests ‸", ""),
        (
            "%{+bob-cli | +sase} do x +sa‸",
            "%{+bob-cli | +sase} do x ‸",
            "",
        ),
    ] {
        let applied = accept(prompt, "+sase ");
        assert_eq!(
            applied.status,
            CompletionAcceptStatusWire::AlreadyPresent,
            "{prompt:?}"
        );
        assert_eq!(
            applied.message,
            Some(format!("+sase is already included{spelling}")),
            "{prompt:?}"
        );
        assert_eq!(marked(&applied), expected, "{prompt:?}");
    }
}

#[test]
fn add_refuses_prompts_that_could_not_launch() {
    for (prompt, reason) in [
        (
            "#git:foo do x +sa‸",
            "A `#` ref cannot sit beside a project tag. To run the prompt \
             once in each, use `%{+sase | #git:foo}`",
        ),
        (
            "fix #git:foo now +sa‸",
            "Only one workspace target is allowed per agent, found `+sase` \
             and `#git:foo`. Use backticks to mention one without targeting it",
        ),
        (
            "port it from +bob-cli +sa‸",
            "Found `+bob-cli` after `+sase`. Put project tags side by side at \
             the start of the prompt to run it once in each, or use backticks \
             to mention a project",
        ),
        (
            "+notes port it from +bob-cli +sa‸",
            "Found `+bob-cli` after `+notes`. Put project tags side by side \
             at the start of the prompt to run it once in each, or use \
             backticks to mention a project",
        ),
        (
            "%{+bob-cli | +notes} do x +sa‸",
            "`+sase` picks a workspace outside `%{+bob-cli | +notes}`, which \
             picks one too. Use one form, not both",
        ),
        (
            "+bob-cli, +sa‸",
            "Separate project tags with spaces, not commas: `+sase +bob-cli`",
        ),
    ] {
        assert_eq!(refusal(prompt, "+sase "), reason, "{prompt:?}");
    }
    // A problem in another segment is not this segment's problem.
    assert_eq!(
        add("+notes a +bob-cli\n---\n+notes b +sa‸", "+sase "),
        "+notes a +bob-cli\n---\n+notes +sase ‸b "
    );
}

#[test]
fn a_row_that_is_not_a_tag_replaces_when_there_is_no_target() {
    for (prompt, expected) in [
        ("+sa‸", "#gh:my_pr ‸"),
        ("do x +sa‸", "#gh:my_pr ‸do x "),
        ("%auto do x +sa‸", "%auto #gh:my_pr ‸do x "),
        ("%{Fix | Add} it +sa‸", "#gh:my_pr ‸%{Fix | Add} it "),
        // None of these is a target of this segment.
        (
            "+notes a\n---\ndo x +sa‸",
            "+notes a\n---\n#gh:my_pr ‸do x ",
        ),
        (
            "do it like `+notes` does +sa‸",
            "#gh:my_pr ‸do it like `+notes` does ",
        ),
        ("chmod +x file +sa‸", "#gh:my_pr ‸chmod +x file "),
    ] {
        assert_eq!(add(prompt, "#gh:my_pr "), expected, "{prompt:?}");
    }
}

#[test]
fn add_refuses_to_join_a_project_and_a_row_that_is_not_a_tag() {
    for insertion in ["#gh:my_pr ", "#git:odd-name- ", "+odd- "] {
        for prompt in [
            "+bob-cli do x +sa‸",
            "port it from +bob-cli +sa‸",
            "#git:foo do x +sa‸",
            "%{+bob-cli | +notes} do x +sa‸",
            "%{#gh:a|#gh:b} do x +sa‸",
        ] {
            let message = refusal(prompt, insertion);
            assert!(
                message.contains(&format!(
                    "`{}` is not a project tag",
                    insertion.trim_end()
                )),
                "{prompt:?}: {message}"
            );
        }
    }
    // A branch holds one target of either spelling, so it takes the row.
    assert_eq!(
        add("%{+bob-cli | +sa‸}", "#gh:my_pr "),
        "%{+bob-cli | #gh:my_pr ‸}"
    );
}

#[test]
fn a_stale_trigger_span_is_refused_in_both_modes() {
    for span in [(0, 3), (2, 1), (4, 99)] {
        for accept in [apply_project_tag_selection, add_project_tag_selection] {
            let applied =
                accept("do x", span, "+sase ", &workflows(), &catalog());
            assert_eq!(applied.status, CompletionAcceptStatusWire::Refused);
            assert_eq!(applied.text, "do x");
            assert!(applied.cursor <= 4);
        }
    }
}
