use super::*;
use crate::agent_launch::plan_agent_launch_fanout;
use crate::editor::wire::{DiagnosticSeverity, EditorDiagnostic};
use crate::editor::DIRECTIVES;

const CUT: &str = "fork_cut_by_step";
const DROPPED: &str = "step_read_as_frontmatter";
const EMPTY: &str = "empty_fork_branch";

fn analyze(text: &str) -> SaseBlockAnalysisWire {
    analyze_sase_block_with_options(
        text,
        &SaseBlockCatalogsWire::default(),
        true,
    )
}

fn found(text: &str, code: &str) -> Vec<EditorDiagnostic> {
    let mut diagnostics = analyze(text).diagnostics;
    diagnostics.retain(|diagnostic| diagnostic.code == code);
    diagnostics
}

fn codes(text: &str) -> Vec<String> {
    let diagnostics = analyze(text).diagnostics;
    diagnostics.into_iter().map(|d| d.code).collect()
}

/// `(line, character)` of both ends of a message's range.
fn ends(diagnostic: &EditorDiagnostic) -> ((u32, u32), (u32, u32)) {
    let range = diagnostic.range;
    (
        (range.start.line, range.start.character),
        (range.end.line, range.end.character),
    )
}

#[test]
fn recipes_split_into_the_steps_that_launch_plans() {
    for (text, count) in [
        ("a", 1),
        ("a\n---\nb", 2),
        ("a\n ---\nb", 2),
        ("a\n\t--- \t\nb", 2),
        ("a\n\u{a0}---\nb", 2),
        ("a\n---\n---\nb", 2),
        ("a\n---\n\n  \n---\nb", 2),
        ("a\n---", 1),
        ("a\n---\n", 1),
        ("---\na", 1),
        ("a\r\n---\r\nb", 2),
        ("a\r\n  ---  \r\nb\r\n---\r\n", 2),
        ("a\n----\nb", 1),
        ("a\n--- b\nc", 1),
        ("```\na\n---\nb\n```\n---\nc", 2),
        ("~~~md\n---\n~~~", 1),
        ("a\n%macros_enabled:false\n---\n%macros_enabled:true\nb", 2),
        ("%{ a\n---\nb }", 2),
        ("h\u{e9}llo \u{1F642}\n ---\nw\u{f6}rld", 2),
        // A `---` pair at the top.
        ("---\nExplain caching.\n---\nCompare.", 2),
        ("---\nExplain: caching.\n---\nCompare.", 1),
        ("---\n%m:opus Explain.\n---\nCompare.", 1),
        (" ---\r\nname: x\r\n ---\r\na\r\n---\r\nb", 2),
        ("---\nname: x\n---\n---\nb: c\n---\nz", 2),
        ("\n---\na: b\n---\nc", 2),
    ] {
        let planned = plan_agent_launch_fanout(text, Some("multi_prompt"))
            .unwrap()
            .slots
            .into_iter()
            .map(|slot| slot.prompt)
            .collect::<Vec<_>>();
        let scanned = scan_sase_block(text);
        let steps = scanned
            .segments
            .iter()
            .map(|step| text[step.start..step.end].trim())
            .filter(|step| !step.is_empty())
            .collect::<Vec<_>>();
        assert_eq!(steps, planned, "{text:?}");
        assert_eq!(steps.len(), count, "{text:?}");
        assert_eq!(analyze(text).step_count, count, "{text:?}");
        assert_eq!(scanned.separators.len() + 1, scanned.segments.len());
        for line in &scanned.separators {
            assert_eq!(text[line.start..line.end].trim(), "---", "{text:?}");
        }
    }
}

#[test]
fn a_step_line_that_cuts_a_fork_is_an_error() {
    for (text, close, range) in [
        ("%{ foo\n---\nbar }", "}", ((0, 0), (1, 3))),
        ("Say %{ a | b\n  ---  \nc", "}", ((0, 4), (1, 5))),
        ("a\r\n%(x,\r\n---\r\ny)", ")", ((1, 0), (2, 3))),
        ("\u{1F642} %m:%{opus |\n---\nsonnet}", "}", ((0, 6), (1, 3))),
        ("%{ a %{ b | c\n---\nd } }", "}", ((0, 0), (1, 3))),
    ] {
        let messages = found(text, CUT);
        assert_eq!(messages.len(), 1, "{text:?}: {:?}", codes(text));
        assert_eq!(messages[0].severity, DiagnosticSeverity::Error);
        assert_eq!(
            messages[0].message,
            format!(
                "`---` starts a new step, so it cuts this fork in two. Close it with `{close}` first."
            )
        );
        assert_eq!(ends(&messages[0]), range, "{text:?}");
        assert!(found(text, "unclosed_alternation").is_empty(), "{text:?}");
        assert!(scan_sase_block(text)
            .alternations
            .iter()
            .all(|fork| fork.close.is_none()));
    }
    // A step line can't cut a fork whose outer fork closed before it.
    let text = "%{ a %( b | c }\n---\nd";
    assert_eq!(codes(text), ["unclosed_alternation"]);
    assert_eq!(
        ends(&found(text, "unclosed_alternation")[0]),
        ((0, 5), (1, 0))
    );
    // Without a later step line, the fork is just unclosed.
    assert_eq!(codes("a\n---\n%{ b | c"), ["unclosed_alternation"]);
    for text in [
        "%{ a | b }\n---\n%{ c | d }",
        "%{ a\n| b }\n---\nc",
        "%{ a\n```\n---\n```\n| b }",
    ] {
        assert_eq!(codes(text), Vec::<String>::new(), "{text:?}");
    }
}

#[test]
fn forks_and_arguments_keep_their_offsets_in_later_steps() {
    let text = "h\u{e9}\n---\n%{fast=%m:opus | slow=`a|b`}\n---\n%wait x";
    let scanned = scan_sase_block(text);
    let fork = &scanned.alternations[0];
    assert_eq!(&text[fork.marker_start..fork.opener_end], "%{");
    assert_eq!(&text[fork.close.unwrap()..fork.close.unwrap() + 1], "}");
    assert_eq!(fork.separators.len(), 1);
    assert_eq!(&text[fork.separators[0]..fork.separators[0] + 1], "|");
    let names = fork
        .branch_names
        .iter()
        .map(|&(start, end)| &text[start..end])
        .collect::<Vec<_>>();
    assert_eq!(names, ["fast", "slow"]);
    assert_eq!(scanned.directives[0].args[0].value, "opus");
    // A call ends with its step too, as it does when launch parses the step.
    assert_eq!(codes("#foo(a\n---\nb)"), ["unclosed_macro_call"]);
    assert_eq!(codes("%id(a\n---\nb)"), ["unclosed_directive"]);
}

#[test]
fn a_first_step_read_as_frontmatter_is_an_error() {
    for text in [
        "---\nExplain: caching.\n---\nCompare.",
        "---\n%m:opus Explain.\n---\nCompare.",
        " ---\r\n%m:opus Explain.\r\n---\r\n%m:haiku Compare.",
        "---\nname: x\nExplain: caching.\n---\nCompare.",
        "---\n# Goal: x\n---\nCompare.",
        "---\nSee\n  name: x\n---\n",
    ] {
        assert_eq!(codes(text), [DROPPED], "{text:?}");
        let message = &found(text, DROPPED)[0];
        assert_eq!(message.severity, DiagnosticSeverity::Error);
        assert_eq!(
            message.message,
            "This `---` pair is read as frontmatter, so your first step won't run. Delete the first `---`."
        );
        let indent = text.find('-').unwrap() as u32;
        assert_eq!(ends(message), ((0, indent), (0, indent + 3)), "{text:?}");
    }
    for text in [
        "---\nExplain caching.\n---\nCompare.",
        "---\nname: x\n---\nCompare.",
        "---\nname: x\ninput:\n  target: word\ntags:\n- a\n\n---\n%m:opus Go.",
        "---\n\"description\": uses %m:opus and %{ a |\n---\n%m:haiku Go.",
        "---\ninput: {a: [\n---\nCompare.",
        "---\nExplain: caching.\nCompare.",
        "First.\n---\nExplain: caching.\n---\nCompare.",
    ] {
        assert_eq!(codes(text), Vec::<String>::new(), "{text:?}");
    }
}

#[test]
fn an_empty_branch_is_a_warning_over_its_caret_positions() {
    let plain = "This branch is empty.";
    let model =
        "This branch is empty, so the next word on the line becomes the model.";
    let effort = "This branch is empty, so the next word on the line becomes the effort.";
    for (text, message, range) in [
        ("%{ a |  }", plain, (6, 8)),
        ("%{ | a }", plain, (2, 3)),
        ("%{a|}", plain, (3, 4)),
        ("%{|a}", plain, (1, 2)),
        ("%(a, )", plain, (4, 5)),
        ("%{ }", plain, (2, 3)),
        ("%m:%{ }", plain, (5, 6)),
        ("%{a | b=}", plain, (5, 8)),
        ("\u{1F642} %{ a | }", plain, (9, 10)),
        ("%m:%{opus | } Fix it", model, (11, 12)),
        ("%model:%{ | opus} Fix", model, (9, 10)),
        ("%e:%{high | } Fix", effort, (11, 12)),
        ("%{x | %m:%{opus | }}", model, (17, 18)),
    ] {
        let messages = found(text, EMPTY);
        assert_eq!(messages.len(), 1, "{text:?}: {:?}", codes(text));
        assert_eq!(messages[0].severity, DiagnosticSeverity::Warning);
        assert_eq!(messages[0].message, message, "{text:?}");
        let ((_, start), (_, end)) = ends(&messages[0]);
        assert_eq!((start, end), range, "{text:?}");
    }
    assert_eq!(found("%{ | a | }", EMPTY).len(), 2);
    for text in [
        "%{ foo }",
        "%{ a | b }",
        "%{ \"\" | b }",
        "%m:%{opus | sonnet}",
        "`%{ a | }`",
        "```\n%{ a | }\n```",
    ] {
        assert!(found(text, EMPTY).is_empty(), "{text:?}");
    }
}

#[test]
fn single_worker_callers_still_refuse_every_step_line() {
    for (text, lines) in [
        ("---\nname: x\n---\nFix it", vec![0, 2]),
        ("---\nname: x\n---\nFix it\n ---\nb", vec![0, 2, 4]),
        ("a\n---\nb", vec![1]),
    ] {
        let analysis =
            analyze_sase_block(text, &SaseBlockCatalogsWire::default());
        let refused = analysis
            .diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.code == "raw_segment_separator")
            .map(|diagnostic| diagnostic.range.start.line)
            .collect::<Vec<_>>();
        assert_eq!(refused, lines, "{text:?}");
    }
}

#[test]
fn recipes_hide_exactly_the_directives_without_a_usable_form() {
    let refused = DIRECTIVES
        .iter()
        .map(|directive| directive.name)
        .filter(|name| sase_block_refuses_directive(name))
        .collect::<Vec<_>>();
    assert_eq!(refused, ["clan", "dispatch", "proc", "repeat"]);
    for (text, expected) in [
        ("%if(should_run=true)", false),
        ("%if::\n\n```bash\n\n```", true),
        ("%id:build", false),
        ("%id(build, clan=c)", true),
        ("%wait", false),
    ] {
        assert_eq!(sase_block_refuses(text), expected, "{text:?}");
    }
}
