use super::wire::*;
use super::{analyze_sase_block, analyze_sase_block_request};
use crate::editor::wire::DiagnosticSeverity;
use crate::editor::wire::MacroInputHint;

const CONFLICT: &str = "multiple_models_in_sase_block";

fn bodies(pairs: &[(&str, &str)]) -> SaseBlockCatalogsWire {
    SaseBlockCatalogsWire {
        macro_bodies: pairs
            .iter()
            .map(|(name, body)| (name.to_string(), body.to_string()))
            .collect(),
        ..Default::default()
    }
}

fn analyze(text: &str, pairs: &[(&str, &str)]) -> SaseBlockAnalysisWire {
    analyze_sase_block(text, &bodies(pairs))
}

fn conflicts(analysis: &SaseBlockAnalysisWire) -> usize {
    analysis
        .diagnostics
        .iter()
        .filter(|diagnostic| diagnostic.code == CONFLICT)
        .count()
}

#[test]
fn model_typed_argument_alone_does_not_set_the_model() {
    let mut catalogs = bodies(&[("grill", "Ask {{ models }} to review.")]);
    catalogs.macros = vec![serde_json::from_value(serde_json::json!({
        "name": "grill",
        "display_label": "grill",
        "insertion": "#grill",
        "reference_prefix": "#",
        "source_bucket": "test",
        "tags": [],
        "inputs": [MacroInputHint {
            name: "models".to_string(),
            r#type: "word".to_string(),
            description: None,
            required: false,
            default_display: None,
            position: 0,
            repeatable: true,
            keyword_only: false,
            choices: Vec::new(),
            named_type: Some("model".to_string()),
            value_role: Some("model".to_string()),
        }],
        "is_skill": false,
    }))
    .unwrap()];

    let reviewed = analyze_sase_block("#grill:opus,sonnet #plan", &catalogs);
    assert!(!reviewed.macros[0].sets_model);
    assert!(!reviewed.sets_model);

    let both = analyze_sase_block("%m:sonnet #grill:opus #plan", &catalogs);
    assert!(both.sets_model);
    assert!(!both.macros[0].sets_model);
    assert_eq!(conflicts(&both), 0);
}

#[test]
fn body_directive_sets_the_model_directly_and_through_a_nested_call() {
    let pairs = [
        ("m_opus", "%model:opus"),
        ("pick", "%m:{{ model }}\nGo."),
        ("wrapper", "Read this first.\n#m_opus\n"),
        ("plain", "No model here."),
    ];
    let analysis = analyze("#m_opus", &pairs);
    assert!(analysis.macros[0].sets_model && analysis.sets_model);
    assert!(analyze("#pick:sonnet", &pairs).sets_model);
    assert!(analyze("#wrapper", &pairs).sets_model);
    assert!(!analyze("#plain", &pairs).sets_model);
}

#[test]
fn request_without_bodies_still_parses_and_sets_nothing() {
    let request: SaseBlockAnalyzeRequestWire =
        serde_json::from_value(serde_json::json!({"text": "#m_opus #plan"}))
            .unwrap();
    assert!(request.macro_bodies.is_empty());
    let analysis = analyze_sase_block_request(&request);
    assert!(!analysis.sets_model);
    assert_eq!(conflicts(&analysis), 0);

    let with_bodies = SaseBlockAnalyzeRequestWire {
        text: "#m_opus".to_string(),
        macro_bodies: bodies(&[("m_opus", "%m:opus")]).macro_bodies,
        ..Default::default()
    };
    assert!(analyze_sase_block_request(&with_bodies).sets_model);
}

#[test]
fn macro_cycles_end_and_keep_their_facts() {
    let pairs = [("a", "%m:opus\n#b"), ("b", "#a"), ("c", "#c")];
    assert!(analyze("#a", &pairs).sets_model);
    assert!(analyze("#b", &pairs).sets_model);
    assert!(!analyze("#c", &pairs).sets_model);
    // Both roots in one block must not poison each other.
    let both = analyze("#a #b", &pairs);
    assert!(both.macros.iter().all(|call| call.sets_model));
}

#[test]
fn literal_and_argument_directives_do_not_set_the_model() {
    let pairs = [
        ("fenced", "Example:\n```\n%m:opus\n#m_opus\n```\n"),
        ("inline", "Write `%model:opus` or ` %m:opus `."),
        ("quoted", "#note(\"%m:opus\")"),
        ("comment", "{# %m:opus #}\nGo."),
        ("note", "{{ text }}"),
        ("m_opus", "%m:opus"),
    ];
    for name in ["fenced", "inline", "quoted", "comment"] {
        assert!(!analyze(&format!("#{name}"), &pairs).sets_model, "{name}");
    }
}

#[test]
fn one_worker_cannot_receive_two_models() {
    let pairs = [
        ("m_opus", "%m:opus"),
        ("m_sonnet", "%m:sonnet"),
        ("twice", "%m:opus\n#m_sonnet"),
        ("wrapper", "#m_opus"),
    ];
    for text in [
        "%m:opus %m:sonnet",
        "%m:sonnet #m_opus #plan",
        "#m_opus %m:sonnet",
        "#m_opus #m_sonnet",
        "%m:sonnet #wrapper",
        "#twice",
    ] {
        assert_eq!(conflicts(&analyze(text, &pairs)), 1, "{text}");
    }
    for text in ["%m:opus #plan", "#m_opus #plan", "#wrapper"] {
        assert_eq!(conflicts(&analyze(text, &pairs)), 0, "{text}");
    }
    let analysis = analyze("%m:sonnet #m_opus", &pairs);
    let diagnostic = analysis
        .diagnostics
        .iter()
        .find(|diagnostic| diagnostic.code == CONFLICT)
        .unwrap();
    assert_eq!(diagnostic.range, analysis.macros[0].range);
    assert_eq!(diagnostic.severity, DiagnosticSeverity::Error);
}

#[test]
fn conditional_bodies_set_the_model_but_never_prove_a_conflict() {
    let pairs = [
        ("maybe", "{% if model %}%m:{{ model }}{% endif %}\nGo."),
        ("outer", "#maybe"),
        ("guarded", "{% if x %}#m_opus{% endif %}"),
        ("m_opus", "%m:opus"),
        ("fan", "%{%m:opus | %m:sonnet}"),
    ];
    for name in ["maybe", "outer", "guarded", "fan"] {
        let analysis = analyze(&format!("%m:sonnet #{name}"), &pairs);
        assert!(analysis.macros[0].sets_model, "{name}");
        assert_eq!(conflicts(&analysis), 0, "{name}");
    }
    let block = "{% if x %}\n%m:opus\n{% else %}\n%m:sonnet\n{% endif %}";
    assert_eq!(conflicts(&analyze(block, &pairs)), 0);
}

#[test]
fn swarm_members_keep_independent_models() {
    let pairs = [
        ("swarm", "%m:opus\nOne.\n---\n%m:sonnet\nTwo."),
        ("quiet_lead", "One.\n---\n%m:sonnet\nTwo."),
        ("framed", "\n---\n%m:opus\nOne.\n---\nTwo."),
        ("broken_member", "One.\n---\n%m:opus\n%m:sonnet\nTwo."),
    ];
    let swarm = analyze("#swarm", &pairs);
    assert!(swarm.sets_model);
    assert_eq!(conflicts(&swarm), 0);
    // Block text joins the first member only.
    assert_eq!(conflicts(&analyze("%m:haiku #swarm", &pairs)), 1);
    assert_eq!(conflicts(&analyze("%m:haiku #quiet_lead", &pairs)), 0);
    assert_eq!(conflicts(&analyze("%m:haiku #framed", &pairs)), 1);
    assert_eq!(conflicts(&analyze("#broken_member", &pairs)), 1);
}
