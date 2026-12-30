//! Decide which called macros set a worker's own model.
//!
//! A macro sets the model when its body does: the body holds a top-level
//! `%model` directive, or calls a macro whose body does. An input that merely
//! *accepts* a model name (a reviewer, say) proves nothing.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::editor::exclusion::jinja_tag_ranges;

use super::analyze::{is_directive_like_typed_token, is_static_if_directive};
use super::scan::scan_sase_block;
use super::wire::{SaseBlockDirectiveWire, SaseBlockScanWire};

const MODEL_DIRECTIVE: &str = "model";
const JINJA_STATEMENT: &str = "{%";

/// How one called macro affects the workers it launches.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct MacroModelFacts {
    /// Some body on the call path holds a model directive.
    pub sets_model: bool,
    /// Model directives the calling worker is certain to receive.
    ///
    /// Text around a call joins the first segment of its expansion, so later
    /// segments are separate workers and do not count here.
    pub certain_setters: usize,
    /// A later segment of the expansion is certain to receive two models.
    pub member_conflict: bool,
    /// The body, or a body it calls, expands to more than one step or fans out.
    pub multi_step: bool,
    /// The body, or a body it calls, carries an unsupported `%if` directive
    /// (such as a `%if::` script guard).
    pub has_script_if: bool,
    /// The body, or a body it calls, carries a `%proc` directive.
    pub has_proc: bool,
}

/// One macro body, reduced to what decides its model and shape facts.
struct BodyScan {
    segments: Vec<BodySegment>,
    /// The body may emit fewer directives than its source shows.
    conditional: bool,
    /// The body directly has more than one non-blank step or top-level fan-out.
    multi_step: bool,
    /// The body directly carries a non-static `%if` directive.
    has_script_if: bool,
    /// The body directly carries a `%proc` directive.
    has_proc: bool,
}

#[derive(Default)]
struct BodySegment {
    model_directives: usize,
    calls: Vec<String>,
}

/// Lazily scans macro bodies and answers model questions about calls.
pub(super) struct MacroModelIndex<'a> {
    bodies: &'a BTreeMap<String, String>,
    scans: HashMap<&'a str, BodyScan>,
}

impl<'a> MacroModelIndex<'a> {
    pub fn new(bodies: &'a BTreeMap<String, String>) -> Self {
        Self {
            bodies,
            scans: HashMap::new(),
        }
    }

    /// Return the model facts of a call to `name`.
    pub fn facts(&mut self, name: &str) -> MacroModelFacts {
        let Some(root) = self.scan_reachable(name) else {
            return MacroModelFacts::default();
        };
        // Settled facts are only valid for this root: a body first met inside
        // a cycle sees its caller as empty.
        resolve(root, &self.scans, &mut HashSet::new(), &mut HashMap::new())
    }

    fn scan_reachable(&mut self, name: &str) -> Option<&'a str> {
        let (root, _) = self.bodies.get_key_value(name)?;
        let mut pending = vec![root.as_str()];
        while let Some(current) = pending.pop() {
            if self.scans.contains_key(current) {
                continue;
            }
            let scan = scan_body(&self.bodies[current]);
            for call in scan.segments.iter().flat_map(|seg| &seg.calls) {
                if let Some((called, _)) = self.bodies.get_key_value(call) {
                    pending.push(called.as_str());
                }
            }
            self.scans.insert(current, scan);
        }
        Some(root.as_str())
    }
}

/// Whether a top-level directive sets the model of the worker it reaches.
pub(super) fn is_model_directive(directive: &SaseBlockDirectiveWire) -> bool {
    directive.canonical_name == MODEL_DIRECTIVE
}

/// Whether `text` may emit fewer directives than its source shows.
pub(super) fn is_conditional(text: &str, scan: &SaseBlockScanWire) -> bool {
    text.contains(JINJA_STATEMENT) || !scan.alternations.is_empty()
}

fn resolve<'a>(
    name: &'a str,
    scans: &'a HashMap<&'a str, BodyScan>,
    active: &mut HashSet<&'a str>,
    settled: &mut HashMap<&'a str, MacroModelFacts>,
) -> MacroModelFacts {
    if let Some(facts) = settled.get(name) {
        return *facts;
    }
    let Some(scan) = scans.get(name) else {
        return MacroModelFacts::default();
    };
    if !active.insert(name) {
        return MacroModelFacts::default();
    }
    let mut facts = MacroModelFacts {
        multi_step: scan.multi_step,
        has_script_if: scan.has_script_if,
        has_proc: scan.has_proc,
        ..MacroModelFacts::default()
    };
    for (index, segment) in scan.segments.iter().enumerate() {
        let mut setters = segment.model_directives;
        facts.sets_model |= setters > 0;
        for call in &segment.calls {
            let called = resolve(call, scans, active, settled);
            facts.sets_model |= called.sets_model;
            facts.member_conflict |= called.member_conflict;
            facts.multi_step |= called.multi_step;
            facts.has_script_if |= called.has_script_if;
            facts.has_proc |= called.has_proc;
            setters = setters.saturating_add(called.certain_setters);
        }
        if index == 0 {
            facts.certain_setters = setters;
        } else {
            facts.member_conflict |= setters > 1;
        }
    }
    if scan.conditional {
        facts.certain_setters = 0;
        facts.member_conflict = false;
    }
    active.remove(name);
    settled.insert(name, facts);
    facts
}

fn scan_body(body: &str) -> BodyScan {
    let blanked = blank_jinja_statements(body);
    let scanned = scan_sase_block(&blanked);
    let mut segments = scanned
        .segments
        .iter()
        .map(|_| BodySegment::default())
        .collect::<Vec<_>>();
    let segment_at = |start: usize| {
        scanned
            .segments
            .iter()
            .position(|segment| segment.start <= start && start < segment.end)
    };
    let mut has_script_if = false;
    let mut has_proc = false;
    for directive in &scanned.directives {
        if directive.nested {
            continue;
        }
        if directive.canonical_name == "proc"
            && is_directive_like_typed_token(
                &blanked,
                directive.start,
                &directive.raw_name,
            )
        {
            has_proc = true;
        } else if directive.canonical_name == "if"
            && is_directive_like_typed_token(
                &blanked,
                directive.start,
                &directive.raw_name,
            )
            && !is_static_if_directive(
                &blanked,
                directive.start,
                &directive.raw_name,
                &directive.args,
                directive.is_open,
            )
        {
            has_script_if = true;
        }
        if !is_model_directive(directive) {
            continue;
        }
        if let Some(index) = segment_at(directive.start) {
            segments[index].model_directives += 1;
        }
    }
    for call in scanned.calls.iter().filter(|call| !call.nested) {
        if let Some(index) = segment_at(call.start) {
            segments[index].calls.push(call.name.clone());
        }
    }
    let non_blank_segments = scanned
        .segments
        .iter()
        .filter(|segment| {
            blanked
                .get(segment.start..segment.end)
                .is_some_and(|text| !text.trim().is_empty())
        })
        .count();
    let has_fan_out = scanned
        .alternations
        .iter()
        .any(|record| record.depth == 0 && !record.separators.is_empty());
    BodyScan {
        segments: drop_blank_leading_segments(body, &scanned, segments),
        conditional: is_conditional(body, &scanned),
        multi_step: non_blank_segments > 1 || has_fan_out,
        has_script_if,
        has_proc,
    }
}

/// Blank segments never launch, so the first real one is the caller's worker.
fn drop_blank_leading_segments(
    body: &str,
    scanned: &SaseBlockScanWire,
    segments: Vec<BodySegment>,
) -> Vec<BodySegment> {
    let blank = scanned
        .segments
        .iter()
        .take_while(|segment| {
            body.get(segment.start..segment.end)
                .is_some_and(|text| text.trim().is_empty())
        })
        .count();
    segments.into_iter().skip(blank).collect()
}

/// Replace `{% ... %}` tags with spaces, keeping every offset.
///
/// A directive right after a tag, as in `{% if x %}%m:opus{% endif %}`, starts
/// its line once rendered, but the source scanner needs a boundary before it.
fn blank_jinja_statements(body: &str) -> String {
    let mut out = String::with_capacity(body.len());
    let mut copied = 0usize;
    for (start, end) in jinja_tag_ranges(body) {
        if !body[start..].starts_with(JINJA_STATEMENT) {
            continue;
        }
        out.push_str(&body[copied..start]);
        out.extend(body[start..end].bytes().map(|byte| {
            if byte == b'\n' {
                '\n'
            } else {
                ' '
            }
        }));
        copied = end;
    }
    out.push_str(&body[copied..]);
    out
}
