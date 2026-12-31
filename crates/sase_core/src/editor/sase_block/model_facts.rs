//! Decide which called macros set a worker's own model.
//!
//! A macro sets the model when its body does: the body holds a top-level
//! `%model` directive, or calls a macro whose body does. An input that merely
//! *accepts* a model name (a reviewer, say) proves nothing.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::editor::exclusion::jinja_tag_ranges;

use super::analyze::{restriction, BlockRestriction};
use super::scan::scan_sase_block;
use super::wire::{SaseBlockDirectiveWire, SaseBlockScanWire};

const MODEL_DIRECTIVE: &str = "model";
const JINJA_STATEMENT: &str = "{%";

/// Static counts, before templates, guards and actual variant expansion.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct BlockShape {
    pub step_count: usize,
    pub fork_count: usize,
}

impl BlockShape {
    pub fn from_scan(text: &str, scan: &SaseBlockScanWire) -> Self {
        Self {
            step_count: scan
                .segments
                .iter()
                .filter(|segment| {
                    !text[segment.start..segment.end].trim().is_empty()
                })
                .count(),
            fork_count: scan
                .alternations
                .iter()
                .filter(|record| {
                    record.depth == 0 && !record.separators.is_empty()
                })
                .count(),
        }
    }

    pub fn include_call(&mut self, body: Self) {
        // A call shares its first nonblank step with its caller.
        self.step_count = self
            .step_count
            .saturating_add(body.step_count.saturating_sub(1));
        self.fork_count = self.fork_count.saturating_add(body.fork_count);
    }

    pub fn is_swarm(self) -> bool {
        self.step_count > 1 || self.fork_count > 0
    }
}

/// How one called macro affects the workers it launches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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
    pub shape: BlockShape,
    pub restrictions: BTreeSet<BlockRestriction>,
}

/// One macro body, reduced to what decides its model and shape facts.
struct BodyScan {
    segments: Vec<BodySegment>,
    shape: BlockShape,
    restrictions: BTreeSet<BlockRestriction>,
}

#[derive(Default)]
struct BodySegment {
    conditional: bool,
    model_directives: usize,
    calls: Vec<String>,
}

/// Lazily scans macro bodies and answers model questions about calls.
pub(super) struct MacroModelIndex<'a> {
    bodies: &'a BTreeMap<String, String>,
    allow_swarms: bool,
    scans: HashMap<&'a str, BodyScan>,
}

impl<'a> MacroModelIndex<'a> {
    pub fn new(
        bodies: &'a BTreeMap<String, String>,
        allow_swarms: bool,
    ) -> Self {
        Self {
            bodies,
            allow_swarms,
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
            let scan = scan_body(&self.bodies[current], self.allow_swarms);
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
    !scan.alternations.is_empty() || has_jinja_statement(text)
}

pub(super) fn has_jinja_statement(text: &str) -> bool {
    jinja_tag_ranges(text)
        .iter()
        .any(|&(start, _)| text[start..].starts_with(JINJA_STATEMENT))
}

fn resolve<'a>(
    name: &'a str,
    scans: &'a HashMap<&'a str, BodyScan>,
    active: &mut HashSet<&'a str>,
    settled: &mut HashMap<&'a str, MacroModelFacts>,
) -> MacroModelFacts {
    if let Some(facts) = settled.get(name) {
        return facts.clone();
    }
    let Some(scan) = scans.get(name) else {
        return MacroModelFacts::default();
    };
    if !active.insert(name) {
        return MacroModelFacts::default();
    }
    let mut facts = MacroModelFacts {
        shape: scan.shape,
        restrictions: scan.restrictions.clone(),
        ..MacroModelFacts::default()
    };
    for (index, segment) in scan.segments.iter().enumerate() {
        let mut setters = segment.model_directives;
        facts.sets_model |= setters > 0;
        for call in &segment.calls {
            let called = resolve(call, scans, active, settled);
            facts.sets_model |= called.sets_model;
            facts.member_conflict |=
                !segment.conditional && called.member_conflict;
            facts.shape.include_call(called.shape);
            facts.restrictions.extend(called.restrictions);
            setters = setters.saturating_add(called.certain_setters);
        }
        if segment.conditional {
            continue;
        }
        if index == 0 {
            facts.certain_setters = setters;
        } else {
            facts.member_conflict |= setters > 1;
        }
    }
    active.remove(name);
    settled.insert(name, facts.clone());
    facts
}

fn scan_body(body: &str, allow_swarms: bool) -> BodyScan {
    let blanked = blank_jinja_statements(body);
    let scanned = scan_sase_block(&blanked);
    // A fork in one step must not mask certain conflicts in another.
    let conditional_body = !allow_swarms && is_conditional(body, &scanned);
    let mut segments = scanned
        .segments
        .iter()
        .map(|step| BodySegment {
            conditional: conditional_body
                || has_jinja_statement(&body[step.start..step.end])
                || scanned.alternations.iter().any(|alt| {
                    (step.start..step.end).contains(&alt.marker_start)
                }),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let segment_at = |start: usize| {
        scanned
            .segments
            .iter()
            .position(|segment| segment.start <= start && start < segment.end)
    };
    let mut restrictions = BTreeSet::new();
    for directive in scanned.directives.iter().filter(|d| !d.nested) {
        if let Some(reason) = restriction(&blanked, directive, allow_swarms) {
            restrictions.insert(reason);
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
    BodyScan {
        segments: drop_blank_leading_segments(body, &scanned, segments),
        shape: BlockShape::from_scan(&blanked, &scanned),
        restrictions,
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
