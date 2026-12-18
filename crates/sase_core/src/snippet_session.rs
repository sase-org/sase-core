//! Compatibility facade and event adapter for `snipstop-core` sessions.
//!
//! Legacy plan/expand events keep their wire shape. Rich planning adds
//! default-placeholder selection lengths while retaining scalar offsets for
//! the editor bridge that has historically consumed this API.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::snippet_variables::substitute_snippet_variables;

pub use snipstop_core::session::{
    advance, apply_edit, clear, expand, expand_rich,
    plan_rich_snippet_expansion, plan_snippet_expansion, retreat,
    OffsetEncoding, PlannedStop, RichExpansionPlan, SnippetExpansionPlan,
    SnippetSessionState, SnippetSpan, SnippetStop, MAX_SESSION_DEPTH,
    SNIPPET_SESSION_SCHEMA_VERSION,
};

/// A compatibility event for the existing Python editor-session binding.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SnippetSessionEvent {
    Plan {
        template: String,
        line_indent: String,
        indent_continuation_lines: bool,
        #[serde(default)]
        variables: BTreeMap<String, String>,
    },
    PlanRich {
        template: String,
        line_indent: String,
        indent_continuation_lines: bool,
        #[serde(default)]
        variables: BTreeMap<String, String>,
    },
    Expand {
        range_start: usize,
        range_end: usize,
        tabstop_offsets: Vec<usize>,
    },
    ExpandRich {
        range_start: usize,
        range_end: usize,
        stops: Vec<PlannedStop>,
    },
    Advance,
    Retreat,
    ApplyEdit {
        edit_start: usize,
        edit_end: usize,
        inserted_len: usize,
    },
    Clear,
}

/// Rectangular response preserving the legacy fields and adding rich stop data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SnippetSessionEventResult {
    pub state: SnippetSessionState,
    pub cursor_offset: Option<usize>,
    #[serde(default)]
    pub cursor_length: Option<usize>,
    pub text: Option<String>,
    pub tabstop_offsets: Vec<usize>,
    #[serde(default)]
    pub stops: Vec<PlannedStop>,
}

pub fn apply_session_event(
    state: SnippetSessionState,
    event: SnippetSessionEvent,
) -> SnippetSessionEventResult {
    match event {
        SnippetSessionEvent::Plan {
            template,
            line_indent,
            indent_continuation_lines,
            variables,
        } => {
            let template = substitute_snippet_variables(&template, &variables);
            let plan = plan_snippet_expansion(
                &template,
                &line_indent,
                indent_continuation_lines,
            );
            empty_result(state, Some(plan.text), plan.tabstop_offsets)
        }
        SnippetSessionEvent::PlanRich {
            template,
            line_indent,
            indent_continuation_lines,
            variables,
        } => {
            let template = substitute_snippet_variables(&template, &variables);
            let plan = plan_rich_snippet_expansion(
                &template,
                &line_indent,
                indent_continuation_lines,
                OffsetEncoding::Scalar,
            );
            SnippetSessionEventResult {
                state,
                cursor_offset: None,
                cursor_length: None,
                text: Some(plan.text),
                tabstop_offsets: Vec::new(),
                stops: plan.stops,
            }
        }
        SnippetSessionEvent::Expand {
            range_start,
            range_end,
            tabstop_offsets,
        } => {
            let plan = SnippetExpansionPlan {
                text: String::new(),
                tabstop_offsets,
            };
            let state = expand(state, range_start, range_end, &plan);
            let current = state.stops.get(state.index);
            SnippetSessionEventResult {
                cursor_offset: current.map(|stop| stop.offset),
                cursor_length: current.map(|stop| stop.length),
                state,
                text: None,
                tabstop_offsets: Vec::new(),
                stops: Vec::new(),
            }
        }
        SnippetSessionEvent::ExpandRich {
            range_start,
            range_end,
            stops,
        } => {
            let plan = RichExpansionPlan {
                text: String::new(),
                stops,
                exit: 0,
                encoding: OffsetEncoding::Scalar,
            };
            let state = expand_rich(state, range_start, range_end, &plan);
            let current = state.stops.get(state.index);
            SnippetSessionEventResult {
                cursor_offset: current.map(|stop| stop.offset),
                cursor_length: current.map(|stop| stop.length),
                state,
                text: None,
                tabstop_offsets: Vec::new(),
                stops: Vec::new(),
            }
        }
        SnippetSessionEvent::Advance => {
            let (state, cursor_offset) = advance(state);
            let cursor_length = cursor_offset.and_then(|_| {
                state.stops.get(state.index).map(|stop| stop.length)
            });
            empty_transition_result(state, cursor_offset, cursor_length)
        }
        SnippetSessionEvent::Retreat => {
            let (state, cursor_offset) = retreat(state);
            let cursor_length = cursor_offset.and_then(|_| {
                state.stops.get(state.index).map(|stop| stop.length)
            });
            empty_transition_result(state, cursor_offset, cursor_length)
        }
        SnippetSessionEvent::ApplyEdit {
            edit_start,
            edit_end,
            inserted_len,
        } => empty_result(
            apply_edit(state, edit_start, edit_end, inserted_len),
            None,
            Vec::new(),
        ),
        SnippetSessionEvent::Clear => {
            empty_result(clear(state), None, Vec::new())
        }
    }
}

fn empty_result(
    state: SnippetSessionState,
    text: Option<String>,
    tabstop_offsets: Vec<usize>,
) -> SnippetSessionEventResult {
    SnippetSessionEventResult {
        state,
        cursor_offset: None,
        cursor_length: None,
        text,
        tabstop_offsets,
        stops: Vec::new(),
    }
}

fn empty_transition_result(
    state: SnippetSessionState,
    cursor_offset: Option<usize>,
    cursor_length: Option<usize>,
) -> SnippetSessionEventResult {
    SnippetSessionEventResult {
        state,
        cursor_offset,
        cursor_length,
        text: None,
        tabstop_offsets: Vec::new(),
        stops: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rich_plan_and_session_preserve_default_selection_length() {
        let planned = plan_rich_snippet_expansion(
            "Hello, ${1:team}!$0",
            "",
            true,
            OffsetEncoding::Scalar,
        );
        assert_eq!(planned.text, "Hello, team!");
        assert_eq!(planned.stops[0].location, 7);
        assert_eq!(planned.stops[0].length, 4);

        let state = expand_rich(SnippetSessionState::empty(), 10, 22, &planned);
        assert_eq!(state.stops[0].offset, 17);
        assert_eq!(state.stops[0].length, 4);

        let (state, exit_offset) = advance(state);
        assert_eq!(exit_offset, Some(22));
        let (state, selection_offset) = retreat(state);
        assert_eq!(selection_offset, Some(17));
        let state = apply_edit(state, 17, 21, 5);
        assert_eq!(state.stops[0].length, 5);

        let nested_plan = RichExpansionPlan {
            text: "inner".into(),
            stops: vec![PlannedStop {
                index: 1,
                location: 0,
                length: 0,
            }],
            exit: 5,
            encoding: OffsetEncoding::Scalar,
        };
        let nested = expand_rich(state, 18, 20, &nested_plan);
        assert_eq!(nested.sessions.len(), 2);
        assert_eq!(nested.stops[0].length, 5);
        assert_eq!(nested.stops[1].offset, 18);
    }

    #[test]
    fn old_serialized_stops_default_selection_length_to_zero() {
        let state: SnippetSessionState = serde_json::from_str(
            r#"{"schema_version":1,"stops":[{"offset":4,"session":0}],"index":0,"sessions":[{"id":0,"start":0,"end":5}],"next_session_id":1}"#,
        )
        .unwrap();
        assert_eq!(state.stops[0].length, 0);
    }
}
