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
///
/// `cursor_offset` and `cursor_length` request cursor movement and selection
/// for this event; `None` means the caller should keep its current caret in
/// place (for example on stateless planning, edits, clears, or stopless
/// expansions).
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

/// Apply one wire event to `state`, returning the updated session state and any
/// requested cursor movement (`cursor_offset` / `cursor_length`) or planned stops.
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
            expand_transition_result(state, !plan.tabstop_offsets.is_empty())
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
            expand_transition_result(state, !plan.stops.is_empty())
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

fn expand_transition_result(
    state: SnippetSessionState,
    has_stops: bool,
) -> SnippetSessionEventResult {
    if !has_stops {
        return empty_transition_result(state, None, None);
    }
    let (cursor_offset, cursor_length) = state
        .stops
        .get(state.index)
        .map(|stop| (Some(stop.offset), Some(stop.length)))
        .unwrap_or((None, None));
    empty_transition_result(state, cursor_offset, cursor_length)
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

    #[test]
    fn stopless_expand_events_omit_cursor_target_and_preserve_contained_sessions(
    ) {
        // Zero-length outer stop: contained stopless Expand and ExpandRich
        // preserve the post-edit state and return explicit null cursor fields.
        let point_plan = plan_rich_snippet_expansion(
            "open $1 mid $2",
            "",
            false,
            OffsetEncoding::Scalar,
        );
        let point_outer = apply_session_event(
            SnippetSessionState::empty(),
            SnippetSessionEvent::Expand {
                range_start: 0,
                range_end: point_plan.text.chars().count(),
                tabstop_offsets: vec![5, 10],
            },
        );
        assert_eq!(point_outer.cursor_offset, Some(5));
        assert_eq!(point_outer.cursor_length, Some(0));

        let edited_point = apply_session_event(
            point_outer.state,
            SnippetSessionEvent::ApplyEdit {
                edit_start: 8,
                edit_end: 8,
                inserted_len: 3,
            },
        )
        .state;

        let legacy_contained = apply_session_event(
            edited_point.clone(),
            SnippetSessionEvent::Expand {
                range_start: 8,
                range_end: 11,
                tabstop_offsets: Vec::new(),
            },
        );
        assert_eq!(legacy_contained.state, edited_point);
        assert_eq!(legacy_contained.cursor_offset, None);
        assert_eq!(legacy_contained.cursor_length, None);
        let legacy_wire = serde_json::to_value(&legacy_contained).unwrap();
        assert_eq!(
            legacy_wire.get("cursor_offset"),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            legacy_wire.get("cursor_length"),
            Some(&serde_json::Value::Null)
        );

        let rich_contained = apply_session_event(
            edited_point.clone(),
            SnippetSessionEvent::ExpandRich {
                range_start: 8,
                range_end: 11,
                stops: Vec::new(),
            },
        );
        assert_eq!(rich_contained.state, edited_point);
        assert_eq!(rich_contained.cursor_offset, None);
        assert_eq!(rich_contained.cursor_length, None);
        let rich_wire = serde_json::to_value(&rich_contained).unwrap();
        assert_eq!(
            rich_wire.get("cursor_offset"),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            rich_wire.get("cursor_length"),
            Some(&serde_json::Value::Null)
        );
        assert_eq!(
            apply_session_event(
                rich_contained.state,
                SnippetSessionEvent::Advance
            )
            .cursor_offset,
            Some(13)
        );

        // Nonzero default outer stop: contained stopless expansion still
        // preserves selection state and omits cursor targets.
        let default_plan = plan_rich_snippet_expansion(
            "hi ${1:team} mid ${2:end}",
            "",
            false,
            OffsetEncoding::Scalar,
        );
        let default_outer = apply_session_event(
            SnippetSessionState::empty(),
            SnippetSessionEvent::ExpandRich {
                range_start: 0,
                range_end: default_plan.text.chars().count(),
                stops: default_plan.stops,
            },
        );
        assert_eq!(default_outer.cursor_offset, Some(3));
        assert_eq!(default_outer.cursor_length, Some(4));

        let default_contained = apply_session_event(
            default_outer.state.clone(),
            SnippetSessionEvent::ExpandRich {
                range_start: 9,
                range_end: 12,
                stops: Vec::new(),
            },
        );
        assert_eq!(default_contained.state, default_outer.state);
        assert_eq!(default_contained.cursor_offset, None);
        assert_eq!(default_contained.cursor_length, None);
        let next = apply_session_event(
            default_contained.state,
            SnippetSessionEvent::Advance,
        );
        assert_eq!(next.cursor_offset, Some(12));
        assert_eq!(next.cursor_length, Some(3));
    }

    #[test]
    fn stopless_outside_and_stop_bearing_expand_events_report_expected_targets()
    {
        let seeded = apply_session_event(
            SnippetSessionState::empty(),
            SnippetSessionEvent::ExpandRich {
                range_start: 10,
                range_end: 20,
                stops: vec![PlannedStop {
                    index: 1,
                    location: 2,
                    length: 3,
                }],
            },
        )
        .state;

        // Outside an active span with no stops resets to empty and reports None.
        let outside_legacy = apply_session_event(
            seeded.clone(),
            SnippetSessionEvent::Expand {
                range_start: 30,
                range_end: 35,
                tabstop_offsets: Vec::new(),
            },
        );
        assert_eq!(outside_legacy.state, SnippetSessionState::empty());
        assert_eq!(outside_legacy.cursor_offset, None);
        assert_eq!(outside_legacy.cursor_length, None);

        let outside_rich = apply_session_event(
            seeded.clone(),
            SnippetSessionEvent::ExpandRich {
                range_start: 30,
                range_end: 35,
                stops: Vec::new(),
            },
        );
        assert_eq!(outside_rich.state, SnippetSessionState::empty());
        assert_eq!(outside_rich.cursor_offset, None);
        assert_eq!(outside_rich.cursor_length, None);

        // Starting empty with no stops yields empty state and None cursor fields.
        let empty_rich = apply_session_event(
            SnippetSessionState::empty(),
            SnippetSessionEvent::ExpandRich {
                range_start: 0,
                range_end: 4,
                stops: Vec::new(),
            },
        );
        assert_eq!(empty_rich.state, SnippetSessionState::empty());
        assert_eq!(empty_rich.cursor_offset, None);
        assert_eq!(empty_rich.cursor_length, None);

        // Nested plan with default placeholder reports first new stop and length.
        let nested_default = apply_session_event(
            seeded.clone(),
            SnippetSessionEvent::ExpandRich {
                range_start: 12,
                range_end: 19,
                stops: vec![PlannedStop {
                    index: 1,
                    location: 2,
                    length: 5,
                }],
            },
        );
        assert_eq!(nested_default.state.sessions.len(), 2);
        assert_eq!(nested_default.cursor_offset, Some(14));
        assert_eq!(nested_default.cursor_length, Some(5));

        // Lone $0 still reports its offset and length 0.
        let lone_zero = plan_rich_snippet_expansion(
            "prefix $0",
            "",
            false,
            OffsetEncoding::Scalar,
        );
        let lone_result = apply_session_event(
            SnippetSessionState::empty(),
            SnippetSessionEvent::ExpandRich {
                range_start: 4,
                range_end: 4 + lone_zero.text.chars().count(),
                stops: lone_zero.stops,
            },
        );
        assert_eq!(lone_result.cursor_offset, Some(11));
        assert_eq!(lone_result.cursor_length, Some(0));
    }
}
