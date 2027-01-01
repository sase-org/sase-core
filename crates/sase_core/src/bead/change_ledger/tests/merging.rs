use super::super::merge::{
    empty_record, empty_signal, merge_record, merge_signal,
};
use super::*;

/// Every ordering of `items`.
fn permutations<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.is_empty() {
        return vec![Vec::new()];
    }
    let mut all = Vec::new();
    for index in 0..items.len() {
        let mut rest = items.to_vec();
        let first = rest.remove(index);
        for mut tail in permutations(&rest) {
            tail.insert(0, first.clone());
            all.push(tail);
        }
    }
    all
}

fn apply(updates: &[BeadSessionRecordUpdateWire]) -> BeadSessionRecordWire {
    updates
        .iter()
        .fold(empty_record(SESSION, BEAD), |record, update| {
            merge_record(&record, update).unwrap()
        })
}

#[test]
fn session_updates_settle_on_one_record_in_any_order() {
    let updates = [
        BeadSessionRecordUpdateWire {
            baseline_event_ids: Some(ids(&["e1"])),
            ..update(1)
        },
        BeadSessionRecordUpdateWire {
            baseline_event_ids: Some(ids(&["e1", "e2"])),
            ..update(5)
        },
        BeadSessionRecordUpdateWire {
            shown_event_ids: ids(&["e2", "e3"]),
            ..update(6)
        },
        BeadSessionRecordUpdateWire {
            shown_event_ids: ids(&["e2"]),
            read_event_ids: ids(&["e2"]),
            written_event_ids: ids(&["e4"]),
            ..update(7)
        },
        BeadSessionRecordUpdateWire {
            cutoff_event_ids: Some(ids(&["e3"])),
            ..update(8)
        },
        BeadSessionRecordUpdateWire {
            clear_cutoff: true,
            ..update(9)
        },
        BeadSessionRecordUpdateWire {
            cutoff_event_ids: Some(ids(&["e5"])),
            ..update(10)
        },
    ];
    let expected = apply(&updates);
    assert_eq!(
        expected.baseline,
        Some(BeadChangeEventSetWire {
            at: at(1),
            event_ids: ids(&["e1"]).into_iter().collect(),
        })
    );
    assert_eq!(expected.shown["e2"], at(6));
    assert_eq!(expected.read["e2"], at(7));
    assert_eq!(expected.written["e4"], at(7));
    let cutoff = expected.cutoff.as_ref().unwrap();
    assert_eq!(cutoff.at, at(10));
    assert_eq!(cutoff.event_ids, ids(&["e5"]).into_iter().collect());

    for order in permutations(&updates) {
        assert_eq!(apply(&order), expected);
        let repeated = [order.clone(), order].concat();
        assert_eq!(apply(&repeated), expected);
    }
}

#[test]
fn a_takeover_survives_late_follower_updates_and_ordinary_reads() {
    use BeadSessionRoleWire::{Follower, Owner};

    let follow = BeadSessionRecordUpdateWire {
        role: Some(Follower),
        baseline_event_ids: Some(ids(&["e1"])),
        ..update(1)
    };
    let read = BeadSessionRecordUpdateWire {
        read_event_ids: ids(&["e2"]),
        ..update(2)
    };
    let take_over = BeadSessionRecordUpdateWire {
        role: Some(Owner),
        ..update(3)
    };

    for order in permutations(&[follow.clone(), read.clone()]) {
        assert_eq!(apply(&order).role, Some(Follower));
    }
    for order in permutations(&[follow, read, take_over]) {
        let record = apply(&order);
        assert_eq!(record.role, Some(Owner));
        assert_eq!(record.baseline.unwrap().at, at(1));
        assert_eq!(record.read["e2"], at(2));
    }
}

#[test]
fn the_latest_launch_decides_the_role() {
    use BeadSessionRoleWire::{Follower, Owner};

    let launch = |role, minute| BeadSessionRecordUpdateWire {
        role: Some(role),
        ..update(minute)
    };
    let read = BeadSessionRecordUpdateWire {
        read_event_ids: ids(&["e1"]),
        ..update(9)
    };
    for (first, second, role, minute) in [
        (launch(Owner, 1), launch(Follower, 2), Follower, 2),
        (launch(Follower, 1), launch(Owner, 2), Owner, 2),
        (launch(Owner, 1), launch(Follower, 1), Owner, 1),
    ] {
        for order in permutations(&[first, second, read.clone()]) {
            let record = apply(&order);
            assert_eq!(record.role, Some(role));
            assert_eq!(record.role_at, Some(at(minute)));
            assert_eq!(apply(&[order.clone(), order].concat()), record);
        }
    }
}

#[test]
fn a_role_recorded_without_a_time_gives_way_to_any_launch() {
    use BeadSessionRoleWire::{Follower, Owner};

    let mut stored = serde_json::to_value(empty_record(SESSION, BEAD)).unwrap();
    stored["role"] = "owner".into();
    let legacy: BeadSessionRecordWire = serde_json::from_value(stored).unwrap();
    assert_eq!((legacy.role, &legacy.role_at), (Some(Owner), &None));

    let merge = |updates: &[BeadSessionRecordUpdateWire]| {
        updates.iter().fold(legacy.clone(), |record, update| {
            merge_record(&record, update).unwrap()
        })
    };
    let read = BeadSessionRecordUpdateWire {
        read_event_ids: ids(&["e1"]),
        ..update(1)
    };
    assert_eq!(merge(std::slice::from_ref(&read)).role, Some(Owner));

    let follow = BeadSessionRecordUpdateWire {
        role: Some(Follower),
        ..update(2)
    };
    for order in permutations(&[read, follow]) {
        let record = merge(&order);
        assert_eq!(record.role, Some(Follower));
        assert_eq!(merge(&[order.clone(), order].concat()), record);
    }
}

#[test]
fn a_read_before_the_seed_leaves_the_record_without_a_starting_point() {
    let read = BeadSessionRecordUpdateWire {
        read_event_ids: ids(&["e1"]),
        ..update(2)
    };
    assert_eq!(apply(std::slice::from_ref(&read)).baseline, None);

    let seed = BeadSessionRecordUpdateWire {
        baseline_event_ids: Some(Vec::new()),
        ..update(1)
    };
    let record = apply(&[read, seed]);
    assert_eq!(record.baseline.unwrap().at, at(1));
    assert!(record.read.contains_key("e1"));
}

#[test]
fn a_cleared_cutoff_stays_cleared_until_a_later_one() {
    let save = |minute| BeadSessionRecordUpdateWire {
        cutoff_event_ids: Some(Vec::new()),
        ..update(minute)
    };
    let clear = BeadSessionRecordUpdateWire {
        clear_cutoff: true,
        ..update(5)
    };
    assert_eq!(apply(&[save(4), clear.clone()]).cutoff, None);
    assert_eq!(apply(&[clear.clone(), save(4)]).cutoff, None);
    assert_eq!(apply(&[clear, save(6)]).cutoff.unwrap().at, at(6));
}

#[test]
fn update_times_compare_across_offsets() {
    let first = BeadSessionRecordUpdateWire {
        at: "2026-12-22T14:30:00-05:00".to_string(),
        shown_event_ids: ids(&["e1"]),
        ..update(0)
    };
    let later = BeadSessionRecordUpdateWire {
        at: "2026-12-22T19:31:00+00:00".to_string(),
        shown_event_ids: ids(&["e1"]),
        ..update(0)
    };
    assert_eq!(apply(&[later, first]).shown["e1"], at(30));
}

#[test]
fn a_signal_keeps_the_latest_fifty_events_in_any_order() {
    let events: Vec<_> = (0..60)
        .map(|index| {
            event(
                &format!("e{index:02}"),
                &format!("2026-12-22T19:{index:02}:00Z"),
            )
        })
        .collect();
    let publish = |chunks: &[&[BeadChangeSignalEventWire]]| {
        chunks.iter().fold(empty_signal(BEAD), |signal, chunk| {
            merge_signal(&signal, chunk).unwrap()
        })
    };
    let expected = publish(&[&events]);
    assert_eq!(expected.events.len(), CHANGE_SIGNAL_EVENT_LIMIT);
    assert_eq!(expected.events[0].event_id, "e10");
    assert!(expected.truncated);

    let chunks: Vec<_> = events.chunks(15).collect();
    for order in permutations(&chunks) {
        assert_eq!(publish(&order), expected);
        // Publishing dropped events again must not push newer ones out.
        assert_eq!(publish(&[order.clone(), order].concat()), expected);
    }
    assert!(!publish(&[&events[..50]]).truncated);
}

#[test]
fn a_late_event_with_an_old_timestamp_joins_the_signal() {
    let signal = merge_signal(
        &empty_signal(BEAD),
        &[event("new", "2026-12-22T19:00:00Z")],
    )
    .unwrap();
    let signal =
        merge_signal(&signal, &[event("late", "2026-01-01T00:00:00Z")])
            .unwrap();
    assert_eq!(event_ids(&signal), ["late", "new"]);
}

#[test]
fn conflicting_copies_of_an_event_settle_on_one() {
    let human = event("e1", &at(1));
    let agent = BeadChangeSignalEventWire {
        origin: "agent".to_string(),
        ..human.clone()
    };
    let publish = |events: &[BeadChangeSignalEventWire]| {
        merge_signal(&empty_signal(BEAD), events).unwrap()
    };
    let expected = publish(&[human.clone(), agent.clone()]);
    assert_eq!(expected.events.len(), 1);
    assert_eq!(publish(&[agent, human]), expected);
}

#[test]
fn prose_and_malformed_values_are_refused() {
    let good = event("e1", &at(1));
    let prose = "Keep the existing JSON shape.";
    let long = "x".repeat(65);
    for bad in [
        BeadChangeSignalEventWire {
            kind: prose.to_string(),
            ..good.clone()
        },
        BeadChangeSignalEventWire {
            fields: ids(&["title", prose]),
            ..good.clone()
        },
        BeadChangeSignalEventWire {
            origin: long,
            ..good.clone()
        },
        BeadChangeSignalEventWire {
            actor: "two\nlines".to_string(),
            ..good.clone()
        },
        BeadChangeSignalEventWire {
            timestamp: prose.to_string(),
            ..good.clone()
        },
        BeadChangeSignalEventWire {
            event_id: prose.to_string(),
            ..good.clone()
        },
    ] {
        let error = merge_signal(&empty_signal(BEAD), &[bad]).unwrap_err();
        assert_eq!(error.kind, "validation");
        assert!(!error.message.contains(prose), "{}", error.message);
    }
    // A legacy time format sorts first instead of blocking the others.
    let legacy = event("old", "2025-01-01 00:00:00");
    let signal = merge_signal(&empty_signal(BEAD), &[good, legacy]).unwrap();
    assert_eq!(event_ids(&signal), ["old", "e1"]);

    for bad in [
        BeadSessionRecordUpdateWire {
            at: "yesterday".to_string(),
            ..update(1)
        },
        BeadSessionRecordUpdateWire {
            read_event_ids: ids(&[""]),
            ..update(1)
        },
        BeadSessionRecordUpdateWire {
            cutoff_event_ids: Some(Vec::new()),
            clear_cutoff: true,
            ..update(1)
        },
    ] {
        let error = merge_record(&empty_record(SESSION, BEAD), &bad);
        assert_eq!(error.unwrap_err().kind, "validation");
    }
}
