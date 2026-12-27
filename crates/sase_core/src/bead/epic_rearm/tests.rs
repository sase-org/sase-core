use super::*;

const NOW_BOOT: &str = "boot-now";
const OLD_BOOT: &str = "boot-old";
const CUTOFF: f64 = 1_800_000_000.0;

fn waiter(name: &str, role: EpicRearmSlotRoleWire) -> EpicRearmSlotFactsWire {
    EpicRearmSlotFactsWire {
        name: name.to_string(),
        artifact_dir: format!("/artifacts/{name}"),
        role,
        pending_wait: true,
        liveness: EpicRearmLivenessWire::Dead,
        identity_boot_id: Some(OLD_BOOT.to_string()),
        started_at: Some(CUTOFF + 60.0),
        ..EpicRearmSlotFactsWire::default()
    }
}

fn land(epic_id: &str) -> EpicRearmSlotFactsWire {
    waiter(&format!("{epic_id}.land"), EpicRearmSlotRoleWire::Land)
}

fn phase(epic_id: &str, n: u32) -> EpicRearmSlotFactsWire {
    waiter(&format!("{epic_id}.{n}"), EpicRearmSlotRoleWire::Phase)
}

fn live(mut slot: EpicRearmSlotFactsWire) -> EpicRearmSlotFactsWire {
    slot.liveness = EpicRearmLivenessWire::Alive;
    slot.identity_boot_id = Some(NOW_BOOT.to_string());
    slot
}

fn same_boot(mut slot: EpicRearmSlotFactsWire) -> EpicRearmSlotFactsWire {
    slot.identity_boot_id = Some(NOW_BOOT.to_string());
    slot
}

fn epic(
    epic_id: &str,
    slots: Vec<EpicRearmSlotFactsWire>,
) -> EpicRearmEpicFactsWire {
    EpicRearmEpicFactsWire {
        project_id: "proj".to_string(),
        epic_id: epic_id.to_string(),
        epic_status: "in_progress".to_string(),
        slots,
        ..EpicRearmEpicFactsWire::default()
    }
}

fn request(epics: Vec<EpicRearmEpicFactsWire>) -> EpicRearmInputWire {
    EpicRearmInputWire {
        schema_version: EPIC_REARM_WIRE_SCHEMA_VERSION,
        current_boot_id: NOW_BOOT.to_string(),
        cutoff: Some(CUTOFF),
        guard: false,
        restarts: None,
        epics,
    }
}

fn report(input: &EpicRearmInputWire) -> EpicRearmReportWire {
    evaluate_epic_rearm(input).expect("supported schema")
}

fn only(input: &EpicRearmInputWire) -> EpicRearmVerdictWire {
    let report = report(input);
    assert_eq!(report.verdicts.len(), 1);
    report.verdicts.into_iter().next().unwrap()
}

fn verdict_for(facts: EpicRearmEpicFactsWire) -> EpicRearmVerdictWire {
    only(&request(vec![facts]))
}

fn skips(pairs: &[(&str, u64)]) -> BTreeMap<String, u64> {
    pairs
        .iter()
        .map(|(reason, count)| (reason.to_string(), *count))
        .collect()
}

#[test]
fn previous_boot_land_and_phase_waiters_rearm() {
    let verdict = verdict_for(epic("e", vec![land("e"), phase("e", 1)]));
    assert_eq!(verdict.action, EpicRearmActionWire::Rearm);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::Eligible);
    assert_eq!(verdict.rearm_slots, vec!["e.1", "e.land"]);
    assert_eq!(verdict.land_agent.as_deref(), Some("e.land"));
    assert!(verdict.crashed_slots.is_empty());
    assert!(verdict.live_slots.is_empty());
    assert!(verdict.slot_skips.is_empty());
}

#[test]
fn missing_current_boot_id_skips_every_epic() {
    let mut input = request(vec![epic("e", vec![land("e")])]);
    input.current_boot_id = "  ".to_string();
    let verdict = only(&input);
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::NoBootId);
    assert!(verdict.rearm_slots.is_empty());
}

#[test]
fn closed_epic_skips() {
    let mut facts = epic("e", vec![land("e")]);
    facts.epic_status = "closed".to_string();
    let verdict = verdict_for(facts);
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::EpicClosed);
}

#[test]
fn missing_unknown_or_unrecognized_epic_status_is_unknown() {
    for status in ["missing", "unknown", "", "tombstone"] {
        let mut facts = epic("e", vec![land("e")]);
        facts.epic_status = status.to_string();
        let verdict = verdict_for(facts);
        assert_eq!(verdict.action, EpicRearmActionWire::Skip, "{status}");
        assert_eq!(
            verdict.reason,
            EpicRearmEpicReasonWire::EpicUnknown,
            "{status}"
        );
    }
}

#[test]
fn every_open_status_is_open() {
    for status in OPEN_EPIC_STATUSES {
        let mut facts = epic("e", vec![land("e")]);
        facts.epic_status = status.to_string();
        let verdict = verdict_for(facts);
        assert_eq!(verdict.action, EpicRearmActionWire::Rearm, "{status}");
    }
}

#[test]
fn empty_epic_id_is_unknown() {
    let verdict = verdict_for(epic("", vec![land("e")]));
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::EpicUnknown);
}

#[test]
fn duplicate_epic_facts_are_unknown() {
    let input = request(vec![
        epic("e", vec![land("e")]),
        epic("e", vec![phase("e", 1)]),
    ]);
    let report = report(&input);
    assert_eq!(report.verdicts.len(), 1);
    let verdict = &report.verdicts[0];
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::EpicUnknown);
    assert_eq!(report.counts["epic_epic_unknown"], 1);
}

#[test]
fn zombie_epic_is_deferred_to_epic_liveness() {
    let mut facts = epic("e", vec![land("e"), same_boot(phase("e", 1))]);
    facts.zombie_state = Some("zombie".to_string());
    let verdict = verdict_for(facts);
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::ZombieDeferred);
    // Crashes are only reported once the epic gets past step 4.
    assert!(verdict.crashed_slots.is_empty());
    assert!(verdict.slot_skips.is_empty());
}

#[test]
fn non_zombie_states_do_not_defer() {
    for state in ["owned", "not_zombie", "unknown"] {
        let mut facts = epic("e", vec![land("e")]);
        facts.zombie_state = Some(state.to_string());
        let verdict = verdict_for(facts);
        assert_eq!(verdict.action, EpicRearmActionWire::Rearm, "{state}");
    }
}

#[test]
fn remote_slot_is_a_silent_skip() {
    let mut remote = phase("e", 1);
    remote.remote = true;
    let verdict = verdict_for(epic("e", vec![land("e"), remote]));
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::RemoteSlot);
    assert_eq!(
        verdict.slot_skips,
        skips(&[("previous_boot", 1), ("remote", 1)])
    );
}

#[test]
fn no_previous_boot_waiters_skips() {
    let verdict = verdict_for(epic("e", vec![same_boot(land("e"))]));
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(
        verdict.reason,
        EpicRearmEpicReasonWire::NoPreviousBootWaiters
    );

    let empty = verdict_for(epic("e", Vec::new()));
    assert_eq!(empty.reason, EpicRearmEpicReasonWire::NoPreviousBootWaiters);
    assert_eq!(empty.land_agent, None);
}

#[test]
fn every_previous_boot_slot_before_the_cutoff_is_pre_cutoff() {
    let mut old = land("e");
    old.started_at = Some(CUTOFF - 60.0);
    let verdict = verdict_for(epic("e", vec![old]));
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::PreCutoff);
    assert_eq!(verdict.slot_skips, skips(&[("pre_cutoff", 1)]));
}

#[test]
fn a_same_boot_pre_cutoff_slot_is_not_a_previous_boot_slot() {
    let mut old = same_boot(land("e"));
    old.started_at = Some(CUTOFF - 60.0);
    let verdict = verdict_for(epic("e", vec![old]));
    assert_eq!(
        verdict.reason,
        EpicRearmEpicReasonWire::NoPreviousBootWaiters
    );
    assert_eq!(verdict.slot_skips, skips(&[("pre_cutoff", 1)]));
    assert!(verdict.crashed_slots.is_empty());
}

#[test]
fn a_start_at_the_cutoff_is_not_after_it() {
    let mut at = land("e");
    at.started_at = Some(CUTOFF);
    let verdict = verdict_for(epic("e", vec![at]));
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::PreCutoff);
}

#[test]
fn a_missing_start_time_is_pre_cutoff() {
    let mut unstarted = land("e");
    unstarted.started_at = None;
    let verdict = verdict_for(epic("e", vec![unstarted]));
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::PreCutoff);
}

#[test]
fn already_rearmed_epic_skips() {
    let mut facts = epic("e", vec![land("e")]);
    facts.already_rearmed = true;
    let verdict = verdict_for(facts);
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::AlreadyRearmed);
    assert!(verdict.rearm_slots.is_empty());
    assert_eq!(verdict.slot_skips, skips(&[("previous_boot", 1)]));
}

#[test]
fn a_live_owner_gets_one_notice_and_no_launch() {
    let verdict = verdict_for(epic("e", vec![land("e"), live(phase("e", 1))]));
    assert_eq!(verdict.action, EpicRearmActionWire::NotifyLiveOwner);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::LiveOwner);
    assert_eq!(verdict.live_slots, vec!["e.1"]);
    assert!(verdict.rearm_slots.is_empty());
    assert_eq!(
        verdict.slot_skips,
        skips(&[("live", 1), ("previous_boot", 1)])
    );
}

#[test]
fn a_running_phase_agent_is_a_live_owner() {
    let mut running = live(phase("e", 1));
    running.pending_wait = false;
    let verdict = verdict_for(epic("e", vec![land("e"), running]));
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::LiveOwner);
    assert_eq!(verdict.live_slots, vec!["e.1"]);
}

#[test]
fn a_live_other_role_member_is_a_live_owner() {
    let helper = live(waiter("e.helper", EpicRearmSlotRoleWire::Other));
    let verdict = verdict_for(epic("e", vec![land("e"), helper]));
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::LiveOwner);
    assert_eq!(verdict.live_slots, vec!["e.helper"]);
}

#[test]
fn done_slots_are_ignored_even_when_alive() {
    let mut finished = live(phase("e", 1));
    finished.done = true;
    let mut remote_done = phase("e", 2);
    remote_done.done = true;
    remote_done.remote = true;
    let verdict =
        verdict_for(epic("e", vec![land("e"), finished, remote_done]));
    assert_eq!(verdict.action, EpicRearmActionWire::Rearm);
    assert_eq!(verdict.rearm_slots, vec!["e.land"]);
    assert!(verdict.live_slots.is_empty());
}

#[test]
fn unknown_liveness_is_a_silent_skip() {
    let mut unknown = phase("e", 1);
    unknown.liveness = EpicRearmLivenessWire::Unknown;
    let verdict = verdict_for(epic("e", vec![land("e"), unknown]));
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::UnknownLiveness);
    assert_eq!(
        verdict.slot_skips,
        skips(&[("previous_boot", 1), ("unknown_liveness", 1)])
    );
}

#[test]
fn stopped_and_killed_slots_never_rearm() {
    let mut stopped = land("e");
    stopped.stopped = true;
    let verdict = verdict_for(epic("e", vec![stopped]));
    assert_eq!(
        verdict.reason,
        EpicRearmEpicReasonWire::NoPreviousBootWaiters
    );
    assert_eq!(verdict.slot_skips, skips(&[("stopped", 1)]));

    let mut killed = land("e");
    killed.user_kill_intent = true;
    let verdict = verdict_for(epic("e", vec![killed]));
    assert_eq!(
        verdict.reason,
        EpicRearmEpicReasonWire::NoPreviousBootWaiters
    );
    assert_eq!(verdict.slot_skips, skips(&[("stopped", 1)]));
}

#[test]
fn a_stopped_slot_beside_a_previous_boot_waiter_stays_out() {
    let mut stopped = phase("e", 1);
    stopped.stopped = true;
    let verdict = verdict_for(epic("e", vec![land("e"), stopped]));
    assert_eq!(verdict.action, EpicRearmActionWire::Rearm);
    assert_eq!(verdict.rearm_slots, vec!["e.land"]);
    assert_eq!(verdict.slot_skips, skips(&[("stopped", 1)]));
}

#[test]
fn a_slot_without_a_boot_id_is_unknown_boot() {
    for boot in [None, Some(String::new()), Some("  ".to_string())] {
        let mut unknown = phase("e", 1);
        unknown.identity_boot_id = boot;
        let verdict = verdict_for(epic("e", vec![land("e"), unknown]));
        assert_eq!(verdict.action, EpicRearmActionWire::Rearm);
        assert_eq!(verdict.rearm_slots, vec!["e.land"]);
        assert_eq!(verdict.slot_skips, skips(&[("unknown_boot", 1)]));
    }
}

#[test]
fn same_boot_crashes_are_reported_and_never_rearmed() {
    let crash = same_boot(phase("e", 1));
    let verdict = verdict_for(epic("e", vec![crash.clone()]));
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(
        verdict.reason,
        EpicRearmEpicReasonWire::NoPreviousBootWaiters
    );
    assert_eq!(
        verdict.crashed_slots,
        vec![EpicRearmCrashedSlotWire {
            name: "e.1".to_string(),
            artifact_dir: "/artifacts/e.1".to_string(),
        }]
    );
    assert_eq!(verdict.slot_skips, skips(&[("same_boot", 1)]));

    // Beside a re-arm the crash is still reported, so the host can tell that
    // the re-arm relaunches it anyway.
    let verdict = verdict_for(epic("e", vec![land("e"), crash]));
    assert_eq!(verdict.action, EpicRearmActionWire::Rearm);
    assert_eq!(verdict.rearm_slots, vec!["e.land"]);
    assert_eq!(verdict.crashed_slots.len(), 1);
}

#[test]
fn crashes_are_reported_on_every_verdict_past_zombie_deferral() {
    let crash = same_boot(phase("e", 1));
    let mut remote = phase("e", 2);
    remote.remote = true;
    let mut rearmed = epic("e", vec![land("e"), crash.clone()]);
    rearmed.already_rearmed = true;
    let cases = vec![
        (
            epic("e", vec![crash.clone(), remote]),
            EpicRearmEpicReasonWire::RemoteSlot,
        ),
        (
            epic("e", vec![crash.clone()]),
            EpicRearmEpicReasonWire::NoPreviousBootWaiters,
        ),
        (rearmed, EpicRearmEpicReasonWire::AlreadyRearmed),
        (
            epic("e", vec![land("e"), crash.clone(), live(phase("e", 3))]),
            EpicRearmEpicReasonWire::LiveOwner,
        ),
    ];
    for (facts, reason) in cases {
        let verdict = verdict_for(facts);
        assert_eq!(verdict.reason, reason);
        assert_eq!(verdict.crashed_slots.len(), 1, "{reason:?}");
    }

    let mut closed = epic("e", vec![crash]);
    closed.epic_status = "closed".to_string();
    assert!(verdict_for(closed).crashed_slots.is_empty());
}

#[test]
fn non_pending_dead_slots_are_not_candidates() {
    let mut mid_turn = land("e");
    mid_turn.pending_wait = false;
    let verdict = verdict_for(epic("e", vec![mid_turn]));
    assert_eq!(
        verdict.reason,
        EpicRearmEpicReasonWire::NoPreviousBootWaiters
    );
    assert!(verdict.slot_skips.is_empty());
}

#[test]
fn other_role_waiters_are_never_rearmed() {
    let helper = waiter("e.helper", EpicRearmSlotRoleWire::Other);
    let verdict = verdict_for(epic("e", vec![helper.clone()]));
    assert_eq!(
        verdict.reason,
        EpicRearmEpicReasonWire::NoPreviousBootWaiters
    );

    let verdict = verdict_for(epic("e", vec![land("e"), helper]));
    assert_eq!(verdict.rearm_slots, vec!["e.land"]);
}

#[test]
fn unarmed_cutoff_makes_every_candidate_pre_cutoff() {
    let mut observed = phase("e", 1);
    observed.observed_alive_after_cutoff = true;
    let mut input = request(vec![epic("e", vec![land("e"), observed])]);
    input.cutoff = None;
    let report = report(&input);
    let verdict = &report.verdicts[0];
    assert_eq!(verdict.action, EpicRearmActionWire::Skip);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::PreCutoff);
    assert_eq!(verdict.slot_skips, skips(&[("pre_cutoff", 2)]));
    assert_eq!(report.counts["slot_pre_cutoff"], 2);
}

#[test]
fn a_pre_cutoff_runner_observed_alive_after_the_cutoff_rearms() {
    let mut observed = land("e");
    observed.started_at = Some(CUTOFF - 3_600.0);
    observed.observed_alive_after_cutoff = true;
    let verdict = verdict_for(epic("e", vec![observed]));
    assert_eq!(verdict.action, EpicRearmActionWire::Rearm);
    assert_eq!(verdict.rearm_slots, vec!["e.land"]);

    let mut unstarted = land("e");
    unstarted.started_at = None;
    unstarted.observed_alive_after_cutoff = true;
    let verdict = verdict_for(epic("e", vec![unstarted]));
    assert_eq!(verdict.action, EpicRearmActionWire::Rearm);
}

#[test]
fn guard_mode_ignores_the_cutoff_and_the_rearm_record() {
    let mut old = land("e");
    old.started_at = Some(CUTOFF - 3_600.0);
    let mut facts = epic("e", vec![old]);
    facts.already_rearmed = true;

    let mut input = request(vec![facts.clone()]);
    assert_eq!(only(&input).reason, EpicRearmEpicReasonWire::PreCutoff);

    input.guard = true;
    let verdict = only(&input);
    assert_eq!(verdict.action, EpicRearmActionWire::Rearm);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::Eligible);

    input.cutoff = None;
    assert_eq!(only(&input).action, EpicRearmActionWire::Rearm);
}

#[test]
fn guard_mode_still_refuses_after_another_launch() {
    // Whichever recovery launches second sees the first one's live owners.
    let mut input =
        request(vec![epic("e", vec![land("e"), live(phase("e", 1))])]);
    input.guard = true;
    let verdict = only(&input);
    assert_eq!(verdict.action, EpicRearmActionWire::NotifyLiveOwner);

    let mut closed = epic("e", vec![land("e")]);
    closed.epic_status = "closed".to_string();
    input.epics = vec![closed];
    assert_eq!(only(&input).reason, EpicRearmEpicReasonWire::EpicClosed);
}

#[test]
fn epic_reasons_follow_their_precedence_order() {
    use EpicRearmEpicReasonWire as Reason;
    // Start from facts that trip every rule, then clear one rule at a time.
    let mut unknown = phase("e", 2);
    unknown.liveness = EpicRearmLivenessWire::Unknown;
    let mut remote = phase("e", 3);
    remote.remote = true;
    let mut facts = epic(
        "e",
        vec![
            {
                let mut old = land("e");
                old.started_at = Some(CUTOFF - 60.0);
                old
            },
            unknown,
            remote,
            live(phase("e", 4)),
        ],
    );
    facts.epic_status = "closed".to_string();
    facts.zombie_state = Some("zombie".to_string());
    facts.already_rearmed = true;
    let mut input = request(vec![facts]);
    input.current_boot_id = String::new();

    let mut seen = Vec::new();
    let mut step = |input: &EpicRearmInputWire| seen.push(only(input).reason);
    step(&input);
    input.current_boot_id = NOW_BOOT.to_string();
    step(&input);
    input.epics[0].epic_status = "unknown".to_string();
    step(&input);
    input.epics[0].epic_status = "in_progress".to_string();
    step(&input);
    input.epics[0].zombie_state = None;
    step(&input);
    input.epics[0].slots.retain(|slot| !slot.remote);
    step(&input);
    input.epics[0].slots[0].started_at = Some(CUTOFF + 60.0);
    step(&input);
    input.epics[0].already_rearmed = false;
    step(&input);
    input.epics[0]
        .slots
        .retain(|slot| slot.liveness != EpicRearmLivenessWire::Alive);
    step(&input);
    input.epics[0]
        .slots
        .retain(|slot| slot.liveness != EpicRearmLivenessWire::Unknown);
    step(&input);
    input.epics[0].slots.clear();
    step(&input);

    assert_eq!(
        seen,
        vec![
            Reason::NoBootId,
            Reason::EpicClosed,
            Reason::EpicUnknown,
            Reason::ZombieDeferred,
            Reason::RemoteSlot,
            Reason::PreCutoff,
            Reason::AlreadyRearmed,
            Reason::LiveOwner,
            Reason::UnknownLiveness,
            Reason::Eligible,
            Reason::NoPreviousBootWaiters,
        ]
    );
}

#[test]
fn a_nested_child_epic_is_evaluated_on_its_own() {
    // The parent's phase 2 is delegated to child epic `e.2.1`. Each epic only
    // sees its own clan's slots.
    let parent = epic("e", vec![land("e")]);
    let child = epic("e.2.1", vec![live(land("e.2.1")), phase("e.2.1", 1)]);
    let report = report(&request(vec![child, parent]));
    assert_eq!(report.verdicts.len(), 2);
    let parent = &report.verdicts[0];
    assert_eq!(parent.epic_id, "e");
    assert_eq!(parent.action, EpicRearmActionWire::Rearm);
    assert_eq!(parent.rearm_slots, vec!["e.land"]);
    assert!(parent.live_slots.is_empty());
    let child = &report.verdicts[1];
    assert_eq!(child.epic_id, "e.2.1");
    assert_eq!(child.action, EpicRearmActionWire::NotifyLiveOwner);
    assert_eq!(child.live_slots, vec!["e.2.1.land"]);
    assert_eq!(child.land_agent.as_deref(), Some("e.2.1.land"));
}

#[test]
fn shuffled_input_reduces_identically() {
    let mut killed = phase("a", 3);
    killed.user_kill_intent = true;
    let mut other_project = epic("z", vec![land("z")]);
    other_project.project_id = "alpha".to_string();
    let epics = vec![
        epic(
            "a",
            vec![land("a"), phase("a", 2), killed, same_boot(phase("a", 1))],
        ),
        epic("b", vec![land("b"), live(phase("b", 1))]),
        epic("c", vec![same_boot(land("c"))]),
        other_project,
    ];
    let forward = report(&request(epics.clone()));

    let mut shuffled: Vec<EpicRearmEpicFactsWire> = epics
        .into_iter()
        .rev()
        .map(|mut facts| {
            facts.slots.reverse();
            facts
        })
        .collect();
    shuffled.swap(0, 2);
    let backward = report(&request(shuffled));
    assert_eq!(forward, backward);

    let order: Vec<(&str, &str)> = forward
        .verdicts
        .iter()
        .map(|verdict| (verdict.project_id.as_str(), verdict.epic_id.as_str()))
        .collect();
    assert_eq!(
        order,
        vec![("alpha", "z"), ("proj", "a"), ("proj", "b"), ("proj", "c")]
    );
    assert_eq!(forward.verdicts[1].rearm_slots, vec!["a.2", "a.land"]);
}

#[test]
fn land_agent_prefers_a_pending_then_a_not_done_land_slot() {
    let mut legacy = land("e");
    legacy.name = "e".to_string();
    legacy.pending_wait = false;
    let verdict = verdict_for(epic("e", vec![legacy.clone(), land("e")]));
    assert_eq!(verdict.land_agent.as_deref(), Some("e.land"));

    let mut done = land("e");
    done.pending_wait = false;
    done.done = true;
    let verdict = verdict_for(epic("e", vec![done, legacy]));
    assert_eq!(verdict.land_agent.as_deref(), Some("e"));
}

#[test]
fn counts_cover_every_reason_and_every_classified_slot() {
    let input = request(vec![
        epic(
            "a",
            vec![land("a"), phase("a", 1), same_boot(phase("a", 2))],
        ),
        epic("b", vec![land("b"), live(phase("b", 1))]),
        {
            let mut closed = epic("c", vec![land("c")]);
            closed.epic_status = "closed".to_string();
            closed
        },
    ]);
    let report = report(&input);
    assert_eq!(
        report.counts.len(),
        EpicRearmEpicReasonWire::ALL.len() + EpicRearmSlotReasonWire::ALL.len()
    );
    for reason in EpicRearmEpicReasonWire::ALL {
        assert!(report.counts.contains_key(&reason.count_key()));
    }
    for reason in EpicRearmSlotReasonWire::ALL {
        assert!(report.counts.contains_key(&reason.count_key()));
    }
    assert_eq!(report.counts["epic_eligible"], 1);
    assert_eq!(report.counts["epic_live_owner"], 1);
    assert_eq!(report.counts["epic_epic_closed"], 1);
    assert_eq!(report.counts["epic_no_boot_id"], 0);
    // Re-armed slots count too; the closed epic's slots are not classified.
    assert_eq!(report.counts["slot_previous_boot"], 3);
    assert_eq!(report.counts["slot_same_boot"], 1);
    assert_eq!(report.counts["slot_live"], 1);
    assert_eq!(report.counts["slot_remote"], 0);
}

#[test]
fn an_empty_request_reports_zero_counts() {
    let report = report(&request(Vec::new()));
    assert!(report.verdicts.is_empty());
    assert_eq!(report.schema_version, EPIC_REARM_WIRE_SCHEMA_VERSION);
    assert!(report.counts.values().all(|count| *count == 0));
}

#[test]
fn unsupported_schema_is_an_error() {
    let mut input = request(Vec::new());
    input.schema_version = EPIC_REARM_WIRE_SCHEMA_VERSION + 1;
    assert_eq!(
        evaluate_epic_rearm(&input),
        Err(EpicRearmError::UnsupportedSchema {
            found: EPIC_REARM_WIRE_SCHEMA_VERSION + 1,
            expected: EPIC_REARM_WIRE_SCHEMA_VERSION,
        })
    );
}

#[test]
fn reason_names_match_their_serde_names() {
    for reason in EpicRearmEpicReasonWire::ALL {
        assert_eq!(serde_json::to_value(reason).unwrap(), reason.as_str());
    }
    for reason in EpicRearmSlotReasonWire::ALL {
        assert_eq!(serde_json::to_value(reason).unwrap(), reason.as_str());
    }
    assert_eq!(
        serde_json::to_value(EpicRearmActionWire::NotifyLiveOwner).unwrap(),
        "notify_live_owner"
    );
}

#[test]
fn wire_round_trips_and_rejects_unknown_fields() {
    let input = request(vec![epic("e", vec![land("e"), phase("e", 1)])]);
    let value = serde_json::to_value(&input).unwrap();
    let parsed: EpicRearmInputWire = serde_json::from_value(value).unwrap();
    assert_eq!(parsed, input);

    let minimal: EpicRearmInputWire =
        serde_json::from_value(serde_json::json!({
            "current_boot_id": NOW_BOOT,
            "epics": [{
                "project_id": "proj",
                "epic_id": "e",
                "slots": [{"name": "e.land"}]
            }]
        }))
        .unwrap();
    assert_eq!(minimal.schema_version, EPIC_REARM_WIRE_SCHEMA_VERSION);
    let slot = &minimal.epics[0].slots[0];
    assert_eq!(slot.role, EpicRearmSlotRoleWire::Other);
    assert_eq!(slot.liveness, EpicRearmLivenessWire::Unknown);
    // Missing status fails closed.
    assert_eq!(only(&minimal).reason, EpicRearmEpicReasonWire::EpicUnknown);

    let extra = serde_json::json!({"current_boot_id": NOW_BOOT, "surprise": 1});
    assert!(serde_json::from_value::<EpicRearmInputWire>(extra).is_err());
    let bad_role = serde_json::json!({
        "epics": [{
            "project_id": "proj",
            "epic_id": "e",
            "slots": [{"name": "e.land", "role": "captain"}]
        }]
    });
    assert!(serde_json::from_value::<EpicRearmInputWire>(bad_role).is_err());

    let report = report(&input);
    let value = serde_json::to_value(&report).unwrap();
    assert_eq!(value["verdicts"][0]["action"], "rearm");
    assert_eq!(value["verdicts"][0]["reason"], "eligible");
    let parsed: EpicRearmReportWire = serde_json::from_value(value).unwrap();
    assert_eq!(parsed, report);
}

/// The account of a machine whose old boot was handled without a word about
/// the epic, so that no waiter from it may be relaunched.
fn passed_over() -> RestartHistoryWire {
    RestartHistoryWire {
        recovers: true,
        scan_complete: true,
        handled_boot_ids: vec![OLD_BOOT.to_string()],
        records: vec![],
    }
}

#[test]
fn a_restart_keeps_an_eligible_epic_down_in_both_modes() {
    let off = RestartHistoryWire {
        recovers: false,
        ..passed_over()
    };
    let searching = RestartHistoryWire {
        scan_complete: false,
        ..passed_over()
    };
    for guard in [false, true] {
        for (history, reason) in [
            (off.clone(), EpicRearmEpicReasonWire::RecoveryOff),
            (searching.clone(), EpicRearmEpicReasonWire::RestartActive),
            (passed_over(), EpicRearmEpicReasonWire::LeftToRestart),
        ] {
            let mut input = request(vec![epic("e", vec![land("e")])]);
            input.guard = guard;
            input.restarts = Some(history);
            let verdict = only(&input);
            assert_eq!(verdict.action, EpicRearmActionWire::Skip);
            assert_eq!(verdict.reason, reason);
            assert!(verdict.rearm_slots.is_empty());
        }
    }
}

#[test]
fn a_restart_hides_a_live_owner_but_no_crash() {
    let slots = vec![land("e"), live(phase("e", 1)), same_boot(phase("e", 2))];
    let mut input = request(vec![epic("e", slots)]);
    input.restarts = Some(passed_over());
    let verdict = only(&input);
    assert_eq!(verdict.reason, EpicRearmEpicReasonWire::LeftToRestart);
    assert_eq!(verdict.crashed_slots.len(), 1);
    assert_eq!(verdict.live_slots, vec!["e.1"]);
}

#[test]
fn a_restart_has_no_say_about_an_epic_without_re_armable_waiters() {
    let mut input = request(vec![epic("e", vec![same_boot(land("e"))])]);
    input.restarts = Some(RestartHistoryWire::default());
    let verdict = only(&input);
    assert_eq!(
        verdict.reason,
        EpicRearmEpicReasonWire::NoPreviousBootWaiters
    );
}

#[test]
fn a_restart_record_of_another_version_is_an_error() {
    let mut record: crate::machine_restart::RestartRecordWire =
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "restart_id": "r",
            "kind": "unplanned",
            "state": "settled",
            "revision": 1,
            "created_at": 1.0,
            "updated_at": 1.0,
        }))
        .unwrap();
    record.schema_version = 99;
    let mut input = request(vec![epic("e", vec![land("e")])]);
    input.restarts = Some(RestartHistoryWire {
        records: vec![record],
        ..passed_over()
    });
    assert!(matches!(
        evaluate_epic_rearm(&input),
        Err(EpicRearmError::Restart(_))
    ));
}
