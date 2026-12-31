//! Deterministic work planning for `sase bead work`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::dependency_waves::layer_dependency_waves;

use super::read::read_store_issues;
use super::wire::{
    BeadError, BeadTierWire, IssueTypeWire, IssueWire, PhaseSizeWire,
    StatusWire,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhaseAssignmentWire {
    pub bead_id: String,
    pub agent_name: String,
    pub model: String,
    pub size: String,
    /// The phase bead's commit expectation; `false` only for an epic plan's
    /// `expect_commit: false` phase. Absent from older payloads means `true`.
    #[serde(default = "expect_commit_default")]
    pub expect_commit: bool,
    pub waits_on: Vec<String>,
    #[serde(default)]
    pub blocker_bead_ids: Vec<String>,
    pub wave: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EpicWorkPlanWire {
    pub epic_id: String,
    pub launch_tag_id: String,
    pub total_phase_count: usize,
    #[serde(default)]
    pub phase_bead_ids: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    pub waves: Vec<Vec<PhaseAssignmentWire>>,
    pub land_agent_name: String,
    pub land_model: String,
    pub land_waits_on: Vec<String>,
}

fn expect_commit_default() -> bool {
    true
}

pub fn build_epic_work_plan(
    beads_dir: &Path,
    epic_id: &str,
) -> Result<EpicWorkPlanWire, BeadError> {
    build_epic_work_plan_from_issues(read_store_issues(beads_dir)?, epic_id)
}

pub fn build_epic_work_plan_from_issues(
    issues: Vec<IssueWire>,
    epic_id: &str,
) -> Result<EpicWorkPlanWire, BeadError> {
    let issue_by_id: BTreeMap<&str, &IssueWire> = issues
        .iter()
        .map(|issue| (issue.id.as_str(), issue))
        .collect();
    let epic = issue_by_id.get(epic_id).ok_or_else(|| BeadError {
        kind: "not_found".to_string(),
        message: format!("Epic '{epic_id}' not found"),
    })?;
    if epic.issue_type != IssueTypeWire::Plan {
        return Err(BeadError::validation(format!(
            "'{epic_id}' is not a plan/epic bead"
        )));
    }
    if epic.tier != Some(BeadTierWire::Epic) {
        return Err(BeadError::validation(format!(
            "'{epic_id}' is not an epic bead"
        )));
    }
    let children: Vec<&IssueWire> = issues
        .iter()
        .filter(|issue| issue.parent_id.as_deref() == Some(epic_id))
        .collect();
    let mut phase_children: Vec<&IssueWire> = children
        .iter()
        .copied()
        .filter(|issue| issue.issue_type == IssueTypeWire::Phase)
        .collect();
    phase_children
        .sort_by_key(|phase| (phase.created_at.as_str(), phase.id.as_str()));
    let total_phase_count = phase_children.len();
    let phase_bead_ids = phase_children
        .iter()
        .map(|phase| phase.id.clone())
        .collect();
    if phase_children.is_empty() {
        return Err(BeadError::validation(format!(
            "Epic '{epic_id}' has no authored phase children"
        )));
    }
    let open_phases: Vec<&IssueWire> = phase_children
        .iter()
        .copied()
        .filter(|issue| issue.status != StatusWire::Closed)
        .collect();

    let in_epic_phase_ids: BTreeSet<&str> = phase_children
        .iter()
        .map(|issue| issue.id.as_str())
        .collect();
    let schedulable_phases: Vec<&IssueWire> = open_phases
        .iter()
        .copied()
        .filter(|phase| {
            !issues.iter().any(|issue| {
                issue.parent_id.as_deref() == Some(phase.id.as_str())
                    && issue.issue_type == IssueTypeWire::Plan
                    && issue.status != StatusWire::Closed
            })
        })
        .collect();
    let schedulable_phase_ids: BTreeSet<&str> = schedulable_phases
        .iter()
        .map(|issue| issue.id.as_str())
        .collect();

    let mut deps: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut blocker_bead_ids: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut warnings = BTreeSet::new();
    for phase in &schedulable_phases {
        let mut scheduled_blockers: BTreeSet<&str> = BTreeSet::new();
        let mut in_epic_blockers: BTreeSet<&str> = BTreeSet::new();
        for dep in &phase.dependencies {
            let blocker_id = dep.depends_on_id.as_str();
            if in_epic_phase_ids.contains(blocker_id) {
                in_epic_blockers.insert(blocker_id);
                if schedulable_phase_ids.contains(blocker_id) {
                    scheduled_blockers.insert(blocker_id);
                }
                continue;
            }
            let Some(blocker) = issue_by_id.get(blocker_id) else {
                warnings.insert(format!(
                    "Phase '{}' depends on missing blocker '{}'; treating the dangling dependency as satisfied",
                    phase.id, blocker_id
                ));
                continue;
            };
            if blocker.status != StatusWire::Closed {
                return Err(BeadError {
                    kind: "cross_epic_blocker".to_string(),
                    message: format!(
                        "Phase '{}' depends on out-of-epic blocker '{}' that is not closed",
                        phase.id, blocker_id
                    ),
                });
            }
        }
        deps.insert(phase.id.as_str(), scheduled_blockers);
        blocker_bead_ids.insert(phase.id.as_str(), in_epic_blockers);
    }

    let sort_key: BTreeMap<&str, (&str, &str)> = schedulable_phases
        .iter()
        .map(|phase| {
            (
                phase.id.as_str(),
                (phase.created_at.as_str(), phase.id.as_str()),
            )
        })
        .collect();
    let layered =
        layer_dependency_waves(&schedulable_phase_ids, &deps, &sort_key);
    if !layered.unresolved.is_empty() {
        return Err(BeadError {
            kind: "cycle".to_string(),
            message: format!(
                "Cycle detected among phases of epic '{}': {}",
                epic_id,
                format_id_list(layered.unresolved.iter().copied())
            ),
        });
    }
    let waves = layered.waves;

    let assigned_waves = waves
        .iter()
        .enumerate()
        .map(|(wave_index, wave_ids)| {
            wave_ids
                .iter()
                .map(|pid| {
                    let phase =
                        issue_by_id.get(*pid).expect("open phase id exists");
                    let waits_on = deps
                        .get(pid)
                        .into_iter()
                        .flat_map(|ids| ids.iter().copied())
                        .map(phase_agent_name)
                        .collect();
                    let blocker_bead_ids = blocker_bead_ids
                        .get(pid)
                        .into_iter()
                        .flat_map(|ids| ids.iter().copied())
                        .map(str::to_string)
                        .collect();
                    PhaseAssignmentWire {
                        bead_id: (*pid).to_string(),
                        agent_name: phase_agent_name(pid),
                        model: phase.model.clone(),
                        size: phase
                            .size
                            .as_ref()
                            .map(PhaseSizeWire::as_str)
                            .unwrap_or_default()
                            .to_string(),
                        expect_commit: phase.expect_commit,
                        waits_on,
                        blocker_bead_ids,
                        wave: wave_index,
                    }
                })
                .collect()
        })
        .collect();

    let land_waits_on = waves
        .iter()
        .flat_map(|wave_ids| wave_ids.iter())
        .copied()
        .map(phase_agent_name)
        .collect();

    Ok(EpicWorkPlanWire {
        epic_id: epic_id.to_string(),
        launch_tag_id: epic_id.to_string(),
        total_phase_count,
        phase_bead_ids,
        warnings: warnings.into_iter().collect(),
        waves: assigned_waves,
        land_agent_name: land_agent_name(epic_id),
        land_model: epic.model.clone(),
        land_waits_on,
    })
}

fn phase_agent_name(bead_id: &str) -> String {
    bead_id.to_string()
}

fn land_agent_name(epic_id: &str) -> String {
    format!("{epic_id}.land")
}

fn format_id_list<'a>(ids: impl Iterator<Item = &'a str>) -> String {
    format!(
        "[{}]",
        ids.map(|id| format!("'{id}'"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bead::wire::DependencyWire;

    fn epic(id: &str) -> IssueWire {
        issue(id, IssueTypeWire::Plan, None)
    }

    fn epic_child(id: &str, parent_id: &str) -> IssueWire {
        issue(id, IssueTypeWire::Plan, Some(parent_id))
    }

    fn phase(id: &str, parent_id: &str) -> IssueWire {
        issue(id, IssueTypeWire::Phase, Some(parent_id))
    }

    fn issue(
        id: &str,
        issue_type: IssueTypeWire,
        parent_id: Option<&str>,
    ) -> IssueWire {
        let tier =
            (issue_type == IssueTypeWire::Plan).then_some(BeadTierWire::Epic);
        IssueWire {
            id: id.to_string(),
            title: id.to_string(),
            status: StatusWire::Open,
            issue_type,
            tier,
            parent_id: parent_id.map(str::to_string),
            owner: String::new(),
            assignee: String::new(),
            created_at: format!("2026-01-01T00:00:{id}Z"),
            created_by: String::new(),
            updated_at: String::new(),
            closed_at: None,
            close_reason: None,
            close_event_id: None,
            close_provenance: None,
            resolution: None,
            completion_failure: None,
            close_history: Vec::new(),
            description: String::new(),
            notes: Vec::new(),
            design: String::new(),
            refs: Vec::new(),
            links: Vec::new(),
            plus_one_evidence: Vec::new(),
            snooze: None,
            model: String::new(),
            size: None,
            expect_commit: true,
            task_type: None,
            task_type_fields: BTreeMap::new(),
            is_ready_to_work: false,
            changespec_name: String::new(),
            changespec_bug_id: String::new(),
            external_ref: String::new(),
            creation_reason: String::new(),
            return_record: None,
            contributions: Vec::new(),
            close_requires_return: false,
            close_requires_answer: false,
            close_on_delegated_child: false,
            works_on: None,
            dependencies: vec![],
        }
    }

    fn depends(issue: &mut IssueWire, blocker_id: &str) {
        issue.dependencies.push(DependencyWire {
            issue_id: issue.id.clone(),
            depends_on_id: blocker_id.to_string(),
            created_at: String::new(),
            created_by: String::new(),
        });
    }

    #[test]
    fn plans_diamond_dag_in_waves() {
        let p1 = phase("p1", "e1");
        let mut p2 = phase("p2", "e1");
        let mut p3 = phase("p3", "e1");
        let mut p4 = phase("p4", "e1");
        depends(&mut p2, "p1");
        depends(&mut p3, "p1");
        depends(&mut p4, "p2");
        depends(&mut p4, "p3");

        let plan = build_epic_work_plan_from_issues(
            vec![epic("e1"), p1, p2, p3, p4],
            "e1",
        )
        .unwrap();

        assert_eq!(plan.waves.len(), 3);
        assert_eq!(plan.waves[0][0].bead_id, "p1");
        assert_eq!(
            plan.waves[1].iter().map(|a| &a.bead_id).collect::<Vec<_>>(),
            vec!["p2", "p3"]
        );
        assert_eq!(plan.waves[2][0].waits_on, vec!["p2", "p3"]);
        assert_eq!(plan.waves[2][0].blocker_bead_ids, vec!["p2", "p3"]);
        assert_eq!(plan.land_agent_name, "e1.land");
        assert_eq!(plan.land_waits_on, vec!["p1", "p2", "p3", "p4"]);
        assert_eq!(plan.launch_tag_id, "e1");
        assert_eq!(plan.phase_bead_ids, vec!["p1", "p2", "p3", "p4"]);
    }

    #[test]
    fn standalone_epic_uses_epic_launch_tag() {
        let plan = build_epic_work_plan_from_issues(
            vec![epic("e1"), phase("p1", "e1")],
            "e1",
        )
        .unwrap();

        assert_eq!(plan.epic_id, "e1");
        assert_eq!(plan.launch_tag_id, "e1");
    }

    #[test]
    fn total_phase_count_includes_closed_phases() {
        let mut closed = phase("p1", "e1");
        closed.status = StatusWire::Closed;

        let plan = build_epic_work_plan_from_issues(
            vec![epic("e1"), closed, phase("p2", "e1")],
            "e1",
        )
        .unwrap();

        assert_eq!(plan.total_phase_count, 2);
        assert_eq!(plan.phase_bead_ids, vec!["p1", "p2"]);
        assert_eq!(plan.waves.len(), 1);
        assert_eq!(plan.waves[0][0].bead_id, "p2");
    }

    #[test]
    fn closed_only_plan_returns_land_only_work_plan() {
        let mut epic = epic("e1");
        epic.model = "codex/gpt-5.6-sol".to_string();
        let mut p1 = phase("p1", "e1");
        p1.status = StatusWire::Closed;
        let mut p2 = phase("p2", "e1");
        p2.status = StatusWire::Closed;

        let plan =
            build_epic_work_plan_from_issues(vec![epic, p1, p2], "e1").unwrap();

        assert_eq!(plan.total_phase_count, 2);
        assert_eq!(plan.phase_bead_ids, vec!["p1", "p2"]);
        assert!(plan.waves.is_empty());
        assert!(plan.land_waits_on.is_empty());
        assert_eq!(plan.land_agent_name, "e1.land");
        assert_eq!(plan.land_model, "codex/gpt-5.6-sol");
        assert_eq!(plan.launch_tag_id, "e1");
    }

    #[test]
    fn claimed_phase_is_still_scheduled() {
        let mut claimed = phase("p1", "e1");
        claimed.status = StatusWire::Claimed;

        let plan =
            build_epic_work_plan_from_issues(vec![epic("e1"), claimed], "e1")
                .unwrap();

        assert_eq!(plan.waves.len(), 1);
        assert_eq!(plan.waves[0][0].bead_id, "p1");
    }

    #[test]
    fn parent_does_not_change_epic_launch_tag() {
        let plan = build_epic_work_plan_from_issues(
            vec![epic("p0"), epic_child("e1", "p0"), phase("p1", "e1")],
            "e1",
        )
        .unwrap();

        assert_eq!(plan.launch_tag_id, "e1");
    }

    #[test]
    fn land_waits_on_every_launched_phase_in_wave_order() {
        let p1 = phase("p1", "e1");
        let mut p2 = phase("p2", "e1");
        let mut p3 = phase("p3", "e1");
        let p4 = phase("p4", "e1");
        depends(&mut p2, "p1");
        depends(&mut p3, "p2");

        let plan = build_epic_work_plan_from_issues(
            vec![epic("e1"), p1, p2, p3, p4],
            "e1",
        )
        .unwrap();

        assert_eq!(
            plan.waves
                .iter()
                .map(|wave| {
                    wave.iter()
                        .map(|assignment| assignment.bead_id.as_str())
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>(),
            vec![vec!["p1", "p4"], vec!["p2"], vec!["p3"]]
        );
        assert_eq!(plan.land_waits_on, vec!["p1", "p4", "p2", "p3"]);
    }

    #[test]
    fn epic_work_plan_copies_phase_and_land_models() {
        let mut epic = epic("e1");
        epic.model = "claude/opus".to_string();
        let mut p1 = phase("p1", "e1");
        p1.model = "codex/gpt-5.6-sol".to_string();
        p1.size = Some(PhaseSizeWire::Large);
        let p2 = phase("p2", "e1");

        let plan =
            build_epic_work_plan_from_issues(vec![epic, p1, p2], "e1").unwrap();

        assert_eq!(plan.waves[0][0].bead_id, "p1");
        assert_eq!(plan.waves[0][0].model, "codex/gpt-5.6-sol");
        assert_eq!(plan.waves[0][0].size, "large");
        assert_eq!(plan.waves[0][1].bead_id, "p2");
        assert_eq!(plan.waves[0][1].model, "");
        assert_eq!(plan.waves[0][1].size, "");
        assert_eq!(plan.land_model, "claude/opus");
    }

    #[test]
    fn epic_work_plan_copies_phase_commit_expectation() {
        let epic = epic("e1");
        let mut p1 = phase("p1", "e1");
        p1.expect_commit = false;
        let p2 = phase("p2", "e1");

        let plan =
            build_epic_work_plan_from_issues(vec![epic, p1, p2], "e1").unwrap();

        assert_eq!(plan.waves[0][0].bead_id, "p1");
        assert!(!plan.waves[0][0].expect_commit);
        assert_eq!(plan.waves[0][1].bead_id, "p2");
        assert!(plan.waves[0][1].expect_commit);

        // The flag is always serialized on the work-plan wire, and an
        // older payload without it reads back as the default.
        let mut encoded = serde_json::to_value(&plan.waves[0][0]).unwrap();
        assert_eq!(encoded["expect_commit"], serde_json::json!(false));
        encoded.as_object_mut().unwrap().remove("expect_commit");
        let legacy: PhaseAssignmentWire =
            serde_json::from_value(encoded).unwrap();
        assert!(legacy.expect_commit);
    }

    #[test]
    fn child_epics_are_excluded_from_parent_waves() {
        let plan = build_epic_work_plan_from_issues(
            vec![
                epic("e1"),
                phase("e1.1", "e1"),
                epic_child("e1.2", "e1"),
                phase("e1.2.1", "e1.2"),
            ],
            "e1",
        )
        .unwrap();

        assert_eq!(plan.total_phase_count, 1);
        assert_eq!(plan.waves.len(), 1);
        assert_eq!(plan.waves[0].len(), 1);
        assert_eq!(plan.waves[0][0].bead_id, "e1.1");
        assert_eq!(plan.land_waits_on, vec!["e1.1"]);
    }

    #[test]
    fn delegated_phase_is_excluded_but_remains_a_bead_blocker() {
        let delegated = phase("p1", "e1");
        let child_epic = epic_child("child", "p1");
        let mut scheduled = phase("p2", "e1");
        depends(&mut scheduled, "p1");

        let plan = build_epic_work_plan_from_issues(
            vec![epic("e1"), delegated, child_epic, scheduled],
            "e1",
        )
        .unwrap();

        assert_eq!(plan.total_phase_count, 2);
        assert_eq!(plan.phase_bead_ids, vec!["p1", "p2"]);
        assert_eq!(plan.waves.len(), 1);
        assert_eq!(plan.waves[0][0].bead_id, "p2");
        assert!(plan.waves[0][0].waits_on.is_empty());
        assert_eq!(plan.waves[0][0].blocker_bead_ids, vec!["p1"]);
        assert_eq!(plan.land_waits_on, vec!["p2"]);
    }

    #[test]
    fn delegated_only_plan_has_no_waves() {
        let delegated = phase("p1", "e1");
        let child_epic = epic_child("child", "p1");

        let plan = build_epic_work_plan_from_issues(
            vec![epic("e1"), delegated, child_epic],
            "e1",
        )
        .unwrap();

        assert_eq!(plan.total_phase_count, 1);
        assert_eq!(plan.phase_bead_ids, vec!["p1"]);
        assert!(plan.waves.is_empty());
        assert!(plan.land_waits_on.is_empty());
    }

    #[test]
    fn closed_or_removed_child_plan_does_not_exclude_phase() {
        let phase_with_closed_child = phase("p1", "e1");
        let mut closed_child = epic_child("child", "p1");
        closed_child.status = StatusWire::Closed;
        let plan = build_epic_work_plan_from_issues(
            vec![epic("e1"), phase_with_closed_child, closed_child],
            "e1",
        )
        .unwrap();
        assert_eq!(plan.waves[0][0].bead_id, "p1");

        let plan_without_child = build_epic_work_plan_from_issues(
            vec![epic("e1"), phase("p1", "e1")],
            "e1",
        )
        .unwrap();
        assert_eq!(plan_without_child.waves[0][0].bead_id, "p1");
    }

    #[test]
    fn closed_in_epic_blocker_is_only_a_bead_wait() {
        let mut closed = phase("p1", "e1");
        closed.status = StatusWire::Closed;
        let mut scheduled = phase("p2", "e1");
        depends(&mut scheduled, "p1");

        let plan = build_epic_work_plan_from_issues(
            vec![epic("e1"), closed, scheduled],
            "e1",
        )
        .unwrap();

        assert!(plan.waves[0][0].waits_on.is_empty());
        assert_eq!(plan.waves[0][0].blocker_bead_ids, vec!["p1"]);
    }

    #[test]
    fn rejects_open_out_of_epic_blocker() {
        let mut p1 = phase("p1", "e1");
        depends(&mut p1, "ext");

        let err = build_epic_work_plan_from_issues(
            vec![epic("e1"), epic("e2"), phase("ext", "e2"), p1],
            "e1",
        )
        .unwrap_err();

        assert_eq!(err.kind, "cross_epic_blocker");
        assert!(err.message.contains("'ext'"));
    }

    #[test]
    fn missing_out_of_epic_blocker_is_satisfied_with_warning() {
        let mut p1 = phase("p1", "e1");
        depends(&mut p1, "missing");

        let plan = build_epic_work_plan_from_issues(vec![epic("e1"), p1], "e1")
            .unwrap();

        assert_eq!(plan.waves.len(), 1);
        assert_eq!(plan.waves[0][0].bead_id, "p1");
        assert_eq!(
            plan.warnings,
            vec![
                "Phase 'p1' depends on missing blocker 'missing'; treating the dangling dependency as satisfied"
            ]
        );
    }

    #[test]
    fn rejects_epic_with_no_phase_children() {
        let err = build_epic_work_plan_from_issues(vec![epic("e1")], "e1")
            .unwrap_err();

        assert_eq!(err.kind, "validation");
        assert_eq!(err.message, "Epic 'e1' has no authored phase children");
    }

    #[test]
    fn detects_cycles() {
        let mut p1 = phase("p1", "e1");
        let mut p2 = phase("p2", "e1");
        depends(&mut p1, "p2");
        depends(&mut p2, "p1");

        let err =
            build_epic_work_plan_from_issues(vec![epic("e1"), p1, p2], "e1")
                .unwrap_err();

        assert_eq!(err.kind, "cycle");
    }

    #[test]
    fn epic_launch_layers_match_clan_layers_for_declared_phase_waits() {
        let p1 = phase("p1", "e1");
        let mut p2 = phase("p2", "e1");
        let mut p3 = phase("p3", "e1");
        let mut p4 = phase("p4", "e1");
        depends(&mut p2, "p1");
        depends(&mut p3, "p1");
        depends(&mut p4, "p2");
        depends(&mut p4, "p3");
        let plan = build_epic_work_plan_from_issues(
            vec![epic("e1"), p1, p2, p3, p4],
            "e1",
        )
        .unwrap();

        let launch_rank: BTreeMap<&str, usize> = plan
            .phase_bead_ids
            .iter()
            .enumerate()
            .map(|(rank, bead_id)| (bead_id.as_str(), rank))
            .collect();
        let mut members = Vec::new();
        for assignment in plan.waves.iter().flatten() {
            members.push(crate::clan_waves::ClanWaveMemberWire {
                key: assignment.bead_id.clone(),
                name: format!("e1.{}", assignment.bead_id),
                launch_key: format!(
                    "{:02}",
                    launch_rank[assignment.bead_id.as_str()]
                ),
                wait_for: assignment
                    .waits_on
                    .iter()
                    .map(|name| format!("e1.{name}"))
                    .collect(),
                phase_bead_id: Some(assignment.bead_id.clone()),
                ..Default::default()
            });
        }
        members.push(crate::clan_waves::ClanWaveMemberWire {
            key: "land".to_string(),
            name: plan.land_agent_name.clone(),
            launch_key: "99".to_string(),
            wait_for: plan
                .land_waits_on
                .iter()
                .map(|name| format!("e1.{name}"))
                .collect(),
            seal: true,
            ..Default::default()
        });
        let clan = crate::clan_waves::project_clan_waves(
            &crate::clan_waves::ClanWaveRequestWire {
                clan_names: vec!["e1".to_string()],
                members,
            },
        );

        let planned = plan
            .waves
            .iter()
            .map(|wave| {
                wave.iter()
                    .map(|assignment| format!("e1.{}", assignment.bead_id))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let projected = clan
            .waves
            .iter()
            .filter(|wave| wave.number.is_some())
            .map(|wave| {
                wave.member_keys
                    .iter()
                    .map(|key| format!("e1.{key}"))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(projected, planned);
        assert!(clan.has_seal);
        assert!(clan.waves.last().unwrap().seal);
        assert_eq!(
            clan.members
                .iter()
                .find(|member| member.key == "land")
                .unwrap()
                .wave_index,
            Some(plan.waves.len() as u32 + 1)
        );
    }
}
