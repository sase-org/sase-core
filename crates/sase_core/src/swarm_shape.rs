//! Dependency waves and task ownership for an undeclared swarm.
//!
//! Declared swarms already name their owner. They bypass this analysis because
//! some of their members may legitimately finish after the owner.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::dependency_waves::layer_dependency_waves;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct SwarmShapeRequestWire {
    /// Launch order breaks ties within a wave and orders the loose ends.
    pub agents: Vec<SwarmAgentWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct SwarmAgentWire {
    pub name: String,
    /// Agents in the same fork share a step.
    pub step: usize,
    #[serde(default)]
    pub wait_for: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "code", rename_all = "snake_case")]
pub enum SwarmProblemWire {
    NoAgents,
    DuplicateName {
        name: String,
    },
    LaterStepWait {
        agent: String,
        target: String,
    },
    /// Includes agents blocked by a cycle, not just the cycle itself.
    WaitCycle {
        unresolved: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ExternalWaitWire {
    pub agent: String,
    pub target: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
pub struct SwarmShapeWire {
    /// The existing owner, when exactly one agent has no waiters.
    pub owner: Option<String>,
    /// When several agents have no waiters, a land agent must wait for these.
    pub loose_ends: Vec<String>,
    pub waves: Vec<Vec<String>>,
    /// External waits are informational and cannot affect ownership.
    pub external_waits: Vec<ExternalWaitWire>,
    /// Any problem prevents selecting an owner or suggesting a land agent.
    pub problems: Vec<SwarmProblemWire>,
}

/// Analyze resolved agent names and waits without planning or launching agents.
pub fn analyze_swarm_shape(request: &SwarmShapeRequestWire) -> SwarmShapeWire {
    let agents = &request.agents;
    let mut shape = SwarmShapeWire::default();
    if agents.is_empty() {
        shape.problems.push(SwarmProblemWire::NoAgents);
        return shape;
    }
    let mut order = BTreeMap::new();
    for (index, agent) in agents.iter().enumerate() {
        if order.insert(agent.name.as_str(), index).is_some() {
            shape.problems.push(SwarmProblemWire::DuplicateName {
                name: agent.name.clone(),
            });
        }
    }
    if !shape.problems.is_empty() {
        // A wait cannot identify which of the duplicates it names.
        return shape;
    }

    let mut dependencies = BTreeMap::new();
    let mut waited_on = BTreeSet::new();
    for agent in agents {
        let mut waits = BTreeSet::new();
        for target in &agent.wait_for {
            let Some(&index) = order.get(target.as_str()) else {
                shape.external_waits.push(ExternalWaitWire {
                    agent: agent.name.clone(),
                    target: target.clone(),
                });
                continue;
            };
            if agents[index].step > agent.step {
                shape.problems.push(SwarmProblemWire::LaterStepWait {
                    agent: agent.name.clone(),
                    target: target.clone(),
                });
            }
            waits.insert(target.as_str());
            waited_on.insert(target.as_str());
        }
        dependencies.insert(agent.name.as_str(), waits);
    }

    let ids = order.keys().copied().collect();
    let layout = layer_dependency_waves(&ids, &dependencies, &order);
    shape.waves = layout
        .waves
        .into_iter()
        .map(|wave| wave.into_iter().map(str::to_owned).collect())
        .collect();
    if !layout.unresolved.is_empty() {
        shape.problems.push(SwarmProblemWire::WaitCycle {
            unresolved: agents
                .iter()
                .filter(|agent| layout.unresolved.contains(agent.name.as_str()))
                .map(|agent| agent.name.clone())
                .collect(),
        });
    }
    if shape.problems.is_empty() {
        // In a finite DAG every agent has a path of waiters to a loose end.
        // A unique loose end therefore waits (transitively) for everyone.
        // Even a singleton last wave can miss an earlier independent end.
        shape.loose_ends = agents
            .iter()
            .filter(|agent| !waited_on.contains(agent.name.as_str()))
            .map(|agent| agent.name.clone())
            .collect();
        if shape.loose_ends.len() == 1 {
            shape.owner = shape.loose_ends.pop();
        }
    }
    shape
}

#[cfg(test)]
mod tests;
