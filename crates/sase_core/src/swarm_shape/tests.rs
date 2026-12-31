use super::*;

fn agent(name: &str, step: usize, waits: &[&str]) -> SwarmAgentWire {
    SwarmAgentWire {
        name: name.into(),
        step,
        wait_for: waits.iter().map(|s| s.to_string()).collect(),
    }
}

fn analyze(agents: Vec<SwarmAgentWire>) -> SwarmShapeWire {
    analyze_swarm_shape(&SwarmShapeRequestWire { agents })
}

#[test]
fn one_agent_alone_in_the_last_wave_can_miss_an_independent_agent() {
    let mut agents = vec![
        agent("research", 1, &[]),
        agent("audit", 1, &[]),
        agent("build", 2, &["research"]),
    ];
    let shape = analyze(agents.clone());
    assert!(shape.problems.is_empty());
    assert_eq!(shape.waves, [vec!["research", "audit"], vec!["build"]]);
    assert_eq!(shape.owner, None);
    assert_eq!(shape.loose_ends, ["audit", "build"]);

    agents.push(agent("land", 3, &["audit", "build"]));
    let joined = analyze(agents);
    assert_eq!(joined.owner.as_deref(), Some("land"));
    assert!(joined.loose_ends.is_empty());
}

#[test]
fn external_waits_are_reported_without_adding_edges() {
    let shape = analyze(vec![
        agent("first", 1, &["elsewhere"]),
        agent("last", 2, &["first", "first"]),
    ]);
    assert!(shape.problems.is_empty());
    assert_eq!(
        shape.external_waits,
        [ExternalWaitWire {
            agent: "first".into(),
            target: "elsewhere".into()
        }]
    );
    assert_eq!(shape.waves, [vec!["first"], vec!["last"]]);
    assert_eq!(shape.owner.as_deref(), Some("last"));
}

#[test]
fn invalid_graphs_have_no_ownership_decision() {
    for (agents, problem) in [
        (vec![], SwarmProblemWire::NoAgents),
        (
            vec![agent("a", 1, &[]), agent("a", 2, &[])],
            SwarmProblemWire::DuplicateName { name: "a".into() },
        ),
        (
            vec![agent("a", 1, &["b"]), agent("b", 2, &[])],
            SwarmProblemWire::LaterStepWait {
                agent: "a".into(),
                target: "b".into(),
            },
        ),
        (
            vec![agent("a", 1, &["a"]), agent("other", 1, &[])],
            SwarmProblemWire::WaitCycle {
                unresolved: vec!["a".into()],
            },
        ),
        (
            vec![
                agent("z", 1, &["a"]),
                agent("a", 1, &["z"]),
                agent("end", 2, &["a"]),
            ],
            SwarmProblemWire::WaitCycle {
                unresolved: vec!["z".into(), "a".into(), "end".into()],
            },
        ),
    ] {
        let shape = analyze(agents);
        assert_eq!(shape.problems, [problem]);
        assert!(shape.owner.is_none() && shape.loose_ends.is_empty());
    }
}

#[test]
fn owner_reaches_every_agent_in_every_ordered_wait_graph_through_six_agents() {
    let names = ["a", "b", "c", "d", "e", "f"];
    for n in 1..=names.len() {
        // One bit for each possible wait from i to j < i. Compute transitive
        // reachability independently as we build each graph in step order.
        let edge_count = n * (n - 1) / 2;
        for mask in 0..1usize << edge_count {
            let mut edges = mask;
            let mut agents = Vec::new();
            let mut reach = Vec::new();
            for i in 0..n {
                let mut waits = Vec::new();
                let mut reachable = 1usize << i;
                for j in 0..i {
                    if edges & 1 != 0 {
                        waits.push(names[j]);
                        reachable |= reach[j];
                    }
                    edges >>= 1;
                }
                agents.push(agent(names[i], i, &waits));
                reach.push(reachable);
            }
            let shape = analyze(agents);
            assert!(shape.problems.is_empty());
            let expected = reach.iter().position(|&set| set == (1 << n) - 1);
            assert_eq!(
                shape.owner.as_deref(),
                expected.map(|i| names[i]),
                "n={n} mask={mask}"
            );
            if expected.is_none() {
                let ends = (0..n)
                    .filter(|&i| {
                        reach[i + 1..].iter().all(|set| set & (1 << i) == 0)
                    })
                    .map(|i| names[i])
                    .collect::<Vec<_>>();
                assert_eq!(shape.loose_ends, ends, "n={n} mask={mask}");
            } else {
                assert!(shape.loose_ends.is_empty());
            }
        }
    }
}
