use anyhow::Result;
use research_swarm::{
    build::{self, BuildOptions, RowWriter},
    graph::{Direction, Graph},
    parse_work_id,
    rank::{self, Candidate, Order, SeedCounts},
};
use serde_json::json;
use std::{
    collections::{BTreeSet, VecDeque},
    fs,
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

fn options() -> BuildOptions {
    BuildOptions {
        memory_bytes: 64 * 1024 * 1024,
        shard_owners: 2,
        shard_edges: 3,
    }
}
fn rows(path: &Path, values: &[(u64, &[u64])]) -> Result<PathBuf> {
    let mut out = RowWriter::create(path)?;
    for &(owner, targets) in values {
        out.push(owner, &mut targets.to_vec(), true)?;
    }
    out.finish()?;
    Ok(path.into())
}
fn example(root: &Path) -> Result<Graph> {
    let rows = rows(
        &root.join("input.rows"),
        &[
            (1, &[3, 2, 2, 1]),
            (2, &[3]),
            (3, &[1]),
            (4, &[3]),
            (5, &[]),
        ],
    )?;
    build::build(
        &[rows.clone(), rows],
        &root.join("graph"),
        &root.join("scratch"),
        &options(),
        json!({"fixture": true}),
    )?;
    Graph::open(root.join("graph"))
}
fn external(graph: &Graph, ids: &[u32]) -> Vec<u64> {
    ids.iter()
        .map(|&id| graph.external_id(id).unwrap())
        .collect()
}

#[test]
fn exact_directed_cycle_isolates_and_round_trip() -> Result<()> {
    let root = tempfile::tempdir()?;
    let graph = example(root.path())?;
    assert_eq!(graph.manifest().vertices, 5);
    assert_eq!(graph.manifest().edges, 5);
    assert_eq!(graph.manifest().provenance["duplicate_source_rows"], 5);
    let outgoing: [&[u32]; 5] = [&[1, 2], &[2], &[0], &[2], &[]];
    let incoming: [&[u32]; 5] = [&[2], &[0], &[0, 1, 3], &[], &[]];
    for id in 0..5 {
        assert_eq!(graph.references(id)?, outgoing[id as usize]);
        assert_eq!(graph.citers(id)?, incoming[id as usize]);
        assert_eq!(graph.lookup(graph.external_id(id).unwrap()), Some(id));
        assert!(graph.has_source_row(id)?);
    }
    assert_eq!(graph.degree(2)?, (3, 1));
    assert_eq!(graph.lookup(6), None);
    assert!(graph.references(5).is_err());
    assert_eq!(graph.statistics().density, 0.25);
    assert!(graph.manifest().shards.len() >= 3);
    graph.validate()?;
    drop(graph);
    Graph::open(root.path().join("graph"))?.validate()?;
    Ok(())
}

#[test]
fn hop_limits_multisource_caps_and_induced_edges() -> Result<()> {
    let root = tempfile::tempdir()?;
    let graph = example(root.path())?;
    for (direction, depth, expected) in [
        (Direction::References, 0, vec![1]),
        (Direction::References, 1, vec![1, 2, 3]),
        (Direction::Citers, 1, vec![1, 3]),
        (Direction::Citers, 2, vec![1, 2, 3, 4]),
        (Direction::Both, 1, vec![1, 2, 3]),
        (Direction::Both, 99, vec![1, 2, 3, 4]),
    ] {
        let found = graph.neighborhood(&[1], direction, depth, 10)?;
        assert_eq!(external(&graph, &found.ids), expected);
        assert!(!found.truncated);
    }
    let all = graph.neighborhood(&[1, 5, 1], Direction::Both, 8, 5)?;
    assert_eq!(external(&graph, &all.ids), vec![1, 2, 3, 4, 5]);
    assert!(!all.truncated);
    assert!(graph.neighborhood(&[1], Direction::Both, 8, 3)?.truncated);
    assert!(!graph.neighborhood(&[1], Direction::Both, 1, 3)?.truncated);
    assert!(graph.neighborhood(&[99], Direction::Both, 2, 10).is_err());
    assert!(graph.neighborhood(&[1, 5], Direction::Both, 2, 1).is_err());
    let chosen = graph.neighborhood(&[1], Direction::References, 1, 100)?;
    build::save_induced(
        &graph,
        &chosen.ids,
        &root.path().join("subgraph"),
        &root.path().join("scratch"),
        &options(),
        json!({"depth": 1}),
    )?;
    let subgraph = Graph::open(root.path().join("subgraph"))?;
    assert_eq!(subgraph.manifest().vertices, 3);
    assert_eq!(subgraph.manifest().edges, 4); // Includes 2→3 and 3→1, not just BFS tree edges.
    assert_eq!(subgraph.statistics().density, 4.0 / 6.0);
    subgraph.validate()?;
    Ok(())
}

#[test]
fn analysis_distinguishes_internal_edges_boundary_and_reachability() -> Result<()> {
    let root = tempfile::tempdir()?;
    let graph = example(root.path())?;
    for (direction, depth, vertices, internal, incoming, outgoing, complete) in [
        (Direction::Both, 0, 1, 0, 1, 2, false),
        (Direction::Both, 1, 3, 4, 1, 0, false),
        (Direction::Citers, 1, 2, 2, 2, 1, false),
        (Direction::References, 1000, 3, 4, 1, 0, true),
        (Direction::Both, 1000, 4, 5, 0, 0, true),
    ] {
        let stats = graph.analyze_neighborhood(&[1, 1], direction, depth, 1 << 20)?;
        assert_eq!((stats.vertices, stats.internal_edges), (vertices, internal));
        assert_eq!(
            (stats.incoming_boundary_edges, stats.outgoing_boundary_edges),
            (incoming, outgoing)
        );
        assert_eq!(stats.total_in_degree, internal + incoming);
        assert_eq!(stats.total_out_degree, internal + outgoing);
        assert_eq!(stats.complete_reachable_set, complete);
        assert_eq!(stats.source_rows, vertices);
        assert_eq!(stats.reference_only_stubs, 0);
    }
    let stats = graph.analyze_neighborhood(&[1], Direction::Both, 1000, 1 << 20)?;
    assert_eq!(stats.vertices_by_distance, [1, 2, 1]);
    assert_eq!(stats.max_distance, 2);
    let isolated = graph.analyze_neighborhood(&[5], Direction::Both, 1000, 1 << 20)?;
    assert_eq!(isolated.vertices_by_distance, [1]);
    assert!(isolated.complete_reachable_set);
    assert_eq!(isolated.density, 0.0);
    assert!(
        graph
            .analyze_neighborhood(&[1], Direction::Both, 1000, 1)
            .is_err()
    );
    assert!(
        graph
            .analyze_neighborhood(&[99], Direction::Both, 1000, 1 << 20)
            .is_err()
    );
    assert!(
        graph
            .analyze_neighborhood(&[], Direction::Both, 1000, 1 << 20)
            .is_err()
    );
    Ok(())
}

#[test]
fn stubs_numeric_ids_empty_graph_and_empty_adjacency_files() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = root.path().join("graph");
    let scratch = root.path().join("scratch");
    let path = rows(
        &root.path().join("input.rows"),
        &[(10, &[7_165_367_461]), (2, &[])],
    )?;
    build::build(&[path], &store, &scratch, &options(), json!(null))?;
    let graph = Graph::open(&store)?;
    assert_eq!(external(&graph, &[0, 1, 2]), [2, 10, 7_165_367_461]);
    assert!(!graph.has_source_row(2)?);
    assert!(graph.has_source_row(0)?);
    assert!(graph.references(2)?.is_empty());
    assert_eq!(graph.citers(2)?, &[1]);
    let stats =
        graph.analyze_neighborhood(&[7_165_367_461], Direction::References, 1000, 1 << 20)?;
    assert_eq!(stats.reference_only_stubs, 1);
    assert_eq!(stats.source_rows, 0);
    assert_eq!(stats.incoming_boundary_edges, 1);
    assert!(stats.complete_reachable_set);
    build::save_induced(
        &graph,
        &[2],
        &root.path().join("stub"),
        &scratch,
        &options(),
        json!(null),
    )?;
    let stub = Graph::open(root.path().join("stub"))?;
    assert_eq!(stub.statistics().reference_only_stubs, 1);
    assert_eq!(stub.statistics().density, 0.0);
    stub.validate()?;
    build::build(&[], &store, &scratch, &options(), json!(null))?;
    let empty = Graph::open(store)?;
    assert_eq!(empty.manifest().vertices, 0);
    assert_eq!(empty.statistics().density, 0.0);
    empty.validate()?;
    // An existing mapping still serves the previous generation after publication.
    assert_eq!(graph.references(1)?, &[2]);
    Ok(())
}

#[test]
fn failed_build_preserves_current_and_detects_conflicting_rows() -> Result<()> {
    let root = tempfile::tempdir()?;
    let graph = example(root.path())?;
    let store = root.path().join("graph");
    let before = fs::read(store.join("CURRENT"))?;
    let conflicting = rows(&root.path().join("bad.rows"), &[(1, &[2]), (1, &[3])])?;
    let error = build::build(
        std::slice::from_ref(&conflicting),
        &store,
        &root.path().join("scratch"),
        &options(),
        json!(null),
    )
    .unwrap_err();
    let message = format!("{error:#}");
    assert!(message.contains("conflicting bibliographies for W1"));
    assert!(message.contains("bad.rows row 1") && message.contains("bad.rows row 2"));
    assert_eq!(fs::read(store.join("CURRENT"))?, before);
    let file = fs::OpenOptions::new().write(true).open(&conflicting)?;
    file.set_len(15)?;
    assert!(
        build::build(
            &[conflicting],
            &store,
            &root.path().join("scratch"),
            &options(),
            json!(null)
        )
        .is_err()
    );
    assert_eq!(fs::read(store.join("CURRENT"))?, before);
    assert_eq!(graph.references(0)?, &[1, 2]);
    let too_small = BuildOptions {
        shard_edges: 2,
        ..options()
    };
    assert!(
        build::build(
            &[root.path().join("input.rows")],
            &store,
            &root.path().join("scratch"),
            &too_small,
            json!(null)
        )
        .is_err()
    );
    assert_eq!(fs::read(store.join("CURRENT"))?, before);
    Ok(())
}

#[test]
fn corrupt_files_are_rejected_even_with_recomputed_checksums() -> Result<()> {
    use sha2::{Digest, Sha256};
    let root = tempfile::tempdir()?;
    let graph = example(root.path())?;
    let dir = graph.directory().to_path_buf();
    drop(graph);
    let name = "shards/0/out_ids.u32";
    let mut bytes = fs::read(dir.join(name))?;
    // Change the first neighbor to self; preserve length and recompute digest so
    // structural validation, not merely the checksum, must catch the damage.
    bytes[..4].copy_from_slice(&0u32.to_le_bytes());
    fs::write(dir.join(name), &bytes)?;
    assert!(Graph::open(&dir)?.validate().is_err());
    let mut manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.join("manifest.json"))?)?;
    manifest["files"][name]["sha256"] = json!(format!("{:x}", Sha256::digest(&bytes)));
    fs::write(dir.join("manifest.json"), serde_json::to_vec(&manifest)?)?;
    assert!(
        Graph::open(&dir)?
            .validate()
            .unwrap_err()
            .to_string()
            .contains("invalid neighbors")
    );
    manifest["shards"][1]["first"] = json!(0);
    fs::write(dir.join("manifest.json"), serde_json::to_vec(&manifest)?)?;
    assert!(Graph::open(&dir).is_err());

    for (name, offset, replacement) in [
        ("shards/0/in_ids.u32", 4, 3u32), // Valid IDs/counts, wrong transpose.
        ("shards/0/out_offsets.u32", 4, 4), // Nonmonotonic offsets.
        ("shards/0/out_ids.u32", 0, 99),  // Out-of-universe neighbor.
    ] {
        let root = tempfile::tempdir()?;
        let graph = example(root.path())?;
        let dir = graph.directory().to_path_buf();
        drop(graph);
        let mut bytes = fs::read(dir.join(name))?;
        bytes[offset..offset + 4].copy_from_slice(&replacement.to_le_bytes());
        fs::write(dir.join(name), &bytes)?;
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&fs::read(dir.join("manifest.json"))?)?;
        manifest["files"][name]["sha256"] = json!(format!("{:x}", Sha256::digest(&bytes)));
        fs::write(dir.join("manifest.json"), serde_json::to_vec(&manifest)?)?;
        assert!(Graph::open(&dir)?.validate().is_err(), "{name}");
        // Opening alone must reject a truncated payload before attempting a map.
        fs::OpenOptions::new()
            .write(true)
            .open(dir.join(name))?
            .set_len(1)?;
        assert!(Graph::open(&dir).is_err());
    }
    Ok(())
}

#[test]
fn randomized_graph_and_bfs_match_independent_set_oracle() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("random.rows");
    let mut writer = RowWriter::create(&path)?;
    let mut state = 78297u64;
    let mut oracle = BTreeSet::new();
    let n = 137;
    for owner in (1..=n).rev() {
        let mut targets = Vec::new();
        for _ in 0..owner % 13 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let target = state % n + 1;
            targets.push(target);
            if owner != target {
                oracle.insert((owner, target));
            }
        }
        writer.push(owner, &mut targets, true)?;
    }
    writer.finish()?;
    let opts = BuildOptions {
        shard_edges: 53,
        shard_owners: 7,
        ..options()
    };
    build::build(
        &[path],
        &root.path().join("graph"),
        &root.path().join("scratch"),
        &opts,
        json!(null),
    )?;
    let graph = Graph::open(root.path().join("graph"))?;
    assert_eq!(graph.manifest().edges, oracle.len() as u64);
    for owner in 1..=n {
        let dense = graph.lookup(owner).unwrap();
        assert_eq!(
            external(&graph, graph.references(dense)?),
            oracle
                .iter()
                .filter(|&&(s, _)| s == owner)
                .map(|&(_, t)| t)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            external(&graph, graph.citers(dense)?),
            oracle
                .iter()
                .filter(|&&(_, t)| t == owner)
                .map(|&(s, _)| s)
                .collect::<Vec<_>>()
        );
    }
    for depth in 0..5 {
        let mut visited = BTreeSet::from([11, 79]);
        let mut queue = VecDeque::from([(11, 0), (79, 0)]);
        let mut layers = Vec::<u64>::new();
        while let Some((owner, hops)) = queue.pop_front() {
            layers.resize(layers.len().max(hops as usize + 1), 0);
            layers[hops as usize] += 1;
            if hops == depth {
                continue;
            }
            for &(source, target) in &oracle {
                if source == owner && visited.insert(target) {
                    queue.push_back((target, hops + 1));
                }
                if target == owner && visited.insert(source) {
                    queue.push_back((source, hops + 1));
                }
            }
        }
        let stats = graph.analyze_neighborhood(&[11, 79], Direction::Both, depth, 1 << 20)?;
        let internal = oracle
            .iter()
            .filter(|(s, t)| visited.contains(s) && visited.contains(t))
            .count() as u64;
        let incoming = oracle
            .iter()
            .filter(|(s, t)| !visited.contains(s) && visited.contains(t))
            .count() as u64;
        let outgoing = oracle
            .iter()
            .filter(|(s, t)| visited.contains(s) && !visited.contains(t))
            .count() as u64;
        assert_eq!(stats.vertices, visited.len() as u64);
        assert_eq!(stats.internal_edges, internal);
        assert_eq!(stats.incoming_boundary_edges, incoming);
        assert_eq!(stats.outgoing_boundary_edges, outgoing);
        assert_eq!(stats.vertices_by_distance, layers);
        assert_eq!(stats.complete_reachable_set, incoming == 0 && outgoing == 0);
        assert_eq!(
            external(
                &graph,
                &graph
                    .neighborhood(&[11, 79], Direction::Both, depth, 1000)?
                    .ids
            ),
            visited.into_iter().collect::<Vec<_>>()
        );
    }
    // Ranking counts are set intersections; recompute each from the edge set.
    let cites = |from: u64, to: u64| oracle.contains(&(from, to));
    let count = |keep: &dyn Fn(u64) -> bool| (1..=n).filter(|&x| keep(x)).count() as u32;
    // Seeds with a common citer and a common reference: a union that counted
    // such a neighbor once per seed would inflate the totals.
    let seeds = (1..=n)
        .flat_map(|a| (a + 1..=n).map(move |b| [a, b]))
        .find(|&[a, b]| {
            count(&|x| cites(x, a) && cites(x, b)) > 0 && count(&|x| cites(a, x) && cites(b, x)) > 0
        })
        .expect("two works sharing a citer and a reference");
    let mut ranking = rank::rank(&graph, &[seeds[0], seeds[1], seeds[0]], 1 << 20)?;
    assert_eq!(ranking.seeds, seeds);
    let mut expected = Vec::new();
    for work in 1..=n {
        let cocited =
            |with: &[u64]| count(&|x| cites(x, work) && with.iter().any(|&seed| cites(x, seed)));
        let coupled =
            |with: &[u64]| count(&|x| cites(work, x) && with.iter().any(|&seed| cites(seed, x)));
        if cocited(&seeds) + coupled(&seeds) > 0 {
            expected.push(Candidate {
                id: work,
                is_seed: seeds.contains(&work),
                has_source_row: true,
                citers: count(&|x| cites(x, work)),
                references: count(&|x| cites(work, x)),
                cocitations: cocited(&seeds),
                coupling: coupled(&seeds),
                per_seed: seeds
                    .iter()
                    .map(|&seed| SeedCounts {
                        cocitations: cocited(&[seed]),
                        coupling: coupled(&[seed]),
                        cites_seed: cites(work, seed),
                        cited_by_seed: cites(seed, work),
                    })
                    .collect(),
            });
        }
    }
    assert!(expected.len() > 20 && expected.iter().any(|c| c.cocitations == 0));
    assert_eq!(ranking.candidates, expected);
    let [a, b] = seeds;
    assert_eq!(
        ranking.seed_citers as u32,
        count(&|x| cites(x, a) || cites(x, b))
    );
    assert_eq!(
        ranking.seed_references as u32,
        count(&|x| cites(a, x) || cites(b, x))
    );
    rank::sort(&mut ranking.candidates, Order::CocitationShare);
    assert!(ranking.candidates.windows(2).all(|pair| {
        u64::from(pair[0].cocitations) * u64::from(pair[1].citers)
            >= u64::from(pair[1].cocitations) * u64::from(pair[0].citers)
    }));
    assert!(rank::rank(&graph, &seeds, 1).is_err());
    assert!(rank::rank(&graph, &[a, n + 1], 1 << 20).is_err());
    assert!(rank::rank(&graph, &[], 1 << 20).is_err());
    Ok(())
}

#[test]
fn rank_counts_a_citer_of_two_seeds_once_and_skips_unreached_works() -> Result<()> {
    let root = tempfile::tempdir()?;
    let graph = example(root.path())?;
    // Edges: 1→2, 1→3, 2→3, 3→1, 4→3. Seeds 2 and 3 are cited by {1, 2, 4},
    // work 1 citing both, and cite {1, 3}; isolated work 5 is never reached.
    let ranking = rank::rank(&graph, &[2, 3], 1 << 20)?;
    assert_eq!((ranking.seed_citers, ranking.seed_references), (3, 2));
    let seed = |cocitations, coupling, cites_seed, cited_by_seed| SeedCounts {
        cocitations,
        coupling,
        cites_seed,
        cited_by_seed,
    };
    let work =
        |id, citers, references, cocitations, coupling, per_seed: [SeedCounts; 2]| Candidate {
            id,
            is_seed: id == 2 || id == 3,
            has_source_row: true,
            citers,
            references,
            cocitations,
            coupling,
            per_seed: per_seed.to_vec(),
        };
    assert_eq!(
        ranking.candidates,
        [
            work(
                1,
                1,
                2,
                0,
                1,
                [seed(0, 1, true, false), seed(0, 0, true, true)]
            ),
            work(
                2,
                1,
                1,
                1,
                1,
                [seed(1, 1, false, false), seed(1, 0, true, false)]
            ),
            work(
                3,
                3,
                1,
                3,
                1,
                [seed(1, 0, false, true), seed(3, 1, false, false)]
            ),
            work(
                4,
                0,
                1,
                0,
                1,
                [seed(0, 1, false, false), seed(0, 0, true, false)]
            ),
        ]
    );
    Ok(())
}

#[test]
fn cli_extract_pagination_and_cap_failure() -> Result<()> {
    let root = tempfile::tempdir()?;
    let graph = example(root.path())?;
    let bin = env!("CARGO_BIN_EXE_research-swarm");
    let output = Command::new(bin)
        .args([
            "neighbors",
            graph.directory().to_str().unwrap(),
            "W3",
            "--direction",
            "citers",
            "--offset",
            "1",
            "--limit",
            "1",
        ])
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(value["citers"], json!(["W2"]));
    let output = Command::new(bin)
        .args([
            "analyze",
            graph.directory().to_str().unwrap(),
            "--seeds",
            "W1",
            "--direction",
            "citers",
            "--depth",
            "1",
            "--memory-mib",
            "64",
        ])
        .output()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(value["statistics"]["internal_edges"], 2);
    assert_eq!(value["statistics"]["incoming_boundary_edges"], 2);
    assert_eq!(value["statistics"]["outgoing_boundary_edges"], 1);
    fs::write(
        root.path().join("seeds.txt"),
        "# anchors\nW1\nhttps://openalex.org/W5\n",
    )?;
    let run = |cap: &str| {
        Command::new(bin)
            .args([
                "extract",
                graph.directory().to_str().unwrap(),
                "--seeds-file",
                root.path().join("seeds.txt").to_str().unwrap(),
                "--depth",
                "1",
                "--max-nodes",
                cap,
                "--store",
                root.path().join("subgraph").to_str().unwrap(),
                "--scratch",
                root.path().join("scratch").to_str().unwrap(),
                "--memory-mib",
                "64",
            ])
            .output()
    };
    assert!(!run("2")?.status.success());
    assert!(!root.path().join("subgraph/CURRENT").exists());
    let result = run("4")?;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let saved = Graph::open(root.path().join("subgraph"))?;
    assert_eq!((saved.manifest().vertices, saved.manifest().edges), (4, 4));
    saved.validate()?;
    Ok(())
}

#[test]
fn cli_rank_orders_by_count_or_share_and_applies_floors() -> Result<()> {
    let root = tempfile::tempdir()?;
    // Seed 1 is cited by 3, 10, 11, 12. Work 2 is cited by three of them and
    // five outsiders; work 3 only by two of them. Work 30 shares reference 4.
    let path = rows(
        &root.path().join("input.rows"),
        &[
            (1, &[4]),
            (2, &[]),
            (3, &[1]),
            (10, &[1, 2, 3]),
            (11, &[1, 2, 3]),
            (12, &[1, 2]),
            (20, &[2]),
            (21, &[2]),
            (22, &[2]),
            (23, &[2]),
            (24, &[2]),
            (30, &[4]),
        ],
    )?;
    let store = root.path().join("graph");
    // Work 2 has eight citers, more than the shared fixture's shard edge limit.
    let wide = BuildOptions {
        shard_edges: 8,
        ..options()
    };
    build::build(
        &[path],
        &store,
        &root.path().join("scratch"),
        &wide,
        json!(null),
    )?;
    let run = |extra: &[&str]| -> Result<String> {
        let output = Command::new(env!("CARGO_BIN_EXE_research-swarm"))
            .args([
                "rank",
                store.to_str().unwrap(),
                "--seeds",
                "W1",
                "--memory-mib",
                "1",
            ])
            .args(extra)
            .output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(String::from_utf8(output.stdout)?)
    };
    assert_eq!(
        run(&[])?,
        "id\tseed\thas_source_row\tciters\treferences\tcocitations\tcocitation_share\tcoupling\tcoupling_share\tcites_seeds\tcited_by_seeds\tcocitations_W1\tcoupling_W1\n\
         W1\ttrue\ttrue\t4\t1\t4\t1.0000\t1\t1.0000\t\t\t4\t1\n\
         W2\tfalse\ttrue\t8\t0\t3\t0.3750\t0\t0.0000\t\t\t3\t0\n\
         W3\tfalse\ttrue\t2\t1\t2\t1.0000\t0\t0.0000\tW1\t\t2\t0\n\
         W30\tfalse\ttrue\t0\t1\t0\t0.0000\t1\t1.0000\t\t\t0\t1\n"
    );
    let ids = |text: String| -> Vec<String> {
        let rows = text.lines().skip(1);
        rows.map(|row| row.split('\t').next().unwrap().to_owned())
            .collect()
    };
    assert_eq!(
        ids(run(&["--sort", "cocitation-share"])?),
        ["W1", "W3", "W2", "W30"]
    );
    assert_eq!(
        ids(run(&["--sort", "coupling"])?),
        ["W1", "W30", "W2", "W3"]
    );
    assert_eq!(
        ids(run(&[
            "--sort",
            "cocitation-share",
            "--min-cocitations",
            "3"
        ])?),
        ["W1", "W2"]
    );
    assert_eq!(ids(run(&["--min-coupling", "1", "--limit", "1"])?), ["W1"]);
    let unknown = Command::new(env!("CARGO_BIN_EXE_research-swarm"))
        .args(["rank", store.to_str().unwrap(), "--seeds", "W1,W99"])
        .output()?;
    assert!(!unknown.status.success() && unknown.stdout.is_empty());
    Ok(())
}

#[test]
fn cli_titles_appends_columns_and_sends_key_only_as_header() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = std::thread::spawn(move || -> std::io::Result<String> {
        let (mut stream, _) = listener.accept()?;
        let mut request = Vec::new();
        let mut byte = [0];
        while !request.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte)?;
            request.push(byte[0]);
        }
        let body = r#"{"results": [
            {"id": "https://openalex.org/W3", "title": "Forced\tto be\n Rich?", "publication_year": 2010},
            {"id": "https://openalex.org/W1", "title": null, "publication_year": null}
        ]}"#;
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )?;
        Ok(String::from_utf8_lossy(&request).into_owned())
    });
    let run = |input: &str, args: &[&str], key: Option<&str>| -> Result<std::process::Output> {
        let mut command = Command::new(env!("CARGO_BIN_EXE_research-swarm"));
        command
            .arg("titles")
            .args(args)
            .env_remove("OPENALEX_API_KEY");
        if let Some(key) = key {
            command.env("OPENALEX_API_KEY", key);
        }
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        child.stdin.take().unwrap().write_all(input.as_bytes())?;
        Ok(child.wait_with_output()?)
    };
    let input = "id\tcocitations\nW3\t9\nW2\t5\nhttps://openalex.org/W1\t4\nW3\t1\n";
    // Neither failure may reach the network: the URL has no listener.
    let closed = ["--api-url", "http://127.0.0.1:1"];
    let no_key = run(input, &closed, None)?;
    assert!(!no_key.status.success() && no_key.stdout.is_empty());
    assert!(String::from_utf8_lossy(&no_key.stderr).contains("OPENALEX_API_KEY"));
    let too_many = run(
        input,
        &[&closed[..], &["--max-rows", "3"]].concat(),
        Some("k"),
    )?;
    assert!(!too_many.status.success() && too_many.stdout.is_empty());
    assert!(String::from_utf8_lossy(&too_many.stderr).contains("more than 3 rows"));

    let output = run(input, &["--api-url", &url], Some("secret-test-key"))?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8(output.stdout)?,
        "id\tcocitations\tpublication_year\ttitle\n\
         W3\t9\t2010\tForced to be Rich?\n\
         W2\t5\t\t\n\
         https://openalex.org/W1\t4\t\t\n\
         W3\t1\t2010\tForced to be Rich?\n"
    );
    let request = server.join().unwrap()?;
    let (target, headers) = request.split_once("\r\n").unwrap();
    assert!(target.contains("openalex_id%3AW1%7CW2%7CW3"), "{target}");
    assert!(!target.contains("secret-test-key"));
    assert!(
        headers
            .to_ascii_lowercase()
            .contains("authorization: bearer secret-test-key")
    );
    Ok(())
}

#[test]
fn identifiers_reject_other_namespaces_and_overflow() {
    for value in [
        "W7165367461",
        "https://openalex.org/W7165367461",
        "7165367461",
    ] {
        assert_eq!(parse_work_id(value).unwrap(), 7_165_367_461);
    }
    for value in [
        "",
        "W",
        "W0",
        "A123",
        "https://evil.test/W12",
        "W-1",
        "W1x",
        "W18446744073709551616",
    ] {
        assert!(parse_work_id(value).is_err(), "{value}");
    }
}

#[test]
fn dictionary_translation_handles_numeric_prefix_boundaries() -> Result<()> {
    let candidates = [
        1,
        65535,
        65536,
        (1 << 32) - 1,
        1 << 32,
        (1 << 48) - 1,
        1 << 48,
        (1 << 48) + 1,
        u64::MAX - 1,
        u64::MAX,
    ];
    for highest in [65535, 65536, 1 << 32, u64::MAX] {
        let root = tempfile::tempdir()?;
        let ids: Vec<u64> = candidates.into_iter().filter(|&id| id <= highest).collect();
        let path = root.path().join("boundary.rows");
        let mut output = RowWriter::create(&path)?;
        for (i, &id) in ids.iter().enumerate().rev() {
            output.push(id, &mut vec![ids[(i + 1) % ids.len()]], true)?;
        }
        output.finish()?;
        build::build(
            &[path],
            &root.path().join("graph"),
            &root.path().join("scratch"),
            &options(),
            json!(null),
        )?;
        let graph = Graph::open(root.path().join("graph"))?;
        for (i, &id) in ids.iter().enumerate() {
            assert_eq!(graph.lookup(id), Some(i as u32));
            assert_eq!(
                external(&graph, graph.references(i as u32)?),
                [ids[(i + 1) % ids.len()]]
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "multi-million-edge external-sort and long-cycle validation; run with --release --ignored"]
fn external_runs_preserve_large_cycle_and_deduplicate_across_parts() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("large.rows");
    let mut writer = RowWriter::create(&path)?;
    let n = 600_001u64;
    for owner in (0..n).rev() {
        let mut refs = [1, 17, 97, 701, 8191]
            .map(|offset| (owner + offset) % n + 1)
            .to_vec();
        writer.push(owner + 1, &mut refs, true)?;
    }
    writer.finish()?;
    let opts = BuildOptions {
        shard_owners: 32_000,
        shard_edges: u32::MAX as u64,
        ..options()
    };
    build::build(
        &[path.clone(), path],
        &root.path().join("graph"),
        &root.path().join("scratch"),
        &opts,
        json!(null),
    )?;
    let graph = Graph::open(root.path().join("graph"))?;
    assert_eq!(
        (graph.manifest().vertices, graph.manifest().edges),
        (n, n * 5)
    );
    for id in 0..n as u32 {
        let mut expected = [1, 17, 97, 701, 8191].map(|offset| ((id as u64 + offset) % n) as u32);
        expected.sort_unstable();
        assert_eq!(graph.references(id)?, &expected);
        assert_eq!(graph.degree(id)?, (5, 5));
    }
    assert_eq!(
        graph
            .neighborhood(&[1], Direction::References, n as u32, n as usize)?
            .ids
            .len(),
        n as usize
    );
    Ok(())
}
