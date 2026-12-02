use anyhow::Result;
use research_swarm::{
    build::{self, BuildOptions, RowWriter},
    graph::{Direction, Graph},
    parse_work_id,
};
use serde_json::json;
use std::{
    collections::{BTreeSet, VecDeque},
    fs,
    path::{Path, PathBuf},
    process::Command,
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
