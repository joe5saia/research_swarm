use crate::storage::{Array, sha256};
use anyhow::{Context, Result, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    fs,
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileInfo {
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardInfo {
    pub first: u64,
    pub end: u64,
    pub outgoing: u64,
    pub incoming: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub format_version: u32,
    pub byte_order: String,
    pub vertices: u64,
    pub edges: u64,
    pub source_rows: u64,
    pub provenance: serde_json::Value,
    pub normalization: String,
    pub shards: Vec<ShardInfo>,
    pub files: BTreeMap<String, FileInfo>,
}

struct Shard {
    info: ShardInfo,
    out_offsets: Array<u32>,
    out_ids: Array<u32>,
    in_offsets: Array<u32>,
    in_ids: Array<u32>,
}

/// A read-only generation. Files must not be changed or truncated while mapped.
/// Dense IDs are local to this handle's generation, never durable paper IDs.
pub struct Graph {
    directory: PathBuf,
    manifest: Manifest,
    ids: Array<u64>,
    rows: Array<u8>,
    shards: Vec<Shard>,
}

#[derive(Debug, Clone, Copy, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    References,
    Citers,
    Both,
}

#[derive(Debug, Serialize)]
pub struct Neighborhood {
    /// Dense IDs in ascending order, suitable for an induced graph.
    pub ids: Vec<u32>,
    /// True means the vertex cap, not the depth bound, stopped discovery.
    pub truncated: bool,
}

#[derive(Debug, Serialize)]
pub struct Statistics {
    pub vertices: u64,
    pub edges: u64,
    pub source_rows: u64,
    pub reference_only_stubs: u64,
    /// Directed, loop-free density: E / (V * (V - 1)); zero for V < 2.
    pub density: f64,
    pub mean_in_degree: f64,
    pub mean_out_degree: f64,
    pub storage_bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct NeighborhoodStatistics {
    pub vertices: u64,
    pub source_rows: u64,
    pub reference_only_stubs: u64,
    pub internal_edges: u64,
    pub incoming_boundary_edges: u64,
    pub outgoing_boundary_edges: u64,
    pub total_in_degree: u64,
    pub total_out_degree: u64,
    pub density: f64,
    pub max_distance: u32,
    pub vertices_by_distance: Vec<u64>,
    /// No further vertices are reachable in the requested direction.
    pub complete_reachable_set: bool,
}

impl Graph {
    /// Open a generation directory or a store containing a CURRENT pointer.
    /// Cheap opening checks shape; `validate` scans all contents and digests.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let directory = if path.join("CURRENT").exists() {
            let current = fs::read_to_string(path.join("CURRENT"))?;
            let current = current.trim();
            ensure!(
                !current.is_empty()
                    && current
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'-'),
                "invalid CURRENT pointer"
            );
            path.join("generations").join(current)
        } else {
            path.to_path_buf()
        };
        let manifest: Manifest =
            serde_json::from_reader(fs::File::open(directory.join("manifest.json"))?)?;
        ensure!(
            manifest.format_version == 1 && manifest.byte_order == "little",
            "unsupported graph format"
        );
        ensure!(
            manifest.vertices <= u32::MAX as u64 && manifest.source_rows <= manifest.vertices,
            "invalid vertex counts"
        );
        let ids = Array::open(&directory.join("openalex_ids.u64"), manifest.vertices)?;
        let rows = Array::open(
            &directory.join("has_row.bits"),
            manifest.vertices.div_ceil(8),
        )?;
        let mut shards = Vec::new();
        let mut end = 0;
        let mut outgoing = 0u64;
        let mut incoming = 0u64;
        for (i, info) in manifest.shards.iter().enumerate() {
            ensure!(
                info.first == end && info.end > info.first && info.end <= manifest.vertices,
                "invalid shard owner ranges"
            );
            ensure!(
                info.outgoing <= u32::MAX as u64 && info.incoming <= u32::MAX as u64,
                "shard offset overflow"
            );
            let dir = directory.join(format!("shards/{i}"));
            let count = info.end - info.first + 1;
            let shard = Shard {
                info: info.clone(),
                out_offsets: Array::open(&dir.join("out_offsets.u32"), count)?,
                out_ids: Array::open(&dir.join("out_ids.u32"), info.outgoing)?,
                in_offsets: Array::open(&dir.join("in_offsets.u32"), count)?,
                in_ids: Array::open(&dir.join("in_ids.u32"), info.incoming)?,
            };
            for (offsets, edges) in [
                (&shard.out_offsets, info.outgoing),
                (&shard.in_offsets, info.incoming),
            ] {
                let offsets = offsets.as_slice();
                ensure!(
                    offsets[0] == 0 && offsets.last().copied() == Some(edges as u32),
                    "invalid offset sentinel"
                );
            }
            outgoing = outgoing
                .checked_add(info.outgoing)
                .context("edge count overflow")?;
            incoming = incoming
                .checked_add(info.incoming)
                .context("edge count overflow")?;
            end = info.end;
            shards.push(shard);
        }
        ensure!(
            end == manifest.vertices && outgoing == manifest.edges && incoming == manifest.edges,
            "inconsistent graph totals"
        );
        Ok(Self {
            directory,
            manifest,
            ids,
            rows,
            shards,
        })
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }
    pub fn directory(&self) -> &Path {
        &self.directory
    }
    pub fn lookup(&self, external: u64) -> Option<u32> {
        self.ids
            .as_slice()
            .binary_search(&external)
            .ok()
            .map(|i| i as u32)
    }
    pub fn external_id(&self, id: u32) -> Option<u64> {
        self.ids.as_slice().get(id as usize).copied()
    }
    pub fn has_source_row(&self, id: u32) -> Result<bool> {
        ensure!(
            (id as u64) < self.manifest.vertices,
            "dense ID outside this generation"
        );
        Ok(self.rows.as_slice()[id as usize / 8] & (1 << (id % 8)) != 0)
    }
    pub fn references(&self, id: u32) -> Result<&[u32]> {
        self.neighbors(id, false)
    }
    pub fn citers(&self, id: u32) -> Result<&[u32]> {
        self.neighbors(id, true)
    }
    pub fn degree(&self, id: u32) -> Result<(usize, usize)> {
        Ok((self.citers(id)?.len(), self.references(id)?.len()))
    }

    fn neighbors(&self, id: u32, incoming: bool) -> Result<&[u32]> {
        ensure!(
            (id as u64) < self.manifest.vertices,
            "dense ID outside this generation"
        );
        let index = self.shards.partition_point(|s| s.info.end <= id as u64);
        let shard = &self.shards[index];
        let row = (id as u64 - shard.info.first) as usize;
        let (offsets, ids) = if incoming {
            (&shard.in_offsets, &shard.in_ids)
        } else {
            (&shard.out_offsets, &shard.out_ids)
        };
        let offsets = offsets.as_slice();
        ids.as_slice()
            .get(offsets[row] as usize..offsets[row + 1] as usize)
            .context("corrupt adjacency offsets")
    }

    pub fn statistics(&self) -> Statistics {
        let m = &self.manifest;
        let mean = if m.vertices == 0 {
            0.0
        } else {
            m.edges as f64 / m.vertices as f64
        };
        Statistics {
            vertices: m.vertices,
            edges: m.edges,
            source_rows: m.source_rows,
            reference_only_stubs: m.vertices - m.source_rows,
            density: if m.vertices < 2 {
                0.0
            } else {
                m.edges as f64 / (m.vertices as f64 * (m.vertices - 1) as f64)
            },
            mean_in_degree: mean,
            mean_out_degree: mean,
            storage_bytes: m.files.values().map(|f| f.bytes).sum(),
        }
    }

    /// Multi-source shortest-hop discovery. Both treats citations as undirected
    /// only for discovery; saved induced edges retain their original direction.
    pub fn neighborhood(
        &self,
        seeds: &[u64],
        direction: Direction,
        depth: u32,
        max_nodes: usize,
    ) -> Result<Neighborhood> {
        ensure!(
            !seeds.is_empty() && max_nodes > 0,
            "seeds and a positive node limit are required"
        );
        let mut seen = HashSet::new();
        let mut queue = VecDeque::new();
        for &external in seeds {
            let id = self
                .lookup(external)
                .with_context(|| format!("unknown seed W{external}"))?;
            if seen.insert(id) {
                queue.push_back((id, 0));
            }
        }
        ensure!(
            seen.len() <= max_nodes,
            "node limit is smaller than the distinct seed set"
        );
        let mut truncated = false;
        'search: while let Some((id, distance)) = queue.pop_front() {
            if distance >= depth {
                continue;
            }
            let outgoing = if matches!(direction, Direction::References | Direction::Both) {
                self.references(id)?
            } else {
                &[]
            };
            let incoming = if matches!(direction, Direction::Citers | Direction::Both) {
                self.citers(id)?
            } else {
                &[]
            };
            for &next in outgoing.iter().chain(incoming) {
                ensure!(
                    (next as u64) < self.manifest.vertices,
                    "corrupt neighbor ID"
                );
                if !seen.contains(&next) {
                    if seen.len() == max_nodes {
                        truncated = true;
                        break 'search;
                    }
                    seen.insert(next);
                    queue.push_back((next, distance + 1));
                }
            }
        }
        let mut ids: Vec<_> = seen.into_iter().collect();
        ids.sort_unstable();
        Ok(Neighborhood { ids, truncated })
    }

    /// Uncapped analysis without constructing another graph. A bitset and a
    /// preallocated u32 BFS queue bound memory even for giant components.
    pub fn analyze_neighborhood(
        &self,
        seeds: &[u64],
        direction: Direction,
        depth: u32,
        memory_bytes: usize,
    ) -> Result<NeighborhoodStatistics> {
        ensure!(!seeds.is_empty(), "seeds are required");
        let vertices = self.manifest.vertices as usize;
        let words = vertices.div_ceil(64);
        let levels = (u64::from(depth) + 1).min(self.manifest.vertices) as usize;
        let required = (vertices as u64) * 4 + (words as u64) * 8 + (levels as u64) * 8 + 65536;
        ensure!(
            required <= memory_bytes as u64,
            "analysis needs {required} working bytes, excluding mapped graph files; increase --memory-mib"
        );
        let mut seen = Vec::<u64>::new();
        seen.try_reserve_exact(words)?;
        seen.resize(words, 0);
        let mut queue = Vec::<u32>::new();
        queue.try_reserve_exact(vertices)?;
        for &external in seeds {
            let id = self
                .lookup(external)
                .with_context(|| format!("unknown seed W{external}"))?;
            let word = &mut seen[id as usize / 64];
            let mask = 1 << (id % 64);
            if *word & mask == 0 {
                *word |= mask;
                queue.push(id);
            }
        }
        let mut vertices_by_distance = Vec::new();
        vertices_by_distance.try_reserve_exact(levels)?;
        vertices_by_distance.push(queue.len() as u64);
        let mut first = 0;
        for distance in 0..depth {
            let end = queue.len();
            for position in first..end {
                let id = queue[position];
                let outgoing = if matches!(direction, Direction::References | Direction::Both) {
                    self.references(id)?
                } else {
                    &[]
                };
                let incoming = if matches!(direction, Direction::Citers | Direction::Both) {
                    self.citers(id)?
                } else {
                    &[]
                };
                for &next in outgoing.iter().chain(incoming) {
                    ensure!(
                        (next as u64) < self.manifest.vertices,
                        "corrupt neighbor ID"
                    );
                    let word = &mut seen[next as usize / 64];
                    let mask = 1 << (next % 64);
                    if *word & mask == 0 {
                        *word |= mask;
                        queue.push(next);
                    }
                }
            }
            let added = queue.len() - end;
            eprintln!(
                "stage=traverse distance={} new_vertices={added} vertices={}",
                distance + 1,
                queue.len()
            );
            if added == 0 {
                break;
            }
            vertices_by_distance.push(added as u64);
            first = end;
        }
        let count = queue.len() as u64;
        drop(queue);
        eprintln!("stage=count_edges vertices={count}");
        let mut source_rows = 0;
        let mut internal_edges = 0;
        let mut total_in_degree = 0;
        let mut total_out_degree = 0;
        // Walk selected owners in dense-ID order for sequential adjacency reads.
        for (word_index, &bits) in seen.iter().enumerate() {
            let mut remaining = bits;
            while remaining != 0 {
                let id = (word_index * 64 + remaining.trailing_zeros() as usize) as u32;
                remaining &= remaining - 1;
                source_rows += u64::from(self.has_source_row(id)?);
                total_in_degree += self.citers(id)?.len() as u64;
                let references = self.references(id)?;
                total_out_degree += references.len() as u64;
                for &target in references {
                    ensure!(
                        (target as u64) < self.manifest.vertices,
                        "corrupt neighbor ID"
                    );
                    internal_edges +=
                        u64::from(seen[target as usize / 64] & (1 << (target % 64)) != 0);
                }
            }
        }
        let incoming_boundary_edges = total_in_degree
            .checked_sub(internal_edges)
            .context("inconsistent transpose counts")?;
        let outgoing_boundary_edges = total_out_degree - internal_edges;
        let complete_reachable_set = match direction {
            Direction::References => outgoing_boundary_edges == 0,
            Direction::Citers => incoming_boundary_edges == 0,
            Direction::Both => incoming_boundary_edges == 0 && outgoing_boundary_edges == 0,
        };
        Ok(NeighborhoodStatistics {
            vertices: count,
            source_rows,
            reference_only_stubs: count - source_rows,
            internal_edges,
            incoming_boundary_edges,
            outgoing_boundary_edges,
            total_in_degree,
            total_out_degree,
            density: if count < 2 {
                0.0
            } else {
                internal_edges as f64 / (count as f64 * (count - 1) as f64)
            },
            max_distance: (vertices_by_distance.len() - 1) as u32,
            vertices_by_distance,
            complete_reachable_set,
        })
    }

    /// Full structural, digest, and exact transpose validation, without copies of
    /// the graph. This is intentionally more expensive than opening a generation.
    pub fn validate(&self) -> Result<()> {
        let mut expected = vec!["openalex_ids.u64".to_owned(), "has_row.bits".to_owned()];
        for i in 0..self.shards.len() {
            for name in [
                "out_offsets.u32",
                "out_ids.u32",
                "in_offsets.u32",
                "in_ids.u32",
            ] {
                expected.push(format!("shards/{i}/{name}"));
            }
        }
        ensure!(
            expected.len() == self.manifest.files.len(),
            "incorrect checksum inventory"
        );
        for name in expected {
            let info = self
                .manifest
                .files
                .get(&name)
                .context("missing file checksum")?;
            let path = self.directory.join(&name);
            ensure!(
                fs::metadata(&path)?.len() == info.bytes && sha256(&path)? == info.sha256,
                "checksum mismatch: {name}"
            );
        }
        let ids = self.ids.as_slice();
        ensure!(
            ids.first() != Some(&0) && ids.windows(2).all(|w| w[0] < w[1]),
            "external IDs not strictly increasing"
        );
        let rows: u64 = self
            .rows
            .as_slice()
            .iter()
            .map(|b| b.count_ones() as u64)
            .sum();
        ensure!(
            rows == self.manifest.source_rows,
            "row-presence count mismatch"
        );
        if !ids.len().is_multiple_of(8) {
            ensure!(
                self.rows.as_slice().last().unwrap() >> (ids.len() % 8) == 0,
                "nonzero row bitmap padding"
            );
        }
        // Check every slice before binary-searching any of them for transposes.
        for id in 0..self.manifest.vertices as u32 {
            ensure!(
                self.has_source_row(id)? || self.references(id)?.is_empty(),
                "reference-only stub has outgoing edges at dense ID {id}"
            );
            for neighbors in [self.references(id)?, self.citers(id)?] {
                ensure!(
                    neighbors.windows(2).all(|w| w[0] < w[1])
                        && neighbors
                            .iter()
                            .all(|&n| n != id && (n as u64) < self.manifest.vertices),
                    "invalid neighbors for dense ID {id}"
                );
            }
        }
        for id in 0..self.manifest.vertices as u32 {
            for &target in self.references(id)? {
                ensure!(
                    self.citers(target)?.binary_search(&id).is_ok(),
                    "transpose mismatch: {id} -> {target}"
                );
            }
        }
        Ok(())
    }
}
