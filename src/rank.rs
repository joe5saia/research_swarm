//! Rank the works around seed papers by co-citation and shared references.
//!
//! Every count is a set intersection over the snapshot's adjacency slices; no
//! titles, dates, or relevance judgments are involved.
use crate::graph::Graph;
use anyhow::{Context, Result, ensure};
use clap::ValueEnum;
use std::{cmp::Reverse, collections::HashMap};

/// How one candidate relates to one seed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SeedCounts {
    /// Works that cite both the candidate and this seed.
    pub cocitations: u32,
    /// Works that both the candidate and this seed cite.
    pub coupling: u32,
    pub cites_seed: bool,
    pub cited_by_seed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// External OpenAlex work ID.
    pub id: u64,
    pub is_seed: bool,
    /// False for a reference-only stub, whose bibliography is unknown, not empty.
    pub has_source_row: bool,
    /// Snapshot-wide in-degree and out-degree.
    pub citers: u32,
    pub references: u32,
    /// Distinct citers of any seed that also cite this work.
    pub cocitations: u32,
    /// Distinct references of any seed that this work also cites.
    pub coupling: u32,
    /// One entry per seed, in `Ranking::seeds` order.
    pub per_seed: Vec<SeedCounts>,
}

impl Candidate {
    /// Fraction of this work's citers that also cite a seed.
    pub fn cocitation_share(&self) -> f64 {
        share(self.cocitations, self.citers)
    }
    /// Fraction of this work's references that a seed also cites.
    pub fn coupling_share(&self) -> f64 {
        share(self.coupling, self.references)
    }
}

fn share(part: u32, whole: u32) -> f64 {
    if whole == 0 {
        0.0
    } else {
        f64::from(part) / f64::from(whole)
    }
}

#[derive(Debug)]
pub struct Ranking {
    /// Distinct seeds in the order given.
    pub seeds: Vec<u64>,
    /// Distinct works citing at least one seed.
    pub seed_citers: usize,
    /// Distinct works cited by at least one seed.
    pub seed_references: usize,
    /// Every work with a nonzero count, in ascending ID order.
    pub candidates: Vec<Candidate>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum Order {
    Cocitations,
    CocitationShare,
    Coupling,
    CouplingShare,
}

/// Sort descending by the chosen measure. Ties fall back to the raw counts and
/// then ascending ID, so equal inputs always produce the same order.
pub fn sort(candidates: &mut [Candidate], order: Order) {
    candidates.sort_by(|a, b| {
        let counts = |c: &Candidate| (Reverse(c.cocitations), Reverse(c.coupling), c.id);
        let coupled = |c: &Candidate| (Reverse(c.coupling), Reverse(c.cocitations), c.id);
        match order {
            Order::Cocitations => counts(a).cmp(&counts(b)),
            Order::Coupling => coupled(a).cmp(&coupled(b)),
            Order::CocitationShare => b
                .cocitation_share()
                .total_cmp(&a.cocitation_share())
                .then_with(|| counts(a).cmp(&counts(b))),
            Order::CouplingShare => b
                .coupling_share()
                .total_cmp(&a.coupling_share())
                .then_with(|| coupled(a).cmp(&coupled(b))),
        }
    });
}

/// Counts per candidate: two totals, then a co-citation and a coupling count
/// for each seed.
struct Tally {
    rows: HashMap<u32, u32>,
    counts: Vec<u32>,
    stride: usize,
}

impl Tally {
    /// Add one to `total` and to `first_seed_column + 2 * seed` for each seed.
    fn add(&mut self, work: u32, total: usize, first_seed_column: usize, seeds: &[usize]) {
        let next = self.rows.len() as u32;
        let row = *self.rows.entry(work).or_insert(next) as usize * self.stride;
        if row == self.counts.len() {
            self.counts.resize(row + self.stride, 0);
        }
        let counts = &mut self.counts[row..row + self.stride];
        counts[total] += 1;
        for &seed in seeds {
            counts[first_seed_column + 2 * seed] += 1;
        }
    }
}

fn sorted_union(lists: impl Iterator<Item = Result<Vec<u32>>>) -> Result<Vec<u32>> {
    let mut all = Vec::new();
    for list in lists {
        all.extend(list?);
    }
    all.sort_unstable();
    all.dedup();
    Ok(all)
}

/// Seeds whose dense ID is in the sorted neighbor slice.
fn seeds_in(neighbors: &[u32], seeds: &[u32], found: &mut Vec<usize>) {
    found.clear();
    found.extend((0..seeds.len()).filter(|&index| neighbors.binary_search(&seeds[index]).is_ok()));
}

/// Tally co-citation and bibliographic coupling between the seeds and every
/// work two hops away. `memory_bytes` bounds the estimated working memory,
/// excluding mapped graph files, and is checked before any tallying.
pub fn rank(graph: &Graph, seeds: &[u64], memory_bytes: usize) -> Result<Ranking> {
    ensure!(!seeds.is_empty(), "seeds are required");
    let mut external = Vec::new();
    let mut dense = Vec::new();
    for &seed in seeds {
        if !external.contains(&seed) {
            dense.push(
                graph
                    .lookup(seed)
                    .with_context(|| format!("unknown seed W{seed}"))?,
            );
            external.push(seed);
        }
    }
    let citers = sorted_union(dense.iter().map(|&s| Ok(graph.citers(s)?.to_vec())))?;
    let references = sorted_union(dense.iter().map(|&s| Ok(graph.references(s)?.to_vec())))?;

    let stride = 2 + 2 * dense.len();
    let mut steps = 0u64;
    for &work in &citers {
        steps += graph.references(work)?.len() as u64;
    }
    for &work in &references {
        steps += graph.citers(work)?.len() as u64;
    }
    // Each step touches one candidate, so this bounds the distinct candidates.
    let bound = steps.min(graph.manifest().vertices);
    let per_candidate = 32
        + 2 * stride * size_of::<u32>()
        + size_of::<Candidate>()
        + 16
        + dense.len() * size_of::<SeedCounts>();
    let required = bound
        .checked_mul(per_candidate as u64)
        .and_then(|bytes| bytes.checked_add(4 * (citers.len() + references.len()) as u64))
        .context("memory estimate overflow")?;
    ensure!(
        required <= memory_bytes as u64,
        "ranking up to {bound} candidates may need {required} working bytes, excluding mapped graph files; increase --memory-mib or use fewer seeds"
    );
    eprintln!(
        "stage=tally seeds={} seed_citers={} seed_references={} adjacency_entries={steps}",
        dense.len(),
        citers.len(),
        references.len()
    );

    let mut tally = Tally {
        rows: HashMap::new(),
        counts: Vec::new(),
        stride,
    };
    let mut shared = Vec::new();
    for &citer in &citers {
        let cited = graph.references(citer)?;
        seeds_in(cited, &dense, &mut shared);
        for &work in cited {
            tally.add(work, 0, 2, &shared);
        }
    }
    for &reference in &references {
        let citing = graph.citers(reference)?;
        seeds_in(citing, &dense, &mut shared);
        for &work in citing {
            tally.add(work, 1, 3, &shared);
        }
    }

    // Dense IDs ascend with external IDs, so visiting candidates in dense order
    // yields them already sorted and reads the ID and offset files front to
    // back. On a graph larger than memory, hash order costs a disk seek each.
    let mut rows: Vec<(u32, u32)> = tally.rows.into_iter().collect();
    rows.sort_unstable();
    // A seed link is looked up in the seed's own neighbors, which the tally
    // already read, not in the candidate's, which may be large and uncached.
    let mut seed_citers = Vec::with_capacity(dense.len());
    let mut seed_references = Vec::with_capacity(dense.len());
    for &seed in &dense {
        seed_citers.push(graph.citers(seed)?);
        seed_references.push(graph.references(seed)?);
    }
    let mut candidates = Vec::with_capacity(rows.len());
    for (work, row) in rows {
        let counts = &tally.counts[row as usize * stride..][..stride];
        candidates.push(Candidate {
            id: graph.external_id(work).context("corrupt neighbor ID")?,
            is_seed: dense.contains(&work),
            has_source_row: graph.has_source_row(work)?,
            citers: u32::try_from(graph.citers(work)?.len())?,
            references: u32::try_from(graph.references(work)?.len())?,
            cocitations: counts[0],
            coupling: counts[1],
            per_seed: (0..dense.len())
                .map(|index| SeedCounts {
                    cocitations: counts[2 + 2 * index],
                    coupling: counts[3 + 2 * index],
                    cites_seed: seed_citers[index].binary_search(&work).is_ok(),
                    cited_by_seed: seed_references[index].binary_search(&work).is_ok(),
                })
                .collect(),
        });
    }
    Ok(Ranking {
        seeds: external,
        seed_citers: citers.len(),
        seed_references: references.len(),
        candidates,
    })
}
