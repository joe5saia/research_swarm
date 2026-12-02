//! Streaming construction and atomic publication. Scratch is disposable; input
//! projections are reusable and are never removed by the builder.
use crate::{
    graph::{FileInfo, Graph, Manifest, ShardInfo},
    sort::{Sorter, read_record, write_record},
    storage::{Array, finish, json, reader, remove, require_space, sha256, sync_dir, writer},
};
use anyhow::{Context, Result, ensure};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const ROW_MAGIC: &[u8; 8] = b"RSROWS01";
pub const MAX_REFERENCES: usize = 1_000_000;

#[derive(Clone, Debug)]
pub struct BuildOptions {
    /// Total application working-memory budget, excluding mapped graph arrays.
    /// Sorts use half this amount, leaving room for buffers and normalization.
    pub memory_bytes: usize,
    pub shard_owners: u64,
    pub shard_edges: u64,
}

impl Default for BuildOptions {
    fn default() -> Self {
        Self {
            memory_bytes: 5 * 1024 * 1024 * 1024,
            shard_owners: 1_000_000,
            shard_edges: u32::MAX as u64,
        }
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct RowCounts {
    pub rows: u64,
    pub raw_references: u64,
    pub self_references: u64,
    pub repeated_references: u64,
}

/// Compact, replayable external-ID projection. One bounded row is normalized at
/// a time; malformed IDs are errors rather than silently dropped citations.
pub struct RowWriter {
    output: BufWriter<File>,
    counts: RowCounts,
}

impl RowWriter {
    pub fn create(path: &Path) -> Result<Self> {
        let mut output = writer(path)?;
        output.write_all(ROW_MAGIC)?;
        Ok(Self {
            output,
            counts: RowCounts::default(),
        })
    }

    pub fn push(&mut self, owner: u64, targets: &mut Vec<u64>, has_source_row: bool) -> Result<()> {
        ensure!(
            owner != 0 && targets.iter().all(|&x| x != 0),
            "zero external ID"
        );
        ensure!(
            targets.len() <= MAX_REFERENCES,
            "row exceeds {MAX_REFERENCES} references"
        );
        ensure!(
            has_source_row || targets.is_empty(),
            "a reference-only stub cannot supply a bibliography"
        );
        self.counts.rows += 1;
        self.counts.raw_references += targets.len() as u64;
        self.counts.self_references += targets.iter().filter(|&&x| x == owner).count() as u64;
        targets.retain(|&x| x != owner);
        targets.sort_unstable();
        let before = targets.len();
        targets.dedup();
        self.counts.repeated_references += (before - targets.len()) as u64;
        write_record(
            &mut self.output,
            [owner, targets.len() as u64, u64::from(has_source_row)],
        )?;
        for &target in targets.iter() {
            write_record(&mut self.output, [target])?;
        }
        Ok(())
    }

    pub fn finish(self) -> Result<RowCounts> {
        finish(self.output)?;
        Ok(self.counts)
    }
}

pub(crate) fn scan_rows(
    paths: &[PathBuf],
    mut visit: impl FnMut(u64, &[u64], bool, &Path, u64) -> Result<()>,
) -> Result<()> {
    let mut references = Vec::new();
    for path in paths {
        let mut input = reader(path)?;
        let mut magic = [0; 8];
        input.read_exact(&mut magic)?;
        ensure!(
            &magic == ROW_MAGIC,
            "unsupported projection: {}",
            path.display()
        );
        let mut row = 0;
        while let Some([owner, count, has_row]) = read_record(&mut input)? {
            row += 1;
            ensure!(
                owner > 0
                    && count <= MAX_REFERENCES as u64
                    && has_row <= 1
                    && (has_row == 1 || count == 0),
                "invalid projection row {row} in {}",
                path.display()
            );
            references.clear();
            for _ in 0..count {
                references.push(read_record::<1>(&mut input)?.context("truncated projection")?[0]);
            }
            ensure!(
                references.iter().all(|&r| r > 0 && r != owner)
                    && references.windows(2).all(|w| w[0] < w[1]),
                "unnormalized projection row {row}"
            );
            visit(owner, &references, has_row == 1, path, row)
                .with_context(|| format!("{} row {row}", path.display()))?;
        }
    }
    Ok(())
}

/// Publish only after complete validation. A failed or interrupted build leaves
/// CURRENT unchanged; repeating it reuses the caller's compact projections.
pub fn build(
    paths: &[PathBuf],
    store: &Path,
    scratch: &Path,
    options: &BuildOptions,
    provenance: serde_json::Value,
) -> Result<PathBuf> {
    ensure!(
        options.memory_bytes >= 64 * 1024 * 1024,
        "at least 64 MiB working memory required"
    );
    ensure!(
        options.shard_owners > 0
            && options.shard_edges > 0
            && options.shard_edges <= u32::MAX as u64,
        "invalid shard limits"
    );
    fs::create_dir_all(store.join("generations"))?;
    fs::create_dir_all(scratch)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(store.join("BUILD.lock"))?;
    lock.try_lock_exclusive()
        .context("another builder holds this store's lock")?;
    let work = tempfile::Builder::new()
        .prefix("build-")
        .tempdir_in(scratch)?;
    let generation = tempfile::Builder::new()
        .prefix("gen-")
        .tempdir_in(store.join("generations"))?;
    let destination = generation.path();
    let started = Instant::now();
    let input_digests = paths
        .iter()
        .map(|path| sha256(path))
        .collect::<Result<Vec<_>>>()?;
    eprintln!(
        "stage=dictionary working_memory_mib={}",
        options.memory_bytes / 1024 / 1024
    );
    let mut ids = Sorter::<2>::new(&work.path().join("ids"), options.memory_bytes / 4)?;
    let mut owners = Sorter::<5>::new(&work.path().join("owners"), options.memory_bytes / 4)?;
    let mut input_rows = 0u64;
    let mut source_input_rows = 0u64;
    let mut input_edges = 0u64;
    scan_rows(paths, |owner, references, has_row, _, _| {
        ids.push([owner, u64::from(has_row)])?;
        input_rows += 1;
        input_edges += references.len() as u64;
        if has_row {
            source_input_rows += 1;
            let mut hash = Sha256::new();
            for &id in references {
                hash.update(id.to_le_bytes());
            }
            let digest = hash.finalize();
            let mut record = [owner, 0, 0, 0, 0];
            for (word, bytes) in record[1..].iter_mut().zip(digest.as_chunks::<8>().0) {
                *word = u64::from_le_bytes(*bytes);
            }
            owners.push(record)?;
        }
        for &target in references {
            ids.push([target, 0])?;
        }
        Ok(())
    })?;
    let owner_run = owners.finish()?;
    let mut input = reader(&owner_run)?;
    let mut previous = None;
    let mut distinct_source_rows = 0;
    while let Some(record) = read_record::<5>(&mut input)? {
        if previous == Some(record[0]) {
            // Locate conflicts only on the error path; don't spend sixteen bytes
            // per source row carrying locators through the global sort.
            let mut first: Option<(Vec<u64>, String)> = None;
            scan_rows(paths, |owner, references, has_row, path, row| {
                if owner == record[0] && has_row {
                    if let Some((original, location)) = &first {
                        ensure!(
                            original == references,
                            "conflicting bibliographies for W{owner}: {location} and {} row {row}",
                            path.display()
                        );
                    } else {
                        first =
                            Some((references.to_vec(), format!("{} row {row}", path.display())));
                    }
                }
                Ok(())
            })?;
            anyhow::bail!(
                "source rows changed while locating conflict for W{}",
                record[0]
            );
        }
        previous = Some(record[0]);
        distinct_source_rows += 1;
    }
    drop(input);
    remove(&owner_run)?;
    let id_run = ids.finish()?;
    let (vertices, source_rows) = write_dictionary(&id_run, destination)?;
    remove(&id_run)?;
    ensure!(
        source_rows == distinct_source_rows,
        "source-row count mismatch"
    );
    let dictionary = Array::<u64>::open(&destination.join("openalex_ids.u64"), vertices)?;
    // A 256 KiB prefix directory narrows each bulk lookup without a corpus-sized
    // hash table. Adapt to the largest external ID, including the full u64 range.
    let ids = dictionary.as_slice();
    let shift = (64 - ids.last().copied().unwrap_or(0).leading_zeros()).saturating_sub(16);
    let prefixes: Vec<u32> = (0..=65536)
        .map(|prefix| ids.partition_point(|id| id >> shift < prefix) as u32)
        .collect();
    let lookup = |external: u64| -> Result<u64> {
        let prefix = (external >> shift) as usize;
        ensure!(prefix < 65536, "work W{external} outside dictionary");
        let first = prefixes[prefix] as usize;
        let end = prefixes[prefix + 1] as usize;
        let local = ids[first..end]
            .binary_search(&external)
            .map_err(|_| anyhow::anyhow!("work W{external} missing from dictionary"))?;
        Ok((first + local) as u64)
    };
    eprintln!(
        "stage=edges vertices={vertices} elapsed_s={:.1}",
        started.elapsed().as_secs_f64()
    );
    let mut outgoing = Sorter::<1>::new(&work.path().join("outgoing"), options.memory_bytes / 4)?;
    let mut incoming = Sorter::<1>::new(&work.path().join("incoming"), options.memory_bytes / 4)?;
    scan_rows(paths, |owner, references, _, _, _| {
        let source = lookup(owner)?;
        for &external in references {
            let target = lookup(external)?;
            outgoing.push([(source << 32) | target])?;
            incoming.push([(target << 32) | source])?;
        }
        Ok(())
    })?;
    drop(dictionary);
    let outgoing = outgoing.finish()?;
    let incoming = incoming.finish()?;
    let edges = fs::metadata(&outgoing)?.len() / 8;
    ensure!(
        fs::metadata(&incoming)?.len() / 8 == edges,
        "transpose sort count mismatch"
    );
    let graph_bytes = edges
        .checked_mul(8)
        .and_then(|n| n.checked_add(vertices.checked_mul(24)?))
        .context("graph size overflow")?;
    require_space(destination, graph_bytes)?;
    eprintln!(
        "stage=csr vertices={vertices} edges={edges} elapsed_s={:.1}",
        started.elapsed().as_secs_f64()
    );
    let shards = plan_shards(vertices, &outgoing, &incoming, options)?;
    for i in 0..shards.len() {
        fs::create_dir_all(destination.join(format!("shards/{i}")))?;
    }
    write_adjacency(destination, &outgoing, &shards, false)?;
    remove(&outgoing)?;
    write_adjacency(destination, &incoming, &shards, true)?;
    remove(&incoming)?;
    let mut names = vec!["openalex_ids.u64".to_owned(), "has_row.bits".to_owned()];
    for i in 0..shards.len() {
        for name in [
            "out_offsets.u32",
            "out_ids.u32",
            "in_offsets.u32",
            "in_ids.u32",
        ] {
            names.push(format!("shards/{i}/{name}"));
        }
        sync_dir(&destination.join(format!("shards/{i}")))?;
    }
    if !shards.is_empty() {
        sync_dir(&destination.join("shards"))?;
    }
    let mut files = BTreeMap::new();
    for name in names {
        let path = destination.join(&name);
        files.insert(
            name,
            FileInfo {
                bytes: fs::metadata(&path)?.len(),
                sha256: sha256(&path)?,
            },
        );
    }
    for (path, digest) in paths.iter().zip(&input_digests) {
        ensure!(
            sha256(path)? == *digest,
            "input projection changed during build: {}",
            path.display()
        );
    }
    let manifest = Manifest { format_version: 1, byte_order: "little".into(), vertices, edges, source_rows, shards, files,
        normalization: "v1: numeric IDs; unique directed pairs; no self edges; conflicting source rows rejected".into(),
        provenance: serde_json::json!({"input": provenance, "projection_sha256": input_digests, "input_rows": input_rows, "duplicate_source_rows": source_input_rows - distinct_source_rows, "normalized_input_edges": input_edges, "duplicate_edges": input_edges - edges, "importer_version": env!("CARGO_PKG_VERSION")}) };
    json(&destination.join("manifest.json"), &manifest)?;
    eprintln!(
        "stage=validate elapsed_s={:.1}",
        started.elapsed().as_secs_f64()
    );
    Graph::open(destination)?.validate()?;
    sync_dir(destination)?;
    let name = destination
        .file_name()
        .context("generation name missing")?
        .to_string_lossy()
        .into_owned();
    let published = generation.keep();
    sync_dir(&store.join("generations"))?;
    // Unique temp file permits safe recovery from an interrupted publication.
    let mut pointer = tempfile::NamedTempFile::new_in(store)?;
    writeln!(pointer, "{name}")?;
    pointer.as_file().sync_all()?;
    pointer.persist(store.join("CURRENT"))?;
    sync_dir(store)?;
    eprintln!(
        "stage=published generation={name} elapsed_s={:.1}",
        started.elapsed().as_secs_f64()
    );
    Ok(published)
}

fn write_dictionary(input: &Path, destination: &Path) -> Result<(u64, u64)> {
    let mut input = reader(input)?;
    let mut ids = writer(&destination.join("openalex_ids.u64"))?;
    let mut rows = writer(&destination.join("has_row.bits"))?;
    let mut current = read_record::<2>(&mut input)?;
    let (mut count, mut sources, mut byte) = (0u64, 0u64, 0u8);
    while let Some([id, mut has_row]) = current {
        current = read_record(&mut input)?;
        while current.is_some_and(|next| next[0] == id) {
            has_row |= current.unwrap()[1];
            current = read_record(&mut input)?;
        }
        ensure!(
            count < u32::MAX as u64,
            "vertex universe requires a wider format version"
        );
        write_record(&mut ids, [id])?;
        byte |= (has_row as u8) << (count % 8);
        sources += has_row;
        count += 1;
        if count.is_multiple_of(8) {
            rows.write_all(&[byte])?;
            byte = 0;
        }
    }
    if !count.is_multiple_of(8) {
        rows.write_all(&[byte])?;
    }
    finish(ids)?;
    finish(rows)?;
    Ok((count, sources))
}

struct Pairs {
    input: BufReader<File>,
    next: Option<u64>,
}
impl Pairs {
    fn open(path: &Path) -> Result<Self> {
        let mut input = reader(path)?;
        let next = read_record::<1>(&mut input)?.map(|r| r[0]);
        Ok(Self { input, next })
    }
    fn consume(&mut self, owner: u64, mut target: impl FnMut(u32) -> Result<()>) -> Result<u64> {
        let mut count = 0;
        while let Some(pair) = self.next.filter(|p| p >> 32 == owner) {
            target(pair as u32)?;
            count += 1;
            self.next = read_record::<1>(&mut self.input)?.map(|r| r[0]);
        }
        Ok(count)
    }
}

fn plan_shards(
    vertices: u64,
    outgoing: &Path,
    incoming: &Path,
    options: &BuildOptions,
) -> Result<Vec<ShardInfo>> {
    let mut out = Pairs::open(outgoing)?;
    let mut inc = Pairs::open(incoming)?;
    let mut shards = Vec::new();
    let mut shard = ShardInfo {
        first: 0,
        end: 0,
        outgoing: 0,
        incoming: 0,
    };
    for owner in 0..vertices {
        let o = out.consume(owner, |_| Ok(()))?;
        let i = inc.consume(owner, |_| Ok(()))?;
        ensure!(
            o <= options.shard_edges && i <= options.shard_edges,
            "one neighbor list exceeds shard edge limit at dense ID {owner}"
        );
        if owner > shard.first
            && (owner - shard.first >= options.shard_owners
                || shard.outgoing + o > options.shard_edges
                || shard.incoming + i > options.shard_edges)
        {
            shards.push(shard);
            shard = ShardInfo {
                first: owner,
                end: owner,
                outgoing: 0,
                incoming: 0,
            };
        }
        shard.end = owner + 1;
        shard.outgoing += o;
        shard.incoming += i;
    }
    if vertices > 0 {
        shards.push(shard);
    }
    ensure!(
        out.next.is_none() && inc.next.is_none(),
        "pair owner outside dictionary"
    );
    Ok(shards)
}

fn write_adjacency(
    destination: &Path,
    path: &Path,
    shards: &[ShardInfo],
    incoming: bool,
) -> Result<()> {
    let mut pairs = Pairs::open(path)?;
    let direction = if incoming { "in" } else { "out" };
    for (index, shard) in shards.iter().enumerate() {
        let mut offsets =
            writer(&destination.join(format!("shards/{index}/{direction}_offsets.u32")))?;
        let mut ids = writer(&destination.join(format!("shards/{index}/{direction}_ids.u32")))?;
        let mut offset = 0u64;
        offsets.write_all(&0u32.to_le_bytes())?;
        for owner in shard.first..shard.end {
            offset += pairs.consume(owner, |target| {
                ids.write_all(&target.to_le_bytes())?;
                Ok(())
            })?;
            offsets.write_all(&u32::try_from(offset)?.to_le_bytes())?;
        }
        ensure!(
            offset
                == if incoming {
                    shard.incoming
                } else {
                    shard.outgoing
                },
            "shard count mismatch"
        );
        finish(offsets)?;
        finish(ids)?;
    }
    ensure!(pairs.next.is_none(), "unconsumed edge stream");
    Ok(())
}

/// Save all original directed edges whose endpoints belong to `ids`, not just
/// discovery-tree edges. Stub flags and external identities survive rebinding.
pub fn save_induced(
    graph: &Graph,
    ids: &[u32],
    store: &Path,
    scratch: &Path,
    options: &BuildOptions,
    provenance: serde_json::Value,
) -> Result<PathBuf> {
    ensure!(
        ids.windows(2).all(|w| w[0] < w[1]),
        "subgraph IDs must be sorted and unique"
    );
    fs::create_dir_all(scratch)?;
    let file = tempfile::NamedTempFile::new_in(scratch)?;
    let mut output = RowWriter::create(file.path())?;
    for &id in ids {
        let external = graph
            .external_id(id)
            .context("subgraph ID outside generation")?;
        let mut references = graph
            .references(id)?
            .iter()
            .filter(|n| ids.binary_search(n).is_ok())
            .map(|&n| graph.external_id(n).context("invalid neighbor"))
            .collect::<Result<Vec<_>>>()?;
        output.push(external, &mut references, graph.has_source_row(id)?)?;
    }
    output.finish()?;
    build(
        &[file.path().to_path_buf()],
        store,
        scratch,
        options,
        serde_json::json!({"kind": "induced", "parent_manifest_sha256": sha256(&graph.directory().join("manifest.json"))?, "selection": provenance}),
    )
}
