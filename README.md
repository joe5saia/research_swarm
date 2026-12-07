# Research Swarm

A Rust CLI and library for an immutable, disk-backed OpenAlex citation graph.
`A → B` means **A cites B**. Reciprocal edges and arbitrarily long cycles are
preserved. Self-edges (`A → A`) and duplicate ordered pairs are removed. Isolated works
and reference-only stubs remain in the graph.

The tool imports topology, not titles, abstracts, PDFs, or the mutable review and
reading-agent system proposed in [DESIGN.md](DESIGN.md). Supply **OpenAlex work
IDs**, numeric suffixes, or OpenAlex work URLs at query boundaries; dense `u32`
IDs are valid only within one generation. DOI/title resolution is not included;
the optional `titles` command looks up the year and title of works already named
by ID.

## Build and check

Use the pinned Rust toolchain in `rust-toolchain.toml` with rustup, or
`mise exec rust@1.98.1 -- <command>` with mise. No AWS credentials, DuckDB, Python,
or other runtime services are required. Only `titles` needs an OpenAlex API key.

```sh
cargo build --release --locked
cargo fmt --all --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
# Also exercise external sort runs, cross-part deduplication, and a large cycle:
cargo test --release --locked -- --ignored
```

The binary is `target/release/research-swarm`. Subcommands provide `--help`.
Machine-readable results go to stdout; progress and errors go to stderr.

Dependency audit on 2026-12-02: no reported vulnerabilities in the lockfile.
RustSec reports an **unmaintained `chrono` dependency** (RUSTSEC-2026-0543), pulled
in by Arrow/Parquet 60.2.0. There is no patched `chrono` version in that advisory;
the warning is not suppressed. Recheck with `cargo audit` as upstreams change.

## Import the snapshot without retaining the metadata dataset

```sh
./scripts/import-openalex.sh
```

The default data directory is
`${XDG_DATA_HOME:-$HOME/.local/share}/research-swarm/openalex`. Pass a different
directory as the first argument. **Do not put snapshot data in Git.**

The script compiles the locked release and runs `snapshot`. It pins the Works
manifest and each object's ETag, then fetches only the footer and `id` /
`referenced_works` column chunks using anonymous S3 range requests with `If-Match`.
It checks range status, lengths, validators, schema, and row counts. Four bounded
workers decode batches into compact numeric `.rows` projections. Sparse Parquet
files are temporary and removed as each part completes; unrelated columns are
never downloaded. A released object changing mid-import causes an error rather
than a mixed graph. Manifest changes are detected before construction begins.

The default **5,120 MiB extra working-memory budget excludes mapped graph files**.
Sort buffers use half that budget; Parquet workers divide the budget and reject
oversized projected row groups before decoding. No global degree/cursor arrays
or full-corpus hash tables are allocated. A row with more than one million
references is rejected explicitly. OS filesystem cache is reclaimable and is not
an application allocation; the option is not a kernel-enforced RSS limit.

Expect tens of GB for the final index and compact input projections, plus scratch
for external sorts. At the design's estimated scale, **reserve about 180 GiB free
for the first build**, not the 744 GB full Parquet dataset. Actual requirements
depend on distinct IDs/edges and run deduplication. Free-space checks precede run
writes, merges, each part, and graph output; errors never publish a partial index.
Refreshing also needs space for the old generation, which is never deleted
automatically. For a smoke test, use a separate data directory:

```sh
./scripts/import-openalex.sh /tmp/openalex-smoke \
  --part s3://openalex/data/parquet/works/updated_date=2026-08-19/part_0001.parquet
```

For the design's October 2026 sample, the expected graph is **6,831 vertices,
3,208 edges, 3,630 metadata-bearing rows, and 3,201 stubs**. This slice is not a
representative literature sample. `--max-parts N` imports a manifest prefix and
records `complete_snapshot: false`; never interpret it as global citation coverage.

### Completed full-snapshot run

The 2026-10-14 release was built and fully validated locally on 2026-12-02:

| Measurement | Result |
| --- | ---: |
| Manifest parts | 1,898 / 1,898 |
| Vertices | 488,352,254 |
| Metadata-bearing vertices | 464,765,485 |
| Reference-only stubs | 23,586,769 |
| Unique directed edges | 3,088,406,215 |
| Self references removed | 1,086,392 |
| Graph arrays | 32,581,933,728 bytes (30.34 GiB) |
| Selected S3 payload | 36,032,488,538 bytes |
| All-column metadata size | 744,042,462,611 bytes |
| Acquisition time | 830 seconds |
| Build, validation, and publication time | 5,697 seconds |
| Peak sampled anonymous build memory | 2.50 GiB |

The build's peak total RSS was about 30.33 GiB while validating mapped graph
arrays; it is not all extra working memory. The first full build started before
the prefix lookup optimization described below, so its timing is a baseline.
Checksums and exact transpose validation passed across the whole graph. An
independent Python reader also matched all 3,630 source rows and 3,208 citations
from the real Parquet sample against this full generation, then checked exact
vertex/edge equality for a saved Akerlof reference subgraph.

The source manifest SHA-256 is
`ad25313b39e1f5eda9deb88bb64dddfe2820dd084799f8f407bf7f12ac6a794e`.
The graph is at the default data directory's `graph` path; `CURRENT` points to
`gen-3ppUYM` on this machine. The graph is self-contained; projections are retained
separately for reproducible rebuilding.

### Resume and recovery

Repeat the same command and data directory after interruption. Completed parts
are reused only after checking their projection SHA-256 and pinned identity.
An interrupted part is fetched again. A cache belongs to one manifest and one
selection; use another directory to change either. A corrupt completed projection
is reported, not silently trusted. The source manifest and object inventory live
in `cache/source-manifest.json` and `cache/objects.json`; per-part JSON records
contain payload byte counts, normalization counters, and projection hashes.

Construction restarts from projections after a failure; there is no intermediate
sort-stage resume. Failed normal runs clean up their own scratch. Ctrl-C, SIGKILL,
or a power failure may leave `scratch/build-*`, `cache/download-*`, or unreferenced
`graph/generations/gen-*` directories. Remove these **only after confirming no
builder or reader uses them**. Do not delete the generation named in `CURRENT`.
Never modify or truncate any mapped generation file.

After a successful build, the compact `.rows` cache can be archived or removed
to save disk, but then cached-download resume is no longer available. Keep the
manifest and object inventory for provenance. The served graph is self-contained
and does not require the cache or scratch directory.

### Keep a copy in object storage

```sh
./scripts/remote-graph.sh push    # on the machine that built the graph
./scripts/remote-graph.sh fetch   # anywhere else
```

Both take the store as an optional argument and default to the `graph`
directory under the default data directory. They need `rclone`, `jq`, and
`sha256sum`. `push` uploads the generation that `CURRENT` names, then the
pointer. `fetch` downloads that generation beside the store's `generations`
directory, checks every file against the SHA-256 digests in its
`manifest.json`, and only then moves it into place and writes `CURRENT`. A
failed or interrupted fetch publishes nothing; rerun it to resume file by file.
It refuses to start without enough free space. It does not run `validate`.

The remote is any rclone path in `RESEARCH_SWARM_REMOTE`; the default is
`r2:research-swarm-openalex/graph`, a private Cloudflare R2 bucket. Either
configure an rclone remote named `r2`, or set `R2_ACCOUNT_ID`,
`R2_ACCESS_KEY_ID`, and `R2_SECRET_ACCESS_KEY` in the environment. A read-only
key is enough for `fetch`. Set `RESEARCH_SWARM_GENERATION` to fetch a generation
other than the remote's current one. Neither command deletes anything: remove
old remote generations yourself with `rclone purge`.

For the completed snapshot (1,959 files, 32,582,574,731 bytes), `push` from the
build machine took 37 minutes at about 14.5 MB/s, and `fetch` onto a 2-vCPU
cloud machine took 342 seconds including the checksum pass.

For separate acquisition and construction, use `fetch`, `project`, and `build`:

```sh
target/release/research-swarm fetch --cache /data/openalex/cache
target/release/research-swarm project part.parquet part.rows
target/release/research-swarm build part.rows \
  --store /data/local-graph --scratch /data/scratch --memory-mib 5120
```

`snapshot` records snapshot coverage/provenance and skips rebuilding an identical
already-published input. A generic `build` from projections records local-input
provenance instead; do not infer full-snapshot coverage from it.

## Query and save subgraphs

```sh
bin=target/release/research-swarm
graph="$HOME/.local/share/research-swarm/openalex/graph"

"$bin" stats "$graph"
"$bin" neighbors "$graph" W7165367461 --direction both --offset 0 --limit 100
"$bin" validate "$graph"

"$bin" extract "$graph" \
  --seeds W7165367461,W1963529251 \
  --direction both --depth 2 --max-nodes 100000 \
  --store /data/my-review --scratch /data/scratch
"$bin" stats /data/my-review
"$bin" export /data/my-review > citations.tsv
```

Alternatively, use `--seeds-file papers.txt`, with one ID/URL per line. Blank
lines and `#` comments are accepted. Unknown seeds fail explicitly. Depth zero
selects only the seeds; multiple seeds share one shortest-hop search. Choices:

- `references`: follow outgoing citations into bibliographies.
- `citers`: follow incoming citations to papers that cite the selected papers.
- `both`: discover through either direction, preserving directed citation edges.

Traversal marks vertices when enqueued, so cycles terminate. Saved subgraphs are
**induced**: they retain every original directed edge between selected vertices,
including cross-links and cycle-closing edges, not only the discovery tree.
Subgraphs use exactly the same file format and can be reopened or extracted again.
Source-row/stub flags and external IDs survive; dense IDs are reassigned.

The node cap is a safety limit. Hitting it does **not** silently save an incomplete
neighborhood: increase `--max-nodes`, reduce depth, or explicitly use
`--allow-truncated`. A capped selection records `truncated: true`. Within equal
hops, selection is deterministic seed order, then ascending reference IDs, then
ascending citer IDs; it is not relevance ranking. A depth-limited neighborhood is
not necessarily the whole connected component.

Statistics report directed density `E / (V × (V − 1))` (zero for fewer than two
vertices), average incoming/outgoing degree, counts, and array storage bytes.
An induced graph's density includes only edges between its selected vertices;
it is not the seed papers' global citation count. TSV export contains edges only,
so use the binary graph to retain isolates and coverage/provenance.

### Analyze a large neighborhood without copying it

```sh
target/release/research-swarm analyze \
  "$HOME/.local/share/research-swarm/openalex/graph" \
  --seeds W2156109180 --direction both --depth 1000 --memory-mib 5120
```

`analyze` has no node cap. It reports unique vertices, internal directed edges,
incoming boundary edges (outside → inside), outgoing boundary edges (inside →
outside), total incoming/outgoing degrees, density, and vertices at each shortest
hop distance. Each internal edge contributes once to each degree sum; those two
sums are not two different sets of internal citations. `complete_reachable_set`
means no more vertices are reachable in the requested direction. With `both`,
that means the entire weakly connected component, not necessarily a strongly
connected component or a set of topically related papers.

The traversal uses one bit per corpus vertex and a preallocated four-byte-per-
vertex queue, plus hop counts. It rejects an insufficient working-memory budget
before traversal; on the full 488-million-vertex graph the reservation is about
1.88 GiB, excluding mapped graph arrays. The queue only touches pages it uses.
This command does not create another graph on disk; use `extract` for smaller
neighborhoods that need a standalone saved graph.

On the completed snapshot, Akerlof's *The Market for “Lemons”* (DOI
`10.2307/1879431`, OpenAlex `W2156109180`) with `--direction both --depth 1000`
reached **182,416,939 vertices and 3,087,943,059 internal edges**. The furthest
vertex was 16 hops away; both boundary counts were zero, so this is the complete
weakly connected component. Of those vertices, 23,558,140 are reference-only
stubs. The query took 126 seconds with peak sampled anonymous memory of 757 MiB,
in addition to mapped graph pages. It did not materialize another graph.

Direction matters: `--direction references --depth 1000` instead reaches nine
vertices and eight internal edges, with 25,268 incoming boundary edges and zero
outgoing boundary edges. The seed itself has 22,924 citers and eight references
in this snapshot. These are snapshot topology counts, not live API citation totals.

### Rank the works around seed papers

```sh
target/release/research-swarm rank "$graph" \
  --seeds W1989535774,W1980412904 \
  --sort cocitation-share --min-cocitations 60 --limit 300 > ranked.tsv
```

`rank` reads the seeds' citers and references, then tallies every work two hops
away. It needs no network access and writes one TSV row per candidate:

| Column | Meaning |
| --- | --- |
| `id`, `seed`, `has_source_row` | The work, whether it is a seed, and whether the snapshot has its row. A stub's bibliography is unknown, not empty. |
| `citers`, `references` | Snapshot-wide in-degree and out-degree. |
| `cocitations` | Distinct citers of **any** seed that also cite this work. |
| `cocitation_share` | `cocitations / citers`: how much of the work's citation record comes from the seeds' citers. |
| `coupling` | Distinct references of any seed that this work also cites (bibliographic coupling). |
| `coupling_share` | `coupling / references`. |
| `cites_seeds`, `cited_by_seeds` | Comma-separated seeds this work cites, or is cited by; empty if none. |
| `cocitations_W…`, `coupling_W…` | The same two counts against each seed alone, in seed order. |

A work citing several seeds counts once in the totals and once in each of those
seeds' columns, so the per-seed columns do not sum to the totals. Seeds appear
as rows too; their per-seed columns give the overlap between seeds. Works with
both counts zero, including an isolated seed, have no row.

`--sort` takes `cocitations` (the default), `cocitation-share`, `coupling`, or
`coupling-share`, all descending; ties fall back to the raw counts and then
ascending ID. Raw co-citation favours works everyone cites; the share favours
works cited mostly by this literature, and is 1.0 for a work with one citer, so
pair it with `--min-cocitations`. `--min-cocitations` and `--min-coupling`
default to zero and both must hold. Co-citation cannot find recent works that
nobody cites yet; coupling can, but only when the seeds have matched references.

The counts depend on the seeds: a strand with no citation path to them does not
appear, and a working paper and its journal version are separate works, so pass
both. `--memory-mib` bounds an estimate of working memory made before tallying,
as in `analyze`.

On the completed snapshot, three economics seeds (8,771 distinct citers, 173
distinct references) gave 326,566 candidates in about 30 seconds on a 2-vCPU
machine with 4 GB of RAM, where the graph does not fit in the page cache. Peak
RSS was 3.0 GB, nearly all of it mapped graph pages. Fourteen sampled rows
matched an independent set computation on every column. On a 264,369-vertex
graph built from live-API rows, all 262,912 rows matched.

The snapshot can hold several records for one paper that the live API has since
merged. They show up as high-share candidates that `titles` cannot label, and
their citers are missing from the seed's counts unless they are seeds too.

### Add years and titles

```sh
OPENALEX_API_KEY=... target/release/research-swarm titles < ranked.tsv > titled.tsv
```

`titles` copies TSV from stdin whose first column is a work ID and appends
`publication_year` and `title` from the live OpenAlex API. It is the only
command that sends the key, as an `Authorization` header and never in the URL.
Every 100 distinct works cost one list request ($0.0001 of the free $1 daily
budget), so inputs over `--max-rows` (default 1,000) are refused before any
request. A work the API does not return keeps empty columns; stderr reports the
matched count. Live metadata is not pinned to the snapshot release: records
merged or deleted since the snapshot are not returned.

## Storage and construction contracts

A store has `CURRENT`, a builder lock, and immutable `generations/gen-*`
directories. Each generation contains a versioned JSON manifest with provenance,
SHA-256 digests and byte lengths; sorted numeric `openalex_ids.u64`; the
`has_row.bits` bitmap (least-significant bit first); and sharded incoming/outgoing
CSR arrays. Integers are little-endian. Offsets are shard-local `u32`; neighbors
are generation-global `u32`. Both directions share contiguous owner ranges.
Owner ranges split at one million vertices or before either direction exceeds
the offset limit. More than `u32::MAX` vertices requires a new format, not wrapping.

Readers use read-only memory maps and checked slice casts. Empty adjacency files
need no mapping. `Graph::open` checks file lengths, range coverage and sentinels;
`validate` additionally scans digests, sortedness, uniqueness, self-edge exclusion,
bitmap counts, and every outgoing edge's incoming membership. Opening is cheap;
full validation is intentionally a whole-graph operation. Checksums detect damage,
not malicious replacement of both data and manifests.

The builder externally sorts bounded runs, with at most 32 readers per merge,
and deletes consumed runs. Source-row SHA-256 fingerprints reject conflicting
normalized bibliographies for the same owner. Identical duplicate rows are
idempotent. Null reference lists mean no matched references; null or malformed
work IDs/elements are errors, never dropped edges. Source rows and targets both
enter the dictionary. Publication flushes and validates the new generation, then
atomically replaces `CURRENT` on the same filesystem. Existing readers retain
their old generation. Store and cache locks prevent concurrent writers.

**Deliberate builder tradeoff from DESIGN.md:** the first implementation externally
sorts both packed edge orders rather than using global degree arrays or random
scatter for the transpose. This costs additional sequential scratch I/O and
comparisons, but gives predictable working memory independently of corpus size
and avoids billions of random disk writes. The final CSR layout and lookup cost
are unchanged. Target-bucket scatter is a future optimization if profiling
justifies its additional complexity.

Bulk external-ID translation uses a 256 KiB numeric-prefix directory to narrow
binary searches. On the actual 488,352,254-ID dictionary, 2,000,041 owner/reference
lookups from part 1800 took a median 1.497 seconds with whole-array binary search
and 1.040 seconds with prefix-bounded search (three warm trials, exact result
equality; prefix construction took 77 ms). This is a lookup microbenchmark, not
a cold-disk or full-build speed claim. No corpus-sized hash table is required.
