# Research Swarm: a local citation graph for literature review

**Keep the global graph immutable and the researcher's review mutable.** Build a read-only, memory-mapped Rust index from an OpenAlex Works snapshot. Looking up either a bibliography or a list of citing works should return a slice of integers. Keep a much smaller graph for each review: the evidence the agent has seen, which versions it has matched, which papers it has read, and why it intends to read the next one.

**Status:** proposed design, December 2026. This document specifies a system to build locally; it is not the documentation for a shipped CLI. The data observations and small benchmark below are measurements. Full-snapshot sizes are estimates. Crawl settings are hypotheses to test.

| If you are deciding… | Start here |
| --- | --- |
| Whether OpenAlex contains the necessary edges | [What OpenAlex supplies](#what-openalex-supplies) |
| How to lay out and build the Rust index | [Binary layout](#binary-layout) · [Building a generation](#building-a-generation) |
| How the crawler uses it without confusing popularity with relevance | [The review graph](#the-review-graph) · [Choosing what to read](#choosing-what-to-read) |
| What hardware to budget or test first | [Capacity and performance](#capacity-and-performance) · [Local validation plan](#local-validation-plan) |

## The workload

A researcher supplies an agenda and a few anchor papers. A coordinator searches in both directions, starting with economics journals and working-paper series such as NBER, the Federal Reserve, and arXiv. A cheap probe gets reference IDs, citing IDs, or search results. An expensive read assigns a worker one version of a work: retrieve the accessible paper, transcribe it, write a dense summary, extract its bibliography, and identify passages that show substantive reliance on earlier work. Probing a paper must **not** require a full read.

The main performance question is not “how quickly can we download every paper?” It is **how many of the literature's most connected in-scope works have we actually read after a given expenditure?** Reading some unimportant works is acceptable. Permanently losing a seminal work behind a low-ranked intermediary is not. Works, including unread stubs, must remain discoverable when new evidence arrives.

Design for three common operations: expand one anchor in either direction; reevaluate the importance of a stub after new edges arrive; and replay many search policies on the same frozen graph. Do not put full text, an embedding index, a SQL query engine, or a general-purpose graph database on the path for enumerating neighbors. PDF access and transcription are separate concerns.

## What OpenAlex supplies

[OpenAlex](https://openalex.org/) is a scholarly metadata index. Its **Works** dataset has one row per indexed work, not one row per citation and not one row per PDF. A work can be a preprint, article, book, dataset, or another scholarly object. It can have several locations. An OpenAlex work is a useful starting identity, not a guarantee that every working-paper revision was correctly associated with the journal version.

The [public snapshot](https://help.openalex.org/access/snapshot/) is available anonymously on S3. Use **one format, Parquet**, and start with the [Works manifest](https://openalex.s3.amazonaws.com/data/parquet/works/manifest.json), not a recursive download of the bucket. The manifest gives the release date and each part's path, byte size, and record count. Parts are partitioned by the date a record **last changed**. An `updated_date=2026-08-19` directory is neither the papers published that day nor a graph as it existed that day. The live API changes between snapshot releases and its default corpus can differ from that in the snapshot.

| Field in Works | Use | What it does **not** tell us |
| --- | --- | --- |
| `id`, `doi`, `ids` | Identify a work. `id` looks like `https://openalex.org/W7165367461`. Store the numeric suffix as `u64` at the import boundary. | DOI is not required; a different DOI is not conclusive evidence of a different intellectual work. The external numeric ID itself may exceed `u32`. |
| `referenced_works` | List of matched target IDs. For every `b` in row `a`'s list, the citation is **`a → b`**. These IDs and `id` are sufficient to build the topology. | An empty list does not prove the paper has no bibliography. Unmatched references, citation passages and the precise version cited are not in this list. |
| `referenced_works_count`, `cited_by_count` | Sanity checks and index-wide popularity features. | Neither count identifies the citers. Do not create edges from counts. A filtered or partial import need not reproduce `cited_by_count`. |
| `counts_by_year`, `publication_date`, `publication_year` | Age and aggregate citation-history features. Annual counts cover a recent window, omit zero years, and refer to the whole index. | Not a lifetime, per-edge, in-topic history. Publication date may describe the primary location rather than the first public draft. |
| `title`, `authorships`, `primary_topic`, `topics`, `keywords`, `abstract_inverted_index` | Find candidates, assign strands and resolve uncertain identities. Topics include a field/subfield hierarchy. | These fields can be missing or misclassified. A topic label is not the researcher's scope decision. The abstract is not the full text. |
| `locations`, `primary_location`, `open_access`, `has_content` | Find source, landing page, version label, and sometimes a PDF URL; retain alternative retrieval paths. | A URL or availability flag is not the PDF itself, proof of access, or a complete revision history. |
| `related_works` | Optional discovery candidates. | Similarity is not a citation. Never include it in either adjacency index. |

The [field dictionary](https://help.openalex.org/data/works/attributes/) describes the fields; [Citations and references](https://help.openalex.org/data/works/citations/) explains why the matched list can be shorter than the printed bibliography. **Forward citation search requires an inversion**: find all rows whose reference list contains the target. The live alternative is `GET /works?filter=cites:W…` with pagination. Record which source and date supplied an edge; a live lookup is not a point-in-time benchmark.

### A real slice, and why it is not a literature sample

In the **2026-10-14** snapshot, [this 5,474,729-byte Parquet part](https://openalex.s3.amazonaws.com/data/parquet/works/updated_date=2026-08-19/part_0001.parquet) contained **3,630 rows and 51 columns**. In 206 rows the matched reference list was nonempty. Expanding the lists gave **3,208 distinct directed pairs** and **3,201 distinct targets**. None of those targets had a metadata row in the same part. An inner join against just that part would silently discard every edge. The part is useful as an importer test, not as an estimate of citation coverage or graph traversal performance.

For example, [*Sovereign Progress Against Enforced Dependency*](https://openalex.org/W7165367461) had ten matched references, one of them [*Accumulation and development: a theoretical model*](https://openalex.org/W1963529251). Its row reported one citation received. A separate [live reverse lookup](https://api.openalex.org/works?filter=cites:W7165367461) at inspection time named [*The Arab/Iranian Region and the Multipolar Dilemma*](https://openalex.org/W7203690167); that work's own reference list contained the target. These are examples of **two different queries**, not evidence that a single part contains both directions.

For reproducing the inspection: the part's SHA-256 was `56a9d4779ae6b6c445eb653f3e4cf519afaed0560e33ad6608545d556b2c8fa1`; the downloaded Works manifest's SHA-256 was `ad25313b39e1f5eda9deb88bb64dddfe2820dd084799f8f407bf7f12ac6a794e`. Public object URLs can later name a different release. Compare digests before comparing counts.

To inspect just this part locally, download it into an empty scratch directory, then open it in the [DuckDB CLI](https://duckdb.org/docs/stable/clients/cli/overview). This is a read-only way to inspect Parquet, not a proposed runtime dependency:

```sh
curl --fail --location --output sample.parquet \
  'https://openalex.s3.amazonaws.com/data/parquet/works/updated_date=2026-08-19/part_0001.parquet'
```

```sql
DESCRIBE SELECT * FROM 'sample.parquet';
SELECT id, publication_year, cited_by_count, referenced_works
FROM 'sample.parquet' WHERE id = 'https://openalex.org/W7165367461';

WITH edges AS (
  SELECT DISTINCT id AS citing, unnest(referenced_works) AS cited FROM 'sample.parquet'
)
SELECT count(*) AS pairs, count(DISTINCT cited) AS targets,
       count(w.id) AS pairs_with_target_row
FROM edges LEFT JOIN 'sample.parquet' w ON w.id = edges.cited;
-- Expected for the pinned bytes: 3208 | 3201 | 0
```

## Graph and identity contracts

Use **`references(work)`** for outgoing edges (search backward through the literature) and **`citers(work)`** for incoming edges (search forward). Avoid method names like `forward_edges`: “forward” in a search and the stored direction of a citation mean opposite things. A work citing a newer-dated work is not automatically an error. Working-paper revisions and cross-version citations can form cycles.

Three ID spaces serve different purposes:

| ID | Lifetime | Example use |
| --- | --- | --- |
| External work ID (`u64` for an OpenAlex `W` suffix) | Across imports, subject to provider merges/deletions | Interchange, provenance and rebinding a review to a later snapshot. Keep the namespace; another provider's numeric ID is not an OpenAlex ID. |
| Snapshot work ID (`u32`) | **One index generation only** | Array index for high-frequency traversal. Its value is the position in a sorted array of distinct external IDs. Never persist it alone in a paper record. |
| Review work ID (stable project key, with a compact local handle) | Lifetime of one review | Groups local versions, including papers with no OpenAlex match. A version has its own key, date, source and bibliography evidence. |

The snapshot stores one edge per distinct **ordered** pair of OpenAlex IDs; remove self-pairs but retain reciprocal pairs. The review stores evidence first, then projects it onto distinct ordered pairs of **canonical review works**. If two NBER revisions cite the same predecessor and the worker confirms the same reference, that is one edge supported by several observations. Preserve the observations even if a merge turns their edge into a self-pair.

Keep three measurements apart: **global degree** in the snapshot, **observed degree** among discovered review works, and **estimated in-scope degree** for the research agenda. A well-known textbook can score high on the first and low on the third. A review filter or an age forecast must not change the immutable evidence.

## Binary layout

Store two versions of the same adjacency relation in **compressed sparse row (CSR)** form. “Compressed” here means no empty matrix cells or pointers per edge; the first format uses ordinary fixed-width integers, not a compression codec. Each direction contains an offsets array and a neighbor-ID array. A read-only memory map lets the OS load the needed pages; mapping 32 GB is not the same as having all 32 GB in RAM.

### A hand-checkable example

Number A, B, C, D, E as 0 through 4. A cites B and C; B cites C; C cites A; D cites C; E is isolated. The cycle A → B → C → A is intentional. If another A version repeats the reference to B, these arrays do not change after canonicalization.

| Array | Values |
| --- | --- |
| `out_offsets` | `[0, 2, 3, 4, 5, 5]` |
| `out_ids` | `[1, 2, 2, 0, 2]` |
| `in_offsets` | `[0, 1, 2, 5, 5, 5]` |
| `in_ids` | `[2, 0, 0, 1, 3]` |

For C, `out_ids[3..4]` gives `[0]` (C cites A); `in_ids[2..5]` gives `[0, 1, 3]` (A, B and D cite C). C's degree is `1 + 3 = 4`. For E, adjacent offsets are equal: return an **empty slice**, not an unknown-work error. A lookup for an external ID absent from the generation returns **not found**, not an empty slice.

### Files, widths and ownership

The following are proposed **data files on the researcher's machine**, not files to check into Git:

| File in an immutable generation | Contract |
| --- | --- |
| `manifest.json` | Format version, byte order, source release and manifest digest, importer and normalization policy versions, corpus/filter settings, work and edge totals, owner ranges, array lengths, checksums, and counts of anomalies. |
| `openalex_ids.u64` | Strictly increasing **numeric** IDs, including reference-only stubs. Binary search for external → dense; index directly for dense → external. A row-presence bitset distinguishes stubs from works with fetched rows. |
| `shards/<n>/out_offsets.u32`, `out_ids.u32` | Offsets are **local to the shard** in units of neighbor IDs. Neighbor IDs are **global to the generation**. The owner range is contiguous in dense-ID order. |
| `shards/<n>/in_offsets.u32`, `in_ids.u32` | Same contract for the transposed graph. Use a common set of owner ranges for both directions. |
| Optional metadata sidecar | Keyed by generation and dense ID. Store year, source, topic, or a locator `(part, row group, row)` for fetching richer metadata. Strings, PDF content, passages and large nested objects do not belong in the adjacency arrays. |

For a shard owning `[first, end)`, each offsets file has `end − first + 1` entries. Offset zero must be zero, entries must be nondecreasing, and the sentinel must equal the exact number of neighbors in that shard and direction. Each neighbor ID must be below the **generation's** vertex count. A neighbor slice is strictly increasing and contains no self edge.

Specify little-endian integer payloads, byte lengths and element widths in the format. Use checked `u64` arithmetic for file sizes, global counts and build prefix sums; narrow only after bounds checks. No shard can hold more than `u32::MAX` neighbor entries in either direction. Split owner ranges before that limit. If the vertex universe itself outgrows `u32`, fail the build with a format-version error; partitioning offsets does not widen neighbor IDs.

The reader should open all files relative to the **same generation directory**, reject gaps or overlaps in the owner ranges, and check widths and lengths before interpreting bytes. On a little-endian machine, a read-only `memmap2` mapping and a checked, alignment-aware cast can expose a primitive slice without copying. Empty neighbor files need no mapping; return an empty slice. On an unsupported byte order, reject this fast path rather than misreading IDs. Bounds checks on slice creation still apply. Keep generation files immutable for the lifetime of every reader; garbage-collect an old generation only after its readers have released it.

### Rust query interface

The essential interface is `lookup(external) → Option<SnapshotWorkId>`, `references(id) → &[SnapshotWorkId]`, `citers(id) → &[SnapshotWorkId]`, and `degree(id) → (incoming, outgoing)`. The graph handle owns the maps; returned slices borrow that handle. The caller cannot retain a slice past the generation's lifetime. Accept only IDs validated for this generation. Translate external IDs at the boundary, not at every edge visit.

Locate the owner shard from its directory, subtract `first` to get the local row, then take `neighbors[offset[row] .. offset[row+1]]`. After shard selection this is constant work to obtain a slice or a degree, and linear in the returned degree to consume the neighbors. With variable owner ranges, shard selection itself is a binary search over the small directory; cache the last range for scans. Sorted slices support binary-search membership and linear two-pointer intersections for shared references or common citers.

For multiple hops, use a queue and mark IDs visited **on enqueue**. Choose outgoing, incoming, or both explicitly; bound hops/results for interactive use and page through very large lists. A whole-snapshot visited bitset costs about 58 MB at the measured row count; for a small review a set of just the visited IDs is cheaper. Slice order is ID order, not relevance order. If the UI promises recent citers, use date metadata rather than silently returning the first IDs.

## Building a generation

The workstation builder should have an explicit memory limit and scratch directory. The source S3 parts are **input batches**; the CSR shards are **output owner ranges**. They do not correspond. Use a 64-bit process, an SSD, bounded parallel readers and enough file descriptors for the chosen merge fan-in. Record stage timings, bytes fetched, peak scratch and peak resident memory. Size limits should change the batch size, not the resulting graph.

1. **Pin the input.** Save the Works manifest and hash; enumerate its files, not a moving directory listing. Record which release, object identities/checksums where available, and corpus policy were used. Check expected sizes, row counts and required column types. If objects change during the build, do not publish mixed generations. A saved manifest alone cannot recover an overwritten object; archive input or projected columns for exact reruns.
2. **Build the ID dictionary.** Stream projected `id` and `referenced_works` columns. Collect both owner IDs and all valid target IDs, including isolated owners and targets with no row. Parse `W` IDs numerically and report malformed values. Emit bounded sorted-unique runs of `(external_id, has_source_row)`; merge equal IDs and OR the flags. The resulting sorted keys define reproducible dense IDs regardless of input or worker order. Record duplicate owner rows separately. Do not allocate an array indexed by the largest external ID.
3. **Build deduplicated dense pairs.** Stream the projection again, either from pinned Parquet or from a locally cached projection. Translate endpoints through the dictionary. Emit `u32` pairs in bounded sorted runs by `(citing, cited)`; discard self-pairs and collapse duplicate pairs across the entire merge, not just within a row. Count incoming and outgoing degrees in wide counters as the unique pairs stream past. Keep this sorted stream on disk if the next stage cannot consume it immediately. Report raw list entries, malformed targets, self-pairs, duplicates, retained pairs and reference-only works.
4. **Plan ranges and write references.** Choose contiguous owner ranges so that each direction's edge count within a range fits its offset type. A practical initial target is around one million owners or fewer per range; split earlier based on counts and working memory. Write shard-local prefix sums of outgoing degrees and stream the sorted targets to `out_ids`. Write equal adjacent offsets for empty owners. If even one list cannot be represented, stop rather than wrap a sentinel.
5. **Transpose to get citers.** Prefix-sum the incoming degrees to reserve one contiguous slice per target. Initialize a write cursor at each slice's beginning. Scan outgoing rows in ascending source ID. For `source → target`, place `source` at `cursor[target]`, then advance that cursor. Each target sees sources in increasing order, so **no second comparison sort is required**. Verify each final cursor equals its slice end. This pass takes linear work in vertices plus edges once outgoing rows are sorted.
6. **Bound the reverse write working set.** If the incoming arrays cannot stay resident, a naïve scatter can turn into billions of random disk writes. Instead spool `(target, source)` to target-range buckets during the ordered source scan, then fill one target shard at a time. Preserve source order within each bucket; parallel producers must merge source ranges in order or sort per target. Group small writes into buffers. Benchmark this against direct scatter on the target machine before keeping both paths.
7. **Validate and publish.** Build in a new directory. Verify lengths, sorted slices, ranges, digests, and `sum(out_degree) = sum(in_degree) = retained_edges`. Equality of counts alone cannot detect swapped targets; also check transpose membership. Flush the completed generation and its manifest before atomically replacing a small `CURRENT` pointer on the same filesystem. Existing readers keep the old maps until they close. Never truncate or rewrite mapped files in place. A stopped build leaves the previous complete generation readable.

**Conflicting source rows:** repeated delivery of an identical normalized bibliography is harmless. If the same external owner has different bibliographies within one supposedly frozen release, do not silently union old and new references. Fail validation, record the owner and both input locations, and resolve the source or pin a corrected release before publication.

**Likely build bottleneck:** translating billions of external IDs. A sorted `u64` array is simple and compact but costs a binary search for each new key. Start there; if profiling shows page misses dominate, partition batched lookups by numeric prefix, or sort a batch's unique IDs and merge against the relevant dictionary ranges. Avoid a full-size string hash table. It would undermine the reason to use a dense representation.

**Refresh policy:** rebuild another immutable generation from a pinned release first. A changed source row can *remove* a reference, and provider IDs can merge or disappear; naïve append-only updates to the global CSR are incorrect. Store review provenance with external IDs and release identifiers. When switching generations, rebind explicitly, retaining locally observed evidence and marking unresolved identifiers. See the publisher's [sync and deletion notes](https://help.openalex.org/access/sync/).

## The review graph

The snapshot answers “what connections does this edition of OpenAlex know?” The review answers “what evidence has this project seen, and which neighbors belong to its agenda?” Its graph includes edges already in the snapshot **and** edges found only in bibliographies. It is not just a list of differences to union with the whole snapshot. Reading a global neighbor list is a probe; globally known edges become review evidence when the coordinator ingests the probe results.

**Keep the common mutation small.** Assign compact local handles only to encountered works. Maintain incoming and outgoing lists (`Vec<Vec<u32>>` is reasonable at project scale) and one set of canonical directed pairs. A pair fits in `u64`: `((source as u64) << 32) | target as u64`. Keep lists unsorted for append; sort a copy or freeze a checkpoint for operations needing sorted lists. Do not allocate two vectors for every work in the global snapshot.

One coordinator owns writes. Workers submit observations, not direct mutations. Persist the raw citation, source and version when known, target identifiers, passage or locator, date and stable event ID. Reobserving the same event on retry is idempotent. A distinct observation for an existing pair adds provenance; **only the first insertion** appends to both adjacency lists and changes degree. If the pair is removed after a correction, remove it from both directions only when no valid supporting observation remains.

Match exact identifiers and explicit version links first. For changed titles, multiple DOIs, or overlapping author lists, keep a provisional match until evidence supports a merge. Record merge/split decisions as reversible events. Reproject affected raw observations, collapse duplicate pairs and remove internal self-pairs. Reconcile outstanding read leases before dispatching again. Do not sum the old nodes' degree counters: they may have many of the same neighbors. A seed, a journal version, and a working-paper version may all resolve to one review work.

Persist a length-delimited, checksummed append log and periodic checkpoints outside the code repository. Acknowledge a completed update only after its durable event batch is written. Store the last applied sequence in each checkpoint. At recovery, replay complete, previously unapplied events; ignore a torn tail and stop for inspection on corruption inside the log. Checkpoint publication, like snapshot publication, must leave either the old or the new complete state readable. Source PDFs, transcriptions, per-version BibTeX, and summaries belong in project files keyed by stable review IDs, not in the graph index.

## Choosing what to read

**Define the target before defining the score.** At a chosen date, a work's importance for the agenda is the number of incoming **plus** outgoing distinct directed citations whose other endpoints are in scope. A survey connecting many relevant predecessors can legitimately be important. Count the two directions separately in the UI. This is neither a quality score nor the total number of times an author is mentioned.

Use two queues. The **probe queue** schedules one bibliography, one page of citers, or one independent topic/source search. It can expand a stub without assigning a reader. The **read queue** schedules an unprocessed canonical work and chooses an accessible version. A missing PDF is an access failure, not a finding that the work is irrelevant. Track exhaustion by `(work or query, source, direction, cursor, snapshot)`; a completed reverse lookup at one index does not establish complete coverage of the literature.

| Starting policy (tunable) | Rationale |
| --- | --- |
| Pace at about 20 probes per planned read; reserve every tenth probe for an independent source search or a neglected stub. | A hidden strand may share no citation path with the anchors. Reward a probe for new *relevant* works or edges, not just for returning many IDs. |
| Count local connections using the neighbor's scope weight: 1 confirmed, 0.75 likely, 0.5 unknown, 0.25 peripheral, 0 confirmed unrelated. | These are ordering weights, not calibrated probabilities. Keep raw counts. A change of scope updates incident neighbors without changing global degree. |
| Estimate current and mature connectivity separately. Rank on 70% current percentile and 30% projected percentile, then multiply by `(0.5 + 0.5 × work relevance)` and a strand weight. | Both percentiles use the current degree distribution of discovered plausible works, including read ones. A projected rank affects priority, never creates synthetic citation edges. |
| After pins and foundations, give each ten unforced read slots seven ordinary priorities, two likely relevant works ≤3 years old, and one exploration slot. | New papers can have zero citers. Sample uncertain stubs or underexplored strands; include an occasional old stub. Lend empty slots rather than idling. |
| Ordinary-read floor 0.45, rising to 0.70 at age 20. Recency and exploration slots do not use that floor. | Thin weak historical leads without hard depth/year cutoffs. Promote a foundational predecessor at any age when two independent in-scope works rely on it or the coordinator records specific evidence. |

For recency, start the clock at the earliest supported **public version**, not automatically at journal publication. Train on historical economics cohorts with a fixed horizon (initial proposal: age ten). Match examples on subfield, first source type, age, observed incoming/outgoing counts, and how much of each direction was probed. For example, use up to 100 comparable works from masked historical crawls: apply their missing-degree residuals to estimate current degree, then their additional incoming citations to estimate mature degree. Use medians for ordering and interval widths for exploration. Do not forecast extra references simply because a work is young, or discard actual citations for a work older than ten.

An unqueried bibliography is not the same observation as a parsed bibliography with no matched references. Do not assume a universal first-year share such as 25%. With fewer than 30 comparable examples, unknown age or poor calibration, show **forecast unavailable** and use observed weighted degree plus the exploration/recency slots. Test interval coverage on held-out cohorts before using forecasts for decisions. [Wang, Song & Barabási](https://doi.org/10.1126/science.1237825) motivate age-dependent citation trajectories; [Stegehuis, Litvak & Waltman](https://doi.org/10.1016/j.joi.2015.06.005) motivate distributional predictions rather than a point multiplier.

**Read, stub, skip** are distinct decisions. Read produces a full record. Stub retains metadata, evidence and future eligibility. Skip means explicitly excluded or clearly unrelated: keep the edge for audit but do not queue the work unless scope changes. Apply feedback before issuing new leases: “enough here” closes that strand, “go deeper” increases its weight (suggested: 2 rather than 1), and “also explore X” starts a source query or seed. Do not suppress a shared foundation needed by another active strand.

Pause after **every 1,000 successful full reads** for researcher approval. Reserve a permit atomically with a unique canonical-work lease only while `completed + outstanding < approved_limit`. At 998 completions with two workers in flight, dispatch no more reads. Failures free permits only once they cannot still complete; retries cannot spend twice. A late version merge does not refund work already performed. While paused, issue no new work; show ranked stubs, missing sources, and proposed next strands. A coordinator can also close a saturated strand, for example after two 20-probe windows yield no new high-priority work, its foundations have been checked, and independent recent and backward searches produce no new lead. Record why; saturation is not proof of recall.

## Capacity and performance

### What to reserve on disk

The October 2026 Works manifest recorded **464,765,485 rows in 1,898 parts, 744,042,462,611 bytes** of compressed Parquet. It gives no edge total. To estimate edges, an earlier inspection sampled 144 row-weighted draws in 48 strata across manifest order (three draws per stratum, fixed seed 20261014). It read the footers of 140 distinct files covering 44.76 million rows, about 26.6 MB transferred. For the `referenced_works.list.element` leaf, subtract nulls from the number of values; this matched list expansion on the checked single part.

Weighting shard means by represented rows gave **3.05 billion stored reference IDs** (approximate 95% sampling interval: 2.95–3.15 billion). This is not a census of distinct canonical edges. Self-edge removal, duplicate references, corpus filters, provider merges and target-only stubs can change the finished counts. Recompute sizes from the local import report before allocating files.

For `V` dense works, `E` retained pairs and `S` shards with common owner ranges, the main arrays take **`8E + 8(V + S) + 8V` bytes**. The first term is both directions' neighbor IDs, the second is both offsets (one extra sentinel per shard per direction), and the third is the external-ID table. Counts below use decimal GB and assume `V` is close to the source row count.

| Component | October-scale estimate |
| --- | ---: |
| Both `u32` neighbor arrays | 24.41 GB |
| Both sets of shard-local `u32` offsets | 3.72 GB |
| Sorted `u64` external IDs | 3.72 GB |
| **Main graph + ID map** | **31.85 GB (about 29.7 GiB)** |
| Optional/auxiliary | Row-presence bitmap ≈58 MB; metadata locators, year/topic indexes, checksums, review logs, PDFs, and old generations are extra. |

**Working budget:** allow about **45 GB for one served generation** with modest headroom, not for a full metadata warehouse. Around **100 GB free for a first build** is a planning target with projected reads and tightly bounded scratch, not a guarantee. One temporary `(u32, u32)` stream alone is about 24.4 GB. Two such streams plus the finished graph are about 81 GB before temporary ID runs, buffers or optional sidecars. Budget each stage's peak: clean up consumed runs before starting the next stage, or provision extra space. Retaining a second generation during refresh adds about another 32 GB. Retaining the whole input adds 744 GB. A low-memory build can trade scratch passes for RAM; it cannot trade away the final files.

The design is intended for a 64-bit workstation. For scale: one `u64` counter per work costs 3.72 GB; two cost 7.44 GB. A single unpartitioned `u32` reverse cursor per work costs 1.86 GB. Buffers, dictionary page cache, sort runs, and destinations compete with those arrays for RAM. Measure resident memory and page faults; a 32 GB mapped index does not imply either a 32 GB minimum or uniformly fast cold lookups. Parquet column projection can avoid transferring unrelated columns when the reader uses range requests. It does **not** imply the input transfer equals the compact index size.

### What was actually timed

A prior release-mode Rust experiment compared memory-mapped adjacency slices against SQLite's `WITHOUT ROWID` primary key `(citing, cited)` plus a covering reverse index `(cited, citing)`. It generated **100,000 works and 1,040,076 distinct directed edges** with a mix of empty outgoing lists and popular targets. It alternated direction over **100,000 random lookups**, consuming every returned ID. SQLite used prepared statements, one read transaction and warm caches. Both paths returned 1,029,088 neighbors with the same checksum; the experiment also checked the reverse membership of every generated edge.

| Median of five warm runs | Packed Rust arrays | Indexed SQLite |
| --- | ---: | ---: |
| Mixed neighbor lookups | 5.38 ms | 221.57 ms |
| Disk for both directions, excluding external-ID mapping | 9,120,616 bytes | 23,277,568 bytes |

The roughly **41×** timing ratio applies to that lookup loop on a small synthetic graph. It excludes OpenAlex ID translation, disk-cold faults, search policy, acquisition, and paper reading. It is not a latency promise for three billion edges. A separate full-width-key SQLite sizing exercise suggested roughly 89–100 GB for the two indexes plus a flat ID map at October scale; do not extrapolate file size from the narrower IDs of the timing fixture. Plain packed arrays are the first design to test. Try delta-coded neighbors or a faster dictionary only if measurements identify disk traffic or ID translation as the limiting cost.

## Local validation plan

1. **Verify semantics before throughput.** Use the five-work example as an exact oracle in both directions, including the cycle, isolated E, and duplicate-version evidence. Test malformed and missing IDs, duplicate rows across parts, a target lacking a source row, cross-shard edges, the first and last owner, and a deliberately tiny shard edge limit to exercise splitting and sentinels. Test a mistaken version merge followed by a split: raw observations survive and projected degree returns to its original value.
2. **Reproduce the single-part import.** With the cited bytes and no topic filters, expect **6,831** vertices including stubs, **3,208** retained pairs, and no target joined to an owner row in the same part. Verify the external/dense round trip, equal edge sums and exact transpose against a simple set of pairs. An empty known row, a target-only stub, and an unknown ID should give distinguishable coverage/status even where the neighbor slice is empty.
3. **Choose a meaningful economics slice.** Define in-scope IDs using frozen topic/source rules plus named anchors from NBER, Fed and journals. Decide whether the test is the induced graph (both ends in scope) or includes boundary stubs (at least one end in scope); report both counts. Outgoing references can be read from selected owners. Finding **all** outside papers citing those owners still requires scanning reference columns for other owners or issuing and logging reverse-index queries. Selecting only economics rows first and then transposing them measures a different graph.
4. **Check bibliographic coverage.** For a small, named sample of accessible working papers and their journal versions, compare actual reference lists with matched OpenAlex IDs. Record missing references, false matches, split versions, unavailable sources and why the match was adjudicated. Do not score a missing OpenAlex edge as a failure of the adjacency implementation.
5. **Benchmark the reader and builder separately.** For the reader, repeat an identical external-ID query list in both directions: uniform works, actual seeds, high-degree hubs, paging through a long list, two-hop traversals and neighbor intersections. Verify results against an independent reference, not just throughput. Report warm/cold separately, p50/p95, pages/bytes touched, total neighbors emitted, and whether translation was included. For cold tests use a documented cache-control method on a dedicated machine; restarting the process alone does not evict OS-cached pages. For the builder report decode, translation, sort, transpose, validation, network bytes, memory high-water mark and scratch peak.
6. **Scale deliberately.** Move from one part to a topic slice, then a multi-part build spanning shard boundaries, then the whole snapshot. Preflight disk for both scratch and any active generation. Interrupt each stage and verify the old generation remains readable, retries do not double-count, and a corrupted/incomplete generation cannot become current. Record machine, SSD, RAM, release digest, software versions, filters, `V`, `E`, and completed validation alongside every result.
7. **Evaluate the agent, not just the index.** Hide an independent, fully known topical graph behind the probe interface; do not expose its complete degree table or later citations to the scheduler. At 25, 50, 100, 250, 500 and 1,000 completed reads, report the fraction of the oracle's top 10, 50 and 100 works **actually read**. Report discovery recall separately, plus probe cost, inaccessible top works, old foundations, recent works that later mattered, and the worst-covered strand. Compare against bidirectional breadth-first search and highest observed degree at matching read/probe costs. Hold out agendas, seeds and time periods when tuning. For historical tests, prefer dated snapshots; filtering a modern release by publication year alone leaks later merges and corrected references.

**First local milestone:** reproduce the one-part counts and the five-work arrays exactly. Then time cold and warm two-hop traversal from real economics anchors. Those results tell us whether the next investment belongs in ID translation, disk layout, bibliography coverage, or the read policy. A full-snapshot download is not a prerequisite for that decision.
