use anyhow::{Context, Result, ensure};
use clap::{Args, Parser, Subcommand};
use research_swarm::{
    build::{self, BuildOptions},
    graph::{Direction, Graph},
    ingest::{self, FetchOptions},
    parse_work_id,
    rank::{self, Order},
    titles,
};
use std::{
    fs,
    io::{self, BufRead, Write},
    path::PathBuf,
};

#[derive(Parser)]
#[command(
    version,
    about = "Build and explore compact, directed OpenAlex citation graphs"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Args)]
struct Resources {
    /// Extra working memory in MiB, excluding mapped graph arrays.
    #[arg(long, default_value_t = 5120)]
    memory_mib: usize,
    #[arg(long, default_value_t = 1_000_000)]
    shard_owners: u64,
    #[arg(long)]
    scratch: PathBuf,
}
impl Resources {
    fn options(&self) -> Result<BuildOptions> {
        Ok(BuildOptions {
            memory_bytes: self
                .memory_mib
                .checked_mul(1024 * 1024)
                .context("memory limit overflow")?,
            shard_owners: self.shard_owners,
            ..BuildOptions::default()
        })
    }
}

#[derive(Args)]
struct FetchArgs {
    #[arg(long)]
    cache: PathBuf,
    #[arg(long, default_value_t = 4)]
    workers: usize,
    /// Import only the first N manifest parts, explicitly marked as partial.
    #[arg(long, conflicts_with = "part")]
    max_parts: Option<usize>,
    /// Import one exact s3://openalex/... URL from the manifest.
    #[arg(long)]
    part: Option<String>,
}

#[derive(Subcommand)]
enum Command {
    /// Pin, fetch projected columns, normalize, build, validate, and publish.
    Snapshot {
        #[command(flatten)]
        fetch: FetchArgs,
        #[command(flatten)]
        resources: Resources,
        #[arg(long)]
        store: PathBuf,
    },
    /// Fetch compact resumable projections, without constructing the index yet.
    Fetch {
        #[command(flatten)]
        fetch: FetchArgs,
        #[arg(long, default_value_t = 5120)]
        memory_mib: usize,
    },
    /// Build from compact .rows projections (no network access).
    Build {
        #[arg(required = true)]
        rows: Vec<PathBuf>,
        #[command(flatten)]
        resources: Resources,
        #[arg(long)]
        store: PathBuf,
    },
    /// Convert one local Works Parquet part to a normalized .rows projection.
    Project {
        input: PathBuf,
        output: PathBuf,
        #[arg(long, default_value_t = 5120)]
        memory_mib: usize,
    },
    /// Inspect counts, storage, directed density, and provenance without a scan.
    Stats { graph: PathBuf },
    /// Count an uncapped hop neighborhood and its boundary without copying it.
    Analyze {
        graph: PathBuf,
        #[arg(long, value_delimiter = ',', required = true)]
        seeds: Vec<String>,
        #[arg(long, value_enum, default_value = "both")]
        direction: Direction,
        #[arg(long, default_value_t = 2)]
        depth: u32,
        #[arg(long, default_value_t = 5120)]
        memory_mib: usize,
    },
    /// Scan checksums, adjacency invariants, and every transpose membership.
    Validate { graph: PathBuf },
    /// Page through a paper's references or citers, retaining coverage status.
    Neighbors {
        graph: PathBuf,
        paper: String,
        #[arg(long, value_enum, default_value = "references")]
        direction: Direction,
        #[arg(long, default_value_t = 0)]
        offset: usize,
        #[arg(long, default_value_t = 100)]
        limit: usize,
    },
    /// Save an induced subgraph within D hops of one or more seed papers.
    Extract {
        graph: PathBuf,
        #[arg(long, value_delimiter = ',')]
        seeds: Vec<String>,
        /// One OpenAlex work ID or URL per line; blank lines and # comments allowed.
        #[arg(long)]
        seeds_file: Option<PathBuf>,
        #[arg(long, value_enum, default_value = "both")]
        direction: Direction,
        #[arg(long, default_value_t = 2)]
        depth: u32,
        #[arg(long, default_value_t = 100_000)]
        max_nodes: usize,
        /// Permit a capped (incomplete) neighborhood; otherwise do not publish it.
        #[arg(long)]
        allow_truncated: bool,
        #[arg(long)]
        store: PathBuf,
        #[command(flatten)]
        resources: Resources,
    },
    /// Stream external-ID directed edge pairs as TSV to stdout.
    Export { graph: PathBuf },
    /// Rank works near seed papers by co-citation and shared references, as TSV.
    Rank {
        graph: PathBuf,
        #[arg(long, value_delimiter = ',')]
        seeds: Vec<String>,
        /// One OpenAlex work ID or URL per line; blank lines and # comments allowed.
        #[arg(long)]
        seeds_file: Option<PathBuf>,
        #[arg(long, value_enum, default_value = "cocitations")]
        sort: Order,
        /// Omit works that fewer than this many citers of the seeds also cite.
        #[arg(long, default_value_t = 0)]
        min_cocitations: u32,
        /// Omit works that cite fewer than this many of the seeds' references.
        #[arg(long, default_value_t = 0)]
        min_coupling: u32,
        /// Print only the first N rows after filtering and sorting.
        #[arg(long)]
        limit: Option<usize>,
        #[arg(long, default_value_t = 5120)]
        memory_mib: usize,
    },
    /// Append publication_year and title columns to TSV on stdin whose first
    /// column is a work ID, using the OpenAlex API and $OPENALEX_API_KEY.
    Titles {
        /// Refuse larger inputs; every 100 distinct works cost one $0.0001 request.
        #[arg(long, default_value_t = 1000)]
        max_rows: usize,
        #[arg(long, hide = true, default_value = "https://api.openalex.org")]
        api_url: String,
    },
}

/// Seeds from --seeds followed by the non-comment lines of --seeds-file.
fn seed_ids(mut seeds: Vec<String>, seeds_file: Option<PathBuf>) -> Result<Vec<u64>> {
    if let Some(path) = seeds_file {
        for line in io::BufReader::new(fs::File::open(path)?).lines() {
            let line = line?;
            let line = line.split('#').next().unwrap().trim();
            if !line.is_empty() {
                seeds.push(line.to_owned());
            }
        }
    }
    seeds.iter().map(|s| parse_work_id(s)).collect()
}

fn print_json(value: &impl serde::Serialize) -> Result<()> {
    let stdout = io::stdout();
    let mut output = stdout.lock();
    serde_json::to_writer_pretty(&mut output, value)?;
    writeln!(output)?;
    Ok(())
}

fn fetch_options(fetch: &FetchArgs, memory: usize) -> FetchOptions {
    FetchOptions {
        workers: fetch.workers,
        memory_bytes: memory,
        max_parts: fetch.max_parts,
        part: fetch.part.clone(),
    }
}

fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Command::Snapshot {
            fetch,
            resources,
            store,
        } => {
            let options = resources.options()?;
            let result = ingest::fetch(&fetch.cache, &fetch_options(&fetch, options.memory_bytes))?;
            let provenance = serde_json::to_value(&result)?;
            // An identical completed snapshot is already the desired outcome.
            if store.join("CURRENT").exists() {
                let graph = Graph::open(&store)?;
                if graph.manifest().provenance.get("input") == Some(&provenance) {
                    eprintln!(
                        "Pinned snapshot already published at {}",
                        graph.directory().display()
                    );
                    return print_json(&graph.statistics());
                }
            }
            build::build(
                &result.projections,
                &store,
                &resources.scratch,
                &options,
                provenance,
            )?;
            print_json(&Graph::open(store)?.statistics())
        }
        Command::Fetch { fetch, memory_mib } => {
            let memory = memory_mib
                .checked_mul(1024 * 1024)
                .context("memory limit overflow")?;
            print_json(&ingest::fetch(
                &fetch.cache,
                &fetch_options(&fetch, memory),
            )?)
        }
        Command::Build {
            rows,
            resources,
            store,
        } => {
            build::build(
                &rows,
                &store,
                &resources.scratch,
                &resources.options()?,
                serde_json::json!({"kind": "local projections", "paths": rows}),
            )?;
            print_json(&Graph::open(store)?.statistics())
        }
        Command::Project {
            input,
            output,
            memory_mib,
        } => {
            ensure!(
                !output.exists(),
                "refusing to overwrite {}",
                output.display()
            );
            let parent = output
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(std::path::Path::new("."));
            let temp = tempfile::NamedTempFile::new_in(parent)?;
            let counts = ingest::project_parquet(
                &input,
                temp.path(),
                memory_mib
                    .checked_mul(1024 * 1024)
                    .context("memory limit overflow")?,
            )?;
            temp.persist_noclobber(output)?;
            print_json(&counts)
        }
        Command::Stats { graph } => {
            let graph = Graph::open(graph)?;
            print_json(
                &serde_json::json!({"statistics": graph.statistics(), "provenance": graph.manifest().provenance, "generation": graph.directory()}),
            )
        }
        Command::Analyze {
            graph,
            seeds,
            direction,
            depth,
            memory_mib,
        } => {
            let graph = Graph::open(graph)?;
            let seeds = seeds
                .iter()
                .map(|s| parse_work_id(s))
                .collect::<Result<Vec<_>>>()?;
            let statistics = graph.analyze_neighborhood(
                &seeds,
                direction,
                depth,
                memory_mib
                    .checked_mul(1024 * 1024)
                    .context("memory limit overflow")?,
            )?;
            print_json(&serde_json::json!({
                "generation": graph.directory(), "seeds": seeds,
                "direction": direction, "depth": depth, "statistics": statistics,
            }))
        }
        Command::Validate { graph } => {
            let graph = Graph::open(graph)?;
            graph.validate()?;
            print_json(&serde_json::json!({"valid": true, "statistics": graph.statistics()}))
        }
        Command::Neighbors {
            graph,
            paper,
            direction,
            offset,
            limit,
        } => {
            ensure!(limit <= 1_000_000, "page size cannot exceed one million");
            let graph = Graph::open(graph)?;
            let external = parse_work_id(&paper)?;
            let id = graph
                .lookup(external)
                .with_context(|| format!("unknown work W{external}"))?;
            let page = |values: &[u32]| {
                values
                    .iter()
                    .skip(offset)
                    .take(limit)
                    .map(|&n| {
                        graph
                            .external_id(n)
                            .map(|id| format!("W{id}"))
                            .context("invalid neighbor")
                    })
                    .collect::<Result<Vec<_>>>()
            };
            let mut result = serde_json::json!({"id": format!("W{external}"), "has_source_row": graph.has_source_row(id)?, "in_degree": graph.citers(id)?.len(), "out_degree": graph.references(id)?.len(), "offset": offset, "limit": limit});
            if matches!(direction, Direction::References | Direction::Both) {
                result["references"] = serde_json::to_value(page(graph.references(id)?)?)?;
            }
            if matches!(direction, Direction::Citers | Direction::Both) {
                result["citers"] = serde_json::to_value(page(graph.citers(id)?)?)?;
            }
            print_json(&result)
        }
        Command::Extract {
            graph,
            seeds,
            seeds_file,
            direction,
            depth,
            max_nodes,
            allow_truncated,
            store,
            resources,
        } => {
            let seeds = seed_ids(seeds, seeds_file)?;
            let graph = Graph::open(graph)?;
            let neighborhood = graph.neighborhood(&seeds, direction, depth, max_nodes)?;
            ensure!(
                !neighborhood.truncated || allow_truncated,
                "neighborhood exceeds --max-nodes; increase the cap or explicitly pass --allow-truncated (nothing published)"
            );
            let selection = serde_json::json!({"seeds": seeds, "direction": direction, "depth": depth, "max_nodes": max_nodes, "truncated": neighborhood.truncated});
            build::save_induced(
                &graph,
                &neighborhood.ids,
                &store,
                &resources.scratch,
                &resources.options()?,
                selection,
            )?;
            print_json(
                &serde_json::json!({"statistics": Graph::open(store)?.statistics(), "truncated": neighborhood.truncated}),
            )
        }
        Command::Export { graph } => {
            let graph = Graph::open(graph)?;
            let mut output = io::BufWriter::new(io::stdout().lock());
            writeln!(output, "citing\tcited")?;
            for id in 0..graph.manifest().vertices as u32 {
                for &target in graph.references(id)? {
                    writeln!(
                        output,
                        "W{}\tW{}",
                        graph.external_id(id).unwrap(),
                        graph.external_id(target).context("invalid neighbor")?
                    )?;
                }
            }
            output.flush()?;
            Ok(())
        }
        Command::Rank {
            graph,
            seeds,
            seeds_file,
            sort,
            min_cocitations,
            min_coupling,
            limit,
            memory_mib,
        } => {
            let seeds = seed_ids(seeds, seeds_file)?;
            let graph = Graph::open(graph)?;
            let mut ranking = rank::rank(
                &graph,
                &seeds,
                memory_mib
                    .checked_mul(1024 * 1024)
                    .context("memory limit overflow")?,
            )?;
            let candidates = ranking.candidates.len();
            ranking
                .candidates
                .retain(|c| c.cocitations >= min_cocitations && c.coupling >= min_coupling);
            rank::sort(&mut ranking.candidates, sort);
            let rows = limit.map_or(ranking.candidates.len(), |n| {
                n.min(ranking.candidates.len())
            });
            eprintln!(
                "stage=rank candidates={candidates} after_filters={} rows={rows}",
                ranking.candidates.len()
            );
            let mut output = io::BufWriter::new(io::stdout().lock());
            write!(
                output,
                "id\tseed\thas_source_row\tciters\treferences\tcocitations\tcocitation_share\tcoupling\tcoupling_share\tcites_seeds\tcited_by_seeds"
            )?;
            for seed in &ranking.seeds {
                write!(output, "\tcocitations_W{seed}\tcoupling_W{seed}")?;
            }
            writeln!(output)?;
            for c in &ranking.candidates[..rows] {
                let linked = |pick: fn(&rank::SeedCounts) -> bool| {
                    let seeds = ranking.seeds.iter().zip(&c.per_seed);
                    let ids: Vec<_> = seeds
                        .filter(|(_, s)| pick(s))
                        .map(|(id, _)| format!("W{id}"))
                        .collect();
                    ids.join(",")
                };
                write!(
                    output,
                    "W{}\t{}\t{}\t{}\t{}\t{}\t{:.4}\t{}\t{:.4}\t{}\t{}",
                    c.id,
                    c.is_seed,
                    c.has_source_row,
                    c.citers,
                    c.references,
                    c.cocitations,
                    c.cocitation_share(),
                    c.coupling,
                    c.coupling_share(),
                    linked(|s| s.cites_seed),
                    linked(|s| s.cited_by_seed),
                )?;
                for seed in &c.per_seed {
                    write!(output, "\t{}\t{}", seed.cocitations, seed.coupling)?;
                }
                writeln!(output)?;
            }
            output.flush()?;
            Ok(())
        }
        Command::Titles { max_rows, api_url } => {
            let key = std::env::var("OPENALEX_API_KEY")
                .ok()
                .filter(|key| !key.is_empty())
                .context(
                    "set OPENALEX_API_KEY to a free key from https://openalex.org/settings/api",
                )?;
            let summary = titles::annotate(
                io::stdin().lock(),
                io::BufWriter::new(io::stdout().lock()),
                &api_url,
                &key,
                max_rows,
            )?;
            eprintln!(
                "stage=titles rows={} matched={} requests={}",
                summary.rows, summary.matched, summary.requests
            );
            Ok(())
        }
    }
}

fn main() {
    if let Err(error) = run(Cli::parse()) {
        if error
            .downcast_ref::<io::Error>()
            .is_some_and(|e| e.kind() == io::ErrorKind::BrokenPipe)
        {
            return;
        }
        eprintln!("error: {error:#}");
        std::process::exit(1);
    }
}
