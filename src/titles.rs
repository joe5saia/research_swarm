//! Publication years and titles for ranked works, from the live OpenAlex API.
//!
//! This is the only code that sends an API key. Graph queries never use it.
use crate::{
    ingest::{client, request},
    parse_work_id,
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::{
    collections::HashMap,
    io::{BufRead, Write},
};

/// OpenAlex accepts at most 100 values in one filter and 100 results per page.
const BATCH: usize = 100;

#[derive(Deserialize)]
struct Page {
    results: Vec<Work>,
}

#[derive(Deserialize)]
struct Work {
    id: String,
    title: Option<String>,
    publication_year: Option<i32>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Summary {
    pub rows: usize,
    /// Rows whose work the API returned; the rest get empty columns.
    pub matched: usize,
    /// Billed list requests.
    pub requests: usize,
}

/// Copy TSV rows whose first column is an OpenAlex work ID, appending
/// `publication_year` and `title` columns. Fails before any request when the
/// input has more than `max_rows` rows, because every 100 distinct works cost
/// one list request against the key's daily budget.
pub fn annotate(
    input: impl BufRead,
    mut output: impl Write,
    api_url: &str,
    api_key: &str,
    max_rows: usize,
) -> Result<Summary> {
    let mut lines = input.lines();
    let header = lines.next().context("input has no header line")??;
    let mut rows = Vec::new();
    for line in lines {
        let line = line?;
        if line.is_empty() {
            continue;
        }
        ensure!(
            rows.len() < max_rows,
            "input has more than {max_rows} rows; limit it (for example rank --limit) or raise --max-rows"
        );
        let id = parse_work_id(line.split('\t').next().unwrap_or_default())
            .with_context(|| format!("row {}: first column", rows.len() + 1))?;
        rows.push((id, line));
    }

    let mut ids: Vec<u64> = rows.iter().map(|&(id, _)| id).collect();
    ids.sort_unstable();
    ids.dedup();
    let client = client()?;
    let mut works = HashMap::new();
    for batch in ids.chunks(BATCH) {
        let filter = format!(
            "openalex_id:{}",
            batch
                .iter()
                .map(|id| format!("W{id}"))
                .collect::<Vec<_>>()
                .join("|")
        );
        let page: Page = request(|| {
            client
                .get(format!("{api_url}/works"))
                // The snapshot also holds expansion-corpus, partial, and pulled
                // (retracted or withdrawn) works, which /works omits by default.
                .query(&[
                    ("filter", filter.as_str()),
                    ("corpus", "all"),
                    ("include_parts", "true"),
                    ("include_pulled", "true"),
                    ("per_page", "100"),
                    ("select", "id,title,publication_year"),
                ])
                .bearer_auth(api_key)
        })
        .context("OpenAlex title lookup failed; check OPENALEX_API_KEY and its daily budget")?
        .json()?;
        for work in page.results {
            works.insert(parse_work_id(&work.id)?, work);
        }
    }

    writeln!(output, "{header}\tpublication_year\ttitle")?;
    let mut matched = 0;
    for (id, line) in &rows {
        let work = works.get(id);
        matched += usize::from(work.is_some());
        let year = work
            .and_then(|w| w.publication_year)
            .map(|year| year.to_string())
            .unwrap_or_default();
        // Titles can contain tabs and line breaks, which would split the row.
        let title = work
            .and_then(|w| w.title.as_deref())
            .unwrap_or_default()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        writeln!(output, "{line}\t{year}\t{title}")?;
    }
    output.flush()?;
    Ok(Summary {
        rows: rows.len(),
        matched,
        requests: ids.len().div_ceil(BATCH),
    })
}
