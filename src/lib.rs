//! Immutable, bidirectional citation graphs with generation-local dense IDs.
pub mod build;
pub mod graph;
pub mod ingest;
pub mod rank;
mod sort;
mod storage;
pub mod titles;

use anyhow::{Result, ensure};

/// Parse an OpenAlex work identifier, without accepting other entity namespaces.
pub fn parse_work_id(value: &str) -> Result<u64> {
    let value = value
        .strip_prefix("https://openalex.org/")
        .or_else(|| value.strip_prefix("http://openalex.org/"))
        .unwrap_or(value);
    let digits = value.strip_prefix('W').unwrap_or(value);
    ensure!(
        !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()),
        "invalid OpenAlex work ID: {value}"
    );
    let id: u64 = digits.parse()?;
    ensure!(id != 0, "OpenAlex work ID must be nonzero");
    Ok(id)
}
