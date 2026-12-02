use anyhow::Result;
use arrow_array::{
    ArrayRef, RecordBatch, StringArray,
    builder::{ListBuilder, StringBuilder},
};
use parquet::arrow::ArrowWriter;
use research_swarm::{
    build::{self, BuildOptions},
    graph::Graph,
    ingest::project_parquet,
};
use serde_json::json;
use std::{fs::File, sync::Arc};

#[test]
fn reordered_projected_parquet_preserves_null_lists_isolates_and_stubs() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut references = ListBuilder::new(StringBuilder::new());
    references
        .values()
        .append_value("https://openalex.org/W9000000000");
    references.values().append_value("W9000000000");
    references.values().append_value("W10");
    references.append(true);
    references.append(false);
    references.append(true);
    let batch = RecordBatch::try_from_iter([
        (
            "unused",
            Arc::new(StringArray::from(vec!["ignored"; 3])) as ArrayRef,
        ),
        ("referenced_works", Arc::new(references.finish())),
        ("id", Arc::new(StringArray::from(vec!["W10", "W2", "W7"]))),
    ])?;
    let input = root.path().join("input.parquet");
    let mut writer = ArrowWriter::try_new(File::create(&input)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    let projection = root.path().join("input.rows");
    let counts = project_parquet(&input, &projection, 64 * 1024 * 1024)?;
    assert_eq!(
        (
            counts.rows,
            counts.raw_references,
            counts.self_references,
            counts.repeated_references
        ),
        (3, 3, 1, 1)
    );
    let opts = BuildOptions {
        memory_bytes: 64 * 1024 * 1024,
        ..BuildOptions::default()
    };
    build::build(
        &[projection],
        &root.path().join("graph"),
        &root.path().join("scratch"),
        &opts,
        json!(null),
    )?;
    let graph = Graph::open(root.path().join("graph"))?;
    assert_eq!(
        (
            graph.manifest().vertices,
            graph.manifest().edges,
            graph.manifest().source_rows
        ),
        (4, 1, 3)
    );
    assert_eq!(graph.references(graph.lookup(10).unwrap())?, &[3]);
    assert!(!graph.has_source_row(graph.lookup(9_000_000_000).unwrap())?);
    graph.validate()?;
    Ok(())
}

#[test]
fn null_or_malformed_ids_fail_instead_of_losing_edges() -> Result<()> {
    for (owner, target) in [
        (None, Some("W2")),
        (Some("W1"), None),
        (Some("W1"), Some("A4")),
    ] {
        let root = tempfile::tempdir()?;
        let mut references = ListBuilder::new(StringBuilder::new());
        references.values().append_option(target);
        references.append(true);
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(StringArray::from(vec![owner])) as ArrayRef),
            ("referenced_works", Arc::new(references.finish())),
        ])?;
        let input = root.path().join("input.parquet");
        let mut writer = ArrowWriter::try_new(File::create(&input)?, batch.schema(), None)?;
        writer.write(&batch)?;
        writer.close()?;
        assert!(
            project_parquet(&input, &root.path().join("input.rows"), 64 * 1024 * 1024).is_err()
        );
    }
    // Wrong types must be rejected even when all values are null, so no per-row
    // string/list access would otherwise notice the invalid schema.
    let root = tempfile::tempdir()?;
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(StringArray::from(vec!["W1"])) as ArrayRef),
        (
            "referenced_works",
            Arc::new(StringArray::from(vec![None::<&str>])),
        ),
    ])?;
    let input = root.path().join("wrong-schema.parquet");
    let mut writer = ArrowWriter::try_new(File::create(&input)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    assert!(project_parquet(&input, &root.path().join("bad.rows"), 64 * 1024 * 1024).is_err());
    Ok(())
}
