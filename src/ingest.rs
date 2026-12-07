//! Anonymous, conditional S3 range reads. Only the footer and the two topology
//! column chunks occupy disk; all other parts of the temporary Parquet are holes.
use crate::{
    build::{MAX_REFERENCES, RowCounts, RowWriter},
    parse_work_id,
    storage::{json, require_space, sha256, sync_dir},
};
use anyhow::{Context, Result, bail, ensure};
use arrow_array::{
    Array, LargeListArray, LargeStringArray, ListArray, StringArray, StringViewArray,
};
use arrow_schema::DataType;
use fs2::FileExt;
use parquet::arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder};
use reqwest::{
    StatusCode,
    blocking::{Client, RequestBuilder, Response},
    header::{CONTENT_LENGTH, CONTENT_RANGE, ETAG, IF_MATCH, RANGE},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

pub const MANIFEST_URL: &str = "https://openalex.s3.amazonaws.com/data/parquet/works/manifest.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PartMeta {
    pub content_length: u64,
    pub record_count: u64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Part {
    pub url: String,
    pub meta: PartMeta,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Snapshot {
    pub date: String,
    pub format: String,
    pub entity: String,
    pub record_count: u64,
    pub content_length: u64,
    pub files: Vec<Part>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Object {
    index: usize,
    url: String,
    etag: String,
    bytes: u64,
    rows: u64,
}
#[derive(Debug, Serialize, Deserialize)]
struct Pin {
    manifest_sha256: String,
    objects: Vec<Object>,
}
#[derive(Debug, Serialize, Deserialize)]
struct Completed {
    object: Object,
    projection_sha256: String,
    fetched_bytes: u64,
    counts: RowCounts,
}

#[derive(Debug)]
pub struct FetchOptions {
    pub workers: usize,
    pub memory_bytes: usize,
    pub max_parts: Option<usize>,
    /// Select one exact manifest S3 URL, useful for reproducible smoke tests.
    pub part: Option<String>,
}
impl Default for FetchOptions {
    fn default() -> Self {
        Self {
            workers: 4,
            memory_bytes: 5 * 1024 * 1024 * 1024,
            max_parts: None,
            part: None,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FetchResult {
    pub projections: Vec<PathBuf>,
    pub release: String,
    pub manifest_sha256: String,
    pub inventory_sha256: String,
    pub complete_snapshot: bool,
    pub parts: usize,
    pub fetched_bytes: u64,
    pub counts: RowCounts,
}

pub(crate) fn client() -> Result<Client> {
    Ok(Client::builder()
        .user_agent(concat!("research-swarm/", env!("CARGO_PKG_VERSION")))
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(180))
        .build()?)
}

pub(crate) fn request(build: impl Fn() -> RequestBuilder) -> Result<Response> {
    for attempt in 0..5 {
        let result = build().send();
        match result {
            Ok(response) if response.status().is_success() => return Ok(response),
            Ok(response) if response.status() == StatusCode::PRECONDITION_FAILED => bail!(
                "S3 object changed since pinning (HTTP 412); use a new cache for a new release"
            ),
            Ok(response)
                if attempt < 4
                    && (response.status().is_server_error()
                        || response.status() == StatusCode::TOO_MANY_REQUESTS) => {}
            Ok(response) => bail!("HTTP request failed with status {}", response.status()),
            Err(_) if attempt < 4 => {}
            Err(error) => return Err(error.into()),
        }
        std::thread::sleep(Duration::from_secs(1 << attempt));
    }
    unreachable!()
}

fn manifest(client: &Client) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    request(|| client.get(MANIFEST_URL))?
        .take(16 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() <= 16 * 1024 * 1024,
        "manifest exceeds size limit"
    );
    Ok(bytes)
}

fn http_url(part: &Part) -> Result<String> {
    let key = part
        .url
        .strip_prefix("s3://openalex/data/parquet/works/")
        .context("unexpected snapshot object namespace")?;
    ensure!(
        !key.contains("..") && !key.contains(['?', '#']) && key.ends_with(".parquet"),
        "invalid snapshot key"
    );
    Ok(format!(
        "https://openalex.s3.amazonaws.com/data/parquet/works/{key}"
    ))
}

fn pin_object(client: &Client, index: usize, part: &Part) -> Result<Object> {
    let url = http_url(part)?;
    let response = request(|| client.head(&url))?;
    let headers = response.headers();
    let length: u64 = headers
        .get(CONTENT_LENGTH)
        .context("S3 HEAD missing length")?
        .to_str()?
        .parse()?;
    ensure!(
        length == part.meta.content_length,
        "object size differs from manifest: {url}"
    );
    let etag = headers
        .get(ETAG)
        .context("S3 HEAD missing ETag")?
        .to_str()?
        .to_owned();
    ensure!(!etag.starts_with("W/"), "weak object validator");
    Ok(Object {
        index,
        url,
        etag,
        bytes: length,
        rows: part.meta.record_count,
    })
}

/// Download and normalize parts, resuming only checksum-verified completed
/// projections. A cache belongs to exactly one pinned manifest and selection.
pub fn fetch(cache: &Path, options: &FetchOptions) -> Result<FetchResult> {
    ensure!((1..=16).contains(&options.workers), "workers must be 1..16");
    ensure!(
        options.memory_bytes >= options.workers * 64 * 1024 * 1024,
        "at least 64 MiB per download worker required"
    );
    ensure!(
        options.part.is_none() || options.max_parts.is_none(),
        "part and max-parts are mutually exclusive"
    );
    fs::create_dir_all(cache)?;
    let lock = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(cache.join("FETCH.lock"))?;
    lock.try_lock_exclusive()
        .context("another fetch holds this cache's lock")?;
    let client = client()?;
    let manifest_path = cache.join("source-manifest.json");
    if !manifest_path.exists() {
        let bytes = manifest(&client)?;
        let mut temp = tempfile::NamedTempFile::new_in(cache)?;
        temp.write_all(&bytes)?;
        temp.as_file().sync_all()?;
        temp.persist(&manifest_path)?;
        sync_dir(cache)?;
    }
    let snapshot: Snapshot = serde_json::from_reader(File::open(&manifest_path)?)?;
    ensure!(
        snapshot.format == "parquet" && snapshot.entity == "works",
        "not a Works Parquet manifest"
    );
    let mut urls = HashSet::new();
    let (mut total_rows, mut total_bytes) = (0u64, 0u64);
    for part in &snapshot.files {
        http_url(part)?;
        ensure!(urls.insert(&part.url), "duplicate manifest URL");
        total_rows = total_rows
            .checked_add(part.meta.record_count)
            .context("manifest row total overflow")?;
        total_bytes = total_bytes
            .checked_add(part.meta.content_length)
            .context("manifest byte total overflow")?;
    }
    ensure!(
        total_rows == snapshot.record_count && total_bytes == snapshot.content_length,
        "manifest totals inconsistent"
    );
    let selected: Vec<usize> = snapshot
        .files
        .iter()
        .enumerate()
        .filter(|(_, p)| options.part.as_ref().is_none_or(|url| url == &p.url))
        .map(|(i, _)| i)
        .take(options.max_parts.unwrap_or(usize::MAX))
        .collect();
    ensure!(!selected.is_empty(), "no manifest parts selected");
    let digest = sha256(&manifest_path)?;
    let pin_path = cache.join("objects.json");
    let pin: Pin = if pin_path.exists() {
        serde_json::from_reader(File::open(&pin_path)?)?
    } else {
        eprintln!(
            "stage=pin parts={} workers={}",
            selected.len(),
            options.workers
        );
        let objects = parallel_map(&selected, options.workers.max(8), |&index| {
            pin_object(&client, index, &snapshot.files[index])
        })?;
        let pin = Pin {
            manifest_sha256: digest.clone(),
            objects,
        };
        let temp = tempfile::NamedTempFile::new_in(cache)?;
        json(temp.path(), &pin)?;
        temp.persist(&pin_path)?;
        sync_dir(cache)?;
        pin
    };
    ensure!(
        pin.manifest_sha256 == digest
            && pin
                .objects
                .iter()
                .map(|o| o.index)
                .eq(selected.iter().copied()),
        "cache selection or manifest changed; use a different cache directory"
    );
    for object in &pin.objects {
        let part = &snapshot.files[object.index];
        ensure!(
            object.url == http_url(part)?
                && object.bytes == part.meta.content_length
                && object.rows == part.meta.record_count,
            "invalid pinned inventory"
        );
    }
    let started = Instant::now();
    let done = AtomicUsize::new(0);
    let completed = parallel_map(&pin.objects, options.workers, |object| {
        let result = fetch_part(
            &client,
            cache,
            object,
            options.memory_bytes / options.workers,
        )?;
        let count = done.fetch_add(1, Ordering::Relaxed) + 1;
        eprintln!(
            "stage=fetch parts={count}/{} part={} rows={} payload_bytes={} elapsed_s={:.1}",
            pin.objects.len(),
            object.index,
            result.counts.rows,
            result.fetched_bytes,
            started.elapsed().as_secs_f64()
        );
        Ok(result)
    })?;
    // A moving release must not silently become the new identity of this build.
    let current = manifest(&client)?;
    ensure!(
        format!("{:x}", Sha256::digest(&current)) == digest,
        "source manifest changed during fetch; retained projections are pinned, but full publication requires inspecting the release"
    );
    let mut result = FetchResult {
        projections: vec![],
        release: snapshot.date,
        manifest_sha256: digest,
        inventory_sha256: sha256(&pin_path)?,
        complete_snapshot: selected.len() == snapshot.files.len(),
        parts: completed.len(),
        fetched_bytes: 0,
        counts: RowCounts::default(),
    };
    for completed in completed {
        result
            .projections
            .push(cache.join(format!("part-{:05}.rows", completed.object.index)));
        result.fetched_bytes += completed.fetched_bytes;
        result.counts.rows += completed.counts.rows;
        result.counts.raw_references += completed.counts.raw_references;
        result.counts.self_references += completed.counts.self_references;
        result.counts.repeated_references += completed.counts.repeated_references;
    }
    json(&cache.join("fetch-result.json"), &result)?;
    Ok(result)
}

fn parallel_map<T: Sync, U: Send>(
    items: &[T],
    workers: usize,
    f: impl Fn(&T) -> Result<U> + Sync,
) -> Result<Vec<U>> {
    let next = AtomicUsize::new(0);
    let cancelled = AtomicBool::new(false);
    let output = Mutex::new((0..items.len()).map(|_| None).collect::<Vec<_>>());
    std::thread::scope(|scope| -> Result<()> {
        let handles: Vec<_> = (0..workers.min(items.len()))
            .map(|_| {
                scope.spawn(|| -> Result<()> {
                    loop {
                        if cancelled.load(Ordering::Relaxed) {
                            return Ok(());
                        }
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        let Some(item) = items.get(i) else {
                            return Ok(());
                        };
                        let value =
                            f(item).inspect_err(|_| cancelled.store(true, Ordering::Relaxed))?;
                        output.lock().unwrap()[i] = Some(value);
                    }
                })
            })
            .collect();
        let mut error = None;
        for handle in handles {
            if let Err(e) = handle
                .join()
                .map_err(|_| anyhow::anyhow!("download worker panicked"))
                .and_then(|x| x)
            {
                error.get_or_insert(e);
            }
        }
        if let Some(error) = error {
            return Err(error);
        }
        Ok(())
    })?;
    output
        .into_inner()
        .unwrap()
        .into_iter()
        .map(|value| value.context("worker omitted a result"))
        .collect()
}

fn copy_range(
    client: &Client,
    object: &Object,
    start: u64,
    length: u64,
    output: &mut File,
) -> Result<()> {
    ensure!(
        length > 0
            && start
                .checked_add(length)
                .is_some_and(|end| end <= object.bytes),
        "invalid Parquet byte range"
    );
    let end = start + length - 1;
    let range = format!("bytes={start}-{end}");
    // Retry body failures too; every retry overwrites precisely the same sparse range.
    for attempt in 0..5 {
        let response = request(|| {
            client
                .get(&object.url)
                .header(IF_MATCH, &object.etag)
                .header(RANGE, &range)
        })?;
        ensure!(
            response.status() == StatusCode::PARTIAL_CONTENT,
            "server ignored range request"
        );
        let expected = format!("bytes {start}-{end}/{}", object.bytes);
        ensure!(
            response
                .headers()
                .get(CONTENT_RANGE)
                .context("missing Content-Range")?
                .to_str()?
                == expected,
            "incorrect Content-Range"
        );
        ensure!(
            response
                .headers()
                .get(ETAG)
                .context("range missing ETag")?
                .to_str()?
                == object.etag,
            "range object validator changed"
        );
        ensure!(
            response.content_length() == Some(length),
            "incorrect range Content-Length"
        );
        output.seek(SeekFrom::Start(start))?;
        let result = (|| -> Result<()> {
            let copied = std::io::copy(&mut response.take(length + 1), output)?;
            ensure!(copied == length, "truncated or overlong range response");
            Ok(())
        })();
        match result {
            Ok(()) => return Ok(()),
            Err(error) if attempt == 4 => return Err(error),
            Err(_) => std::thread::sleep(Duration::from_secs(1 << attempt)),
        }
    }
    unreachable!()
}

fn fetch_part(client: &Client, cache: &Path, object: &Object, memory: usize) -> Result<Completed> {
    let path = cache.join(format!("part-{:05}.rows", object.index));
    let marker = cache.join(format!("part-{:05}.json", object.index));
    if marker.exists() {
        let done: Completed = serde_json::from_reader(File::open(&marker)?)?;
        ensure!(
            done.object.etag == object.etag
                && done.object.url == object.url
                && done.object.bytes == object.bytes
                && done.counts.rows == object.rows,
            "cached part identity mismatch"
        );
        ensure!(
            sha256(&path)? == done.projection_sha256,
            "cached projection corrupted: {}",
            path.display()
        );
        return Ok(done);
    }
    require_space(
        cache,
        object
            .bytes
            .checked_mul(2)
            .context("part disk estimate overflow")?,
    )?;
    let temp = tempfile::Builder::new()
        .prefix("download-")
        .tempdir_in(cache)?;
    let parquet_path = temp.path().join("projected.parquet");
    let mut file = File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&parquet_path)?;
    ensure!(object.bytes >= 12, "Parquet too short");
    file.set_len(object.bytes)?;
    file.write_all(b"PAR1")?;
    copy_range(client, object, object.bytes - 8, 8, &mut file)?;
    file.seek(SeekFrom::End(-8))?;
    let mut trailer = [0; 8];
    file.read_exact(&mut trailer)?;
    ensure!(&trailer[4..] == b"PAR1", "invalid Parquet trailer");
    let footer = u32::from_le_bytes(trailer[..4].try_into()?) as u64;
    ensure!(
        footer <= (memory / 16) as u64 && footer + 12 <= object.bytes,
        "Parquet footer exceeds memory limit or file length"
    );
    copy_range(client, object, object.bytes - 8 - footer, footer, &mut file)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file.try_clone()?)?;
    ensure!(
        builder.metadata().file_metadata().num_rows() >= 0
            && builder.metadata().file_metadata().num_rows() as u64 == object.rows,
        "Parquet row count differs from manifest"
    );
    let roots = projection_roots(&builder)?;
    let schema = builder.parquet_schema();
    let mask = ProjectionMask::roots(schema, roots);
    let mut fetched = footer + 8;
    for group in builder.metadata().row_groups() {
        let mut decoded = 0u64;
        let mut compressed = 0u64;
        for (i, column) in group.columns().iter().enumerate() {
            if !mask.leaf_included(i) {
                continue;
            }
            decoded = decoded
                .checked_add(u64::try_from(column.uncompressed_size())?)
                .context("decoded size overflow")?;
            compressed = compressed
                .checked_add(u64::try_from(column.compressed_size())?)
                .context("compressed size overflow")?;
        }
        ensure!(
            decoded
                .checked_add(compressed)
                .context("column size overflow")?
                <= (memory / 4) as u64,
            "projected row group exceeds decode budget; increase memory or reduce workers"
        );
        for (i, column) in group.columns().iter().enumerate() {
            if mask.leaf_included(i) {
                let (offset, length) = column.byte_range();
                ensure!(
                    offset >= 4 && offset + length <= object.bytes - 8 - footer,
                    "column overlaps footer"
                );
                copy_range(client, object, offset, length, &mut file)?;
                fetched += length;
            }
        }
    }
    drop(builder);
    let projection = temp.path().join("projection.rows");
    let counts = project_parquet(&parquet_path, &projection, memory)?;
    ensure!(
        counts.rows == object.rows,
        "decoded row count differs from manifest"
    );
    let done = Completed {
        object: object.clone(),
        projection_sha256: sha256(&projection)?,
        fetched_bytes: fetched,
        counts,
    };
    fs::rename(&projection, &path)?;
    json(&temp.path().join("completed.json"), &done)?;
    fs::rename(temp.path().join("completed.json"), marker)?;
    sync_dir(cache)?;
    Ok(done)
}

fn projection_roots(builder: &ParquetRecordBatchReaderBuilder<File>) -> Result<Vec<usize>> {
    let roots: Vec<usize> = ["id", "referenced_works"]
        .iter()
        .map(|&name| {
            builder
                .schema()
                .index_of(name)
                .with_context(|| format!("missing Parquet column {name}"))
        })
        .collect::<Result<_>>()?;
    let is_string = |kind: &DataType| {
        matches!(
            kind,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    };
    ensure!(
        is_string(builder.schema().field(roots[0]).data_type()),
        "id column must contain strings"
    );
    let references = builder.schema().field(roots[1]).data_type();
    ensure!(
        matches!(references, DataType::List(field) | DataType::LargeList(field) if is_string(field.data_type())),
        "referenced_works must be a list of strings"
    );
    Ok(roots)
}

/// Read a local Parquet part with the same projected decoder as S3 ingestion.
pub fn project_parquet(input: &Path, output: &Path, memory: usize) -> Result<RowCounts> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(input)?)?;
    let roots = projection_roots(&builder)?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), roots);
    for group in builder.metadata().row_groups() {
        let mut size = 0u64;
        for (i, col) in group.columns().iter().enumerate() {
            if mask.leaf_included(i) {
                size = size
                    .checked_add(u64::try_from(col.uncompressed_size())?)
                    .and_then(|s| s.checked_add(u64::try_from(col.compressed_size()).ok()?))
                    .context("column size overflow")?;
            }
        }
        ensure!(
            size <= (memory / 4) as u64,
            "projected row group exceeds decode memory budget"
        );
    }
    let batches = builder
        .with_projection(mask)
        .with_batch_size(1024)
        .build()?;
    let mut writer = RowWriter::create(output)?;
    let mut targets = Vec::new();
    let mut row_number = 0u64;
    for batch in batches {
        let batch = batch?;
        let owners = batch.column_by_name("id").context("missing id column")?;
        let refs = batch
            .column_by_name("referenced_works")
            .context("missing reference column")?;
        for row in 0..batch.num_rows() {
            row_number += 1;
            let owner = string_id(owners.as_ref(), row)
                .with_context(|| format!("{} row {row_number}: owner", input.display()))?;
            targets.clear();
            if !refs.is_null(row) {
                let values = if let Some(list) = refs.as_any().downcast_ref::<ListArray>() {
                    list.value(row)
                } else if let Some(list) = refs.as_any().downcast_ref::<LargeListArray>() {
                    list.value(row)
                } else {
                    bail!("referenced_works must be a list of strings")
                };
                ensure!(
                    values.len() <= MAX_REFERENCES,
                    "too many references in row {row_number}"
                );
                for i in 0..values.len() {
                    targets.push(
                        string_id(values.as_ref(), i)
                            .with_context(|| format!("W{owner} reference {i}"))?,
                    );
                }
            }
            writer.push(owner, &mut targets, true)?;
        }
    }
    writer.finish()
}

fn string_id(array: &dyn Array, row: usize) -> Result<u64> {
    ensure!(!array.is_null(row), "null work ID");
    let text = if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
        a.value(row)
    } else if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
        a.value(row)
    } else if let Some(a) = array.as_any().downcast_ref::<StringViewArray>() {
        a.value(row)
    } else {
        bail!("work ID must be a string")
    };
    parse_work_id(text)
}
