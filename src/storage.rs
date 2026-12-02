use anyhow::{Context, Result, ensure};
use memmap2::Mmap;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{BufReader, BufWriter, Read, Write},
    path::Path,
};

pub(crate) const IO_BUFFER: usize = 64 * 1024;

pub(crate) fn reader(path: &Path) -> Result<BufReader<File>> {
    Ok(BufReader::with_capacity(IO_BUFFER, File::open(path)?))
}

pub(crate) fn writer(path: &Path) -> Result<BufWriter<File>> {
    Ok(BufWriter::with_capacity(IO_BUFFER, File::create(path)?))
}

pub(crate) fn finish(mut writer: BufWriter<File>) -> Result<()> {
    writer.flush()?;
    writer.get_ref().sync_all()?;
    Ok(())
}

pub(crate) fn json(path: &Path, value: &impl Serialize) -> Result<()> {
    let mut output = writer(path)?;
    serde_json::to_writer_pretty(&mut output, value)?;
    output.write_all(b"\n")?;
    finish(output)
}

pub(crate) fn sha256(path: &Path) -> Result<String> {
    let mut input = reader(path)?;
    let mut hash = Sha256::new();
    let mut buffer = [0; IO_BUFFER];
    loop {
        let n = input.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

/// A mapping of immutable primitive arrays. Empty files have no mapping.
pub(crate) struct Array<T> {
    map: Option<Mmap>,
    marker: std::marker::PhantomData<T>,
}

impl<T: bytemuck::Pod> Array<T> {
    pub(crate) fn open(path: &Path, length: u64) -> Result<Self> {
        ensure!(
            cfg!(target_endian = "little"),
            "little-endian host required"
        );
        ensure!(usize::BITS == 64, "64-bit process required");
        let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
        let bytes = length
            .checked_mul(size_of::<T>() as u64)
            .context("array size overflow")?;
        ensure!(
            file.metadata()?.len() == bytes,
            "wrong length: {}",
            path.display()
        );
        let map = if bytes == 0 {
            None
        } else {
            // SAFETY: the file is opened read-only and this library never modifies a
            // published generation. Callers must preserve that immutability; see Graph.
            Some(unsafe { Mmap::map(&file)? })
        };
        if let Some(map) = &map {
            bytemuck::try_cast_slice::<u8, T>(map)
                .map_err(|e| anyhow::anyhow!("invalid array: {e}"))?;
        }
        Ok(Self {
            map,
            marker: std::marker::PhantomData,
        })
    }

    pub(crate) fn as_slice(&self) -> &[T] {
        self.map
            .as_ref()
            .map_or(&[], |map| bytemuck::cast_slice(map))
    }
}

pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)?.sync_all()?;
    Ok(())
}

/// Leave headroom for the filesystem and concurrent application activity. This
/// is a preflight, not a reservation: ordinary I/O errors still propagate.
pub(crate) fn require_space(path: &Path, additional: u64) -> Result<()> {
    let available = fs2::available_space(path)?;
    let needed = additional
        .checked_add(64 * 1024 * 1024)
        .context("disk estimate overflow")?;
    ensure!(
        available >= needed,
        "insufficient space at {}: need at least {needed} additional bytes, have {available}; completed generations and projections remain intact",
        path.display()
    );
    Ok(())
}

pub(crate) fn remove(path: &Path) -> Result<()> {
    fs::remove_file(path).with_context(|| format!("remove scratch {}", path.display()))
}
