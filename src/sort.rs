//! Bounded external sort of fixed-width integer records. Fan-in bounds open files
//! and read buffers independently of the number of input runs.
use crate::storage::{finish, reader, remove, require_space, writer};
use anyhow::{Result, ensure};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    io::{Read, Write},
    path::{Path, PathBuf},
};

pub(crate) fn read_record<const N: usize>(input: &mut impl Read) -> Result<Option<[u64; N]>> {
    let mut bytes = [0; 8];
    if input.read(&mut bytes[..1])? == 0 {
        return Ok(None);
    }
    input.read_exact(&mut bytes[1..])?;
    let mut record = [0; N];
    record[0] = u64::from_le_bytes(bytes);
    for word in &mut record[1..] {
        input.read_exact(&mut bytes)?;
        *word = u64::from_le_bytes(bytes);
    }
    Ok(Some(record))
}

pub(crate) fn write_record<const N: usize>(
    output: &mut impl Write,
    record: [u64; N],
) -> Result<()> {
    for word in record {
        output.write_all(&word.to_le_bytes())?;
    }
    Ok(())
}

pub(crate) struct Sorter<const N: usize> {
    directory: PathBuf,
    records: Vec<[u64; N]>,
    limit: usize,
    runs: Vec<PathBuf>,
    next: usize,
}

impl<const N: usize> Sorter<N> {
    pub(crate) fn new(directory: &Path, memory: usize) -> Result<Self> {
        std::fs::create_dir_all(directory)?;
        let limit = memory / size_of::<[u64; N]>();
        ensure!(limit > 0 && N > 0, "sort buffer too small");
        Ok(Self {
            directory: directory.into(),
            records: Vec::with_capacity(limit),
            limit,
            runs: vec![],
            next: 0,
        })
    }

    pub(crate) fn push(&mut self, record: [u64; N]) -> Result<()> {
        self.records.push(record);
        if self.records.len() == self.limit {
            self.flush()?;
        }
        Ok(())
    }

    fn path(&mut self) -> PathBuf {
        let path = self.directory.join(format!("{:08}.run", self.next));
        self.next += 1;
        path
    }

    fn flush(&mut self) -> Result<()> {
        if self.records.is_empty() {
            return Ok(());
        }
        self.records.sort_unstable();
        self.records.dedup();
        let path = self.path();
        require_space(
            &self.directory,
            std::mem::size_of_val(self.records.as_slice()) as u64,
        )?;
        let mut output = writer(&path)?;
        for record in &self.records {
            write_record(&mut output, *record)?;
        }
        finish(output)?;
        self.runs.push(path);
        self.records.clear();
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<PathBuf> {
        self.flush()?;
        drop(std::mem::take(&mut self.records));
        if self.runs.is_empty() {
            let path = self.path();
            finish(writer(&path)?)?;
            return Ok(path);
        }
        while self.runs.len() > 1 {
            let previous = std::mem::take(&mut self.runs);
            for group in previous.chunks(32) {
                if group.len() == 1 {
                    self.runs.push(group[0].clone());
                    continue;
                }
                let path = self.path();
                let bytes = group.iter().try_fold(0u64, |total, path| -> Result<u64> {
                    total
                        .checked_add(std::fs::metadata(path)?.len())
                        .ok_or_else(|| anyhow::anyhow!("merge size overflow"))
                })?;
                require_space(&self.directory, bytes)?;
                merge::<N>(group, &path)?;
                for consumed in group {
                    remove(consumed)?;
                }
                self.runs.push(path);
            }
        }
        Ok(self.runs.pop().unwrap())
    }
}

fn merge<const N: usize>(paths: &[PathBuf], output: &Path) -> Result<()> {
    let mut inputs = paths
        .iter()
        .map(|p| reader(p))
        .collect::<Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::new();
    for (index, input) in inputs.iter_mut().enumerate() {
        if let Some(record) = read_record::<N>(input)? {
            heap.push(Reverse((record, index)));
        }
    }
    let mut output = writer(output)?;
    let mut previous = None;
    while let Some(Reverse((record, index))) = heap.pop() {
        if previous != Some(record) {
            write_record(&mut output, record)?;
            previous = Some(record);
        }
        if let Some(next) = read_record::<N>(&mut inputs[index])? {
            heap.push(Reverse((next, index)));
        }
    }
    finish(output)
}
