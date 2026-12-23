//! The public `Db` handle: write path, read path, flushing, compaction and recovery.
//!
//! A data directory holds numbered files, `NNNNNN.log` (write-ahead logs) and `NNNNNN.sst`
//! (SSTables), and a `MANIFEST` naming the live ones. Every memtable is backed by one log.
//! Flushes and compactions write their new files first, then replace the manifest, then
//! delete the files that made obsolete. A crash before the replacement leaves new files
//! that aren't listed, and a crash after it leaves old ones; either way, open deletes them.

use std::fs::{self, File};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use crate::Entry;
use crate::bloom::{self, Filter};
use crate::compaction;
use crate::error::{Error, Result};
use crate::manifest::{Manifest, TableMeta};
use crate::memtable::MemTable;
use crate::merge::MergeIter;
use crate::sstable::{self, SsTable};
use crate::wal::{Record, Wal};

pub const MAX_KEY_SIZE: usize = 64 * 1024;
pub const MAX_VALUE_SIZE: usize = 64 * 1024 * 1024;

const LOCK_FILE: &str = "LOCK";
/// The log's name before logs were numbered; renamed to `000001.log` on open.
const LEGACY_WAL_FILE: &str = "wal.log";

#[derive(Debug, Clone)]
pub struct Options {
    /// fsync the log after every write. Slower, but a write that returned `Ok`
    /// survives a power loss. With `false`, it survives only a process crash.
    /// (Flushes to SSTables are always fsynced.)
    pub sync_writes: bool,
    /// Flush the memtable to an SSTable once its keys and values exceed this many bytes.
    /// The flush, and any compaction it leads to, happens at the start of the next write, so
    /// if either fails, that write returns `Err` without having been applied.
    pub memtable_flush_threshold: usize,
    /// Merge SSTables as they accumulate. With `false`, only [`Db::compact`] merges them.
    pub auto_compaction: bool,
    /// Size of the bloom filters that let `get` skip SSTables without the key, held in memory.
    /// At the default 10 bits, about 0.8% of the tables that could be skipped are not; more
    /// bits lower that. 0 writes SSTables without filters.
    pub bloom_bits_per_key: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            sync_writes: true,
            memtable_flush_threshold: 4 * 1024 * 1024,
            auto_compaction: true,
            bloom_bits_per_key: 10,
        }
    }
}

/// Counts of the work a [`Db`] has done since it was opened. They measure read and write
/// amplification in units that, unlike timings, come out the same on every machine.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// SSTables that `get` considered, newest first, until one held the key.
    pub sstables_checked: u64,
    /// Of those, the ones skipped because their bloom filter ruled the key out.
    pub filter_skips: u64,
    /// Of those, the ones searched in vain because their bloom filter did not rule the key
    /// out. Doesn't count tables without a filter.
    pub filter_false_positives: u64,
    /// SSTable data blocks read from disk by `get` and `scan` (not by compaction).
    pub blocks_read: u64,
    /// Bytes appended to write-ahead logs.
    pub wal_bytes_written: u64,
    /// Bytes of SSTables written by memtable flushes.
    pub sstable_bytes_written: u64,
    /// Memtable flushes.
    pub flushes: u64,
    /// Bytes of SSTables written by compactions.
    pub compaction_bytes_written: u64,
    /// Compactions: merges of several SSTables into one.
    pub compactions: u64,
}

/// A key-value database stored in a directory. Safe to share across threads.
pub struct Db {
    path: PathBuf,
    options: Options,
    inner: Mutex<Inner>,
    // Holds an exclusive OS lock on the directory for as long as the Db is open.
    _lock: File,
}

struct Inner {
    wal: Wal,
    /// The number of `wal`'s file, and of the SSTable its memtable will be flushed to.
    wal_number: u64,
    /// The oldest log holding part of the memtable. It is `wal_number` unless a crash left an
    /// earlier log beside the current one.
    oldest_log: u64,
    /// The number the next new log or merged SSTable gets.
    next_number: u64,
    memtable: MemTable,
    /// Newest first.
    tables: Vec<Table>,
    /// `blocks_read` here covers only tables that compaction has since removed; each live
    /// table keeps its own count.
    stats: Stats,
}

impl Inner {
    fn table_metas(&self) -> Vec<TableMeta> {
        self.tables.iter().map(|t| t.meta).collect()
    }
}

/// A live SSTable and its entry in the manifest.
struct Table {
    meta: TableMeta,
    sst: SsTable,
}

impl Db {
    pub fn open(path: impl AsRef<Path>) -> Result<Db> {
        Self::open_with(path, Options::default())
    }

    pub fn open_with(path: impl AsRef<Path>, options: Options) -> Result<Db> {
        let path = path.as_ref().to_path_buf();
        fs::create_dir_all(&path)?;

        let lock = File::create(path.join(LOCK_FILE))?;
        lock.try_lock().map_err(|e| match e {
            fs::TryLockError::WouldBlock => Error::Locked,
            fs::TryLockError::Error(e) => Error::Io(e),
        })?;

        let existing = Manifest::read(&path)?;
        let legacy_wal = path.join(LEGACY_WAL_FILE);
        if existing.is_none() && legacy_wal.exists() {
            fs::rename(&legacy_wal, path.join(file_name(1, Kind::Log)))?;
        }

        let mut files = Vec::new();
        for entry in fs::read_dir(&path)? {
            files.extend(entry?.file_name().to_str().and_then(parse_file_name));
        }
        files.sort_unstable_by_key(|&(n, _)| n);
        let numbers = |kind| files.iter().filter(move |f| f.1 == kind).map(|f| f.0);

        let manifest = match &existing {
            Some(manifest) => manifest.clone(),
            None => adopt(&path, numbers(Kind::Table), numbers(Kind::Log))?,
        };
        let listed = |kind, n| match kind {
            Kind::Log => n >= manifest.log_number,
            Kind::Table => manifest.tables.iter().any(|t| t.number == n),
            Kind::TempTable => false,
        };

        // Everything the manifest lists must be there and readable before anything is deleted.
        let missing = |kind, n| {
            let file = path.join(file_name(n, kind));
            Error::Corruption(format!("{}: listed but missing", file.display()))
        };
        let mut tables = Vec::new();
        for &meta in &manifest.tables {
            if !files.contains(&(meta.number, Kind::Table)) {
                return Err(missing(Kind::Table, meta.number));
            }
            let sst = SsTable::open(&path.join(file_name(meta.number, Kind::Table)))?;
            tables.push(Table { meta, sst });
        }
        if existing.is_some() && !files.contains(&(manifest.log_number, Kind::Log)) {
            return Err(missing(Kind::Log, manifest.log_number));
        }

        // A crash during a flush can leave the next log, still empty, beside the current one.
        // Replay them all in order and carry on with the last.
        let mut memtable = MemTable::new();
        let mut current = None;
        for n in numbers(Kind::Log).filter(|&n| listed(Kind::Log, n)) {
            let (wal, records) =
                Wal::open(&path.join(file_name(n, Kind::Log)), options.sync_writes)?;
            for record in records {
                match record {
                    Record::Put { key, value } => memtable.put(key, value),
                    Record::Delete { key } => memtable.delete(key),
                }
            }
            current = Some((wal, n));
        }
        let (wal, wal_number) = match current {
            Some(current) => current,
            None => {
                let n = manifest.log_number;
                let (wal, _) = Wal::open(&path.join(file_name(n, Kind::Log)), options.sync_writes)?;
                (wal, n)
            }
        };
        sync_dir(&path)?;
        if existing.is_none() {
            manifest.write(&path)?;
        }

        // Left by a crash partway through a flush or a compaction.
        for &(n, kind) in files.iter().filter(|&&(n, kind)| !listed(kind, n)) {
            fs::remove_file(path.join(file_name(n, kind)))?;
        }

        let newest_table = manifest.tables.iter().map(|t| t.number).max();
        Ok(Db {
            path,
            options,
            inner: Mutex::new(Inner {
                wal,
                wal_number,
                oldest_log: manifest.log_number,
                next_number: wal_number.max(newest_table.unwrap_or(0)) + 1,
                memtable,
                tables,
                stats: Stats::default(),
            }),
            _lock: lock,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        check_key(key)?;
        if value.len() > MAX_VALUE_SIZE {
            return Err(Error::ValueTooLarge(value.len()));
        }
        let mut inner = self.lock();
        self.make_room(&mut inner)?;
        let written = inner.wal.append(&Record::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        })?;
        inner.stats.wal_bytes_written += written as u64;
        inner.memtable.put(key.to_vec(), value.to_vec());
        Ok(())
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        check_key(key)?;
        let mut inner = self.lock();
        self.make_room(&mut inner)?;
        let written = inner.wal.append(&Record::Delete { key: key.to_vec() })?;
        inner.stats.wal_bytes_written += written as u64;
        inner.memtable.delete(key.to_vec());
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut guard = self.lock();
        if let Some(value) = guard.memtable.get(key) {
            return Ok(value.map(<[u8]>::to_vec));
        }
        let inner = &mut *guard;
        let hash = bloom::hash(key);
        for table in &inner.tables {
            inner.stats.sstables_checked += 1;
            if !table.sst.may_contain(hash) {
                inner.stats.filter_skips += 1;
                continue;
            }
            if let Some(value) = table.sst.get(key)? {
                return Ok(value);
            }
            inner.stats.filter_false_positives += u64::from(table.sst.has_filter());
        }
        Ok(None)
    }

    /// Live key-value pairs with keys in `[start, end)`, in key order.
    /// A `None` bound is unbounded.
    pub fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let inner = self.lock();
        let mut sources: Vec<Box<dyn Iterator<Item = Result<Entry>> + '_>> =
            Vec::with_capacity(1 + inner.tables.len());
        sources.push(Box::new(
            inner
                .memtable
                .range(start, end)
                .map(|(k, v)| Ok((k.to_vec(), v.map(<[u8]>::to_vec)))),
        ));
        for table in &inner.tables {
            sources.push(Box::new(table.sst.range(start, end)));
        }
        MergeIter::new(sources)
            .filter_map(|entry| match entry {
                Ok((key, Some(value))) => Some(Ok((key, value))),
                Ok((_, None)) => None,
                Err(e) => Some(Err(e)),
            })
            .collect()
    }

    /// Flushes the memtable and merges every SSTable into one, dropping all overwritten
    /// values and tombstones. Compaction also happens on its own as SSTables accumulate;
    /// this is for reclaiming space right away, and rewrites the whole database.
    pub fn compact(&self) -> Result<()> {
        let mut inner = self.lock();
        if inner.memtable.range(None, None).next().is_some() {
            self.flush(&mut inner)?;
        }
        if inner.tables.is_empty() {
            return Ok(());
        }
        let all = 0..inner.tables.len();
        self.merge_tables(&mut inner, all)
    }

    /// Counters of the work done since the database was opened.
    pub fn stats(&self) -> Stats {
        let inner = self.lock();
        Stats {
            blocks_read: inner.stats.blocks_read + blocks_read(&inner.tables),
            ..inner.stats
        }
    }

    /// Flushes the memtable if it has outgrown the threshold, then runs any compactions that
    /// have become due.
    fn make_room(&self, inner: &mut Inner) -> Result<()> {
        if inner.memtable.approximate_size() <= self.options.memtable_flush_threshold {
            return Ok(());
        }
        self.flush(inner)?;
        while self.options.auto_compaction
            && let Some(range) = compaction::pick(&inner.table_metas())
        {
            self.merge_tables(inner, range)?;
        }
        Ok(())
    }

    /// Writes the memtable to an SSTable, then switches to a fresh log and memtable.
    fn flush(&self, inner: &mut Inner) -> Result<()> {
        let number = inner.wal_number;
        let table_path = self.file_path(number, Kind::Table);
        let written = sstable::write(
            &table_path,
            inner.memtable.range(None, None),
            self.new_filter(inner.memtable.len() as u64),
        )?;
        let table = Table {
            meta: TableMeta {
                number,
                tier: 0,
                entries: written.entries,
            },
            sst: SsTable::open(&table_path)?,
        };
        let new_number = inner.next_number;
        let (wal, _) = Wal::open(
            &self.file_path(new_number, Kind::Log),
            self.options.sync_writes,
        )?;

        let mut metas = inner.table_metas();
        metas.insert(0, table.meta);
        self.commit(inner, new_number, metas)?;

        inner.next_number += 1;
        inner.tables.insert(0, table);
        inner.wal = wal;
        inner.wal_number = new_number;
        let flushed_logs = std::mem::replace(&mut inner.oldest_log, new_number)..=number;
        inner.memtable = MemTable::new();
        inner.stats.sstable_bytes_written += written.bytes;
        inner.stats.flushes += 1;
        for log in flushed_logs {
            // If this fails, the next open deletes it instead.
            let _ = fs::remove_file(self.file_path(log, Kind::Log));
        }
        Ok(())
    }

    /// Merges the tables at `range` into one that takes their place.
    fn merge_tables(&self, inner: &mut Inner, range: Range<usize>) -> Result<()> {
        // A failed commit leaves it unknown which files the manifest lists.
        if inner.wal.is_poisoned() {
            return Err(Error::WalPoisoned);
        }
        let inputs = &inner.tables[range.clone()];
        // Taken before the merge reads them, so that only `get` and `scan` are counted.
        let inputs_blocks_read = blocks_read(inputs);
        let number = inner.next_number;
        let path = self.file_path(number, Kind::Table);
        let written = compaction::merge(
            inputs.iter().map(|t| &t.sst),
            &path,
            range.end == inner.tables.len(),
            // Too big if the tables share keys, but how many is only known after the merge.
            self.new_filter(inputs.iter().map(|t| t.meta.entries).sum()),
        )?;
        let merged = if written.entries > 0 {
            Some(Table {
                meta: TableMeta {
                    number,
                    tier: inputs.iter().map(|t| t.meta.tier).max().unwrap_or(0) + 1,
                    entries: written.entries,
                },
                sst: SsTable::open(&path)?,
            })
        } else {
            let _ = fs::remove_file(&path); // everything in it was deleted
            None
        };

        let mut metas = inner.table_metas();
        metas.splice(range.clone(), merged.iter().map(|t| t.meta));
        self.commit(inner, inner.oldest_log, metas)?;

        inner.next_number += 1;
        inner.stats.blocks_read += inputs_blocks_read;
        inner.stats.compaction_bytes_written += written.bytes;
        inner.stats.compactions += 1;
        let replaced: Vec<Table> = inner.tables.splice(range, merged).collect();
        for Table { meta, sst } in replaced {
            drop(sst); // Windows can't delete an open file
            // If this fails, the next open deletes it instead.
            let _ = fs::remove_file(self.file_path(meta.number, Kind::Table));
        }
        Ok(())
    }

    /// Makes a flush or compaction take effect by replacing the manifest. The new files it
    /// lists must be written, but this makes their directory entries durable.
    fn commit(&self, inner: &mut Inner, log_number: u64, tables: Vec<TableMeta>) -> Result<()> {
        if inner.wal.is_poisoned() {
            return Err(Error::WalPoisoned);
        }
        sync_dir(&self.path)?;
        // If this fails, a reopen may see either manifest, and may treat the current log as
        // flushed. Stop accepting writes, which could otherwise be lost; reopening recovers.
        Manifest { log_number, tables }
            .write(&self.path)
            .inspect_err(|_| inner.wal.poison())
    }

    fn new_filter(&self, keys: u64) -> Option<Filter> {
        Filter::new(keys, self.options.bloom_bits_per_key)
    }

    fn file_path(&self, number: u64, kind: Kind) -> PathBuf {
        self.path.join(file_name(number, kind))
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // A panic while holding the lock can't leave Inner half-updated in a way that
        // matters: the WAL poisons itself on failed writes, the memtable is updated last, and
        // flushes and compactions swap in their new state only after the manifest has it.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// A manifest for a directory from before manifests, when each flushed memtable's SSTable
/// had its log's number: a higher number was newer, and logs up to the newest table's had
/// been flushed. Also covers a new, empty directory. Numbers must be in increasing order.
fn adopt(
    path: &Path,
    tables: impl DoubleEndedIterator<Item = u64>,
    mut logs: impl Iterator<Item = u64>,
) -> Result<Manifest> {
    let mut metas = Vec::new();
    for number in tables.rev() {
        let table = SsTable::open(&path.join(file_name(number, Kind::Table)))?;
        let mut entries = 0;
        for entry in table.range(None, None) {
            entry?;
            entries += 1;
        }
        metas.push(TableMeta {
            number,
            tier: 0,
            entries,
        });
    }
    let flushed = metas.first().map_or(0, |t| t.number);
    Ok(Manifest {
        log_number: logs.find(|&n| n > flushed).unwrap_or(flushed + 1),
        tables: metas,
    })
}

fn blocks_read(tables: &[Table]) -> u64 {
    tables.iter().map(|t| t.sst.blocks_read()).sum()
}

fn check_key(key: &[u8]) -> Result<()> {
    if key.len() > MAX_KEY_SIZE {
        return Err(Error::KeyTooLarge(key.len()));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Log,
    Table,
    /// An unfinished SSTable, from before manifests made a temporary name unnecessary.
    TempTable,
}

impl Kind {
    fn extension(self) -> &'static str {
        match self {
            Kind::Log => "log",
            Kind::Table => "sst",
            Kind::TempTable => "sst.tmp",
        }
    }
}

fn file_name(number: u64, kind: Kind) -> String {
    format!("{number:06}.{}", kind.extension())
}

fn parse_file_name(name: &str) -> Option<(u64, Kind)> {
    let (number, extension) = name.split_once('.')?;
    if number.is_empty() || !number.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let kind = [Kind::Log, Kind::Table, Kind::TempTable]
        .into_iter()
        .find(|k| k.extension() == extension)?;
    Some((number.parse().ok()?, kind))
}

/// Makes renames, creations and deletions of files in `dir` durable.
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    // Windows can't open a directory as a file, and NTFS journals metadata anyway.
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names_roundtrip() {
        for kind in [Kind::Log, Kind::Table, Kind::TempTable] {
            for n in [1, 42, 999_999, 1_000_000] {
                assert_eq!(parse_file_name(&file_name(n, kind)), Some((n, kind)));
            }
        }
        for other in ["LOCK", "wal.log", ".log", "12a.sst", "000001.txt", "000001"] {
            assert_eq!(parse_file_name(other), None, "{other}");
        }
    }
}
