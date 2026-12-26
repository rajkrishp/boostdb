//! The public `Db` handle: write path, read path, flushing, compaction and recovery.
//!
//! A data directory holds numbered files, `NNNNNN.log` (write-ahead logs) and `NNNNNN.sst`
//! (SSTables), and a `MANIFEST` naming the live ones. Every memtable is backed by one log.
//! Flushes and compactions write their new files first, then replace the manifest, then
//! delete the files that made obsolete. A crash before the replacement leaves new files
//! that aren't listed, and a crash after it leaves old ones; either way, open deletes them.
//!
//! Reads work on a [`View`]: the memtables and SSTables that make up the database at one
//! moment. A view never changes. A full memtable, a finished flush and a finished compaction
//! each put a new view in its place, and what only older views refer to goes away with the
//! last reader using them. So reads hold no lock while they read files, and writes hold none
//! that reads need while they write them.
//!
//! When a memtable is full, the write that notices freezes it, starts a new memtable and log,
//! and goes on. One background thread flushes frozen memtables, another merges SSTables.
//!
//! A thread that needs several locks takes them in this order: `writer`, `merging`,
//! `manifest`, the state in `background`, `view`, and those inside a memtable.

use std::fs::{self, File};
use std::ops::{Range, RangeInclusive};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::thread::{self, JoinHandle};

use crate::background::Background;
use crate::bloom::{self, Filter};
use crate::compaction;
use crate::error::{Error, Result};
use crate::manifest::{Manifest, TableMeta};
use crate::memtable::{LATEST, MemTable};
use crate::snapshot::{Iter, Snapshot};
use crate::sstable::{self, SsTable};
use crate::wal::{self, Record, Wal};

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
    /// Up to two memtables of this size are in memory: one being written, one being flushed.
    pub memtable_flush_threshold: usize,
    /// Merge SSTables as they accumulate. With `false`, only [`Db::compact`] merges them.
    pub auto_compaction: bool,
    /// Flush and compact on background threads, so that writes rarely wait for them. If either
    /// fails, the next write returns the error without having been applied, and writes are
    /// refused until the database is reopened. Reads go on.
    ///
    /// With `false`, both happen at the start of the write that made them necessary. That
    /// write can take as long as rewriting the whole database, but what is on disk after a
    /// given series of writes is always the same. If a flush or compaction fails, that write
    /// returns the error without having been applied, and the next one tries again.
    pub background_compaction: bool,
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
            background_compaction: true,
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
    /// Writes that had to wait for a flush or for compactions on a background thread.
    pub write_stalls: u64,
}

/// The counters behind [`Stats`].
#[derive(Default)]
struct Counters {
    sstables_checked: AtomicU64,
    filter_skips: AtomicU64,
    filter_false_positives: AtomicU64,
    blocks_read: Arc<AtomicU64>,
    wal_bytes_written: AtomicU64,
    sstable_bytes_written: AtomicU64,
    flushes: AtomicU64,
    compaction_bytes_written: AtomicU64,
    compactions: AtomicU64,
    write_stalls: AtomicU64,
}

fn add(counter: &AtomicU64, n: u64) {
    counter.fetch_add(n, Ordering::Relaxed);
}

/// A key-value database stored in a directory. Safe to share across threads.
///
/// Dropping it waits for a flush in progress, but abandons compactions and doesn't flush the
/// memtable; the next open recovers its contents from the log and picks up where this left off.
pub struct Db {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
}

/// What the background threads share with the [`Db`] they belong to.
struct Shared {
    path: PathBuf,
    options: Options,
    /// Held for the whole of a write, so that the log and the memtable agree on the order.
    writer: Mutex<Writer>,
    /// Held during a compaction, so that there is one at a time.
    merging: Mutex<()>,
    /// The manifest on disk. Held while replacing it and `view` to match.
    manifest: Mutex<Manifest>,
    /// Only held to look at it or to replace it, never while doing I/O.
    view: RwLock<Arc<View>>,
    background: Background,
    /// The number the next new log or merged SSTable gets.
    next_number: AtomicU64,
    counters: Counters,
    // Holds an exclusive OS lock on the directory for as long as the Db is open.
    _lock: File,
}

struct Writer {
    /// The log of the view's memtable.
    wal: Wal,
    /// The number of `wal`'s file, and of the SSTable its memtable will be flushed to.
    log_number: u64,
    /// The oldest log holding part of the memtable. It is `log_number` unless the database was
    /// opened with several logs to recover.
    oldest_log: u64,
}

/// The database at one moment, except that `memtable` goes on being written to until a newer
/// view freezes it. Whatever is earlier in here is newer.
#[derive(Clone)]
pub(crate) struct View {
    pub memtable: Arc<MemTable>,
    /// A full memtable, until it has been flushed.
    pub frozen: Option<Frozen>,
    /// Newest first, as in the manifest.
    pub tables: Vec<Table>,
}

#[derive(Clone)]
pub(crate) struct Frozen {
    pub memtable: Arc<MemTable>,
    /// Numbers of the logs it came from. The SSTable gets the last one.
    logs: RangeInclusive<u64>,
    /// The first log of the memtable that followed it.
    next_log: u64,
}

/// A live SSTable and its entry in the manifest.
#[derive(Clone)]
pub(crate) struct Table {
    meta: TableMeta,
    pub sst: Arc<SsTable>,
}

impl View {
    fn table_metas(&self) -> Vec<TableMeta> {
        self.tables.iter().map(|t| t.meta).collect()
    }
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
        let counters = Counters::default();
        let mut tables = Vec::new();
        for &meta in &manifest.tables {
            if !files.contains(&(meta.number, Kind::Table)) {
                return Err(missing(Kind::Table, meta.number));
            }
            let table_path = path.join(file_name(meta.number, Kind::Table));
            let sst = Arc::new(SsTable::open(
                &table_path,
                Arc::clone(&counters.blocks_read),
            )?);
            tables.push(Table { meta, sst });
        }
        if existing.is_some() && !files.contains(&(manifest.log_number, Kind::Log)) {
            return Err(missing(Kind::Log, manifest.log_number));
        }

        // There can be several logs: a crash can come before a frozen memtable was flushed.
        // Replay them all in order into one memtable, and carry on with the last.
        let mut logs: Vec<u64> = numbers(Kind::Log)
            .filter(|&n| listed(Kind::Log, n))
            .collect();
        let log_number = logs.pop().unwrap_or(manifest.log_number);
        let log_path = |n| path.join(file_name(n, Kind::Log));
        check_finished_logs(&logs, log_number, log_path)?;
        let memtable = MemTable::new();
        for n in logs {
            let (mut wal, records) = Wal::open(&log_path(n), options.sync_writes)?;
            // As when freezing a memtable: before anything goes into the next log.
            wal.sync()?;
            records.into_iter().for_each(|r| memtable.apply(r));
        }
        let (wal, records) = Wal::open(&log_path(log_number), options.sync_writes)?;
        records.into_iter().for_each(|r| memtable.apply(r));
        sync_dir(&path)?;
        if existing.is_none() {
            manifest.write(&path)?;
        }

        // Left by a crash partway through a flush or a compaction.
        for &(n, kind) in files.iter().filter(|&&(n, kind)| !listed(kind, n)) {
            fs::remove_file(path.join(file_name(n, kind)))?;
        }

        let newest_table = manifest.tables.iter().map(|t| t.number).max();
        let shared = Arc::new(Shared {
            path,
            options,
            writer: Mutex::new(Writer {
                wal,
                log_number,
                oldest_log: manifest.log_number,
            }),
            merging: Mutex::new(()),
            manifest: Mutex::new(manifest),
            view: RwLock::new(Arc::new(View {
                memtable: Arc::new(memtable),
                frozen: None,
                tables,
            })),
            background: Background::default(),
            next_number: AtomicU64::new(log_number.max(newest_table.unwrap_or(0)) + 1),
            counters,
            _lock: lock,
        });
        let mut db = Db {
            shared,
            threads: Vec::new(),
        };
        if db.shared.options.background_compaction {
            db.spawn("boostdb-flush", Shared::flush_in_background)?;
            if db.shared.options.auto_compaction {
                db.spawn("boostdb-compact", Shared::merge_in_background)?;
            }
        }
        Ok(db)
    }

    fn spawn(&mut self, name: &str, body: fn(&Shared)) -> Result<()> {
        let shared = Arc::clone(&self.shared);
        let thread = thread::Builder::new().name(name.to_string());
        self.threads.push(thread.spawn(move || body(&shared))?);
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.shared.path
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        check_key(key)?;
        if value.len() > MAX_VALUE_SIZE {
            return Err(Error::ValueTooLarge(value.len()));
        }
        self.shared.write(Record::Put {
            key: key.to_vec(),
            value: value.to_vec(),
        })
    }

    pub fn delete(&self, key: &[u8]) -> Result<()> {
        check_key(key)?;
        self.shared.write(Record::Delete { key: key.to_vec() })
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_from(&self.shared.view(), LATEST, key)
    }

    /// The value of `key` in `view`, ignoring writes to its memtable after `seq`.
    pub(crate) fn get_from(&self, view: &View, seq: u64, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(value) = view.memtable.get(key, seq) {
            return Ok(value);
        }
        if let Some(frozen) = &view.frozen
            && let Some(value) = frozen.memtable.get(key, LATEST)
        {
            return Ok(value);
        }
        let hash = bloom::hash(key);
        // Counted here and added up once, because threads slow each other down when they
        // update the same counters.
        let (mut checked, mut skips, mut false_positives) = (0, 0, 0);
        let mut search = || {
            for Table { sst, .. } in &view.tables {
                checked += 1;
                if !sst.may_contain(hash) {
                    skips += 1;
                    continue;
                }
                if let Some(value) = sst.get(key)? {
                    return Ok(value);
                }
                false_positives += u64::from(sst.has_filter());
            }
            Ok(None)
        };
        let result = search();
        let counters = &self.shared.counters;
        add(&counters.sstables_checked, checked);
        add(&counters.filter_skips, skips);
        add(&counters.filter_false_positives, false_positives);
        result
    }

    /// Live key-value pairs with keys in `[start, end)`, in key order.
    /// A `None` bound is unbounded. Holds all of them in memory; [`Db::iter`] doesn't.
    pub fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.iter(start, end).collect()
    }

    /// Iterates over the live key-value pairs with keys in `[start, end)`, in key order, as of
    /// now: writes made while iterating don't show, and aren't held up.
    /// A `None` bound is unbounded.
    pub fn iter(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Iter<'_> {
        self.snapshot().iter(start, end)
    }

    /// The database as of now, to read from while writes go on.
    pub fn snapshot(&self) -> Snapshot<'_> {
        Snapshot::new(self, self.shared.view())
    }

    /// Flushes the memtable and merges every SSTable into one, dropping all overwritten
    /// values and tombstones. Compaction also happens on its own as SSTables accumulate;
    /// this is for reclaiming space right away, and rewrites the whole database.
    ///
    /// Other threads can go on writing. What they write meanwhile may not be included.
    pub fn compact(&self) -> Result<()> {
        self.shared.flush_all()?;
        self.shared
            .merge(|tables| (!tables.is_empty()).then_some(0..tables.len()))?;
        self.shared.background.notify(); // writes may have been waiting for a merge
        Ok(())
    }

    /// Blocks until background threads have flushed and compacted all there is to for now.
    /// The memtable isn't flushed unless it was full. There may never be such a moment while
    /// other threads keep writing.
    pub fn wait_for_background_work(&self) -> Result<()> {
        let shared = &self.shared;
        shared.background.check()?;
        if !shared.options.background_compaction {
            return Ok(());
        }
        shared.background.wait_until_idle(|| {
            shared.view().frozen.is_none() && shared.next_automatic_merge().is_none()
        })
    }

    /// Counters of the work done since the database was opened.
    pub fn stats(&self) -> Stats {
        let counters = &self.shared.counters;
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        Stats {
            sstables_checked: get(&counters.sstables_checked),
            filter_skips: get(&counters.filter_skips),
            filter_false_positives: get(&counters.filter_false_positives),
            blocks_read: get(&counters.blocks_read),
            wal_bytes_written: get(&counters.wal_bytes_written),
            sstable_bytes_written: get(&counters.sstable_bytes_written),
            flushes: get(&counters.flushes),
            compaction_bytes_written: get(&counters.compaction_bytes_written),
            compactions: get(&counters.compactions),
            write_stalls: get(&counters.write_stalls),
        }
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        self.shared.background.close();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

impl Shared {
    fn write(&self, record: Record) -> Result<()> {
        let mut writer = self.writer();
        self.background.check()?;
        self.make_room(&mut writer)?;
        let written = writer
            .wal
            .append(&record)
            .inspect_err(|_| self.background.fail(None))?;
        add(&self.counters.wal_bytes_written, written as u64);
        self.view().memtable.apply(record);
        Ok(())
    }

    /// Replaces the memtable if it has outgrown the threshold. With background threads, this
    /// waits if they haven't finished with the previous one or are too far behind; without,
    /// it does the flush and any compactions that have become due.
    fn make_room(&self, writer: &mut Writer) -> Result<()> {
        if !self.options.background_compaction {
            self.flush_frozen()?; // left by an earlier attempt that failed
        }
        if self.view().memtable.read().approximate_size() <= self.options.memtable_flush_threshold {
            return Ok(());
        }
        if self.options.background_compaction {
            if !self.has_room() {
                add(&self.counters.write_stalls, 1);
                self.background.wait_until(|| self.has_room())?;
            }
            return self.freeze(writer);
        }
        self.freeze(writer)?;
        self.flush_frozen()?;
        while self.options.auto_compaction && self.merge(compaction::pick)? {}
        Ok(())
    }

    /// Whether another memtable may be frozen.
    fn has_room(&self) -> bool {
        let view = self.view();
        view.frozen.is_none()
            && !(self.options.auto_compaction && compaction::is_behind(&view.table_metas()))
    }

    /// Sets the memtable aside to be flushed, and starts a new one with a log of its own.
    /// There must be no frozen memtable already. If this fails, nothing has changed.
    fn freeze(&self, writer: &mut Writer) -> Result<()> {
        let next_log = self.next_number.fetch_add(1, Ordering::Relaxed);
        let (wal, _) = Wal::open(
            &self.file_path(next_log, Kind::Log),
            self.options.sync_writes,
        )?;
        if self.options.background_compaction {
            // Writes are about to go to the new log while the old one is still needed. After a
            // power loss, the new one must not be there without all of the old one, which
            // would be a gap in the middle of the history. Nor may it be missing if a write to
            // it is acknowledged as durable.
            writer
                .wal
                .sync()
                .inspect_err(|_| self.background.fail(None))?;
            sync_dir(&self.path)?;
        }
        writer.wal = wal;
        let oldest = std::mem::replace(&mut writer.oldest_log, next_log);
        let newest = std::mem::replace(&mut writer.log_number, next_log);
        self.update_view(|view| {
            view.frozen = Some(Frozen {
                memtable: std::mem::take(&mut view.memtable),
                logs: oldest..=newest,
                next_log,
            });
        });
        self.background.notify();
        Ok(())
    }

    fn flush_in_background(&self) {
        self.background
            .run(|| self.view().frozen.clone(), |frozen| self.flush(&frozen));
    }

    fn merge_in_background(&self) {
        self.background.run(
            || self.next_automatic_merge(),
            // Decided again there, since `compact` may have got to it first.
            |_| self.merge(compaction::pick).map(|_| ()),
        );
    }

    fn next_automatic_merge(&self) -> Option<Range<usize>> {
        if !self.options.auto_compaction {
            return None;
        }
        compaction::pick(&self.view().table_metas())
    }

    /// Flushes everything written so far.
    fn flush_all(&self) -> Result<()> {
        let mut writer = self.writer();
        self.background.check()?;
        self.finish_flush()?;
        if self.view().memtable.read().len() == 0 {
            return Ok(());
        }
        self.freeze(&mut writer)?;
        if !self.options.background_compaction {
            return self.flush_frozen();
        }
        // Later writes needn't wait, and may freeze the next memtable once this one is flushed.
        let next_log = writer.log_number;
        drop(writer);
        self.background.wait_until(|| {
            let view = self.view();
            view.frozen.as_ref().is_none_or(|f| f.next_log != next_log)
        })
    }

    /// Sees to it that there is no frozen memtable.
    fn finish_flush(&self) -> Result<()> {
        if self.options.background_compaction {
            self.background.wait_until(|| self.view().frozen.is_none())
        } else {
            self.flush_frozen()
        }
    }

    /// Flushes the frozen memtable, if there is one, on this thread.
    fn flush_frozen(&self) -> Result<()> {
        let frozen = self.view().frozen.clone();
        frozen.map_or(Ok(()), |frozen| self.flush(&frozen))
    }

    /// Writes the frozen memtable to an SSTable and lets go of it and its logs.
    fn flush(&self, frozen: &Frozen) -> Result<()> {
        let number = *frozen.logs.end();
        let path = self.file_path(number, Kind::Table);
        let entries = frozen.memtable.read();
        // Snapshots that need older versions have the memtable.
        let written = sstable::write(&path, entries.iter(), self.new_filter(entries.len() as u64))?;
        drop(entries);
        let table = self.open_table(number, 0, written.entries)?;

        self.install(
            |manifest| {
                manifest.log_number = frozen.next_log;
                manifest.tables.insert(0, table.meta);
            },
            |view| {
                view.frozen = None;
                view.tables.insert(0, table.clone());
            },
        )?;
        add(&self.counters.sstable_bytes_written, written.bytes);
        add(&self.counters.flushes, 1);
        for log in frozen.logs.clone() {
            // If this fails, the next open deletes it instead.
            let _ = fs::remove_file(self.file_path(log, Kind::Log));
        }
        Ok(())
    }

    /// Merges the SSTables that `pick` chooses, if any, into one that takes their place.
    /// Returns whether there were any. Abandoned if the database is closed meanwhile.
    fn merge(&self, pick: impl Fn(&[TableMeta]) -> Option<Range<usize>>) -> Result<bool> {
        let _merging = self.merging.lock().unwrap_or_else(|e| e.into_inner());
        // Not kept, so as not to hold on to its memtables during the merge.
        let tables = self.view().tables.clone();
        let metas: Vec<TableMeta> = tables.iter().map(|t| t.meta).collect();
        let Some(range) = pick(&metas) else {
            return Ok(false);
        };
        if self.background.has_failed() {
            return Err(Error::WalPoisoned);
        }
        // Flushes can add newer tables meanwhile, but not older ones.
        let drop_tombstones = range.end == tables.len();
        let inputs = &tables[range];
        let number = self.next_number.fetch_add(1, Ordering::Relaxed);
        let path = self.file_path(number, Kind::Table);
        let Some(written) = compaction::merge(
            inputs.iter().map(|t| &*t.sst),
            &path,
            drop_tombstones,
            // Too big if the tables share keys, but how many is only known after the merge.
            self.new_filter(inputs.iter().map(|t| t.meta.entries).sum()),
            self.background.closing(),
        )?
        else {
            return Ok(false);
        };
        let merged = if written.entries > 0 {
            let tier = inputs.iter().map(|t| t.meta.tier).max().unwrap_or(0) + 1;
            Some(self.open_table(number, tier, written.entries)?)
        } else {
            let _ = fs::remove_file(&path); // everything in it was deleted
            None
        };

        // The inputs are still next to each other, but maybe further back than they were.
        let position = |metas: &[TableMeta]| {
            let start = metas.iter().position(|t| *t == inputs[0].meta);
            let start = start.expect("only a merge removes tables, and this is the only one");
            start..start + inputs.len()
        };
        self.install(
            |manifest| {
                let range = position(&manifest.tables);
                let merged = merged.iter().map(|t| t.meta);
                manifest.tables.splice(range, merged);
            },
            |view| {
                let range = position(&view.table_metas());
                view.tables.splice(range, merged.clone());
            },
        )?;
        for table in inputs {
            table.sst.delete_when_unused();
        }
        add(&self.counters.compaction_bytes_written, written.bytes);
        add(&self.counters.compactions, 1);
        Ok(true)
    }

    /// Makes a flush or compaction take effect by changing the manifest, and then the view to
    /// match. The new files it lists must be written, but this makes their directory entries
    /// durable.
    fn install(
        &self,
        change: impl FnOnce(&mut Manifest),
        update: impl FnOnce(&mut View),
    ) -> Result<()> {
        let mut manifest = self.manifest.lock().unwrap_or_else(|e| e.into_inner());
        // A failed replacement leaves it unknown which files the manifest lists.
        if self.background.has_failed() {
            return Err(Error::WalPoisoned);
        }
        let mut changed = manifest.clone();
        change(&mut changed);
        sync_dir(&self.path)?;
        // If this fails, a reopen may see either manifest, and may treat the current log as
        // flushed. Stop accepting writes, which could otherwise be lost; reopening recovers.
        changed
            .write(&self.path)
            .inspect_err(|_| self.background.fail(None))?;
        *manifest = changed;
        self.update_view(update);
        Ok(())
    }

    fn open_table(&self, number: u64, tier: u32, entries: u64) -> Result<Table> {
        let blocks_read = Arc::clone(&self.counters.blocks_read);
        let sst = SsTable::open(&self.file_path(number, Kind::Table), blocks_read)?;
        Ok(Table {
            meta: TableMeta {
                number,
                tier,
                entries,
            },
            sst: Arc::new(sst),
        })
    }

    fn new_filter(&self, keys: u64) -> Option<Filter> {
        Filter::new(keys, self.options.bloom_bits_per_key)
    }

    fn file_path(&self, number: u64, kind: Kind) -> PathBuf {
        self.path.join(file_name(number, kind))
    }

    fn view(&self) -> Arc<View> {
        Arc::clone(&self.view.read().unwrap_or_else(|e| e.into_inner()))
    }

    fn update_view(&self, update: impl FnOnce(&mut View)) {
        let mut current = self.view.write().unwrap_or_else(|e| e.into_inner());
        let mut view = View::clone(&current);
        update(&mut view);
        let old = std::mem::replace(&mut *current, Arc::new(view));
        drop(current);
        drop(old); // may free a memtable, which readers needn't wait for
    }

    fn writer(&self) -> MutexGuard<'_, Writer> {
        // A panic while holding a lock can't leave things half-updated in a way that matters:
        // the log poisons itself on failed writes, the memtable is updated last, and flushes
        // and compactions swap in their new state only after the manifest has it.
        self.writer.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Checks that no log has been cut off if there are writes after it. `finished` are the logs
/// before `current`, oldest first. A log is made durable before anything is written to the
/// next, so this isn't what a crash does, and writes from the middle of the history are gone.
fn check_finished_logs(
    finished: &[u64],
    current: u64,
    path: impl Fn(u64) -> PathBuf,
) -> Result<()> {
    let mut later = current;
    let mut later_writes = false;
    for &log in finished.iter().rev() {
        later_writes |= fs::metadata(path(later))?.len() > 0;
        if later_writes && !wal::is_intact(&path(log))? {
            return Err(Error::Corruption(format!(
                "{}: damaged, but there are later writes",
                path(log).display()
            )));
        }
        later = log;
    }
    Ok(())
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
        let table = SsTable::open(&path.join(file_name(number, Kind::Table)), Arc::default())?;
        let mut entries = 0;
        for entry in table.iter() {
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
    use std::time::Duration;

    use super::*;

    #[test]
    fn writes_wait_only_once_compaction_is_far_behind() {
        let dir = tempfile::tempdir().unwrap();
        let options = Options {
            sync_writes: false,
            memtable_flush_threshold: 0,
            ..Options::default()
        };
        let db = Db::open_with(dir.path(), options).unwrap();
        let tables = || db.shared.view().tables.len();
        let written = AtomicU64::new(0);
        thread::scope(|s| {
            // Holds up the compaction thread, as a long merge would.
            let merging = db.shared.merging.lock().unwrap();
            let writer = s.spawn(|| {
                for i in 0..60u64 {
                    db.put(&i.to_be_bytes(), b"1").unwrap();
                    add(&written, 1);
                }
            });
            while !compaction::is_behind(&db.shared.view().table_metas()) {
                thread::sleep(Duration::from_millis(1));
            }
            let limit = tables();
            assert!(limit > 20, "{limit}");
            thread::sleep(Duration::from_millis(100));
            assert_eq!(tables(), limit);
            assert_eq!(written.load(Ordering::Relaxed), limit as u64 + 1);
            // Reads don't wait.
            assert_eq!(db.scan(None, None).unwrap().len(), limit + 1);
            drop(merging);
            writer.join().unwrap();
        });
        db.wait_for_background_work().unwrap();
        assert!(tables() < 8);
        assert_eq!(db.scan(None, None).unwrap().len(), 60);
    }

    #[test]
    fn a_background_failure_is_reported_by_the_next_write() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        db.put(b"a", b"1").unwrap();
        let reason = Error::Corruption("test".into());
        db.shared.background.fail(Some(reason));
        assert!(matches!(db.put(b"b", b"1"), Err(Error::Corruption(_))));
        assert!(matches!(db.delete(b"a"), Err(Error::WalPoisoned)));
        assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()));
        drop(db);
        let db = Db::open(dir.path()).unwrap();
        assert_eq!(db.scan(None, None).unwrap().len(), 1);
    }

    #[test]
    fn a_write_that_did_not_reach_the_log_is_not_applied() {
        let dir = tempfile::tempdir().unwrap();
        let db = Db::open(dir.path()).unwrap();
        db.put(b"a", b"1").unwrap();
        let log = db.shared.file_path(1, Kind::Log);
        db.shared.writer().wal.break_file(&log);
        assert!(matches!(db.put(b"a", b"2"), Err(Error::Io(_))));
        assert!(matches!(db.put(b"a", b"3"), Err(Error::WalPoisoned)));
        assert_eq!(db.get(b"a").unwrap(), Some(b"1".to_vec()));
    }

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
