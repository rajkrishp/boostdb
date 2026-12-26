//! In-memory sorted table holding the most recent writes.
//!
//! Deletes are stored as tombstones (`None`) rather than removing the key, so that once
//! the memtable is flushed to disk the delete can shadow older on-disk values.
//!
//! Every write gets a sequence number, counting up from 1 in each memtable. A snapshot is the
//! number of the last write it may see, and reads as of a snapshot ignore later writes.
//! Overwriting a key keeps the old version only if a registered snapshot still sees it, so
//! without snapshots there is one version per key. The numbers never reach the disk: a
//! snapshot holds on to its memtable, and older data is in files that don't change.
//!
//! A memtable is shared by the threads that use it. Its lock is held to write one entry, to
//! look one up, or to copy a few of them for an iterator, never while reading or writing files.
//! (The exception is a flush, which only happens once there are no more writes to block.)

use std::collections::BTreeMap;
use std::collections::btree_map;
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard};

use crate::Entry;
use crate::error::Result;
use crate::wal::Record;

/// Sees every write, including ones still to come.
pub const LATEST: u64 = u64::MAX;

/// An iterator passes at most this many entries each time it takes the lock, and stops
/// earlier once it has copied this many bytes.
const CHUNK_ENTRIES: usize = 128;
const CHUNK_BYTES: usize = 64 * 1024;

#[derive(Default)]
pub struct MemTable {
    entries: RwLock<Entries>,
    /// The sequence numbers of the live snapshots, and how many have each. Only locked
    /// while holding `entries` or on its own, never before it.
    snapshots: Mutex<BTreeMap<u64, usize>>,
}

/// The contents of a [`MemTable`], locked for reading.
#[derive(Default)]
pub struct Entries {
    map: BTreeMap<Vec<u8>, Versions>,
    /// The sequence number of the last write.
    last_seq: u64,
    approximate_size: usize,
}

struct Versions {
    newest: Version,
    /// Overwritten versions that a snapshot still needs, newest first. Usually empty.
    older: Vec<Version>,
}

struct Version {
    seq: u64,
    value: Option<Vec<u8>>,
}

impl Version {
    fn size(&self) -> usize {
        self.value.as_ref().map_or(0, Vec::len)
    }
}

impl Versions {
    /// The newest version a snapshot at `seq` sees.
    fn at(&self, seq: u64) -> Option<&Version> {
        std::iter::once(&self.newest)
            .chain(&self.older)
            .find(|v| v.seq <= seq)
    }
}

impl MemTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies a write that is in the log.
    pub fn apply(&self, record: Record) {
        match record {
            Record::Put { key, value } => self.insert(key, Some(value)),
            Record::Delete { key } => self.insert(key, None),
        }
    }

    fn insert(&self, key: Vec<u8>, value: Option<Vec<u8>>) {
        let mut guard = self.entries.write().unwrap_or_else(|e| e.into_inner());
        let entries = &mut *guard;
        entries.last_seq += 1;
        let newest = Version {
            seq: entries.last_seq,
            value,
        };
        entries.approximate_size += newest.size();
        match entries.map.entry(key) {
            btree_map::Entry::Vacant(entry) => {
                entries.approximate_size += entry.key().len();
                entry.insert(Versions {
                    newest,
                    older: Vec::new(),
                });
            }
            btree_map::Entry::Occupied(mut entry) => {
                let versions = entry.get_mut();
                let mut next_seq = newest.seq;
                let overwritten = std::mem::replace(&mut versions.newest, newest);
                // `snapshot` can't register one between this look at them and the end of this
                // write, because it waits for the lock on `entries`.
                let snapshots = self.snapshots();
                let mut keep = |version: &Version| {
                    let needed = snapshots.range(version.seq..next_seq).next().is_some();
                    next_seq = version.seq;
                    if !needed {
                        entries.approximate_size -= version.size();
                    }
                    needed
                };
                let keep_overwritten = keep(&overwritten);
                versions.older.retain(keep);
                if keep_overwritten {
                    versions.older.insert(0, overwritten);
                }
            }
        }
    }

    /// The value as of `seq`: `None` if the key had not been written here, `Some(None)` if
    /// it was deleted, `Some(Some(value))` if it was live.
    pub fn get(&self, key: &[u8], seq: u64) -> Option<Option<Vec<u8>>> {
        let entries = self.read();
        let version = entries.map.get(key)?.at(seq)?;
        Some(version.value.clone())
    }

    /// Entries (including tombstones) as of `seq` with keys in `[start, end)`, in key order.
    /// A missing bound is unbounded. `seq` must be [`LATEST`] with no more writes to come,
    /// or a registered snapshot.
    pub fn iter(self: &Arc<Self>, start: Option<&[u8]>, end: Option<&[u8]>, seq: u64) -> Iter {
        Iter {
            table: Arc::clone(self),
            seq,
            chunk: Vec::new().into_iter(),
            next: Some(start.map_or(Bound::Unbounded, |s| Bound::Included(s.to_vec()))),
            end: end.map(<[u8]>::to_vec),
        }
    }

    pub fn read(&self) -> RwLockReadGuard<'_, Entries> {
        // Nothing in this module panics halfway through a change.
        self.entries.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Registers a snapshot of the current contents and returns its sequence number.
    /// Versions it needs are kept until it is passed to [`release`](Self::release).
    pub fn snapshot(&self) -> u64 {
        let entries = self.read();
        *self.snapshots().entry(entries.last_seq).or_default() += 1;
        entries.last_seq
    }

    /// Ends a snapshot. Versions kept for it are dropped when their key is next written, or
    /// with the memtable.
    pub fn release(&self, seq: u64) {
        if let btree_map::Entry::Occupied(mut count) = self.snapshots().entry(seq) {
            *count.get_mut() -= 1;
            if *count.get() == 0 {
                count.remove();
            }
        }
    }

    fn snapshots(&self) -> MutexGuard<'_, BTreeMap<u64, usize>> {
        self.snapshots.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Entries {
    /// Keys in the table, counting tombstones.
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Bytes of keys and values held; decides when to flush to an SSTable.
    pub fn approximate_size(&self) -> usize {
        self.approximate_size
    }

    /// The newest version of every entry, in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], Option<&[u8]>)> {
        self.map
            .iter()
            .map(|(k, v)| (k.as_slice(), v.newest.value.as_deref()))
    }
}

/// Iterator returned by [`MemTable::iter`]. Doesn't hold the lock between chunks.
pub struct Iter {
    table: Arc<MemTable>,
    seq: u64,
    chunk: std::vec::IntoIter<Entry>,
    /// Where the next chunk starts, or `None` if there are no more.
    next: Option<Bound<Vec<u8>>>,
    end: Option<Vec<u8>>,
}

impl Iter {
    fn read_chunk(&mut self, start: Bound<Vec<u8>>) {
        let start = start.as_ref().map(Vec::as_slice);
        let end = self.end.as_deref();
        // BTreeMap::range panics on some empty or inverted ranges, so skip those.
        if let (Bound::Included(s) | Bound::Excluded(s), Some(e)) = (start, end)
            && s >= e
        {
            return;
        }
        let entries = self.table.read();
        let bounds = (start, end.map_or(Bound::Unbounded, Bound::Excluded));
        let mut chunk = Vec::new();
        let mut bytes = 0;
        for (passed, (key, versions)) in entries.map.range::<[u8], _>(bounds).enumerate() {
            if let Some(version) = versions.at(self.seq) {
                bytes += key.len() + version.size();
                chunk.push((key.clone(), version.value.clone()));
            }
            if passed + 1 == CHUNK_ENTRIES || bytes >= CHUNK_BYTES {
                self.next = Some(Bound::Excluded(key.clone()));
                break;
            }
        }
        self.chunk = chunk.into_iter();
    }
}

impl Iterator for Iter {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Result<Entry>> {
        loop {
            if let Some(entry) = self.chunk.next() {
                return Some(Ok(entry));
            }
            let start = self.next.take()?;
            self.read_chunk(start);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(m: &MemTable, key: &str, value: &str) {
        m.insert(key.into(), Some(value.into()));
    }

    fn delete(m: &MemTable, key: &str) {
        m.insert(key.into(), None);
    }

    fn value(v: &str) -> Option<Option<Vec<u8>>> {
        Some(Some(v.into()))
    }

    /// Versions of `key` held, counting the newest.
    fn versions(m: &MemTable, key: &str) -> usize {
        1 + m.read().map[key.as_bytes()].older.len()
    }

    fn keys(m: &Arc<MemTable>, start: Option<&str>, end: Option<&str>, seq: u64) -> Vec<String> {
        m.iter(start.map(str::as_bytes), end.map(str::as_bytes), seq)
            .map(|entry| String::from_utf8(entry.unwrap().0).unwrap())
            .collect()
    }

    #[test]
    fn put_get_delete() {
        let m = MemTable::new();
        assert_eq!(m.get(b"a", LATEST), None);
        put(&m, "a", "1");
        assert_eq!(m.get(b"a", LATEST), value("1"));
        delete(&m, "a");
        assert_eq!(m.get(b"a", LATEST), Some(None));
        assert_eq!(m.read().len(), 1);
    }

    #[test]
    fn tracks_size() {
        let m = MemTable::new();
        let size = || m.read().approximate_size();
        put(&m, "ab", "123");
        assert_eq!(size(), 5);
        put(&m, "ab", "1");
        assert_eq!(size(), 3);
        delete(&m, "ab");
        assert_eq!(size(), 2);

        // Versions kept for a snapshot count too.
        put(&m, "ab", "1234");
        let snapshot = m.snapshot();
        put(&m, "ab", "12");
        assert_eq!(size(), 2 + 4 + 2);
        m.release(snapshot);
        put(&m, "ab", "1");
        assert_eq!(size(), 3);
    }

    #[test]
    fn snapshots_see_the_past() {
        let m = Arc::new(MemTable::new());
        let empty = m.snapshot();
        put(&m, "a", "1");
        put(&m, "b", "1");
        let first = m.snapshot();
        put(&m, "a", "2");
        delete(&m, "b");
        put(&m, "c", "2");
        let second = m.snapshot();
        put(&m, "a", "3");
        put(&m, "b", "3");

        assert_eq!(m.get(b"a", empty), None);
        assert_eq!(keys(&m, None, None, empty), [""; 0]);
        assert_eq!(m.get(b"a", first), value("1"));
        assert_eq!(m.get(b"b", first), value("1"));
        assert_eq!(m.get(b"c", first), None);
        assert_eq!(keys(&m, None, None, first), ["a", "b"]);
        assert_eq!(m.get(b"a", second), value("2"));
        assert_eq!(m.get(b"b", second), Some(None));
        assert_eq!(keys(&m, None, None, second), ["a", "b", "c"]);
        assert_eq!(m.get(b"a", LATEST), value("3"));
        assert_eq!(m.get(b"b", LATEST), value("3"));
    }

    #[test]
    fn keeps_only_the_versions_snapshots_need() {
        let m = MemTable::new();
        let write = |n: usize| (0..n).for_each(|i| put(&m, "k", &i.to_string()));
        write(10);
        assert_eq!(versions(&m, "k"), 1);

        let (a, same_as_a) = (m.snapshot(), m.snapshot());
        write(10);
        assert_eq!(versions(&m, "k"), 2);
        let b = m.snapshot();
        write(10);
        assert_eq!(versions(&m, "k"), 3);

        m.release(a);
        write(1);
        assert_eq!(versions(&m, "k"), 3); // the other snapshot there still needs it
        m.release(same_as_a);
        write(1);
        assert_eq!(versions(&m, "k"), 2);
        assert_eq!(m.get(b"k", b), value("9"));
        m.release(b);
        write(1);
        assert_eq!(versions(&m, "k"), 1);
    }

    #[test]
    fn range_is_half_open_and_handles_inverted_bounds() {
        let m = Arc::new(MemTable::new());
        for k in ["a", "b", "c", "d"] {
            put(&m, k, k);
        }
        let keys = |start, end| keys(&m, start, end, LATEST);
        assert_eq!(keys(Some("b"), Some("d")), ["b", "c"]);
        assert_eq!(keys(None, Some("b")), ["a"]);
        assert_eq!(keys(Some("c"), None), ["c", "d"]);
        assert!(keys(Some("c"), Some("c")).is_empty());
        assert!(keys(Some("d"), Some("a")).is_empty());
    }

    #[test]
    fn iterates_across_chunks_while_being_written() {
        let m = Arc::new(MemTable::new());
        let key = |i: usize| format!("{i:05}");
        let count = 5 * CHUNK_ENTRIES;
        (0..count).for_each(|i| put(&m, &key(2 * i), "old"));
        put(&m, &key(4), &"x".repeat(2 * CHUNK_BYTES)); // more than a chunk by itself

        // Ends exactly on, just before and just after the end of a chunk.
        for len in [CHUNK_ENTRIES - 1, CHUNK_ENTRIES, CHUNK_ENTRIES + 1] {
            let end = key(2 * (len + 10));
            assert_eq!(keys(&m, Some(&key(20)), Some(&end), LATEST).len(), len);
        }

        let snapshot = m.snapshot();
        for (i, entry) in m.iter(None, None, snapshot).enumerate() {
            let (k, v) = entry.unwrap();
            assert_eq!(k, key(2 * i).as_bytes());
            assert!(i == 2 || v == Some(b"old".to_vec()));
            // Ahead of the iterator: a new key, an overwrite and a delete.
            put(&m, &key(2 * i + 1), "new");
            put(&m, &key(2 * (i + 1)), "new");
            delete(&m, &key(2 * (i + 2)));
        }
        assert_eq!(keys(&m, None, None, snapshot).len(), count);
        assert!(m.read().len() >= 2 * count);
    }
}
