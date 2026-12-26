//! Consistent reads: snapshots, and iterators over them.

use std::sync::Arc;

use crate::Entry;
use crate::db::{Db, View};
use crate::error::Result;
use crate::memtable::{self, LATEST};
use crate::merge::MergeIter;
use crate::sstable::{self, SsTable};

/// The database as it was when [`Db::snapshot`] was called. Later writes don't show.
///
/// Taking one is cheap and doesn't block writes. While it (or an iterator from it) exists,
/// the data it can see is kept: the memtable of the time in memory, and SSTables that
/// compaction has since replaced on disk.
pub struct Snapshot<'db> {
    db: &'db Db,
    pinned: Arc<Pinned>,
}

/// What a snapshot keeps from being thrown away.
struct Pinned {
    view: Arc<View>,
    /// The last write visible in the view's memtable. The rest of the view doesn't change.
    seq: u64,
}

impl Drop for Pinned {
    fn drop(&mut self) {
        self.view.memtable.release(self.seq);
    }
}

impl<'db> Snapshot<'db> {
    pub(crate) fn new(db: &'db Db, view: Arc<View>) -> Self {
        // If the view's memtable has been replaced since, this gets all of it.
        let seq = view.memtable.snapshot();
        let pinned = Arc::new(Pinned { view, seq });
        Snapshot { db, pinned }
    }

    /// Like [`Db::get`], as of the snapshot.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.db.get_from(&self.pinned.view, self.pinned.seq, key)
    }

    /// Like [`Db::iter`], as of the snapshot. The iterator may outlive it.
    pub fn iter(&self, start: Option<&[u8]>, end: Option<&[u8]>) -> Iter<'db> {
        let Pinned { view, seq } = &*self.pinned;
        let mut sources = Vec::with_capacity(2 + view.tables.len());
        sources.push(Source::MemTable(view.memtable.iter(start, end, *seq)));
        if let Some(frozen) = &view.frozen {
            let iter = frozen.memtable.iter(start, end, LATEST);
            sources.push(Source::MemTable(iter));
        }
        for table in &view.tables {
            let iter = sstable::Iter::new(Arc::clone(&table.sst), start, end);
            sources.push(Source::SsTable(iter));
        }
        Iter {
            entries: MergeIter::new(sources),
            _snapshot: Snapshot {
                db: self.db,
                pinned: Arc::clone(&self.pinned),
            },
        }
    }

    /// Like [`Db::scan`], as of the snapshot.
    pub fn scan(
        &self,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.iter(start, end).collect()
    }
}

/// Iterates over live key-value pairs in key order, as of one moment. Reads SSTables a block
/// at a time, so it takes little memory however much it covers. After an error, it ends.
pub struct Iter<'db> {
    entries: MergeIter<Source>,
    _snapshot: Snapshot<'db>,
}

enum Source {
    MemTable(memtable::Iter),
    SsTable(sstable::Iter<Arc<SsTable>>),
}

impl Iterator for Source {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Result<Entry>> {
        match self {
            Source::MemTable(iter) => iter.next(),
            Source::SsTable(iter) => iter.next(),
        }
    }
}

impl Iterator for Iter<'_> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            match self.entries.next()? {
                Ok((key, Some(value))) => return Some(Ok((key, value))),
                Ok((_, None)) => {} // deleted
                Err(e) => return Some(Err(e)),
            }
        }
    }
}
