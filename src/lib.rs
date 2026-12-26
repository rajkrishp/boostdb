//! boostdb: a key-value database built from scratch.
//!
//! Writes go to a write-ahead log (for durability) and then into an in-memory sorted
//! table (for fast reads). When that table grows large it is flushed to an immutable
//! sorted file on disk (an SSTable), and reads consult the memtable and then the SSTables
//! from newest to oldest, skipping those whose bloom filter rules the key out. Compaction
//! merges SSTables to keep them few and to drop dead data. Both happen on background threads,
//! and snapshots and iterators read the database as of one moment while it changes. See
//! `README.md` for the architecture and roadmap.

mod background;
mod bloom;
mod compaction;
mod crc32;
mod db;
mod error;
mod manifest;
mod memtable;
mod merge;
mod snapshot;
mod sstable;
mod wal;

pub use db::{Db, MAX_KEY_SIZE, MAX_VALUE_SIZE, Options, Stats};
pub use error::{Error, Result};
pub use snapshot::{Iter, Snapshot};

/// A key and its value, or `None` for a tombstone.
type Entry = (Vec<u8>, Option<Vec<u8>>);
