//! Size-tiered compaction: merging SSTables so that reads check fewer of them and
//! overwritten values and tombstones are dropped.
//!
//! A flushed memtable is a tier 0 table. When a tier has collected [`TIER_WIDTH`] tables,
//! they are merged into one table of the next tier, which is therefore about that many
//! times bigger. Newer tables are always in lower tiers, so the tables of a tier are next
//! to each other in age, and the merged table can take their place in the order.
//!
//! Tiers alone would let dead data pile up: several big tables can hold versions of the same
//! keys. Every entry in a newer table makes at most one entry in the oldest table obsolete,
//! so the number of newer entries bounds how much of the oldest table is dead. When there
//! are too many of them ([`NEWER_SHARE`]), all the tables are merged. Counting entries
//! and not bytes makes this work for deletes, whose tombstones are small.

use std::fs;
use std::ops::Range;
use std::path::Path;

use crate::bloom::Filter;
use crate::error::Result;
use crate::manifest::TableMeta;
use crate::merge::MergeIter;
use crate::sstable::{SsTable, Summary, Writer};

/// How many tables a tier collects before they are merged.
const TIER_WIDTH: usize = 4;
/// Merge everything once the newer tables hold one entry for every this many in the oldest.
/// Raising it wastes less space and rewrites more.
const NEWER_SHARE: u64 = 4;

/// The tables to merge next, if any. `tables` is newest first.
pub fn pick(tables: &[TableMeta]) -> Option<Range<usize>> {
    if let [newer @ .., oldest] = tables
        && !newer.is_empty()
        && newer.iter().map(|t| t.entries).sum::<u64>() * NEWER_SHARE >= oldest.entries
    {
        return Some(0..tables.len());
    }
    let mut start = 0;
    for tier in tables.chunk_by(|a, b| a.tier == b.tier) {
        let end = start + tier.len();
        if tier.len() >= TIER_WIDTH {
            return Some(start..end);
        }
        start = end;
    }
    None
}

/// Merges `tables`, newest first, into a new SSTable at `path`, keeping only the newest
/// entry for each key. Pass `drop_tombstones` only if no older table exists: otherwise a
/// tombstone may still be hiding a value in it. `filter` must be empty, with room for the
/// keys of all `tables`.
pub fn merge<'a>(
    tables: impl IntoIterator<Item = &'a SsTable>,
    path: &Path,
    drop_tombstones: bool,
    filter: Option<Filter>,
) -> Result<Summary> {
    let sources = tables.into_iter().map(|t| t.range(None, None)).collect();
    let write = || {
        let mut writer = Writer::create(path, filter)?;
        for entry in MergeIter::new(sources) {
            let (key, value) = entry?;
            if value.is_some() || !drop_tombstones {
                writer.add(&key, value.as_deref())?;
            }
        }
        writer.finish()
    };
    write().inspect_err(|_| {
        let _ = fs::remove_file(path);
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tables with the given tiers and entry counts, newest first.
    fn tables(tiers_and_entries: &[(u32, u64)]) -> Vec<TableMeta> {
        tiers_and_entries
            .iter()
            .map(|&(tier, entries)| TableMeta {
                number: 0,
                tier,
                entries,
            })
            .collect()
    }

    #[test]
    fn picks_a_full_tier() {
        assert_eq!(pick(&[]), None);
        assert_eq!(pick(&tables(&[(0, 1), (0, 1), (0, 1), (2, 100)])), None);
        assert_eq!(
            pick(&tables(&[(0, 1), (0, 1), (0, 1), (0, 1), (2, 100)])),
            Some(0..4)
        );
        assert_eq!(
            pick(&tables(&[(0, 1), (1, 4), (1, 4), (1, 4), (1, 4), (3, 100)])),
            Some(1..5)
        );
    }

    #[test]
    fn picks_everything_when_the_oldest_table_may_be_a_quarter_dead() {
        assert_eq!(pick(&tables(&[(0, 100)])), None);
        assert_eq!(pick(&tables(&[(0, 10), (1, 14), (2, 100)])), None);
        assert_eq!(pick(&tables(&[(0, 10), (1, 15), (2, 100)])), Some(0..3));
    }
}
