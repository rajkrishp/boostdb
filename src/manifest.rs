//! The MANIFEST: which SSTables are live, in what order, and which log goes with them.
//!
//! Merging several SSTables into one breaks "a higher number is newer", and has to replace
//! all of them at once. So the list of live tables is written down, and replacing that file
//! is what makes a flush or a compaction take effect: before it, the new files are
//! leftovers to delete; after it, the old ones are.
//!
//! Layout (all integers little-endian):
//!
//! ```text
//! | magic: [u8; 8] | log_number: u64 | table_count: u32 | table ... | crc32: u32 |
//! table = | number: u64 | tier: u32 | entries: u64 |
//! ```
//!
//! Tables are listed newest first. The CRC covers everything before it.

use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::Path;

use crate::crc32::crc32;
use crate::db::sync_dir;
use crate::error::{Error, Result};

const FILE_NAME: &str = "MANIFEST";
const TEMP_FILE_NAME: &str = "MANIFEST.tmp";
const MAGIC: [u8; 8] = *b"BSTMANI1";
const HEADER_LEN: usize = 20;
const TABLE_LEN: usize = 20;
const CRC_LEN: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// The oldest log not yet flushed. Logs below it are obsolete.
    pub log_number: u64,
    /// Newest first.
    pub tables: Vec<TableMeta>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableMeta {
    pub number: u64,
    /// 0 for a flushed memtable; a merged table is one tier above the highest it replaced.
    pub tier: u32,
    /// Keys in the table, counting tombstones.
    pub entries: u64,
}

impl Manifest {
    /// The directory's manifest, or `None` if it has none: it is new, or was last written
    /// by a version from before manifests.
    pub fn read(dir: &Path) -> Result<Option<Manifest>> {
        let path = dir.join(FILE_NAME);
        let data = match fs::read(&path) {
            Ok(data) => data,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        match decode(&data) {
            Some(manifest) => Ok(Some(manifest)),
            None => Err(Error::Corruption(format!(
                "{}: manifest is corrupt",
                path.display()
            ))),
        }
    }

    /// Atomically replaces the directory's manifest. The files it lists must already be
    /// durable. After an error, either the old or the new manifest may be in place.
    pub fn write(&self, dir: &Path) -> Result<()> {
        let temp_path = dir.join(TEMP_FILE_NAME);
        let mut file = File::create(&temp_path)?;
        file.write_all(&self.encode())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp_path, dir.join(FILE_NAME))?;
        sync_dir(dir)
    }

    fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(HEADER_LEN + self.tables.len() * TABLE_LEN + CRC_LEN);
        buf.extend_from_slice(&MAGIC);
        buf.extend_from_slice(&self.log_number.to_le_bytes());
        buf.extend_from_slice(&(self.tables.len() as u32).to_le_bytes());
        for table in &self.tables {
            buf.extend_from_slice(&table.number.to_le_bytes());
            buf.extend_from_slice(&table.tier.to_le_bytes());
            buf.extend_from_slice(&table.entries.to_le_bytes());
        }
        let crc = crc32(&buf);
        buf.extend_from_slice(&crc.to_le_bytes());
        buf
    }
}

fn decode(data: &[u8]) -> Option<Manifest> {
    let (data, crc) = data.split_at_checked(data.len().checked_sub(CRC_LEN)?)?;
    let (header, tables) = data.split_at_checked(HEADER_LEN)?;
    let count = u32::from_le_bytes(header[16..20].try_into().unwrap()) as usize;
    if crc32(data) != u32::from_le_bytes(crc.try_into().unwrap())
        || header[..8] != MAGIC
        || tables.len() != count.checked_mul(TABLE_LEN)?
    {
        return None;
    }
    Some(Manifest {
        log_number: u64::from_le_bytes(header[8..16].try_into().unwrap()),
        tables: tables
            .as_chunks::<TABLE_LEN>()
            .0
            .iter()
            .map(|t| TableMeta {
                number: u64::from_le_bytes(t[0..8].try_into().unwrap()),
                tier: u32::from_le_bytes(t[8..12].try_into().unwrap()),
                entries: u64::from_le_bytes(t[12..20].try_into().unwrap()),
            })
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Manifest {
        let table = |number, tier, entries| TableMeta {
            number,
            tier,
            entries,
        };
        Manifest {
            log_number: 9,
            tables: vec![table(8, 0, 100), table(6, 0, 90), table(7, 1, 400)],
        }
    }

    #[test]
    fn write_read_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(Manifest::read(dir.path()).unwrap(), None);
        let empty = Manifest {
            log_number: 1,
            tables: vec![],
        };
        for manifest in [empty, sample()] {
            manifest.write(dir.path()).unwrap();
            assert_eq!(Manifest::read(dir.path()).unwrap(), Some(manifest));
        }
        assert!(!dir.path().join(TEMP_FILE_NAME).exists());
    }

    #[test]
    fn rejects_truncated_and_corrupt_data() {
        let data = sample().encode();
        for len in 0..data.len() {
            assert_eq!(decode(&data[..len]), None, "truncated to {len}");
        }
        for i in 0..data.len() {
            let mut corrupt = data.clone();
            corrupt[i] ^= 0x01;
            assert_eq!(decode(&corrupt), None, "flipped a bit in byte {i}");
        }
    }
}
