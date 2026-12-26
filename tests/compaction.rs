use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use boostdb::{Db, Error, Options};

/// Without background threads, so that what is on disk after each write is certain.
fn options(memtable_flush_threshold: usize, auto_compaction: bool) -> Options {
    Options {
        sync_writes: false,
        memtable_flush_threshold,
        auto_compaction,
        background_compaction: false,
        ..Options::default()
    }
}

/// Every write but the latest ends up in an SSTable of its own.
fn flush_every_write(dir: &Path, auto_compaction: bool) -> Db {
    Db::open_with(dir, options(0, auto_compaction)).unwrap()
}

type Files = BTreeMap<String, Vec<u8>>;

/// The contents of every file in `dir` but the lock.
fn snapshot(dir: &Path) -> Files {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap())
        .map(|e| (e.file_name().into_string().unwrap(), e.path()))
        .filter(|(name, _)| name != "LOCK")
        .map(|(name, path)| (name, fs::read(path).unwrap()))
        .collect()
}

fn restore(files: &Files) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (name, data) in files {
        fs::write(dir.path().join(name), data).unwrap();
    }
    dir
}

fn names(dir: &Path, extension: &str) -> Vec<String> {
    let names = snapshot(dir).into_keys();
    names.filter(|n| n.ends_with(extension)).collect()
}

fn scan(db: &Db) -> Vec<(String, String)> {
    let text = |bytes| String::from_utf8(bytes).unwrap();
    let entries = db.scan(None, None).unwrap().into_iter();
    entries.map(|(k, v)| (text(k), text(v))).collect()
}

fn pairs(expected: &[(&str, &str)]) -> Vec<(String, String)> {
    let owned = expected.iter().map(|(k, v)| (k.to_string(), v.to_string()));
    owned.collect()
}

#[test]
fn compact_drops_overwritten_values_and_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let db = flush_every_write(dir.path(), false);
    let value = |c: char| c.to_string().repeat(1000);
    for c in ['1', '2', '3'] {
        db.put(b"a", value(c).as_bytes()).unwrap();
        db.put(b"b", value(c).as_bytes()).unwrap();
    }
    db.delete(b"b").unwrap();
    assert_eq!(names(dir.path(), "sst").len(), 6);

    db.compact().unwrap();
    assert_eq!(scan(&db), pairs(&[("a", &value('3'))]));
    let tables = names(dir.path(), "sst");
    assert_eq!(tables.len(), 1);
    let len = fs::metadata(dir.path().join(&tables[0])).unwrap().len();
    assert!((1000..1200).contains(&len), "{len} bytes");

    // With nothing live there is nothing to keep a table for.
    db.delete(b"a").unwrap();
    db.compact().unwrap();
    assert_eq!(names(dir.path(), "sst").len(), 0);
    db.compact().unwrap();
    drop(db);

    let db = flush_every_write(dir.path(), false);
    assert_eq!(scan(&db), pairs(&[]));
    db.put(b"c", b"1").unwrap();
    assert_eq!(scan(&db), pairs(&[("c", "1")]));
}

#[test]
fn tier_merge_keeps_tombstones_that_hide_older_values() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = Db::open_with(dir.path(), options(1 << 20, true)).unwrap();
        for i in 0..100 {
            db.put(format!("key{i:02}").as_bytes(), b"old").unwrap();
        }
        db.compact().unwrap(); // the oldest table, big enough not to be merged below
    }
    let db = flush_every_write(dir.path(), true);
    db.delete(b"key07").unwrap();
    for k in ["x", "y", "z", "last"] {
        db.put(k.as_bytes(), b"new").unwrap();
    }
    // The four newest tables became one, leaving the oldest alone.
    assert_eq!(db.stats().compactions, 1);
    assert_eq!(names(dir.path(), "sst").len(), 2);
    assert_eq!(db.get(b"key07").unwrap(), None);
    drop(db);
    let db = flush_every_write(dir.path(), true);
    assert_eq!(db.get(b"key07").unwrap(), None);
    assert_eq!(scan(&db).len(), 103);
}

#[test]
fn dead_data_stays_bounded_without_calling_compact() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open_with(dir.path(), options(4000, true)).unwrap();
    for i in 0..5_000u32 {
        let key = format!("key{:04}", i.wrapping_mul(2_654_435_761) % 1000);
        db.put(key.as_bytes(), &[b'v'; 93]).unwrap(); // 100 bytes each
    }
    let live = scan(&db).len() as u64 * 100;
    let on_disk: u64 = snapshot(dir.path()).values().map(|f| f.len() as u64).sum();
    // A quarter dead at most, plus the unflushed log and the formats' own overhead.
    assert!(on_disk < live * 3 / 2, "{on_disk} bytes for {live} live");
}

#[test]
fn stats_count_compactions_but_not_their_reads() {
    let dir = tempfile::tempdir().unwrap();
    let db = flush_every_write(dir.path(), false);
    for k in ["a", "b", "c"] {
        db.put(k.as_bytes(), b"1").unwrap();
    }
    assert_eq!(scan(&db).len(), 3);
    let before = db.stats();
    assert_eq!((before.blocks_read, before.compactions), (2, 0));

    db.compact().unwrap();
    let after = db.stats();
    assert_eq!((after.blocks_read, after.compactions), (2, 1));
    let table = names(dir.path(), "sst").remove(0);
    let len = fs::metadata(dir.path().join(table)).unwrap().len();
    assert_eq!(after.compaction_bytes_written, len);
    assert_eq!(scan(&db).len(), 3);
    assert_eq!(db.stats().blocks_read, 3);
}

/// Directory contents at four moments of one write that flushes and then compacts.
struct Moments {
    /// Three SSTables, and a log holding one more entry.
    before_flush: Files,
    /// Four SSTables, and a new log holding the write.
    after_flush: Files,
    /// One SSTable, and the same new log.
    after_compaction: Files,
}

fn moments() -> Moments {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = flush_every_write(dir.path(), false);
        db.put(b"a", b"1").unwrap();
        db.put(b"b", b"1").unwrap();
        db.put(b"a", b"2").unwrap();
        db.delete(b"b").unwrap();
    }
    let before_flush = snapshot(dir.path());
    let write = |auto_compaction| {
        let dir = restore(&before_flush);
        let db = flush_every_write(dir.path(), auto_compaction);
        db.put(b"c", b"1").unwrap();
        drop(db);
        snapshot(dir.path())
    };
    let (after_flush, after_compaction) = (write(false), write(true));
    let count = |files: &Files, ext| files.keys().filter(|n| n.ends_with(ext)).count();
    assert_eq!(count(&before_flush, "sst"), 3);
    assert_eq!(count(&after_flush, "sst"), 4);
    assert_eq!(count(&after_compaction, "sst"), 1);
    assert_eq!(after_flush["000005.log"], after_compaction["000005.log"]);
    Moments {
        before_flush,
        after_flush,
        after_compaction,
    }
}

/// Opens a directory left by a crash, and checks that it holds `expected`, that only the
/// SSTables of `clean` are left, and that the database goes on working.
fn check_recovery(crashed: &Files, clean: &Files, expected: &[(&str, &str)]) {
    let mut expected = pairs(expected);
    let dir = restore(crashed);
    {
        let db = Db::open_with(dir.path(), options(1 << 20, true)).unwrap();
        assert_eq!(scan(&db), expected);
        let tables: Vec<_> = clean.keys().filter(|n| n.ends_with("sst")).collect();
        assert_eq!(names(dir.path(), "sst").iter().collect::<Vec<_>>(), tables);
        db.put(b"d", b"1").unwrap();
    }
    expected.extend(pairs(&[("d", "1")]));
    let db = flush_every_write(dir.path(), true);
    assert_eq!(scan(&db), expected);
    for k in ["e", "f"] {
        db.put(k.as_bytes(), b"1").unwrap();
        expected.extend(pairs(&[(k, "1")]));
    }
    db.compact().unwrap();
    assert_eq!(names(dir.path(), "sst").len(), 1);
    assert_eq!(names(dir.path(), "log").len(), 1);
    drop(db);
    assert_eq!(scan(&flush_every_write(dir.path(), true)), expected);
}

/// `base`, with the files `extra` has and it lacks.
fn with_files_of(base: &Files, extra: &Files) -> Files {
    let mut files = extra.clone();
    files.extend(base.clone());
    files
}

#[test]
fn crash_during_a_flush() {
    let m = moments();
    let expected = [("a", "2")];
    // The new log exists before the manifest lists it, but is empty until then.
    let mut after_flush = m.after_flush.clone();
    after_flush.insert("000005.log".into(), vec![]);

    // Before the new manifest: the SSTable and the new log are leftovers.
    let mut crashed = with_files_of(&m.before_flush, &after_flush);
    check_recovery(&crashed, &m.before_flush, &expected);
    crashed.remove("000005.log");
    crashed.get_mut("000004.sst").unwrap().truncate(10);
    check_recovery(&crashed, &m.before_flush, &expected);

    // After it: the old log is.
    let crashed = with_files_of(&after_flush, &m.before_flush);
    check_recovery(&crashed, &after_flush, &expected);
}

#[test]
fn crash_during_a_compaction() {
    let m = moments();
    let expected = [("a", "2"), ("c", "1")];

    // Before the new manifest: the merged SSTable is a leftover, finished or not.
    let mut crashed = with_files_of(&m.after_flush, &m.after_compaction);
    check_recovery(&crashed, &m.after_flush, &expected);
    crashed.get_mut("000006.sst").unwrap().truncate(10);
    check_recovery(&crashed, &m.after_flush, &expected);
    // The new manifest was written, in part or in full, but not moved into place.
    let new_manifest = &m.after_compaction["MANIFEST"];
    for len in [0, 10, new_manifest.len()] {
        crashed.insert("MANIFEST.tmp".into(), new_manifest[..len].to_vec());
        check_recovery(&crashed, &m.after_flush, &expected);
    }

    // After it: the SSTables it replaced are, all or some of them.
    let mut crashed = with_files_of(&m.after_compaction, &m.after_flush);
    check_recovery(&crashed, &m.after_compaction, &expected);
    crashed.remove("000002.sst");
    check_recovery(&crashed, &m.after_compaction, &expected);
}

#[test]
fn damage_is_reported_and_nothing_is_deleted() {
    let m = moments();
    let check = |damaged: Files| {
        let dir = restore(&damaged);
        let result = Db::open(dir.path());
        assert!(matches!(result, Err(Error::Corruption(_))));
        assert_eq!(snapshot(dir.path()), damaged);
    };
    // Leftover files, to see that they aren't cleaned up either.
    let files = with_files_of(&m.after_flush, &m.after_compaction);

    let mut corrupt_manifest = files.clone();
    corrupt_manifest.get_mut("MANIFEST").unwrap()[12] ^= 1;
    check(corrupt_manifest);
    for listed in ["000002.sst", "000005.log"] {
        let mut missing = files.clone();
        missing.remove(listed);
        check(missing);
    }
}

#[test]
fn directory_from_before_manifests_is_adopted() {
    let m = moments();
    // Without compactions, only the manifest sets these apart from the older layout.
    let mut old = m.after_flush.clone();
    old.remove("MANIFEST");
    old.insert("000005.sst.tmp".into(), b"partial".to_vec());
    let expected = [("a", "2"), ("c", "1")];
    check_recovery(&old, &m.after_flush, &expected);
    // A crash back then could leave a log that had already been flushed.
    old.insert("000004.log".into(), m.before_flush["000004.log"].clone());
    check_recovery(&old, &m.after_flush, &expected);
}
