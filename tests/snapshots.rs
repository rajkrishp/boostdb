//! Snapshots and iterators: reads as of one moment, whatever happens to the database since.

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::Path;

use boostdb::{Db, Options, Snapshot};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn options(memtable_flush_threshold: usize, background_compaction: bool) -> Options {
    Options {
        sync_writes: false,
        memtable_flush_threshold,
        background_compaction,
        ..Options::default()
    }
}

fn sstables(dir: &Path) -> usize {
    let entries = fs::read_dir(dir).unwrap().map(|e| e.unwrap().path());
    entries
        .filter(|p| p.extension().is_some_and(|e| e == "sst"))
        .count()
}

fn key(i: u64) -> Vec<u8> {
    format!("key{i:03}").into_bytes()
}

struct Rand(u64);

impl Rand {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

fn check(snapshot: &Snapshot, model: &Model, rand: &mut Rand) {
    let pairs = |model: &mut dyn Iterator<Item = (&Vec<u8>, &Vec<u8>)>| {
        let owned = model.map(|(k, v)| (k.clone(), v.clone()));
        owned.collect::<Vec<_>>()
    };
    assert_eq!(snapshot.scan(None, None).unwrap(), pairs(&mut model.iter()));
    for _ in 0..5 {
        let k = key(rand.below(85));
        assert_eq!(snapshot.get(&k).unwrap().as_ref(), model.get(&k));
        let (start, end) = (key(rand.below(85)), key(rand.below(85)));
        let mut expected = model.iter().filter(|(k, _)| **k >= start && **k < end);
        assert_eq!(
            snapshot.scan(Some(&start), Some(&end)).unwrap(),
            pairs(&mut expected)
        );
    }
}

/// Random writes, with several snapshots alive at any time, each checked against a copy of
/// what the database held when it was taken.
fn check_against_models(background_compaction: bool) {
    let dir = tempfile::tempdir().unwrap();
    let mut rand = Rand(0x2545_F491_4F6C_DD1D);
    let mut model = Model::new();
    for round in 0..3 {
        let db = Db::open_with(dir.path(), options(2000, background_compaction)).unwrap();
        let mut snapshots: VecDeque<(Snapshot, Model)> = VecDeque::new();
        for i in 0..6000 {
            let k = key(rand.below(80));
            if rand.below(4) == 0 {
                db.delete(&k).unwrap();
                model.remove(&k);
            } else {
                let v = format!("r{round}-{i}-{}", "x".repeat(rand.below(40) as usize));
                db.put(&k, v.as_bytes()).unwrap();
                model.insert(k, v.into_bytes());
            }
            if rand.below(50) == 0 {
                snapshots.push_back((db.snapshot(), model.clone()));
            }
            if rand.below(100) == 0 {
                for (snapshot, model) in &snapshots {
                    check(snapshot, model, &mut rand);
                }
            }
            if snapshots.len() > 6 {
                // Not always the oldest, so that some outlive ones taken after them.
                snapshots.remove(rand.below(6) as usize);
            }
            if rand.below(1000) == 0 {
                db.compact().unwrap();
            }
        }
        check(&db.snapshot(), &model, &mut rand);
        assert!(db.stats().compactions > 5, "{:?}", db.stats());
        drop(snapshots);
        db.wait_for_background_work().unwrap();
        db.compact().unwrap();
        assert_eq!(sstables(dir.path()), 1);
    }
}

#[test]
fn snapshots_match_models() {
    check_against_models(false);
}

#[test]
fn snapshots_match_models_with_background_threads() {
    check_against_models(true);
}

#[test]
fn iterators_see_one_moment_and_can_outlive_the_snapshot() {
    iterate_while_writing(3000, true);
}

/// Here, what keeps the overwritten values is the iterator alone.
#[test]
fn iterators_see_one_moment_of_a_memtable() {
    iterate_while_writing(1 << 20, false);
}

fn iterate_while_writing(memtable_flush_threshold: usize, compact: bool) {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open_with(dir.path(), options(memtable_flush_threshold, true)).unwrap();
    for i in 0..800 {
        db.put(&key(i), b"old").unwrap();
    }
    let mut iter = db.snapshot().iter(Some(&key(100)), Some(&key(700)));
    for i in 100..700 {
        assert_eq!(iter.next().unwrap().unwrap(), (key(i), b"old".to_vec()));
        // Behind, at and ahead of the iterator.
        for j in [i - 100, i, i + 1, i + 100, (i + 300) % 800] {
            db.put(&key(j), b"new").unwrap();
        }
        db.delete(&key(i + 2)).unwrap();
        db.put(&[&key(i + 1)[..], b"x"].concat(), b"new").unwrap();
        if compact && i % 100 == 0 {
            db.compact().unwrap();
        }
    }
    assert!(iter.next().is_none());
    assert!(iter.next().is_none());
    assert_eq!(db.stats().flushes > 0, compact);
}

#[test]
fn files_live_as_long_as_a_snapshot_needs_them() {
    let dir = tempfile::tempdir().unwrap();
    // Every write flushes the one before it.
    let options = Options {
        auto_compaction: false,
        ..options(0, false)
    };
    let db = Db::open_with(dir.path(), options).unwrap();
    for i in 0..5 {
        db.put(&key(i), b"1").unwrap();
    }
    let snapshot = db.snapshot();
    let iter = db.iter(None, None);
    assert_eq!(sstables(dir.path()), 4);
    db.compact().unwrap();
    // Those four, and the one that replaced them.
    assert_eq!(sstables(dir.path()), 5);
    drop(snapshot);
    assert_eq!(sstables(dir.path()), 5);
    assert_eq!(iter.count(), 5); // consumes the iterator
    assert_eq!(sstables(dir.path()), 1);
    assert_eq!(db.scan(None, None).unwrap().len(), 5);
}

#[test]
fn iterators_read_blocks_as_they_go() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open_with(dir.path(), options(1 << 20, true)).unwrap();
    for i in 0..1000 {
        db.put(&key(i), &[b'v'; 1000]).unwrap(); // five to a block
    }
    db.compact().unwrap();
    let mut iter = db.iter(None, None);
    assert_eq!(db.stats().blocks_read, 0);
    iter.by_ref().take(10).for_each(|e| drop(e.unwrap()));
    assert!(db.stats().blocks_read < 5, "{:?}", db.stats());
    assert_eq!(iter.count(), 990);
    assert_eq!(db.stats().blocks_read, 200);
}
