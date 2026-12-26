//! Flushing and compacting on background threads, while other threads read and write.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use boostdb::{Db, Error, Options};

fn options(memtable_flush_threshold: usize) -> Options {
    Options {
        sync_writes: false,
        memtable_flush_threshold,
        ..Options::default()
    }
}

fn files(dir: &Path, extension: &str) -> Vec<String> {
    let entries = fs::read_dir(dir).unwrap().map(|e| e.unwrap());
    let mut names: Vec<_> = entries
        .map(|e| e.file_name().into_string().unwrap())
        .filter(|n| n.ends_with(&format!(".{extension}")))
        .collect();
    names.sort();
    names
}

fn keys(db: &Db) -> Vec<String> {
    let entries = db.scan(None, None).unwrap().into_iter();
    entries
        .map(|(k, _)| String::from_utf8(k).unwrap())
        .collect()
}

fn version(value: Option<Vec<u8>>) -> u64 {
    value.map_or(0, |v| u64::from_le_bytes(v[..8].try_into().unwrap()))
}

/// Each writer has a few pairs of keys, `a` and `b`, and keeps writing the next version to the
/// `a` and then the `b` of one. So at every moment, `a` is at the version of `b` or one ahead.
/// Reads that mixed moments, lost a write or brought back an old value would break that.
#[test]
fn readers_see_consistent_moments_while_others_write() {
    const WRITERS: u64 = 3;
    const PAIRS: u64 = 20;
    const VERSIONS: u64 = 400;
    let dir = tempfile::tempdir().unwrap();
    let db = &Db::open_with(dir.path(), options(20_000)).unwrap();
    let done = &AtomicBool::new(false);
    let key = |side: char, w: u64, p: u64| format!("{side}{w}-{p:02}").into_bytes();
    let value = |version: u64| [&version.to_le_bytes()[..], &[b'x'; 50]].concat();

    thread::scope(|s| {
        for _ in 0..2 {
            // Through snapshots, by looking keys up and by iterating.
            s.spawn(move || {
                let mut last = BTreeMap::new();
                while !done.load(Ordering::Relaxed) {
                    let snapshot = db.snapshot();
                    let scanned: BTreeMap<_, _> =
                        snapshot.iter(None, None).map(Result::unwrap).collect();
                    for (w, p) in (0..WRITERS).flat_map(|w| (0..PAIRS).map(move |p| (w, p))) {
                        let [a, b] = [key('a', w, p), key('b', w, p)].map(|k| {
                            let found = snapshot.get(&k).unwrap();
                            assert_eq!(scanned.get(&k), found.as_ref());
                            version(found)
                        });
                        assert!(a == b || a == b + 1, "a is at {a}, b at {b}");
                        let previous = last.insert((w, p), a).unwrap_or(0);
                        assert!(a >= previous, "went back from {previous} to {a}");
                    }
                }
            });
        }
        s.spawn(move || {
            // Without snapshots. `b` is read first, so `a` can be any number of versions ahead.
            while !done.load(Ordering::Relaxed) {
                for (w, p) in (0..WRITERS).flat_map(|w| (0..PAIRS).map(move |p| (w, p))) {
                    let b = version(db.get(&key('b', w, p)).unwrap());
                    let a = version(db.get(&key('a', w, p)).unwrap());
                    assert!(a >= b, "a is at {a}, b was at {b}");
                }
            }
        });
        s.spawn(move || {
            while !done.load(Ordering::Relaxed) {
                db.compact().unwrap();
            }
        });
        let writers: Vec<_> = (0..WRITERS)
            .map(|w| {
                s.spawn(move || {
                    for v in 1..=VERSIONS {
                        for p in 0..PAIRS {
                            for k in [key('a', w, p), key('b', w, p)] {
                                db.put(&k, &value(v)).unwrap();
                                assert_eq!(version(db.get(&k).unwrap()), v);
                            }
                        }
                    }
                })
            })
            .collect();
        let results: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
        done.store(true, Ordering::Relaxed);
        assert!(results.iter().all(Result::is_ok));
    });

    db.wait_for_background_work().unwrap();
    let stats = db.stats();
    assert!(stats.flushes > 50 && stats.compactions > 20, "{stats:?}");
    let entries = db.scan(None, None).unwrap();
    assert_eq!(entries.len() as u64, 2 * WRITERS * PAIRS);
    assert!(entries.iter().all(|(_, v)| *v == value(VERSIONS)));
    db.compact().unwrap();
    assert_eq!(files(dir.path(), "sst").len(), 1);
    assert_eq!(files(dir.path(), "log").len(), 1);
}

#[test]
fn writes_wait_when_background_work_falls_behind() {
    let dir = tempfile::tempdir().unwrap();
    // Every write needs a flush, which takes far longer than the write.
    let db = Db::open_with(dir.path(), options(0)).unwrap();
    for i in 0..100 {
        db.put(format!("{i:03}").as_bytes(), b"1").unwrap();
        // At most the limit of 36 fresh ones, and a few that merges made or are making.
        assert!(files(dir.path(), "sst").len() < 45);
    }
    assert!(db.stats().write_stalls > 0);
    db.wait_for_background_work().unwrap();
    assert_eq!(db.stats().flushes, 99);
    assert!(files(dir.path(), "sst").len() < 8);
    assert_eq!(keys(&db).len(), 100);
}

#[test]
fn closing_abandons_compactions_and_reopening_finishes_them() {
    let dir = tempfile::tempdir().unwrap();
    let mut expected = 0;
    for _ in 0..20 {
        let db = Db::open_with(dir.path(), options(2000)).unwrap();
        assert_eq!(keys(&db).len(), expected);
        for _ in 0..300 {
            db.put(format!("{expected:06}").as_bytes(), &[b'v'; 50])
                .unwrap();
            expected += 1;
        }
    }
    let db = Db::open_with(dir.path(), options(2000)).unwrap();
    db.wait_for_background_work().unwrap();
    assert_eq!(keys(&db).len(), expected);
    assert!(files(dir.path(), "sst").len() < 10);
}

/// A directory in the place of the SSTable that the first memtable will be flushed to.
fn block_first_flush(dir: &Path) {
    fs::create_dir(dir.join("000001.sst")).unwrap();
}

#[test]
fn a_failed_background_flush_stops_writes_but_not_reads() {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open_with(dir.path(), options(1000)).unwrap();
    block_first_flush(dir.path());
    let mut written = Vec::new();
    let error = loop {
        let key = format!("{:06}", written.len());
        match db.put(key.as_bytes(), &[b'v'; 100]) {
            Ok(()) => written.push(key),
            Err(e) => break e,
        }
    };
    // The reason once, and from then on that there was one.
    assert!(matches!(error, Error::Io(_)), "{error}");
    assert!(matches!(db.put(b"x", b"1"), Err(Error::WalPoisoned)));
    assert!(matches!(db.compact(), Err(Error::WalPoisoned)));
    assert!(db.wait_for_background_work().is_err());
    assert_eq!(keys(&db), written);
    assert_eq!(db.get(b"000000").unwrap(), Some(vec![b'v'; 100]));
    drop(db);

    fs::remove_dir(dir.path().join("000001.sst")).unwrap();
    let db = Db::open_with(dir.path(), options(1000)).unwrap();
    assert_eq!(keys(&db), written);
    db.put(b"x", b"1").unwrap();
    db.compact().unwrap();
    assert_eq!(keys(&db).len(), written.len() + 1);
}

#[test]
fn a_failed_flush_without_background_threads_is_tried_again() {
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        background_compaction: false,
        ..options(0)
    };
    let db = Db::open_with(dir.path(), options).unwrap();
    db.put(b"a", b"1").unwrap();
    block_first_flush(dir.path());
    for _ in 0..3 {
        assert!(matches!(db.put(b"b", b"1"), Err(Error::Io(_))));
        assert_eq!(keys(&db), ["a"]);
    }
    fs::remove_dir(dir.path().join("000001.sst")).unwrap();
    db.put(b"b", b"1").unwrap();
    db.put(b"c", b"1").unwrap();
    assert_eq!(keys(&db), ["a", "b", "c"]);
    drop(db);
    assert_eq!(keys(&Db::open(dir.path()).unwrap()), ["a", "b", "c"]);
}

/// The log of a database to which `writes` were made.
fn log(writes: &[(&str, &str)]) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let db = Db::open(dir.path()).unwrap();
    for (k, v) in writes {
        db.put(k.as_bytes(), v.as_bytes()).unwrap();
    }
    fs::read(dir.path().join("000001.log")).unwrap()
}

/// A new database's directory, but with these logs.
fn with_logs(logs: &[&[u8]]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    drop(Db::open(dir.path()).unwrap());
    for (i, log) in logs.iter().enumerate() {
        fs::write(dir.path().join(format!("{:06}.log", i + 1)), log).unwrap();
    }
    dir
}

#[test]
fn crash_before_a_frozen_memtable_was_flushed() {
    let first = log(&[("a", "1"), ("b", "1"), ("c", "1")]);
    let second = log(&[("b", "2"), ("d", "2")]);
    let torn = &second[..second.len() - 1];
    for (second, expected) in [
        (&second[..], "a1 b2 c1 d2"),
        (torn, "a1 b2 c1"),
        (&[], "a1 b1 c1"),
    ] {
        for background_compaction in [true, false] {
            let dir = with_logs(&[&first, second]);
            // The flush may have begun.
            fs::write(dir.path().join("000001.sst"), b"partial").unwrap();
            let contents = |db: &Db| {
                let entries = db.scan(None, None).unwrap();
                let entries = entries.iter().map(|(k, v)| [&k[..], &v[..]].concat());
                String::from_utf8(entries.collect::<Vec<_>>().join(&b' ')).unwrap()
            };
            let options = Options {
                background_compaction,
                ..options(0)
            };
            {
                let db = Db::open(dir.path()).unwrap();
                assert_eq!(contents(&db), expected);
                assert_eq!(files(dir.path(), "log").len(), 2);
                assert!(files(dir.path(), "sst").is_empty());
            }
            let db = Db::open_with(dir.path(), options.clone()).unwrap();
            assert_eq!(contents(&db), expected);
            // Flushes what both logs held, after which neither is needed.
            db.put(b"e", b"5").unwrap();
            db.wait_for_background_work().unwrap();
            assert_eq!(files(dir.path(), "log"), ["000003.log"]);
            assert_eq!(files(dir.path(), "sst"), ["000002.sst"]);
            drop(db);
            let db = Db::open_with(dir.path(), options).unwrap();
            assert_eq!(contents(&db), format!("{expected} e5"));
        }
    }
}

#[test]
fn damage_to_a_log_that_was_finished_is_reported() {
    let first = log(&[("a", "1"), ("b", "1")]);
    let second = log(&[("c", "2")]);
    let torn = &first[..first.len() - 1];
    let dir = with_logs(&[torn, &second]);
    assert!(matches!(Db::open(dir.path()), Err(Error::Corruption(_))));
    assert_eq!(fs::read(dir.path().join("000001.log")).unwrap(), torn);
    assert_eq!(fs::read(dir.path().join("000002.log")).unwrap(), second);

    // But with nothing after it, the crash just came while it was the current one.
    let dir = with_logs(&[torn, b""]);
    let db = Db::open(dir.path()).unwrap();
    assert_eq!(keys(&db), ["a"]);
    db.put(b"c", b"2").unwrap();
    drop(db);
    assert_eq!(keys(&Db::open(dir.path()).unwrap()), ["a", "c"]);
}
