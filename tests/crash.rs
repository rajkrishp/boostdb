//! Kills a process at random moments while it writes, flushes and compacts, and checks that
//! what it leaves behind is exactly the writes that were acknowledged.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use boostdb::{Db, Options};

const DIR_VAR: &str = "BOOSTDB_CRASH_DIR";
const START_VAR: &str = "BOOSTDB_CRASH_START";
const BACKGROUND_VAR: &str = "BOOSTDB_CRASH_BACKGROUND";

fn open(dir: &Path, background_compaction: bool) -> Db {
    let options = Options {
        // A killed process loses nothing it handed to the OS, and without an fsync per write
        // it gets through many more flushes and compactions.
        sync_writes: false,
        memtable_flush_threshold: 400,
        background_compaction,
        ..Options::default()
    };
    Db::open_with(dir, options).unwrap()
}

/// The `i`th write: a put, or a delete if the value is `None`.
fn write(i: u64) -> (Vec<u8>, Option<Vec<u8>>) {
    let key = format!("key{:03}", i.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 57);
    let value = (!i.is_multiple_of(5)).then(|| format!("value{i}").into_bytes());
    (key.into_bytes(), value)
}

fn apply(model: &mut BTreeMap<Vec<u8>, Vec<u8>>, i: u64) {
    match write(i) {
        (key, Some(value)) => model.insert(key, value),
        (key, None) => model.remove(&key),
    };
}

/// Not a test: the process that `survives_being_killed` starts and kills.
#[test]
#[ignore]
fn writer() {
    let Ok(dir) = std::env::var(DIR_VAR) else {
        return;
    };
    let background = std::env::var(BACKGROUND_VAR).unwrap() == "true";
    let db = open(Path::new(&dir), background);
    let mut stdout = std::io::stdout().lock();
    for i in std::env::var(START_VAR).unwrap().parse().unwrap().. {
        match write(i) {
            (key, Some(value)) => db.put(&key, &value).unwrap(),
            (key, None) => db.delete(&key).unwrap(),
        }
        if writeln!(stdout, "acked {i}").is_err() {
            return; // the parent is gone
        }
    }
}

#[test]
fn survives_being_killed() {
    let dir = tempfile::tempdir().unwrap();
    let mut model = BTreeMap::new();
    let mut next = 0;
    // Enough writes for dozens of flushes, so that kills land in flushes and compactions. How
    // many rounds that takes depends on how fast the disk syncs.
    let mut round = 0;
    while round < 40 || next < 1500 {
        // Three out of four rounds, so that each way also finds what the other left behind.
        let background = round % 4 != 3;
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["writer", "--exact", "--ignored", "--nocapture"])
            .env(DIR_VAR, dir.path())
            .env(START_VAR, next.to_string())
            .env(BACKGROUND_VAR, background.to_string())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdout = child.stdout.take().unwrap();
        let output = std::thread::spawn(move || {
            let mut output = String::new();
            stdout.read_to_string(&mut output).unwrap();
            output
        });
        std::thread::sleep(Duration::from_millis(20 + round * 37 % 100));
        child.kill().unwrap();
        child.wait().unwrap();

        let output = output.join().unwrap();
        let lines = output.split_inclusive('\n').filter(|l| l.ends_with('\n'));
        for i in lines.filter_map(|l| l.trim_end().split_once("acked ")) {
            assert_eq!(i.1.parse(), Ok(next));
            apply(&mut model, next);
            next += 1;
        }

        let db = open(dir.path(), background);
        let found: BTreeMap<_, _> = db.scan(None, None).unwrap().into_iter().collect();
        if found != model {
            // The write in progress when the kill came may have made it into the log.
            apply(&mut model, next);
            next += 1;
            assert!(
                found == model,
                "round {round}: wrong contents at write {next}"
            );
        }
        round += 1;
    }
}
