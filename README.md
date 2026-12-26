# boostdb

A key-value database built from scratch in Rust, growing toward an LSM-tree storage engine.

## Quick start

```sh
cargo test                  # run the test suite
cargo run -- ./my-data      # interactive shell on a data directory
```

```text
boostdb> put user:1 Ada Lovelace
OK
boostdb> get user:1
Ada Lovelace
boostdb> scan user: user;
user:1 = Ada Lovelace
(1 entries)
```

As a library:

```rust
let db = boostdb::Db::open("./my-data")?;
db.put(b"key", b"value")?;
assert_eq!(db.get(b"key")?, Some(b"value".to_vec()));
db.delete(b"key")?;
println!("{:?}", db.stats()); // counters: SSTables checked, blocks read, bytes written, ...

let snapshot = db.snapshot();             // the database as of now
db.put(b"key", b"later")?;
assert_eq!(snapshot.get(b"key")?, None);  // which doesn't change
for entry in db.iter(Some(b"a"), None) {  // streams, instead of collecting like `scan`
    let (key, value) = entry?;
}
```

## How it works today

```text
 put/delete ──► make room ──► WAL (NNNNNN.log, append + fsync) ──► MemTable (sorted, in memory)
                    │
                    └─ memtable over threshold? ──► freeze it, start the next MemTable and log

 get        ──► MemTable ──► frozen MemTable ──► newest .sst ──► … ──► oldest .sst
                             first hit wins, tombstones included; an .sst is skipped if its
                             bloom filter rules the key out
 iter, scan ──► k-way merge of all of those, newest source wins per key, tombstones dropped

 flush thread      ──► frozen MemTable? ──► write it to NNNNNN.sst, delete its log
 compaction thread ──► compaction due?  ──► merge several .sst into one, dropping dead data

 open       ──► read MANIFEST ──► open the .sst files it lists ──► replay the logs ──► delete leftovers
```

Writes go to the log and then the memtable. Before a write, if the memtable holds more than
`Options::memtable_flush_threshold` bytes (default 4 MiB) of keys and values, it is frozen, and
a fresh log and memtable take over. A background thread writes the frozen one out as an
immutable SSTable. A write that returns an error was not applied. (If the log's own write or
fsync fails, it may still turn up after a reopen.)

### Snapshots and iterators

`Db::snapshot()` gives a view of the database as of that moment, with `get`, `iter` and `scan`.
`Db::iter()` is an iterator over such a view. Neither blocks writes, however long it is used.

- **SSTables** never change, so a snapshot holds references to the ones that were live. When
  compaction replaces one, its file is deleted once the last reader using it is done.
- **The memtable** does change, so every write to it gets a sequence number, and a snapshot is
  the number of the last write it may see. Overwriting a key keeps the old version if a
  snapshot still sees it, and otherwise not. Later, the snapshot holds on to its memtable even
  after that was flushed. So sequence numbers stay in memory, and the SSTables hold one version
  per key, as before.

An iterator reads one block per SSTable at a time and copies a few entries at a time from the
memtable. The cost of keeping a snapshot for long is the disk space of the SSTables it needs,
and at most two memtables.

### Background work

One thread flushes and one compacts, so a write that fills the memtable only has to fsync the
old log and create a new one. Reads take no lock that is held during disk I/O.

Writes wait in two cases, both counted in `Stats::write_stalls`: if the memtable is full while
the previous one is still being flushed, and if 36 flushed SSTables are waiting to be compacted.
The second is what happens if writes keep coming faster than a single compaction thread can
merge, and then a write waits for the running merge, which may be of the whole database. Such a
wait gets longer as the database grows. As many random overwrites as there are keys, at full
speed, on an Apple M5:

| Keys | Writes that waited | Longest write | Longest write in part 4 |
|---:|---:|---:|---:|
| 1M | 0 | 13 ms | 0.8 s |
| 5M | 6 | 3.8 s | 4.0 s |

If a flush or compaction fails, the next write returns the error, and writes are refused until
the database is reopened. Reads go on. `Db::wait_for_background_work()` blocks until there is
nothing left to flush or compact. Closing the database abandons a compaction in progress; the
next open starts it again.

`Options::background_compaction = false` does everything inside the write that makes it
necessary, as before there were threads. That is slower, but the files on disk then depend only
on what was written and not on timing, which tests rely on.

### Bloom filters

Every SSTable has a bloom filter, kept in memory while the table is open. For any key it
answers "definitely not here" or "maybe", so `get` skips most tables that don't have the key
without reading them. A key that is in the table, tombstones included, always gets a "maybe".

`Options::bloom_bits_per_key` sets the size. The default is 10 bits, 1.25 MB per million keys.
Measured on 1M keys in 4 SSTables:

| Bits per key | Wrong "maybe"s | Blocks read per miss | Miss p50 | Miss p99 |
|---:|---:|---:|---:|---:|
| 0 (no filters) | n/a | 4.00 | 36 µs | 54 µs |
| 5 | 9.2% | 0.37 | 0.17 µs | 18 µs |
| 10 | 0.82% | 0.033 | 0.17 µs | 9.4 µs |
| 15 | 0.07% | 0.003 | 0.17 µs | 0.3 µs |
| 20 | 0.005% | 0.0002 | 0.17 µs | 0.3 µs |

Filters don't help `scan`, since they only know about exact keys. A changed setting applies to
SSTables written from then on; existing ones keep their filter, or lack of one, until they are
compacted.

### Compaction

Every flush adds an SSTable, reads have to check them all, and overwritten or deleted data
stays in the older ones. `src/compaction.rs` has two rules for what to merge, applied until
neither has anything to do:

- **Tiers:** a flushed memtable is in tier 0. When a tier has four tables, they are merged
  into one table of the next tier. This keeps the number of tables roughly logarithmic.
- **Dead data:** each entry in a newer table makes at most one entry in the oldest table
  obsolete. Once the newer tables hold a quarter as many entries as the oldest, everything is
  merged into one table. This bounds the dead entries in the SSTables at about a quarter of
  the oldest table's. Tombstones count too, so it covers deletes.

A merge keeps the newest entry for each key. It drops tombstones only if it includes the
oldest table; otherwise an older table may still hold a value that the tombstone hides.

Flushes go on during a merge, and the new SSTables just queue up in front of it. `Db::compact()`
merges everything on demand, and `Options::auto_compaction` turns the rules off.

| File | Role |
|---|---|
| `src/db.rs` | Public `Db` API, directory locking, flushing, installing compactions, recovery on open |
| `src/snapshot.rs` | Snapshots and the iterators over them |
| `src/background.rs` | Coordination between background threads and writes |
| `src/wal.rs` | Write-ahead log: record format, checksums, torn-tail truncation |
| `src/memtable.rs` | Sorted in-memory table with tombstones for deletes and versions for snapshots |
| `src/sstable.rs` | SSTable writer and reader: data blocks, block index, footer |
| `src/compaction.rs` | Picks which SSTables to merge, and merges them |
| `src/manifest.rs` | The list of live SSTables, replaced atomically |
| `src/bloom.rs` | Bloom filters and the hash behind them |
| `src/merge.rs` | K-way merge of sorted sources for scans and compaction, newest source wins |
| `src/crc32.rs` | CRC-32 checksum for log records, SSTable blocks and the manifest |
| `src/main.rs` | Interactive shell |
| `bench/` | Benchmark harness and `run_all.sh` (see [Benchmarks](#benchmarks)) |

## On-disk format

All integers are little-endian.

### Data directory

```text
LOCK          exclusive OS lock held while a Db is open
MANIFEST      which SSTables are live, newest first, and the oldest log still needed
000010.log    write-ahead log behind the current memtable
000009.log    the one behind the frozen memtable, until that has been flushed
000008.sst    SSTables: a flushed memtable, or several older SSTables merged into one
000007.sst
```

Logs and SSTables share one sequence of numbers. A number says nothing about an SSTable's age,
since a merged table is newer as a file than data that supersedes it; the MANIFEST's order does.

Flushes and compactions change the set of live files the same way:

1. write the new SSTable and fsync it;
2. write the new manifest to `MANIFEST.tmp`, fsync it, and rename it over `MANIFEST`;
3. delete the files it no longer lists.

The rename is the moment the change takes effect. A crash before it leaves new files that
aren't listed, and a crash after it leaves old ones; open deletes both, so neither loses writes
or applies them twice. If step 2 fails, the database refuses further writes until it is
reopened, since the log it is appending to may no longer be the one a reopen would replay. If a
listed file is missing or the manifest fails its checksum, open returns `Error::Corruption` and
deletes nothing.

Before the first write goes to a new log, the old one is fsynced, even with `sync_writes` off.
Otherwise a power loss could keep a later write and lose an earlier one. After a crash there may
be several logs, and open replays them in order. One that is damaged although later ones have
writes can't be the work of a crash, and is reported as `Error::Corruption`.

A directory from before there was a manifest is given one on open: there, each SSTable had the
number of the log it was flushed from, so a higher number was newer. `wal.log`, from before logs
were numbered, is picked up as `000001.log`. Older versions can't read a directory once this
version has written to it.

### MANIFEST format

```text
| magic: "BSTMANI1" | log_number: u64 | table_count: u32 | table ... | crc32: u32 |
table = | number: u64 | tier: u32 | entries: u64 |
```

The CRC covers everything before it. The whole file is rewritten for every change; it takes 20
bytes per SSTable, and there are only a handful.

### WAL record format

The CRC covers the payload.

```text
| crc32: u32 | payload_len: u32 | kind: u8 | key_len: u32 | value_len: u32 | key | value |
```

On open, records are replayed until the first incomplete or corrupt one. In the last log, that
point and everything after it is truncated, because it can only come from a write cut off by a
crash.

### SSTable format

```text
| data block 0 | data block 1 | ... | filter block | index block | footer |

data block   = | entry ... | crc32: u32 |
entry        = | kind: u8 | key_len: u32 | value_len: u32 | key | value |
filter block = | bits ... | probes: u8 | crc32: u32 |
index block  = | index entry ... | crc32: u32 |
index entry  = | last_key_len: u32 | last_key | block_offset: u64 | block_len: u32 |
footer       = | filter_len: u64 | index_offset: u64 | index_len: u64 | magic: "BSTABLE2" |
```

Entries are in strictly increasing key order; `kind` is 1 for a value and 2 for a tombstone.
A block is closed once its entries reach 4 KiB. Each CRC covers the bytes of its block before
it, and `block_len`/`index_len` include the CRC. Opening a table checks the footer, index
and filter and keeps the last two in memory; a point lookup binary-searches it for the first block whose
last key is `>=` the key, reads that one block, and verifies its checksum. Range scans read
blocks lazily, one at a time. A checksum mismatch surfaces as `Error::Corruption`.

The filter block is empty if filters are turned off. Bit *i* of the filter is bit *i* mod 8 of
byte *i* / 8. A key sets one bit per probe, at positions computed from a 64-bit hash of the key
(see `src/bloom.rs`). The hash is part of the format, and a test pins its output.

SSTables from before filters end in "BSTABLE1" and have no filter block or `filter_len`. They
are still read, and get a filter when compaction rewrites them.

## Benchmarks

`bench/` is a separate crate that produces the same scorecard for every tutorial part. Each
part is a git tag (`part-01-wal`, `part-02-sstables`, ...), and the harness uses only the
public API every part has, so it builds and runs unchanged against all of them.

```sh
bench/run_all.sh                         # every part-* tag, 1M keys (1-3 minutes per part)
bench/run_all.sh -- --keys 50000 --reps 3   # a quick run; options go after --
bench/run_all.sh part-02-sstables HEAD   # only these refs (committed code only)
```

For each ref, `run_all.sh` checks it out into a temporary git worktree, copies the current
harness into it, builds it in release mode, and writes `bench/results/<ref>.json`. Then it
writes `bench/results/summary.md`, a table comparing every JSON file in that directory, with
each part's change from the previous one. To run the harness on the working tree directly:

```sh
cd bench && cargo run --release -- --keys 100000 --out /tmp/now.json
cargo run --release -- summary results    # the comparison table, from any directory of JSON
cargo run --release -- --help             # every option
```

### What it measures

Workloads use 16-byte keys and 100-byte values chosen by a seeded PRNG, so every run does the
same work. Each timed workload runs in a child process (so its peak memory is its own), five
times by default, and the median is reported.

| Workload | Metrics |
|---|---|
| Load 1M keys in random key order, `sync_writes` off | throughput, peak memory, write amplification, disk size vs. live data (space amplification), file count |
| 500 writes with `sync_writes` on | throughput |
| Open the loaded database | recovery time, peak memory |
| Point reads, half hits and half misses | p50/p99 latency of each, SSTables checked and blocks read per get, bloom filter false positives |
| Range scans of about 100 keys | p50/p99 latency, blocks read per scan |
| Point reads on 4 threads | throughput |
| Full scan | time, peak memory |
| 1M overwrites, with a point read every 100 µs on another thread | p50/p99 latency, longest single read |
| 3 s of overwrites, with non-stop point reads on another thread | write throughput |
| Overwrite: 1M writes to random existing keys | throughput, p99 and longest single write, write and space amplification, then read latency and SSTables per get |
| Delete half the keys | throughput, space amplification |
| Crash check: SIGKILL a writer (sync on) at random moments, 20 times | acknowledged writes lost, failed reopens |

Prefer the counted metrics (amplification, SSTables and blocks per get, files, lost writes):
they come out the same on any machine. (From part 5 on, how many SSTables pile up before a merge
starts depends on timing, so these vary a little from run to run. The harness waits for
background work to finish before it counts.) Timings depend on the machine; each JSON file
records the CPU, memory, OS and rustc it ran with.

The counters come from `Db::stats()`, which parts before it don't have: `run_all.sh` builds
the harness without its `stats` feature for those, and their counters are `null`. (Counters
added since have features of their own.) Where
compaction has got to when a workload ends depends on the number of keys, so SSTable counts
and space amplification go up and down with `--keys` rather than following a smooth line. The crash
check kills the process, not the machine, so it tests recovery logic rather than whether
fsync reaches the disk. Its values are 16 KiB so that writes cross the 4 MiB flush threshold
and kills land during flushes too. (`tests/crash.rs` does the same for compactions, with a
smaller threshold.)

The JSON schema is versioned (`schema_version`). Adding a metric keeps the version; renaming
or changing one bumps it.

## Roadmap

1. ~~**SSTables:** flush the memtable to immutable sorted files when it grows large, then truncate the WAL.~~ Done.
2. ~~**Read path across levels:** check the memtable, then SSTables from newest to oldest.~~ Done.
3. ~~**Compaction:** merge SSTables to drop overwritten values and tombstones, with a MANIFEST to swap them atomically.~~ Done.
4. ~~**Bloom filters:** skip SSTables that can't contain a key.~~ Done.
5. ~~**Iterators and snapshots:** streaming scans and consistent point-in-time reads (MVCC sequence numbers), with flushes and compaction on background threads.~~ Done.
6. **Batches and transactions:** atomic multi-key writes.
7. **Network server:** a simple TCP protocol so other processes can talk to boostdb.
