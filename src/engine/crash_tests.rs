//! Crashes the engine after every change it makes to the disk, and checks that nothing is lost.
//!
//! A workload runs once under [`recording`], which gives a list of every disk change. For each spot
//! in that list, [`DiskState`] works out the files a crash there would leave. The engine then opens
//! them, and its contents have to match what was written.
//!
//! Every step that already returned has to be there. The step that was running can be there or not,
//! but never halfway:
//!
//! ```text
//! crash                               allowed contents
//! after step 3 returned               steps 1-3
//! in the middle of step 4             steps 1-3, or steps 1-4
//! ```
//!
//! Each spot is tried with everything in [`Lost`], and with the last write cut in half.

use super::levels::NUM_LEVELS;
use super::*;
use crate::disk::crash::{DiskState, Lost};
use crate::disk::recorder::{DiskOp, op_count, recording};
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use tempfile::tempdir;

/// Every live key and its value
type Contents = BTreeMap<Vec<u8>, Vec<u8>>;

/// Small enough that the workload's big value makes the next write flush by itself
const SMALL_MEMTABLE: usize = 16 * 1024;

/// Holds about two tables with a single key
const TINY_LEVEL_1: u64 = 500;

const EVERY_LOSS: [Lost; 4] = [
    Lost::Nothing,
    Lost::Unsynced,
    Lost::UnsyncedBytes,
    Lost::UnsyncedExceptDeletes,
];

/// One thing the workload does
enum Step {
    /// Writes one batch. `None` deletes the key
    Write(Vec<(&'static str, Option<String>)>),
    Flush,
    Compact,
    /// Drops the engine and opens it again
    Reopen,
}

/// Writes one batch of puts
fn puts(pairs: &[(&'static str, &str)]) -> Step {
    Step::Write(
        pairs
            .iter()
            .map(|&(key, value)| (key, Some(value.to_owned())))
            .collect(),
    )
}

/// Writes one batch of deletes
fn deletes(keys: &[&'static str]) -> Step {
    Step::Write(keys.iter().map(|&key| (key, None)).collect())
}

/// Goes through every way the engine changes the disk
fn workload() -> Vec<Step> {
    vec![
        puts(&[("apple", "red")]),
        puts(&[("banana", "yellow"), ("cherry", "pink"), ("fig", "purple")]),
        deletes(&["banana"]),
        Step::Flush,
        puts(&[("apple", "green"), ("banana", "brown")]),
        // reopening with a table and a WAL, then flushing before any new write
        Step::Reopen,
        Step::Flush,
        // takes more than one block of the log
        puts(&[("melon", &"m".repeat(40_000)), ("kiwi", "brown")]),
        // the memtable is full now, so this flushes first
        puts(&[("kiwi", "green")]),
        deletes(&["apple", "fig"]),
        Step::Compact,
        puts(&[("grape", "purple")]),
        Step::Flush,
        // two WALs' worth of deletes, then a compaction that keeps nothing
        deletes(&["banana", "cherry", "grape"]),
        deletes(&["kiwi", "melon"]),
        Step::Flush,
        Step::Compact,
        Step::Reopen,
        puts(&[("apple", "red")]),
    ]
}

/// Makes the engine compact by itself, with several rounds of the same keys so that tables merge
/// into level 1, move on to level 2, and then merge there too
fn compacting_workload() -> Vec<Step> {
    let mut steps = Vec::new();
    for round in ["red", "green", "pink"] {
        steps.extend([
            puts(&[("apple", round), ("fig", round)]),
            Step::Flush,
            puts(&[("banana", round), ("grape", round)]),
            Step::Flush,
            deletes(&["fig"]),
            Step::Flush,
            puts(&[("cherry", round), ("melon", round)]),
            Step::Flush,
        ]);
    }
    steps
}

/// What happened when the workload ran
struct Run {
    /// Every disk change, in order
    ops: Vec<DiskOp>,
    /// `finished[i]` is how many changes there were once `i` steps had returned
    finished: Vec<usize>,
    /// `contents[i]` is what the engine holds after `i` steps
    contents: Vec<Contents>,
    /// How many tables each level has at the end
    tables: [usize; NUM_LEVELS],
}

impl Run {
    /// Runs `steps` in `dir` without any crash, on the engine that `open` gives
    fn record(dir: &Path, steps: Vec<Step>, open: fn(&Path) -> Engine) -> Self {
        let (mut finished, mut contents) = (Vec::new(), vec![Contents::new()]);
        let (tables, ops) = recording(|| {
            let mut engine = open(dir);
            finished.push(op_count());
            for step in steps {
                let mut expected = contents.last().unwrap().clone();
                match step {
                    Step::Write(changes) => {
                        let mut batch = WriteBatch::new();
                        for (key, value) in changes {
                            let key = key.as_bytes().to_vec();
                            match value {
                                Some(value) => {
                                    expected.insert(key.clone(), value.clone().into_bytes());
                                    batch.put(key, value.into_bytes());
                                }
                                None => {
                                    expected.remove(&key);
                                    batch.remove(key);
                                }
                            }
                        }
                        engine.write(batch).unwrap();
                    }
                    Step::Flush => {
                        engine.flush().unwrap();
                    }
                    Step::Compact => {
                        engine.compact_all(SeqNum::MAX).unwrap();
                    }
                    Step::Reopen => {
                        drop(engine);
                        engine = open(dir);
                    }
                }
                assert_eq!(contents_of(&engine), expected);
                finished.push(op_count());
                contents.push(expected);
            }
            std::array::from_fn(|level| engine.sstables.level(level).len())
        });
        Self {
            ops,
            finished,
            contents,
            tables,
        }
    }

    /// What the engine may hold after a crash that came right after the first `n` changes
    fn allowed(&self, n: usize) -> &[Contents] {
        let opened = self.finished.partition_point(|&end| end <= n);
        let steps = opened.saturating_sub(1);
        let in_the_middle = opened > 0 && n > self.finished[steps];
        &self.contents[steps..=steps + usize::from(in_the_middle)]
    }

    /// Where change `n` is in the workload, for error messages
    fn describe(&self, n: usize) -> String {
        match n.checked_sub(1) {
            Some(last) => format!("change {n} of {} ({})", self.ops.len(), self.ops[last]),
            None => "the very start".to_owned(),
        }
    }
}

/// Opens the engine in `dir` with a memtable that fills up fast
fn open_small(dir: &Path) -> Engine {
    let (mut engine, _) = Engine::open(dir).unwrap();
    engine.memtable_limit = SMALL_MEMTABLE;
    engine
}

/// Opens the engine in `dir` with limits so small that every key gets its own table, and level 1
/// is full after a few of them
fn open_tiny(dir: &Path) -> Engine {
    let mut engine = open_small(dir);
    engine.table_size_target = 1;
    engine.picker = Picker::new(TINY_LEVEL_1);
    engine
}

/// Everything a scan returns
fn contents_of(engine: &Engine) -> Contents {
    engine.scan().collect::<Result<_, _>>().unwrap()
}

/// The folder after `ops`, starting from an empty one
fn replay(ops: &[DiskOp]) -> DiskState {
    let mut disk = DiskState::new();
    for op in ops {
        disk.apply(op);
    }
    disk
}

/// Makes `files` the only files in `dir`
fn fill(dir: &Path, files: &BTreeMap<PathBuf, Vec<u8>>) {
    for entry in fs::read_dir(dir).unwrap() {
        fs::remove_file(entry.unwrap().path()).unwrap();
    }
    for (path, bytes) in files {
        fs::write(path, bytes).unwrap();
    }
}

/// Runs [`compacting_workload`], and checks that it got tables into levels 1 and 2
fn record_compacting(dir: &Path) -> Run {
    let run = Run::record(dir, compacting_workload(), open_tiny);
    assert!(
        run.tables[1] > 0 && run.tables[2] > 1,
        "tables per level: {:?}",
        run.tables
    );
    run
}

/// Opens the engine after a crash and returns it with its contents, which have to be in `allowed`
fn recover(dir: &Path, allowed: &[Contents], crash: &str) -> (Engine, Contents) {
    let (engine, outcome) = Engine::open(dir)
        .unwrap_or_else(|e| panic!("the engine doesn't open after a crash at {crash}: {e:?}"));
    assert!(outcome.cleanup_failures.is_empty(), "{crash}");
    let contents = contents_of(&engine);
    if !allowed.contains(&contents) {
        let keys = |contents: &Contents| -> Vec<String> {
            contents
                .iter()
                .map(|(key, value)| {
                    let value = &value[..value.len().min(10)];
                    format!("{}={}", key.escape_ascii(), value.escape_ascii())
                })
                .collect()
        };
        panic!(
            "wrong contents after a crash at {crash}\n    got: {:?}\nallowed: {:?}",
            keys(&contents),
            allowed.iter().map(keys).collect::<Vec<_>>()
        );
    }
    (engine, contents)
}

/// Checks that the engine opens on `files`, holds something in `allowed`, and that a new write
/// lasts through one more restart
fn check_crash(dir: &Path, files: &BTreeMap<PathBuf, Vec<u8>>, allowed: &[Contents], crash: &str) {
    fill(dir, files);
    let (mut engine, mut contents) = recover(dir, allowed, crash);
    engine.put(b"peach".to_vec(), b"orange".to_vec()).unwrap();
    contents.insert(b"peach".to_vec(), b"orange".to_vec());
    drop(engine);
    recover(dir, &[contents], &format!("{crash}, then a write"));
}

#[test]
fn a_crash_after_any_change_loses_nothing() {
    let dir = tempdir().unwrap();
    check_every_crash(dir.path(), &Run::record(dir.path(), workload(), open_small));
}

#[test]
fn a_crash_during_automatic_compactions_loses_nothing() {
    let dir = tempdir().unwrap();
    check_every_crash(dir.path(), &record_compacting(dir.path()));
}

/// Crashes after every change in `run`, with everything in [`Lost`]
fn check_every_crash(dir: &Path, run: &Run) {
    for n in 0..=run.ops.len() {
        let disk = replay(&run.ops[..n]);
        for lost in EVERY_LOSS {
            let files = disk.after_crash(lost);
            let crash = format!("{}, losing {lost:?}", run.describe(n));
            check_crash(dir, &files, run.allowed(n), &crash);
        }
    }
}

#[test]
fn a_crash_halfway_through_any_write_loses_nothing() {
    let dir = tempdir().unwrap();
    check_every_half_write(dir.path(), &Run::record(dir.path(), workload(), open_small));
}

#[test]
fn a_crash_halfway_through_a_write_of_a_compaction_loses_nothing() {
    let dir = tempdir().unwrap();
    check_every_half_write(dir.path(), &record_compacting(dir.path()));
}

/// Crashes halfway through every write in `run`
fn check_every_half_write(dir: &Path, run: &Run) {
    for n in 1..=run.ops.len() {
        let mut ops = run.ops[..n].to_vec();
        let Some(DiskOp::Write { bytes, .. }) = ops.last_mut() else {
            continue;
        };
        bytes.truncate(bytes.len() / 2);
        let files = replay(&ops).after_crash(Lost::Nothing);
        let crash = format!("half of {}", run.describe(n));
        check_crash(dir, &files, run.allowed(n), &crash);
    }
}

// recovery changes the disk too, so it can also be cut off by a second crash
#[test]
#[ignore = "takes like 5 seconds, only run it after changing recovery"]
fn a_second_crash_during_recovery_loses_nothing() {
    let dir = tempdir().unwrap();
    check_every_double_crash(dir.path(), &Run::record(dir.path(), workload(), open_small));
}

#[test]
#[ignore = "slow, only run it after changing recovery or compaction"]
fn a_second_crash_after_automatic_compactions_loses_nothing() {
    let dir = tempdir().unwrap();
    check_every_double_crash(dir.path(), &record_compacting(dir.path()));
}

/// Crashes after every change in `run`, then again after every change the recovery makes
fn check_every_double_crash(dir: &Path, run: &Run) {
    let mut checked = HashSet::new();
    for n in 0..=run.ops.len() {
        let disk = replay(&run.ops[..n]);
        for first in EVERY_LOSS {
            let files = disk.after_crash(first);
            let mut ops = match first {
                Lost::Nothing => run.ops[..n].to_vec(),
                Lost::Unsynced | Lost::UnsyncedBytes | Lost::UnsyncedExceptDeletes => {
                    synced_files(dir, &files)
                }
            };
            fill(dir, &files);
            let crash = format!("{}, losing {first:?}", run.describe(n));
            let start = ops.len();
            let (seen, recovery) = recording(|| recover(dir, run.allowed(n), &crash).1);
            ops.extend(recovery);

            for m in start..=ops.len() {
                let allowed = if m == ops.len() {
                    std::slice::from_ref(&seen)
                } else {
                    run.allowed(n)
                };
                let disk = replay(&ops[..m]);
                for second in EVERY_LOSS {
                    let files = disk.after_crash(second);
                    let mut hasher = DefaultHasher::new();
                    (&files, allowed).hash(&mut hasher);
                    if !checked.insert(hasher.finish()) {
                        continue;
                    }
                    fill(dir, &files);
                    let crash = format!(
                        "{crash}, then {} changes into recovery, losing {second:?}",
                        m - start
                    );
                    recover(dir, allowed, &crash);
                }
            }
        }
    }
}

/// The changes that make `files` from an empty folder, with everything synced
fn synced_files(dir: &Path, files: &BTreeMap<PathBuf, Vec<u8>>) -> Vec<DiskOp> {
    let mut ops = Vec::new();
    for (path, bytes) in files {
        ops.push(DiskOp::Create(path.clone()));
        ops.push(DiskOp::Write {
            path: path.clone(),
            bytes: bytes.clone(),
        });
        ops.push(DiskOp::SyncFile(path.clone()));
    }
    ops.push(DiskOp::SyncDir(dir.to_path_buf()));
    ops
}
