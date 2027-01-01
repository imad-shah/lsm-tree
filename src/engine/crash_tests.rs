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
//!
//! The last part keeps the engine running, but makes one of its disk changes fail instead. See
//! [`run_with_fault`]

use super::levels::NUM_LEVELS;
use super::*;
use crate::disk::crash::{DiskState, Lost};
use crate::disk::faults::{self, Fault, break_disk, fix_disk};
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

/// How many threads each disk error test uses
const FAULT_THREADS: usize = 4;

const EVERY_LOSS: [Lost; 4] = [
    Lost::Nothing,
    Lost::Unsynced,
    Lost::UnsyncedBytes,
    Lost::UnsyncedExceptDeletes,
];

/// One thing the workload does
#[derive(Clone)]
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

/// The batch that makes `changes`, and what `contents` turns into after it
fn batch_of(
    changes: Vec<(&'static str, Option<String>)>,
    contents: &Contents,
) -> (WriteBatch, Contents) {
    let (mut batch, mut after) = (WriteBatch::new(), contents.clone());
    for (key, value) in changes {
        let key = key.as_bytes().to_vec();
        match value {
            Some(value) => {
                after.insert(key.clone(), value.clone().into_bytes());
                batch.put(key, value.into_bytes());
            }
            None => {
                after.remove(&key);
                batch.remove(key);
            }
        }
    }
    (batch, after)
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
    fn record(dir: &Path, steps: Vec<Step>, open: Open) -> Self {
        let (mut finished, mut contents) = (Vec::new(), vec![Contents::new()]);
        let (tables, ops) = recording(|| {
            let mut engine = open(dir).unwrap();
            finished.push(op_count());
            for step in steps {
                let mut expected = contents.last().unwrap().clone();
                match step {
                    Step::Write(changes) => {
                        let (batch, after) = batch_of(changes, &expected);
                        expected = after;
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
                        engine = open(dir).unwrap();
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

/// Opens the engine in a folder, with limits that fit a workload
type Open = fn(&Path) -> Result<Engine, EngineError>;

/// Opens the engine in `dir` with a memtable that fills up fast
fn open_small(dir: &Path) -> Result<Engine, EngineError> {
    let (mut engine, _) = Engine::open(dir)?;
    engine.memtable_limit = SMALL_MEMTABLE;
    Ok(engine)
}

/// Opens the engine in `dir` with limits so small that every key gets its own table, and level 1
/// is full after a few of them
fn open_tiny(dir: &Path) -> Result<Engine, EngineError> {
    let mut engine = open_small(dir)?;
    engine.table_size_target = 1;
    engine.picker = Picker::new(TINY_LEVEL_1);
    Ok(engine)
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

#[test]
fn a_change_that_fails_loses_nothing() {
    check_every_fault(workload(), open_small, false);
}

#[test]
fn a_disk_that_stays_broken_loses_nothing() {
    check_every_fault(workload(), open_small, true);
}

#[test]
#[ignore = "slow, only run it after changing how disk errors are handled"]
fn a_change_that_fails_during_automatic_compactions_loses_nothing() {
    check_every_fault(compacting_workload(), open_tiny, false);
}

#[test]
#[ignore = "slow, only run it after changing how disk errors are handled"]
fn a_disk_that_stays_broken_during_automatic_compactions_loses_nothing() {
    check_every_fault(compacting_workload(), open_tiny, true);
}

/// Runs `steps` once for every change they make, with that change failing. See [`run_with_fault`]
///
/// The changes are split over a few threads. Each one breaks and records only its own
fn check_every_fault(steps: Vec<Step>, open: Open, lasting: bool) {
    let dir = tempdir().unwrap();
    let ops = Run::record(dir.path(), steps.clone(), open).ops;
    let (steps, ops) = (&steps, &ops);
    std::thread::scope(|scope| {
        for first in 0..FAULT_THREADS {
            scope.spawn(move || {
                for n in (first..ops.len()).step_by(FAULT_THREADS) {
                    check_faults_at(n, steps, ops, open, lasting);
                }
            });
        }
    });
}

/// Makes the change after the first `n` fail in every way it can
fn check_faults_at(n: usize, steps: &[Step], ops: &[DiskOp], open: Open, lasting: bool) {
    let (op, which, total) = (&ops[n], n + 1, ops.len());
    for fault in [Fault::NotDone, Fault::HalfDone, Fault::Done] {
        if fault == Fault::HalfDone && !matches!(op, DiskOp::Write { .. }) {
            continue;
        }
        let name = format!("{fault:?} on change {which} of {total} ({op}), lasting: {lasting}");
        let dir = tempdir().unwrap();
        break_disk(n, fault, lasting);
        run_with_fault(dir.path(), steps, open, &name);
        fix_disk();
    }
}

/// Runs `steps` on a disk that breaks along the way, and checks these after every step:
///
/// - the engine holds every write that returned `Ok`, and none that failed
/// - a crash right now would lose none of them either
///
/// A write whose WAL append failed might still be on disk, so it can come back when the engine is
/// opened again. No other failed write can.
///
/// At the end the disk works again. The engine has to go back to normal, and the next open has to
/// clean up everything the failures left behind.
fn run_with_fault(dir: &Path, steps: &[Step], open: Open, fault: &str) {
    // what a crash at some point can leave, as the number of changes and the allowed contents
    let mut crashes: Vec<(usize, Vec<Contents>)> = Vec::new();
    let ((), ops) = recording(|| {
        // the first is what the engine holds. there's a second one while a failed write might
        // still be on disk
        let mut allowed = vec![Contents::new()];
        let mut engine = reopen_with_fault(dir, open, fault);
        for step in steps {
            let was_stopped = engine.stopped.is_some();
            match step.clone() {
                Step::Write(changes) => {
                    let (batch, after) = batch_of(changes, &allowed[0]);
                    let written = engine.write(batch);
                    assert!(!was_stopped || written.is_err(), "{fault}");
                    if written.is_ok() {
                        allowed = vec![after];
                    } else if !was_stopped && engine.stopped.is_some() {
                        allowed.push(after);
                    }
                }
                Step::Flush => {
                    let flushed = engine.flush();
                    assert!(!was_stopped || flushed.is_err(), "{fault}");
                }
                Step::Compact => {
                    let compacted = engine.compact_all(SeqNum::MAX);
                    assert!(!was_stopped || compacted.is_err(), "{fault}");
                }
                Step::Reopen => {
                    drop(engine);
                    engine = reopen_with_fault(dir, open, fault);
                    let contents = contents_of(&engine);
                    assert!(allowed.contains(&contents), "wrong after a reopen, {fault}");
                    allowed = vec![contents];
                }
            }
            assert_eq!(contents_of(&engine), allowed[0], "{fault}");
            crashes.push((op_count(), allowed.clone()));
        }

        assert!(faults::has_failed(), "nothing failed, {fault}");
        fix_disk();
        if engine.stopped.is_none() {
            put_peach(&mut engine, &mut allowed[0]);
            engine
                .flush()
                .unwrap_or_else(|e| panic!("{e:?} from a flush after {fault}"));
            assert!(engine.compaction_error().is_none(), "{fault}");
            assert_eq!(contents_of(&engine), allowed[0], "{fault}");
        }
        drop(engine);

        let (mut engine, contents) = recover(dir, &allowed, fault);
        check_no_leftovers(&engine, fault);
        allowed = vec![contents];
        put_peach(&mut engine, &mut allowed[0]);
        drop(engine);
        recover(dir, &allowed, &format!("{fault}, then a write"));
    });

    // most steps after the fault leave the same files, so only try each one once
    let mut checked = HashSet::new();
    for (n, allowed) in crashes {
        let disk = replay(&ops[..n]);
        for lost in EVERY_LOSS {
            let files = disk.after_crash(lost);
            let mut hasher = DefaultHasher::new();
            (&files, &allowed).hash(&mut hasher);
            if checked.insert(hasher.finish()) {
                fill(dir, &files);
                recover(
                    dir,
                    &allowed,
                    &format!("{n} changes, losing {lost:?}, {fault}"),
                );
            }
        }
    }
}

/// Opens the engine, and if that fails, fixes the disk and tries once more
fn reopen_with_fault(dir: &Path, open: Open, fault: &str) -> Engine {
    open(dir).unwrap_or_else(|_| {
        fix_disk();
        open(dir).unwrap_or_else(|e| panic!("{e:?} from the open after {fault}"))
    })
}

/// Writes one more key, which has to work
fn put_peach(engine: &mut Engine, contents: &mut Contents) {
    engine.put(b"peach".to_vec(), b"orange".to_vec()).unwrap();
    contents.insert(b"peach".to_vec(), b"orange".to_vec());
}

/// Checks that the folder of an engine that was just opened has nothing the engine doesn't need
fn check_no_leftovers(engine: &Engine, fault: &str) {
    for entry in fs::read_dir(&engine.dir).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        let needed = match filenames::parse(&name) {
            Some(FileKind::SsTable(n)) => engine.sstables.iter().any(|h| h.meta.file_number == n),
            Some(FileKind::Wal(n)) => engine.manifest.log_number().is_some_and(|log| n >= log),
            Some(FileKind::Manifest(n)) => n == engine.manifest.manifest_number(),
            Some(FileKind::Current | FileKind::Lock) => true,
            Some(FileKind::CurrentTemp) | None => false,
        };
        assert!(needed, "{name} was left behind after {fault}");
    }
}
