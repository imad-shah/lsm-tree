//! Runs random steps on the engine and on a `BTreeMap` and checks that they always agree.
//!
//! The tables are checked after every step too, since a broken level can go unnoticed until some
//! later read needs it.
//!
//! Odd seeds let the engine compact by itself after a flush. The others only compact when a step
//! says so, and they also read at an older seq. Compactions after a flush don't keep old versions,
//! so one run can't do both.
//!
//! Every run comes from a fixed seed. A failure says which seed and step it was, so running the
//! test again fails in the same place.

use super::levels::NUM_LEVELS;
use super::*;
use std::collections::BTreeMap;
use tempfile::tempdir;

/// Every live key and its value
type Contents = BTreeMap<Vec<u8>, Vec<u8>>;

/// Seeds for the normal run
const SEEDS: u64 = 10;
/// Extra seeds for each thread of the long run
const LONG_SEEDS: u64 = 50;
/// How many threads the long run uses
const LONG_THREADS: u64 = 4;
const STEPS: usize = 400;
/// Keys are `00` to `99`, so they sort like numbers
const NUM_KEYS: usize = 100;
/// How many neighboring keys the writes between two flushes pick from. It's a small part of all
/// the keys, because tables that cover everything would always be compacted together
const WINDOW: usize = 12;
/// Small enough that some writes flush by themselves
const SMALL_MEMTABLE: usize = 4 * 1024;
/// Small enough that a compaction often writes several tables
const SMALL_TABLE: u64 = 512;
/// Small enough that tables get past level 1 by themselves
const SMALL_LEVEL_1: u64 = 2 * 1024;

/// SplitMix64, a tiny random number generator that gives the same numbers for the same seed
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// A number from 0 up to, but not including, `n`
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// The engine and the map it has to agree with
struct Model {
    engine: Engine,
    expected: Contents,
    /// An older seq that's still being read, and what a reader there sees. Without one, a
    /// compaction only keeps one version of each key
    snapshot: Option<(SeqNum, Contents)>,
    rng: Rng,
    /// Whether the engine compacts by itself
    auto_compact: bool,
    /// The first key of the current [`WINDOW`]
    window: usize,
    /// How many values were written so far. It goes into each value, so no two are the same
    values: usize,
}

impl Model {
    fn new(dir: &Path, seed: u64) -> Self {
        let auto_compact = seed % 2 == 1;
        Self {
            engine: open_small(dir, auto_compact),
            expected: Contents::new(),
            snapshot: None,
            rng: Rng(seed),
            auto_compact,
            window: 0,
            values: 0,
        }
    }

    /// Does one random step and returns what it was, for error messages
    fn step(&mut self, dir: &Path) -> String {
        match self.rng.below(100) {
            0..56 => self.write(1),
            56..59 if !self.auto_compact => {
                self.snapshot = Some((self.engine.seq, self.expected.clone()));
                format!("snapshot at {}", self.engine.seq)
            }
            56..60 => {
                self.snapshot = None;
                "snapshot dropped".to_owned()
            }
            60..70 => {
                let len = 2 + self.rng.below(6);
                self.write(len)
            }
            70..84 => {
                let compacts = self.auto_compact && !self.engine.memtable.is_empty();
                self.engine.flush().unwrap();
                assert!(self.engine.compaction_error().is_none());
                if compacts {
                    check_nothing_needs_compacting(&self.engine);
                }
                self.window = self.rng.below(NUM_KEYS - WINDOW + 1);
                "flush".to_owned()
            }
            84..96 => self.compact_some(),
            96..99 => {
                // swapped for an empty engine first, since the old one has `dir` locked
                self.engine = open_small(tempdir().unwrap().path(), self.auto_compact);
                self.engine = open_small(dir, self.auto_compact);
                "reopen".to_owned()
            }
            _ => {
                self.snapshot = None;
                self.engine.compact_all(self.engine.seq).unwrap();
                check_nothing_left_to_drop(&self.engine);
                "compact_all".to_owned()
            }
        }
    }

    /// The oldest seq that's still being read
    fn oldest_live(&self) -> SeqNum {
        self.snapshot
            .as_ref()
            .map_or(self.engine.seq, |(seq, _)| *seq)
    }

    /// Checks what a reader sees now, and at the snapshot if there is one
    fn check_reads(&self, at: &str) {
        check_reads_at(&self.engine, self.engine.seq, &self.expected, at);
        if let Some((seq, contents)) = &self.snapshot {
            check_reads_at(&self.engine, *seq, contents, at);
        }
    }

    /// Writes one batch of `len` puts and deletes. It can have the same key more than once
    fn write(&mut self, len: usize) -> String {
        let mut batch = WriteBatch::new();
        let mut step = "write".to_owned();
        for _ in 0..len {
            let key = format!("{:02}", self.window + self.rng.below(WINDOW));
            if self.rng.below(3) == 0 {
                step += &format!(" -{key}");
                self.expected.remove(key.as_bytes());
                batch.remove(key.into_bytes());
            } else {
                step += &format!(" +{key}");
                self.values += 1;
                let mut value = format!("{key} #{} ", self.values).into_bytes();
                value.resize(value.len() + self.rng.below(150), b'.');
                self.expected
                    .insert(key.clone().into_bytes(), value.clone());
                batch.put(key.into_bytes(), value);
            }
        }
        self.engine.write(batch).unwrap();
        step
    }

    /// Compacts one or two random tables from the same level, plus everything that has to come
    /// with them
    fn compact_some(&mut self) -> String {
        let used: Vec<_> = (0..NUM_LEVELS)
            .filter(|&level| !self.engine.sstables.level(level).is_empty())
            .collect();
        if used.is_empty() {
            return "nothing to compact".to_owned();
        }
        let level = used[self.rng.below(used.len())];
        let tables = self.engine.sstables.level(level);
        let mut start: Vec<_> = (0..1 + self.rng.below(2))
            .map(|_| tables[self.rng.below(tables.len())].meta.file_number)
            .collect();
        start.sort_unstable();
        start.dedup();
        // mostly the next level, but sometimes further down
        let further = [1, 1, 1, 2, 3][self.rng.below(5)];
        let output_level = (level + further).min(NUM_LEVELS - 1);

        let chosen = safe_choice(&self.engine.sstables, level, &start, output_level);
        self.engine
            .compact(&chosen, output_level as u8, self.oldest_live())
            .unwrap();
        format!("compact {chosen:?} into level {output_level}, starting from {start:?}")
    }
}

/// Opens the engine in `dir` with small limits
fn open_small(dir: &Path, auto_compact: bool) -> Engine {
    let (mut engine, _) = Engine::open(dir).unwrap();
    engine.memtable_limit = SMALL_MEMTABLE;
    engine.table_size_target = SMALL_TABLE;
    engine.picker = Picker::new(SMALL_LEVEL_1);
    engine.auto_compact = auto_compact;
    engine
}

/// Adds every table to `start` that has to move with it, following the rule in the docs of
/// [`Engine::compact`]. The tables in `start` are all in `level`
fn safe_choice(levels: &Levels, level: usize, start: &[u64], output_level: usize) -> Vec<u64> {
    let mut chosen: Vec<&FileMeta> = levels
        .level(level)
        .iter()
        .map(|handle| &handle.meta)
        .filter(|meta| start.contains(&meta.file_number))
        .collect();

    // a table that joins can make the range bigger, so look again until none do
    if level == 0 {
        let newest = *start.iter().max().unwrap();
        while let Some(older) = levels.level(0).iter().map(|h| &h.meta).find(|meta| {
            meta.file_number < newest
                && !chosen.iter().any(|c| c.file_number == meta.file_number)
                && overlaps(meta, &chosen)
        }) {
            chosen.push(older);
        }
    }

    // tables in one of these levels never overlap, so looking once is enough
    for level in level.max(1)..=output_level {
        let joining: Vec<_> = levels
            .level(level)
            .iter()
            .map(|handle| &handle.meta)
            .filter(|meta| !chosen.iter().any(|c| c.file_number == meta.file_number))
            .filter(|meta| overlaps(meta, &chosen))
            .collect();
        chosen.extend(joining);
    }
    chosen.iter().map(|meta| meta.file_number).collect()
}

/// Whether `meta` overlaps the range from the smallest key in `chosen` to the largest
fn overlaps(meta: &FileMeta, chosen: &[&FileMeta]) -> bool {
    let smallest = chosen.iter().map(|c| &c.smallest.user_key).min().unwrap();
    let largest = chosen.iter().map(|c| &c.largest.user_key).max().unwrap();
    meta.smallest.user_key <= *largest && *smallest <= meta.largest.user_key
}

/// Every version in a table, in order
fn records_of(table: &SsTableHandle) -> Vec<Record> {
    SsTableIter::new(Arc::clone(&table.reader))
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Checks that a scan and a lookup of every key at `seq` both match `expected`
///
/// Only the lookups depend on the order of the levels. A scan merges all of them, so it would
/// miss a table in the wrong place.
fn check_reads_at(engine: &Engine, seq: SeqNum, expected: &Contents, at: &str) {
    let scanned: Vec<_> = engine.scan_at(seq).collect::<Result<_, _>>().unwrap();
    assert!(
        scanned.iter().map(|(k, v)| (k, v)).eq(expected),
        "wrong scan as of seq {seq}, at {at}"
    );
    for n in 0..NUM_KEYS {
        let key = format!("{n:02}");
        assert_eq!(
            engine.get_at(key.as_bytes(), seq).unwrap().as_ref(),
            expected.get(key.as_bytes()),
            "wrong value for {key} as of seq {seq}, at {at}"
        );
    }
}

/// Checks the promises that lookups and later compactions rely on, using the records themselves
fn check_tables(levels: &Levels, at: &str) {
    // the oldest version of each key so far. tables are visited from newest to oldest
    let mut oldest: BTreeMap<Vec<u8>, SeqNum> = BTreeMap::new();
    for level in 0..NUM_LEVELS {
        let mut tables: Vec<_> = levels.level(level).iter().collect();
        if level == 0 {
            tables.reverse();
        }
        let mut last_key: Option<Vec<u8>> = None;
        for table in tables {
            let meta = &table.meta;
            let name = format!("table {} in level {level} at {at}", meta.file_number);
            let records = records_of(table);
            let first = &records.first().expect("a table is never empty").key;
            let last = &records.last().unwrap().key;
            assert_eq!(
                (first, last),
                (&meta.smallest, &meta.largest),
                "wrong saved range for {name}"
            );
            if level > 0 {
                assert!(
                    last_key.as_ref() < Some(&first.user_key),
                    "{name} overlaps the one before it"
                );
                last_key = Some(last.user_key.clone());
            }

            for record in &records {
                let InternalKey { user_key, seq } = &record.key;
                assert!(
                    (&meta.smallest..=&meta.largest).contains(&&record.key)
                        && (meta.min_seq..=meta.max_seq).contains(seq),
                    "{:?} is outside the saved range of {name}",
                    record.key
                );
                // versions inside one table go from newest to oldest too
                if let Some(newer) = oldest.insert(user_key.clone(), *seq) {
                    assert!(
                        *seq < newer,
                        "{:?} is below an older version, seq {newer}, in {name}",
                        record.key
                    );
                }
            }
        }
    }
}

/// Checks that every level is below its limit
fn check_nothing_needs_compacting(engine: &Engine) {
    let tables: Vec<_> = engine.sstables.iter().map(|handle| &handle.meta).collect();
    assert_eq!(Picker::new(SMALL_LEVEL_1).pick(&tables), None);
}

/// Checks that the tables hold one value per key and no tombstones
fn check_nothing_left_to_drop(engine: &Engine) {
    let mut last_key = None;
    for record in engine.sstables.iter().flat_map(records_of) {
        assert!(
            matches!(record.entry, Entry::Value(_)),
            "compact_all kept a tombstone, {:?}",
            record.key
        );
        assert_ne!(
            last_key.as_ref(),
            Some(&record.key.user_key),
            "compact_all kept an old version"
        );
        last_key = Some(record.key.user_key);
    }
}

/// Does [`STEPS`] random steps for one seed and checks everything after each of them
fn run_seed(seed: u64) {
    let dir = tempdir().unwrap();
    let mut model = Model::new(dir.path(), seed);
    for n in 0..STEPS {
        // only shown if the test fails, for a step that panics before it returns
        println!("seed {seed}, step {n}");
        let step = model.step(dir.path());
        let at = format!("seed {seed}, step {n}: {step}");
        model.check_reads(&at);
        check_tables(&model.engine.sstables, &at);
    }
}

#[test]
fn random_steps_match_a_btreemap() {
    for seed in 0..SEEDS {
        run_seed(seed);
    }
}

#[test]
#[ignore = "slow, run it with `cargo test -- --ignored`"]
fn many_more_random_steps_match_a_btreemap() {
    std::thread::scope(|scope| {
        for thread in 0..LONG_THREADS {
            // starts where the normal run stops
            let first = SEEDS + thread * LONG_SEEDS;
            scope.spawn(move || (first..first + LONG_SEEDS).for_each(run_seed));
        }
    });
}
