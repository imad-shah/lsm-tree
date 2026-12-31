//! Compacts chosen tables into a level, and checks which versions end up in which table. The
//! second half checks the compactions that run by themselves after a flush.
//!
//! A table is written as the versions in it. `50@9` is a value for key 50 at seq 9, and `50@9x`
//! is a tombstone. Keys always have two digits, so they sort like numbers:
//!
//! ```text
//! (0, "10@9 50@7x")     a table in level 0 with a value and a tombstone
//! ```

use super::*;
use crate::test_util::{ikey, val};
use tempfile::{TempDir, tempdir};

/// Reads one version like `50@9` or `50@9x`. Its value is the text itself
fn parse(version: &str) -> (InternalKey, Entry) {
    let (key, seq) = version.split_once('@').unwrap();
    match seq.strip_suffix('x') {
        Some(seq) => (ikey(key.as_bytes(), seq.parse().unwrap()), Entry::Tombstone),
        None => (
            ikey(key.as_bytes(), seq.parse().unwrap()),
            val(version.as_bytes()),
        ),
    }
}

/// The opposite of [`parse`]
fn show(record: &Record) -> String {
    let key = String::from_utf8(record.key.user_key.clone()).unwrap();
    match &record.entry {
        Entry::Value(value) => {
            let version = format!("{key}@{}", record.key.seq);
            assert_eq!(value, version.as_bytes(), "the wrong value for {version}");
            version
        }
        Entry::Tombstone => format!("{key}@{}x", record.key.seq),
    }
}

/// Opens an engine on tables that were written by hand
///
/// Also returns their file numbers, in the order they were given.
fn engine_with(tables: &[(u8, &str)]) -> (TempDir, Engine, Vec<u64>) {
    let dir = tempdir().unwrap();
    let (mut eng, _) = Engine::open(dir.path()).unwrap();
    let mut numbers = Vec::new();
    let mut last_seq = 0;
    for (level, versions) in tables {
        let number = eng.manifest.take_file_number().unwrap();
        let mut builder = SsTableBuilder::new(&eng.table_path(number), BLOCK_SIZE_TARGET).unwrap();
        for version in versions.split_whitespace() {
            let (key, entry) = parse(version);
            last_seq = last_seq.max(key.seq);
            builder.add(&key, &entry).unwrap();
        }
        let meta = FileMeta::new(number, *level, builder.finish().unwrap());
        let edit = VersionEdit {
            new_files: vec![meta],
            ..Default::default()
        };
        eng.manifest.append(edit, last_seq).unwrap();
        numbers.push(number);
    }
    drop(eng);
    let (eng, _) = Engine::open(dir.path()).unwrap();
    (dir, eng, numbers)
}

/// What each table in `level` holds, in the order the level keeps them
fn tables_in(eng: &Engine, level: usize) -> Vec<String> {
    eng.sstables
        .level(level)
        .iter()
        .map(|handle| {
            let versions: Vec<_> = SsTableIter::new(Arc::clone(&handle.reader))
                .map(|record| show(&record.unwrap()))
                .collect();
            versions.join(" ")
        })
        .collect()
}

/// The file numbers of the tables in `level`
fn numbers_in(eng: &Engine, level: usize) -> Vec<u64> {
    eng.sstables
        .level(level)
        .iter()
        .map(|handle| handle.meta.file_number)
        .collect()
}

/// The newest value of `key`, as text
fn get(eng: &Engine, key: &str) -> Option<String> {
    eng.get(key.as_bytes())
        .unwrap()
        .map(|value| String::from_utf8(value).unwrap())
}

/// The file number of every table in the data folder, smallest first
fn tables_on_disk(dir: &TempDir) -> Vec<u64> {
    let mut numbers: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .filter_map(
            |entry| match filenames::parse(entry.unwrap().file_name().to_str().unwrap()) {
                Some(FileKind::SsTable(n)) => Some(n),
                _ => None,
            },
        )
        .collect();
    numbers.sort_unstable();
    numbers
}

/// The file numbers the engine reads from, smallest first
fn live_numbers(eng: &Engine) -> Vec<u64> {
    let mut numbers: Vec<_> = eng.sstables.iter().map(|h| h.meta.file_number).collect();
    numbers.sort_unstable();
    numbers
}

/// Checks that the engine, the manifest and the data folder all have the same tables, and that
/// a reopen gives the same levels
fn check_saved(dir: &TempDir, eng: Engine) {
    let mut in_manifest: Vec<_> = eng.manifest.files().iter().map(|f| f.file_number).collect();
    in_manifest.sort_unstable();
    assert_eq!(live_numbers(&eng), in_manifest);
    assert_eq!(live_numbers(&eng), tables_on_disk(dir));

    let before: Vec<_> = (0..levels::NUM_LEVELS)
        .map(|level| tables_in(&eng, level))
        .collect();
    drop(eng);
    let (eng, _) = Engine::open(dir.path()).unwrap();
    for (level, tables) in before.iter().enumerate() {
        assert_eq!(&tables_in(&eng, level), tables, "level {level}");
    }
}

#[test]
fn only_the_chosen_tables_are_rewritten() {
    let (dir, mut eng, t) = engine_with(&[
        (0, "10@30 50@34"),
        (0, "80@40 90@41"),
        (1, "05@3 09@4"),
        (1, "40@8 70@9"),
        (1, "75@5 95@6"),
        (2, "20@1 60@2"),
    ]);

    let outcome = eng.compact(&[t[0], t[3]], 1, 41).unwrap();

    assert!(outcome.cleanup_failures.is_empty());
    assert_eq!(numbers_in(&eng, 0), [t[1]]);
    assert_eq!(
        tables_in(&eng, 1),
        ["05@3 09@4", "10@30 40@8 50@34 70@9", "75@5 95@6"]
    );
    assert_eq!(numbers_in(&eng, 1)[0], t[2]);
    assert_eq!(numbers_in(&eng, 1)[2], t[4]);
    assert_eq!(numbers_in(&eng, 2), [t[5]]);
    for number in [t[0], t[3]] {
        assert!(!eng.table_path(number).exists(), "table {number}");
    }
    check_saved(&dir, eng);
}

#[test]
fn a_version_hidden_by_a_newer_one_is_dropped() {
    let (dir, mut eng, t) = engine_with(&[(0, "50@5"), (0, "50@9"), (1, "50@2 60@1")]);
    eng.compact(&t, 1, 9).unwrap();
    assert_eq!(tables_in(&eng, 0).len(), 0);
    assert_eq!(tables_in(&eng, 1), ["50@9 60@1"]);
    check_saved(&dir, eng);
}

#[test]
fn the_output_is_cut_once_it_reaches_the_target_size() {
    let (dir, mut eng, t) = engine_with(&[(0, "10@5 30@6 50@7"), (1, "20@1 40@2")]);
    // any table is past this after one record
    eng.table_size_target = 1;
    eng.compact(&t, 1, 7).unwrap();
    assert_eq!(tables_in(&eng, 1), ["10@5", "20@1", "30@6", "40@2", "50@7"]);
    check_saved(&dir, eng);
}

#[test]
fn a_table_exactly_at_the_target_size_is_full() {
    // every record is the same size, so this is what any two of them take
    let dir = tempdir().unwrap();
    let mut builder = SsTableBuilder::new(&dir.path().join("two"), BLOCK_SIZE_TARGET).unwrap();
    for version in ["10@1", "20@2"] {
        let (key, entry) = parse(version);
        builder.add(&key, &entry).unwrap();
    }
    let two = builder.estimated_size();

    for (target, want) in [
        (two, vec!["10@1 20@2", "30@3 40@4"]),
        (two + 1, vec!["10@1 20@2 30@3", "40@4"]),
    ] {
        let (_dir, mut eng, t) = engine_with(&[(0, "10@1 20@2 30@3 40@4")]);
        eng.table_size_target = target;
        eng.compact(&t, 1, 4).unwrap();
        assert_eq!(tables_in(&eng, 1), want);
    }
}

#[test]
fn versions_of_one_key_are_never_split_across_tables() {
    let (dir, mut eng, t) = engine_with(&[(0, "40@30 50@34"), (0, "50@38"), (1, "50@20 60@3")]);
    eng.table_size_target = 1;
    // a snapshot at 25 still needs 50@20
    eng.compact(&t, 1, 25).unwrap();
    assert_eq!(tables_in(&eng, 1), ["40@30", "50@38 50@34 50@20", "60@3"]);
    check_saved(&dir, eng);
}

#[test]
fn a_tombstone_stays_while_a_deeper_table_has_the_key() {
    // the second time, the key is further down than the next level
    for deeper in [2, 5] {
        let (dir, mut eng, t) = engine_with(&[(0, "40@30x"), (1, "40@8"), (deeper, "40@2")]);
        eng.compact(&t[..2], 1, 30).unwrap();
        assert_eq!(tables_in(&eng, 1), ["40@30x"]);
        assert_eq!(get(&eng, "40"), None);
        check_saved(&dir, eng);
    }
}

#[test]
fn a_tombstone_stays_if_a_deeper_range_covers_the_key() {
    let (_dir, mut eng, t) = engine_with(&[(0, "40@30x"), (1, "40@8"), (2, "10@1 90@2")]);
    eng.compact(&t[..2], 1, 30).unwrap();
    assert_eq!(tables_in(&eng, 1), ["40@30x"]);
}

#[test]
fn a_tombstone_goes_if_the_key_is_in_a_gap_between_deeper_tables() {
    let (_dir, mut eng, t) = engine_with(&[
        (0, "40@30x 60@31"),
        (1, "40@8"),
        (2, "10@1 30@2"),
        (2, "50@3 90@4"),
    ]);
    eng.compact(&t[..2], 1, 31).unwrap();
    assert_eq!(tables_in(&eng, 1), ["60@31"]);
}

#[test]
fn a_tombstone_ignores_tables_in_shallower_levels() {
    let (dir, mut eng, t) = engine_with(&[(0, "40@50"), (1, "40@30x"), (2, "40@2 60@1")]);
    eng.compact(&t[1..], 2, 50).unwrap();
    assert_eq!(tables_in(&eng, 0), ["40@50"]);
    assert_eq!(tables_in(&eng, 2), ["60@1"]);
    assert_eq!(get(&eng, "40"), Some("40@50".to_owned()));
    check_saved(&dir, eng);
}

#[test]
fn a_tombstone_a_snapshot_cant_see_yet_stays_even_at_the_bottom() {
    let (_dir, mut eng, t) = engine_with(&[(0, "40@20x"), (1, "40@8"), (2, "40@3")]);
    eng.compact(&t, 2, 10).unwrap();
    assert_eq!(tables_in(&eng, 2), ["40@20x 40@8"]);
    assert_eq!(get(&eng, "40"), None);
}

#[test]
fn a_compaction_that_drops_everything_writes_no_table() {
    let (dir, mut eng, t) = engine_with(&[(0, "40@30x"), (1, "40@8")]);
    eng.compact(&t, 1, 30).unwrap();
    assert!(live_numbers(&eng).is_empty());
    assert!(tables_on_disk(&dir).is_empty());
    check_saved(&dir, eng);
}

#[test]
fn choosing_no_tables_does_nothing() {
    let (dir, mut eng, t) = engine_with(&[(0, "40@30")]);
    let manifest = dir
        .path()
        .join(filenames::manifest_name(eng.manifest.manifest_number()));
    let before = fs::read(&manifest).unwrap();
    eng.compact(&[], 1, 30).unwrap();
    assert_eq!(numbers_in(&eng, 0), t);
    assert_eq!(fs::read(&manifest).unwrap(), before);
}

#[test]
fn a_choice_that_would_overlap_changes_nothing() {
    // the level 1 table was left out, and both would hold 50
    let (dir, mut eng, t) = engine_with(&[(0, "10@30 50@34"), (1, "50@8 70@9")]);
    let result = eng.compact(&t[..1], 1, 34);
    assert!(
        matches!(
            result,
            Err(EngineError::Levels(LevelsError::Overlap { level: 1, .. }))
        ),
        "got {result:?}"
    );
    assert_eq!(live_numbers(&eng), t);
    assert_eq!(get(&eng, "50"), Some("50@34".to_owned()));
    drop(eng);

    let (eng, _) = Engine::open(dir.path()).unwrap();
    assert_eq!(live_numbers(&eng), t);
    check_saved(&dir, eng);
}

#[test]
fn a_level_that_doesnt_exist_changes_nothing() {
    let (_dir, mut eng, t) = engine_with(&[(0, "10@30")]);
    let result = eng.compact(&t, 7, 30);
    assert!(
        matches!(
            result,
            Err(EngineError::Levels(LevelsError::LevelTooDeep {
                level: 7,
                ..
            }))
        ),
        "got {result:?}"
    );
    assert_eq!(numbers_in(&eng, 0), t);
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "level 0 is only for flushes")]
fn compacting_into_level_0_panics() {
    let (_dir, mut eng, t) = engine_with(&[(0, "50@5"), (0, "50@9")]);
    let _ = eng.compact(&t[..1], 0, 9);
}

#[test]
#[cfg(debug_assertions)]
#[should_panic(expected = "every input has to be a live table")]
fn compacting_a_table_that_isnt_live_panics() {
    let (_dir, mut eng, t) = engine_with(&[(0, "50@5")]);
    let _ = eng.compact(&[t[0], 999], 1, 5);
}

#[test]
fn a_damaged_input_changes_nothing() {
    let (dir, mut eng, t) = engine_with(&[(0, "10@30 50@34"), (1, "40@8 70@9")]);
    let path = eng.table_path(t[1]);
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 0xff;
    fs::write(&path, bytes).unwrap();

    let result = eng.compact(&t, 1, 34);
    assert!(
        matches!(result, Err(EngineError::Read(_))),
        "got {result:?}"
    );
    assert_eq!(live_numbers(&eng), t);
    assert_eq!(get(&eng, "10"), Some("10@30".to_owned()));
    for number in t {
        assert!(tables_on_disk(&dir).contains(&number), "table {number}");
    }
}

#[test]
fn an_edit_that_cant_be_saved_changes_nothing_and_a_retry_works() {
    let (dir, mut eng, t) = engine_with(&[(0, "10@30 50@34"), (1, "40@8 70@9")]);
    eng.manifest.break_log();
    let result = eng.compact(&t, 1, 34);
    assert!(
        matches!(result, Err(EngineError::Manifest(_))),
        "got {result:?}"
    );
    assert_eq!(live_numbers(&eng), t);
    assert_eq!(tables_in(&eng, 0), ["10@30 50@34"]);
    assert_eq!(tables_in(&eng, 1), ["40@8 70@9"]);

    eng.compact(&t, 1, 34).unwrap();
    assert!(tables_in(&eng, 0).is_empty());
    assert_eq!(tables_in(&eng, 1), ["10@30 40@8 50@34 70@9"]);
    drop(eng);
    // the reopen deletes what the failed attempt left behind
    let (eng, _) = Engine::open(dir.path()).unwrap();
    check_saved(&dir, eng);
}

#[test]
fn a_stopped_engine_refuses_to_compact() {
    let (_dir, mut eng, t) = engine_with(&[(0, "40@30")]);
    eng.stopped = Some(io::ErrorKind::StorageFull);
    assert!(matches!(
        eng.compact(&t, 1, 30),
        Err(EngineError::Stopped { .. })
    ));
    assert_eq!(numbers_in(&eng, 0), t);
}

#[test]
fn compact_all_merges_every_level_into_the_deepest_one_in_use() {
    let (dir, mut eng, _) = engine_with(&[
        (0, "20@9x 50@8"),
        (0, "50@10"),
        (1, "10@5 30@6"),
        (3, "20@1 90@2"),
    ]);
    eng.compact_all(10).unwrap();
    assert_eq!(tables_in(&eng, 3), ["10@5 30@6 50@10 90@2"]);
    assert_eq!(live_numbers(&eng).len(), 1);
    check_saved(&dir, eng);
}

#[test]
fn compact_all_never_leaves_tables_in_level_0() {
    let (dir, mut eng, _) = engine_with(&[(0, "10@1 50@2"), (0, "50@3")]);
    eng.table_size_target = 1;
    eng.compact_all(3).unwrap();
    assert!(tables_in(&eng, 0).is_empty());
    assert_eq!(tables_in(&eng, 1), ["10@1", "50@3"]);
    check_saved(&dir, eng);
}

/// Writes one version of each key and flushes them into one table. `50` is a value and `50x` is a
/// tombstone, at the next seqs in order
fn flush_table(eng: &mut Engine, keys: &str) -> FlushOutcome {
    put_all(eng, keys);
    eng.flush().unwrap()
}

/// Same as [`flush_table`] without the flush
fn put_all(eng: &mut Engine, keys: &str) {
    for key in keys.split_whitespace() {
        match key.strip_suffix('x') {
            Some(key) => eng.remove(key.as_bytes()).unwrap(),
            None => {
                let value = format!("{key}@{}", eng.seq + 1);
                eng.put(key.into(), value.into_bytes()).unwrap();
            }
        }
    }
}

/// Damages the first block of a table, and returns the bytes from before
fn damage(eng: &Engine, file_number: u64) -> Vec<u8> {
    let path = eng.table_path(file_number);
    let good = fs::read(&path).unwrap();
    let mut bytes = good.clone();
    bytes[0] ^= 0xff;
    fs::write(&path, bytes).unwrap();
    good
}

#[test]
fn the_fourth_flush_compacts_level_0() {
    let (dir, mut eng, _) = engine_with(&[(1, "20@1 90@2")]);
    for keys in ["10 50", "50 60", "20 50x"] {
        flush_table(&mut eng, keys);
    }
    assert_eq!(tables_in(&eng, 0), ["10@3 50@4", "50@5 60@6", "20@7 50@8x"]);
    assert_eq!(tables_in(&eng, 1), ["20@1 90@2"]);

    let outcome = flush_table(&mut eng, "60 70");

    assert!(outcome.cleanup_failures.is_empty());
    assert!(eng.compaction_error().is_none());
    assert!(tables_in(&eng, 0).is_empty());
    assert_eq!(tables_in(&eng, 1), ["10@3 20@7 60@9 70@10 90@2"]);
    check_saved(&dir, eng);
}

#[test]
fn a_full_memtable_compacts_too() {
    let (dir, mut eng, _) = engine_with(&[(0, "10@1 50@2"), (0, "20@3 50@4"), (0, "50@5")]);
    put_all(&mut eng, "50");
    eng.memtable_limit = 1;
    put_all(&mut eng, "50");
    assert!(tables_in(&eng, 0).is_empty());
    assert_eq!(tables_in(&eng, 1), ["10@1 20@3 50@6"]);
    assert_eq!(get(&eng, "50"), Some("50@7".to_owned()));
    check_saved(&dir, eng);
}

#[test]
fn a_flush_doesnt_compact_if_its_turned_off() {
    let (_dir, mut eng, _) = engine_with(&[(0, "10@1"), (0, "10@2"), (0, "10@3")]);
    eng.auto_compact = false;
    flush_table(&mut eng, "10");
    assert_eq!(tables_in(&eng, 0), ["10@1", "10@2", "10@3", "10@4"]);
}

#[test]
fn nothing_happens_if_no_level_needs_it() {
    let (dir, mut eng, t) = engine_with(&[(0, "10@4"), (0, "10@5"), (1, "10@2"), (2, "10@1")]);
    let manifest = dir
        .path()
        .join(filenames::manifest_name(eng.manifest.manifest_number()));
    let before = fs::read(&manifest).unwrap();
    eng.compact_if_needed().unwrap();
    assert_eq!(live_numbers(&eng), t);
    assert_eq!(fs::read(&manifest).unwrap(), before);
}

#[test]
fn a_table_that_overlaps_nothing_moves_without_being_rewritten() {
    let (dir, mut eng, t) = engine_with(&[
        (1, "05@1 09@2"),
        (1, "60@3"),
        // a merge would drop both 20@4 and the tombstone
        (0, "10@6 20@5x 20@4"),
        (0, "30@7"),
        (0, "40@8"),
    ]);
    let before = fs::read(eng.table_path(t[2])).unwrap();

    flush_table(&mut eng, "50");

    assert_eq!(numbers_in(&eng, 1), [t[0], t[2], t[1]]);
    assert_eq!(tables_in(&eng, 1)[1], "10@6 20@5x 20@4");
    assert!(eng.sstables.level(1).iter().all(|h| h.meta.level == 1));
    assert_eq!(fs::read(eng.table_path(t[2])).unwrap(), before);
    assert_eq!(tables_in(&eng, 0), ["30@7", "40@8", "50@9"]);
    check_saved(&dir, eng);
}

#[test]
fn a_table_can_move_out_of_a_deeper_level_too() {
    let (dir, mut eng, t) = engine_with(&[(1, "10@3 20@4"), (1, "50@5 60@6"), (2, "30@1 40@2")]);
    let level_1: u64 = eng.sstables.level(1).iter().map(|h| h.meta.file_size).sum();
    eng.picker = Picker::new(level_1);
    eng.compact_if_needed().unwrap();
    assert_eq!(numbers_in(&eng, 1), [t[1]]);
    assert_eq!(numbers_in(&eng, 2), [t[0], t[2]]);
    check_saved(&dir, eng);
}

#[test]
fn it_compacts_until_every_level_is_below_its_limit() {
    let (dir, mut eng, _) = engine_with(&[
        (2, "20@1 40@2"),
        (1, "20@3 30@4"),
        (0, "10@5 90@6"),
        (0, "10@7 90@8"),
        (0, "10@9 90@10"),
    ]);
    // the limits are 1, 10, 100 and 1000 bytes, so the first level with room is 4
    eng.picker = Picker::new(1);
    flush_table(&mut eng, "50");
    for level in 0..4 {
        assert!(tables_in(&eng, level).is_empty(), "level {level}");
    }
    assert_eq!(tables_in(&eng, 4), ["10@9 20@3 30@4 40@2 50@11 90@10"]);
    check_saved(&dir, eng);
}

#[test]
fn a_failed_compaction_doesnt_fail_the_write_and_the_next_flush_retries() {
    let (dir, mut eng, t) = engine_with(&[(0, "10@1 50@2"), (0, "20@3 50@4"), (0, "50@5")]);
    let good = damage(&eng, t[0]);
    put_all(&mut eng, "50");
    eng.memtable_limit = 1;
    // this flushes, and then the compaction fails
    put_all(&mut eng, "60");
    assert!(
        matches!(eng.compaction_error(), Some(EngineError::Read(_))),
        "got {:?}",
        eng.compaction_error()
    );
    assert_eq!(numbers_in(&eng, 0).len(), 4);
    assert_eq!(numbers_in(&eng, 0)[..3], t);
    assert_eq!(tables_on_disk(&dir), live_numbers(&eng));
    assert_eq!(get(&eng, "50"), Some("50@6".to_owned()));
    assert_eq!(get(&eng, "60"), Some("60@7".to_owned()));

    // compacting would work now, but a write that doesn't flush leaves it alone
    fs::write(eng.table_path(t[0]), good).unwrap();
    eng.memtable_limit = MEMTABLE_SIZE_LIMIT;
    put_all(&mut eng, "70");
    assert_eq!(numbers_in(&eng, 0).len(), 4);
    assert!(eng.compaction_error().is_some());

    eng.flush().unwrap();
    assert!(eng.compaction_error().is_none());
    // the new table starts past the others, so it stays
    assert_eq!(tables_in(&eng, 0), ["60@7 70@8"]);
    assert_eq!(tables_in(&eng, 1), ["10@1 20@3 50@6"]);
    check_saved(&dir, eng);
}

#[test]
fn a_failure_keeps_the_compactions_before_it() {
    let (dir, mut eng, t) = engine_with(&[
        (2, "15@1"),
        (1, "10@2 20@3"),
        (0, "60@4 70@5"),
        (0, "60@6 70@7"),
        (0, "60@8 70@9"),
    ]);
    damage(&eng, t[1]);
    // level 1 is just below its limit. once level 0 merges into it, it's the damaged table's turn
    eng.picker = Picker::new(eng.sstables.level(1)[0].meta.file_size + 1);
    flush_table(&mut eng, "60");
    assert!(
        matches!(eng.compaction_error(), Some(EngineError::Read(_))),
        "got {:?}",
        eng.compaction_error()
    );
    assert!(numbers_in(&eng, 0).is_empty());
    assert_eq!(numbers_in(&eng, 1).len(), 2);
    assert_eq!(numbers_in(&eng, 1)[0], t[1]);
    assert_eq!(numbers_in(&eng, 2), [t[0]]);
    assert_eq!(get(&eng, "60"), Some("60@10".to_owned()));
    assert_eq!(get(&eng, "70"), Some("70@9".to_owned()));
    assert_eq!(tables_on_disk(&dir), live_numbers(&eng));

    let live = live_numbers(&eng);
    drop(eng);
    let (eng, _) = Engine::open(dir.path()).unwrap();
    assert_eq!(live_numbers(&eng), live);
}

#[test]
fn a_flush_reports_old_tables_it_couldnt_delete() {
    let (_dir, mut eng, t) = engine_with(&[(0, "10@1"), (0, "10@2"), (0, "10@3")]);
    // the open file is still readable, so only the delete fails
    let path = eng.table_path(t[1]);
    fs::remove_file(&path).unwrap();
    let outcome = flush_table(&mut eng, "10");
    assert!(eng.compaction_error().is_none());
    let failed: Vec<_> = outcome.cleanup_failures.iter().map(|(p, _)| p).collect();
    assert_eq!(failed, [&path]);
}

#[test]
fn a_compaction_that_cant_write_deletes_the_tables_it_made() {
    let (dir, mut eng, t) = engine_with(&[(0, "10@1 20@2 30@3 40@4")]);
    eng.table_size_target = 1;
    // it writes two tables, and then the third number is already used by another file
    let taken = eng.manifest.take_file_number().unwrap() + 3;
    fs::write(eng.table_path(taken), b"taken").unwrap();
    let result = eng.compact(&t, 1, 4);
    assert!(
        matches!(result, Err(EngineError::Build(_))),
        "got {result:?}"
    );
    assert_eq!(live_numbers(&eng), t);
    // the other file isn't this compaction's to delete
    assert_eq!(tables_on_disk(&dir), [t[0], taken]);
    assert_eq!(fs::read(eng.table_path(taken)).unwrap(), b"taken");
}

#[test]
fn a_compaction_that_cant_read_deletes_the_table_it_was_writing() {
    let (dir, mut eng, _) = engine_with(&[]);
    for key in ["10", "20", "30"] {
        // each value fills a block
        eng.put(key.into(), vec![b'.'; 5000]).unwrap();
    }
    eng.flush().unwrap();
    let t = live_numbers(&eng);
    let path = eng.table_path(t[0]);
    let mut bytes = fs::read(&path).unwrap();
    // inside the second block, so the first record was already written
    bytes[6000] ^= 0xff;
    fs::write(&path, bytes).unwrap();

    let result = eng.compact(&t, 1, 3);
    assert!(
        matches!(result, Err(EngineError::Read(_))),
        "got {result:?}"
    );
    assert_eq!(tables_on_disk(&dir), t);
}

#[test]
fn a_choice_that_would_overlap_leaves_no_files() {
    let (dir, mut eng, t) = engine_with(&[(0, "10@30 50@34"), (1, "50@8 70@9")]);
    let result = eng.compact(&t[..1], 1, 34);
    assert!(
        matches!(result, Err(EngineError::Levels(_))),
        "got {result:?}"
    );
    assert_eq!(tables_on_disk(&dir), t);
}

#[test]
fn new_tables_stay_if_the_edit_might_be_on_disk() {
    let (dir, mut eng, t) = engine_with(&[(0, "10@30 50@34"), (1, "40@8 70@9")]);
    eng.manifest.break_log();
    assert!(matches!(
        eng.compact(&t, 1, 34),
        Err(EngineError::Manifest(_))
    ));
    assert_eq!(live_numbers(&eng), t);
    let on_disk = tables_on_disk(&dir);
    assert_eq!(on_disk.len(), 3);
    assert_eq!(on_disk[..2], t);
}

#[test]
fn a_move_that_cant_be_saved_changes_nothing_and_a_retry_works() {
    let (dir, mut eng, t) = engine_with(&[(0, "10@1"), (0, "20@2"), (0, "30@3"), (0, "40@4")]);
    eng.manifest.break_log();
    let result = eng.compact_if_needed();
    assert!(
        matches!(result, Err(EngineError::Manifest(_))),
        "got {result:?}"
    );
    assert_eq!(numbers_in(&eng, 0), t);
    assert_eq!(tables_on_disk(&dir), t);

    eng.compact_if_needed().unwrap();
    assert_eq!(numbers_in(&eng, 0), t[1..]);
    assert_eq!(numbers_in(&eng, 1), t[..1]);
    check_saved(&dir, eng);
}

#[test]
fn a_stopped_engine_moves_nothing() {
    let (_dir, mut eng, t) = engine_with(&[(0, "10@1"), (0, "20@2"), (0, "30@3"), (0, "40@4")]);
    eng.stopped = Some(io::ErrorKind::StorageFull);
    assert!(matches!(
        eng.compact_if_needed(),
        Err(EngineError::Stopped { .. })
    ));
    assert_eq!(numbers_in(&eng, 0), t);
}
