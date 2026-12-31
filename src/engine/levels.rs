//! The live tables grouped into levels
//!
//! Level 0 holds tables straight from a flush, so their key ranges can overlap. In
//! every deeper level, the key ranges are non-overlapping.
//!
//! ```text
//! L0   #8 [30 ............ 80]          newest
//!      #7 [10 ....... 50]               oldest
//!
//! L1   #3 [1..20]  #4 [21..45]  #5 [46..75]  #6 [76..99]
//! ```
//!
//! For any key, a shallower level (like level 1) always holds newer versions
//! than a deeper one (like level 5). The same applies for a newer table in level 0
//! over an older one. So a lookup from level 0 goes from newest to oldest and stops
//! at the first version it can see.

use super::SsTableHandle;
use crate::entry::Entry;
use crate::keys::InternalKey;
use crate::sstable::SsTableReaderError;

/// How many levels there are (deepest one is level 6)
pub(crate) const NUM_LEVELS: usize = 7;

/// Why a set of tables can't be arranged into levels
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LevelsError {
    /// A table's level is past the deepest one
    LevelTooDeep {
        /// Which table
        file_number: u64,
        /// The level it has
        level: u8,
    },
    /// Two tables below level 0 cover the same user key
    Overlap {
        /// The level they're both in
        level: u8,
        /// File number of the table with the smaller first key
        left: u64,
        /// File number of the table with the bigger first key
        right: u64,
    },
}

/// Every live table, grouped by level
#[derive(Default)]
pub(crate) struct Levels {
    /// The index represents level.
    /// Level 0 is sorted by file number, and the rest by key.
    levels: [Vec<SsTableHandle>; NUM_LEVELS],
}

impl Levels {
    /// Arranges `tables` by the level in their metadata. They can come in any order.
    ///
    /// In level 0, a higher file number means a newer table.
    ///
    /// # Errors
    ///
    /// - [`LevelsError::LevelTooDeep`] if a table's level isn't below [`NUM_LEVELS`]
    /// - [`LevelsError::Overlap`] if two tables in the same level cover the same user key.
    ///   Level 0 is allowed to overlap
    pub(crate) fn from_tables(tables: Vec<SsTableHandle>) -> Result<Self, LevelsError> {
        let mut store = Self::default();
        for table in tables {
            let file_level = table.meta.level as usize;
            if file_level >= NUM_LEVELS {
                return Err(LevelsError::LevelTooDeep {
                    file_number: table.meta.file_number,
                    level: table.meta.level,
                });
            }
            store.levels[file_level].push(table);
        }
        store.levels[0].sort_by_key(|a| a.meta.file_number);
        for level in 1..NUM_LEVELS {
            store.levels[level].sort_by(|a, b| a.meta.smallest.cmp(&b.meta.smallest));
            if let Some((left, right)) = store.find_overlap(level) {
                return Err(LevelsError::Overlap {
                    level: level as u8,
                    left,
                    right,
                });
            }
        }
        Ok(store)
    }

    /// The file numbers of the first two tables in `level` that cover the same user key, if any.
    fn find_overlap(&self, level: usize) -> Option<(u64, u64)> {
        self.levels[level]
            .windows(2)
            .map(|pair| (&pair[0].meta, &pair[1].meta))
            .find(|(left, right)| right.smallest.user_key <= left.largest.user_key)
            .map(|(left, right)| (left.file_number, right.file_number))
    }

    /// Adds a table that was just flushed, as the newest one in level 0
    pub(crate) fn push_flushed(&mut self, table: SsTableHandle) {
        self.levels[0].push(table);
    }

    /// Finds the newest version of `target.user_key` with a seq at or below `target.seq`.
    ///
    /// A tombstone is returned like any other version. `None` means no table has a version the
    /// reader can see.
    ///
    /// # Errors
    ///
    /// Returns the [`SsTableReaderError`] if a table can't be read. It never moves on to an
    /// older table after an error, since that could return an old value
    pub(crate) fn get(&self, target: &InternalKey) -> Result<Option<Entry>, SsTableReaderError> {
        if let Some(entry) = self.search_level_zero(target)? {
            return Ok(Some(entry));
        }
        for handles in &self.levels[1..] {
            if let Some(entry) = search_level(target, handles)? {
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }

    /// Same as [`Levels::get`] for level 0 only, going from the newest table to the oldest
    fn search_level_zero(&self, target: &InternalKey) -> Result<Option<Entry>, SsTableReaderError> {
        for handle in self.levels[0].iter().rev() {
            if !handle.meta.covers(&target.user_key) {
                continue;
            }
            if let Some(entry) = handle.reader.get(target)? {
                return Ok(Some(entry));
            }
        }
        Ok(None)
    }

    /// The tables in `level`. Level 0 goes from oldest to newest, and the rest go by key
    ///
    /// # Panics
    ///
    /// Panics if `level` isn't below [`NUM_LEVELS`]
    pub(crate) fn level(&self, level: usize) -> &[SsTableHandle] {
        &self.levels[level]
    }

    /// Every table, starting from level 0
    pub(crate) fn iter(&self) -> impl Iterator<Item = &SsTableHandle> {
        self.levels.iter().flatten()
    }

    /// The deepest level that has tables, or `None` if there are no tables at all
    pub(crate) fn deepest_level(&self) -> Option<usize> {
        self.levels.iter().rposition(|level| !level.is_empty())
    }
}

/// Same as [`Levels::get`] for a single level after 0, whose tables are `handles`.
///
/// Returns None if the key falls in a gap between two tables.
fn search_level(
    target: &InternalKey,
    handles: &[SsTableHandle],
) -> Result<Option<Entry>, SsTableReaderError> {
    let idx = handles.partition_point(|h| h.meta.largest.user_key < target.user_key);
    match handles.get(idx) {
        Some(handle) if handle.meta.covers(&target.user_key) => handle.reader.get(target),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::version_edit::FileMeta;
    use crate::keys::SeqNum;
    use crate::sstable::SsTableBuilder;
    use crate::test_util::{ikey, open_reader, val};
    use std::fs;
    use std::sync::Arc;
    use tempfile::tempdir;

    /// A seq above everything the tests write
    const LATEST: SeqNum = 1000;

    /// A user key that sorts the same way as `n`
    fn key(n: u32) -> Vec<u8> {
        format!("{n:03}").into_bytes()
    }

    /// Builds a table from `(key, seq)` pairs, which have to be in internal key order. Every
    /// value says which version it is, like `50@9`
    fn table(level: u8, file_number: u64, versions: &[(u32, SeqNum)]) -> SsTableHandle {
        let entries: Vec<_> = versions
            .iter()
            .map(|&(k, seq)| (k, seq, version(k, seq)))
            .collect();
        table_of(level, file_number, &entries)
    }

    /// Same as [`table`], with any entries
    fn table_of(level: u8, file_number: u64, entries: &[(u32, SeqNum, Entry)]) -> SsTableHandle {
        build(level, file_number, entries, false)
    }

    /// Same as [`table`], but its only data block is damaged
    fn corrupt_table(level: u8, file_number: u64, versions: &[(u32, SeqNum)]) -> SsTableHandle {
        let entries: Vec<_> = versions
            .iter()
            .map(|&(k, seq)| (k, seq, version(k, seq)))
            .collect();
        build(level, file_number, &entries, true)
    }

    fn build(
        level: u8,
        file_number: u64,
        entries: &[(u32, SeqNum, Entry)],
        corrupt: bool,
    ) -> SsTableHandle {
        let dir = tempdir().unwrap();
        let path = dir.path().join("table");
        let mut builder = SsTableBuilder::new(&path, 4096).unwrap();
        for (k, seq, entry) in entries {
            builder.add(&ikey(&key(*k), *seq), entry).unwrap();
        }
        let meta = FileMeta::new(file_number, level, builder.finish().unwrap());
        if corrupt {
            let mut bytes = fs::read(&path).unwrap();
            bytes[0] ^= 0xff;
            fs::write(&path, bytes).unwrap();
        }
        // the open file stays readable after the folder is deleted
        let reader = Arc::new(open_reader(&path).unwrap());
        SsTableHandle { meta, reader }
    }

    fn version(k: u32, seq: SeqNum) -> Entry {
        val(format!("{k}@{seq}").as_bytes())
    }

    fn levels(tables: Vec<SsTableHandle>) -> Levels {
        Levels::from_tables(tables).unwrap()
    }

    fn get(levels: &Levels, k: u32, seq: SeqNum) -> Option<Entry> {
        levels.get(&ikey(&key(k), seq)).unwrap()
    }

    fn numbers(tables: &[SsTableHandle]) -> Vec<u64> {
        tables.iter().map(|t| t.meta.file_number).collect()
    }

    #[test]
    fn no_tables_means_empty_levels_and_no_hits() {
        let levels = levels(vec![]);
        for level in 0..NUM_LEVELS {
            assert!(levels.level(level).is_empty());
        }
        assert_eq!(levels.iter().count(), 0);
        assert_eq!(get(&levels, 50, LATEST), None);
    }

    #[test]
    fn deepest_level_skips_the_empty_ones() {
        assert_eq!(levels(vec![]).deepest_level(), None);
        assert_eq!(
            levels(vec![table(0, 4, &[(50, 1)])]).deepest_level(),
            Some(0)
        );
        let gap = levels(vec![table(0, 4, &[(50, 2)]), table(3, 2, &[(50, 1)])]);
        assert_eq!(gap.deepest_level(), Some(3));
        assert_eq!(
            levels(vec![table(6, 4, &[(50, 1)])]).deepest_level(),
            Some(6)
        );
    }

    #[test]
    fn tables_are_grouped_and_sorted_whatever_order_they_come_in() {
        // file numbers and keys go in opposite directions in level 1
        let levels = levels(vec![
            table(1, 5, &[(10, 1), (20, 1)]),
            table(0, 9, &[(1, 9)]),
            table(1, 3, &[(50, 1), (60, 1)]),
            table(0, 7, &[(90, 7)]),
            table(6, 2, &[(10, 1), (90, 1)]),
            table(1, 4, &[(30, 1), (40, 1)]),
            table(0, 8, &[(50, 8)]),
        ]);
        assert_eq!(numbers(levels.level(0)), [7, 8, 9]);
        assert_eq!(numbers(levels.level(1)), [5, 4, 3]);
        assert_eq!(numbers(levels.level(2)), []);
        assert_eq!(numbers(levels.level(6)), [2]);
    }

    #[test]
    fn iter_gives_every_table_once_starting_from_level_0() {
        let levels = levels(vec![
            table(2, 1, &[(10, 1)]),
            table(1, 3, &[(10, 3)]),
            table(0, 4, &[(10, 4)]),
        ]);
        let got: Vec<_> = levels.iter().map(|t| t.meta.file_number).collect();
        assert_eq!(got, [4, 3, 1]);
    }

    #[test]
    fn the_newest_level_0_table_wins() {
        let levels = levels(vec![
            table(0, 8, &[(30, 8), (50, 9)]),
            table(0, 7, &[(10, 6), (50, 5)]),
        ]);
        assert_eq!(get(&levels, 50, LATEST), Some(version(50, 9)));
        assert_eq!(get(&levels, 10, LATEST), Some(version(10, 6)));
    }

    #[test]
    fn a_flushed_table_becomes_the_newest() {
        let mut levels = levels(vec![table(0, 7, &[(50, 5)]), table(1, 3, &[(50, 1)])]);
        levels.push_flushed(table(0, 8, &[(50, 9)]));
        assert_eq!(numbers(levels.level(0)), [7, 8]);
        assert_eq!(get(&levels, 50, LATEST), Some(version(50, 9)));
    }

    #[test]
    fn a_shallower_level_wins() {
        let levels = levels(vec![
            table(3, 1, &[(50, 1), (60, 1)]),
            table(2, 2, &[(50, 4)]),
        ]);
        assert_eq!(get(&levels, 50, LATEST), Some(version(50, 4)));
        assert_eq!(get(&levels, 60, LATEST), Some(version(60, 1)));
    }

    #[test]
    fn versions_too_new_for_the_reader_send_it_deeper() {
        let levels = levels(vec![
            table(0, 8, &[(50, 9)]),
            table(1, 3, &[(50, 5)]),
            table(2, 1, &[(50, 2)]),
        ]);
        assert_eq!(get(&levels, 50, 9), Some(version(50, 9)));
        assert_eq!(get(&levels, 50, 8), Some(version(50, 5)));
        assert_eq!(get(&levels, 50, 4), Some(version(50, 2)));
        assert_eq!(get(&levels, 50, 1), None);
    }

    #[test]
    fn a_tombstone_is_a_hit_and_hides_deeper_values() {
        for level in [0, 1] {
            let levels = levels(vec![
                table_of(level, 8, &[(50, 9, Entry::Tombstone)]),
                table(2, 3, &[(50, 5)]),
            ]);
            assert_eq!(get(&levels, 50, LATEST), Some(Entry::Tombstone));
            assert_eq!(get(&levels, 50, 8), Some(version(50, 5)));
        }
    }

    #[test]
    fn deeper_levels_find_every_key_and_miss_every_gap() {
        let levels = levels(vec![
            table(1, 3, &[(10, 1), (15, 2), (20, 3)]),
            table(1, 4, &[(30, 4), (35, 5), (40, 6)]),
            table(1, 5, &[(50, 7), (55, 8), (60, 9)]),
        ]);
        let present = [10, 15, 20, 30, 35, 40, 50, 55, 60];
        for (k, seq) in present.into_iter().zip(1..) {
            // the reader's seq is higher than the one in the table's range
            assert_eq!(get(&levels, k, LATEST), Some(version(k, seq)), "key {k}");
            assert_eq!(get(&levels, k, seq), Some(version(k, seq)), "key {k}");
            assert_eq!(get(&levels, k, seq - 1), None, "key {k}");
        }
        for k in [5, 12, 25, 45, 70] {
            assert_eq!(get(&levels, k, LATEST), None, "key {k}");
        }
    }

    #[test]
    fn a_table_whose_range_misses_the_key_is_never_read() {
        for level in [0, 1] {
            // these tables hold key 50, but their metadata says they don't.
            // so finding it means the range was ignored
            let mut ends_early = table(level, 8, &[(10, 9), (50, 9)]);
            ends_early.meta.largest = ikey(&key(30), 9);
            let mut starts_late = table(level, 9, &[(50, 9), (90, 9)]);
            starts_late.meta.smallest = ikey(&key(70), 9);

            let levels = levels(vec![ends_early, starts_late, table(2, 1, &[(50, 1)])]);
            assert_eq!(get(&levels, 50, LATEST), Some(version(50, 1)));
        }
    }

    #[test]
    fn a_damaged_table_is_an_error_even_if_a_deeper_one_has_the_key() {
        for level in [0, 1] {
            let levels = levels(vec![
                corrupt_table(level, 8, &[(50, 9)]),
                table(2, 3, &[(50, 5)]),
            ]);
            assert!(levels.get(&ikey(&key(50), LATEST)).is_err());
        }
    }

    #[test]
    fn a_hit_never_reads_the_tables_behind_it() {
        let levels = levels(vec![
            table(0, 8, &[(50, 9)]),
            corrupt_table(0, 7, &[(50, 5)]),
            corrupt_table(1, 3, &[(50, 2)]),
        ]);
        assert_eq!(get(&levels, 50, LATEST), Some(version(50, 9)));
    }

    #[test]
    fn overlapping_tables_below_level_0_are_rejected() {
        let result = Levels::from_tables(vec![
            table(2, 4, &[(40, 1), (60, 1)]),
            table(2, 5, &[(10, 1), (45, 2)]),
        ]);
        assert_eq!(
            result.err(),
            Some(LevelsError::Overlap {
                level: 2,
                left: 5,
                right: 4
            })
        );
    }

    #[test]
    fn sharing_only_an_edge_key_is_an_overlap() {
        // 50@9 sorts before 50@5, so comparing the seqs too would let this through
        let result = Levels::from_tables(vec![
            table(1, 4, &[(20, 14), (50, 9)]),
            table(1, 5, &[(50, 5), (80, 2)]),
        ]);
        assert_eq!(
            result.err(),
            Some(LevelsError::Overlap {
                level: 1,
                left: 4,
                right: 5
            })
        );
    }

    #[test]
    fn overlaps_across_levels_and_inside_level_0_are_fine() {
        let result = Levels::from_tables(vec![
            table(0, 8, &[(10, 9), (90, 9)]),
            table(0, 7, &[(10, 8), (90, 8)]),
            table(1, 3, &[(10, 5), (90, 5)]),
            table(2, 1, &[(10, 1), (90, 1)]),
        ]);
        assert!(result.is_ok());
    }

    #[test]
    fn a_level_past_the_deepest_is_rejected() {
        assert!(Levels::from_tables(vec![table(6, 4, &[(10, 1)])]).is_ok());
        for level in [7, u8::MAX] {
            assert_eq!(
                Levels::from_tables(vec![table(level, 4, &[(10, 1)])]).err(),
                Some(LevelsError::LevelTooDeep {
                    file_number: 4,
                    level
                })
            );
        }
    }
}
