//! Chooses which tables to compact next.
//!
//! It only looks at each table's [`FileMeta`] and never touches a file. [`Engine::compact`] does
//! the work.
//!
//! Every level has a score, and a level with a score of 1 or more needs a compaction:
//!
//! ```text
//! level 0     number of tables / 4
//! level 1     total size / 256  MiB
//! level 2     total size / 2.56 GiB      every target is 10x the one before it
//! ...
//! level 6     no score, there's nowhere deeper to go
//! ```
//!
//! Level 0 counts tables because a lookup might have to check all of them. The deeper levels go by
//! size, which limits how much of a level each compaction has to rewrite.
//!
//! [`Engine::compact`]: super::Engine::compact

use super::levels::NUM_LEVELS;
use super::version_edit::FileMeta;

/// How many tables level 0 can have before it needs a compaction
const LEVEL_0_TABLE_LIMIT: usize = 4;
/// The normal size target of level 1, see [`Picker::new`]
pub(crate) const LEVEL_1_SIZE_TARGET: u64 = 256 * 1024 * 1024;
/// How many times bigger each level's target is than the one before it
const LEVEL_SIZE_FACTOR: u64 = 10;

/// What to pass to [`Engine::compact`](super::Engine::compact)
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Compaction {
    /// File numbers of the tables to merge
    pub(crate) file_numbers: Vec<u64>,
    /// One level below the one that needs compaction
    pub(crate) output_level: u8,
}

/// Chooses compactions, and remembers whose turn it is in each level
pub(crate) struct Picker {
    /// Where each level's turns stopped, as the largest user key of the last table chosen there.
    /// Tables get replaced all the time, but a key always means the same place
    largest_keys: [Option<Vec<u8>>; NUM_LEVELS],
    /// How many bytes level 1 can hold, which every deeper target is based on
    level_one_size: u64,
}

impl Picker {
    /// `level_1_target` is how many bytes level 1 can hold before it needs a compaction
    pub(crate) fn new(level_1_target: u64) -> Self {
        Self {
            largest_keys: [const { None }; NUM_LEVELS],
            level_one_size: level_1_target,
        }
    }

    /// Chooses the next compaction, or `None` if every score is below 1
    ///
    /// `tables` has every live table, in the same order as [`Levels::iter`].
    ///
    /// The level with the highest score goes first. If two are equal, it's the shallower one.
    ///
    /// If level 0 is chosen, start with the oldest table and pull in every other level 0 table
    /// that overlaps the combined key range, repeating as the range expands until no more match.
    /// For any deeper level, pick just one table because tables within a deeper level never overlap.
    ///
    /// In either case, also include every table from `level + 1` whose key range overlaps the
    /// tables picked above.
    ///
    /// Deeper levels rotate through their tables in key order, wrapping around to the start. Each
    /// level tracks its own rotation cursor independently, surviving table replacements between
    /// calls. A table's turn is consumed as soon as it is picked. If the compaction fails, the next
    /// call moves on to the next key range.
    ///
    /// Cursors aren't persisted to disk, so a new picker starts from the smallest key.
    ///
    /// [`Levels::iter`]: super::levels::Levels::iter
    pub(crate) fn pick(&mut self, tables: &[&FileMeta]) -> Option<Compaction> {
        let levels = group_by_level(tables);
        let level = self.pick_level(&levels)?;
        let mut chosen = if level == 0 {
            oldest_and_overlapping_level_0(&levels[0])
        } else {
            vec![self.take_turn(level, &levels[level])]
        };

        let (lo, hi) = key_range(&chosen);
        chosen.extend(
            levels[level + 1]
                .iter()
                .filter(|meta| meta.overlaps(lo, hi)),
        );
        Some(Compaction {
            file_numbers: chosen.iter().map(|meta| meta.file_number).collect(),
            output_level: level as u8 + 1,
        })
    }

    /// The level with the highest score, or `None` if they're all below 1
    fn pick_level(&self, levels: &[Vec<&FileMeta>; NUM_LEVELS]) -> Option<usize> {
        let mut scores = [0.0; NUM_LEVELS];
        scores[0] = levels[0].len() as f64 / LEVEL_0_TABLE_LIMIT as f64;
        let mut target = self.level_one_size as f64;
        for level in 1..NUM_LEVELS - 1 {
            let total_size: u64 = levels[level].iter().map(|m| m.file_size).sum();
            scores[level] = total_size as f64 / target;
            target *= LEVEL_SIZE_FACTOR as f64;
        }
        scores
            .iter()
            .enumerate()
            .filter(|&(_, &score)| score >= 1.0)
            // `max_by` returns the last one if there's a tie, so go from deepest to shallowest
            .rev()
            .max_by(|a, b| a.1.total_cmp(b.1))
            .map(|(level, _)| level)
    }

    /// Returns the next table to compact in `level` and advances that level's cursor.
    ///
    /// Picks the first table whose largest key is past the last compacted key, wrapping around
    /// to `tables[0]` if none remain.
    ///
    /// # Panics
    ///
    /// Panics if `tables` is empty.
    fn take_turn<'a>(&mut self, level: usize, tables: &[&'a FileMeta]) -> &'a FileMeta {
        // `None` is smaller than any key, so the first table is chosen on a fresh cursor
        let done = self.largest_keys[level].as_ref();
        let next = tables
            .iter()
            .copied()
            .find(|meta| Some(&meta.largest.user_key) > done)
            .unwrap_or(tables[0]);
        self.largest_keys[level] = Some(next.largest.user_key.clone());
        next
    }
}

/// Splits `tables` by level, keeping their order
fn group_by_level<'a>(tables: &[&'a FileMeta]) -> [Vec<&'a FileMeta>; NUM_LEVELS] {
    let mut levels = [const { Vec::new() }; NUM_LEVELS];
    for &meta in tables {
        levels[meta.level as usize].push(meta);
    }
    levels
}

/// The oldest table in level 0, plus the ones that overlap it
///
/// Each table that joins can make the key range bigger, and then more tables can overlap:
///
/// ```text
/// #20 [40..50]     the oldest, so the range starts as 40..50
/// #21 [20..30]     doesn't overlap yet
/// #22 [30..40]     overlaps, so the range is now 30..50 and #21 joins too
/// ```
fn oldest_and_overlapping_level_0<'a>(level_0: &[&'a FileMeta]) -> Vec<&'a FileMeta> {
    let mut chosen = vec![level_0[0]];
    loop {
        let (lo, hi) = key_range(&chosen);
        let joining: Vec<_> = level_0
            .iter()
            .copied()
            .filter(|meta| meta.overlaps(lo, hi) && !chosen.contains(meta))
            .collect();
        if joining.is_empty() {
            return chosen;
        }
        chosen.extend(joining);
    }
}

/// The smallest and largest user key in `tables`
///
/// # Panics
///
/// Panics if there are no tables
fn key_range<'a>(tables: &[&'a FileMeta]) -> (&'a [u8], &'a [u8]) {
    let lo = tables.iter().map(|meta| &meta.smallest.user_key).min();
    let hi = tables.iter().map(|meta| &meta.largest.user_key).max();
    (
        lo.expect("at least one table"),
        hi.expect("at least one table"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::ikey;

    /// Level 1's target in the tests, so level 2's is 1000 and so on
    const TARGET: u64 = 100;

    /// A table that only exists as metadata, with keys from `first` to `last`
    ///
    /// Newer tables get higher seqs, like in a real engine.
    fn table(level: u8, file_number: u64, (first, last): (u32, u32), file_size: u64) -> FileMeta {
        let seq = match level {
            0 => 1000 + file_number,
            _ => 100 - u64::from(level),
        };
        let key = |n: u32| ikey(format!("{n:02}").as_bytes(), seq);
        FileMeta {
            file_number,
            level,
            file_size,
            smallest: key(first),
            largest: key(last),
            min_seq: seq,
            max_seq: seq,
        }
    }

    /// Level 0 tables with these key ranges, oldest first and numbered from 20
    fn level_0(ranges: &[(u32, u32)]) -> Vec<FileMeta> {
        (20..)
            .zip(ranges)
            .map(|(number, &range)| table(0, number, range, 1))
            .collect()
    }

    /// The chosen file numbers from smallest to largest, and the output level
    fn pick(picker: &mut Picker, tables: &[FileMeta]) -> Option<(Vec<u64>, u8)> {
        let tables: Vec<_> = tables.iter().collect();
        picker.pick(&tables).map(|mut compaction| {
            compaction.file_numbers.sort_unstable();
            (compaction.file_numbers, compaction.output_level)
        })
    }

    /// Same as [`pick`] with a new picker
    fn first_pick(tables: &[FileMeta]) -> Option<(Vec<u64>, u8)> {
        pick(&mut Picker::new(TARGET), tables)
    }

    #[test]
    fn no_tables_need_no_compaction() {
        assert_eq!(first_pick(&[]), None);
    }

    #[test]
    fn level_0_needs_a_compaction_at_4_tables() {
        let mut tables = level_0(&[(10, 15), (20, 25), (30, 35)]);
        // the size of a level 0 table doesn't matter
        tables[0].file_size = 1_000_000;
        assert_eq!(first_pick(&tables), None);

        tables.push(table(0, 23, (40, 45), 1));
        assert_eq!(first_pick(&tables), Some((vec![20], 1)));
    }

    #[test]
    fn each_deeper_level_needs_a_compaction_at_its_target_size() {
        for (level, target) in [
            (1, 100),
            (2, 1000),
            (3, 10_000),
            (4, 100_000),
            (5, 1_000_000),
        ] {
            let mut tables = [
                table(level, 5, (10, 20), 60),
                table(level, 6, (30, 40), target - 61),
            ];
            assert_eq!(first_pick(&tables), None, "level {level}");

            tables[1].file_size += 1;
            assert_eq!(
                first_pick(&tables),
                Some((vec![5], level + 1)),
                "level {level}"
            );
        }
    }

    #[test]
    fn many_small_tables_in_a_deeper_level_are_fine() {
        let tables: Vec<_> = (0..20)
            .map(|n| table(1, u64::from(n), (n * 2, n * 2 + 1), 1))
            .collect();
        assert_eq!(first_pick(&tables), None);
    }

    #[test]
    fn the_deepest_level_never_needs_a_compaction() {
        assert_eq!(first_pick(&[table(6, 5, (10, 20), u64::MAX)]), None);
    }

    #[test]
    fn the_highest_score_goes_first() {
        // level 0 is at 1.25
        let mut tables = level_0(&[(10, 15), (20, 25), (30, 35), (40, 45), (50, 55)]);
        tables.push(table(1, 5, (70, 80), 120));
        assert_eq!(first_pick(&tables), Some((vec![20], 1)));

        tables[5].file_size = 130;
        assert_eq!(first_pick(&tables), Some((vec![5], 2)));

        tables.push(table(2, 6, (90, 95), 1400));
        assert_eq!(first_pick(&tables), Some((vec![6], 3)));
    }

    #[test]
    fn a_slightly_higher_score_still_wins() {
        let mut tables = level_0(&[(10, 15), (20, 25), (30, 35), (40, 45)]);
        tables.push(table(1, 5, (70, 80), 101));
        assert_eq!(first_pick(&tables), Some((vec![5], 2)));
    }

    #[test]
    fn equal_scores_go_to_the_shallower_level() {
        let deeper = [table(1, 5, (70, 80), 100), table(2, 6, (90, 95), 1000)];
        assert_eq!(first_pick(&deeper), Some((vec![5], 2)));

        let mut tables = level_0(&[(10, 15), (20, 25), (30, 35), (40, 45)]);
        tables.extend(deeper);
        assert_eq!(first_pick(&tables), Some((vec![20], 1)));
    }

    #[test]
    fn overlapping_tables_come_along_from_both_levels() {
        let mut tables = level_0(&[(10, 25), (20, 40), (60, 70), (80, 90), (75, 95)]);
        tables.extend([
            table(1, 11, (5, 15), 1),
            table(1, 12, (30, 50), 1),
            table(1, 13, (60, 90), 1),
            // two levels down, so it isn't part of this
            table(2, 14, (10, 40), 1),
        ]);
        assert_eq!(first_pick(&tables), Some((vec![11, 12, 20, 21], 1)));
    }

    #[test]
    fn level_0_tables_can_overlap_through_a_newer_one() {
        // 20 doesn't reach 21, but 22 connects them. 21 then reaches 23 on the other side
        let mut tables = level_0(&[(40, 50), (20, 30), (30, 40), (10, 20), (60, 70)]);
        tables.extend([table(1, 11, (5, 12), 1), table(1, 12, (51, 59), 1)]);
        assert_eq!(first_pick(&tables), Some((vec![11, 20, 21, 22, 23], 1)));
    }

    #[test]
    fn a_table_inside_the_range_or_around_it_overlaps() {
        let mut tables = level_0(&[(30, 60), (40, 45), (80, 81), (90, 91)]);
        tables.push(table(1, 11, (10, 70), 1));
        assert_eq!(first_pick(&tables), Some((vec![11, 20, 21], 1)));
    }

    #[test]
    fn sharing_only_the_first_or_last_key_is_an_overlap() {
        let mut tables = level_0(&[(20, 40), (70, 71), (80, 81), (90, 91)]);
        tables.extend([
            table(1, 11, (10, 20), 1),
            // its versions of key 40 are older, so they sort after the ones in table 20
            table(1, 12, (40, 60), 1),
        ]);
        assert_eq!(first_pick(&tables), Some((vec![11, 12, 20], 1)));

        tables[4] = table(1, 11, (10, 19), 1);
        tables[5] = table(1, 12, (41, 60), 1);
        assert_eq!(first_pick(&tables), Some((vec![20], 1)));
    }

    #[test]
    fn a_deeper_level_gives_one_table_and_what_it_overlaps_below() {
        let tables = [
            // overlaps the chosen one, but newer versions can stay above
            table(0, 20, (10, 90), 1),
            table(1, 11, (10, 30), 90),
            table(1, 12, (31, 60), 90),
            table(2, 13, (5, 10), 1),
            table(2, 14, (15, 20), 1),
            table(2, 15, (28, 35), 1),
            table(2, 16, (40, 50), 1),
            table(3, 17, (10, 30), 1),
        ];
        assert_eq!(first_pick(&tables), Some((vec![11, 13, 14, 15], 2)));
    }

    /// Three tables that keep level 1 over its target, even with one of them gone
    fn full_level_1() -> Vec<FileMeta> {
        vec![
            table(1, 11, (5, 15), 100),
            table(1, 12, (30, 50), 100),
            table(1, 13, (60, 90), 100),
        ]
    }

    #[test]
    fn tables_take_turns_and_then_start_over() {
        let tables = full_level_1();
        let mut picker = Picker::new(TARGET);
        for want in [11, 12, 13, 11, 12] {
            assert_eq!(pick(&mut picker, &tables), Some((vec![want], 2)));
        }
    }

    #[test]
    fn a_turn_survives_the_chosen_table_leaving() {
        let mut tables = full_level_1();
        let mut picker = Picker::new(TARGET);
        for want in [11, 12, 13] {
            assert_eq!(pick(&mut picker, &tables), Some((vec![want], 2)));
            tables.retain(|t| t.file_number != want);
        }
    }

    #[test]
    fn a_turn_survives_the_level_being_rewritten() {
        let mut picker = Picker::new(TARGET);
        for want in [11, 12] {
            assert_eq!(pick(&mut picker, &full_level_1()), Some((vec![want], 2)));
        }
        // everything up to 50 had its turn
        let tables = [
            table(1, 30, (1, 3), 100),
            table(1, 31, (4, 20), 100),
            table(1, 32, (21, 50), 100),
            table(1, 33, (55, 58), 100),
            table(1, 34, (60, 90), 100),
        ];
        for want in [33, 34, 30] {
            assert_eq!(pick(&mut picker, &tables), Some((vec![want], 2)));
        }
    }

    #[test]
    fn a_table_that_is_only_partly_done_goes_next() {
        let mut picker = Picker::new(TARGET);
        for want in [11, 12] {
            assert_eq!(pick(&mut picker, &full_level_1()), Some((vec![want], 2)));
        }
        // the keys from 51 to 70 haven't had a turn yet
        let tables = [
            table(1, 30, (5, 35), 100),
            table(1, 31, (40, 70), 100),
            table(1, 32, (80, 90), 100),
        ];
        assert_eq!(pick(&mut picker, &tables), Some((vec![31], 2)));
    }

    #[test]
    fn a_big_overlap_below_doesnt_skip_anyones_turn() {
        let mut tables = full_level_1();
        tables.push(table(2, 14, (10, 80), 1));
        let mut picker = Picker::new(TARGET);
        for want in [11, 12, 13] {
            assert_eq!(pick(&mut picker, &tables), Some((vec![want, 14], 2)));
        }
    }

    #[test]
    fn every_level_has_its_own_turn() {
        let mut picker = Picker::new(TARGET);
        let level_1 = full_level_1();
        let level_2 = [table(2, 21, (10, 20), 1000), table(2, 22, (70, 80), 1000)];
        let level_0 = level_0(&[(1, 99), (2, 3), (4, 5), (6, 7)]);

        assert_eq!(pick(&mut picker, &level_1), Some((vec![11], 2)));
        assert_eq!(pick(&mut picker, &level_1), Some((vec![12], 2)));
        assert_eq!(pick(&mut picker, &level_2), Some((vec![21], 3)));
        assert_eq!(pick(&mut picker, &level_0), Some((vec![20, 21, 22, 23], 1)));
        assert_eq!(pick(&mut picker, &level_1), Some((vec![13], 2)));
        assert_eq!(pick(&mut picker, &level_2), Some((vec![22], 3)));
    }
}
