//! Merges several sorted [`Record`] streams (a memtable and one or more SSTables) into
//! one sorted stream
//!
//! [`MergeIterator`] hands out every version from every source. It doesn't drop or
//! dedupe anything. That's up to the caller (snapshot reads filter it, compaction
//! cleans it up)
//!
//! It keeps a min-heap holding the next record from each source. Each call pops the
//! smallest [`InternalKey`](crate::keys::InternalKey), then pulls the next record from
//! the source it came from. Example with three sources:
//!
//! ```text
//! source 0: a@5, c@4      source 1: a@2, b@1      source 2: b@9
//!
//! heap             pop    then pull from
//! a@5, a@2, b@9    a@5    source 0 -> c@4
//! a@2, b@9, c@4    a@2    source 1 -> b@1
//! b@9, b@1, c@4    b@9    source 2 -> nothing left
//! b@1, c@4         b@1    source 1 -> nothing left
//! c@4              c@4    source 0 -> nothing left
//! ```
//!
//! Every write has its own seq, so no two sources ever hold the same key and the
//! merged order is defined, this is important because it guarantees the
//! heap will not have any ties
//!
//! Note: Sources can fail partway through. An SSTable source reads its data blocks lazily,
//! so a bad block only shows up when the iterator reaches it. The first error is
//! handed out, and then the merge stops for good. Compaction runs on this same merge,
//! so if an error just ended the stream, compaction would think it was done and
//! write a smaller table, losing every record after the bad block

use crate::record::Record;
use crate::sstable::SsTableReaderError;
use std::cmp::Ordering;
use std::collections::BinaryHeap;

/// A sorted stream of records feeding into [`MergeIterator`]
pub(crate) type Source = Box<dyn Iterator<Item = Result<Record, SsTableReaderError>>>;

/// One source's next record, waiting in the heap
struct HeapEntry {
    /// Source's current record
    record: Record,
    /// Index into [`MergeIterator::sources`], so the merge knows which source to pull
    /// from once this record is popped
    source: usize,
}

/// The comparison is flipped on purpose. [`BinaryHeap`] always pops the largest item,
/// so comparing `other` to `self` makes it pop the smallest key, inverting the default
/// maxheap into a minheap
impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other.record.key.cmp(&self.record.key)
    }
}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Compares keys only, to match [`Ord`]
impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.record.key == other.record.key
    }
}

impl Eq for HeapEntry {}

/// Merges sorted [`Source`]s into one stream in ascending
/// [`InternalKey`](crate::keys::InternalKey) order
///
/// The order of `sources` doesn't matter. The heap decides what comes out next
pub(crate) struct MergeIterator {
    /// The streams being merged
    sources: Vec<Source>,
    /// The heap containing one record from every source
    heap: BinaryHeap<HeapEntry>,
    /// The first error a source returned. `next` hands it out before anything else
    pending_err: Option<SsTableReaderError>,
    /// Set once the error has been handed out, so the merge stops instead of carrying
    /// on. The heap is emptied at the same time
    done: bool,
}

impl MergeIterator {
    /// Pulls the first record from every source into the heap
    ///
    /// Each source must already be in ascending key order. If a source fails on that
    /// first pull, the error is the first thing `next` returns
    pub(crate) fn new(sources: Vec<Source>) -> Self {
        let mut mi = Self {
            sources,
            heap: BinaryHeap::new(),
            pending_err: None,
            done: false,
        };
        for i in 0..mi.sources.len() {
            mi.refill(i);
        }
        mi
    }

    /// Pulls the next record from `source` into the heap
    ///
    /// Does nothing if the source is finished. If the pull fails, the error is kept for
    /// `next` to return
    fn refill(&mut self, source: usize) {
        let record = self.sources[source].next();
        match record {
            Some(Ok(record)) => {
                let entry = HeapEntry { record, source };
                self.heap.push(entry);
            }
            Some(Err(e)) if self.pending_err.is_none() => {
                self.pending_err = Some(e);
            }
            // a later error is dropped, since the merge stops at the first one
            Some(Err(_)) | None => {}
        }
    }
}

impl Iterator for MergeIterator {
    type Item = Result<Record, SsTableReaderError>;

    /// Hands out the smallest record across every source, then pulls the next record
    /// from the source it came from
    ///
    /// After an error comes out, every later call returns `None`
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }

        // a pull failed, so hand out the error and stop for good. the records still in
        // the heap will never come out, so free them now
        if let Some(e) = self.pending_err.take() {
            self.done = true;
            self.heap.clear();
            return Some(Err(e));
        }

        // an empty heap means every source is finished
        let pop = self.heap.pop()?;

        // put that source's next record in the heap. If this pull fails, the popped
        // record still comes out now and the error comes out on the next call
        self.refill(pop.source);
        Some(Ok(pop.record))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entry::Entry;
    use crate::keys::SeqNum;
    use crate::sstable::{SsTableBuilder, SsTableIter, SsTableReader};
    use crate::test_util::{ikey, rec, val};
    use std::cell::Cell;
    use std::path::Path;
    use std::rc::Rc;
    use std::sync::Arc;
    use tempfile::tempdir;

    /// Owns `records`, since a [`Source`] can't borrow
    fn vec_source(records: Vec<Record>) -> Source {
        Box::new(records.into_iter().map(Ok))
    }

    /// A source that yields `records` and then fails with `err`
    fn failing_source(records: Vec<Record>, err: SsTableReaderError) -> Source {
        Box::new(records.into_iter().map(Ok).chain(std::iter::once(Err(err))))
    }

    fn collect_ok(merge: MergeIterator) -> Vec<Record> {
        merge.collect::<Result<_, _>>().unwrap()
    }

    fn write_table(path: &Path, block_size_target: usize, records: &[Record]) {
        let mut builder = SsTableBuilder::new(path, block_size_target).unwrap();
        for r in records {
            builder.add(&r.key, &r.entry).unwrap();
        }
        builder.finish().unwrap();
    }

    /// Opens the table at `path` as a merge source
    fn open_table(path: &Path) -> Source {
        Box::new(SsTableIter::new(Arc::new(
            SsTableReader::open(path).unwrap(),
        )))
    }

    /// Writes `records` to a table at `path` and returns it as a merge source
    fn table_source(path: &Path, block_size_target: usize, records: &[Record]) -> Source {
        write_table(path, block_size_target, records);
        open_table(path)
    }

    #[test]
    fn interleaves_sources_in_internal_key_order() {
        let mem = vec_source(vec![rec(b"b", 9, val(b"mem"))]);
        let t2 = vec_source(vec![rec(b"a", 5, val(b"t2")), rec(b"c", 4, val(b"t2"))]);
        let t1 = vec_source(vec![
            rec(b"a", 2, val(b"t1")),
            rec(b"b", 1, Entry::Tombstone),
        ]);

        assert_eq!(
            collect_ok(MergeIterator::new(vec![mem, t2, t1])),
            vec![
                rec(b"a", 5, val(b"t2")),
                rec(b"a", 2, val(b"t1")),
                rec(b"b", 9, val(b"mem")),
                rec(b"b", 1, Entry::Tombstone),
                rec(b"c", 4, val(b"t2")),
            ]
        );
    }

    #[test]
    fn no_sources_yields_none_and_stays_none() {
        let mut merge = MergeIterator::new(vec![]);
        assert!(merge.next().is_none());
        assert!(merge.next().is_none());
    }

    #[test]
    fn all_empty_sources_yield_none() {
        let mut merge = MergeIterator::new(vec![vec_source(vec![]), vec_source(vec![])]);
        assert!(merge.next().is_none());
        assert!(merge.next().is_none());
    }

    #[test]
    fn keeps_returning_none_after_the_end() {
        let mut merge = MergeIterator::new(vec![vec_source(vec![rec(b"a", 1, val(b"x"))])]);
        assert!(merge.next().unwrap().is_ok());
        assert!(merge.next().is_none());
        assert!(merge.next().is_none());
    }

    #[test]
    fn single_source_passes_through_unchanged() {
        let records = || {
            vec![
                rec(b"apple", 3, val(b"red")),
                rec(b"apple", 1, val(b"green")),
                rec(b"banana", 2, Entry::Tombstone),
            ]
        };
        let merge = MergeIterator::new(vec![vec_source(records())]);
        assert_eq!(collect_ok(merge), records());
    }

    #[test]
    fn empty_sources_mixed_with_non_empty_ones_are_skipped() {
        let records = || vec![rec(b"k1", 2, val(b"v")), rec(b"k2", 1, Entry::Tombstone)];
        let merge = MergeIterator::new(vec![
            vec_source(vec![]),
            vec_source(records()),
            vec_source(vec![]),
        ]);
        assert_eq!(collect_ok(merge), records());
    }

    #[test]
    fn source_order_does_not_affect_output_order() {
        let s1 = || vec_source(vec![rec(b"a", 10, val(b"1")), rec(b"b", 3, val(b"1"))]);
        let s2 = || {
            vec_source(vec![
                rec(b"a", 5, Entry::Tombstone),
                rec(b"c", 8, val(b"2")),
            ])
        };
        let s3 = || vec_source(vec![rec(b"a", 2, val(b"3")), rec(b"b", 7, val(b"3"))]);
        let want = vec![
            rec(b"a", 10, val(b"1")),
            rec(b"a", 5, Entry::Tombstone),
            rec(b"a", 2, val(b"3")),
            rec(b"b", 7, val(b"3")),
            rec(b"b", 3, val(b"1")),
            rec(b"c", 8, val(b"2")),
        ];
        for sources in [
            vec![s1(), s2(), s3()],
            vec![s3(), s2(), s1()],
            vec![s2(), s1(), s3()],
        ] {
            assert_eq!(collect_ok(MergeIterator::new(sources)), want);
        }
    }

    #[test]
    fn versions_of_one_key_from_every_source_come_out_newest_first() {
        // the source order has nothing to do with seq
        let merge = MergeIterator::new(vec![
            vec_source(vec![rec(b"k", 4, val(b"4"))]),
            vec_source(vec![rec(b"k", 9, val(b"9"))]),
            vec_source(vec![rec(b"k", 1, Entry::Tombstone)]),
            vec_source(vec![rec(b"k", 6, val(b"6"))]),
        ]);
        let seqs: Vec<_> = collect_ok(merge).into_iter().map(|r| r.key.seq).collect();
        assert_eq!(seqs, vec![9, 6, 4, 1]);
    }

    #[test]
    fn many_sources_match_a_sorted_reference() {
        // 50 user keys with 4 versions each, sorted, then dealt out unevenly across 7
        // sources. dealing a sorted list in order keeps each source sorted
        let mut all = Vec::new();
        for k in 0..50u32 {
            for seq in [40, 30, 20, 10] {
                all.push((format!("key{k:03}").into_bytes(), seq + u64::from(k)));
            }
        }
        let to_rec = |(key, seq): &(Vec<u8>, SeqNum)| rec(key, *seq, val(&seq.to_le_bytes()));
        let mut per_source: Vec<Vec<Record>> = (0..7).map(|_| Vec::new()).collect();
        for (i, k) in all.iter().enumerate() {
            per_source[(i * 5 + i / 3) % 7].push(to_rec(k));
        }
        assert!(per_source.iter().all(|s| !s.is_empty()));

        let merge = MergeIterator::new(per_source.into_iter().map(vec_source).collect());
        let want: Vec<_> = all.iter().map(to_rec).collect();
        assert_eq!(collect_ok(merge), want);
    }

    #[test]
    fn pulls_one_record_ahead_per_source() {
        // counts how many times each source has been pulled
        let pulls: Vec<_> = (0..3).map(|_| Rc::new(Cell::new(0))).collect();
        let counted = |i: usize, records: Vec<Record>| -> Source {
            let count = Rc::clone(&pulls[i]);
            Box::new(records.into_iter().map(move |r| {
                count.set(count.get() + 1);
                Ok(r)
            }))
        };
        let mut merge = MergeIterator::new(vec![
            counted(0, vec![rec(b"a", 1, val(b"x")), rec(b"d", 1, val(b"x"))]),
            counted(1, vec![rec(b"b", 1, val(b"x")), rec(b"e", 1, val(b"x"))]),
            counted(2, vec![rec(b"c", 1, val(b"x")), rec(b"f", 1, val(b"x"))]),
        ]);
        let counts = || pulls.iter().map(|c| c.get()).collect::<Vec<_>>();

        assert_eq!(counts(), vec![1, 1, 1]);
        // only the source that a came from gets pulled again
        assert_eq!(merge.next().unwrap().unwrap().key.user_key, b"a");
        assert_eq!(counts(), vec![2, 1, 1]);
        assert_eq!(merge.next().unwrap().unwrap().key.user_key, b"b");
        assert_eq!(counts(), vec![2, 2, 1]);
    }

    #[test]
    fn error_mid_stream_comes_out_once_then_none() {
        let failing = failing_source(vec![rec(b"a", 3, val(b"x"))], SsTableReaderError::TooShort);
        let healthy = vec_source(vec![rec(b"b", 2, val(b"y")), rec(b"c", 1, val(b"z"))]);
        let mut merge = MergeIterator::new(vec![failing, healthy]);

        // popping a@3 pulls from its source, which fails. a@3 still comes out first
        assert_eq!(merge.next().unwrap().unwrap(), rec(b"a", 3, val(b"x")));
        assert!(matches!(
            merge.next(),
            Some(Err(SsTableReaderError::TooShort))
        ));
        // b and c are still in the healthy source, but they never come out
        assert!(merge.heap.is_empty());
        assert!(merge.next().is_none());
        assert!(merge.next().is_none());
    }

    #[test]
    fn error_on_first_pull_comes_out_before_any_record() {
        let healthy = vec_source(vec![rec(b"a", 1, val(b"x"))]);
        let failing = failing_source(vec![], SsTableReaderError::TooShort);
        let mut merge = MergeIterator::new(vec![healthy, failing]);

        // new already hit the error, so a@1 never comes out
        assert!(matches!(
            merge.next(),
            Some(Err(SsTableReaderError::TooShort))
        ));
        assert!(merge.next().is_none());
    }

    #[test]
    fn first_error_wins_when_two_sources_fail_on_first_pull() {
        let mut merge = MergeIterator::new(vec![
            failing_source(vec![], SsTableReaderError::TooShort),
            failing_source(vec![], SsTableReaderError::BadLayout),
        ]);
        assert!(matches!(
            merge.next(),
            Some(Err(SsTableReaderError::TooShort))
        ));
        assert!(merge.next().is_none());
    }

    #[test]
    fn error_surfaces_only_when_the_failing_source_is_advanced() {
        // the failing source's last good record (c) is bigger than all of healthy's,
        // so a and b come out before the merge pulls past c
        let failing = failing_source(
            vec![rec(b"c", 1, val(b"c"))],
            SsTableReaderError::BadIndexEntry,
        );
        let healthy = vec_source(vec![rec(b"a", 2, val(b"a")), rec(b"b", 2, val(b"b"))]);
        let mut merge = MergeIterator::new(vec![failing, healthy]);

        for want in [b"a", b"b", b"c"] {
            assert_eq!(merge.next().unwrap().unwrap().key.user_key, want);
        }
        assert!(matches!(
            merge.next(),
            Some(Err(SsTableReaderError::BadIndexEntry))
        ));
        assert!(merge.next().is_none());
    }

    #[test]
    fn failed_source_is_never_pulled_again() {
        let flaky: Source = Box::new(
            vec![
                Ok(rec(b"a", 1, val(b"x"))),
                Err(SsTableReaderError::BadLayout),
                Ok(rec(b"b", 1, val(b"x"))),
            ]
            .into_iter(),
        );
        let mut merge = MergeIterator::new(vec![flaky]);
        assert_eq!(merge.next().unwrap().unwrap().key, ikey(b"a", 1));
        assert!(merge.next().unwrap().is_err());
        // b comes after the error, so the merge never asks for it
        assert!(merge.next().is_none());
    }

    #[test]
    fn merges_table_sources_with_an_in_memory_source() {
        let dir = tempdir().unwrap();
        let older = table_source(
            &dir.path().join("sstable1.sst"),
            40,
            &[
                rec(b"apple", 1, val(b"green")),
                rec(b"banana", 2, val(b"yellow")),
                rec(b"cherry", 3, val(b"pink")),
            ],
        );
        let newer = table_source(
            &dir.path().join("sstable2.sst"),
            40,
            &[
                rec(b"apple", 5, val(b"red")),
                rec(b"banana", 4, Entry::Tombstone),
            ],
        );
        let mem = vec_source(vec![
            rec(b"banana", 6, val(b"ripe")),
            rec(b"kiwi", 7, val(b"green")),
        ]);

        assert_eq!(
            collect_ok(MergeIterator::new(vec![mem, newer, older])),
            vec![
                rec(b"apple", 5, val(b"red")),
                rec(b"apple", 1, val(b"green")),
                rec(b"banana", 6, val(b"ripe")),
                rec(b"banana", 4, Entry::Tombstone),
                rec(b"banana", 2, val(b"yellow")),
                rec(b"cherry", 3, val(b"pink")),
                rec(b"kiwi", 7, val(b"green")),
            ]
        );
    }

    #[test]
    fn corrupt_table_block_becomes_a_merge_error() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sstable.sst");
        // target 40: block 0 = [apple@3, banana@1], block 1 = [grape@2]
        write_table(
            &path,
            40,
            &[
                rec(b"apple", 3, val(b"red")),
                rec(b"banana", 1, val(b"yellow")),
                rec(b"grape", 2, val(b"purple")),
            ],
        );

        // block 1 ends where the metaindex starts, and the metaindex offset is the
        // first 8 bytes of the 40 byte footer. flipping block 1's last byte breaks its
        // checksum
        let mut bytes = std::fs::read(&path).unwrap();
        let footer_start = bytes.len() - 40;
        let metaindex_offset =
            u64::from_le_bytes(bytes[footer_start..footer_start + 8].try_into().unwrap());
        bytes[metaindex_offset as usize - 1] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();

        let mem = vec_source(vec![rec(b"watermelon", 9, val(b"green"))]);
        let mut merge = MergeIterator::new(vec![mem, open_table(&path)]);

        // block 0 is intact, so its records come out. reading block 1 fails
        assert_eq!(merge.next().unwrap().unwrap().key, ikey(b"apple", 3));
        assert_eq!(merge.next().unwrap().unwrap().key, ikey(b"banana", 1));
        assert!(matches!(
            merge.next(),
            Some(Err(SsTableReaderError::Block(_)))
        ));
        // watermelon never comes out after the failure
        assert!(merge.next().is_none());
    }
}
