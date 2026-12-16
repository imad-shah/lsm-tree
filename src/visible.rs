//! Turns a merged stream of every version into what a reader sees at one snapshot
//!
//! [`MergeIterator`](crate::merge::MergeIterator) hands out every version of every key.
//! [`Visible`] filters that down to the `(user_key, value)` pairs a reader at
//! `read_seq` should see:
//!
//! - versions newer than `read_seq` are skipped, since they didn't exist yet
//! - each user key comes out once, as its newest version at or before `read_seq`
//! - a key whose newest visible version is a tombstone doesn't come out at all
//!
//! The input is sorted by user key, then newest seq first. So the first version of a key
//! that isn't too new is the one the reader sees, and every version after it is older.
//! That's why the filter only has to remember the last user key it decided on, instead
//! of every key it has seen
//!
//! Example: with `read_seq = 8`:
//!
//! ```text
//! input                   what happens
//! apple@10 -> green       seq too new, skipped
//! apple@9 -> iris         seq too new, skipped
//! apple@4 -> red          first visible version of apple, selected & propagated to caller
//! apple@3 -> yellow       older apple, skipped
//! apple@2 -> white        older apple, skipped
//! apple@1 -> purple       older apple, skipped
//! banana@7 -> tombstone   first version of banana is a tombstone, selected but not propagated
//! banana@5 -> yellow      older banana, skipped
//! cherry@6 -> pink        first version of cherry, selected & propagated to caller
//!
//! output: (apple -> red), (cherry -> pink)
//! ```
//!
//! Note: the input can fail partway through, since an SSTable source reads its blocks
//! lazily. The first error is handed out and then the filter stops. A scan that quietly
//! ended early would look like the rest of the keys don't exist

use crate::entry::Entry;
use crate::keys::SeqNum;
use crate::record::Record;
use crate::sstable::SsTableReaderError;

/// Hands out the `(user_key, value)` pairs visible at `read_seq` from a sorted stream of
/// records
///
/// The input has to be in ascending [`InternalKey`](crate::keys::InternalKey) order,
/// which is what [`MergeIterator`](crate::merge::MergeIterator) produces
pub(crate) struct Visible<I> {
    /// The sorted records being filtered
    iter: I,
    /// The snapshot being read. Versions with a higher seq are skipped
    read_seq: SeqNum,
    /// The user key whose visible version was already decided, either handed out or
    /// hidden by a tombstone. Its older versions get skipped
    last_user_key: Option<Vec<u8>>,
    /// Set after an error is handed out, so every later call returns `None`
    done: bool,
}

impl<I> Visible<I> {
    /// Filters `iter` for a reader at `read_seq`. `iter` has to be in ascending
    /// [`InternalKey`](crate::keys::InternalKey) order
    pub(crate) fn new(iter: I, read_seq: SeqNum) -> Self {
        Self {
            iter,
            read_seq,
            last_user_key: None,
            done: false,
        }
    }
}

impl<I> Iterator for Visible<I>
where
    I: Iterator<Item = Result<Record, SsTableReaderError>>,
{
    type Item = Result<(Vec<u8>, Vec<u8>), SsTableReaderError>;

    /// Pulls records until it finds the next key that's visible and live
    ///
    /// After an error comes out, every later call returns `None`
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        for record in self.iter.by_ref() {
            // 1. did the input fail? hand out the error and stop for good
            let Record { key, entry } = match record {
                Ok(r) => r,
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            };

            // 2. is this version too new for the snapshot, or an older version of a key
            // that's already decided? skip it
            if key.seq > self.read_seq
                || self.last_user_key.as_deref() == Some(key.user_key.as_slice())
            {
                continue;
            }

            // 3. no, so this is the key's newest visible version. remember the key either
            // way, then hand out a value or hide a tombstone
            match entry {
                Entry::Value(v) => {
                    self.last_user_key = Some(key.user_key.clone());
                    return Some(Ok((key.user_key, v)));
                }
                Entry::Tombstone => {
                    self.last_user_key = Some(key.user_key);
                }
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memtable::MemTable;
    use crate::merge::{MergeIterator, Source};
    use crate::sstable::{SsTableBuilder, SsTableIter, SsTableReader};
    use crate::test_util::{rec, val};
    use std::sync::Arc;
    use tempfile::tempdir;

    fn kv(key: &[u8], value: &[u8]) -> (Vec<u8>, Vec<u8>) {
        (key.to_vec(), value.to_vec())
    }

    /// Everything visible at `read_seq` from `records`, which must already be sorted
    fn visible(records: Vec<Record>, read_seq: SeqNum) -> Vec<(Vec<u8>, Vec<u8>)> {
        Visible::new(records.into_iter().map(Ok), read_seq)
            .collect::<Result<_, _>>()
            .unwrap()
    }

    #[test]
    fn empty_input_yields_none_and_stays_none() {
        let mut vis = Visible::new(Vec::<Record>::new().into_iter().map(Ok), 10);
        assert!(vis.next().is_none());
        assert!(vis.next().is_none());
    }

    #[test]
    fn read_seq_zero_hides_every_write() {
        let records = vec![
            rec(b"apple", 2, val(b"red")),
            rec(b"banana", 1, val(b"yellow")),
        ];
        assert!(visible(records, 0).is_empty());
    }

    #[test]
    fn skips_versions_newer_than_read_seq_and_returns_older_visible() {
        let records = || {
            vec![
                rec(b"apple", 9, Entry::Tombstone),
                rec(b"apple", 7, val(b"v7")),
                rec(b"apple", 4, val(b"v4")),
                rec(b"apple", 1, val(b"v1")),
            ]
        };
        assert_eq!(visible(records(), 5), vec![kv(b"apple", b"v4")]);
        // a version at exactly read_seq is visible
        assert_eq!(visible(records(), 7), vec![kv(b"apple", b"v7")]);
        assert!(visible(records(), 9).is_empty());
        assert!(visible(records(), 0).is_empty());
    }

    #[test]
    fn tombstone_hides_older_values_from_its_seq_on() {
        let records = || {
            vec![
                rec(b"apple", 5, Entry::Tombstone),
                rec(b"apple", 3, val(b"old")),
                rec(b"banana", 2, val(b"yellow")),
            ]
        };
        assert_eq!(
            visible(records(), 3),
            vec![kv(b"apple", b"old"), kv(b"banana", b"yellow")]
        );
        assert_eq!(visible(records(), 5), vec![kv(b"banana", b"yellow")]);
    }

    #[test]
    fn put_after_tombstone_brings_the_key_back_at_newer_snapshots() {
        let records = || {
            vec![
                rec(b"apple", 8, val(b"reborn")),
                rec(b"apple", 5, Entry::Tombstone),
                rec(b"apple", 2, val(b"initial")),
            ]
        };
        assert_eq!(visible(records(), 2), vec![kv(b"apple", b"initial")]);
        assert!(visible(records(), 6).is_empty());
        assert_eq!(visible(records(), 8), vec![kv(b"apple", b"reborn")]);
    }

    #[test]
    fn all_tombstones_yields_nothing() {
        let records = vec![
            rec(b"a", 3, Entry::Tombstone),
            rec(b"b", 2, Entry::Tombstone),
            rec(b"c", 1, Entry::Tombstone),
        ];
        assert!(visible(records, 10).is_empty());
    }

    #[test]
    fn keeps_empty_keys_and_empty_values() {
        let records = vec![
            rec(b"", 2, val(b"")),
            rec(b"", 1, val(b"non-empty")),
            rec(b"k", 3, val(b"")),
        ];
        assert_eq!(visible(records, 3), vec![kv(b"", b""), kv(b"k", b"")]);
    }

    #[test]
    fn matches_a_linear_reference_at_every_snapshot() {
        // a and ab check that a key and its prefix stay separate. seq 4 is always a delete
        let mut records = Vec::new();
        for key in [b"a".as_slice(), b"ab", b"b", b"c"] {
            for seq in [9, 6, 4, 1] {
                let entry = if seq == 4 {
                    Entry::Tombstone
                } else {
                    val(&[seq as u8])
                };
                records.push((key.to_vec(), seq, entry));
            }
        }
        let to_records = || -> Vec<Record> {
            records
                .iter()
                .map(|(k, seq, e)| rec(k, *seq, e.clone()))
                .collect()
        };

        for read_seq in 0..=10 {
            // for each user key, the first version at or below read_seq, if it's a value
            let mut want = Vec::new();
            for key in [b"a".as_slice(), b"ab", b"b", b"c"] {
                let newest = records
                    .iter()
                    .find(|(k, seq, _)| k == key && *seq <= read_seq);
                if let Some((_, _, Entry::Value(v))) = newest {
                    want.push(kv(key, v));
                }
            }
            assert_eq!(visible(to_records(), read_seq), want, "read_seq {read_seq}");
        }
    }

    #[test]
    fn error_comes_out_once_then_none() {
        let input = vec![
            Ok(rec(b"a", 1, val(b"x"))),
            Err(SsTableReaderError::BadLayout),
            Ok(rec(b"b", 1, val(b"y"))),
        ];
        let mut vis = Visible::new(input.into_iter(), 5);
        assert_eq!(vis.next().unwrap().unwrap(), kv(b"a", b"x"));
        assert!(matches!(
            vis.next(),
            Some(Err(SsTableReaderError::BadLayout))
        ));
        // b comes after the error, so it never comes out
        assert!(vis.next().is_none());
        assert!(vis.next().is_none());
    }

    #[test]
    fn error_after_only_hidden_records_still_comes_out() {
        // a@9 is too new and b@2 is a delete, so nothing is visible before the error
        let input = vec![
            Ok(rec(b"a", 9, val(b"x"))),
            Ok(rec(b"b", 2, Entry::Tombstone)),
            Err(SsTableReaderError::TooShort),
        ];
        let mut vis = Visible::new(input.into_iter(), 5);
        assert!(matches!(
            vis.next(),
            Some(Err(SsTableReaderError::TooShort))
        ));
        assert!(vis.next().is_none());
    }

    #[test]
    fn merged_memtable_and_table_at_two_snapshots() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("sstable.sst");
        let mut builder = SsTableBuilder::new(&path, 4096).unwrap();
        for r in [
            rec(b"apple", 1, val(b"green")),
            rec(b"banana", 2, val(b"yellow")),
            rec(b"kiwi", 3, val(b"green")),
        ] {
            builder.add(&r.key, &r.entry).unwrap();
        }
        builder.finish().unwrap();
        let reader = Arc::new(SsTableReader::open(&path).unwrap());

        let mut active = MemTable::new();
        active.put(b"apple".to_vec(), 4, b"red".to_vec());
        active.remove(b"banana", 5);
        active.put(b"cherry".to_vec(), 6, b"pink".to_vec());

        let snapshot = |read_seq| -> Vec<(Vec<u8>, Vec<u8>)> {
            // a merge source can't borrow, so the memtable's records are copied out
            let mem: Vec<Record> = active
                .iter()
                .map(|(key, entry)| Record {
                    key: key.clone(),
                    entry: entry.clone(),
                })
                .collect();
            let sources: Vec<Source> = vec![
                Box::new(mem.into_iter().map(Ok)),
                Box::new(SsTableIter::new(Arc::clone(&reader))),
            ];
            Visible::new(MergeIterator::new(sources), read_seq)
                .collect::<Result<_, _>>()
                .unwrap()
        };

        assert_eq!(
            snapshot(3),
            vec![
                kv(b"apple", b"green"),
                kv(b"banana", b"yellow"),
                kv(b"kiwi", b"green"),
            ]
        );
        assert_eq!(
            snapshot(6),
            vec![
                kv(b"apple", b"red"),
                kv(b"cherry", b"pink"),
                kv(b"kiwi", b"green"),
            ]
        );
    }
}
