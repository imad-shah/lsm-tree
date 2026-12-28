//! Internal keys, a user key plus its seq, and their sort order

use std::cmp::Ordering;

/// Version number of a write. Goes up by one per write and the first write gets `1`
pub(crate) type SeqNum = u64;

/// A user key plus the seq of the write that made this version
///
/// Sorts by user key ascending, then seq descending, so the newest version of a key comes
/// first. [`MergeIterator`](crate::merge::MergeIterator),
/// [`Visible`](crate::visible::Visible), the block seek, and the SSTable index all rely on
/// this order
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InternalKey {
    /// The key the caller wrote
    pub(crate) user_key: Vec<u8>,
    /// Which write made this version
    pub(crate) seq: SeqNum,
}

/// An [`InternalKey`] that borrows its user key instead of owning it
///
/// Sorts the same way as [`InternalKey`]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InternalKeyRef<'a> {
    /// The key the caller wrote, still sitting in whatever holds its bytes
    pub(crate) user_key: &'a [u8],
    /// Which write made this version
    pub(crate) seq: SeqNum,
}

impl InternalKey {
    /// Borrows this key, without copying its bytes
    pub(crate) fn as_key_ref(&self) -> InternalKeyRef<'_> {
        InternalKeyRef {
            user_key: &self.user_key,
            seq: self.seq,
        }
    }
}

impl InternalKeyRef<'_> {
    /// Copies the borrowed bytes into a key that owns them
    pub(crate) fn to_key(self) -> InternalKey {
        InternalKey {
            user_key: self.user_key.to_vec(),
            seq: self.seq,
        }
    }
}

impl Ord for InternalKeyRef<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        // user keys are compared self-to-other so it's ascending
        // on a tie for user keys, seqs are compared other-to-self so it's descending
        self.user_key
            .cmp(other.user_key)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

impl PartialOrd for InternalKeyRef<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_key_ref().cmp(&other.as_key_ref())
    }
}

impl PartialOrd for InternalKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use crate::test_util::ikey;

    #[test]
    fn orders_by_user_key_asc_then_seq_desc() {
        let mut values = [
            ikey(b"banana", 3),
            ikey(b"apple", 5),
            ikey(b"apple", 3),
            ikey(b"apple", 8),
        ];
        values.sort();
        assert_eq!(
            values,
            [
                ikey(b"apple", 8),
                ikey(b"apple", 5),
                ikey(b"apple", 3),
                ikey(b"banana", 3),
            ]
        );
    }

    #[test]
    fn shorter_prefix_sorts_first_regardless_of_seq() {
        let mut values = [ikey(b"ab", 9), ikey(b"a", 1)];
        values.sort();
        assert_eq!(values, [ikey(b"a", 1), ikey(b"ab", 9)]);
    }

    #[test]
    fn borrowed_keys_sort_the_same_as_owned_keys() {
        let sorted = [
            ikey(b"", 1),
            ikey(b"apple", 8),
            ikey(b"apple", 5),
            ikey(b"apple", 3),
            ikey(b"apples", 9),
            ikey(b"banana", 3),
        ];
        for (i, a) in sorted.iter().enumerate() {
            for (j, b) in sorted.iter().enumerate() {
                assert_eq!(
                    a.as_key_ref().cmp(&b.as_key_ref()),
                    i.cmp(&j),
                    "{a:?} {b:?}"
                );
                assert_eq!(a.cmp(b), i.cmp(&j), "{a:?} {b:?}");
            }
        }
    }

    #[test]
    fn borrowing_a_key_and_copying_it_back_gives_the_same_key() {
        let key = ikey(b"apple", 5);
        assert_eq!(key.as_key_ref().to_key(), key);
    }
}
