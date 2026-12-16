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

impl Ord for InternalKey {
    fn cmp(&self, other: &Self) -> Ordering {
        // user keys are compared self-to-other so it's ascending
        // on a tie for user keys, seqs are compared other-to-self so it's descending
        self.user_key
            .cmp(&other.user_key)
            .then_with(|| other.seq.cmp(&self.seq))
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
}
