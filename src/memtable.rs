use crate::entry::Entry;
use crate::keys::{InternalKey, SeqNum};
// use skip_list::SkipList;
use std::collections::BTreeMap;

mod skip_list;

/// Rough memory a record uses besides its key and value bytes
const RECORD_OVERHEAD: usize = size_of::<InternalKey>() + size_of::<Entry>();

/// In-memory, sorted write buffer
///
/// Every [`InternalKey`] (user key + sequence number) maps to an [`Entry`], which is either a
/// live value or a [`Tombstone`](Entry::Tombstone). Each write adds a new version instead
/// of overwriting, so older versions stay readable at earlier sequence numbers
///
/// Tombstones are kept so that when the memtable is flushed, the delete shadows older
/// versions of the same key in older SSTables
#[derive(Default)]
pub(crate) struct MemTable {
    // store: SkipList,
    store: BTreeMap<InternalKey, Entry>,
    size: usize,
}

impl MemTable {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Returns the newest entry for `key` with `seq <= read_seq`
    ///
    /// - `Some(Entry::Value(_))`: the key has a live value at `read_seq`
    /// - `Some(Entry::Tombstone)`: the key was deleted at or before `read_seq`
    /// - `None`: this memtable has no version of `key` at or before `read_seq`
    ///   (an older SSTable might)
    pub(crate) fn get(&self, key: &[u8], read_seq: SeqNum) -> Option<&Entry> {
        // self.store.get(key, read_seq)
        self.store
            .range(
                InternalKey {
                    user_key: key.to_vec(),
                    seq: read_seq,
                }..,
            )
            .next()
            .and_then(|(k, v)| (k.user_key == key).then_some(v))
    }

    pub(crate) fn put(&mut self, key: Vec<u8>, seq: SeqNum, value: Vec<u8>) {
        self.size += key.len() + value.len() + RECORD_OVERHEAD;
        let key = InternalKey { user_key: key, seq };
        let value = Entry::Value(value);
        self.store.insert(key, value);
    }

    /// Marks `key` as deleted by storing a tombstone
    ///
    /// This records a tombstone even if the key was never written to this
    /// memtable, because the key may still be live in an older SSTable
    pub(crate) fn remove(&mut self, key: &[u8], seq: SeqNum) {
        self.size += key.len() + RECORD_OVERHEAD;
        let key = InternalKey {
            user_key: key.to_vec(),
            seq,
        };
        self.store.insert(key, Entry::Tombstone);
    }

    /// Iterates over every entry in ascending key order
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&InternalKey, &Entry)> {
        self.store.iter()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.store.is_empty()
    }

    pub(crate) fn size(&self) -> usize {
        self.size
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{ikey, val};
    use std::collections::BTreeMap;

    #[test]
    fn missing_key_get_returns_none() {
        let table = MemTable::new();
        assert_eq!(table.get(b"abc", 1), None);
    }

    #[test]
    fn inserted_bytes_ok_retrieve() {
        let mut table = MemTable::new();
        table.put(b"abc".to_vec(), 1, b"def".to_vec());
        assert_eq!(table.get(b"abc", 1), Some(&val(b"def")));
    }

    #[test]
    fn newer_seq_shadows_older_value() {
        let mut table = MemTable::new();
        table.put(b"abc".to_vec(), 1, b"def".to_vec());
        table.put(b"abc".to_vec(), 2, b"hij".to_vec());

        assert_eq!(table.get(b"abc", 2), Some(&val(b"hij")));
        assert_eq!(table.get(b"abc", 1), Some(&val(b"def")));
    }

    #[test]
    fn empty_value_present_not_absent() {
        let mut table = MemTable::new();
        table.put(b"abc".to_vec(), 1, b"".to_vec());
        assert_eq!(table.get(b"abc", 1), Some(&val(b"")));
        assert_ne!(table.get(b"abc", 1), Some(&Entry::Tombstone));
    }

    #[test]
    fn remove_shadows_value_with_tombstone() {
        let mut table = MemTable::new();
        table.put(b"abc".to_vec(), 1, b"def".to_vec());
        assert_eq!(table.get(b"abc", 1), Some(&val(b"def")));

        table.remove(b"abc", 2);
        assert_eq!(table.get(b"abc", 2), Some(&Entry::Tombstone));
        assert_eq!(table.get(b"abc", 1), Some(&val(b"def")));
    }

    #[test]
    fn remove_absent_key_records_tombstone() {
        let mut table = MemTable::new();
        table.remove(b"abc", 1);
        assert_eq!(table.get(b"abc", 1), Some(&Entry::Tombstone));
    }

    #[test]
    fn put_after_remove_shadows_tombstone() {
        let mut table = MemTable::new();
        table.put(b"abc".to_vec(), 1, b"def".to_vec());
        table.remove(b"abc", 2);
        table.put(b"abc".to_vec(), 3, b"xyz".to_vec());

        assert_eq!(table.get(b"abc", 3), Some(&val(b"xyz")));
        assert_eq!(table.get(b"abc", 2), Some(&Entry::Tombstone));
        assert_eq!(table.get(b"abc", 1), Some(&val(b"def")));
    }

    #[test]
    fn get_empty_key_returns_none() {
        let mut table = MemTable::new();
        table.put(b"abc".to_vec(), 1, b"def".to_vec());
        assert_eq!(table.get(b"", 1), None);
    }

    #[test]
    fn empty_key_can_be_inserted_retrieved_removed() {
        let mut table = MemTable::new();
        table.put(b"".to_vec(), 1, b"def".to_vec());
        assert_eq!(table.get(b"", 1), Some(&val(b"def")));

        table.remove(b"", 2);
        assert_eq!(table.get(b"", 2), Some(&Entry::Tombstone));
    }

    #[test]
    fn non_utf8_keys() {
        let mut table = MemTable::new();
        table.put(vec![255], 1, vec![255]);
        assert_eq!(table.get(&[255], 1), Some(&val(&[255])));
    }

    #[test]
    fn removing_absent_key_does_not_break_existing_key() {
        let mut table = MemTable::new();
        table.put(b"abc".to_vec(), 1, b"def".to_vec());
        table.remove(b"", 2);

        assert_eq!(table.get(b"abc", 2), Some(&val(b"def")));
        assert_eq!(table.get(b"", 2), Some(&Entry::Tombstone));
    }

    #[test]
    fn empty_table_yields_no_entries() {
        let table = MemTable::new();
        let v: Vec<_> = table.iter().collect();
        assert!(v.is_empty());
    }

    #[test]
    fn removed_key_appears_in_iter_with_tombstone_first() {
        let mut table = MemTable::new();

        table.put(b"abc".to_vec(), 1, b"def".to_vec());
        let k1 = ikey(b"abc", 1);
        let v1 = val(b"def");
        assert_eq!(table.iter().collect::<Vec<_>>(), vec![(&k1, &v1)]);

        table.remove(b"abc", 2);
        let k2 = ikey(b"abc", 2);
        assert_eq!(
            table.iter().collect::<Vec<_>>(),
            vec![(&k2, &Entry::Tombstone), (&k1, &v1)]
        );
    }

    #[test]
    fn iter_is_sorted_by_user_key_asc_then_seq_desc() {
        let mut table = MemTable::new();
        table.put(vec![20], 1, vec![1]);
        table.put(vec![10], 2, vec![3]);
        table.put(vec![10, 5], 3, vec![2]);
        table.put(vec![20], 4, vec![4]);
        table.remove(&[15], 5);

        let v: Vec<_> = table.iter().collect();

        let (k_10, v_10) = (ikey(&[10], 2), val(&[3]));
        let (k_10_5, v_10_5) = (ikey(&[10, 5], 3), val(&[2]));
        let k_15 = ikey(&[15], 5);
        let (k_20_new, v_20_new) = (ikey(&[20], 4), val(&[4]));
        let (k_20_old, v_20_old) = (ikey(&[20], 1), val(&[1]));

        let expected: Vec<(&InternalKey, &Entry)> = vec![
            (&k_10, &v_10),
            (&k_10_5, &v_10_5),
            (&k_15, &Entry::Tombstone),
            (&k_20_new, &v_20_new),
            (&k_20_old, &v_20_old),
        ];
        assert_eq!(v, expected);
    }

    #[test]
    fn size_counts_every_version_and_tombstone() {
        let mut table = MemTable::new();
        assert_eq!(table.size(), 0);
        table.put(b"apple".to_vec(), 1, b"red".to_vec());
        assert_eq!(table.size(), 8 + RECORD_OVERHEAD);
        table.put(b"apple".to_vec(), 2, b"".to_vec());
        assert_eq!(table.size(), 13 + 2 * RECORD_OVERHEAD);
        table.remove(b"apple", 3);
        assert_eq!(table.size(), 18 + 3 * RECORD_OVERHEAD);
    }

    #[test]
    fn snapshot_between_versions_stops_at_a_delete_or_the_next_key() {
        let mut m = MemTable::new();
        m.put(b"b".to_vec(), 1, vec![42]);
        m.put(b"a".to_vec(), 9, b"new".to_vec());
        m.put(b"a".to_vec(), 3, b"old".to_vec());
        m.remove(b"a", 6);

        assert_eq!(m.get(b"a", 2), None);
        assert_eq!(m.get(b"a", 5), Some(&val(b"old")));
        assert_eq!(m.get(b"a", 8), Some(&Entry::Tombstone));
        assert_eq!(m.get(b"a", 9), Some(&val(b"new")));
        assert_eq!(m.get(b"a", u64::MAX), Some(&val(b"new")));
    }

    #[test]
    fn replacing_an_exact_internal_key_keeps_other_versions() {
        let mut m = MemTable::default();
        assert!(m.is_empty());
        m.put(vec![], 1, vec![1]);
        m.put(vec![], u64::MAX, vec![2]);
        m.remove(b"", u64::MAX);
        assert_eq!(m.get(b"", u64::MAX), Some(&Entry::Tombstone));
        m.put(vec![], u64::MAX, vec![]);
        assert_eq!(m.get(b"", 0), None);
        assert_eq!(m.get(b"", u64::MAX - 1), Some(&val(&[1])));
        let rows: Vec<_> = m.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        assert_eq!(
            rows,
            vec![(ikey(b"", u64::MAX), val(b"")), (ikey(b"", 1), val(&[1]))]
        );
    }

    #[test]
    fn mixed_history_matches_an_ordered_map() {
        let keys: &[&[u8]] = &[b"", b"a", b"aa", b"a\0", b"b", &[0xff], &[0, 1]];
        let mut m = MemTable::new();
        let mut model = BTreeMap::new();
        for i in 0..2048_u64 {
            let key = keys[(i * 5 % 7) as usize];
            let seq = 1 + (i * 97 % 193);
            let entry = if i % 5 == 0 {
                m.remove(key, seq);
                Entry::Tombstone
            } else {
                let v = i.to_le_bytes().to_vec();
                m.put(key.to_vec(), seq, v.clone());
                Entry::Value(v)
            };
            model.insert(ikey(key, seq), entry);
            if i % 31 == 0 || i == 2047 {
                assert_eq!(m.is_empty(), model.is_empty());
                assert!(m.iter().eq(model.iter()), "iteration after operation {i}");
                for &k in keys.iter().chain([b"absent".as_slice()].iter()) {
                    for read in [0, 1, 47, 101, 193, u64::MAX] {
                        let want = model
                            .range(ikey(k, read)..)
                            .next()
                            .filter(|(found, _)| found.user_key == k)
                            .map(|(_, entry)| entry);
                        assert_eq!(m.get(k, read), want, "i={i}, key={k:?}, read={read}");
                    }
                }
            }
        }
    }
}
