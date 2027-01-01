//! A block is a run of sorted records with an offsets array and a checksum at the end
//!
//! [`BlockBuilder`] packs records into a block, and [`Block`] reads one back. The offsets
//! array has one entry per record, so a lookup can binary search the records without
//! decoding all of them
//!
//! A block holding two records, the second one a tombstone, looks like this:
//!
//! ```text
//! offset: 0                 25                48       52       56  60         64
//!         ┌─────────────────┬─────────────────┬────────┬────────┬───┬──────────┐
//!         │ apple -> red    │ banana -> tb    │ 0      │ 25     │ 2 │ crc32c   │
//!         │ 17 + 5 + 3 = 25 │ 17 + 6 + 0 = 23 │ offset │ offset │ n │ checksum │
//!         └─────────────────┴─────────────────┴────────┴────────┴───┴──────────┘
//! ```
//!
//! The offsets, `n` (the record count), and the checksum are all little-endian `u32`s.
//! The checksum is a CRC32C of every byte before it
//!
//! Records are in the same format as [`record`] and must be in ascending
//! [`InternalKey`] order

use crate::checksum;
use crate::entry::Entry;
use crate::keys::InternalKey;
use crate::record::{self, Record, RecordRef};
use std::num::TryFromIntError;

/// Size of one offset, of `n`, and of the checksum
const U32_SIZE: usize = 4;

/// Size of `n` plus the checksum, so `n` starts this many bytes before the end of the
/// block
const TRAILER_SIZE: usize = 2 * U32_SIZE;

/// Builds a block one record at a time
#[derive(Default)]
pub(crate) struct BlockBuilder {
    /// Encoded records so far
    buf: Vec<u8>,
    /// Where each record starts within `buf`
    offsets: Vec<u32>,
}

/// Errors from building or reading a block
#[derive(Debug)]
pub(crate) enum BlockError {
    /// Fewer than 8 bytes, so there's no room for `n` and the checksum
    TooShort,
    /// The stored checksum doesn't match the block's bytes, so the block is corrupt
    ChecksumMismatch,
    /// The offsets array doesn't fit in the block, the offsets aren't strictly
    /// increasing from 0, or a record doesn't fill the space between its offset
    /// and the next one
    BadOffsets,
    /// A record failed to decode
    Decode(record::DecodeError),
    /// While building, a key, value, offset, or record count didn't fit in a `u32`
    TooLarge(TryFromIntError),
}

impl From<TryFromIntError> for BlockError {
    fn from(value: TryFromIntError) -> Self {
        Self::TooLarge(value)
    }
}

impl From<record::DecodeError> for BlockError {
    fn from(value: record::DecodeError) -> Self {
        Self::Decode(value)
    }
}

impl BlockBuilder {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Appends one record to the block
    ///
    /// Records must be added in ascending [`InternalKey`] order, since [`Block::seek`]
    /// binary searches them. This isn't checked here
    ///
    /// # Errors
    ///
    /// Returns [`BlockError::TooLarge`] if the key or value is too long to encode, or the
    /// records have grown past `u32::MAX` bytes
    pub(crate) fn add(&mut self, key: &InternalKey, entry: &Entry) -> Result<(), BlockError> {
        let encoded = record::encode(key, entry)?;
        self.offsets.push(u32::try_from(self.records_size())?);
        self.buf.extend_from_slice(&encoded);
        Ok(())
    }

    /// Writes the offsets, `n`, and the checksum after the records and returns the
    /// finished block
    ///
    /// # Errors
    ///
    /// Returns [`BlockError::TooLarge`] if there are more than `u32::MAX` records
    pub(crate) fn finish(mut self) -> Result<Vec<u8>, BlockError> {
        let n = u32::try_from(self.offsets.len())?;

        // add the offsets
        for offset in self.offsets {
            self.buf.extend_from_slice(&offset.to_le_bytes());
        }
        // add the n
        self.buf.extend_from_slice(&n.to_le_bytes());

        let crc = checksum::crc32c(&self.buf);
        // add the checksum
        self.buf.extend_from_slice(&crc.to_le_bytes());
        Ok(self.buf)
    }

    /// Size of the encoded records so far, not counting what [`BlockBuilder::finish`] adds
    pub(crate) fn records_size(&self) -> usize {
        self.buf.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.offsets.is_empty()
    }
}

/// A block read back from bytes
///
/// Records stay encoded and get decoded one at a time when they're looked up
pub(crate) struct Block {
    /// The whole block, records through checksum
    data: Vec<u8>,
    /// Where the offsets array starts, which is also where the records end
    offsets_start: usize,
    /// Number of records
    n: usize,
}

impl Block {
    /// Checks the checksum and finds where each section starts, reading the block from
    /// right to left
    ///
    /// The checksum is the last 4 bytes, and `n` is the 4 bytes before it. Each offset is
    /// 4 bytes and there are `n` of them, so the offsets start `n * 4` bytes before `n`.
    /// Everything before the offsets is the records
    ///
    /// ```text
    /// records            offsets                    n                    checksum
    /// ..size - 8 - n*4   size - 8 - n*4..size - 8   size - 8..size - 4   size - 4..
    /// ```
    ///
    /// The offsets are checked here too, so they have to start at 0 and keep going up.
    /// The records themselves are only decoded later, by [`Block::seek`] or
    /// [`Block::record_at`]
    ///
    /// # Errors
    ///
    /// - [`BlockError::TooShort`] if there's no room for `n` and the checksum
    /// - [`BlockError::ChecksumMismatch`] if the bytes don't match the stored checksum
    /// - [`BlockError::BadOffsets`] if `n` offsets don't fit in the block, or the
    ///   offsets aren't strictly increasing from 0
    pub(crate) fn decode(bytes: Vec<u8>) -> Result<Self, BlockError> {
        let size = bytes.len();
        if size < TRAILER_SIZE {
            return Err(BlockError::TooShort);
        }

        let checksum = read_u32(&bytes, size - U32_SIZE);
        if checksum::crc32c(&bytes[..size - U32_SIZE]) != checksum {
            return Err(BlockError::ChecksumMismatch);
        }
        let n = read_u32(&bytes, size - TRAILER_SIZE) as usize;

        let offsets_size = n.checked_mul(U32_SIZE).ok_or(BlockError::BadOffsets)?;
        let offsets_start = (size - TRAILER_SIZE)
            .checked_sub(offsets_size)
            .ok_or(BlockError::BadOffsets)?;

        let mut prev: Option<usize> = None;
        for i in 0..n {
            let offset = read_u32(&bytes, offsets_start + i * U32_SIZE) as usize;
            let in_order = match prev {
                None => offset == 0,
                Some(p) => offset > p,
            };
            if !in_order || offset >= offsets_start {
                return Err(BlockError::BadOffsets);
            }
            prev = Some(offset);
        }
        if n == 0 && offsets_start != 0 {
            return Err(BlockError::BadOffsets);
        }

        Ok(Self {
            data: bytes,
            offsets_start,
            n,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.n
    }

    /// Size of the whole block in bytes, records through checksum
    pub(crate) fn size(&self) -> usize {
        self.data.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// Decodes the i-th record, which sits between offset i and the next offset (or
    /// `offsets_start` for the last record)
    ///
    /// The record borrows its key and value from the block, so nothing is copied
    ///
    /// Returns [`BlockError::BadOffsets`] if the record doesn't fill that space exactly
    pub(crate) fn record_ref_at(&self, i: usize) -> Result<RecordRef<'_>, BlockError> {
        debug_assert!(
            i < self.n,
            "record index {i} out of range for {} records",
            self.n
        );
        let start = self.offset(i);
        let end = if i + 1 < self.n {
            self.offset(i + 1)
        } else {
            self.offsets_start
        };
        match record::decode_ref(&self.data[start..end])? {
            Some((record, consumed)) if consumed == end - start => Ok(record),
            _ => Err(BlockError::BadOffsets),
        }
    }

    /// Same as [`Block::record_ref_at`], but the record gets its own copy of the key and value
    pub(crate) fn record_at(&self, i: usize) -> Result<Record, BlockError> {
        Ok(self.record_ref_at(i)?.to_record())
    }

    /// Reads offset i from the offsets array
    fn offset(&self, i: usize) -> usize {
        read_u32(&self.data, self.offsets_start + i * U32_SIZE) as usize
    }

    /// Finds the first record with a key at or after `target`, or `None` if every key
    /// is smaller
    ///
    /// Keys sort by user key ascending, then seq descending. So seeking
    /// `(user_key, read_seq)` lands on the newest version of `user_key` with
    /// `seq <= read_seq`, or on the next user key if there isn't one. Callers need to
    /// check that the user key matches
    ///
    /// Same search as [`Block::seek_pos`], then copies out the record it lands on
    ///
    /// # Errors
    ///
    /// Returns [`BlockError::BadOffsets`] or [`BlockError::Decode`] if a record it
    /// touches is bad
    pub(crate) fn seek(&self, target: &InternalKey) -> Result<Option<Record>, BlockError> {
        let pos = self.seek_pos(target)?;
        if pos == self.len() {
            return Ok(None);
        }
        Ok(Some(self.record_at(pos)?))
    }

    /// Finds the position of the first record with a key at or after `target`, or
    /// [`Block::len`] if every key is smaller
    ///
    /// Useful when the caller wants to keep walking from that record. [`Block::seek`]
    /// hands back the record itself
    ///
    /// This is a binary search, so it decodes about log2(n) records
    ///
    /// # Errors
    ///
    /// Returns [`BlockError::BadOffsets`] or [`BlockError::Decode`] if a record it
    /// touches is bad
    pub(crate) fn seek_pos(&self, target: &InternalKey) -> Result<usize, BlockError> {
        let (mut lo, mut hi) = (0, self.len());
        let target = target.as_key_ref();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let record = self.record_ref_at(mid)?;
            if record.key >= target {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        Ok(lo)
    }

    /// Every record in order, decoded one at a time
    #[cfg(test)]
    pub(crate) fn iter(&self) -> impl Iterator<Item = Result<Record, BlockError>> + '_ {
        (0..self.len()).map(|i| self.record_at(i))
    }
}

/// Takes the 4 bytes starting at `at` and reads them as a little-endian `u32`
///
/// Panics if there aren't 4 bytes left, so callers check bounds first
fn read_u32(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + U32_SIZE].try_into().unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{allocations, ikey, rec, val};

    #[test]
    fn seek_finds_correct_record() {
        let decoded = Block::decode(three_record_block()).unwrap();

        assert_eq!(
            decoded.seek(&ikey(b"fig", 3)).unwrap(),
            Some(Record {
                key: ikey(b"fig", 3),
                entry: val(b"sour"),
            })
        );

        assert_eq!(
            decoded.seek(&ikey(b"fig", 5)).unwrap(),
            Some(Record {
                key: ikey(b"fig", 3),
                entry: val(b"sour"),
            })
        );

        assert_eq!(
            decoded.seek(&ikey(b"apple", 1)).unwrap(),
            Some(Record {
                key: ikey(b"fig", 7),
                entry: val(b"sweet"),
            })
        );

        assert_eq!(decoded.seek(&ikey(b"watermelon", 1)).unwrap(), None);
    }

    #[test]
    fn seek_pos_returns_lower_bound_position() {
        // [fig@7, fig@3, kiwi@5]
        let block = Block::decode(three_record_block()).unwrap();
        for (target, want) in [
            (ikey(b"apple", 1), 0),
            (ikey(b"fig", 7), 0),
            // fig@7 is too new for seq 5
            (ikey(b"fig", 5), 1),
            (ikey(b"fig", 1), 2),
            (ikey(b"kiwi", 5), 2),
            // nothing is >= target, so it's len()
            (ikey(b"kiwi", 1), 3),
            (ikey(b"watermelon", 1), 3),
        ] {
            assert_eq!(block.seek_pos(&target).unwrap(), want, "{target:?}");
        }
        let empty = Block::decode(BlockBuilder::new().finish().unwrap()).unwrap();
        assert_eq!(empty.seek_pos(&ikey(b"a", 1)).unwrap(), 0);
    }

    fn three_record_block() -> Vec<u8> {
        let mut b = BlockBuilder::new();
        b.add(&ikey(b"fig", 7), &val(b"sweet")).unwrap();
        b.add(&ikey(b"fig", 3), &val(b"sour")).unwrap();
        b.add(&ikey(b"kiwi", 5), &Entry::Tombstone).unwrap();
        b.finish().unwrap()
    }

    fn build(entries: &[(InternalKey, Entry)]) -> Vec<u8> {
        let mut b = BlockBuilder::new();
        for (k, e) in entries {
            b.add(k, e).unwrap();
        }
        b.finish().unwrap()
    }

    fn fix_crc(bytes: &mut Vec<u8>) {
        bytes.truncate(bytes.len() - 4);
        let crc = checksum::crc32c(bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
    }

    #[test]
    fn layout_puts_offsets_n_and_crc_after_records() {
        let bytes = three_record_block();
        assert_eq!(bytes.len(), 90);
        assert_eq!(read_u32(&bytes, 70), 0);
        assert_eq!(read_u32(&bytes, 74), 25);
        assert_eq!(read_u32(&bytes, 78), 49);
        assert_eq!(read_u32(&bytes, 82), 3);
        assert_eq!(read_u32(&bytes, 86), checksum::crc32c(&bytes[..86]));
    }

    #[test]
    fn builder_tracks_records_size_and_is_empty() {
        let mut b = BlockBuilder::new();
        assert!(b.is_empty());
        assert_eq!(b.records_size(), 0);
        b.add(&ikey(b"fig", 7), &val(b"sweet")).unwrap();
        assert!(!b.is_empty());
        assert_eq!(b.records_size(), 25);
        b.add(&ikey(b"fig", 3), &val(b"sour")).unwrap();
        assert_eq!(b.records_size(), 49);
        b.add(&ikey(b"kiwi", 5), &Entry::Tombstone).unwrap();
        assert_eq!(b.records_size(), 70);
    }

    #[test]
    fn empty_block_round_trips() {
        let bytes = BlockBuilder::new().finish().unwrap();
        assert_eq!(bytes.len(), 8);
        let block = Block::decode(bytes).unwrap();
        assert_eq!(block.len(), 0);
        assert!(block.is_empty());
        assert_eq!(block.seek(&ikey(b"a", 1)).unwrap(), None);
        assert_eq!(block.iter().count(), 0);
    }

    #[test]
    fn seek_on_single_record_block() {
        let block = Block::decode(build(&[(ikey(b"m", 4), val(b"x"))])).unwrap();
        assert_eq!(block.len(), 1);
        let only = Some(rec(b"m", 4, val(b"x")));
        assert_eq!(block.seek(&ikey(b"a", 1)).unwrap(), only);
        assert_eq!(block.seek(&ikey(b"m", 9)).unwrap(), only);
        assert_eq!(block.seek(&ikey(b"m", 4)).unwrap(), only);
        assert_eq!(block.seek(&ikey(b"m", 3)).unwrap(), None);
        assert_eq!(block.seek(&ikey(b"z", 1)).unwrap(), None);
    }

    #[test]
    fn iter_yields_every_record_in_order() {
        let block = Block::decode(three_record_block()).unwrap();
        let got: Vec<Record> = block.iter().map(|r| r.unwrap()).collect();
        assert_eq!(
            got,
            vec![
                rec(b"fig", 7, val(b"sweet")),
                rec(b"fig", 3, val(b"sour")),
                rec(b"kiwi", 5, Entry::Tombstone),
            ]
        );
    }

    #[test]
    fn empty_keys_values_and_non_utf8_survive() {
        let entries = vec![
            (ikey(b"", 2), val(b"")),
            (ikey(b"", 1), Entry::Tombstone),
            (ikey(&[0x00, 0xff], 3), val(&[0xde, 0xad])),
        ];
        let block = Block::decode(build(&entries)).unwrap();
        let got: Vec<Record> = block.iter().map(|r| r.unwrap()).collect();
        let want: Vec<Record> = entries
            .into_iter()
            .map(|(key, entry)| Record { key, entry })
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn seek_matches_linear_reference() {
        let mut entries = Vec::new();
        for k in [b"b".as_slice(), b"d", b"dd", b"f"] {
            for seq in [9, 6, 4, 1] {
                entries.push((ikey(k, seq), val(&[seq as u8])));
            }
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        let block = Block::decode(build(&entries)).unwrap();

        for k in [b"a".as_slice(), b"b", b"c", b"d", b"dd", b"e", b"f", b"g"] {
            for seq in 0..=10 {
                let target = ikey(k, seq);
                let want = entries
                    .iter()
                    .find(|(key, _)| key >= &target)
                    .map(|(key, entry)| Record {
                        key: key.clone(),
                        entry: entry.clone(),
                    });
                assert_eq!(block.seek(&target).unwrap(), want, "target {target:?}");
            }
        }
    }

    #[test]
    fn decode_rejects_inputs_under_8_bytes() {
        for size in 0..TRAILER_SIZE {
            assert!(
                matches!(Block::decode(vec![0u8; size]), Err(BlockError::TooShort)),
                "size {size}"
            );
        }
    }

    #[test]
    fn every_single_bit_flip_is_caught() {
        let good = three_record_block();
        for byte in 0..good.len() {
            for bit in 0..8 {
                let mut bytes = good.clone();
                bytes[byte] ^= 1 << bit;
                assert!(
                    matches!(Block::decode(bytes), Err(BlockError::ChecksumMismatch)),
                    "flip byte {byte} bit {bit}"
                );
            }
        }
    }

    #[test]
    fn n_too_large_for_block_is_bad_offsets() {
        let mut bytes = 1000u32.to_le_bytes().to_vec();
        bytes.extend_from_slice(&[0; 4]);
        fix_crc(&mut bytes);
        assert!(matches!(Block::decode(bytes), Err(BlockError::BadOffsets)));
    }

    #[test]
    fn n_u32_max_does_not_panic() {
        let mut bytes = u32::MAX.to_le_bytes().to_vec();
        bytes.extend_from_slice(&[0; 4]);
        fix_crc(&mut bytes);
        assert!(matches!(Block::decode(bytes), Err(BlockError::BadOffsets)));
    }

    #[test]
    fn leftover_bytes_without_records_are_bad_offsets() {
        // one byte no record owns, then a record count of 0
        let mut bytes = vec![7];
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.extend_from_slice(&[0; 4]);
        fix_crc(&mut bytes);
        assert!(matches!(Block::decode(bytes), Err(BlockError::BadOffsets)));
    }

    #[test]
    fn offset_pointing_into_trailer_is_bad_offsets() {
        let mut bytes = three_record_block();
        bytes[78..82].copy_from_slice(&70u32.to_le_bytes());
        fix_crc(&mut bytes);
        assert!(matches!(Block::decode(bytes), Err(BlockError::BadOffsets)));
    }

    #[test]
    fn offsets_out_of_order_are_bad_offsets() {
        let mut bytes = three_record_block();
        bytes[74..78].copy_from_slice(&49u32.to_le_bytes());
        bytes[78..82].copy_from_slice(&25u32.to_le_bytes());
        fix_crc(&mut bytes);
        assert!(matches!(Block::decode(bytes), Err(BlockError::BadOffsets)));
    }

    #[test]
    fn offset_landing_mid_record_is_bad_offsets() {
        let mut bytes = three_record_block();
        bytes[74..78].copy_from_slice(&30u32.to_le_bytes());
        fix_crc(&mut bytes);
        let block = Block::decode(bytes).unwrap();
        assert!(matches!(block.record_at(0), Err(BlockError::BadOffsets)));
    }

    #[test]
    fn record_header_overreaching_records_region_is_decode_error() {
        let mut bytes = three_record_block();
        // kiwi's key_len is at 58..62
        bytes[58..62].copy_from_slice(&100u32.to_le_bytes());
        fix_crc(&mut bytes);
        let block = Block::decode(bytes).unwrap();
        assert!(matches!(block.record_at(2), Err(BlockError::Decode(_))));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "out of range")]
    fn record_at_out_of_range_panics() {
        let block = Block::decode(three_record_block()).unwrap();
        let _ = block.record_at(3);
    }

    #[test]
    fn offset_past_records_is_bad_offsets() {
        let mut bytes = three_record_block();
        bytes[74..78].copy_from_slice(&500u32.to_le_bytes());
        fix_crc(&mut bytes);
        assert!(matches!(Block::decode(bytes), Err(BlockError::BadOffsets)));
    }

    #[test]
    fn record_ref_at_matches_record_at() {
        let block = Block::decode(three_record_block()).unwrap();
        for i in 0..block.len() {
            let borrowed = block.record_ref_at(i).unwrap();
            assert!(
                block
                    .data
                    .as_ptr_range()
                    .contains(&borrowed.key.user_key.as_ptr())
            );
            assert_eq!(borrowed.to_record(), block.record_at(i).unwrap());
        }
    }

    #[test]
    fn record_ref_at_rejects_a_record_that_doesnt_fill_its_space() {
        let mut bytes = three_record_block();
        bytes[74..78].copy_from_slice(&30u32.to_le_bytes());
        fix_crc(&mut bytes);
        let block = Block::decode(bytes).unwrap();
        assert!(matches!(
            block.record_ref_at(0),
            Err(BlockError::BadOffsets)
        ));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "out of range")]
    fn record_ref_at_out_of_range_panics() {
        let block = Block::decode(three_record_block()).unwrap();
        let _ = block.record_ref_at(3);
    }

    // the search only needs the key, but a bad value length still has to be an error
    #[test]
    fn searching_past_a_corrupt_value_is_an_error() {
        let mut bytes = three_record_block();
        // the middle record's value_len is at 38..42
        bytes[38..42].copy_from_slice(&100u32.to_le_bytes());
        fix_crc(&mut bytes);
        let block = Block::decode(bytes).unwrap();
        let target = ikey(b"fig", 7);
        assert!(matches!(
            block.seek_pos(&target),
            Err(BlockError::Decode(_))
        ));
        assert!(matches!(block.seek(&target), Err(BlockError::Decode(_))));
    }

    #[test]
    fn seek_pos_never_allocates() {
        let block = Block::decode(three_record_block()).unwrap();
        for target in [ikey(b"apple", 1), ikey(b"fig", 5), ikey(b"watermelon", 1)] {
            let (pos, count) = allocations(|| block.seek_pos(&target));
            pos.unwrap();
            assert_eq!(count, 0, "{target:?}");
        }
    }

    // one for the key and one for the value
    #[test]
    fn seek_only_allocates_for_the_record_it_returns() {
        let block = Block::decode(three_record_block()).unwrap();
        let target = ikey(b"fig", 5);
        let (found, count) = allocations(|| block.seek(&target));
        assert_eq!(found.unwrap(), Some(rec(b"fig", 3, val(b"sour"))));
        assert_eq!(count, 2);
    }
}
