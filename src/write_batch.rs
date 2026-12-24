//! A write batch is a list of puts and deletes encoded together as one unit
//!
//! The operations take consecutive sequence numbers in the order they were added,
//! so the header only stores the first one.
//! The operation at index `i` gets `start_seq + i`.
//!
//! An encoded batch is a 12 byte header, then one record per op:
//!
//! ```text
//! header   start_seq u64, count u32
//! put      kind 0x00, key_len u32, key, value_len u32, value
//! delete   kind 0x01, key_len u32, key
//! ```
//!
//! A delete has no value fields at all, unlike a tombstone in [`record`](crate::record),
//! which still writes `value_len = 0`
//!
//! Example: a put of `hello = hi` then a delete of `name`, starting at seq 11:
//!
//! ```text
//! offset  bytes                          meaning
//! 0       0B 00 00 00 00 00 00 00        start_seq 11
//! 8       02 00 00 00                    count 2
//!
//! 12      00                             put, seq 11
//! 13      05 00 00 00                    key_len 5
//! 17      68 65 6C 6C 6F                 "hello"
//! 22      02 00 00 00                    value_len 2
//! 26      68 69                          "hi"
//!
//! 28      01                             delete, seq 12
//! 29      04 00 00 00                    key_len 4
//! 33      6E 61 6D 65                    "name"
//! 37      end
//! ```
//!
//! Both encode and decode check the header. The count can't be 0 and `start_seq` can't be 0,
//! since seqs start at 1. The last op's seq, `start_seq + count - 1`, also has to fit in a
//! `u64`
//!
//! Note: decode reads records until the bytes run out and only then compares the count. So a
//! batch cut right between two records comes back as a [`CountMismatch`], and a batch cut
//! inside a record comes back as [`Truncated`]
//!
//! [`CountMismatch`]: WriteBatchDecodeError::CountMismatch
//! [`Truncated`]: WriteBatchDecodeError::Truncated

use crate::codec;
use crate::entry::{Entry, KIND_TOMBSTONE, KIND_VALUE};
use crate::keys::SeqNum;

/// Puts and deletes in the order they were added
#[derive(Debug, PartialEq, Eq, Default)]
pub(crate) struct WriteBatch {
    /// Each key with its new value or a tombstone. A key can show up more than once
    entries: Vec<(Vec<u8>, Entry)>,
}

/// Errors from [`WriteBatch::decode`]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WriteBatchDecodeError {
    /// The header breaks one of the rules in the [module docs](self)
    InvalidHeader(BatchHeaderError),
    /// The bytes ended partway through a field. `needed` is the field's size and `remaining`
    /// is what was left
    Truncated { needed: usize, remaining: usize },
    /// The header's count doesn't match the number of records read
    CountMismatch { expected: u32, got: usize },
    /// A kind byte that isn't `0x00` or `0x01`
    UnknownKind(u8),
}

impl From<codec::Truncated> for WriteBatchDecodeError {
    fn from(value: codec::Truncated) -> Self {
        Self::Truncated {
            needed: value.needed,
            remaining: value.remaining,
        }
    }
}

impl From<BatchHeaderError> for WriteBatchDecodeError {
    fn from(value: BatchHeaderError) -> Self {
        Self::InvalidHeader(value)
    }
}

/// Errors from [`WriteBatch::encode`]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WriteBatchEncodeError {
    /// The batch or `start_seq` breaks one of the header rules in the [module docs](self)
    InvalidHeader(BatchHeaderError),
    /// More than `u32::MAX` ops, so the count doesn't fit in the header
    TooManyOperations { n: usize },
    /// A key longer than `u32::MAX` bytes
    KeyTooLarge { len: usize },
    /// A value longer than `u32::MAX` bytes
    ValueTooLarge { len: usize },
}

impl From<BatchHeaderError> for WriteBatchEncodeError {
    fn from(value: BatchHeaderError) -> Self {
        Self::InvalidHeader(value)
    }
}

/// Why a header is invalid, shared by encode and decode
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BatchHeaderError {
    /// The count is 0
    EmptyBatch,
    /// `start_seq` is 0, but seqs start at 1
    ZeroStartSequence,
    /// The last op's seq, `start_seq + n - 1`, doesn't fit in a `u64`
    SequenceOverflow { start_seq: SeqNum, n: u32 },
}

impl WriteBatch {
    /// An empty batch
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Adds a put of `value` at `key`
    pub(crate) fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.entries.push((key, Entry::Value(value)));
    }

    /// Adds a delete of `key`, kept as a [`Tombstone`](Entry::Tombstone)
    pub(crate) fn remove(&mut self, key: Vec<u8>) {
        self.entries.push((key, Entry::Tombstone));
    }

    /// Number of ops added so far
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no ops have been added
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Gives back the ops in the order they were added
    pub(crate) fn into_entries(self) -> Vec<(Vec<u8>, Entry)> {
        self.entries
    }

    /// Encodes the batch with `start_seq` as the seq of its first op
    ///
    /// The [module docs](self) show the layout
    ///
    /// # Errors
    ///
    /// - [`WriteBatchEncodeError::InvalidHeader`] if the batch is empty, `start_seq` is 0, or
    ///   the last seq overflows
    /// - [`WriteBatchEncodeError::TooManyOperations`] if the count doesn't fit in a `u32`
    /// - [`WriteBatchEncodeError::KeyTooLarge`] or [`WriteBatchEncodeError::ValueTooLarge`]
    ///   if a key or value is longer than `u32::MAX` bytes
    pub(crate) fn encode(&self, start_seq: SeqNum) -> Result<Vec<u8>, WriteBatchEncodeError> {
        let mut encoded = Vec::new();
        let n = u32::try_from(self.len())
            .map_err(|_| WriteBatchEncodeError::TooManyOperations { n: self.len() })?;
        Self::validate_header(start_seq, n)?;
        encoded.extend_from_slice(&start_seq.to_le_bytes());
        encoded.extend_from_slice(&n.to_le_bytes());

        for (key, entry) in &self.entries {
            Self::encode_op(&mut encoded, key, entry)?;
        }
        Ok(encoded)
    }

    /// Appends one put or delete record
    fn encode_op(
        buf: &mut Vec<u8>,
        key: &[u8],
        entry: &Entry,
    ) -> Result<(), WriteBatchEncodeError> {
        let value = match entry {
            Entry::Value(bytes) => {
                buf.push(KIND_VALUE);
                Some(bytes)
            }
            Entry::Tombstone => {
                buf.push(KIND_TOMBSTONE);
                None
            }
        };
        codec::write_len_prefixed(buf, key)
            .map_err(|_| WriteBatchEncodeError::KeyTooLarge { len: key.len() })?;
        if let Some(bytes) = value {
            codec::write_len_prefixed(buf, bytes)
                .map_err(|_| WriteBatchEncodeError::ValueTooLarge { len: bytes.len() })?;
        }
        Ok(())
    }

    /// Reads a batch written by [`WriteBatch::encode`] and returns it with its `start_seq`
    ///
    /// # Errors
    ///
    /// - [`WriteBatchDecodeError::InvalidHeader`] if the header breaks a rule in the
    ///   [module docs](self)
    /// - [`WriteBatchDecodeError::Truncated`] if the bytes end partway through a field
    /// - [`WriteBatchDecodeError::UnknownKind`] if a kind byte isn't `0x00` or `0x01`
    /// - [`WriteBatchDecodeError::CountMismatch`] if the count doesn't match the records read
    pub(crate) fn decode(mut input: &[u8]) -> Result<(Self, SeqNum), WriteBatchDecodeError> {
        let mut entries: Vec<(Vec<u8>, Entry)> = Vec::new();
        // validate the header
        let start_seq = codec::read_u64(&mut input)?;
        let n = codec::read_u32(&mut input)?;
        Self::validate_header(start_seq, n)?;

        // loop reading records until the bytes run out
        while !input.is_empty() {
            let kind = codec::read_u8(&mut input)?;
            match kind {
                KIND_VALUE => {
                    let key = codec::read_len_prefixed(&mut input)?.to_vec();
                    let value = codec::read_len_prefixed(&mut input)?.to_vec();
                    entries.push((key, Entry::Value(value)));
                }
                KIND_TOMBSTONE => {
                    let key = codec::read_len_prefixed(&mut input)?.to_vec();
                    entries.push((key, Entry::Tombstone));
                }
                _ => return Err(WriteBatchDecodeError::UnknownKind(kind)),
            }
        }
        // verify the count matches, the only way to catch a cut between two records
        if n as usize != entries.len() {
            return Err(WriteBatchDecodeError::CountMismatch {
                expected: n,
                got: entries.len(),
            });
        }
        Ok((Self { entries }, start_seq))
    }

    /// Checks the header rules from the [module docs](self)
    fn validate_header(start_seq: SeqNum, n: u32) -> Result<(), BatchHeaderError> {
        if n == 0 {
            return Err(BatchHeaderError::EmptyBatch);
        }
        if start_seq == 0 {
            return Err(BatchHeaderError::ZeroStartSequence);
        }
        // n is at least 1 here, so `n - 1` can't underflow
        start_seq
            .checked_add(u64::from(n) - 1)
            .ok_or(BatchHeaderError::SequenceOverflow { start_seq, n })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{BatchHeaderError, WriteBatch, WriteBatchDecodeError, WriteBatchEncodeError};
    use crate::entry::Entry;

    /// The batch from the module docs. Its kind bytes sit at offsets 12 and 28
    fn example() -> WriteBatch {
        let mut batch = WriteBatch::new();
        batch.put(b"hello".to_vec(), b"hi".to_vec());
        batch.remove(b"name".to_vec());
        batch
    }

    /// [`example`] encoded at seq 11
    fn example_bytes() -> Vec<u8> {
        example().encode(11).unwrap()
    }

    #[test]
    fn round_trip_preserves_first_sequence_and_order() {
        let (batch, start) = WriteBatch::decode(&example_bytes()).unwrap();
        assert_eq!(start, 11);
        assert_eq!(batch.len(), 2);
        assert_eq!(
            batch.into_entries(),
            vec![
                (b"hello".to_vec(), Entry::Value(b"hi".to_vec())),
                (b"name".to_vec(), Entry::Tombstone),
            ]
        );
    }

    #[test]
    fn exact_payload_for_put_then_delete() {
        let mut expected = Vec::new();
        expected.extend_from_slice(&[11, 0, 0, 0, 0, 0, 0, 0]); // start_seq 11
        expected.extend_from_slice(&[2, 0, 0, 0]); // count 2
        expected.push(0); // put
        expected.extend_from_slice(&[5, 0, 0, 0]);
        expected.extend_from_slice(b"hello");
        expected.extend_from_slice(&[2, 0, 0, 0]);
        expected.extend_from_slice(b"hi");
        expected.push(1); // delete
        expected.extend_from_slice(&[4, 0, 0, 0]);
        expected.extend_from_slice(b"name");
        assert_eq!(expected.len(), 37);

        assert_eq!(example_bytes(), expected);
    }

    #[test]
    fn preserves_repeated_keys_empty_values_and_binary_data() {
        let mut batch = WriteBatch::new();
        assert!(batch.is_empty());
        assert_eq!(batch.len(), 0);
        batch.put(vec![], vec![]);
        batch.remove(vec![]);
        batch.put(vec![], vec![0, 255]);
        batch.remove(vec![255, 0]);
        assert!(!batch.is_empty());
        let start = 1_u64 << 40;
        let (decoded, seq) = WriteBatch::decode(&batch.encode(start).unwrap()).unwrap();
        assert_eq!(seq, start);
        assert_eq!(
            decoded.into_entries(),
            vec![
                (vec![], Entry::Value(vec![])),
                (vec![], Entry::Tombstone),
                (vec![], Entry::Value(vec![0, 255])),
                (vec![255, 0], Entry::Tombstone),
            ]
        );
    }

    #[test]
    fn round_trips_many_operations() {
        let mut batch = WriteBatch::new();
        let mut expected = Vec::new();
        for i in 0..1000_u32 {
            let key = i.to_be_bytes().to_vec();
            if i % 3 == 0 {
                batch.remove(key.clone());
                expected.push((key, Entry::Tombstone));
            } else {
                let value = vec![i as u8; i as usize % 50];
                batch.put(key.clone(), value.clone());
                expected.push((key, Entry::Value(value)));
            }
        }
        let (decoded, seq) = WriteBatch::decode(&batch.encode(7).unwrap()).unwrap();
        assert_eq!(seq, 7);
        assert_eq!(decoded.into_entries(), expected);
    }

    #[test]
    fn rejects_every_truncated_prefix_including_a_complete_first_put() {
        let bytes = example_bytes();
        for end in 0..bytes.len() {
            assert!(WriteBatch::decode(&bytes[..end]).is_err(), "cut at {end}");
        }
    }

    #[test]
    fn cut_between_records_is_a_count_mismatch() {
        let bytes = example_bytes();
        assert_eq!(
            WriteBatch::decode(&bytes[..12]),
            Err(WriteBatchDecodeError::CountMismatch {
                expected: 2,
                got: 0
            })
        );
        assert_eq!(
            WriteBatch::decode(&bytes[..28]),
            Err(WriteBatchDecodeError::CountMismatch {
                expected: 2,
                got: 1
            })
        );
    }

    #[test]
    fn cut_inside_header_is_truncated() {
        let bytes = example_bytes();
        assert_eq!(
            WriteBatch::decode(&[]),
            Err(WriteBatchDecodeError::Truncated {
                needed: 8,
                remaining: 0
            })
        );
        assert_eq!(
            WriteBatch::decode(&bytes[..10]),
            Err(WriteBatchDecodeError::Truncated {
                needed: 4,
                remaining: 2
            })
        );
    }

    #[test]
    fn decode_rejects_unknown_kind() {
        for offset in [12, 28] {
            let mut bytes = example_bytes();
            bytes[offset] = 99;
            assert_eq!(
                WriteBatch::decode(&bytes),
                Err(WriteBatchDecodeError::UnknownKind(99)),
                "kind at {offset}"
            );
        }
    }

    #[test]
    fn decode_rejects_lengths_past_the_end() {
        for (offset, remaining) in [(13, 20), (22, 11), (29, 4)] {
            let mut bytes = example_bytes();
            bytes[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
            assert_eq!(
                WriteBatch::decode(&bytes),
                Err(WriteBatchDecodeError::Truncated {
                    needed: u32::MAX as usize,
                    remaining
                }),
                "length at {offset}"
            );
        }
    }

    #[test]
    fn decode_rejects_wrong_count() {
        for count in [1, 3, u32::MAX] {
            let mut bytes = example_bytes();
            bytes[8..12].copy_from_slice(&count.to_le_bytes());
            assert_eq!(
                WriteBatch::decode(&bytes),
                Err(WriteBatchDecodeError::CountMismatch {
                    expected: count,
                    got: 2
                }),
                "count {count}"
            );
        }
    }

    #[test]
    fn decode_rejects_trailing_bytes() {
        let mut partial = example_bytes();
        partial.push(0);
        assert_eq!(
            WriteBatch::decode(&partial),
            Err(WriteBatchDecodeError::Truncated {
                needed: 4,
                remaining: 0
            })
        );

        let mut whole = example_bytes();
        whole.extend_from_slice(&[1, 1, 0, 0, 0, b'x']);
        assert_eq!(
            WriteBatch::decode(&whole),
            Err(WriteBatchDecodeError::CountMismatch {
                expected: 2,
                got: 3
            })
        );
    }

    #[test]
    fn encode_rejects_empty_batch() {
        assert_eq!(
            WriteBatch::new().encode(1),
            Err(WriteBatchEncodeError::InvalidHeader(
                BatchHeaderError::EmptyBatch
            ))
        );
    }

    #[test]
    fn decode_rejects_zero_count() {
        let mut header = [0; 12];
        header[0] = 1;
        assert_eq!(
            WriteBatch::decode(&header),
            Err(WriteBatchDecodeError::InvalidHeader(
                BatchHeaderError::EmptyBatch
            ))
        );
    }

    #[test]
    fn encode_rejects_zero_sequence() {
        assert_eq!(
            example().encode(0),
            Err(WriteBatchEncodeError::InvalidHeader(
                BatchHeaderError::ZeroStartSequence
            ))
        );
    }

    #[test]
    fn encode_rejects_sequence_overflow() {
        assert_eq!(
            example().encode(u64::MAX),
            Err(WriteBatchEncodeError::InvalidHeader(
                BatchHeaderError::SequenceOverflow {
                    start_seq: u64::MAX,
                    n: 2
                }
            ))
        );
    }

    #[test]
    fn last_allowed_sequence_is_valid() {
        let bytes = example().encode(u64::MAX - 1).unwrap();
        assert_eq!(WriteBatch::decode(&bytes).unwrap().1, u64::MAX - 1);
        let mut single = WriteBatch::new();
        single.remove(vec![1]);
        let last = single.encode(u64::MAX).unwrap();
        assert_eq!(WriteBatch::decode(&last).unwrap().1, u64::MAX);
    }

    #[test]
    fn decode_rejects_zero_sequence() {
        let mut bytes = example_bytes();
        bytes[..8].fill(0);
        assert_eq!(
            WriteBatch::decode(&bytes),
            Err(WriteBatchDecodeError::InvalidHeader(
                BatchHeaderError::ZeroStartSequence
            ))
        );
    }

    #[test]
    fn decode_rejects_sequence_overflow() {
        let mut bytes = example_bytes();
        bytes[..8].fill(255);
        assert_eq!(
            WriteBatch::decode(&bytes),
            Err(WriteBatchDecodeError::InvalidHeader(
                BatchHeaderError::SequenceOverflow {
                    start_seq: u64::MAX,
                    n: 2
                }
            ))
        );
    }
}
