//! A version edit represents one change to the set of live tables,
//! like adding a new table or removing a table
//!
//! The manifest is a log of these version edits. Each edit details which tables a flush/compaction
//! added/removed, with the latest file number and seq. Replaying every edit from the start
//! of the manifest rebuilds the set of live tables after a restart
//!
//! An edit is a list of tagged fields written back to back. Each field is a one byte tag that
//! says which field comes next, then its value:
//!
//! ```text
//! tag  field             value
//! 1    next_file_number  u64
//! 2    last_seq          u64
//! 3    deleted file      level u8, then file number u64
//! 4    new file          a FileMeta
//! 5    log_number        u64
//! ```
//!
//! A field that didn't change is left out, and a list gets one field per item. That way an edit
//! needs no header or counts, and the decoder reads tags until the bytes run out
//!
//! Example: the edit a flush writes after turning keys `banana` to `plum` (seqs 6 to 8) into
//! table 5. The table is 2300 bytes, new writes go to WAL 6, and the next free file number is 7:
//!
//! ```text
//! offset  bytes                          meaning
//! 0       01                             tag 1: next_file_number
//! 1       07 00 00 00 00 00 00 00        7
//!
//! 9       02                             tag 2: last_seq
//! 10      08 00 00 00 00 00 00 00        8
//!
//! 18      05                             tag 5: log_number
//! 19      06 00 00 00 00 00 00 00        6
//!
//! 27      04                             tag 4: new file
//! 28      05 00 00 00 00 00 00 00        number 5
//! 36      00                             level 0
//! 37      FC 08 00 00 00 00 00 00        file_size 2300 (0x08FC)
//! 45      06 00 00 00                    smallest: user key length 6
//! 49      62 61 6E 61 6E 61              "banana"
//! 55      06 00 00 00 00 00 00 00        smallest seq 6
//! 63      04 00 00 00                    largest: user key length 4
//! 67      70 6C 75 6D                    "plum"
//! 71      08 00 00 00 00 00 00 00        largest seq 8
//! 79      06 00 00 00 00 00 00 00        min_seq 6
//! 87      08 00 00 00 00 00 00 00        max_seq 8
//! 95      end
//! ```

use crate::codec;
use crate::keys::{InternalKey, SeqNum};
use crate::sstable::SsTableMeta;

const TAG_NEXT_FILE_NUMBER: u8 = 1;
const TAG_LAST_SEQ: u8 = 2;
const TAG_DELETED_FILE: u8 = 3;
const TAG_NEW_FILE: u8 = 4;
const TAG_LOG_NUMBER: u8 = 5;

/// Errors from [`VersionEdit::decode`]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum VersionEditDecodeError {
    /// The bytes ended partway through a field. `needed` is the field's size and `remaining`
    /// is what was left
    Truncated { needed: usize, remaining: usize },
    /// A tag byte that isn't 1-5. Carries the byte it got
    UnknownTag(u8),
}

impl From<codec::Truncated> for VersionEditDecodeError {
    fn from(value: codec::Truncated) -> Self {
        Self::Truncated {
            needed: value.needed,
            remaining: value.remaining,
        }
    }
}

/// Facts about one table, kept in the manifest so the engine knows where a table sits and
/// what keys and seqs it holds without opening it
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileMeta {
    /// Tells you which file, so a `file_number` of 5 means `000005.sst`
    pub(crate) file_number: u64,
    /// Which level it's in. A flushed table starts at 0
    pub(crate) level: u8,
    /// Size of the file in bytes, which open will check against the file on disk
    pub(crate) file_size: u64,
    /// First key in the table
    pub(crate) smallest: InternalKey,
    /// Last key in the table
    pub(crate) largest: InternalKey,
    /// Lowest seq in the table
    pub(crate) min_seq: SeqNum,
    /// Highest seq in the table
    pub(crate) max_seq: SeqNum,
}

impl FileMeta {
    /// Builds the entry for a table that [`SsTableBuilder::finish`] just wrote
    ///
    /// Keeps everything from `meta` except the record count, which the manifest doesn't
    /// need
    ///
    /// [`SsTableBuilder::finish`]: crate::sstable::SsTableBuilder::finish
    pub(crate) fn new(file_number: u64, level: u8, meta: SsTableMeta) -> Self {
        Self {
            file_number,
            level,
            file_size: meta.file_size,
            smallest: meta.smallest,
            largest: meta.largest,
            min_seq: meta.min_seq,
            max_seq: meta.max_seq,
        }
    }

    /// Whether `user_key` falls inside the table's key range.
    pub(crate) fn covers(&self, user_key: &[u8]) -> bool {
        self.smallest.user_key.as_slice() <= user_key
            && user_key <= self.largest.user_key.as_slice()
    }

    /// Whether the table has any part of its key range inside `lo..=hi`
    pub(crate) fn overlaps(&self, lo: &[u8], hi: &[u8]) -> bool {
        self.largest.user_key.as_slice() >= lo && self.smallest.user_key.as_slice() <= hi
    }

    /// Appends the fields to `buf` in the order they're declared, without a tag
    ///
    /// The numbers are `u64`s and the level is one byte. Each key is written by
    /// [`write_key`] as a `u32` length, the user key bytes, then the seq. The
    /// [module docs](self) show every byte for one table
    ///
    /// # Panics
    ///
    /// Panics if a user key is longer than `u32::MAX` bytes. This can't happen for a key that
    /// came from a table, since [`record::encode`](crate::record::encode) rejects those keys anyway
    pub(crate) fn encode_into(&self, buf: &mut Vec<u8>) {
        buf.extend_from_slice(&self.file_number.to_le_bytes());
        buf.push(self.level);
        buf.extend_from_slice(&self.file_size.to_le_bytes());

        write_key(&self.smallest, buf);
        write_key(&self.largest, buf);

        buf.extend_from_slice(&self.min_seq.to_le_bytes());
        buf.extend_from_slice(&self.max_seq.to_le_bytes());
    }

    /// Reads a [`FileMeta`] written by [`FileMeta::encode_into`] off the front of `input`
    ///
    /// `input` is a `&mut &[u8]`, a mutable reference to a slice. Each read moves the slice
    /// forward past the bytes it used, so it works like a cursor. When this returns, `input`
    /// starts right after the table's last field, which is where the next tag is
    ///
    /// # Errors
    ///
    /// Returns [`VersionEditDecodeError::Truncated`] if `input` ends partway through a field
    pub(crate) fn decode_from(input: &mut &[u8]) -> Result<Self, VersionEditDecodeError> {
        Ok(Self {
            file_number: codec::read_u64(input)?,
            level: codec::read_u8(input)?,
            file_size: codec::read_u64(input)?,
            smallest: read_key(input)?,
            largest: read_key(input)?,
            min_seq: codec::read_u64(input)?,
            max_seq: codec::read_u64(input)?,
        })
    }
}

/// A table that a version edit removes
///
/// The level is stored along with the file number so applying the edit can go straight to
/// the right level instead of searching all of them
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeletedFile {
    /// Level the table was in
    pub(crate) level: u8,
    /// Which file, same as [`FileMeta::file_number`]
    pub(crate) file_number: u64,
}

/// One manifest record, the change a single flush or compaction made
///
/// A field that's `None` or empty isn't written
///
/// Deleted files come before new files, the same order they'll be applied in. That way a
/// table moved to another level is a delete plus a new file with the same number, and the
/// delete from its old level happens first
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct VersionEdit {
    /// Next value to assign to an upcoming file
    pub(crate) next_file_number: Option<u64>,
    /// Highest seq handed out as of this edit
    pub(crate) last_seq: Option<SeqNum>,
    /// Oldest WAL that recovery must replay
    pub(crate) log_number: Option<u64>,
    /// Files this change removes
    pub(crate) deleted_files: Vec<DeletedFile>,
    /// Files this change makes live
    pub(crate) new_files: Vec<FileMeta>,
}

impl VersionEdit {
    /// Writes the edit as tagged fields
    ///
    /// The fields go out in this order: `next_file_number`, `last_seq`, `log_number`, every
    /// deleted file, then every new file.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut v = Vec::new();
        if let Some(nfn) = self.next_file_number {
            v.push(TAG_NEXT_FILE_NUMBER);
            v.extend_from_slice(&nfn.to_le_bytes());
        }
        if let Some(seq) = self.last_seq {
            v.push(TAG_LAST_SEQ);
            v.extend_from_slice(&seq.to_le_bytes());
        }
        if let Some(log) = self.log_number {
            v.push(TAG_LOG_NUMBER);
            v.extend_from_slice(&log.to_le_bytes());
        }
        for deleted_file in &self.deleted_files {
            v.push(TAG_DELETED_FILE);
            v.push(deleted_file.level);
            v.extend_from_slice(&deleted_file.file_number.to_le_bytes());
        }

        for new_file in &self.new_files {
            v.push(TAG_NEW_FILE);
            new_file.encode_into(&mut v);
        }
        v
    }

    /// Reads an edit written by [`VersionEdit::encode`]
    ///
    /// Fields can come in any order. Empty `bytes` is a valid edit that changes nothing
    ///
    /// # Errors
    ///
    /// - [`VersionEditDecodeError::Truncated`] if `bytes` ends partway through a field
    /// - [`VersionEditDecodeError::UnknownTag`] if a tag byte isn't 1-5
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, VersionEditDecodeError> {
        let mut input = bytes;
        let mut ve = VersionEdit::default();
        while !input.is_empty() {
            let tag = codec::read_u8(&mut input)?;
            // a number field that shows up twice overwrites the first, so the last one wins
            match tag {
                TAG_NEXT_FILE_NUMBER => ve.next_file_number = Some(codec::read_u64(&mut input)?),
                TAG_LAST_SEQ => ve.last_seq = Some(codec::read_u64(&mut input)?),
                TAG_DELETED_FILE => ve.deleted_files.push(DeletedFile {
                    level: codec::read_u8(&mut input)?,
                    file_number: codec::read_u64(&mut input)?,
                }),
                TAG_NEW_FILE => ve.new_files.push(FileMeta::decode_from(&mut input)?),
                TAG_LOG_NUMBER => ve.log_number = Some(codec::read_u64(&mut input)?),
                _ => return Err(VersionEditDecodeError::UnknownTag(tag)),
            }
        }
        Ok(ve)
    }
}

/// Appends a key as a `u32` user key length, the user key bytes, then a `u64` seq
fn write_key(ikey: &InternalKey, buf: &mut Vec<u8>) {
    codec::write_len_prefixed(buf, &ikey.user_key)
        .expect("key came from a table, so its length fits in u32");
    buf.extend_from_slice(&ikey.seq.to_le_bytes());
}

/// Takes a key written by [`write_key`] off the front of `input`
fn read_key(input: &mut &[u8]) -> Result<InternalKey, VersionEditDecodeError> {
    let user_key = codec::read_len_prefixed(input)?.to_vec();
    let seq = codec::read_u64(input)?;
    Ok(InternalKey { user_key, seq })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::ikey;

    fn flush_of_5() -> VersionEdit {
        VersionEdit {
            next_file_number: Some(6),
            last_seq: Some(8),
            deleted_files: vec![],
            new_files: vec![FileMeta {
                file_number: 5,
                level: 0,
                file_size: 2300,
                smallest: ikey(b"banana", 6),
                largest: ikey(b"plum", 8),
                min_seq: 6,
                max_seq: 8,
            }],
            log_number: None,
        }
    }

    /// [`flush_of_5`] plus a deleted file, so it has one field of every tag. The fields start
    /// at offsets 0, 9, 18, and 28, and the edit ends at 96
    fn one_of_each() -> VersionEdit {
        VersionEdit {
            deleted_files: vec![DeletedFile {
                level: 0,
                file_number: 4,
            }],
            ..flush_of_5()
        }
    }

    #[test]
    fn a_table_covers_both_ends_of_its_range_and_everything_between() {
        let meta = flush_of_5().new_files.remove(0);
        for key in ["banana", "banana2", "fig", "plum"] {
            assert!(meta.covers(key.as_bytes()), "{key}");
        }
        for key in ["", "apple", "banan", "plum2", "zebra"] {
            assert!(!meta.covers(key.as_bytes()), "{key}");
        }
    }

    #[test]
    fn encodes_to_the_hand_written_bytes_and_decodes_back() {
        let mut expected = Vec::new();
        expected.extend_from_slice(&[1, 6, 0, 0, 0, 0, 0, 0, 0]); // next_file_number = 6
        expected.extend_from_slice(&[2, 8, 0, 0, 0, 0, 0, 0, 0]); // last_seq = 8
        expected.push(4); // new file
        expected.extend_from_slice(&[5, 0, 0, 0, 0, 0, 0, 0]); // number 5
        expected.push(0); // level 0
        expected.extend_from_slice(&[252, 8, 0, 0, 0, 0, 0, 0]); // file_size 2300
        expected.extend_from_slice(&[6, 0, 0, 0]); // smallest: key length 6
        expected.extend_from_slice(b"banana");
        expected.extend_from_slice(&[6, 0, 0, 0, 0, 0, 0, 0]); // smallest seq 6
        expected.extend_from_slice(&[4, 0, 0, 0]); // largest: key length 4
        expected.extend_from_slice(b"plum");
        expected.extend_from_slice(&[8, 0, 0, 0, 0, 0, 0, 0]); // largest seq 8
        expected.extend_from_slice(&[6, 0, 0, 0, 0, 0, 0, 0]); // min_seq 6
        expected.extend_from_slice(&[8, 0, 0, 0, 0, 0, 0, 0]); // max_seq 8
        assert_eq!(expected.len(), 86);

        assert_eq!(flush_of_5().encode(), expected);
        assert_eq!(VersionEdit::decode(&expected), Ok(flush_of_5()));
    }

    #[test]
    fn a_flush_edit_matches_the_module_doc_example() {
        let edit = VersionEdit {
            next_file_number: Some(7),
            log_number: Some(6),
            ..flush_of_5()
        };
        let bytes = edit.encode();
        assert_eq!(bytes.len(), 95);
        assert_eq!(bytes[..9], [1, 7, 0, 0, 0, 0, 0, 0, 0]); // next_file_number = 7
        assert_eq!(bytes[9..18], [2, 8, 0, 0, 0, 0, 0, 0, 0]); // last_seq = 8
        assert_eq!(bytes[18..27], [5, 6, 0, 0, 0, 0, 0, 0, 0]); // log_number = 6
        // the table is the same as in the test above, just 9 bytes later
        assert_eq!(bytes[27..], flush_of_5().encode()[18..]);
        assert_eq!(VersionEdit::decode(&bytes), Ok(edit));
    }

    #[test]
    fn all_gced_compaction_edit_encodes_to_the_hand_written_bytes() {
        let edit = VersionEdit {
            next_file_number: Some(6),
            last_seq: Some(8),
            deleted_files: vec![
                DeletedFile {
                    level: 0,
                    file_number: 4,
                },
                DeletedFile {
                    level: 0,
                    file_number: 5,
                },
            ],
            new_files: vec![],
            log_number: None,
        };
        let mut expected = Vec::new();
        expected.extend_from_slice(&[1, 6, 0, 0, 0, 0, 0, 0, 0]); // next_file_number = 6
        expected.extend_from_slice(&[2, 8, 0, 0, 0, 0, 0, 0, 0]); // last_seq = 8
        expected.extend_from_slice(&[3, 0, 4, 0, 0, 0, 0, 0, 0, 0]); // delete file 4 at level 0
        expected.extend_from_slice(&[3, 0, 5, 0, 0, 0, 0, 0, 0, 0]); // delete file 5 at level 0
        assert_eq!(expected.len(), 38);

        assert_eq!(edit.encode(), expected);
        assert_eq!(VersionEdit::decode(&expected), Ok(edit));
    }

    #[test]
    fn two_new_files_are_two_tagged_fields_back_to_back() {
        let edit = VersionEdit {
            next_file_number: Some(4),
            last_seq: Some(5),
            deleted_files: vec![],
            new_files: vec![
                FileMeta {
                    file_number: 2,
                    level: 0,
                    file_size: 4210,
                    smallest: ikey(b"apple", 1),
                    largest: ikey(b"fig", 3),
                    min_seq: 1,
                    max_seq: 3,
                },
                FileMeta {
                    file_number: 3,
                    level: 0,
                    file_size: 3980,
                    smallest: ikey(b"apple", 5),
                    largest: ikey(b"kiwi", 4),
                    min_seq: 4,
                    max_seq: 5,
                },
            ],
            log_number: None,
        };
        let bytes = edit.encode();

        assert_eq!(bytes.len(), 151);
        assert_eq!(bytes[18], TAG_NEW_FILE);
        assert_eq!(bytes[84], TAG_NEW_FILE);
        assert_eq!(VersionEdit::decode(&bytes), Ok(edit));
    }

    #[test]
    fn empty_edit_is_zero_bytes_and_decodes_to_default() {
        assert_eq!(VersionEdit::default().encode(), Vec::<u8>::new());
        assert_eq!(VersionEdit::decode(&[]), Ok(VersionEdit::default()));
    }

    #[test]
    fn none_fields_are_not_written() {
        let edit = VersionEdit {
            deleted_files: vec![DeletedFile {
                level: 0,
                file_number: 7,
            }],
            ..VersionEdit::default()
        };
        let bytes = edit.encode();

        assert_eq!(bytes, [3, 0, 7, 0, 0, 0, 0, 0, 0, 0]);
        let decoded = VersionEdit::decode(&bytes).unwrap();
        assert_eq!(decoded.next_file_number, None);
        assert_eq!(decoded.last_seq, None);
    }

    #[test]
    fn extreme_values_and_odd_keys_round_trip() {
        let edit = VersionEdit {
            next_file_number: Some(u64::MAX),
            last_seq: Some(u64::MAX),
            deleted_files: vec![
                DeletedFile {
                    level: u8::MAX,
                    file_number: u64::MAX,
                },
                DeletedFile {
                    level: 3,
                    file_number: 0,
                },
            ],
            new_files: vec![FileMeta {
                file_number: u64::MAX,
                level: u8::MAX,
                file_size: u64::MAX,
                smallest: ikey(b"", 0),
                largest: ikey(&[0xFF, 0x00, 0xFE], u64::MAX),
                min_seq: 0,
                max_seq: u64::MAX,
            }],
            log_number: None,
        };

        assert_eq!(VersionEdit::decode(&edit.encode()), Ok(edit));
    }

    #[test]
    fn decodes_fields_in_any_order() {
        // the reverse of the order encode writes them in
        let mut bytes = VersionEdit {
            new_files: flush_of_5().new_files,
            ..VersionEdit::default()
        }
        .encode();
        bytes.extend(
            VersionEdit {
                deleted_files: vec![DeletedFile {
                    level: 0,
                    file_number: 4,
                }],
                ..VersionEdit::default()
            }
            .encode(),
        );
        bytes.extend(
            VersionEdit {
                last_seq: Some(8),
                ..VersionEdit::default()
            }
            .encode(),
        );
        bytes.extend(
            VersionEdit {
                next_file_number: Some(6),
                ..VersionEdit::default()
            }
            .encode(),
        );

        assert_eq!(VersionEdit::decode(&bytes), Ok(one_of_each()));
    }

    #[test]
    fn repeated_number_fields_keep_the_last_one() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&[1, 6, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[2, 3, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[1, 9, 0, 0, 0, 0, 0, 0, 0]);
        bytes.extend_from_slice(&[2, 7, 0, 0, 0, 0, 0, 0, 0]);

        let edit = VersionEdit::decode(&bytes).unwrap();
        assert_eq!(edit.next_file_number, Some(9));
        assert_eq!(edit.last_seq, Some(7));
    }

    #[test]
    fn unknown_tag_is_an_error() {
        assert_eq!(
            VersionEdit::decode(&[0]),
            Err(VersionEditDecodeError::UnknownTag(0))
        );
        assert_eq!(
            VersionEdit::decode(&[6, 0, 0, 0, 0, 0, 0, 0, 0]),
            Err(VersionEditDecodeError::UnknownTag(6))
        );
    }

    #[test]
    fn unknown_tag_after_valid_fields_fails_the_whole_edit() {
        let mut bytes = flush_of_5().encode();
        bytes.push(9);

        assert_eq!(
            VersionEdit::decode(&bytes),
            Err(VersionEditDecodeError::UnknownTag(9))
        );
    }

    #[test]
    fn every_cut_inside_a_field_is_truncated_and_cuts_on_a_boundary_decode() {
        // a cut that lands exactly between fields is a shorter valid edit. only the log
        // record's length and checksum can tell that apart from the whole edit
        let bytes = one_of_each().encode();
        assert_eq!(bytes.len(), 96);
        let boundaries = [0, 9, 18, 28];

        for cut in 0..bytes.len() {
            let result = VersionEdit::decode(&bytes[..cut]);
            if boundaries.contains(&cut) {
                assert!(result.is_ok(), "cut at {cut} should decode, got {result:?}");
            } else {
                assert!(
                    matches!(result, Err(VersionEditDecodeError::Truncated { .. })),
                    "cut at {cut}, got {result:?}"
                );
            }
        }
        assert_eq!(VersionEdit::decode(&bytes), Ok(one_of_each()));
    }

    #[test]
    fn key_length_past_the_end_is_truncated_without_panicking() {
        let mut bytes = vec![TAG_NEW_FILE];
        bytes.extend_from_slice(&[5, 0, 0, 0, 0, 0, 0, 0]);
        bytes.push(0);
        bytes.extend_from_slice(&[0; 8]);
        bytes.extend_from_slice(&u32::MAX.to_le_bytes());
        bytes.extend_from_slice(b"short");

        assert_eq!(
            VersionEdit::decode(&bytes),
            Err(VersionEditDecodeError::Truncated {
                needed: u32::MAX as usize,
                remaining: 5
            })
        );
    }

    #[test]
    fn decode_from_leaves_input_right_after_the_file() {
        let file = &flush_of_5().new_files[0];
        let mut bytes = Vec::new();
        file.encode_into(&mut bytes);
        bytes.extend_from_slice(&[0xAA, 0xBB]);

        let mut input = bytes.as_slice();
        assert_eq!(FileMeta::decode_from(&mut input).as_ref(), Ok(file));
        assert_eq!(input, [0xAA, 0xBB]);
    }

    #[test]
    fn file_meta_new_copies_the_builder_meta() {
        let meta = SsTableMeta {
            smallest: ikey(b"banana", 6),
            largest: ikey(b"plum", 8),
            min_seq: 6,
            max_seq: 8,
            n: 3,
            file_size: 2300,
        };

        assert_eq!(FileMeta::new(5, 0, meta), flush_of_5().new_files[0]);
    }
    #[test]
    fn flush_edit_holds_the_table_and_log_number_together() {
        let edit = VersionEdit {
            next_file_number: Some(7),
            log_number: Some(6),
            ..flush_of_5()
        };

        let recovered = VersionEdit::decode(&edit.encode()).unwrap();

        assert_eq!(recovered.new_files[0].file_number, 5);
        assert_eq!(recovered.log_number, Some(6));
        assert_eq!(recovered, edit);
    }

    #[test]
    fn log_number_is_tag_five_and_eight_little_endian_bytes() {
        let edit = VersionEdit {
            log_number: Some(0x0102_0304_0506_0708),
            ..Default::default()
        };
        let expected = [5, 8, 7, 6, 5, 4, 3, 2, 1];
        assert_eq!(edit.encode(), expected);
        assert_eq!(VersionEdit::decode(&expected).unwrap(), edit);
    }

    #[test]
    fn legacy_edit_omits_log_number_and_round_trips_unchanged() {
        let bytes = [1, 6, 0, 0, 0, 0, 0, 0, 0, 2, 8, 0, 0, 0, 0, 0, 0, 0];
        let edit = VersionEdit::decode(&bytes).unwrap();
        assert_eq!(edit.log_number, None);
        assert_eq!(edit.next_file_number, Some(6));
        assert_eq!(edit.last_seq, Some(8));
        assert_eq!(edit.encode(), bytes);
    }

    #[test]
    fn log_number_can_appear_around_other_fields_and_last_one_wins() {
        let mut bytes = vec![5, 2, 0, 0, 0, 0, 0, 0, 0];
        bytes.extend(one_of_each().encode());
        bytes.extend_from_slice(&[5, 4, 0, 0, 0, 0, 0, 0, 0]);
        let expected = VersionEdit {
            log_number: Some(4),
            ..one_of_each()
        };
        assert_eq!(VersionEdit::decode(&bytes).unwrap(), expected);
        assert_eq!(VersionEdit::decode(&expected.encode()).unwrap(), expected);
    }

    #[test]
    fn incomplete_log_number_rejects_the_whole_edit() {
        let mut bytes = flush_of_5().encode();
        bytes.push(5);
        for remaining in 0..8 {
            assert_eq!(
                VersionEdit::decode(&bytes),
                Err(VersionEditDecodeError::Truncated {
                    needed: 8,
                    remaining
                }),
                "partial log number with {remaining} bytes"
            );
            bytes.push(0);
        }
    }
}
