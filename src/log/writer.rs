//! Owns one open log file. Hand it records and it turns them into fragments
//!
//! [`format`](super::format) has the bytes of one fragment, and this module decides where
//! each one goes. The writer remembers how far into the current block it is. For each record
//! it pads the rest of the block with zeros if fewer than [`HEADER_SIZE`] bytes are left, then
//! puts as much of the record as fits into one fragment, and repeats in the next block until
//! the record is used up
//!
//! The padding is what keeps a fragment from crossing into the next block. That way a reader
//! can work through one block at a time, and any tail shorter than a header is padding
//!
//! Example: three records, where A is 32756 bytes, B is 70000 bytes, and C is `hello`. Each
//! box is one fragment with its type and header + payload bytes. The numbers above the boxes
//! are file offsets:
//!
//! ```text
//!          0                                   32763     32768
//!          ┌───────────────────────────────────┬─────────┐
//! block 0  │ A  Full    7 + 32756              │ 5 zeros │
//!          └───────────────────────────────────┴─────────┘
//!          32768                                         65536
//!          ┌─────────────────────────────────────────────┐
//! block 1  │ B  First   7 + 32761                        │
//!          └─────────────────────────────────────────────┘
//!          65536                                         98304
//!          ┌─────────────────────────────────────────────┐
//! block 2  │ B  Middle  7 + 32761                        │
//!          └─────────────────────────────────────────────┘
//!          98304                 102789             102801
//!          ┌─────────────────────┬──────────────────┐
//! block 3  │ B  Last    7 + 4478 │ C  Full    7 + 5 │
//!          └─────────────────────┴──────────────────┘
//! ```
//!
//! A leaves 5 bytes in block 0, too few for a header, so they become zeros. B is too big for
//! one block, so it's cut into a First, a Middle, and a Last of 32761 + 32761 + 4478 bytes.
//! C fits right after B's last fragment. The file ends at 102801 and the writer is 4497 bytes
//! into block 3 (102801 - 98304)
//!
//! Note: a record isn't on disk until [`LogWriter::sync`]. Before that the OS can still be
//! holding it in memory, and a crash loses it

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use crate::log::format::{BLOCK_SIZE, HEADER_SIZE, RecordType, encode_fragment};

/// Appends records to a new log file, cut into fragments that never cross a block
pub(crate) struct LogWriter {
    /// The log file, opened for writing
    file: File,
    /// How far into the current block the next fragment goes. Can be [`BLOCK_SIZE`] right
    /// after a fragment fills a block exactly
    block_offset: usize,
    /// Set once a write or sync fails, and every later call returns an error
    failed: bool,
}

impl LogWriter {
    /// Creates a new log file at `path`, starting at the front of block 0
    ///
    /// The file is opened with `create_new`, so an old log at the same path is never
    /// overwritten. Syncing the directory, so the new file itself survives a crash, is left to
    /// the caller
    ///
    /// # Errors
    ///
    /// Returns the error from opening the file, which is `AlreadyExists` if something is
    /// already at `path`
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        Ok(Self {
            file,
            block_offset: 0,
            failed: false,
        })
    }

    /// Appends one record, cut into as many fragments as it needs
    ///
    /// Every fragment, and any padding, is built in one buffer first. So the whole record goes
    /// to the file in a single `write_all`
    ///
    /// When exactly [`HEADER_SIZE`] bytes are left in the block, the record starts with an
    /// empty [`RecordType::First`] there. A header with no payload still fits, so nothing needs
    /// padding
    ///
    /// # Errors
    ///
    /// Returns the error from writing to the file. Part of the record may already be in the
    /// file by then, so `block_offset` no longer matches the file. The writer remembers the
    /// failure, and this and [`LogWriter::sync`] fail right away from then on
    pub(crate) fn add_record(&mut self, payload: &[u8]) -> io::Result<()> {
        self.check_not_failed()?;
        let mut buf = Vec::new();
        let mut rest = payload;
        let mut is_first = true;
        let mut offset = self.block_offset;
        loop {
            // if fewer than HEADER_SIZE bytes left in this block then not even an empty fragment
            // fits, so fill them with zeros and start the next block
            let room = BLOCK_SIZE - offset;
            if room < HEADER_SIZE {
                buf.resize(buf.len() + room, 0);
                offset = 0;
            }
            let len = rest.len().min(BLOCK_SIZE - offset - HEADER_SIZE);
            let is_last = len == rest.len();
            let record_type = match (is_first, is_last) {
                (true, true) => RecordType::Full,
                (true, false) => RecordType::First,
                (false, false) => RecordType::Middle,
                (false, true) => RecordType::Last,
            };
            encode_fragment(record_type, &rest[..len], &mut buf);
            offset += HEADER_SIZE + len;
            rest = &rest[len..];
            is_first = false;
            // break if this was the end of the record
            if is_last {
                break;
            }
        }
        // block_offset can only move if the whole record made it into the file
        if let Err(e) = self.file.write_all(&buf) {
            self.failed = true;
            return Err(e);
        }
        self.block_offset = offset;

        Ok(())
    }

    /// Flushes every record written so far to disk, so it survives a crash
    ///
    /// Uses `sync_data`, which saves the file's bytes and its new length. It skips metadata a
    /// reader doesn't need, like timestamps, so it's cheaper than `sync_all`
    ///
    /// # Errors
    ///
    /// Returns the error from `File::sync_data`. That also stops the writer, the same as a
    /// failed write
    pub(crate) fn sync(&mut self) -> io::Result<()> {
        self.check_not_failed()?;
        let result = self.file.sync_data();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    /// Returns an error if an earlier write or sync failed
    fn check_not_failed(&self) -> io::Result<()> {
        if self.failed {
            return Err(io::Error::other(
                "an earlier write or sync to this log failed",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
impl LogWriter {
    /// Marks the writer as failed, so tests can act like a full disk
    pub(crate) fn fail(&mut self) {
        self.failed = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::format::decode_fragment;
    use crate::test_util::{pattern, write_log};
    use std::fs;
    use tempfile::tempdir;

    /// Payload bytes one block holds after its header
    const PER_BLOCK: usize = BLOCK_SIZE - HEADER_SIZE;

    /// Writes each payload as one record into a new log and returns the file's bytes
    fn write_records(payloads: &[&[u8]]) -> Vec<u8> {
        let (_dir, path) = write_log(payloads);
        fs::read(&path).unwrap()
    }

    /// Reads the file back one block at a time and joins the fragments into records
    ///
    /// Panics if a fragment crosses a block, the padding isn't zeros, or the types come in an
    /// unexpected order
    fn reassemble(file: &[u8]) -> Vec<Vec<u8>> {
        let mut records = Vec::new();
        let mut open: Option<Vec<u8>> = None;
        for (i, block) in file.chunks(BLOCK_SIZE).enumerate() {
            let mut at = 0;
            while at < block.len() {
                if block.len() - at < HEADER_SIZE {
                    assert!(block[at..].iter().all(|&b| b == 0), "block {i} padding");
                    break;
                }
                let (record_type, payload) = decode_fragment(&block[at..]).unwrap();
                match record_type {
                    RecordType::Full => {
                        assert!(open.is_none(), "full inside a record in block {i}");
                        records.push(payload.to_vec());
                    }
                    RecordType::First => {
                        assert!(open.is_none(), "first inside a record in block {i}");
                        open = Some(payload.to_vec());
                    }
                    RecordType::Middle => open
                        .as_mut()
                        .expect("middle without a first")
                        .extend_from_slice(payload),
                    RecordType::Last => {
                        let mut record = open.take().expect("last without a first");
                        record.extend_from_slice(payload);
                        records.push(record);
                    }
                }
                at += HEADER_SIZE + payload.len();
            }
        }
        assert!(open.is_none(), "file ended in the middle of a record");
        records
    }

    #[test]
    fn one_small_record_is_one_full_fragment() {
        let file = write_records(&[b"hello"]);
        assert_eq!(
            file,
            [
                0xEA, 0xDA, 0x19, 0x67, 0x05, 0x00, 0x01, 0x68, 0x65, 0x6C, 0x6C, 0x6F
            ]
        );
    }

    #[test]
    fn create_refuses_an_existing_file() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("logfile");
        fs::write(&path, b"already here").unwrap();

        let err = LogWriter::create(&path).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&path).unwrap(), b"already here");
    }

    #[test]
    fn records_in_one_block_go_back_to_back() {
        let file = write_records(&[b"hello", b"hi", b"world"]);

        assert_eq!(file.len(), 33);
        assert_eq!(
            decode_fragment(&file[0..]),
            Ok((RecordType::Full, &b"hello"[..]))
        );
        assert_eq!(
            decode_fragment(&file[12..]),
            Ok((RecordType::Full, &b"hi"[..]))
        );
        assert_eq!(
            decode_fragment(&file[21..]),
            Ok((RecordType::Full, &b"world"[..]))
        );
    }

    #[test]
    fn empty_record_is_one_full_header_with_no_payload() {
        let file = write_records(&[b"", b"hi"]);

        assert_eq!(file.len(), HEADER_SIZE + 9);
        assert_eq!(
            decode_fragment(&file[0..]),
            Ok((RecordType::Full, &b""[..]))
        );
        assert_eq!(
            decode_fragment(&file[7..]),
            Ok((RecordType::Full, &b"hi"[..]))
        );
    }

    #[test]
    fn record_that_exactly_fills_a_block_needs_no_padding() {
        let first = pattern(PER_BLOCK);
        let file = write_records(&[&first, b"hi"]);

        assert_eq!(file.len(), BLOCK_SIZE + 9);
        assert_eq!(
            decode_fragment(&file[0..]),
            Ok((RecordType::Full, first.as_slice()))
        );
        assert_eq!(
            decode_fragment(&file[BLOCK_SIZE..]),
            Ok((RecordType::Full, &b"hi"[..]))
        );
    }

    #[test]
    fn every_room_from_1_to_6_is_padded_with_zeros() {
        for room in 1..HEADER_SIZE {
            let first = pattern(PER_BLOCK - room);
            let file = write_records(&[&first, b"hi"]);

            assert_eq!(file.len(), BLOCK_SIZE + 9, "room {room}");
            assert!(file[BLOCK_SIZE - room..BLOCK_SIZE].iter().all(|&b| b == 0));
            assert_eq!(
                decode_fragment(&file[BLOCK_SIZE..]),
                Ok((RecordType::Full, &b"hi"[..])),
                "room {room}"
            );
        }
    }

    #[test]
    fn exactly_a_header_left_writes_an_empty_first_fragment() {
        let first = pattern(PER_BLOCK - HEADER_SIZE);
        let file = write_records(&[&first, b"hi"]);

        assert_eq!(file.len(), BLOCK_SIZE + 9);
        assert_eq!(
            decode_fragment(&file[BLOCK_SIZE - HEADER_SIZE..]),
            Ok((RecordType::First, &b""[..]))
        );
        assert_eq!(
            decode_fragment(&file[BLOCK_SIZE..]),
            Ok((RecordType::Last, &b"hi"[..]))
        );
    }

    #[test]
    fn record_one_byte_too_big_for_the_block_leaves_one_byte_for_the_last() {
        // "hello" takes 12 bytes, so the rest of block 0 holds PER_BLOCK - 12 payload bytes
        let fits = PER_BLOCK - 12;
        let second = pattern(fits + 1);
        let file = write_records(&[b"hello", &second]);

        assert_eq!(file.len(), BLOCK_SIZE + HEADER_SIZE + 1);
        assert_eq!(
            decode_fragment(&file[12..]),
            Ok((RecordType::First, &second[..fits]))
        );
        assert_eq!(
            decode_fragment(&file[BLOCK_SIZE..]),
            Ok((RecordType::Last, &second[fits..]))
        );
    }

    #[test]
    fn record_of_exactly_two_blocks_is_first_then_last() {
        let payload = pattern(2 * PER_BLOCK);
        let file = write_records(&[&payload]);

        assert_eq!(file.len(), 2 * BLOCK_SIZE);
        assert_eq!(
            decode_fragment(&file[0..]),
            Ok((RecordType::First, &payload[..PER_BLOCK]))
        );
        assert_eq!(
            decode_fragment(&file[BLOCK_SIZE..]),
            Ok((RecordType::Last, &payload[PER_BLOCK..]))
        );
    }

    #[test]
    fn module_docs_example_lands_at_the_documented_offsets() {
        let a = pattern(32_756);
        let b = pattern(70_000);
        let dir = tempdir().unwrap();
        let path = dir.path().join("logfile");
        let mut lw = LogWriter::create(&path).unwrap();
        for record in [&a[..], &b, b"hello"] {
            lw.add_record(record).unwrap();
        }
        let file = fs::read(&path).unwrap();

        assert_eq!(file.len(), 102_801);
        assert_eq!(lw.block_offset, 4497);
        assert_eq!(&file[32_763..32_768], [0; 5]);
        for (at, record_type, payload) in [
            (0, RecordType::Full, &a[..]),
            (32_768, RecordType::First, &b[..32_761]),
            (65_536, RecordType::Middle, &b[32_761..65_522]),
            (98_304, RecordType::Last, &b[65_522..]),
            (102_789, RecordType::Full, b"hello"),
        ] {
            assert_eq!(
                decode_fragment(&file[at..]),
                Ok((record_type, payload)),
                "fragment at {at}"
            );
        }
    }

    #[test]
    fn block_offset_tracks_the_position_inside_the_current_block() {
        let dir = tempdir().unwrap();
        let mut lw = LogWriter::create(&dir.path().join("logfile")).unwrap();
        assert_eq!(lw.block_offset, 0);

        lw.add_record(b"hello").unwrap();
        assert_eq!(lw.block_offset, 12);
        lw.add_record(&pattern(PER_BLOCK - 12)).unwrap();
        assert_eq!(lw.block_offset, BLOCK_SIZE);
        lw.add_record(b"hi").unwrap();
        assert_eq!(lw.block_offset, 9);
    }

    #[test]
    fn many_record_sizes_reassemble_in_order() {
        let sizes = [
            0,
            1,
            5,
            HEADER_SIZE,
            100,
            PER_BLOCK - 1,
            PER_BLOCK,
            PER_BLOCK + 1,
            0,
            2 * PER_BLOCK,
            3 * PER_BLOCK + 17,
            6,
            32_000,
            12_345,
        ];
        // each record starts at a different point in the pattern, so two records of the same
        // size still have different bytes
        let payloads: Vec<Vec<u8>> = sizes
            .iter()
            .enumerate()
            .map(|(i, &len)| (0..len).map(|j| ((i * 31 + j) % 251) as u8).collect())
            .collect();
        let refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();

        assert_eq!(reassemble(&write_records(&refs)), payloads);
    }

    #[test]
    fn sync_with_nothing_written_is_fine() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("logfile");
        let mut lw = LogWriter::create(&path).unwrap();

        lw.sync().unwrap();
        assert!(fs::read(&path).unwrap().is_empty());
    }

    #[test]
    fn writing_continues_after_a_sync() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("logfile");
        let mut lw = LogWriter::create(&path).unwrap();

        lw.add_record(b"hello").unwrap();
        lw.sync().unwrap();
        lw.add_record(b"hi").unwrap();
        lw.sync().unwrap();

        assert_eq!(fs::read(&path).unwrap(), write_records(&[b"hello", b"hi"]));
    }

    #[test]
    fn writer_that_failed_refuses_every_later_call_and_writes_nothing() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("logfile");
        let mut lw = LogWriter::create(&path).unwrap();
        lw.add_record(b"hello").unwrap();

        // a real File can't be made to fail on demand,
        // so we just set the flag a failed write would
        lw.failed = true;

        assert!(lw.add_record(b"hi").is_err());
        assert!(lw.sync().is_err());
        assert_eq!(lw.block_offset, 12);
        assert_eq!(fs::read(&path).unwrap(), write_records(&[b"hello"]));
    }
}
