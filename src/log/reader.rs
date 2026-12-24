//! Reads a log file back one record at a time, the other half of [`writer`](super::writer)
//!
//! The reader keeps one [`BLOCK_SIZE`] block in memory and walks its fragments with
//! [`decode_fragment`]. When fewer than [`HEADER_SIZE`] bytes are left in a block, the writer
//! padded them, so the reader skips them and loads the next block. [`LogReader::next_record`]
//! hands a `Full` fragment out as is, and joins a `First`, any `Middle`s, and a `Last` back
//! into one record
//!
//! A bad file comes back as one of two errors, and recovery treats them differently:
//!
//! - [`LogReaderError::TornTail`]: the file ends partway through a record, or ends in zeros.
//!   This would come from a crash in the middle of a write. The record never made it to disk
//!   in full, so no caller was told it was saved, and everything from `offset` on can be
//!   dropped
//! - [`LogReaderError::Corrupt`]: the bytes are all there but wrong. That data was written in
//!   full, so dropping it could lose records a caller was told were saved
//!
//! Example: reading back the file from the [`writer`](super::writer) docs, where A is 32756
//! bytes, B is 70000 bytes, and C is `hello`. Each row is one call to `next_record`:
//!
//! ```text
//! call  what the reader does                                       returns
//! 1     reads A's Full at 0                                         Some(A)
//! 2     the 5 bytes left at 32763 are padding, so it loads block 1
//!       reads B's First at 32768, which fills block 1, so it loads block 2
//!       reads B's Middle at 65536, which fills block 2, so it loads block 3
//!       reads B's Last at 98304                                     Some(B)
//! 3     reads C's Full at 102789                                    Some(C)
//! 4     block 3 was short, so it's the last one, and it's used up   None
//! ```
//!
//! Suppose the file ended at offset 70000. The reader would read A from block 0,
//! then read B's First from block 1. Now when it loads block 2 (at offset 65536), only
//! 4464 bytes are left for the file. However, B's Middle contains a length that extends
//! past the end of the file, so the reader can determine that the record is incomplete.
//! Since B started at offset 32768, call 2 returns `TornTail { offset: 32768 }`
//!
//! A crash can also leave zeros at the end of the file if the file's
//! length reaches disk before its contents do. If a fragment fails to
//! decode and every byte from that fragment to the end of the file is
//! zero, the reader treats it as a torn tail rather than corruption.
//!
//! Note: the reader can't tell a real cut apart from damage that looks like one. A damaged
//! length in the file's last block points past the end of the file, and synced data at the end
//! that got zeroed reads as a zero tail. Both come back as torn tails

use crate::log::format::{BLOCK_SIZE, FragmentError, HEADER_SIZE, RecordType, decode_fragment};
use std::fs::File;
use std::io;
use std::io::Read;
use std::path::Path;

/// Errors from reading a log
#[derive(Debug)]
pub(crate) enum LogReaderError {
    /// Reading a block from the file failed
    Io(io::Error),
    /// The file ends partway through a record, or in zeros. `offset` is
    /// where that record starts
    TornTail { offset: u64 },
    /// The fragment at `offset` is damaged or can't come where it is
    Corrupt { offset: u64, cause: Corruption },
}

impl From<io::Error> for LogReaderError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

/// What's wrong with a [`LogReaderError::Corrupt`] fragment
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Corruption {
    /// The stored checksum doesn't match the type and payload
    BadChecksum,
    /// The checksum matched but the type byte isn't 1-4. Carries the byte it got
    UnknownType(u8),
    /// The length runs past the end of a block that isn't the file's last
    BadLength,
    /// A fragment type that can't come next, like a `Middle` with no `First` before it
    OutOfOrder(RecordType),
}

/// Reads records out of one log file, a block at a time
pub(crate) struct LogReader {
    /// The log file, opened for reading
    file: File,
    /// Bytes of the block currently being read
    block: Vec<u8>,
    /// Where the next fragment starts inside `block`
    block_offset: usize,
    /// Where `block` begins in the whole file
    block_start: u64,
    /// Set to true once a block read came back shorter than a full block, meaning it was the
    /// file's last block. This distinguishes nothing being read yet vs the last block
    in_last_block: bool,
    /// Set once `next_record` returns an error, and every later call returns `Ok(None)`
    failed: bool,
}

impl LogReader {
    /// Opens the log at `path`
    ///
    /// # Errors
    ///
    /// Returns the error from opening the file
    pub(crate) fn open(path: &Path) -> io::Result<Self> {
        Ok(Self {
            file: File::open(path)?,
            block: Vec::with_capacity(BLOCK_SIZE),
            block_offset: 0,
            block_start: 0,
            in_last_block: false,
            failed: false,
        })
    }

    /// Reads the next whole record. `Ok(None)` means the file ended cleanly.
    ///
    /// After the first error, all subsequent calls return `Ok(None)`
    ///
    /// # Errors
    ///
    /// - [`LogReaderError::Io`] if reading a block fails
    /// - [`LogReaderError::TornTail`] if the file ends partway through a record
    /// - [`LogReaderError::Corrupt`] if a fragment is damaged or comes in an order the writer
    ///   never writes
    pub(crate) fn next_record(&mut self) -> Result<Option<Vec<u8>>, LogReaderError> {
        if self.failed {
            return Ok(None);
        }
        let result = self.read_record();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    /// Assembles fragments into a single record, or returns `None` at EOF
    ///
    /// # Errors
    ///
    /// Same as [`LogReader::next_record`].
    fn read_record(&mut self) -> Result<Option<Vec<u8>>, LogReaderError> {
        let mut record = Vec::new();
        // Tracks the starting offset of an incomplete record so a
        // torn tail can identify where recovery should truncate the file.
        let mut in_progress: Option<u64> = None;
        loop {
            // a torn fragment in the middle of a record tears the whole record, so the error
            // points at where the record started
            let fragment = match (self.next_fragment(&mut record), in_progress) {
                (Err(LogReaderError::TornTail { .. }), Some(record_start)) => {
                    return Err(LogReaderError::TornTail {
                        offset: record_start,
                    });
                }
                (other, _) => other?,
            };
            // the file ended. if a record was in progress, its last fragment never made it
            let Some((record_type, fragment_start)) = fragment else {
                return match in_progress {
                    Some(record_start) => Err(LogReaderError::TornTail {
                        offset: record_start,
                    }),
                    None => Ok(None),
                };
            };

            match (record_type, in_progress) {
                // consumed a full record, and nothing was in progress, so the record is done
                (RecordType::Full, None) => return Ok(Some(record)),
                // just started the first part, and nothing else was in progress. remember
                // where it starts and keep collecting
                (RecordType::First, None) => in_progress = Some(fragment_start),
                // in the middle of consuming a record, the payload is already in `record`,
                // so keep collecting
                (RecordType::Middle, Some(_)) => {}
                // finishing up by consuming the last part, so the record is whole
                (RecordType::Last, Some(_)) => return Ok(Some(record)),
                // anything else doesn't make sense, throw an error. that's a Full or a First
                // while a record is still in progress, or a Middle or a Last with no first
                // part before it
                (record_type, _) => {
                    return Err(LogReaderError::Corrupt {
                        offset: fragment_start,
                        cause: Corruption::OutOfOrder(record_type),
                    });
                }
            }
        }
    }

    /// Loads the next block, marking it as the last block if fewer than
    /// [`BLOCK_SIZE`] bytes are read
    ///
    /// # Errors
    ///
    /// Returns any file read error
    fn read_next_block(&mut self) -> io::Result<()> {
        self.block_start += self.block.len() as u64;
        self.block.clear();
        // `take()` + `read_to_end()` is preferred here
        // over `file.read()` because `file.read()` is
        // allowed to return fewer bytes than
        // requested, whereas take(size) puts
        // a 32kib limit on the read and read_to_end
        // keeps going until that limit or the end of the file
        (&mut self.file)
            .take(BLOCK_SIZE as u64)
            .read_to_end(&mut self.block)?;
        self.block_offset = 0;
        self.in_last_block = self.block.len() < BLOCK_SIZE;
        Ok(())
    }

    /// Reads the next fragment, loading a new block if necessary.
    ///
    /// Appends the payload to `out` and returns the fragment's type and
    /// starting file offset. Returns `None` at EOF.
    ///
    /// # Errors
    ///
    /// - [`LogReaderError::Io`] if reading the file fails
    /// - [`LogReaderError::TornTail`] if an incomplete fragment or zero-filled tail is found
    /// - [`LogReaderError::Corrupt`] if the fragment is otherwise invalid
    fn next_fragment(
        &mut self,
        out: &mut Vec<u8>,
    ) -> Result<Option<(RecordType, u64)>, LogReaderError> {
        loop {
            // is the current block used up? if it's the last one, the file is done
            let room = self.block.len() - self.block_offset;
            if self.in_last_block && room == 0 {
                return Ok(None);
            }
            // if fewer than HEADER_SIZE bytes left, the writer pads blocks it moves on from,
            // so in the last block that's a torn tail. otherwise skip the padding,
            // load the next block, and go back to 1
            if room < HEADER_SIZE {
                if self.in_last_block {
                    return Err(LogReaderError::TornTail {
                        offset: self.block_start + self.block_offset as u64,
                    });
                }
                self.read_next_block()?;
                continue;
            }
            let start = self.block_start + self.block_offset as u64;
            let decoded =
                decode_fragment(&self.block[self.block_offset..]).map(|(record_type, payload)| {
                    out.extend_from_slice(payload);
                    (record_type, payload.len())
                });
            let (record_type, len) = match decoded {
                Ok(fragment) => fragment,
                Err(FragmentError::Truncated) if self.in_last_block => {
                    return Err(LogReaderError::TornTail { offset: start });
                }
                Err(_) if self.check_zeros_to_the_end()? => {
                    return Err(LogReaderError::TornTail { offset: start });
                }
                Err(e) => {
                    let cause = match e {
                        FragmentError::Truncated => Corruption::BadLength,
                        FragmentError::BadChecksum => Corruption::BadChecksum,
                        FragmentError::UnknownType(b) => Corruption::UnknownType(b),
                    };
                    return Err(LogReaderError::Corrupt {
                        offset: start,
                        cause,
                    });
                }
            };
            self.block_offset += HEADER_SIZE + len;
            return Ok(Some((record_type, start)));
        }
    }

    /// Checks if every byte from `block_offset` to the end of the file is zero
    ///
    /// It loads blocks to find out, so the reader's position is gone afterwards, which is ok,
    /// since it's only called right before `next_fragment` returns an error anyway
    ///
    /// It stops at the first nonzero byte
    ///
    /// # Errors
    ///
    /// Returns the error from reading the file
    fn check_zeros_to_the_end(&mut self) -> io::Result<bool> {
        loop {
            if self.block[self.block_offset..].iter().any(|&b| b != 0) {
                return Ok(false);
            }
            if self.in_last_block {
                return Ok(true);
            }
            self.read_next_block()?;
        }
    }
}

impl Iterator for LogReader {
    type Item = Result<Vec<u8>, LogReaderError>;

    /// Same as [`LogReader::next_record`], so it ends after the first error
    fn next(&mut self) -> Option<Self::Item> {
        self.next_record().transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::format::encode_fragment;
    use crate::test_util::{pattern, write_log};
    use std::fs;
    use tempfile::{TempDir, tempdir};

    /// Payload bytes one block holds after its header
    const PER_BLOCK: usize = BLOCK_SIZE - HEADER_SIZE;

    /// A `Full` fragment holding `payload`
    fn full(payload: &[u8]) -> (RecordType, Vec<u8>) {
        (RecordType::Full, payload.to_vec())
    }

    /// Writes `records` with the writer, then reads every fragment back
    fn fragments_of(records: &[&[u8]]) -> Vec<(RecordType, Vec<u8>)> {
        let (_dir, path) = write_log(records);
        let mut reader = LogReader::open(&path).unwrap();
        let mut out = Vec::new();
        let mut payload = Vec::new();
        while let Some((record_type, _)) = reader.next_fragment(&mut payload).unwrap() {
            out.push((record_type, std::mem::take(&mut payload)));
        }
        out
    }

    /// Writes `records` with the writer, then reads them back as whole records
    fn records_of(records: &[&[u8]]) -> Vec<Vec<u8>> {
        let (_dir, path) = write_log(records);
        let mut reader = LogReader::open(&path).unwrap();
        let mut out = Vec::new();
        while let Some(record) = reader.next_record().unwrap() {
            out.push(record);
        }
        out
    }

    /// Writes `bytes` to a new file and opens a reader on it
    fn open_bytes(bytes: &[u8]) -> (TempDir, LogReader) {
        let dir = tempdir().unwrap();
        let path = dir.path().join("logfile");
        fs::write(&path, bytes).unwrap();
        let reader = LogReader::open(&path).unwrap();
        (dir, reader)
    }

    /// Opens a log made of hand-built fragments, in an order the writer never produces
    fn hand_built_log(fragments: &[(RecordType, &[u8])]) -> (TempDir, LogReader) {
        let mut bytes = Vec::new();
        for (record_type, payload) in fragments {
            encode_fragment(*record_type, payload, &mut bytes);
        }
        open_bytes(&bytes)
    }

    /// Writes `records`, then changes the file with `damage` before opening it
    fn damaged_log(records: &[&[u8]], damage: impl FnOnce(&mut Vec<u8>)) -> (TempDir, LogReader) {
        let (_dir, path) = write_log(records);
        let mut bytes = fs::read(&path).unwrap();
        damage(&mut bytes);
        open_bytes(&bytes)
    }

    /// Unwraps the offset and cause of a `Corrupt` error, so tests can compare them
    fn corrupt(result: Result<Option<Vec<u8>>, LogReaderError>) -> (u64, Corruption) {
        match result {
            Err(LogReaderError::Corrupt { offset, cause }) => (offset, cause),
            other => panic!("expected Corrupt, got {other:?}"),
        }
    }

    /// Unwraps the offset of a `TornTail` error
    fn torn(result: Result<Option<Vec<u8>>, LogReaderError>) -> u64 {
        match result {
            Err(LogReaderError::TornTail { offset }) => offset,
            other => panic!("expected TornTail, got {other:?}"),
        }
    }

    #[test]
    fn open_reads_nothing_yet() {
        let (_dir, path) = write_log(&[b"hello"]);
        let reader = LogReader::open(&path).unwrap();

        assert!(reader.block.is_empty());
        assert_eq!(reader.block_offset, 0);
        assert!(!reader.in_last_block);
    }

    #[test]
    fn open_of_a_missing_file_is_not_found() {
        let dir = tempdir().unwrap();
        let err = LogReader::open(&dir.path().join("missing")).err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn read_next_block_loads_a_full_block_then_the_short_tail_then_nothing() {
        // one 40000 byte record is a First filling block 0, then a 7246 byte Last
        // (7 + 7239) in block 1
        let (_dir, path) = write_log(&[&pattern(40_000)]);
        let mut reader = LogReader::open(&path).unwrap();

        reader.read_next_block().unwrap();
        assert_eq!(reader.block.len(), BLOCK_SIZE);
        assert_eq!(reader.block_start, 0);
        assert!(!reader.in_last_block);

        reader.read_next_block().unwrap();
        assert_eq!(reader.block.len(), 7_246);
        assert_eq!(reader.block_start, BLOCK_SIZE as u64);
        assert!(reader.in_last_block);

        reader.read_next_block().unwrap();
        assert!(reader.block.is_empty());
        assert!(reader.in_last_block);
    }

    #[test]
    fn empty_file_has_no_fragments() {
        assert_eq!(fragments_of(&[]), Vec::new());
    }

    #[test]
    fn small_records_are_full_fragments_in_order() {
        assert_eq!(
            fragments_of(&[b"hello", b"hi", b"world"]),
            vec![full(b"hello"), full(b"hi"), full(b"world")]
        );
    }

    #[test]
    fn empty_record_comes_back_as_an_empty_full_fragment() {
        assert_eq!(fragments_of(&[b"", b"hi"]), vec![full(b""), full(b"hi")]);
    }

    #[test]
    fn record_bigger_than_a_block_comes_back_as_first_then_last() {
        let payload = pattern(40_000);
        assert_eq!(
            fragments_of(&[&payload]),
            vec![
                (RecordType::First, payload[..PER_BLOCK].to_vec()),
                (RecordType::Last, payload[PER_BLOCK..].to_vec()),
            ]
        );
    }

    #[test]
    fn record_over_three_blocks_has_a_middle_fragment() {
        let payload = pattern(2 * PER_BLOCK + 100);
        assert_eq!(
            fragments_of(&[&payload]),
            vec![
                (RecordType::First, payload[..PER_BLOCK].to_vec()),
                (
                    RecordType::Middle,
                    payload[PER_BLOCK..2 * PER_BLOCK].to_vec()
                ),
                (RecordType::Last, payload[2 * PER_BLOCK..].to_vec()),
            ]
        );
    }

    #[test]
    fn padding_at_the_end_of_a_block_is_skipped() {
        for room in 1..HEADER_SIZE {
            let first = pattern(PER_BLOCK - room);
            assert_eq!(
                fragments_of(&[&first, b"hi"]),
                vec![full(&first), full(b"hi")],
                "room {room}"
            );
        }
    }

    #[test]
    fn exactly_a_header_left_comes_back_as_an_empty_first() {
        let first = pattern(PER_BLOCK - HEADER_SIZE);
        assert_eq!(
            fragments_of(&[&first, b"hi"]),
            vec![
                full(&first),
                (RecordType::First, Vec::new()),
                (RecordType::Last, b"hi".to_vec()),
            ]
        );
    }

    #[test]
    fn file_that_ends_exactly_on_a_block_line_ends_cleanly() {
        let first = pattern(PER_BLOCK);
        assert_eq!(fragments_of(&[&first]), vec![full(&first)]);
    }

    #[test]
    fn records_after_a_split_continue_in_the_same_block() {
        let payload = pattern(40_000);
        let fragments = fragments_of(&[&payload, b"hi", b"world"]);
        assert_eq!(fragments.len(), 4);
        assert_eq!(fragments[2..], [full(b"hi"), full(b"world")]);
    }

    #[test]
    fn next_fragment_keeps_returning_none_after_the_end() {
        let (_dir, path) = write_log(&[b"hello"]);
        let mut reader = LogReader::open(&path).unwrap();

        let mut out = Vec::new();

        assert_eq!(
            reader.next_fragment(&mut out).unwrap(),
            Some((RecordType::Full, 0))
        );
        assert_eq!(reader.next_fragment(&mut out).unwrap(), None);
        assert_eq!(reader.next_fragment(&mut out).unwrap(), None);
        assert_eq!(out, b"hello");
    }

    #[test]
    fn next_fragment_appends_to_what_out_already_holds() {
        let (_dir, path) = write_log(&[b"hello"]);
        let mut reader = LogReader::open(&path).unwrap();
        let mut out = b"hi ".to_vec();

        reader.next_fragment(&mut out).unwrap();
        assert_eq!(out, b"hi hello");
    }

    #[test]
    fn next_fragment_returns_where_each_fragment_starts() {
        // the file from the writer's mod docs, with the padding at 32763 skipped
        let (_dir, path) = write_log(&[&pattern(32_756), &pattern(70_000), b"hello"]);
        let mut reader = LogReader::open(&path).unwrap();
        let mut out = Vec::new();

        let mut starts = Vec::new();
        while let Some(fragment) = reader.next_fragment(&mut out).unwrap() {
            starts.push(fragment);
        }
        assert_eq!(
            starts,
            [
                (RecordType::Full, 0),
                (RecordType::First, 32_768),
                (RecordType::Middle, 65_536),
                (RecordType::Last, 98_304),
                (RecordType::Full, 102_789),
            ]
        );
    }

    #[test]
    fn many_records_rejoin_from_their_fragments() {
        let records: Vec<Vec<u8>> = (0..300).map(|i| pattern(i * 37 % 1000)).collect();
        let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();

        let mut joined = Vec::new();
        let mut current = Vec::new();
        for (record_type, payload) in fragments_of(&refs) {
            current.extend_from_slice(&payload);
            if matches!(record_type, RecordType::Full | RecordType::Last) {
                joined.push(std::mem::take(&mut current));
            }
        }
        assert_eq!(joined, records);
    }

    #[test]
    fn small_records_come_back_whole_and_in_order() {
        assert_eq!(
            records_of(&[b"hello", b"hi", b"world"]),
            vec![b"hello".to_vec(), b"hi".to_vec(), b"world".to_vec()]
        );
    }

    #[test]
    fn empty_file_has_no_records() {
        assert_eq!(records_of(&[]), Vec::<Vec<u8>>::new());
    }

    #[test]
    fn empty_record_comes_back_empty() {
        assert_eq!(records_of(&[b"", b"hi"]), vec![Vec::new(), b"hi".to_vec()]);
    }

    #[test]
    fn record_split_in_two_comes_back_as_one() {
        let payload = pattern(40_000);
        assert_eq!(records_of(&[&payload]), vec![payload]);
    }

    #[test]
    fn record_over_three_blocks_comes_back_as_one() {
        let payload = pattern(2 * PER_BLOCK + 100);
        assert_eq!(records_of(&[&payload]), vec![payload]);
    }

    #[test]
    fn record_after_an_empty_first_fragment_comes_back_whole() {
        let first = pattern(PER_BLOCK - HEADER_SIZE);
        assert_eq!(records_of(&[&first, b"hi"]), vec![first, b"hi".to_vec()]);
    }

    #[test]
    fn split_record_then_small_records() {
        let big = pattern(40_000);
        assert_eq!(
            records_of(&[&big, b"hi", b"world"]),
            vec![big, b"hi".to_vec(), b"world".to_vec()]
        );
    }

    #[test]
    fn many_records_of_mixed_sizes_round_trip() {
        // every 50th record is 70000 bytes, so a few of them span three blocks
        let records: Vec<Vec<u8>> = (0..300)
            .map(|i| pattern(if i % 50 == 0 { 70_000 } else { i * 37 % 1000 }))
            .collect();
        let refs: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();

        assert_eq!(records_of(&refs), records);
    }

    #[test]
    fn module_docs_example_reads_back_and_cut_at_70000_is_torn_at_b() {
        let a = pattern(32_756);
        let b = pattern(70_000);
        let records: [&[u8]; 3] = [&a, &b, b"hello"];
        assert_eq!(records_of(&records), records);

        let (_dir, mut reader) = damaged_log(&records, |bytes| bytes.truncate(70_000));
        assert_eq!(reader.next_record().unwrap(), Some(a));
        assert_eq!(torn(reader.next_record()), 32_768);
    }

    #[test]
    fn next_record_keeps_returning_none_after_the_end() {
        let (_dir, path) = write_log(&[b"hello"]);
        let mut reader = LogReader::open(&path).unwrap();

        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(reader.next_record().unwrap(), None);
        assert_eq!(reader.next_record().unwrap(), None);
    }

    #[test]
    fn two_readers_on_one_file_read_independently() {
        let (_dir, path) = write_log(&[b"hello", b"hi"]);
        let mut first = LogReader::open(&path).unwrap();
        let mut second = LogReader::open(&path).unwrap();

        assert_eq!(first.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(first.next_record().unwrap(), Some(b"hi".to_vec()));
        assert_eq!(second.next_record().unwrap(), Some(b"hello".to_vec()));
    }

    #[test]
    fn middle_with_no_first_is_out_of_order() {
        let (_dir, mut reader) = hand_built_log(&[(RecordType::Middle, b"x")]);
        assert_eq!(
            corrupt(reader.next_record()),
            (0, Corruption::OutOfOrder(RecordType::Middle))
        );
    }

    #[test]
    fn last_with_no_first_is_out_of_order() {
        let (_dir, mut reader) = hand_built_log(&[(RecordType::Last, b"x")]);
        assert_eq!(
            corrupt(reader.next_record()),
            (0, Corruption::OutOfOrder(RecordType::Last))
        );
    }

    #[test]
    fn full_in_the_middle_of_a_record_is_out_of_order() {
        // First "a" takes bytes 0..8, so the Full starts at 8
        let (_dir, mut reader) =
            hand_built_log(&[(RecordType::First, b"a"), (RecordType::Full, b"b")]);
        assert_eq!(
            corrupt(reader.next_record()),
            (8, Corruption::OutOfOrder(RecordType::Full))
        );
    }

    #[test]
    fn second_first_before_a_last_is_out_of_order() {
        let (_dir, mut reader) =
            hand_built_log(&[(RecordType::First, b"a"), (RecordType::First, b"b")]);
        assert_eq!(
            corrupt(reader.next_record()),
            (8, Corruption::OutOfOrder(RecordType::First))
        );
    }

    #[test]
    fn records_before_an_out_of_order_fragment_still_come_back() {
        // Full "ok" takes bytes 0..9
        let (_dir, mut reader) =
            hand_built_log(&[(RecordType::Full, b"ok"), (RecordType::Middle, b"x")]);
        assert_eq!(reader.next_record().unwrap(), Some(b"ok".to_vec()));
        assert_eq!(
            corrupt(reader.next_record()),
            (9, Corruption::OutOfOrder(RecordType::Middle))
        );
    }

    #[test]
    fn file_cut_anywhere_inside_the_last_record_is_a_torn_tail() {
        // "hello" is bytes 0..12 and "hi" is 12..21. cutting at 13..=20 leaves part of "hi":
        // a few stray bytes, a header with no payload, or a short payload
        for cut in 13..21 {
            let (_dir, mut reader) = damaged_log(&[b"hello", b"hi"], |bytes| bytes.truncate(cut));
            assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
            assert_eq!(torn(reader.next_record()), 12, "cut at {cut}");
        }
    }

    #[test]
    fn file_cut_between_records_ends_cleanly() {
        let (_dir, mut reader) = damaged_log(&[b"hello", b"hi"], |bytes| bytes.truncate(12));
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(reader.next_record().unwrap(), None);
    }

    #[test]
    fn split_record_cut_anywhere_after_its_first_is_torn_at_the_record_start() {
        for cut in [
            BLOCK_SIZE,
            BLOCK_SIZE + 1,
            BLOCK_SIZE + HEADER_SIZE - 1,
            BLOCK_SIZE + HEADER_SIZE,
            35_000,
        ] {
            let (_dir, mut reader) =
                damaged_log(&[b"hello", &pattern(40_000)], |bytes| bytes.truncate(cut));
            assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
            assert_eq!(torn(reader.next_record()), 12, "cut at {cut}");
        }
    }

    #[test]
    fn stray_bytes_after_the_last_record_are_a_torn_tail() {
        let (_dir, mut reader) =
            damaged_log(&[b"hello"], |bytes| bytes.extend_from_slice(&[1, 2, 3]));
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(torn(reader.next_record()), 12);
    }

    #[test]
    fn zeros_after_the_last_record_are_a_torn_tail() {
        let (_dir, mut reader) = damaged_log(&[b"hello", b"hi"], |bytes| bytes.resize(121, 0));
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(reader.next_record().unwrap(), Some(b"hi".to_vec()));
        assert_eq!(torn(reader.next_record()), 21);
    }

    #[test]
    fn zeros_running_over_several_blocks_are_a_torn_tail() {
        let (_dir, mut reader) =
            damaged_log(&[b"hello"], |bytes| bytes.resize(3 * BLOCK_SIZE + 100, 0));
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(torn(reader.next_record()), 12);
    }

    #[test]
    fn zeros_starting_at_a_block_after_padding_are_a_torn_tail() {
        // the first record leaves 3 bytes of padding, so the zeros start right at block 1
        let first = pattern(PER_BLOCK - 3);
        let (_dir, mut reader) = damaged_log(&[&first], |bytes| bytes.resize(2 * BLOCK_SIZE, 0));
        assert_eq!(reader.next_record().unwrap(), Some(first));
        assert_eq!(torn(reader.next_record()), BLOCK_SIZE as u64);
    }

    #[test]
    fn zeros_in_place_of_a_split_records_last_fragment_are_torn_at_the_record_start() {
        // the big record's First runs from 12 to the end of block 0, and its
        // Last starts at 32768
        let (_dir, mut reader) = damaged_log(&[b"hello", &pattern(40_000)], |bytes| {
            bytes[BLOCK_SIZE..].fill(0)
        });
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(torn(reader.next_record()), 12);
    }

    #[test]
    fn zeros_with_a_record_after_them_are_corrupt() {
        // "hi" at 12..21 is zeroed, and "world" after it is untouched
        let (_dir, mut reader) =
            damaged_log(&[b"hello", b"hi", b"world"], |bytes| bytes[12..21].fill(0));
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(corrupt(reader.next_record()), (12, Corruption::BadChecksum));
    }

    #[test]
    fn zeros_with_a_record_blocks_later_are_corrupt() {
        let (_dir, mut reader) = damaged_log(&[b"hello"], |bytes| {
            bytes.resize(2 * BLOCK_SIZE + 100, 0);
            encode_fragment(RecordType::Full, b"hi", bytes);
        });
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(corrupt(reader.next_record()), (12, Corruption::BadChecksum));
    }

    #[test]
    fn length_running_past_the_end_of_the_file_reads_as_a_torn_tail() {
        // "hi" starts at 12, so its length is bytes 16..18. the reader can't tell a damaged
        // length in the last block from a cut
        let (_dir, mut reader) = damaged_log(&[b"hello", b"hi"], |bytes| bytes[16] = 50);
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(torn(reader.next_record()), 12);
    }

    #[test]
    fn damaged_payload_in_the_middle_is_corrupt() {
        // "hello" becomes "hallo", and "hi" after it is untouched
        let (_dir, mut reader) = damaged_log(&[b"hello", b"hi"], |bytes| bytes[8] = b'a');
        assert_eq!(corrupt(reader.next_record()), (0, Corruption::BadChecksum));
    }

    #[test]
    fn damaged_payload_in_the_last_record_is_corrupt_too() {
        // the bytes are all there but wrong, so this isn't a torn tail
        let (_dir, mut reader) = damaged_log(&[b"hello", b"hi"], |bytes| bytes[20] = b'o');
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(corrupt(reader.next_record()), (12, Corruption::BadChecksum));
    }

    #[test]
    fn damaged_middle_fragment_is_corrupt_at_the_fragment_not_the_record() {
        // the big record starts at 12, and its Middle fills block 1
        let (_dir, mut reader) = damaged_log(&[b"hello", &pattern(70_000)], |bytes| {
            bytes[BLOCK_SIZE + 100] ^= 1
        });
        assert_eq!(reader.next_record().unwrap(), Some(b"hello".to_vec()));
        assert_eq!(
            corrupt(reader.next_record()),
            (BLOCK_SIZE as u64, Corruption::BadChecksum)
        );
    }

    #[test]
    fn unknown_type_with_a_good_checksum_is_corrupt() {
        let (_dir, mut reader) = damaged_log(&[b"hello"], |bytes| {
            bytes[6] = 9;
            let crc = crate::checksum::crc32c(&bytes[6..]);
            bytes[..4].copy_from_slice(&crc.to_le_bytes());
        });
        assert_eq!(
            corrupt(reader.next_record()),
            (0, Corruption::UnknownType(9))
        );
    }

    #[test]
    fn length_running_past_a_block_line_is_corrupt() {
        // the First fills block 0. one more byte of length would cross into block 1, which
        // the writer never does
        let (_dir, mut reader) = damaged_log(&[&pattern(40_000)], |bytes| {
            let len = u16::from_le_bytes([bytes[4], bytes[5]]) + 1;
            bytes[4..6].copy_from_slice(&len.to_le_bytes());
        });
        assert_eq!(corrupt(reader.next_record()), (0, Corruption::BadLength));
    }

    #[test]
    fn read_error_is_io_and_stops_the_reader() {
        // opening a directory works, but reading from it fails
        let dir = tempdir().unwrap();
        let mut reader = LogReader::open(dir.path()).unwrap();

        assert!(matches!(reader.next_record(), Err(LogReaderError::Io(_))));
        assert_eq!(reader.next_record().unwrap(), None);
    }

    #[test]
    fn after_an_error_the_reader_stops() {
        let (_dir, mut reader) = damaged_log(&[b"hello", b"hi", b"world"], |bytes| {
            bytes[8] = b'a';
        });
        assert!(reader.next_record().is_err());
        // "hi" and "world" are fine on disk, but the reader doesn't try again
        assert_eq!(reader.next_record().unwrap(), None);
        assert_eq!(reader.next_record().unwrap(), None);
    }

    #[test]
    fn iterator_yields_each_record_then_ends() {
        let (_dir, path) = write_log(&[b"hello", b"hi"]);
        let reader = LogReader::open(&path).unwrap();

        let records: Vec<Vec<u8>> = reader.map(Result::unwrap).collect();
        assert_eq!(records, vec![b"hello".to_vec(), b"hi".to_vec()]);
    }

    #[test]
    fn iterator_yields_one_error_then_ends() {
        let (_dir, reader) = damaged_log(&[b"hello", b"hi"], |bytes| bytes.truncate(17));
        let items: Vec<_> = reader.collect();

        assert_eq!(items.len(), 2);
        assert_eq!(items[0].as_ref().unwrap(), b"hello");
        assert!(matches!(
            items[1],
            Err(LogReaderError::TornTail { offset: 12 })
        ));
    }
}
