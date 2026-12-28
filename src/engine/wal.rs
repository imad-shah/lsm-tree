//! The write-ahead log (WAL) puts every write batch on disk before the engine counts it as
//! written. A crash loses the memtable, but its batches are still in the WAL
//!
//! [`Wal::append`] writes each batch as one log record and syncs it. [`LogWriter`] cuts a big
//! batch into fragments, but it still reads back as one record, so recovery gets all of a
//! batch or none of it
//!
//! After a flush, [`Wal::rotate`] moves later writes to a new WAL file. The old file stays on
//! disk until the caller deletes it, once the manifest's `log_number` has moved past it

use crate::{
    disk,
    engine::filenames::wal_name,
    keys::SeqNum,
    log::writer::LogWriter,
    write_batch::{WriteBatch, WriteBatchEncodeError},
};
use std::io;
use std::path::{Path, PathBuf};

/// Errors from [`Wal`]
#[derive(Debug)]
pub(crate) enum WalError {
    /// Creating, writing, or syncing a WAL file failed
    Io(io::Error),
    /// The batch couldn't be encoded, so nothing was written
    Encode(WriteBatchEncodeError),
    /// [`Wal::rotate`] got a number that isn't bigger than the current one
    InvalidRotation {
        /// Number of the active WAL
        current: u64,
        /// Number the rotation asked for
        requested: u64,
    },
}

impl From<io::Error> for WalError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<WriteBatchEncodeError> for WalError {
    fn from(e: WriteBatchEncodeError) -> Self {
        Self::Encode(e)
    }
}

/// The WAL file that new batches go into
pub(crate) struct Wal {
    /// The data folder, where every WAL file is created
    dir: PathBuf,
    /// Writes records into the active file
    writer: LogWriter,
    /// File number of the active file
    number: u64,
}

impl Wal {
    /// Creates WAL `number` in `dir` and syncs the file and the folder, so the empty file
    /// survives a crash
    ///
    /// # Errors
    ///
    /// Returns [`WalError::Io`]. It's `AlreadyExists` when the name is taken.
    pub(crate) fn create(dir: &Path, number: u64) -> Result<Self, WalError> {
        let path = dir.join(wal_name(number));
        let mut writer = LogWriter::create(&path)?;
        writer.sync()?;
        disk::sync_dir(dir)?;

        Ok(Self {
            dir: dir.to_path_buf(),
            writer,
            number,
        })
    }

    /// Returns the active WAL's file number
    pub(crate) fn number(&self) -> u64 {
        self.number
    }

    /// Appends `batch` as one record, with its ops numbered from `start_seq`, then syncs it.
    /// `Ok` means the batch survives a crash
    ///
    /// # Errors
    ///
    /// - [`WalError::Encode`] if the batch breaks an encoding rule. Nothing is written and the
    ///   WAL keeps working
    /// - [`WalError::Io`] if the write or sync fails. The writer stays failed after that, so
    ///   every later append fails until [`Wal::rotate`] opens a new file
    pub(crate) fn append(&mut self, batch: &WriteBatch, start_seq: SeqNum) -> Result<(), WalError> {
        let bytes = batch.encode(start_seq)?;
        self.writer.add_record(&bytes)?;
        self.writer.sync()?;
        Ok(())
    }

    /// Switches the current WAL to a new one at `new_number`,
    /// where `new_number` must be greater than the current number.
    ///
    /// # Errors
    ///
    /// - [`WalError::InvalidRotation`] if `new_number` isn't bigger than the current number
    /// - [`WalError::Io`] from [`Wal::create`]
    pub(crate) fn rotate(&mut self, new_number: u64) -> Result<(), WalError> {
        if new_number <= self.number {
            return Err(WalError::InvalidRotation {
                current: self.number,
                requested: new_number,
            });
        }
        // trick to oneline replace all struct data
        *self = Self::create(&self.dir, new_number)?;
        Ok(())
    }
}

#[cfg(test)]
impl Wal {
    /// Makes the next append fail, like a full disk would
    pub(crate) fn break_log(&mut self) {
        self.writer.fail();
    }
}

#[cfg(test)]
mod tests {
    use super::{Wal, WalError};
    use crate::log::reader::LogReader;
    use crate::write_batch::{BatchHeaderError, WriteBatch, WriteBatchEncodeError};
    use std::{fs, io, path::Path};
    use tempfile::tempdir;

    /// A batch with a single put
    fn put(key: &[u8], value: &[u8]) -> WriteBatch {
        let mut batch = WriteBatch::new();
        batch.put(key.to_vec(), value.to_vec());
        batch
    }

    /// Every batch in WAL file `name`, with its start seq
    fn records(dir: &Path, name: &str) -> Vec<(WriteBatch, u64)> {
        LogReader::open(&dir.join(name))
            .unwrap()
            .map(|record| WriteBatch::decode(&record.unwrap()).unwrap())
            .collect()
    }

    #[test]
    fn create_makes_an_empty_numbered_wal() {
        let dir = tempdir().unwrap();
        let wal = Wal::create(dir.path(), 7).unwrap();
        assert_eq!(wal.number(), 7);
        assert!(records(dir.path(), "000007.wal").is_empty());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn create_never_truncates_an_existing_wal() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("000002.wal");
        fs::write(&path, b"keep me").unwrap();
        assert!(matches!(
            Wal::create(dir.path(), 2),
            Err(WalError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists
        ));
        assert_eq!(fs::read(path).unwrap(), b"keep me");
    }

    #[test]
    fn create_fails_when_the_folder_is_missing() {
        let dir = tempdir().unwrap();
        assert!(matches!(
            Wal::create(&dir.path().join("missing"), 2),
            Err(WalError::Io(e)) if e.kind() == io::ErrorKind::NotFound
        ));
    }

    #[test]
    fn each_batch_is_one_record_even_across_multiple_blocks() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::create(dir.path(), 2).unwrap();
        let mut first = put(b"a", b"old");
        first.remove(b"a".to_vec());
        first.put(b"a".to_vec(), vec![42; 70_000]);
        let second = put(b"b", b"next");

        wal.append(&first, 17).unwrap();
        wal.append(&second, 20).unwrap();
        assert_eq!(
            records(dir.path(), "000002.wal"),
            [(first, 17), (second, 20)]
        );
    }

    #[test]
    fn invalid_batches_leave_no_records_and_the_writer_still_works() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::create(dir.path(), 2).unwrap();
        let mut batch = put(b"hello", b"hi");
        batch.remove(b"bye".to_vec());
        for (input, start, expected) in [
            (&WriteBatch::new(), 1, BatchHeaderError::EmptyBatch),
            (&batch, 0, BatchHeaderError::ZeroStartSequence),
            (
                &batch,
                u64::MAX,
                BatchHeaderError::SequenceOverflow {
                    start_seq: u64::MAX,
                    n: 2,
                },
            ),
        ] {
            assert!(matches!(
                wal.append(input, start),
                Err(WalError::Encode(WriteBatchEncodeError::InvalidHeader(e))) if e == expected
            ));
        }
        wal.append(&batch, 1).unwrap();
        assert_eq!(records(dir.path(), "000002.wal"), [(batch, 1)]);
    }

    #[test]
    fn a_failed_writer_fails_every_append_until_a_rotation() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::create(dir.path(), 2).unwrap();
        let first = put(b"a", b"1");
        wal.append(&first, 1).unwrap();

        wal.writer.fail();
        for _ in 0..2 {
            assert!(matches!(
                wal.append(&put(b"b", b"2"), 2),
                Err(WalError::Io(_))
            ));
        }

        wal.rotate(3).unwrap();
        let second = put(b"b", b"2");
        wal.append(&second, 2).unwrap();
        assert_eq!(records(dir.path(), "000002.wal"), [(first, 1)]);
        assert_eq!(records(dir.path(), "000003.wal"), [(second, 2)]);
    }

    #[test]
    fn a_flush_switches_future_writes_and_keeps_the_old_wal_readable() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::create(dir.path(), 2).unwrap();
        let first = put(b"hello", b"hi");
        wal.append(&first, 1).unwrap();

        // the flush took number 3 for its table, so the next wal is 4
        wal.rotate(4).unwrap();
        assert_eq!(wal.number(), 4);
        assert!(records(dir.path(), "000004.wal").is_empty());
        let second = put(b"hello", b"bonjour");
        wal.append(&second, 2).unwrap();
        drop(wal);

        assert_eq!(records(dir.path(), "000002.wal"), [(first, 1)]);
        assert_eq!(records(dir.path(), "000004.wal"), [(second, 2)]);
    }

    #[test]
    fn a_rotation_collision_leaves_the_original_wal_active() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::create(dir.path(), 2).unwrap();
        let first = put(b"a", b"1");
        wal.append(&first, 1).unwrap();
        let taken = dir.path().join("000004.wal");
        fs::write(&taken, b"taken").unwrap();

        assert!(matches!(
            wal.rotate(4),
            Err(WalError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists
        ));
        assert_eq!(wal.number(), 2);
        let second = put(b"b", b"2");
        wal.append(&second, 2).unwrap();
        assert_eq!(records(dir.path(), "000002.wal"), [(first, 1), (second, 2)]);
        assert_eq!(fs::read(taken).unwrap(), b"taken");
    }

    #[test]
    fn rotation_cannot_move_backwards_even_when_the_name_is_free() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::create(dir.path(), 8).unwrap();
        assert!(matches!(
            wal.rotate(3),
            Err(WalError::InvalidRotation {
                current: 8,
                requested: 3
            })
        ));
        assert_eq!(wal.number(), 8);
        assert!(!dir.path().join("000003.wal").exists());
    }

    #[test]
    fn rotating_to_the_current_number_is_an_invalid_rotation() {
        let dir = tempdir().unwrap();
        let mut wal = Wal::create(dir.path(), 8).unwrap();
        wal.append(&put(b"a", b"1"), 1).unwrap();
        assert!(matches!(
            wal.rotate(8),
            Err(WalError::InvalidRotation {
                current: 8,
                requested: 8
            })
        ));
        assert_eq!(records(dir.path(), "000008.wal"), [(put(b"a", b"1"), 1)]);
    }
}
