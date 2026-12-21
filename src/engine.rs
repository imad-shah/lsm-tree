//! The storage engine. It holds the [`MemTable`], the SSTables flushed so far, and the
//! sequence counter, and runs every read and write through them
//!
//! Every write takes the next sequence number (the first write gets `1`) and goes into
//! the memtable as a new version. Nothing is overwritten in place, so a reader at an
//! older sequence number still sees the versions that existed back then (MVCC)
//!
//! [`Engine::flush`] writes the memtable out as a new SSTable with [`SsTableBuilder`],
//! opens it again with [`SsTableReader`], and starts a fresh memtable. Tables are kept
//! oldest first, and every table only holds seqs higher than the ones before it
//!
//! Reads come in two shapes:
//!
//! - [`Engine::get_at`] checks the memtable, then each table from newest to oldest, and
//!   stops at the first version with `seq <= read_seq`. Newer sources always hold newer
//!   seqs, so the first hit is the answer
//! - [`Engine::scan_at`] merges the memtable and every table with [`MergeIterator`],
//!   then [`Visible`] filters that down to what a reader at `read_seq` sees
//!
//! [`Engine::compact_all`] merges every table into one and drops the versions no reader
//! can reach anymore. `oldest_live` is the oldest snapshot still in use, so every reader
//! is at or above it (a watermark). For each user key, from newest to oldest:
//!
//! - versions above `oldest_live` are kept, since a snapshot above it might still read one
//! - the newest version at or below `oldest_live` is kept if it's a value. That's what
//!   every reader at the watermark or above sees, unless a newer version hides it
//! - if that version is a tombstone it's dropped too. This compaction covers every table,
//!   so there's nothing older left for it to hide
//! - everything older than that is dropped, since no reader can reach it
//!
//! Example: with `oldest_live = 7`:
//!
//! ```text
//! input                   what happens
//! apple@9 -> tombstone    above 7, kept
//! apple@7 -> green        newest <= 7, kept & marked `settled_key`
//! apple@3 -> red          older than `settled_key`, dropped
//!
//! banana@8 -> yellow      above 7, kept
//! banana@6 -> tombstone   newest <= 7, dropped but marked `settled_key`
//! banana@2 -> green       older than `settled_key`, dropped
//!
//! cherry@5 -> pink        newest <= 7, kept & marked `settled_key`
//!
//! output: (apple@9 -> tombstone) (apple@7 -> green) (banana@8 -> yellow) (cherry@5 -> pink)
//! ```
//! Notice that banana@6 was not propagated. Although it was the `settled_key`,
//! it was a tombstone, so it is not visible at this snapshot. We still mark it,
//! because it should shadow all keys older than it.
//!
//! Note: nothing is reloaded from disk yet. [`Engine::new`] always starts empty, there's
//! no WAL, and the caller picks every table's path. If a flush or compaction fails after
//! its file was created, the half-written file stays at that path, so a retry needs a new
//! one

use crate::entry::Entry;
use crate::keys::{InternalKey, SeqNum};
use crate::memtable::MemTable;
use crate::merge::{MergeIterator, Source};
use crate::record::Record;
use crate::sstable::{
    SsTableBuilder, SsTableBuilderError, SsTableIter, SsTableReader, SsTableReaderError,
};
use crate::visible::Visible;
use std::fs;
use std::io;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod filenames;
mod manifest;
mod version_edit;

/// Data block size target for every table the engine writes, see [`SsTableBuilder::new`]
const BLOCK_SIZE_TARGET: usize = 4096;

/// The storage engine
pub(crate) struct Engine {
    /// Takes every write until the next flush
    memtable: MemTable,
    /// Flushed and compacted tables
    sstables: Vec<SsTableHandle>,
    /// The last sequence number handed out. `0` means nothing has been written yet
    seq: SeqNum,
}

/// One table the engine reads from
///
/// The reader sits behind an [`Arc`], a pointer that can be shared by several owners.
/// Cloning it only bumps a counter, and the reader is freed once the last clone is
/// dropped. Each scan gives its [`SsTableIter`] its own clone, since a merge [`Source`]
/// has to own what it reads
pub(crate) struct SsTableHandle {
    /// Where the file is, so compaction can delete it after replacing it
    path: PathBuf,
    /// The open table
    reader: Arc<SsTableReader>,
}

/// Errors from reading, flushing, and compacting
#[derive(Debug)]
pub(crate) enum EngineError {
    /// A table couldn't be opened or read. A corrupt block shows up here too, so it can't
    /// be mistaken for a missing key
    Read(SsTableReaderError),
    /// A new table couldn't be written
    Build(SsTableBuilderError),
}

/// What [`Engine::compact_all`] reports once the new table is in place
///
/// Failing to delete an old file doesn't undo the compaction, since the engine already
/// reads from the new table. So those failures are reported here instead of as an error
#[derive(Debug)]
pub(crate) struct CompactionOutcome {
    /// Old files that couldn't be deleted, each with the error from deleting it
    cleanup_failures: Vec<(PathBuf, io::Error)>,
}

impl Engine {
    /// Creates an empty engine with no tables, at sequence number `0`
    pub(crate) fn new() -> Self {
        Self {
            memtable: MemTable::new(),
            sstables: Vec::new(),
            seq: 0,
        }
    }

    /// Writes `value` for `key` as a new version at the next sequence number
    pub(crate) fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.seq += 1;
        self.memtable.put(key, self.seq, value);
    }

    /// Deletes `key` by writing a tombstone at the next sequence number
    ///
    /// The tombstone goes in even if `key` was never written, since it's cheaper than
    /// checking every table
    pub(crate) fn remove(&mut self, key: &[u8]) {
        self.seq += 1;
        self.memtable.remove(key, self.seq);
    }

    /// Looks up the newest value of `key`
    ///
    /// Same as [`Engine::get_at`] at the last sequence number handed out
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::Read`] if a table can't be read
    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, EngineError> {
        self.get_at(key, self.seq)
    }

    /// Looks up the value of `key` a reader at `read_seq` sees
    ///
    /// - `Some(value)`: the newest version with `seq <= read_seq` is a value
    /// - `None`: that version is a tombstone, or there's no such version
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::Read`] if a table can't be read. Only the tables the lookup
    /// reaches are read, so a corrupt table behind a hit goes unnoticed
    pub(crate) fn get_at(
        &self,
        key: &[u8],
        read_seq: SeqNum,
    ) -> Result<Option<Vec<u8>>, EngineError> {
        // 1. consult the memtable since it's the newest source
        match self.memtable.get(key, read_seq) {
            Some(Entry::Value(bytes)) => return Ok(Some(bytes.clone())),
            Some(Entry::Tombstone) => return Ok(None),
            None => {}
        }

        // 2. not in memtable so start checking sstables newest to oldest, first
        // match with a version <= read_seq is a hit
        let ikey = InternalKey {
            user_key: key.to_vec(),
            seq: read_seq,
        };
        for handle in self.sstables.iter().rev() {
            let got = handle.reader.get(&ikey).map_err(EngineError::Read)?;
            match got {
                Some(Entry::Value(v)) => return Ok(Some(v)),
                Some(Entry::Tombstone) => return Ok(None),
                None => continue,
            }
        }
        // 3. target could not be found anywhere
        Ok(None)
    }

    /// Iterates over every live `(key, value)` pair at the last sequence number handed out
    ///
    /// Same as [`Engine::scan_at`] at that sequence number
    pub(crate) fn scan(
        &self,
    ) -> impl Iterator<Item = Result<(Vec<u8>, Vec<u8>), EngineError>> + '_ {
        self.scan_at(self.seq)
    }

    /// Iterates over every live `(key, value)` pair a reader at `read_seq` sees, in key
    /// order
    ///
    /// Tables are read one data block at a time, as the scan reaches them. If one can't be
    /// read, the iterator hands out a single [`EngineError::Read`] and then stops. A scan
    /// that quietly ended early would look like the rest of the keys don't exist
    pub(crate) fn scan_at(
        &self,
        read_seq: SeqNum,
    ) -> impl Iterator<Item = Result<(Vec<u8>, Vec<u8>), EngineError>> + '_ {
        Visible::new(self.merged_entries(), read_seq).map(|item| item.map_err(EngineError::Read))
    }

    /// Merges the memtable and every sstable into one stream of every version, in
    /// [`InternalKey`] order
    fn merged_entries(&self) -> MergeIterator {
        // a source has to own its records, so the memtable's are cloned up front
        let records: Vec<Record> = self
            .memtable
            .iter()
            .map(|(key, entry)| Record {
                key: key.clone(),
                entry: entry.clone(),
            })
            .collect();

        // the merge doesn't care about source order, so the memtable can go last
        let mut sources = self.table_sources();
        sources.push(Box::new(records.into_iter().map(Ok)));
        MergeIterator::new(sources)
    }

    /// One merge source per table, each holding its own clone of the table's reader
    fn table_sources(&self) -> Vec<Source> {
        self.sstables
            .iter()
            // `as Source` cast because `map` won't turn a `Box<SsTableIter>` into
            // the boxed trait object
            .map(|h| Box::new(SsTableIter::new(Arc::clone(&h.reader))) as Source)
            .collect()
    }

    /// Writes the memtable to a new sstable at `path`, then starts a fresh memtable
    ///
    /// [`Engine::finish_table`] finishes the file and opens it again, and it's added as
    /// the newest table. An empty memtable writes no file and leaves the engine as it was
    ///
    /// The memtable is only replaced once the new sstable is open.
    ///
    /// # Errors
    ///
    /// - [`EngineError::Build`] if the file can't be created or written, including when a
    ///   file is already at `path`
    /// - [`EngineError::Read`] if the written file can't be opened again
    pub(crate) fn flush(&mut self, path: &Path) -> Result<(), EngineError> {
        if self.memtable.is_empty() {
            return Ok(());
        }
        let mut builder =
            SsTableBuilder::new(path, BLOCK_SIZE_TARGET).map_err(EngineError::Build)?;
        for (key, entry) in self.memtable.iter() {
            builder.add(key, entry).map_err(EngineError::Build)?;
        }
        self.sstables.push(Self::finish_table(builder, path)?);
        self.memtable = MemTable::new();
        Ok(())
    }

    /// Finishes the sstable that `builder` is writing at `path`, then opens it for reading
    ///
    /// Shared by [`Engine::flush`] and [`Engine::write_compacted`]
    ///
    /// # Errors
    ///
    /// - [`EngineError::Build`] if the rest of the table can't be written or synced
    /// - [`EngineError::Read`] if the written file can't be opened
    fn finish_table(builder: SsTableBuilder, path: &Path) -> Result<SsTableHandle, EngineError> {
        // don't need meta until we add the manifest so just gonna drop it
        builder.finish().map_err(EngineError::Build)?;
        let reader = SsTableReader::open(path).map_err(EngineError::Read)?;
        Ok(SsTableHandle {
            path: path.to_path_buf(),
            reader: Arc::new(reader),
        })
    }

    /// Merges every sstable into one new sstable at `output_path`, then deletes the old files
    ///
    /// [`GarbageCollector`] decides which versions are kept, see the module docs for the
    /// rules. The memtable isn't touched. If nothing is kept, no file is written and the
    /// engine ends up with no tables
    ///
    /// The old tables are only swapped out once the new one is written and open. So on
    /// any error the engine and the old files stay as they were, though a half-written
    /// file can be left at `output_path`
    ///
    /// Deleting the old files comes last, in [`Engine::remove_files`], and any that fail
    /// are listed in the returned [`CompactionOutcome`]
    ///
    /// # Errors
    ///
    /// - [`EngineError::Read`] if an old table can't be read, or the new one can't be
    ///   opened again
    /// - [`EngineError::Build`] if the new table can't be written, including when a file
    ///   is already at `output_path`
    pub(crate) fn compact_all(
        &mut self,
        output_path: &Path,
        oldest_live: SeqNum,
    ) -> Result<CompactionOutcome, EngineError> {
        // if this fails, self.sstables and the old files are left as they were
        let output = self.write_compacted(output_path, oldest_live)?;
        // Option implements IntoIterator, and the Option can hold 1 of 2 values, either
        // Some, or None, so iterating over it will yield one of these 2 possibilities. if
        // it's None, the iterator will yield nothing, giving an empty vector, which is
        // collected, and replaces self.sstables with nothing. if it's a Some, then it will
        // take the single entry with collect, as a Vec<SsTableHandle> and put that into
        // self.sstables
        let old = mem::replace(&mut self.sstables, output.into_iter().collect());
        Ok(Self::remove_files(old))
    }

    /// Writes every version the [`GarbageCollector`] keeps into a new sstable at `output_path`,
    /// then opens it with [`Engine::finish_table`]
    ///
    /// Returns `None` if nothing was kept. The builder is only created once the first
    /// record is kept, because an sstable can't be empty.
    ///
    /// # Errors
    ///
    /// Same as [`Engine::compact_all`]
    fn write_compacted(
        &self,
        output_path: &Path,
        oldest_live: SeqNum,
    ) -> Result<Option<SsTableHandle>, EngineError> {
        let mut gc = GarbageCollector::new(oldest_live);
        let mut builder: Option<SsTableBuilder> = None;
        for record in self.merged_sstables() {
            // a read error stops the whole compaction. carrying on would write a table
            // missing every record after the bad block
            let record = record.map_err(EngineError::Read)?;
            if !gc.keep(&record) {
                continue;
            }
            let builder = match builder.as_mut() {
                Some(b) => b,
                None => builder.insert(
                    SsTableBuilder::new(output_path, BLOCK_SIZE_TARGET)
                        .map_err(EngineError::Build)?,
                ),
            };
            builder
                .add(&record.key, &record.entry)
                .map_err(EngineError::Build)?;
        }
        match builder {
            None => Ok(None),
            Some(b) => Self::finish_table(b, output_path).map(Some),
        }
    }

    /// Same as [`Engine::merged_entries`] without the memtable, since compaction only
    /// rewrites tables
    fn merged_sstables(&self) -> MergeIterator {
        MergeIterator::new(self.table_sources())
    }

    /// Deletes the file behind each of `old`, and lists the ones that couldn't be deleted
    fn remove_files(old: Vec<SsTableHandle>) -> CompactionOutcome {
        let mut outcome = CompactionOutcome {
            cleanup_failures: vec![],
        };
        for handle in old {
            if let Err(e) = fs::remove_file(&handle.path) {
                outcome.cleanup_failures.push((handle.path, e));
            }
        }
        outcome
    }
}

/// Decides which versions survive [`Engine::compact_all`], following the rules in the
/// module docs
///
/// Records have to come in ascending [`InternalKey`] order, so each user key's versions
/// show up newest first. That's why it only has to remember the last user key it settled,
/// the same way [`Visible`] does
struct GarbageCollector {
    /// The oldest snapshot still in use. Every version above it is kept
    oldest_live: SeqNum,
    /// The user key whose newest version <= `oldest_live` was already seen. Its
    /// older versions get dropped
    settled_key: Option<Vec<u8>>,
}

impl GarbageCollector {
    fn new(oldest_live: SeqNum) -> Self {
        Self {
            oldest_live,
            settled_key: None,
        }
    }

    /// Returns `true` if `record` goes into the compacted table
    fn keep(&mut self, record: &Record) -> bool {
        // keep any version that happens in the future,
        // as future readers may need them
        if record.key.seq > self.oldest_live {
            return true;
        }
        // reject versions that come after a selected/settled one,
        // they're older
        if self.settled_key.as_deref() == Some(record.key.user_key.as_slice()) {
            return false;
        }
        self.settled_key = Some(record.key.user_key.clone());

        // still track the key, but return false if
        // the settled key is a tombstone, so we don't
        // propagate that to the caller
        !matches!(record.entry, Entry::Tombstone)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{rec, val};
    use std::io::ErrorKind;
    use tempfile::tempdir;

    fn kv(key: &[u8], value: &[u8]) -> (Vec<u8>, Vec<u8>) {
        (key.to_vec(), value.to_vec())
    }

    /// Everything [`Engine::scan_at`] hands out at `read_seq`, failing on an error
    fn scan_at(eng: &Engine, read_seq: SeqNum) -> Vec<(Vec<u8>, Vec<u8>)> {
        eng.scan_at(read_seq).collect::<Result<_, _>>().unwrap()
    }

    /// Opens the table at `path` and reads back every record in it
    fn read_table(path: &Path) -> Vec<Record> {
        let reader = SsTableReader::open(path).unwrap();
        SsTableIter::new(Arc::new(reader))
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// Flips the last byte of the table's last data block, which breaks its checksum
    ///
    /// The last data block ends where the metaindex starts, and the metaindex offset is
    /// the first 8 bytes of the 40 byte footer
    fn corrupt_last_data_block(path: &Path) {
        let mut bytes = fs::read(path).unwrap();
        let footer_start = bytes.len() - 40;
        let metaindex_offset =
            u64::from_le_bytes(bytes[footer_start..footer_start + 8].try_into().unwrap());
        bytes[metaindex_offset as usize - 1] ^= 0xff;
        fs::write(path, bytes).unwrap();
    }

    fn key(i: u32) -> Vec<u8> {
        format!("key{i:04}").into_bytes()
    }

    #[test]
    fn garbage_collector_follows_the_module_doc_example() {
        let records = [
            rec(b"apple", 9, Entry::Tombstone),
            rec(b"apple", 7, val(b"green")),
            rec(b"apple", 3, val(b"red")),
            rec(b"banana", 8, val(b"yellow")),
            rec(b"banana", 6, Entry::Tombstone),
            rec(b"banana", 2, val(b"green")),
            rec(b"cherry", 5, val(b"pink")),
        ];
        let mut gc = GarbageCollector::new(7);
        let kept: Vec<bool> = records.iter().map(|r| gc.keep(r)).collect();
        assert_eq!(kept, [true, true, false, true, false, false, true]);
    }

    #[test]
    fn get_at_reads_older_version_get_reads_newest() {
        let mut eng = Engine::new();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"apple".to_vec(), b"green".to_vec());

        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
        assert_eq!(eng.get_at(b"apple", 1).unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn get_follows_put_flush_remove_put_sequence() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));

        eng.remove(b"apple");
        assert_eq!(eng.get(b"apple").unwrap(), None);
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), None);

        eng.put(b"apple".to_vec(), b"green".to_vec());
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn get_missing_key_returns_none() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        assert_eq!(eng.get(b"ghost").unwrap(), None);

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&dir.path().join("sstable.sst")).unwrap();
        assert_eq!(eng.get(b"ghost").unwrap(), None);
    }

    #[test]
    fn missing_key_across_several_tables_returns_none() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"cherry".to_vec(), b"pink".to_vec());
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();

        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.remove(b"mango");
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();

        eng.put(b"lemon".to_vec(), b"yellow".to_vec());

        for key in [b"".as_slice(), b"aa", b"blueberry", b"kiwi", b"zzz"] {
            assert_eq!(eng.get(key).unwrap(), None, "key {key:?} should be absent");
        }
    }

    #[test]
    fn newest_sstable_wins_across_value_tombstone_value() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();

        eng.remove(b"apple");
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), None);

        eng.put(b"apple".to_vec(), b"green".to_vec());
        eng.flush(&dir.path().join("sstable3.sst")).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn tombstone_does_not_affect_other_keys() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();

        eng.remove(b"apple");
        eng.put(b"cherry".to_vec(), b"pink".to_vec());
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();

        assert_eq!(eng.get(b"apple").unwrap(), None);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.get(b"cherry").unwrap(), Some(b"pink".to_vec()));
    }

    #[test]
    fn untouched_key_in_oldest_table_is_found() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();

        eng.remove(b"apple");
        eng.put(b"cherry".to_vec(), b"pink".to_vec());
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();

        eng.put(b"apple".to_vec(), b"green".to_vec());
        eng.put(b"kiwi".to_vec(), b"green".to_vec());
        eng.flush(&dir.path().join("sstable3.sst")).unwrap();

        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.get(b"cherry").unwrap(), Some(b"pink".to_vec()));
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn empty_value_is_not_a_delete() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), vec![]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));
        eng.flush(&dir.path().join("sstable.sst")).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));
    }

    #[test]
    fn empty_and_arbitrary_byte_values_keep_newest_write() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();

        eng.put(b"apple".to_vec(), vec![]);
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));

        eng.put(b"apple".to_vec(), vec![0x00, 0xff, 0x80]);
        eng.flush(&dir.path().join("sstable3.sst")).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![0x00, 0xff, 0x80]));

        eng.put(b"apple".to_vec(), vec![]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));
    }

    #[test]
    fn get_reports_a_corrupt_table_as_an_error() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp1 = dir.path().join("sstable1.sst");

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&fp1).unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();
        corrupt_last_data_block(&fp1);

        assert!(matches!(
            eng.get(b"apple"),
            Err(EngineError::Read(SsTableReaderError::Block(_)))
        ));
        // aa isn't in the table, but the index still points the lookup at the bad
        // block, so it's an error instead of a miss
        assert!(matches!(
            eng.get(b"aa"),
            Err(EngineError::Read(SsTableReaderError::Block(_)))
        ));
        // banana is found in the newer table, so the bad one is never read
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn scan_merges_memtable_and_sstables_skipping_tombstones() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.put(b"pear".to_vec(), b"green".to_vec());
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();

        eng.remove(b"apple");
        eng.put(b"cherry".to_vec(), b"pink".to_vec());
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();

        eng.put(b"banana".to_vec(), b"blue".to_vec());
        // memtable { banana@6 -> blue }
        // table 2  { apple@4 -> tombstone, cherry@5 -> pink }
        // table 1  { apple@1 -> red, banana@2 -> yellow, pear@3 -> green }
        let res: Vec<_> = eng.scan().collect::<Result<_, _>>().unwrap();
        assert_eq!(
            res,
            vec![
                kv(b"banana", b"blue"),
                kv(b"cherry", b"pink"),
                kv(b"pear", b"green"),
            ]
        );
    }

    #[test]
    fn scan_of_an_empty_engine_yields_nothing() {
        let eng = Engine::new();
        assert!(scan_at(&eng, 0).is_empty());
        assert!(eng.scan().next().is_none());
    }

    #[test]
    fn scan_reports_a_corrupt_table_once_then_stops() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp1 = dir.path().join("sstable.sst");

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&fp1).unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        corrupt_last_data_block(&fp1);

        let mut scan = eng.scan();
        assert!(matches!(
            scan.next(),
            Some(Err(EngineError::Read(SsTableReaderError::Block(_))))
        ));
        // banana is fine in the memtable, but never comes out after the error
        assert!(scan.next().is_none());
        assert!(scan.next().is_none());
    }

    #[test]
    fn snapshot_reads_with_get_at_and_scan_at() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec()); // seq 1
        eng.put(b"banana".to_vec(), b"yellow".to_vec()); // seq 2
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();

        eng.remove(b"apple"); // seq 3
        eng.put(b"cherry".to_vec(), b"pink".to_vec()); // seq 4
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();

        eng.put(b"apple".to_vec(), b"green".to_vec()); // seq 5
        eng.put(b"banana".to_vec(), b"brown".to_vec()); // seq 6

        assert_eq!(eng.get_at(b"apple", 0).unwrap(), None);
        assert_eq!(eng.get_at(b"apple", 1).unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get_at(b"apple", 2).unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get_at(b"apple", 3).unwrap(), None);
        assert_eq!(eng.get_at(b"apple", 4).unwrap(), None);
        assert_eq!(eng.get_at(b"apple", 5).unwrap(), Some(b"green".to_vec()));

        assert_eq!(eng.get_at(b"banana", 2).unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.get_at(b"banana", 6).unwrap(), Some(b"brown".to_vec()));
        assert_eq!(eng.get_at(b"cherry", 3).unwrap(), None);
        assert_eq!(eng.get_at(b"cherry", 4).unwrap(), Some(b"pink".to_vec()));

        assert!(scan_at(&eng, 0).is_empty());
        assert_eq!(
            scan_at(&eng, 2),
            vec![kv(b"apple", b"red"), kv(b"banana", b"yellow")]
        );
        assert_eq!(
            scan_at(&eng, 4),
            vec![kv(b"banana", b"yellow"), kv(b"cherry", b"pink")]
        );
    }

    #[test]
    fn empty_flush_writes_no_file() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.flush(&dir.path().join("sstable1.sst")).unwrap();
        assert!(!dir.path().join("sstable1.sst").exists());
        assert!(eng.sstables.is_empty());

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();

        // the memtable was emptied by the flush above
        eng.flush(&dir.path().join("sstable3.sst")).unwrap();
        assert!(!dir.path().join("sstable3.sst").exists());
        assert_eq!(eng.sstables.len(), 1);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn failed_flush_keeps_memtable() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&fp).unwrap();

        eng.remove(b"apple");
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        let err = eng.flush(&fp).unwrap_err();
        assert!(
            matches!(&err, EngineError::Build(SsTableBuilderError::Io(e))
                if e.kind() == ErrorKind::AlreadyExists),
            "got {err:?}"
        );

        assert_eq!(eng.sstables.len(), 1);
        assert_eq!(eng.get(b"apple").unwrap(), None);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn failed_file_creation_keeps_memtable() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.remove(b"banana");
        let err = eng
            .flush(&dir.path().join("missing_dir").join("sstable.sst"))
            .unwrap_err();
        assert!(
            matches!(&err, EngineError::Build(SsTableBuilderError::Io(e))
                if e.kind() == ErrorKind::NotFound),
            "got {err:?}"
        );

        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), None);

        eng.flush(&dir.path().join("sstable.sst")).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn compact_all_single_table_keeps_all_live_entries() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp1 = dir.path().join("sstable.sst");
        let fp2 = dir.path().join("compacted.sst");

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush(&fp1).unwrap();
        let outcome = eng.compact_all(&fp2, 2).unwrap();

        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(eng.sstables.len(), 1);
        assert!(!fp1.exists());
        assert_eq!(
            read_table(&fp2),
            vec![
                rec(b"apple", 1, val(b"red")),
                rec(b"banana", 2, val(b"yellow")),
            ]
        );
    }

    #[test]
    fn compact_all_keeps_versions_above_and_newest_below_oldest_live() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp4 = dir.path().join("compacted.sst");

        // (apple@3 -> red, apple@7 -> green, and apple@9 -> tombstone, each in its own
        // table
        // the foo writes are only to move seq forward
        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();

        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"apple".to_vec(), b"green".to_vec());
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();

        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.remove(b"apple");
        eng.flush(&dir.path().join("sstable3.sst")).unwrap();

        let outcome = eng.compact_all(&fp4, 8).unwrap();

        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(eng.sstables.len(), 1);
        assert_eq!(
            read_table(&fp4),
            vec![
                rec(b"apple", 9, Entry::Tombstone),
                rec(b"apple", 7, val(b"green")),
                rec(b"foo", 8, val(b"bar")),
            ]
        );
        assert_eq!(eng.get_at(b"apple", 8).unwrap(), Some(b"green".to_vec()));
        assert_eq!(eng.get(b"apple").unwrap(), None);
    }

    #[test]
    fn compact_all_drops_obsolete_versions_and_tombstones() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp1 = dir.path().join("sstable1.sst");
        let fp2 = dir.path().join("sstable2.sst");
        let fp3 = dir.path().join("compacted.sst");

        eng.put(b"apple".to_vec(), b"red".to_vec()); // seq 1
        eng.put(b"banana".to_vec(), b"yellow".to_vec()); // seq 2
        eng.put(b"pear".to_vec(), b"green".to_vec()); // seq 3
        eng.flush(&fp1).unwrap();

        eng.remove(b"apple"); // seq 4
        eng.put(b"cherry".to_vec(), b"pink".to_vec()); // seq 5
        eng.flush(&fp2).unwrap();

        eng.put(b"banana".to_vec(), b"blue".to_vec()); // seq 6, stays in the memtable

        // every table record is at or below 5. apple's newest one is a tombstone, so apple
        // is dropped completely
        let outcome = eng.compact_all(&fp3, 5).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(eng.sstables.len(), 1);
        assert_eq!(eng.sstables[0].path, fp3);
        assert!(!fp1.exists());
        assert!(!fp2.exists());

        assert_eq!(
            read_table(&fp3),
            vec![
                rec(b"banana", 2, val(b"yellow")),
                rec(b"cherry", 5, val(b"pink")),
                rec(b"pear", 3, val(b"green")),
            ]
        );

        assert_eq!(eng.get(b"banana").unwrap(), Some(b"blue".to_vec()));
        assert_eq!(eng.get_at(b"banana", 5).unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.get(b"apple").unwrap(), None);
    }

    #[test]
    fn compact_all_preserves_versions_above_oldest_live_for_active_snapshots() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();

        eng.put(b"apple".to_vec(), b"v1".to_vec()); // seq 1
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();

        eng.put(b"apple".to_vec(), b"v2".to_vec()); // seq 2
        eng.remove(b"apple"); // seq 3
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();

        let outcome = eng
            .compact_all(&dir.path().join("compacted.sst"), 1)
            .unwrap();
        assert!(outcome.cleanup_failures.is_empty());

        assert_eq!(eng.get_at(b"apple", 1).unwrap(), Some(b"v1".to_vec()));
        assert_eq!(eng.get_at(b"apple", 2).unwrap(), Some(b"v2".to_vec()));
        assert_eq!(eng.get_at(b"apple", 3).unwrap(), None);
    }

    #[test]
    fn compact_all_with_no_tables_writes_nothing() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let out = dir.path().join("compacted.sst");

        let outcome = eng.compact_all(&out, 0).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert!(eng.sstables.is_empty());
        assert!(!out.exists());
    }

    #[test]
    fn compact_all_that_drops_everything_leaves_no_tables() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp1 = dir.path().join("sstable.sst");
        let out = dir.path().join("compacted.sst");

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.remove(b"apple");
        eng.flush(&fp1).unwrap();

        let outcome = eng.compact_all(&out, 2).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert!(eng.sstables.is_empty());
        assert!(!fp1.exists());
        assert!(!out.exists());
        assert_eq!(eng.get(b"apple").unwrap(), None);
    }

    #[test]
    fn compact_all_reports_old_files_it_could_not_delete() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp1 = dir.path().join("sstable.sst");
        let out = dir.path().join("compacted.sst");

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&fp1).unwrap();
        // the reader keeps its file open, so the table is still readable after this.
        // only the delete at the end of compaction fails
        fs::remove_file(&fp1).unwrap();

        let outcome = eng.compact_all(&out, 1).unwrap();
        assert_eq!(outcome.cleanup_failures.len(), 1);
        let (path, err) = &outcome.cleanup_failures[0];
        assert_eq!(path, &fp1);
        assert_eq!(err.kind(), ErrorKind::NotFound);

        assert_eq!(eng.sstables.len(), 1);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn compact_all_into_an_existing_file_keeps_old_tables() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp1 = dir.path().join("sstable.sst");
        let out = dir.path().join("compacted.sst");
        fs::write(&out, b"taken").unwrap();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&fp1).unwrap();

        let err = eng.compact_all(&out, 1).unwrap_err();
        assert!(
            matches!(&err, EngineError::Build(SsTableBuilderError::Io(e))
                if e.kind() == ErrorKind::AlreadyExists),
            "got {err:?}"
        );

        assert_eq!(fs::read(&out).unwrap(), b"taken");
        assert!(fp1.exists());
        assert_eq!(eng.sstables.len(), 1);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn compact_all_with_a_corrupt_table_keeps_old_tables() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let fp1 = dir.path().join("sstable1.sst");
        let fp2 = dir.path().join("sstable2.sst");

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush(&fp1).unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush(&fp2).unwrap();
        corrupt_last_data_block(&fp1);

        let err = eng
            .compact_all(&dir.path().join("compacted.sst"), 2)
            .unwrap_err();
        assert!(
            matches!(err, EngineError::Read(SsTableReaderError::Block(_))),
            "got {err:?}"
        );

        assert!(fp1.exists());
        assert!(fp2.exists());
        assert_eq!(eng.sstables.len(), 2);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn many_keys_across_blocks_survive_flush_and_compaction() {
        let mut eng = Engine::new();
        let dir = tempdir().unwrap();
        let out = dir.path().join("compacted.sst");

        // each record is about 28 bytes, so 1000 of them fill several 4096 byte blocks
        for i in 0..1000 {
            eng.put(key(i), format!("v{i}").into_bytes());
        }
        eng.flush(&dir.path().join("sstable1.sst")).unwrap();
        for i in (0..1000).step_by(2) {
            eng.remove(&key(i));
        }
        eng.flush(&dir.path().join("sstable2.sst")).unwrap();

        let expected: Vec<_> = (1..1000)
            .step_by(2)
            .map(|i| (key(i), format!("v{i}").into_bytes()))
            .collect();
        assert_eq!(scan_at(&eng, eng.seq), expected);

        eng.compact_all(&out, eng.seq).unwrap();
        assert_eq!(read_table(&out).len(), 500);
        assert_eq!(scan_at(&eng, eng.seq), expected);
        for i in 0..1000 {
            let want = (i % 2 == 1).then(|| format!("v{i}").into_bytes());
            assert_eq!(eng.get(&key(i)).unwrap(), want, "key {i}");
        }
    }
}
