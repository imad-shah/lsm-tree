//! The core storage engine. It owns one `data/` folder, and holds the [`MemTable`], the SSTables,
//! and the [`Manifest`], which says which SSTables are live, and the sequence counter.
//! Every read and write runs through it
//!
//! Every write takes the next sequence number (the first write gets `1`) and goes into
//! the memtable as a new version. Nothing is overwritten in place, so a reader at an
//! older sequence number still sees the versions that existed back then (MVCC)
//!
//! [`Engine::flush`] writes the memtable out as a new SSTable, syncs it and the data folder,
//! and opens it again. Then it saves the change with [`Manifest::append`]. That append is the
//! commit point. Only after it does the table join the list and the memtable start over.
//! Tables are kept oldest first, and every table only holds seqs higher than the ones before
//! it
//!
//! Anything that fails before the commit point leaves the engine as is. The table it was
//! writing becomes a leftover, and a retry takes a fresh file number, so it never runs into
//! that file
//!
//! [`Engine::open`] works the same whether the folder is new, or left over from a clean exit
//! or a crash. It opens every table the manifest lists, picks the seq counter up where the
//! manifest left it, and deletes the leftovers. Example: a crash hit after table 3 was
//! written but before its edit was saved. The next open finds:
//!
//! ```text
//! data folder         what open does
//! 000002.sst          live, opened
//! 000003.sst          no edit names it, deleted
//! CURRENT             names the manifest open just started
//! MANIFEST-000001     the old manifest, deleted once its edits are replayed
//! MANIFEST-000004     the new manifest, kept
//! notes.txt           not the engine's, left alone
//! ```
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
//!
//! Notice that banana@6 was not propagated. Although it was the `settled_key`,
//! it was a tombstone, so it is not visible at this snapshot. We still mark it,
//! because it should shadow all older versions of banana
//!
//! Compaction commits the same way a flush does: the old tables are only swapped out once
//! [`Manifest::append`] saves the edit, and they're deleted after that

use crate::entry::Entry;
use crate::keys::{InternalKey, SeqNum};
use crate::memtable::MemTable;
use crate::merge::{MergeIterator, Source};
use crate::record::Record;
use crate::sstable::{
    SsTableBuilder, SsTableBuilderError, SsTableIter, SsTableReader, SsTableReaderError,
};
use crate::visible::Visible;
use filenames::{FileKind, table_name};
use manifest::{Manifest, ManifestError, ManifestOpen};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io;
use std::mem;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use version_edit::{DeletedFile, FileMeta, VersionEdit};

mod filenames;
mod manifest;
mod version_edit;
mod wal;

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
    /// The data folder, which holds every table and the manifest
    dir: PathBuf,
    /// Saves which tables are live, and hands out file numbers
    manifest: Manifest,
}

/// One table the engine reads from
///
/// The reader sits behind an [`Arc`], a pointer that can be shared by several owners.
/// Cloning it only bumps a counter, and the reader is freed once the last clone is
/// dropped. Each scan gives its [`SsTableIter`] its own clone, since a merge [`Source`]
/// has to own what it reads
pub(crate) struct SsTableHandle {
    /// What the manifest knows about the table, including its file number
    meta: FileMeta,
    /// The open table
    reader: Arc<SsTableReader>,
}

/// Errors from opening, reading, flushing, and compacting
#[derive(Debug)]
pub(crate) enum EngineError {
    /// A table couldn't be opened or read. A corrupt block shows up here too, so it can't
    /// be mistaken for a missing key
    Read(SsTableReaderError),
    /// A new table couldn't be written
    Build(SsTableBuilderError),
    /// The manifest couldn't be opened, or an edit couldn't be saved to it
    Manifest(ManifestError),
    /// A live table's size couldn't be checked, or the data folder couldn't be synced
    Io(io::Error),
    /// A table the manifest lists isn't in the data folder
    MissingTable {
        /// Which table
        file_number: u64,
    },
    /// A live table isn't the size the manifest saved for it, so it was cut short or
    /// changed
    WrongTableSize {
        /// Which table
        file_number: u64,
        /// Size the manifest saved
        expected: u64,
        /// Size of the file on disk
        got: u64,
    },
}

impl From<ManifestError> for EngineError {
    fn from(value: ManifestError) -> Self {
        Self::Manifest(value)
    }
}

impl From<io::Error> for EngineError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<SsTableBuilderError> for EngineError {
    fn from(value: SsTableBuilderError) -> Self {
        Self::Build(value)
    }
}

impl From<SsTableReaderError> for EngineError {
    fn from(value: SsTableReaderError) -> Self {
        Self::Read(value)
    }
}

/// What [`Engine::open`] reports along with the engine
///
/// Neither of these stops the engine from opening
#[derive(Debug)]
pub(crate) struct OpenOutcome {
    /// Where the old manifest's last edit was cut off by a crash, if it was. See
    /// [`ManifestOpen::torn_tail`]
    torn_manifest_tail: Option<u64>,
    /// Leftover files that couldn't be deleted, each with the error from deleting it
    cleanup_failures: Vec<(PathBuf, io::Error)>,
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
    /// Opens the engine on the data folder `dir`, and creates the folder if it's missing
    ///
    /// Every table the manifest lists is opened, after checking its size against what the
    /// manifest saved. The seq counter picks up at the manifest's last seq, so a new write
    /// lands above everything on disk
    ///
    /// Then the leftovers are deleted: tables the manifest doesn't list, and every manifest
    /// older than the new one. Files the engine didn't name are left alone. Cleanup never
    /// stops the open. A file that can't be deleted, or a folder that can't be listed, ends
    /// up in [`OpenOutcome::cleanup_failures`] instead
    ///
    /// # Errors
    ///
    /// - [`EngineError::Manifest`] if the manifest can't be opened, see [`Manifest::open`]
    /// - [`EngineError::MissingTable`] if a live table isn't in the folder
    /// - [`EngineError::WrongTableSize`] if a live table isn't the size the manifest saved
    /// - [`EngineError::Io`] if a live table's size can't be checked
    /// - [`EngineError::Read`] if a live table can't be opened
    ///
    /// When a table fails to open, nothing gets deleted
    pub(crate) fn open(dir: &Path) -> Result<(Self, OpenOutcome), EngineError> {
        let mut sstables = Vec::new();
        let ManifestOpen {
            manifest,
            torn_tail,
        } = Manifest::open(dir)?;
        for meta in manifest.files() {
            let handle = Engine::open_table(dir, meta.clone())?;
            sstables.push(handle);
        }
        let path = dir.to_path_buf();
        let eng = Engine {
            dir: path,
            memtable: MemTable::new(),
            sstables,
            seq: manifest.last_seq(),
            manifest,
        };
        let cleanup_failures = eng.remove_leftover_files();
        let outcome = OpenOutcome {
            torn_manifest_tail: torn_tail,
            cleanup_failures,
        };
        Ok((eng, outcome))
    }

    /// Opens the table `meta` describes, once its size on disk matches `meta`
    ///
    /// # Errors
    ///
    /// - [`EngineError::MissingTable`] if the file isn't there
    /// - [`EngineError::Io`] if its size can't be checked for another reason
    /// - [`EngineError::WrongTableSize`] if the file isn't `meta.file_size` bytes
    /// - [`EngineError::Read`] if the table can't be opened
    fn open_table(dir: &Path, meta: FileMeta) -> Result<SsTableHandle, EngineError> {
        let path = dir.join(table_name(meta.file_number));
        let path_len = match fs::metadata(&path) {
            Ok(m) => m.len(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(EngineError::MissingTable {
                    file_number: meta.file_number,
                });
            }
            Err(e) => return Err(EngineError::Io(e)),
        };
        if path_len != meta.file_size {
            return Err(EngineError::WrongTableSize {
                file_number: meta.file_number,
                expected: meta.file_size,
                got: path_len,
            });
        }
        let reader = Arc::new(SsTableReader::open(&path)?);
        Ok(SsTableHandle { meta, reader })
    }

    /// Deletes every leftover in the data folder, and lists what went wrong
    ///
    /// A leftover is a table that isn't live, a manifest older than the current one, or
    /// `CURRENT.tmp`. A failure to list the folder is listed under the folder's own path
    fn remove_leftover_files(&self) -> Vec<(PathBuf, io::Error)> {
        let entries = match fs::read_dir(&self.dir) {
            Ok(entries) => entries,
            Err(e) => return vec![(self.dir.clone(), e)],
        };
        let mut failures = Vec::new();
        let mut leftover = Vec::new();
        // get all of the live sstable file numbers once before the loop
        // so we can check for membership more efficiently
        let live_file_numbers: HashSet<_> =
            self.sstables.iter().map(|h| h.meta.file_number).collect();
        for entry in entries {
            let name = match entry {
                Ok(entry) => entry.file_name(),
                Err(e) => {
                    failures.push((self.dir.clone(), e));
                    continue;
                }
            };
            let Some(kind) = name.to_str().and_then(filenames::parse) else {
                continue;
            };
            let is_leftover = match kind {
                FileKind::SsTable(n) => !live_file_numbers.contains(&n),
                FileKind::Manifest(n) => n < self.manifest.manifest_number(),
                FileKind::Wal(n) => self.manifest.log_number().is_some_and(|first| n < first),
                FileKind::CurrentTemp => true,
                FileKind::Current => false,
            };
            if is_leftover {
                leftover.push(self.dir.join(&name));
            }
        }
        failures.extend(delete_all(leftover));
        failures
    }

    /// Where table `file_number` lives in the data folder
    fn table_path(&self, file_number: u64) -> PathBuf {
        self.dir.join(table_name(file_number))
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
            let got = handle.reader.get(&ikey)?;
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

    /// Writes the memtable to a new sstable, saves it in the manifest, then starts a fresh
    /// memtable
    ///
    /// [`Engine::finish_table`] finishes the file and opens it again. Then
    /// [`Manifest::append`] saves the edit, and only after that is the table added as the
    /// newest one and the memtable replaced. An empty memtable writes no file and leaves the
    /// engine as it was
    ///
    /// On any error the memtable is kept and the table isn't added. The file it was writing
    /// stays in the folder until the next open deletes it
    ///
    /// # Errors
    ///
    /// - [`EngineError::Build`] if the file can't be created or written, including when a
    ///   file is already where the new table goes
    /// - [`EngineError::Io`] if the data folder can't be synced
    /// - [`EngineError::Read`] if the written file can't be opened again
    /// - [`EngineError::Manifest`] if the edit can't be saved
    pub(crate) fn flush(&mut self) -> Result<(), EngineError> {
        if self.memtable.is_empty() {
            return Ok(());
        }
        let file_number = self.manifest.take_file_number();
        let path = self.table_path(file_number);
        let mut builder = SsTableBuilder::new(&path, BLOCK_SIZE_TARGET)?;
        for (key, entry) in self.memtable.iter() {
            builder.add(key, entry)?;
        }
        let handle = self.finish_table(builder, file_number)?;
        let edit = VersionEdit {
            new_files: vec![handle.meta.clone()],
            ..Default::default()
        };
        self.manifest.append(edit, self.seq)?;
        self.sstables.push(handle);
        self.memtable = MemTable::new();
        Ok(())
    }

    /// Finishes the sstable that `builder` is writing as table `number`, then opens it for
    /// reading
    ///
    /// The data folder is synced in between, so the new file's name survives a crash too.
    /// Shared by [`Engine::flush`] and [`Engine::write_compacted`]
    ///
    /// # Errors
    ///
    /// - [`EngineError::Build`] if the rest of the table can't be written or synced
    /// - [`EngineError::Io`] if the data folder can't be synced
    /// - [`EngineError::Read`] if the written file can't be opened
    fn finish_table(
        &self,
        builder: SsTableBuilder,
        number: u64,
    ) -> Result<SsTableHandle, EngineError> {
        let meta = builder.finish()?;
        sync_dir(&self.dir)?;
        Self::open_table(&self.dir, FileMeta::new(number, 0, meta))
    }

    /// Merges every sstable into one new sstable, saves the swap in the manifest, then
    /// deletes the old files
    ///
    /// [`GarbageCollector`] decides which versions are kept, see the module docs for the
    /// rules. The memtable isn't touched. If nothing is kept, no file is written and the
    /// engine ends up with no tables
    ///
    /// The old tables are only swapped out once [`Manifest::append`] saves the edit. So on
    /// any error the engine and the old files stay as they were, though the new table can be
    /// left in the folder until the next open deletes it
    ///
    /// Deleting the old files comes last, in [`Engine::remove_files`], and any that fail
    /// are listed in the returned [`CompactionOutcome`]
    ///
    /// # Errors
    ///
    /// - [`EngineError::Read`] if an old table can't be read, or the new one can't be
    ///   opened again
    /// - [`EngineError::Build`] if the new table can't be written, including when a file
    ///   is already where it goes
    /// - [`EngineError::Io`] if the data folder can't be synced
    /// - [`EngineError::Manifest`] if the edit can't be saved
    pub(crate) fn compact_all(
        &mut self,
        oldest_live: SeqNum,
    ) -> Result<CompactionOutcome, EngineError> {
        if self.sstables.is_empty() {
            return Ok(CompactionOutcome {
                cleanup_failures: Vec::new(),
            });
        }
        let file_number = self.manifest.take_file_number();
        // if this fails, self.sstables and the old files are left as they were
        let output = self.write_compacted(file_number, oldest_live)?;
        let edit = VersionEdit {
            deleted_files: self
                .sstables
                .iter()
                .map(|h| DeletedFile {
                    level: h.meta.level,
                    file_number: h.meta.file_number,
                })
                .collect(),
            new_files: output.iter().map(|h| h.meta.clone()).collect(),
            ..Default::default()
        };
        self.manifest.append(edit, self.seq)?;
        let old = mem::replace(&mut self.sstables, output.into_iter().collect());
        Ok(self.remove_files(old))
    }

    /// Writes every version the [`GarbageCollector`] keeps into new table `number`, then
    /// opens it with [`Engine::finish_table`]
    ///
    /// Returns `None` if nothing was kept. The builder is only created once the first
    /// record is kept, because an sstable can't be empty
    ///
    /// # Errors
    ///
    /// Same as [`Engine::compact_all`]
    fn write_compacted(
        &self,
        number: u64,
        oldest_live: SeqNum,
    ) -> Result<Option<SsTableHandle>, EngineError> {
        let mut gc = GarbageCollector::new(oldest_live);
        let mut builder: Option<SsTableBuilder> = None;
        for record in self.merged_sstables() {
            // a read error stops the whole compaction. carrying on would write a table
            // missing every record after the bad block
            let record = record?;
            if !gc.keep(&record) {
                continue;
            }
            let builder = match builder.as_mut() {
                Some(b) => b,
                None => builder.insert(SsTableBuilder::new(
                    &self.table_path(number),
                    BLOCK_SIZE_TARGET,
                )?),
            };
            builder.add(&record.key, &record.entry)?;
        }
        match builder {
            None => Ok(None),
            Some(b) => self.finish_table(b, number).map(Some),
        }
    }

    /// Same as [`Engine::merged_entries`] without the memtable, since compaction only
    /// rewrites tables
    fn merged_sstables(&self) -> MergeIterator {
        MergeIterator::new(self.table_sources())
    }

    /// Deletes the file behind each of `old`, and lists the ones that couldn't be deleted
    fn remove_files(&self, old: Vec<SsTableHandle>) -> CompactionOutcome {
        let paths = old.iter().map(|h| self.table_path(h.meta.file_number));
        CompactionOutcome {
            cleanup_failures: delete_all(paths),
        }
    }
}

/// Deletes every file in `paths`, and lists the ones that couldn't be deleted with the error
/// from each
fn delete_all(paths: impl IntoIterator<Item = PathBuf>) -> Vec<(PathBuf, io::Error)> {
    paths
        .into_iter()
        .filter_map(|path| fs::remove_file(&path).err().map(|e| (path, e)))
        .collect()
}

/// Syncs the folder `dir` itself, so a file just created or renamed in it survives a crash
///
/// Syncing a file only saves its contents. The folder holds the name that points at it, so
/// it needs its own sync
fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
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
        // keep any version newer than the watermark,
        // as readers above it may need them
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
        // propagate that into the new table
        !matches!(record.entry, Entry::Tombstone)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::{rec, val};
    use std::io::ErrorKind;
    use tempfile::{TempDir, tempdir};

    /// A `(key, value)` pair the way a scan hands it out
    fn kv(key: &[u8], value: &[u8]) -> (Vec<u8>, Vec<u8>) {
        (key.to_vec(), value.to_vec())
    }

    /// Key `i`, zero padded so the keys sort in number order
    fn key(i: u32) -> Vec<u8> {
        format!("key{i:04}").into_bytes()
    }

    /// An engine on a new temp folder. Keep the [`TempDir`] alive, dropping it deletes the
    /// folder
    ///
    /// The manifest takes file number 1, so the first table is `000002.sst`
    fn open_engine() -> (TempDir, Engine) {
        let dir = tempdir().unwrap();
        let (eng, _) = Engine::open(dir.path()).unwrap();
        (dir, eng)
    }

    /// Opens the engine in `dir` again, the way a restart would
    fn reopen(dir: &TempDir) -> (Engine, OpenOutcome) {
        Engine::open(dir.path()).unwrap()
    }

    /// Where table `file_number` lives in `dir`
    fn table(dir: &TempDir, file_number: u64) -> PathBuf {
        dir.path().join(table_name(file_number))
    }

    /// The file numbers of the engine's tables, oldest first
    fn table_numbers(eng: &Engine) -> Vec<u64> {
        eng.sstables.iter().map(|h| h.meta.file_number).collect()
    }

    /// The names of every file in `dir`, sorted
    fn names_in(dir: &TempDir) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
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
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"apple".to_vec(), b"green".to_vec());

        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
        assert_eq!(eng.get_at(b"apple", 1).unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn get_follows_put_flush_remove_put_sequence() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));

        eng.remove(b"apple");
        assert_eq!(eng.get(b"apple").unwrap(), None);
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), None);

        eng.put(b"apple".to_vec(), b"green".to_vec());
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn get_missing_key_returns_none() {
        let (_dir, mut eng) = open_engine();
        assert_eq!(eng.get(b"ghost").unwrap(), None);

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        assert_eq!(eng.get(b"ghost").unwrap(), None);
    }

    #[test]
    fn missing_key_across_several_tables_returns_none() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"cherry".to_vec(), b"pink".to_vec());
        eng.flush().unwrap();

        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.remove(b"mango");
        eng.flush().unwrap();

        eng.put(b"lemon".to_vec(), b"yellow".to_vec());

        for key in [b"".as_slice(), b"aa", b"blueberry", b"kiwi", b"zzz"] {
            assert_eq!(eng.get(key).unwrap(), None, "key {key:?} should be absent");
        }
    }

    #[test]
    fn newest_sstable_wins_across_value_tombstone_value() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();

        eng.remove(b"apple");
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), None);

        eng.put(b"apple".to_vec(), b"green".to_vec());
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn tombstone_does_not_affect_other_keys() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();

        eng.remove(b"apple");
        eng.put(b"cherry".to_vec(), b"pink".to_vec());
        eng.flush().unwrap();

        assert_eq!(eng.get(b"apple").unwrap(), None);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.get(b"cherry").unwrap(), Some(b"pink".to_vec()));
    }

    #[test]
    fn untouched_key_in_oldest_table_is_found() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();

        eng.remove(b"apple");
        eng.put(b"cherry".to_vec(), b"pink".to_vec());
        eng.flush().unwrap();

        eng.put(b"apple".to_vec(), b"green".to_vec());
        eng.put(b"kiwi".to_vec(), b"green".to_vec());
        eng.flush().unwrap();

        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.get(b"cherry").unwrap(), Some(b"pink".to_vec()));
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn empty_value_is_not_a_delete() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), vec![]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));
    }

    #[test]
    fn empty_and_arbitrary_byte_values_keep_newest_write() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();

        eng.put(b"apple".to_vec(), vec![]);
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));

        eng.put(b"apple".to_vec(), vec![0x00, 0xff, 0x80]);
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![0x00, 0xff, 0x80]));

        eng.put(b"apple".to_vec(), vec![]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));
    }

    #[test]
    fn get_reports_a_corrupt_table_as_an_error() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();
        corrupt_last_data_block(&table(&dir, 2));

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
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.put(b"pear".to_vec(), b"green".to_vec());
        eng.flush().unwrap();

        eng.remove(b"apple");
        eng.put(b"cherry".to_vec(), b"pink".to_vec());
        eng.flush().unwrap();

        eng.put(b"banana".to_vec(), b"blue".to_vec());
        // memtable { banana@6 -> blue }
        // table 3  { apple@4 -> tombstone, cherry@5 -> pink }
        // table 2  { apple@1 -> red, banana@2 -> yellow, pear@3 -> green }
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
        let (_dir, eng) = open_engine();
        assert!(scan_at(&eng, 0).is_empty());
        assert!(eng.scan().next().is_none());
    }

    #[test]
    fn scan_reports_a_corrupt_table_once_then_stops() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        corrupt_last_data_block(&table(&dir, 2));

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
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()); // seq 1
        eng.put(b"banana".to_vec(), b"yellow".to_vec()); // seq 2
        eng.flush().unwrap();

        eng.remove(b"apple"); // seq 3
        eng.put(b"cherry".to_vec(), b"pink".to_vec()); // seq 4
        eng.flush().unwrap();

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
    fn flushes_get_increasing_file_numbers_in_the_data_folder() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();

        assert_eq!(table_numbers(&eng), [2, 3]);
        assert_eq!(
            names_in(&dir),
            ["000002.sst", "000003.sst", "CURRENT", "MANIFEST-000001"]
        );
        // what the manifest holds for each table matches the file on disk
        for handle in &eng.sstables {
            let path = table(&dir, handle.meta.file_number);
            assert_eq!(fs::metadata(path).unwrap().len(), handle.meta.file_size);
        }
        assert_eq!(
            eng.manifest.files(),
            [eng.sstables[0].meta.clone(), eng.sstables[1].meta.clone()]
        );
    }

    #[test]
    fn empty_flush_writes_no_file_and_takes_no_number() {
        let (dir, mut eng) = open_engine();

        eng.flush().unwrap();
        assert!(eng.sstables.is_empty());
        assert_eq!(names_in(&dir), ["CURRENT", "MANIFEST-000001"]);

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();

        // the memtable was emptied by the flush above
        eng.flush().unwrap();
        assert_eq!(table_numbers(&eng), [2]);
        assert_eq!(names_in(&dir), ["000002.sst", "CURRENT", "MANIFEST-000001"]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn failed_flush_keeps_memtable_and_the_retry_takes_a_fresh_number() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();

        eng.remove(b"apple");
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        // the next flush takes number 3, and something is already there
        fs::write(table(&dir, 3), b"taken").unwrap();
        let err = eng.flush().unwrap_err();
        assert!(
            matches!(&err, EngineError::Build(SsTableBuilderError::Io(e))
                if e.kind() == ErrorKind::AlreadyExists),
            "got {err:?}"
        );

        assert_eq!(table_numbers(&eng), [2]);
        assert_eq!(eng.manifest.files().len(), 1);
        assert_eq!(eng.get(b"apple").unwrap(), None);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(fs::read(table(&dir, 3)).unwrap(), b"taken");

        // the retry doesn't collide, since 3 is used up
        eng.flush().unwrap();
        assert_eq!(table_numbers(&eng), [2, 4]);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn compact_all_single_table_keeps_all_live_entries() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();
        let outcome = eng.compact_all(2).unwrap();

        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [3]);
        assert!(!table(&dir, 2).exists());
        assert_eq!(
            read_table(&table(&dir, 3)),
            vec![
                rec(b"apple", 1, val(b"red")),
                rec(b"banana", 2, val(b"yellow")),
            ]
        );
    }

    #[test]
    fn compact_all_keeps_versions_above_and_newest_below_oldest_live() {
        let (dir, mut eng) = open_engine();

        // apple@3 -> red, apple@7 -> green, and apple@9 -> tombstone, each in its own table.
        // the foo writes are only there to move the seq forward
        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();

        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.put(b"apple".to_vec(), b"green".to_vec());
        eng.flush().unwrap();

        eng.put(b"foo".to_vec(), b"bar".to_vec());
        eng.remove(b"apple");
        eng.flush().unwrap();

        // tables 2, 3 and 4, so the compacted one is 5
        let outcome = eng.compact_all(8).unwrap();

        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [5]);
        assert_eq!(
            read_table(&table(&dir, 5)),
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
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()); // seq 1
        eng.put(b"banana".to_vec(), b"yellow".to_vec()); // seq 2
        eng.put(b"pear".to_vec(), b"green".to_vec()); // seq 3
        eng.flush().unwrap();

        eng.remove(b"apple"); // seq 4
        eng.put(b"cherry".to_vec(), b"pink".to_vec()); // seq 5
        eng.flush().unwrap();

        eng.put(b"banana".to_vec(), b"blue".to_vec()); // seq 6, stays in the memtable

        // every table record is at or below 5. apple's newest one is a tombstone, so apple
        // is dropped completely
        let outcome = eng.compact_all(5).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [4]);
        assert!(!table(&dir, 2).exists());
        assert!(!table(&dir, 3).exists());

        assert_eq!(
            read_table(&table(&dir, 4)),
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
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"v1".to_vec()); // seq 1
        eng.flush().unwrap();

        eng.put(b"apple".to_vec(), b"v2".to_vec()); // seq 2
        eng.remove(b"apple"); // seq 3
        eng.flush().unwrap();

        let outcome = eng.compact_all(1).unwrap();
        assert!(outcome.cleanup_failures.is_empty());

        assert_eq!(eng.get_at(b"apple", 1).unwrap(), Some(b"v1".to_vec()));
        assert_eq!(eng.get_at(b"apple", 2).unwrap(), Some(b"v2".to_vec()));
        assert_eq!(eng.get_at(b"apple", 3).unwrap(), None);
    }

    #[test]
    fn compact_all_with_no_tables_writes_nothing() {
        let (dir, mut eng) = open_engine();

        let outcome = eng.compact_all(0).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert!(eng.sstables.is_empty());
        assert_eq!(names_in(&dir), ["CURRENT", "MANIFEST-000001"]);
    }

    #[test]
    fn compact_all_that_drops_everything_leaves_no_tables() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.remove(b"apple");
        eng.flush().unwrap();

        let outcome = eng.compact_all(2).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert!(eng.sstables.is_empty());
        assert!(eng.manifest.files().is_empty());
        // table 2 is gone, and number 3 was taken but no file was written for it
        assert_eq!(names_in(&dir), ["CURRENT", "MANIFEST-000001"]);
        assert_eq!(eng.get(b"apple").unwrap(), None);
    }

    #[test]
    fn compact_all_reports_old_files_it_could_not_delete() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        // the reader keeps its file open, so the table is still readable after this.
        // only the delete at the end of compaction fails
        fs::remove_file(table(&dir, 2)).unwrap();

        let outcome = eng.compact_all(1).unwrap();
        assert_eq!(outcome.cleanup_failures.len(), 1);
        let (path, err) = &outcome.cleanup_failures[0];
        assert_eq!(path, &table(&dir, 2));
        assert_eq!(err.kind(), ErrorKind::NotFound);

        assert_eq!(table_numbers(&eng), [3]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn failed_compaction_keeps_old_tables_and_the_retry_takes_a_fresh_number() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        // the compaction takes number 3, and something is already there
        fs::write(table(&dir, 3), b"taken").unwrap();

        let err = eng.compact_all(1).unwrap_err();
        assert!(
            matches!(&err, EngineError::Build(SsTableBuilderError::Io(e))
                if e.kind() == ErrorKind::AlreadyExists),
            "got {err:?}"
        );

        assert_eq!(fs::read(table(&dir, 3)).unwrap(), b"taken");
        assert!(table(&dir, 2).exists());
        assert_eq!(table_numbers(&eng), [2]);
        assert_eq!(eng.manifest.files().len(), 1);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));

        eng.compact_all(1).unwrap();
        assert_eq!(table_numbers(&eng), [4]);
        assert!(!table(&dir, 2).exists());
    }

    #[test]
    fn a_flush_whose_edit_cant_be_saved_keeps_the_memtable() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.manifest.break_log();

        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        let err = eng.flush().unwrap_err();
        assert!(
            matches!(err, EngineError::Manifest(ManifestError::Io(_))),
            "got {err:?}"
        );
        assert_eq!(table_numbers(&eng), [2]);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        // table 3 was written and synced, but nothing names it
        assert!(table(&dir, 3).exists());

        // the retry takes 4 and the manifest's new file takes 5
        eng.flush().unwrap();
        assert_eq!(table_numbers(&eng), [2, 4]);
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert_eq!(table_numbers(&eng), [2, 4]);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(
            names_in(&dir),
            ["000002.sst", "000004.sst", "CURRENT", "MANIFEST-000006"]
        );
    }

    #[test]
    fn a_compaction_whose_edit_cant_be_saved_keeps_the_old_tables() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();
        eng.manifest.break_log();

        let err = eng.compact_all(2).unwrap_err();
        assert!(
            matches!(err, EngineError::Manifest(ManifestError::Io(_))),
            "got {err:?}"
        );
        assert_eq!(table_numbers(&eng), [2, 3]);
        assert!(table(&dir, 2).exists());
        assert!(table(&dir, 3).exists());
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        drop(eng);

        // the compacted table 4 was never saved, so the next open deletes it
        let (eng, _) = reopen(&dir);
        assert_eq!(table_numbers(&eng), [2, 3]);
        assert_eq!(
            names_in(&dir),
            ["000002.sst", "000003.sst", "CURRENT", "MANIFEST-000005"]
        );
    }

    #[test]
    fn compact_all_with_a_corrupt_table_keeps_old_tables() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();
        corrupt_last_data_block(&table(&dir, 2));

        let err = eng.compact_all(2).unwrap_err();
        assert!(
            matches!(err, EngineError::Read(SsTableReaderError::Block(_))),
            "got {err:?}"
        );

        assert!(table(&dir, 2).exists());
        assert!(table(&dir, 3).exists());
        assert_eq!(table_numbers(&eng), [2, 3]);
        assert_eq!(eng.manifest.files().len(), 2);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn many_keys_across_blocks_survive_flush_and_compaction() {
        let (dir, mut eng) = open_engine();

        // each record is about 28 bytes, so 1000 of them fill several 4096 byte blocks
        for i in 0..1000 {
            eng.put(key(i), format!("v{i}").into_bytes());
        }
        eng.flush().unwrap();
        for i in (0..1000).step_by(2) {
            eng.remove(&key(i));
        }
        eng.flush().unwrap();

        let expected: Vec<_> = (1..1000)
            .step_by(2)
            .map(|i| (key(i), format!("v{i}").into_bytes()))
            .collect();
        assert_eq!(scan_at(&eng, eng.seq), expected);

        eng.compact_all(eng.seq).unwrap();
        assert_eq!(read_table(&table(&dir, 4)).len(), 500);
        assert_eq!(scan_at(&eng, eng.seq), expected);
        for i in 0..1000 {
            let want = (i % 2 == 1).then(|| format!("v{i}").into_bytes());
            assert_eq!(eng.get(&key(i)).unwrap(), want, "key {i}");
        }
    }

    // reopening

    #[test]
    fn reopen_reads_flushed_data_and_resumes_the_seq() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()); // seq 1
        eng.flush().unwrap();
        eng.put(b"apple".to_vec(), b"green".to_vec()); // seq 2
        eng.put(b"banana".to_vec(), b"yellow".to_vec()); // seq 3
        eng.flush().unwrap();
        drop(eng);

        let (mut eng, outcome) = reopen(&dir);
        assert_eq!(outcome.torn_manifest_tail, None);
        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [2, 3]);
        assert_eq!(eng.seq, 3);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
        assert_eq!(eng.get_at(b"apple", 1).unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));

        // a new write lands above everything on disk
        eng.put(b"apple".to_vec(), b"blue".to_vec());
        assert_eq!(eng.seq, 4);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"blue".to_vec()));
        assert_eq!(eng.get_at(b"apple", 3).unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn reopen_after_a_compaction_sees_only_the_compacted_table() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.remove(b"apple");
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();
        eng.compact_all(3).unwrap();
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert_eq!(table_numbers(&eng), [4]);
        assert_eq!(eng.get(b"apple").unwrap(), None);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        // the old manifest was replaced by 5 and deleted
        assert_eq!(names_in(&dir), ["000004.sst", "CURRENT", "MANIFEST-000005"]);
    }

    #[test]
    fn writes_that_were_never_flushed_are_lost_on_reopen() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        drop(eng);

        // there's no WAL yet, so only flushed data comes back
        let (eng, _) = reopen(&dir);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), None);
        assert_eq!(eng.seq, 1);
    }

    #[test]
    fn reopen_deletes_leftover_files_and_keeps_everything_else() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        drop(eng);
        // a table whose edit never landed, a temp file from a crash, and a file that isn't ours
        fs::write(table(&dir, 9), b"orphan").unwrap();
        fs::write(dir.path().join("CURRENT.tmp"), b"MANIFEST-000007\n").unwrap();
        fs::write(dir.path().join("notes.txt"), b"hello").unwrap();

        let (eng, outcome) = reopen(&dir);
        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [2]);
        // the new manifest skipped past 9
        assert_eq!(
            names_in(&dir),
            ["000002.sst", "CURRENT", "MANIFEST-000010", "notes.txt"]
        );
    }

    #[test]
    fn reopen_reports_leftovers_it_could_not_delete() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        drop(eng);
        // a folder can't be deleted with remove_file
        fs::create_dir(table(&dir, 9)).unwrap();

        let (eng, outcome) = reopen(&dir);
        assert_eq!(outcome.cleanup_failures.len(), 1);
        assert_eq!(outcome.cleanup_failures[0].0, table(&dir, 9));
        assert_eq!(table_numbers(&eng), [2]);
        assert_eq!(
            names_in(&dir),
            ["000002.sst", "000009.sst", "CURRENT", "MANIFEST-000010"]
        );
    }

    #[test]
    fn a_torn_manifest_tail_is_reported_and_its_table_cleaned_up() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();
        drop(eng);
        // cut the last edit short, as if the crash hit while table 3's edit was being written
        let manifest = dir.path().join("MANIFEST-000001");
        let len = fs::metadata(&manifest).unwrap().len();
        fs::OpenOptions::new()
            .write(true)
            .open(&manifest)
            .unwrap()
            .set_len(len - 3)
            .unwrap();

        let (eng, outcome) = reopen(&dir);
        assert!(outcome.torn_manifest_tail.is_some());
        assert_eq!(table_numbers(&eng), [2]);
        assert_eq!(eng.seq, 1);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), None);
        // table 3 was never committed, so it's a leftover now
        assert!(!table(&dir, 3).exists());
    }

    #[test]
    fn a_missing_table_fails_open_and_deletes_nothing() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec());
        eng.flush().unwrap();
        drop(eng);
        fs::remove_file(table(&dir, 2)).unwrap();
        let before = names_in(&dir);

        let result = Engine::open(dir.path());
        assert!(
            matches!(result, Err(EngineError::MissingTable { file_number: 2 })),
            "got {:?}",
            result.as_ref().err()
        );
        // manifest 1 and table 3 are still there. only the new manifest was added
        let mut expected = before;
        expected.push("MANIFEST-000004".to_string());
        expected.sort();
        assert_eq!(names_in(&dir), expected);
    }

    #[test]
    fn a_table_of_the_wrong_size_fails_open() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        let size = eng.sstables[0].meta.file_size;
        drop(eng);
        let mut bytes = fs::read(table(&dir, 2)).unwrap();
        bytes.push(0);
        fs::write(table(&dir, 2), bytes).unwrap();

        let result = Engine::open(dir.path());
        assert!(
            matches!(
                result,
                Err(EngineError::WrongTableSize { file_number: 2, expected, got })
                    if expected == size && got == size + 1
            ),
            "got {:?}",
            result.as_ref().err()
        );
    }

    #[test]
    fn a_corrupt_live_table_fails_open() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec());
        eng.flush().unwrap();
        drop(eng);
        // the last byte is part of the footer's magic, and the size stays the same
        let mut bytes = fs::read(table(&dir, 2)).unwrap();
        *bytes.last_mut().unwrap() ^= 0xff;
        fs::write(table(&dir, 2), bytes).unwrap();

        let result = Engine::open(dir.path());
        assert!(
            matches!(
                result,
                Err(EngineError::Read(SsTableReaderError::Format(_)))
            ),
            "got {:?}",
            result.as_ref().err()
        );
        assert!(table(&dir, 2).exists());
    }

    #[test]
    fn a_manifest_problem_fails_open() {
        let dir = tempdir().unwrap();
        // a table with no CURRENT
        fs::write(table(&dir, 2), b"").unwrap();

        let result = Engine::open(dir.path());
        assert!(matches!(
            result,
            Err(EngineError::Manifest(ManifestError::MissingCurrent))
        ));
    }
}
