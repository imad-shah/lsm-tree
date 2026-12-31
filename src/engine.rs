//! The core storage engine. It owns one `data/` folder, and holds the [`MemTable`], the SSTables,
//! and the [`Manifest`], which says which SSTables are live, and the sequence counter.
//! Every read and write runs through it
//!
//! Every write is a [`WriteBatch`]. Its ops take the next sequence numbers in order (the
//! first write ever gets `1`), and each goes into the memtable as a new version. A reader at
//! an older sequence number still sees the versions that existed back then (MVCC)
//!
//! Before a batch touches the memtable, [`Wal::append`] writes it to the write-ahead log
//! (WAL) and syncs it. Now, if the memtable is lost in a crash/restart, its batches are still
//! in the WAL. The first WAL is made on the first write, and its number goes into the manifest as
//! `log_number`. Recovery replays every WAL with a number at or above `log_number`
//!
//! If a WAL write or sync fails, the engine stops taking changes until it's reopened. The
//! disk just failed, so nothing more is written to it. Reopening rebuilds everything from
//! what's really on disk
//!
//! [`Engine::flush`] writes the memtable out as a new SSTable, syncs it and the data folder,
//! and opens it again. Then it moves new writes to a fresh WAL, and saves the table and the
//! new `log_number` with [`Manifest::append`] as one edit. That append is the commit point.
//! Once it's done, the table joins level 0 in [`Levels`] as the newest one, and the memtable can
//! be cleared. The older WALs are deleted last, since the table now holds everything they had
//!
//! Anything that fails before the commit point leaves the tables and the memtable as they
//! were, and the new table is deleted. If the append itself fails, the table stays, since the edit
//! might be on disk. The next open deletes it if it isn't. A retry takes a fresh file number, so it
//! never runs into that file. If the WAL was already switched, `log_number` would still point at the
//! old one, so recovery replays both.
//!
//! [`Engine::open`] works the same whether the folder is new, or left over from a clean exit
//! or a crash. It opens every table the manifest lists, picks the seq counter up where the
//! manifest left it, replays the WALs into the memtable, and deletes the leftovers.
//!
//! Replay also checks that no seqs are skipped between batches. A gap means a WAL is missing
//! or damaged, so the open fails and nothing gets deleted
//!
//! This can't catch a missing newest WAL, since there's no later batch to show the gap
//!
//! Example: a flush wrote table 5 and switched to WAL 6,
//! then a crash hit before its edit was saved. The manifest still says `log_number` 4.
//! The next open finds:
//!
//! ```text
//! data folder              what open does
//! 000003.sst               live, opened
//! 000004.wal               >= log_number, replayed
//! 000005.sst               no edit names it, deleted
//! 000006.wal               above log_number, replayed
//! CURRENT                  names the manifest open just started
//! MANIFEST-000001          the old manifest, deleted once its edits are replayed
//! MANIFEST-000007          the new manifest, kept
//! any_other_file.txt       not the engine's, ignored
//! ```
//!
//! The writes that went into table 5 come back from WAL 4, so nothing is lost
//!
//! Reads come in two shapes:
//!
//! - [`Engine::get_at`] checks the memtable, then [`Levels`] from newest to oldest, and
//!   stops at the first version with `seq <= read_seq`. Newer sources always hold newer
//!   seqs, so the first hit is the answer
//! - [`Engine::scan_at`] merges the memtable and every table with [`MergeIterator`],
//!   then [`Visible`] filters that down to what a reader at `read_seq` sees
//!
//! Every table shares one [`BlockCache`], so a lookup only goes to disk for a data block that
//! wasn't used recently. Scans and compactions use the blocks that are in it, but don't add
//! any. Otherwise one big scan would push out the blocks that lookups keep using
//!
//! [`Engine::compact`] merges a few chosen tables into new ones in one level, and drops the
//! versions no reader can reach anymore. [`Engine::compact_all`] does that with every table
//!
//! After a flush, [`Engine::compact_if_needed`] keeps compacting what the [`Picker`] chooses until
//! every level is below its limit. If that fails, the flush still counts and the next one tries
//! again. These compactions use the current seq as `oldest_live`, so they drop every older version
//!
//! `oldest_live` is the oldest snapshot still in use, so every reader is at or above it (a
//! watermark). For each user key, from newest to oldest:
//!
//! - versions above `oldest_live` are kept, since a snapshot above it might still read one
//! - the newest version at or below `oldest_live` is kept if it's a value. That's what
//!   every reader at the watermark or above sees, unless a newer version hides it
//! - if that version is a tombstone, it's only kept while a table deeper than the output level
//!   covers the key. It could be hiding an older value there
//! - everything older than that is dropped, since no reader can reach it
//!
//! Example: with `oldest_live = 7`, and no deeper tables:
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
//! it was a tombstone with nothing deeper to hide, so it isn't needed anymore. We still mark it,
//! because it should shadow all older versions of banana
//!
//! Compaction commits the same way a flush does. The new tables are written and synced first.
//! Then [`Manifest::append`] saves one edit that swaps the old tables for the new ones, and the
//! old files are deleted after that

use crate::disk;
use crate::entry::Entry;
use crate::keys::{InternalKey, SeqNum};
use crate::log::reader::{LogReader, LogReaderError};
use crate::memtable::MemTable;
use crate::merge::{MergeIterator, Source};
use crate::record::Record;
use crate::sstable::{
    BlockCache, NUM_SHARDS, SsTableBuilder, SsTableBuilderError, SsTableIter, SsTableReader,
    SsTableReaderError,
};
use crate::visible::Visible;
use crate::write_batch::{WriteBatch, WriteBatchDecodeError};
use filenames::{FileKind, table_name, wal_name};
use levels::{Levels, LevelsError, NUM_LEVELS};
use manifest::{Manifest, ManifestError, ManifestOpen};
use picker::{LEVEL_1_SIZE_TARGET, Picker};
use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use version_edit::{DeletedFile, FileMeta, VersionEdit};
use wal::{Wal, WalError};

#[cfg(test)]
mod compaction_tests;
#[cfg(test)]
mod crash_tests;
mod filenames;
mod levels;
mod manifest;
#[cfg(test)]
mod model_tests;
mod picker;
mod version_edit;
mod wal;

/// Data block size target for every table the engine writes, see [`SsTableBuilder::new`]
const BLOCK_SIZE_TARGET: usize = 4096;
/// How big the memtable can get before the next write flushes it
const MEMTABLE_SIZE_LIMIT: usize = 64 * 1024 * 1024;
/// How big a compacted table can get before the next user key starts a new one
const TABLE_SIZE_TARGET: u64 = 64 * 1024 * 1024;
/// How many bytes of data blocks to keep in memory, shared by every table
const BLOCK_CACHE_SIZE_LIMIT: usize = 32 * 1024 * 1024;

/// The storage engine
pub(crate) struct Engine {
    /// Takes every write until the next flush
    memtable: MemTable,
    /// Flushed and compacted tables, grouped by level
    sstables: Levels,
    /// The last sequence number handed out. `0` means nothing has been written yet
    seq: SeqNum,
    /// The data folder, which holds every table and the manifest
    dir: PathBuf,
    /// Saves which tables are live, and hands out file numbers
    manifest: Manifest,
    /// Write-Ahead Log. `None` until the first write after an open
    wal: Option<Wal>,
    /// Why the engine stopped taking writes, once a WAL write or sync fails. `None` while it
    /// runs normally
    stopped: Option<io::ErrorKind>,
    /// Size limit of [`MemTable`] before it gets flushed
    memtable_limit: usize,
    /// Size a compacted table is cut at, see [`Engine::compact`]
    table_size_target: u64,
    /// Recently used data blocks from every table. Each open table holds a clone of this
    /// [`Arc`], so they all use the same cache
    block_cache: Arc<BlockCache>,
    /// Chooses what to compact after a flush
    picker: Picker,
    /// Whether a flush compacts afterwards. Only tests turn it off.
    auto_compact: bool,
    /// See [`Engine::compaction_error`]
    compaction_error: Option<EngineError>,
}

/// One table the engine reads from
///
/// The reader sits behind an [`Arc`], a pointer that can be shared by several owners.
/// Cloning it only bumps a counter, and the reader is freed once the last clone is
/// dropped. Each scan gives its [`SsTableIter`] its own clone, since a merge [`Source`]
/// has to own what it reads
///
/// That also makes the whole handle cheap to clone. A compaction builds its new [`Levels`] out
/// of clones, so the engine still has the old ones if something fails
#[derive(Clone)]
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
    /// The live tables don't fit into levels, like when two tables in level 1 overlap
    Levels(LevelsError),
    /// A live table's size couldn't be checked, or the data folder couldn't be synced
    Io(io::Error),
    /// A WAL couldn't be created, written, or synced
    Wal(WalError),
    /// The batch would push the sequence number past the maximum
    SequenceOverflow,
    /// An earlier WAL write failed, so the engine refuses changes until it's reopened
    Stopped {
        /// What the failed write ran into, like `StorageFull`
        cause: io::ErrorKind,
    },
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
    /// The WAL at the manifest's `log_number` isn't in the data folder
    MissingWal {
        /// Which WAL
        file_number: u64,
    },
    /// A WAL being replayed couldn't be read, or is damaged somewhere other than its last
    /// record
    WalRead {
        /// Which WAL
        file_number: u64,
        /// What the log reader found
        source: LogReaderError,
    },
    /// A batch doesn't start right after the one before it, so writes are missing
    WalGap {
        /// The WAL holding the batch after the gap
        file_number: u64,
        /// The last seq before the gap
        after: SeqNum,
        /// The seq the batch starts at
        got: SeqNum,
    },
    /// A WAL record passed its checksum but isn't a valid batch
    WalDecode {
        /// Which WAL
        file_number: u64,
        /// Why the batch didn't decode
        source: WriteBatchDecodeError,
    },
}

impl From<WalError> for EngineError {
    fn from(value: WalError) -> Self {
        Self::Wal(value)
    }
}

impl From<LevelsError> for EngineError {
    fn from(value: LevelsError) -> Self {
        Self::Levels(value)
    }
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
/// None of these stop the engine from opening
#[derive(Debug)]
pub(crate) struct OpenOutcome {
    /// Where the old manifest's last edit was cut off by a crash, if it was. See
    /// [`ManifestOpen::torn_tail`]
    torn_manifest_tail: Option<u64>,
    /// Every replayed WAL whose last batch was cut off, oldest first
    ///
    /// The same WAL shows up on every open until a flush deletes it
    torn_wals: Vec<TornWal>,
    /// Leftover files that couldn't be deleted, each with the error from deleting it
    cleanup_failures: Vec<(PathBuf, io::Error)>,
}

/// A WAL whose last batch was cut off by a crash and dropped. The write never returned `Ok`,
/// so no caller was told it was saved
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TornWal {
    /// Which WAL
    file_number: u64,
    /// Where the cut batch starts in the file
    offset: u64,
}

/// What [`Engine::compact`] reports once the new tables are in place
///
/// Failing to delete an old file doesn't undo the compaction, since the engine already
/// reads from the new table. So those failures are reported here instead of as an error
#[derive(Debug, Default)]
pub(crate) struct CompactionOutcome {
    /// Old files that couldn't be deleted, each with the error from deleting it
    cleanup_failures: Vec<(PathBuf, io::Error)>,
}

/// What [`Engine::flush`] reports once the new table is in place
///
/// The table is already committed if the caller gets this outcome. A cleanup failure is safe
/// to retry on the next open
#[derive(Debug, Default)]
pub(crate) struct FlushOutcome {
    /// Old WALs, and old tables from the compactions after the flush, that couldn't be deleted.
    /// Each has the error from deleting it.
    cleanup_failures: Vec<(PathBuf, io::Error)>,
}

impl Engine {
    /// Opens the engine on the data folder `dir`, and creates the folder if it's missing
    ///
    /// Every table the manifest lists is opened, after checking its size against what the
    /// manifest saved. The seq counter picks up at the manifest's last seq, so a new write
    /// lands above everything on disk
    ///
    /// Next, every WAL from the manifest's `log_number` up is replayed into the memtable,
    /// oldest first, with [`Engine::replay_wal`]. The seq counter moves up past every replayed
    /// batch. With no `log_number` nothing was ever written, so there's nothing to replay. A WAL
    /// whose last batch was cut off is listed in [`OpenOutcome::torn_wals`]
    ///
    /// Then the leftovers are deleted: tables the manifest doesn't list, WALs below
    /// `log_number`, and every manifest older than the new one. Files the engine didn't name
    /// are left alone. Cleanup never stops the open. A file that can't be deleted, or a folder
    /// that can't be listed, ends up in [`OpenOutcome::cleanup_failures`] instead
    ///
    /// # Errors
    ///
    /// - [`EngineError::Manifest`] if the manifest can't be opened, see [`Manifest::open`]
    /// - [`EngineError::MissingTable`] if a live table isn't in the folder
    /// - [`EngineError::WrongTableSize`] if a live table isn't the size the manifest saved
    /// - [`EngineError::Io`] if a live table's size can't be checked, or the WALs can't be
    ///   listed or synced
    /// - [`EngineError::Read`] if a live table can't be opened
    /// - [`EngineError::Levels`] if the live tables don't fit into levels
    /// - [`EngineError::MissingWal`] if the WAL at `log_number` isn't in the folder
    /// - [`EngineError::WalRead`] or [`EngineError::WalDecode`] if a WAL can't be read or is
    ///   damaged
    /// - [`EngineError::WalGap`] if seqs are missing between two batches
    ///
    /// When a table or a WAL fails to open, nothing gets deleted
    pub(crate) fn open(dir: &Path) -> Result<(Self, OpenOutcome), EngineError> {
        let mut sstables = Vec::new();
        let ManifestOpen {
            manifest,
            torn_tail,
        } = Manifest::open(dir)?;
        let block_cache = Arc::new(BlockCache::new(BLOCK_CACHE_SIZE_LIMIT, NUM_SHARDS));
        for meta in manifest.files() {
            let handle = Engine::open_table(dir, meta.clone(), &block_cache)?;
            sstables.push(handle);
        }
        let sstables = Levels::from_tables(sstables)?;
        let path = dir.to_path_buf();
        let mut eng = Engine {
            dir: path,
            memtable: MemTable::new(),
            sstables,
            seq: manifest.last_seq(),
            manifest,
            wal: None,
            stopped: None,
            memtable_limit: MEMTABLE_SIZE_LIMIT,
            table_size_target: TABLE_SIZE_TARGET,
            block_cache,
            picker: Picker::new(LEVEL_1_SIZE_TARGET),
            auto_compact: true,
            compaction_error: None,
        };
        let mut torn_wals = Vec::new();
        let mut prev = None;
        if let Some(log_number) = eng.manifest.log_number() {
            let wal_numbers = eng.find_wals()?;
            let idx =
                wal_numbers
                    .binary_search(&log_number)
                    .map_err(|_| EngineError::MissingWal {
                        file_number: log_number,
                    })?;
            for &file_number in &wal_numbers[idx..] {
                if let Some(offset) = eng.replay_wal(file_number, &mut prev)? {
                    torn_wals.push(TornWal {
                        file_number,
                        offset,
                    });
                }
            }
        }

        let cleanup_failures = eng.cleanup_old_files();
        let outcome = OpenOutcome {
            torn_manifest_tail: torn_tail,
            torn_wals,
            cleanup_failures,
        };
        Ok((eng, outcome))
    }

    /// The file numbers of every WAL in the data folder, smallest first
    ///
    /// # Errors
    ///
    /// Returns the [`io::Error`] if the folder can't be listed
    fn find_wals(&self) -> io::Result<Vec<u64>> {
        let mut file_numbers = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let Some(kind) = entry?.file_name().to_str().and_then(filenames::parse) else {
                continue;
            };
            if let FileKind::Wal(n) = kind {
                file_numbers.push(n);
            }
        }
        file_numbers.sort_unstable();
        Ok(file_numbers)
    }

    /// Applies every batch from a specific WAL to the memtable, and moves the seq counter
    /// up to the last seq it saw
    ///
    /// A torn tail ends the replay, and its offset is returned. It's a batch a crash cut off,
    /// and its write never returned `Ok`, so dropping it loses nothing
    ///
    /// `prev` is the last seq of the batch replayed before this one, and carries over from one
    /// WAL to the next. It's `None` until the first batch
    ///
    /// # Errors
    ///
    /// - [`EngineError::Io`] if the file can't be synced
    /// - [`EngineError::WalRead`] if the file can't be opened, or a record before the end is
    ///   damaged
    /// - [`EngineError::WalDecode`] if a record isn't a valid batch
    /// - [`EngineError::WalGap`] if a batch doesn't start right after the one before it
    fn replay_wal(
        &mut self,
        file_number: u64,
        prev: &mut Option<SeqNum>,
    ) -> Result<Option<u64>, EngineError> {
        let wal_file = self.dir.join(wal_name(file_number));
        let reader = LogReader::open(&wal_file).map_err(|e| EngineError::WalRead {
            file_number,
            source: LogReaderError::Io(e),
        })?;
        // a batch can still be only in the os cache here. if a power loss dropped it later on,
        // the writes after it would look like they follow a gap
        disk::sync_file(&wal_file)?;
        for record in reader {
            let bytes = match record {
                Ok(bytes) => bytes,
                Err(LogReaderError::TornTail { offset }) => return Ok(Some(offset)),
                Err(source) => {
                    return Err(EngineError::WalRead {
                        file_number,
                        source,
                    });
                }
            };
            let (batch, start) =
                WriteBatch::decode(&bytes).map_err(|source| EngineError::WalDecode {
                    file_number,
                    source,
                })?;
            let before = start - 1;
            let gap = match *prev {
                Some(prev) => before != prev,
                // the first batch can start lower, since a compaction also saves the seq
                None => before > self.seq,
            };
            if gap {
                return Err(EngineError::WalGap {
                    file_number,
                    after: prev.unwrap_or(self.seq),
                    got: start,
                });
            }
            let last = self.apply_batch(batch, start);
            *prev = Some(last);
            self.seq = self.seq.max(last);
        }
        Ok(None)
    }

    /// Opens the table `meta` describes, once its size on disk matches `meta`
    ///
    /// The table keeps its data blocks in `block_cache`, under its file number
    ///
    /// # Errors
    ///
    /// - [`EngineError::MissingTable`] if the file isn't there
    /// - [`EngineError::Io`] if its size can't be checked for another reason
    /// - [`EngineError::WrongTableSize`] if the file isn't `meta.file_size` bytes
    /// - [`EngineError::Read`] if the table can't be opened
    fn open_table(
        dir: &Path,
        meta: FileMeta,
        block_cache: &Arc<BlockCache>,
    ) -> Result<SsTableHandle, EngineError> {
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
        let reader = Arc::new(SsTableReader::open(
            &path,
            meta.file_number,
            Arc::clone(block_cache),
        )?);
        Ok(SsTableHandle { meta, reader })
    }

    /// Deletes every leftover in the data folder, and lists what went wrong
    ///
    /// A leftover is a table that isn't live, a manifest older than the current one, a WAL
    /// below the manifest's log number, or `CURRENT.tmp`. A failure to list the folder is
    /// listed under the folder's own path
    fn cleanup_old_files(&self) -> Vec<(PathBuf, io::Error)> {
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

    /// Writes every op in `batch` as one unit, at the next sequence numbers in order
    ///
    /// The batch goes to the WAL first, and only reaches the memtable once that's synced.
    /// So `Ok` means the whole batch survives a crash, and an error means none of it is
    /// visible. An empty batch does nothing
    ///
    /// If the WAL write or sync fails, the engine stops. Every later write, flush, and
    /// compaction returns [`EngineError::Stopped`] until it's reopened. Reads keep working
    /// as normal during this state
    ///
    /// A memtable that has reached its size limit is flushed first. If that flush fails, the
    /// batch isn't written, and the next write tries the flush again. Old WALs the flush
    /// couldn't delete aren't reported here, since the next flush tries them again too
    ///
    /// The flush can also set off compactions, and the write waits for them. If one fails, the batch
    /// is still written, and [`Engine::compaction_error`] has the error
    ///
    /// Note: If we get an error from a WAL write, the batch may or may not have reached
    /// the disk. There is a case where all of its bytes can land even though the sync
    /// still fails, which would mean the batch will resurrect on the next open
    ///
    /// # Errors
    ///
    /// - [`EngineError::Stopped`] if an earlier WAL write failed
    /// - [`EngineError::SequenceOverflow`] if the batch doesn't fit below the maximum seq
    /// - [`EngineError::Wal`] if the WAL can't be created, written, or synced. A failed write
    ///   or sync also stops the engine
    /// - [`EngineError::Manifest`] if this is the first WAL and its number can't be saved
    /// - Any error from [`Engine::flush`], if the memtable was full
    pub(crate) fn write(&mut self, batch: WriteBatch) -> Result<(), EngineError> {
        self.check_running()?;
        if batch.is_empty() {
            return Ok(());
        }
        if self.memtable.size() >= self.memtable_limit {
            self.flush()?;
        }
        // ensure we have enough space in seq
        // to store this upcoming batch
        let end = self
            .seq
            .checked_add(batch.len() as u64)
            .ok_or(EngineError::SequenceOverflow)?;
        let start = self.seq + 1;

        // sync this batch to the wal
        let wal = self.active_wal()?;
        if let Err(e) = wal.append(&batch, start) {
            if let WalError::Io(io_err) = &e {
                self.stopped = Some(io_err.kind());
            }
            return Err(e.into());
        }

        // give each memtable entry a unique sequence number
        // assuming there are multiple records in the batch
        self.apply_batch(batch, start);
        self.seq = end;
        Ok(())
    }

    /// Puts every op in `batch` into the memtable, numbered from `start`,
    /// returns the last seq it used
    fn apply_batch(&mut self, batch: WriteBatch, start: SeqNum) -> SeqNum {
        debug_assert!(start > 0);
        let mut last = start;
        for (i, (key, entry)) in batch.into_entries().into_iter().enumerate() {
            let seq = start + i as u64;
            match entry {
                Entry::Value(bytes) => self.memtable.put(key, seq, bytes),
                Entry::Tombstone => self.memtable.remove(&key, seq),
            }
            last = seq;
        }
        last
    }

    /// The WAL that new batches go into
    ///
    /// The first WAL ever made has its number saved in the manifest before the engine keeps it.
    /// If that save fails, `self.wal` stays empty and the next write tries again
    ///
    /// # Errors
    ///
    /// - [`EngineError::Wal`] if a new WAL can't be created
    /// - [`EngineError::Manifest`] if the first WAL's number can't be saved
    fn active_wal(&mut self) -> Result<&mut Wal, EngineError> {
        if self.wal.is_none() {
            let wal = self.create_wal()?;

            // recovery replays every wal >= the manifest's log_number,
            // but if there isn't one yet, this wal becomes the first
            if self.manifest.log_number().is_none() {
                // saves an edit with the new log number to the manifest
                let edit = VersionEdit {
                    log_number: Some(wal.number()),
                    ..VersionEdit::default()
                };
                self.manifest.append(edit, self.seq)?;
            }
            self.wal = Some(wal);
        }
        Ok(self.wal.as_mut().expect("already set above"))
    }

    /// Refuses the call once a WAL write has failed. Reopening the engine clears it
    fn check_running(&self) -> Result<(), EngineError> {
        match self.stopped {
            Some(cause) => Err(EngineError::Stopped { cause }),
            None => Ok(()),
        }
    }

    /// Takes a fresh file number and creates a WAL with it
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::Wal`] if the WAL can't be created
    fn create_wal(&mut self) -> Result<Wal, EngineError> {
        let number = self.manifest.take_file_number()?;
        Ok(Wal::create(&self.dir, number)?)
    }

    /// Writes `value` for `key` as a new version at the next sequence number
    ///
    /// # Errors
    ///
    /// Same as [`Engine::write`]
    pub(crate) fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<(), EngineError> {
        let mut batch = WriteBatch::new();
        batch.put(key, value);
        self.write(batch)
    }

    /// Deletes `key` by writing a tombstone at the next sequence number
    ///
    /// The tombstone goes in even if `key` was never written, since it's cheaper than
    /// checking every table
    ///
    /// # Errors
    ///
    /// Same as [`Engine::write`]
    pub(crate) fn remove(&mut self, key: &[u8]) -> Result<(), EngineError> {
        let mut batch = WriteBatch::new();
        batch.remove(key.to_vec());
        self.write(batch)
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
    /// Note: a flush can compact older versions away, so a `read_seq` from before the last flush
    /// might not find its version anymore.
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

        // 2. not in the memtable, so ask the tables. a tombstone means the key was deleted, so
        // it's the same as not finding it
        let target = InternalKey {
            user_key: key.to_vec(),
            seq: read_seq,
        };
        match self.sstables.get(&target)? {
            Some(Entry::Value(v)) => Ok(Some(v)),
            Some(Entry::Tombstone) | None => Ok(None),
        }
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
    ///
    /// Note: an old `read_seq` has the same limit as in [`Engine::get_at`]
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
        let mut sources = table_sources(self.sstables.iter());
        sources.push(Box::new(records.into_iter().map(Ok)));
        MergeIterator::new(sources)
    }

    /// Writes the memtable to a new sstable, saves it in the manifest, then starts a fresh
    /// memtable
    ///
    /// [`Engine::finish_table`] finishes the file and opens it again. Then
    /// [`Engine::rotate_for_flush`] moves new writes to a fresh WAL, and [`Manifest::append`]
    /// saves the table and the new WAL's number as one edit. Only after that is the table
    /// added as the newest one and the memtable replaced. An empty memtable writes no file,
    /// takes no number, and leaves the engine as it was
    ///
    /// On any error the memtable is kept and the table isn't added. If it fails before the edit is
    /// saved, the table is deleted too. Every later write tries the flush again, so on a full disk
    /// the leftovers would pile up.
    ///
    /// If saving the edit fails, the table stays, since the edit might be on disk anyway. The WAL was
    /// already switched by then, so later writes go to the new one. The manifest still points at the
    /// old one, so recovery replays both
    ///
    /// The older WALs are deleted last, with [`Engine::cleanup_old_wals`]. Any that fail are
    /// listed in the returned [`FlushOutcome`]
    ///
    /// Then [`Engine::compact_if_needed`] runs, unless `auto_compact` is off. If it fails, the flush
    /// still returns `Ok`, since its table is already saved. The error is kept for
    /// [`Engine::compaction_error`], and the next flush tries again
    ///
    /// # Errors
    ///
    /// - [`EngineError::Stopped`] if an earlier WAL write failed
    /// - [`EngineError::Build`] if the file can't be created or written, including when a
    ///   file is already where the new table goes
    /// - [`EngineError::Io`] if the data folder can't be synced
    /// - [`EngineError::Read`] if the written file can't be opened again
    /// - [`EngineError::Wal`] if the new WAL can't be created
    /// - [`EngineError::Manifest`] if the edit can't be saved
    pub(crate) fn flush(&mut self) -> Result<FlushOutcome, EngineError> {
        self.check_running()?;
        if self.memtable.is_empty() {
            return Ok(FlushOutcome::default());
        }
        let file_number = self.manifest.take_file_number()?;
        let path = self.table_path(file_number);
        let builder = SsTableBuilder::new(&path, BLOCK_SIZE_TARGET)?;
        let (handle, new_log_number) = match self.write_memtable(builder, file_number) {
            Ok(written) => written,
            Err(e) => {
                // if a delete fails too, the next open tries again
                delete_all([path]);
                return Err(e);
            }
        };
        let edit = VersionEdit {
            new_files: vec![handle.meta.clone()],
            log_number: Some(new_log_number),
            ..Default::default()
        };
        self.manifest.append(edit, self.seq)?;
        self.sstables.push_flushed(handle);
        self.memtable = MemTable::new();
        let mut cleanup_failures = self.cleanup_old_wals(new_log_number);
        if self.auto_compact {
            match self.compact_if_needed() {
                Ok(outcome) => {
                    cleanup_failures.extend(outcome.cleanup_failures);
                    self.compaction_error = None;
                }
                Err(e) => self.compaction_error = Some(e),
            }
        }
        Ok(FlushOutcome { cleanup_failures })
    }

    /// Writes the memtable into `builder` as a level 0 table, then switches to a fresh WAL
    ///
    /// Returns the open table and the new WAL's number. If this fails, the caller has to delete the
    /// table's file.
    ///
    /// # Errors
    ///
    /// Same as [`Engine::finish_table`] and [`Engine::rotate_for_flush`], plus
    /// [`EngineError::Build`] if a record can't be written
    fn write_memtable(
        &mut self,
        mut builder: SsTableBuilder,
        file_number: u64,
    ) -> Result<(SsTableHandle, u64), EngineError> {
        for (key, entry) in self.memtable.iter() {
            builder.add(key, entry)?;
        }
        let handle = self.finish_table(builder, file_number, 0)?;
        let new_log_number = self.rotate_for_flush()?;
        Ok((handle, new_log_number))
    }

    /// Moves new writes to a fresh WAL and returns its number, which becomes the flush's
    /// `log_number`
    ///
    /// After a reopen there's no active WAL yet, so a new one is made instead. On an error
    /// the active WAL stays as it was
    ///
    /// # Errors
    ///
    /// Returns [`EngineError::Wal`] if the new WAL can't be created
    fn rotate_for_flush(&mut self) -> Result<u64, EngineError> {
        match self.wal.as_mut() {
            Some(wal) => wal.rotate(self.manifest.take_file_number()?)?,
            None => self.wal = Some(self.create_wal()?),
        }
        Ok(self.wal.as_ref().expect("already set above").number())
    }

    /// Deletes every WAL below `log_number`, and lists the ones that couldn't be deleted
    ///
    /// A failure to list the folder is listed under the folder's own path
    fn cleanup_old_wals(&self, log_number: u64) -> Vec<(PathBuf, io::Error)> {
        let numbers = match self.find_wals() {
            Ok(numbers) => numbers,
            Err(e) => return vec![(self.dir.clone(), e)],
        };
        let cutoff = numbers.partition_point(|&n| n < log_number);
        let paths = numbers[..cutoff]
            .iter()
            .map(|&n| self.dir.join(wal_name(n)));
        delete_all(paths)
    }

    /// Finishes the sstable that `builder` is writing as table `file_number`, then opens it for
    /// reading
    ///
    /// The data folder is synced in between, so the new file's name survives a crash too
    ///
    /// # Errors
    ///
    /// - [`EngineError::Build`] if the rest of the table can't be written or synced
    /// - [`EngineError::Io`] if the data folder can't be synced
    /// - [`EngineError::Read`] if the written file can't be opened
    fn finish_table(
        &self,
        builder: SsTableBuilder,
        file_number: u64,
        level: u8,
    ) -> Result<SsTableHandle, EngineError> {
        let meta = builder.finish()?;
        disk::sync_dir(&self.dir)?;
        Self::open_table(
            &self.dir,
            FileMeta::new(file_number, level, meta),
            &self.block_cache,
        )
    }

    /// Merges the tables in `file_numbers` into new tables in `output_level`, saves the swap in
    /// the manifest, then deletes the old files
    ///
    /// The tables can come from different levels, and every other table stays as it is. Choosing
    /// nothing does nothing.
    ///
    /// Versions that no reader at `oldest_live` or above can see are dropped. A tombstone
    /// also has to stay while a table deeper than `output_level` covers its key,
    /// since it could be hiding an older value there.
    ///
    /// Once a new table reaches `table_size_target`, the next user key starts another one. All
    /// versions of a user key stay in the same table, even if that makes it bigger.
    ///
    /// The caller has to choose inputs that are safe to move. A table can't move below an older
    /// version of any of its keys, because lookups stop at the first version they find. So these
    /// have to come along:
    ///
    /// - for a table in level 0, every older level 0 table that overlaps it. Each one can make
    ///   the range bigger, so continue searching until no more join
    /// - then going down one level at a time, every table that overlaps the range so far. This
    ///   includes the levels between the inputs and `output_level`
    ///
    /// Leaving out an overlapping table in `output_level` is caught, and returned as
    /// [`EngineError::Levels`]. The others aren't checked, and reads would return old values
    ///
    /// Every file number has to be a live table, and `output_level` can't be 0. That's only
    /// checked in debug builds
    ///
    /// On any error the engine still uses the old tables. If it fails before the edit is saved, the
    /// new tables it created are deleted, so a retry on a full disk doesn't fill it up even more.
    ///
    /// If saving the edit fails, the new tables stay. The edit might be on disk anyway, and then
    /// the next open needs them. If it isn't, that open deletes them.
    ///
    /// # Errors
    ///
    /// - [`EngineError::Stopped`] if an earlier WAL write failed
    /// - [`EngineError::Read`] if an old table can't be read, or a new one can't be opened again
    /// - [`EngineError::Build`] if a new table can't be written
    /// - [`EngineError::Io`] if the data folder can't be synced
    /// - [`EngineError::Levels`] if the new tables would overlap others in `output_level`, or
    ///   there's no such level
    /// - [`EngineError::Manifest`] if the edit can't be saved
    fn compact(
        &mut self,
        file_numbers: &[u64],
        output_level: u8,
        oldest_live: SeqNum,
    ) -> Result<CompactionOutcome, EngineError> {
        debug_assert!(output_level > 0, "level 0 is only for flushes");
        self.check_running()?;
        if file_numbers.is_empty() {
            return Ok(CompactionOutcome::default());
        }
        // gather all tables that are going to be affected by the compaction (`chosen`),
        // and all that aren't (`kept`)
        let (chosen, kept): (Vec<_>, Vec<_>) = self
            .sstables
            .iter()
            .cloned()
            .partition(|h| file_numbers.contains(&h.meta.file_number));
        debug_assert_eq!(
            chosen.len(),
            file_numbers.len(),
            "every input has to be a live table"
        );
        let records = MergeIterator::new(table_sources(chosen.iter()));
        let mut created: Vec<PathBuf> = Vec::new();
        // everything that can fail before the append goes in here, so there's one place to clean up
        let (new_files, levels) =
            match self.build_levels(records, kept, &mut created, output_level, oldest_live) {
                Ok(built) => built,
                Err(e) => {
                    // if a delete fails too, the next open tries again
                    delete_all(created);
                    return Err(e);
                }
            };
        let edit = VersionEdit {
            deleted_files: chosen
                .iter()
                .map(|h| DeletedFile {
                    level: h.meta.level,
                    file_number: h.meta.file_number,
                })
                .collect(),
            new_files,
            ..Default::default()
        };
        self.manifest.append(edit, self.seq)?;
        self.sstables = levels;
        let paths = chosen.iter().map(|h| self.table_path(h.meta.file_number));
        Ok(CompactionOutcome {
            cleanup_failures: delete_all(paths),
        })
    }

    /// Compacts what the [`Picker`] chooses until no level needs it anymore.
    ///
    /// Each compaction saves its own edit, so the ones that finished stay if a later one fails.
    /// Nothing is read at an older seq yet, so it only keeps what a reader sees now.
    ///
    /// If only one table is chosen, there's nothing to merge it with. It moves to the output level
    /// by just saving an edit, and keeps its file and its file number.
    ///
    /// # Errors
    ///
    /// Same as [`Engine::compact`], from the first compaction that fails. The ones after it aren't
    /// tried, and old files that couldn't be deleted aren't reported.
    fn compact_if_needed(&mut self) -> Result<CompactionOutcome, EngineError> {
        let mut cleanup_failures: Vec<(PathBuf, io::Error)> = Vec::new();
        loop {
            let tables: Vec<&FileMeta> = self.sstables.iter().map(|h| &h.meta).collect();
            let Some(compaction) = self.picker.pick(&tables) else {
                break;
            };
            if compaction.file_numbers.len() == 1 {
                self.move_table(compaction.file_numbers[0], compaction.output_level)?;
                continue;
            }
            cleanup_failures.extend(
                self.compact(&compaction.file_numbers, compaction.output_level, self.seq)?
                    .cleanup_failures,
            );
        }
        Ok(CompactionOutcome { cleanup_failures })
    }

    /// Moves a table to `output_level` without rewriting it.
    ///
    /// No table in that level can overlap it.
    ///
    /// # Errors
    ///
    /// - [`EngineError::Stopped`] if an earlier WAL write failed
    /// - [`EngineError::Levels`] if it overlaps another table in `output_level`
    /// - [`EngineError::Manifest`] if the edit can't be saved. The table is still in its old level
    fn move_table(&mut self, file_number: u64, output_level: u8) -> Result<(), EngineError> {
        self.check_running()?;
        let mut all_handles: Vec<SsTableHandle> = self.sstables.iter().cloned().collect();
        let handle = all_handles
            .iter_mut()
            .find(|h| h.meta.file_number == file_number)
            .expect("the picker only chooses live tables");
        let old_level = handle.meta.level;
        handle.meta.level = output_level;
        let edit = VersionEdit {
            deleted_files: vec![DeletedFile {
                level: old_level,
                file_number,
            }],
            new_files: vec![handle.meta.clone()],
            ..Default::default()
        };
        let levels = Levels::from_tables(all_handles)?;
        self.manifest.append(edit, self.seq)?;
        self.sstables = levels;
        Ok(())
    }

    /// Why the compaction after the last flush failed, or `None` if it worked
    ///
    /// Nothing is lost when that happens. Reads get slower until a later flush manages to compact.
    pub(crate) fn compaction_error(&self) -> Option<&EngineError> {
        self.compaction_error.as_ref()
    }

    /// Compacts every table into the deepest level that's active, level 1 if none are.
    ///
    /// The engine never needs this by itself. It's for freeing space right away, like after
    /// deleting most of the data
    ///
    /// # Errors
    ///
    /// Same as [`Engine::compact`]
    pub(crate) fn compact_all(
        &mut self,
        oldest_live: SeqNum,
    ) -> Result<CompactionOutcome, EngineError> {
        let output_level = self.sstables.deepest_level().unwrap_or(0).max(1);
        let file_numbers: Vec<u64> = self.sstables.iter().map(|h| h.meta.file_number).collect();
        self.compact(&file_numbers, output_level as u8, oldest_live)
    }

    /// Writes the new tables with [`Engine::write_compacted`], and arranges them with the `kept` ones
    ///
    /// Returns the metadata of the new tables, and the levels to use once the edit is saved.
    ///
    /// # Errors
    ///
    /// Same as [`Engine::write_compacted`], plus [`EngineError::Levels`] if the tables don't fit
    /// together. Either way, `created` has the path of every new file
    fn build_levels(
        &mut self,
        records: MergeIterator,
        kept: Vec<SsTableHandle>,
        created: &mut Vec<PathBuf>,
        output_level: u8,
        oldest_live: SeqNum,
    ) -> Result<(Vec<FileMeta>, Levels), EngineError> {
        let new_tables = self.write_compacted(records, created, output_level, oldest_live)?;
        let new_files = new_tables.iter().map(|h| h.meta.clone()).collect();
        let levels = Levels::from_tables(kept.into_iter().chain(new_tables).collect())?;
        Ok((new_files, levels))
    }

    /// Writes every record of `records` that the [`GarbageCollector`] keeps into new tables in
    /// `output_level`, and opens each one with [`Engine::finish_table`]
    ///
    /// Nothing is saved in the manifest yet. A table is only started once there's a record to
    /// put in it, because an sstable can't be empty
    ///
    /// The path of every file it creates is added to `created`, so the caller can delete them even
    /// if this fails
    ///
    /// # Errors
    ///
    /// Same as [`Engine::compact`], except that it never returns [`EngineError::Levels`] or
    /// [`EngineError::Stopped`]
    fn write_compacted(
        &mut self,
        records: MergeIterator,
        created: &mut Vec<PathBuf>,
        output_level: u8,
        oldest_live: SeqNum,
    ) -> Result<Vec<SsTableHandle>, EngineError> {
        let mut finished_tables: Vec<SsTableHandle> = Vec::new();
        let mut current_table: Option<(u64, SsTableBuilder)> = None;
        let mut last_user_key: Option<Vec<u8>> = None;
        let deeper: Vec<FileMeta> = (output_level as usize + 1..NUM_LEVELS)
            .flat_map(|level| self.sstables.level(level))
            .map(|h| h.meta.clone())
            .collect();

        let mut gc = GarbageCollector::new(oldest_live, deeper);
        for record in records {
            // a read error stops the whole compaction. carrying on would write a table
            // missing every record after the bad block
            let record = record?;
            if !gc.keep(&record) {
                continue;
            }
            // first check if this current table is full, and if is this a new user key, if so,
            // finish the table
            let is_table_full = current_table
                .as_ref()
                .is_some_and(|(_, builder)| builder.estimated_size() >= self.table_size_target);
            let is_new_key = last_user_key.as_ref() != Some(&record.key.user_key);

            if is_table_full
                && is_new_key
                && let Some((file_number, builder)) = current_table.take()
            {
                finished_tables.push(self.finish_table(builder, file_number, output_level)?);
            }

            // check if there is no current active table, if not, start one
            if current_table.is_none() {
                let file_number = self.manifest.take_file_number()?;
                let table_path = self.table_path(file_number);
                let builder = SsTableBuilder::new(&table_path, BLOCK_SIZE_TARGET)?;
                created.push(table_path);
                current_table = Some((file_number, builder));
            }

            // since there is always one now, add the record
            let (_, builder) = current_table.as_mut().expect("already set above");
            builder.add(&record.key, &record.entry)?;
            last_user_key = Some(record.key.user_key);
        }
        // check for leftovers and finish that as well
        if let Some((file_number, builder)) = current_table.take() {
            finished_tables.push(self.finish_table(builder, file_number, output_level)?);
        }
        Ok(finished_tables)
    }
}

#[cfg(test)]
impl Engine {
    /// Makes the next WAL append fail, like a full disk would
    fn break_wal(&mut self) {
        self.wal.as_mut().unwrap().break_log();
    }
}

/// One merge source per table in `handles`, each holding its own clone of the table's reader
fn table_sources<'a>(handles: impl Iterator<Item = &'a SsTableHandle>) -> Vec<Source> {
    handles
        // `as Source` cast because `map` won't turn a `Box<SsTableIter>` into
        // the boxed trait object
        .map(|h| Box::new(SsTableIter::new(Arc::clone(&h.reader))) as Source)
        .collect()
}

/// Deletes every file in `paths`, and lists the ones that couldn't be deleted with the error
/// from each
fn delete_all(paths: impl IntoIterator<Item = PathBuf>) -> Vec<(PathBuf, io::Error)> {
    paths
        .into_iter()
        .filter_map(|path| disk::remove_file(&path).err().map(|e| (path, e)))
        .collect()
}

/// Creates the folder `dir` and any missing folders above it, so that they all survive a crash
///
/// A folder's name is saved in its parent, so a new folder is only safe once its parent is
/// synced. [`parent_dir`] finds the parent of each one
///
/// Example: `dir` is `apple/banana/cherry`, and none of the three exist yet:
///
/// ```text
/// 1. create apple, apple/banana and apple/banana/cherry
/// 2. sync apple/banana    saves the name cherry
/// 3. sync apple           saves the name banana
/// 4. sync .               saves the name apple (. is the working directory)
/// ```
fn create_dir_synced(dir: &Path) -> io::Result<()> {
    // all of the missing folders, deepest first
    // so apple/banana/cherry -> ["apple/banana/cherry", "apple/banana", "apple"] when none of them exist
    // `ancestors` also gives back a "" at the end, which is an empty path that's skipped
    let missing: Vec<_> = dir
        .ancestors()
        .take_while(|path| !path.as_os_str().is_empty() && !path.exists())
        .collect();
    fs::create_dir_all(dir)?;
    for path in missing {
        disk::sync_dir(parent_dir(path))?;
    }
    Ok(())
}

/// The folder that holds `path`, which is the one to sync after creating `path`
///
/// [`Path::parent`] of a bare name like `apple` is an empty path, and that can't be opened. So
/// this gives back `.` instead, the working directory
fn parent_dir(path: &Path) -> &Path {
    match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    }
}

/// Decides which versions survive [`Engine::compact`], following the rules in the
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
    /// Every table deeper than the output level. One of them could hold an
    /// older version that a tombstone hides
    deeper: Vec<FileMeta>,
}

impl GarbageCollector {
    fn new(oldest_live: SeqNum, deeper: Vec<FileMeta>) -> Self {
        Self {
            oldest_live,
            settled_key: None,
            deeper,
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

        match &record.entry {
            Entry::Value(_) => true,
            // if we encounter a tombstone, we can only drop it if we're sure
            // there are no matching keys in other tables in deeper levels
            Entry::Tombstone => self
                .deeper
                .iter()
                .any(|meta| meta.covers(&record.key.user_key)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::writer::LogWriter;
    use crate::test_util::{open_reader, rec, val};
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

    /// An engine on a new temp folder.
    /// The manifest takes file number 1 and the first write's WAL takes 2, so the first
    /// table is `000003.sst`. Each flush then takes a table number and a new WAL number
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

    /// An engine whose WAL just failed. `a` is in a table, `b` is in the memtable
    fn stopped_engine() -> (TempDir, Engine) {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"1".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"b".to_vec(), b"2".to_vec()).unwrap();
        eng.break_wal();
        assert!(matches!(
            eng.put(b"c".to_vec(), b"3".to_vec()),
            Err(EngineError::Wal(WalError::Io(_)))
        ));
        (dir, eng)
    }

    /// Where WAL `file_number` lives in `dir`
    fn wal_path(dir: &TempDir, file_number: u64) -> PathBuf {
        dir.path().join(wal_name(file_number))
    }

    /// Every record in WAL `file_number`, as raw bytes
    fn wal_records(dir: &TempDir, file_number: u64) -> Vec<Vec<u8>> {
        LogReader::open(&wal_path(dir, file_number))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// The file numbers of every WAL in `dir`, smallest first
    fn wal_numbers(dir: &TempDir) -> Vec<u64> {
        let mut numbers: Vec<_> = names_in(dir)
            .iter()
            .filter_map(|name| match filenames::parse(name) {
                Some(FileKind::Wal(n)) => Some(n),
                _ => None,
            })
            .collect();
        numbers.sort_unstable();
        numbers
    }

    /// Where the manifest `CURRENT` names lives in `dir`
    fn current_manifest(dir: &TempDir) -> PathBuf {
        let name = fs::read_to_string(dir.path().join("CURRENT")).unwrap();
        dir.path().join(name.trim_end())
    }

    /// Every edit in the manifest `CURRENT` names
    fn manifest_edits(dir: &TempDir) -> Vec<VersionEdit> {
        LogReader::open(&current_manifest(dir))
            .unwrap()
            .map(|record| VersionEdit::decode(&record.unwrap()).unwrap())
            .collect()
    }

    /// Every table the engine reads from
    fn live_tables(eng: &Engine) -> Vec<&SsTableHandle> {
        eng.sstables.iter().collect()
    }

    /// The file numbers of the engine's tables. Tables in level 0 go from oldest to newest
    fn table_numbers(eng: &Engine) -> Vec<u64> {
        live_tables(eng)
            .iter()
            .map(|h| h.meta.file_number)
            .collect()
    }

    /// Moves table `file_number` from level 0 to `level`, but only in the manifest. The engine
    /// has to be reopened to see it
    fn move_in_manifest(eng: &mut Engine, file_number: u64, level: u8) {
        let mut meta = eng
            .manifest
            .files()
            .iter()
            .find(|f| f.file_number == file_number)
            .unwrap()
            .clone();
        assert_eq!(meta.level, 0);
        meta.level = level;
        let edit = VersionEdit {
            deleted_files: vec![DeletedFile {
                level: 0,
                file_number,
            }],
            new_files: vec![meta],
            ..Default::default()
        };
        eng.manifest.append(edit, eng.seq).unwrap();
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
        let reader = open_reader(path).unwrap();
        SsTableIter::new(Arc::new(reader))
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// Flips the first byte of the table's first data block, which breaks its checksum
    fn corrupt_first_data_block(path: &Path) {
        let mut bytes = fs::read(path).unwrap();
        bytes[0] ^= 0xff;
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
        let mut gc = GarbageCollector::new(7, vec![]);
        let kept: Vec<bool> = records.iter().map(|r| gc.keep(r)).collect();
        assert_eq!(kept, [true, true, false, true, false, false, true]);
    }

    #[test]
    fn get_at_reads_older_version_get_reads_newest() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.put(b"apple".to_vec(), b"green".to_vec()).unwrap();

        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
        assert_eq!(eng.get_at(b"apple", 1).unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn get_follows_put_flush_remove_put_sequence() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));

        eng.remove(b"apple").unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), None);
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), None);

        eng.put(b"apple".to_vec(), b"green".to_vec()).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn get_missing_key_returns_none() {
        let (_dir, mut eng) = open_engine();
        assert_eq!(eng.get(b"ghost").unwrap(), None);

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        assert_eq!(eng.get(b"ghost").unwrap(), None);
    }

    #[test]
    fn missing_key_across_several_tables_returns_none() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.put(b"cherry".to_vec(), b"pink".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.remove(b"mango").unwrap();
        eng.flush().unwrap();

        eng.put(b"lemon".to_vec(), b"yellow".to_vec()).unwrap();

        for key in [b"".as_slice(), b"aa", b"blueberry", b"kiwi", b"zzz"] {
            assert_eq!(eng.get(key).unwrap(), None, "key {key:?} should be absent");
        }
    }

    #[test]
    fn newest_sstable_wins_across_value_tombstone_value() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.remove(b"apple").unwrap();
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), None);

        eng.put(b"apple".to_vec(), b"green".to_vec()).unwrap();
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn tombstone_does_not_affect_other_keys() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.remove(b"apple").unwrap();
        eng.put(b"cherry".to_vec(), b"pink".to_vec()).unwrap();
        eng.flush().unwrap();

        assert_eq!(eng.get(b"apple").unwrap(), None);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.get(b"cherry").unwrap(), Some(b"pink".to_vec()));
    }

    #[test]
    fn untouched_key_in_oldest_table_is_found() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.remove(b"apple").unwrap();
        eng.put(b"cherry".to_vec(), b"pink".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.put(b"apple".to_vec(), b"green".to_vec()).unwrap();
        eng.put(b"kiwi".to_vec(), b"green".to_vec()).unwrap();
        eng.flush().unwrap();

        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.get(b"cherry").unwrap(), Some(b"pink".to_vec()));
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn empty_value_is_not_a_delete() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), vec![]).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));
    }

    #[test]
    fn empty_and_arbitrary_byte_values_keep_newest_write() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.put(b"apple".to_vec(), vec![]).unwrap();
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));

        eng.put(b"apple".to_vec(), vec![0x00, 0xff, 0x80]).unwrap();
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![0x00, 0xff, 0x80]));

        eng.put(b"apple".to_vec(), vec![]).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(vec![]));
    }

    #[test]
    fn get_reports_a_corrupt_table_as_an_error() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.flush().unwrap();
        corrupt_first_data_block(&table(&dir, 3));

        assert!(matches!(
            eng.get(b"apple"),
            Err(EngineError::Read(SsTableReaderError::Block(_)))
        ));
        // aa isn't in the filter, so the bad block is never read
        assert_eq!(eng.get(b"aa").unwrap(), None);
        // banana is found in the newer table, so the bad one is never read
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn a_second_get_reads_the_block_from_memory() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));

        // the block on disk is bad now, so this can only come from the cache
        corrupt_first_data_block(&table(&dir, 3));
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));

        // a new engine starts with an empty cache, so it has to read the bad block
        drop(eng);
        let (eng, _) = reopen(&dir);
        assert!(eng.get(b"apple").is_err());
    }

    #[test]
    fn every_table_shares_the_engines_cache() {
        let (dir, mut eng) = open_engine();
        for value in [b"red", b"tan"] {
            eng.put(b"apple".to_vec(), value.to_vec()).unwrap();
            eng.flush().unwrap();
        }
        // one clone for the engine and one per open table
        assert_eq!(Arc::strong_count(&eng.block_cache), 3);
        drop(eng);

        let (mut eng, _) = reopen(&dir);
        assert_eq!(Arc::strong_count(&eng.block_cache), 3);
        eng.compact_all(eng.seq).unwrap();
        assert_eq!(Arc::strong_count(&eng.block_cache), 2);
    }

    #[test]
    fn a_scan_does_not_fill_the_cache() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        assert_eq!(eng.scan().count(), 1);

        corrupt_first_data_block(&table(&dir, 3));
        assert!(eng.get(b"apple").is_err());
    }

    #[test]
    fn cached_blocks_stay_right_across_flushes_and_a_compaction() {
        let (_dir, mut eng) = open_engine();
        // every table has a block at offset 0, so their blocks only differ by file number
        for value in [b"red", b"tan", b"sky"] {
            eng.put(b"apple".to_vec(), value.to_vec()).unwrap();
            eng.flush().unwrap();
            assert_eq!(eng.get(b"apple").unwrap(), Some(value.to_vec()));
        }
        // still reads the oldest table's version
        assert_eq!(eng.get_at(b"apple", 1).unwrap(), Some(b"red".to_vec()));

        eng.compact_all(eng.seq).unwrap();
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"sky".to_vec()));
    }

    #[test]
    fn scan_merges_memtable_and_sstables_skipping_tombstones() {
        let (_dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.put(b"pear".to_vec(), b"green".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.remove(b"apple").unwrap();
        eng.put(b"cherry".to_vec(), b"pink".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.put(b"banana".to_vec(), b"blue".to_vec()).unwrap();
        // memtable { banana@6 -> blue }
        // table 5  { apple@4 -> tombstone, cherry@5 -> pink }
        // table 3  { apple@1 -> red, banana@2 -> yellow, pear@3 -> green }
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

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        corrupt_first_data_block(&table(&dir, 3));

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

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap(); // seq 1
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap(); // seq 2
        eng.flush().unwrap();

        eng.remove(b"apple").unwrap(); // seq 3
        eng.put(b"cherry".to_vec(), b"pink".to_vec()).unwrap(); // seq 4
        eng.flush().unwrap();

        eng.put(b"apple".to_vec(), b"green".to_vec()).unwrap(); // seq 5
        eng.put(b"banana".to_vec(), b"brown".to_vec()).unwrap(); // seq 6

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

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.flush().unwrap();

        // wal 2, table 3, wal 4, table 5, wal 6. only the active wal is left
        assert_eq!(table_numbers(&eng), [3, 5]);
        assert_eq!(
            names_in(&dir),
            [
                "000003.sst",
                "000005.sst",
                "000006.wal",
                "CURRENT",
                "MANIFEST-000001"
            ]
        );
        // what the manifest holds for each table matches the file on disk
        for handle in live_tables(&eng) {
            let path = table(&dir, handle.meta.file_number);
            assert_eq!(fs::metadata(path).unwrap().len(), handle.meta.file_size);
        }
        let metas: Vec<_> = live_tables(&eng).iter().map(|h| h.meta.clone()).collect();
        assert_eq!(eng.manifest.files(), metas);
    }

    #[test]
    fn empty_flush_writes_no_file_and_takes_no_number() {
        let (dir, mut eng) = open_engine();

        eng.flush().unwrap();
        assert!(live_tables(&eng).is_empty());
        assert_eq!(names_in(&dir), ["CURRENT", "MANIFEST-000001"]);

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();

        // the memtable was emptied by the flush above
        eng.flush().unwrap();
        assert_eq!(table_numbers(&eng), [3]);
        assert_eq!(
            names_in(&dir),
            ["000003.sst", "000004.wal", "CURRENT", "MANIFEST-000001"]
        );
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn failed_flush_keeps_memtable_and_the_retry_takes_a_fresh_number() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.remove(b"apple").unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        // the next flush takes number 5, and something is already there
        fs::write(table(&dir, 5), b"taken").unwrap();
        let err = eng.flush().unwrap_err();
        assert!(
            matches!(&err, EngineError::Build(SsTableBuilderError::Io(e))
                if e.kind() == ErrorKind::AlreadyExists),
            "got {err:?}"
        );

        assert_eq!(table_numbers(&eng), [3]);
        assert_eq!(eng.manifest.files().len(), 1);
        assert_eq!(eng.get(b"apple").unwrap(), None);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(fs::read(table(&dir, 5)).unwrap(), b"taken");

        // the retry doesn't collide, since 5 is used up
        eng.flush().unwrap();
        assert_eq!(table_numbers(&eng), [3, 6]);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn a_full_memtable_is_flushed_before_the_next_write() {
        let (_dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();

        // one byte below the limit
        eng.memtable_limit = eng.memtable.size() + 1;
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        assert!(table_numbers(&eng).is_empty());

        // right at the limit
        eng.memtable_limit = eng.memtable.size();
        eng.put(b"cherry".to_vec(), b"pink".to_vec()).unwrap();
        assert_eq!(table_numbers(&eng), [3]);
        assert_eq!(eng.memtable.iter().count(), 1);

        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.get(b"cherry").unwrap(), Some(b"pink".to_vec()));
    }

    #[test]
    fn an_empty_batch_never_flushes() {
        let (_dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.memtable_limit = 1;
        eng.write(WriteBatch::new()).unwrap();
        assert!(table_numbers(&eng).is_empty());
    }

    #[test]
    fn a_write_whose_flush_fails_is_not_written() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.memtable_limit = 1;

        // the flush takes number 3, and something is already there
        fs::write(table(&dir, 3), b"taken").unwrap();
        let err = eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap_err();
        assert!(
            matches!(&err, EngineError::Build(SsTableBuilderError::Io(e))
                if e.kind() == ErrorKind::AlreadyExists),
            "got {err:?}"
        );
        assert_eq!(eng.seq, 1);
        assert_eq!(wal_records(&dir, 2).len(), 1);
        assert_eq!(eng.get(b"banana").unwrap(), None);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));

        // the next write flushes as table 4
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        assert_eq!(table_numbers(&eng), [4]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn a_full_memtable_from_replay_is_flushed_by_the_first_write() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        drop(eng);

        let (mut eng, _) = reopen(&dir);
        assert!(table_numbers(&eng).is_empty());
        eng.memtable_limit = eng.memtable.size();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        assert_eq!(table_numbers(&eng).len(), 1);
        assert_eq!(eng.memtable.iter().count(), 1);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn writes_survive_many_automatic_flushes_and_a_reopen() {
        let (dir, mut eng) = open_engine();
        eng.memtable_limit = 1000;
        // so the tables stay in level 0
        eng.auto_compact = false;
        let mut model = std::collections::BTreeMap::new();
        for i in 0..100 {
            // every key gets written twice, and some are deleted the second time
            let k = key(i % 50);
            if i >= 50 && i % 7 == 0 {
                eng.remove(&k).unwrap();
                model.remove(&k);
            } else {
                let value = i.to_be_bytes().to_vec();
                eng.put(k.clone(), value.clone()).unwrap();
                model.insert(k, value);
            }
        }
        assert!(live_tables(&eng).len() > 3);
        let want: Vec<_> = model.into_iter().collect();
        assert_eq!(scan_at(&eng, eng.seq), want);
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert_eq!(scan_at(&eng, eng.seq), want);
    }

    #[test]
    fn compact_all_single_table_keeps_all_live_entries() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.flush().unwrap();
        let outcome = eng.compact_all(2).unwrap();

        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [5]);
        assert!(!table(&dir, 3).exists());
        assert_eq!(
            read_table(&table(&dir, 5)),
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
        eng.put(b"foo".to_vec(), b"bar".to_vec()).unwrap();
        eng.put(b"foo".to_vec(), b"bar".to_vec()).unwrap();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.put(b"foo".to_vec(), b"bar".to_vec()).unwrap();
        eng.put(b"foo".to_vec(), b"bar".to_vec()).unwrap();
        eng.put(b"foo".to_vec(), b"bar".to_vec()).unwrap();
        eng.put(b"apple".to_vec(), b"green".to_vec()).unwrap();
        eng.flush().unwrap();

        eng.put(b"foo".to_vec(), b"bar".to_vec()).unwrap();
        eng.remove(b"apple").unwrap();
        eng.flush().unwrap();

        // tables 3, 5 and 7 with wals in between, so the compacted one is 9
        let outcome = eng.compact_all(8).unwrap();

        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [9]);
        assert_eq!(
            read_table(&table(&dir, 9)),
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

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap(); // seq 1
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap(); // seq 2
        eng.put(b"pear".to_vec(), b"green".to_vec()).unwrap(); // seq 3
        eng.flush().unwrap();

        eng.remove(b"apple").unwrap(); // seq 4
        eng.put(b"cherry".to_vec(), b"pink".to_vec()).unwrap(); // seq 5
        eng.flush().unwrap();

        eng.put(b"banana".to_vec(), b"blue".to_vec()).unwrap(); // seq 6, stays in the memtable

        // every table record is at or below 5. apple's newest one is a tombstone, so apple
        // is dropped completely
        let outcome = eng.compact_all(5).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [7]);
        assert!(!table(&dir, 3).exists());
        assert!(!table(&dir, 5).exists());

        assert_eq!(
            read_table(&table(&dir, 7)),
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

        eng.put(b"apple".to_vec(), b"v1".to_vec()).unwrap(); // seq 1
        eng.flush().unwrap();

        eng.put(b"apple".to_vec(), b"v2".to_vec()).unwrap(); // seq 2
        eng.remove(b"apple").unwrap(); // seq 3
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
        let edits = manifest_edits(&dir);

        let outcome = eng.compact_all(0).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert!(live_tables(&eng).is_empty());
        assert_eq!(names_in(&dir), ["CURRENT", "MANIFEST-000001"]);
        assert_eq!(manifest_edits(&dir), edits);
    }

    #[test]
    fn compact_all_that_drops_everything_leaves_no_tables() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.remove(b"apple").unwrap();
        eng.flush().unwrap();

        let outcome = eng.compact_all(2).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert!(live_tables(&eng).is_empty());
        assert!(eng.manifest.files().is_empty());
        // table 3 is gone, and number 5 was taken but no file was written for it.
        // wal 4 is the active wal
        assert_eq!(names_in(&dir), ["000004.wal", "CURRENT", "MANIFEST-000001"]);
        assert_eq!(eng.get(b"apple").unwrap(), None);
    }

    #[test]
    fn compact_all_reports_old_files_it_could_not_delete() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        // the reader keeps its file open, so the table is still readable after this.
        // only the delete at the end of compaction fails
        fs::remove_file(table(&dir, 3)).unwrap();

        let outcome = eng.compact_all(1).unwrap();
        assert_eq!(outcome.cleanup_failures.len(), 1);
        let (path, err) = &outcome.cleanup_failures[0];
        assert_eq!(path, &table(&dir, 3));
        assert_eq!(err.kind(), ErrorKind::NotFound);

        assert_eq!(table_numbers(&eng), [5]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn failed_compaction_keeps_old_tables_and_the_retry_takes_a_fresh_number() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        // the compaction takes number 5, and something is already there
        fs::write(table(&dir, 5), b"taken").unwrap();

        let err = eng.compact_all(1).unwrap_err();
        assert!(
            matches!(&err, EngineError::Build(SsTableBuilderError::Io(e))
                if e.kind() == ErrorKind::AlreadyExists),
            "got {err:?}"
        );

        assert_eq!(fs::read(table(&dir, 5)).unwrap(), b"taken");
        assert!(table(&dir, 3).exists());
        assert_eq!(table_numbers(&eng), [3]);
        assert_eq!(eng.manifest.files().len(), 1);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));

        eng.compact_all(1).unwrap();
        assert_eq!(table_numbers(&eng), [6]);
        assert!(!table(&dir, 3).exists());
    }

    #[test]
    fn a_flush_that_cant_switch_the_wal_deletes_its_table() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        // the flush writes table 3 and then takes number 4 for the new wal
        fs::write(wal_path(&dir, 4), b"taken").unwrap();

        let err = eng.flush().unwrap_err();
        assert!(
            matches!(&err, EngineError::Wal(WalError::Io(e))
                if e.kind() == ErrorKind::AlreadyExists),
            "got {err:?}"
        );
        assert!(!table(&dir, 3).exists());
        assert!(table_numbers(&eng).is_empty());
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));

        eng.flush().unwrap();
        assert_eq!(table_numbers(&eng), [5]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
    }

    #[test]
    fn writes_that_keep_retrying_a_flush_leave_no_tables() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.memtable_limit = 1;
        for number in [4, 6, 8] {
            fs::write(wal_path(&dir, number), b"taken").unwrap();
            eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap_err();
            fs::remove_file(wal_path(&dir, number)).unwrap();
        }
        // only the files from before the first flush
        assert_eq!(names_in(&dir), ["000002.wal", "CURRENT", "MANIFEST-000001"]);

        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        assert_eq!(table_numbers(&eng), [9]);
        drop(eng);
        let (eng, _) = reopen(&dir);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn a_flush_whose_edit_cant_be_saved_keeps_the_memtable() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.manifest.break_log();

        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        let err = eng.flush().unwrap_err();
        assert!(
            matches!(err, EngineError::Manifest(ManifestError::Io(_))),
            "got {err:?}"
        );
        assert_eq!(table_numbers(&eng), [3]);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        // table 5 was written and synced, but nothing names it. wal 6 took over
        assert!(table(&dir, 5).exists());

        // the retry takes table 7 and wal 8, and the manifest's new file takes 9
        eng.flush().unwrap();
        assert_eq!(table_numbers(&eng), [3, 7]);
        drop(eng);

        // the reopen rolls the manifest to 10 and deletes table 5 and the old manifests
        let (eng, _) = reopen(&dir);
        assert_eq!(table_numbers(&eng), [3, 7]);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(
            names_in(&dir),
            [
                "000003.sst",
                "000007.sst",
                "000008.wal",
                "CURRENT",
                "MANIFEST-000010"
            ]
        );
    }

    #[test]
    fn a_compaction_whose_edit_cant_be_saved_keeps_the_old_tables() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.manifest.break_log();

        let err = eng.compact_all(2).unwrap_err();
        assert!(
            matches!(err, EngineError::Manifest(ManifestError::Io(_))),
            "got {err:?}"
        );
        assert_eq!(table_numbers(&eng), [3, 5]);
        assert!(table(&dir, 3).exists());
        assert!(table(&dir, 5).exists());
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        drop(eng);

        // the compacted table 7 was never saved, so the next open deletes it
        let (eng, _) = reopen(&dir);
        assert_eq!(table_numbers(&eng), [3, 5]);
        assert_eq!(
            names_in(&dir),
            [
                "000003.sst",
                "000005.sst",
                "000006.wal",
                "CURRENT",
                "MANIFEST-000008"
            ]
        );
    }

    #[test]
    fn compact_all_with_a_corrupt_table_keeps_old_tables() {
        let (dir, mut eng) = open_engine();

        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.flush().unwrap();
        corrupt_first_data_block(&table(&dir, 3));

        let err = eng.compact_all(2).unwrap_err();
        assert!(
            matches!(err, EngineError::Read(SsTableReaderError::Block(_))),
            "got {err:?}"
        );

        assert!(table(&dir, 3).exists());
        assert!(table(&dir, 5).exists());
        assert_eq!(table_numbers(&eng), [3, 5]);
        assert_eq!(eng.manifest.files().len(), 2);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
    }

    #[test]
    fn many_keys_across_blocks_survive_flush_and_compaction() {
        let (dir, mut eng) = open_engine();

        // each record is about 28 bytes, so 1000 of them fill several 4096 byte blocks
        for i in 0..1000 {
            eng.put(key(i), format!("v{i}").into_bytes()).unwrap();
        }
        eng.flush().unwrap();
        for i in (0..1000).step_by(2) {
            eng.remove(&key(i)).unwrap();
        }
        eng.flush().unwrap();

        let expected: Vec<_> = (1..1000)
            .step_by(2)
            .map(|i| (key(i), format!("v{i}").into_bytes()))
            .collect();
        assert_eq!(scan_at(&eng, eng.seq), expected);

        eng.compact_all(eng.seq).unwrap();
        assert_eq!(read_table(&table(&dir, 7)).len(), 500);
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
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap(); // seq 1
        eng.flush().unwrap();
        eng.put(b"apple".to_vec(), b"green".to_vec()).unwrap(); // seq 2
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap(); // seq 3
        eng.flush().unwrap();
        drop(eng);

        let (mut eng, outcome) = reopen(&dir);
        assert_eq!(outcome.torn_manifest_tail, None);
        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [3, 5]);
        assert_eq!(eng.seq, 3);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"green".to_vec()));
        assert_eq!(eng.get_at(b"apple", 1).unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));

        // a new write lands above everything on disk
        eng.put(b"apple".to_vec(), b"blue".to_vec()).unwrap();
        assert_eq!(eng.seq, 4);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"blue".to_vec()));
        assert_eq!(eng.get_at(b"apple", 3).unwrap(), Some(b"green".to_vec()));
    }

    #[test]
    fn reopen_after_a_compaction_sees_only_the_compacted_table() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.remove(b"apple").unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.compact_all(3).unwrap();
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert_eq!(table_numbers(&eng), [7]);
        assert_eq!(eng.get(b"apple").unwrap(), None);
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        // the old manifest was replaced by 8 and deleted
        assert_eq!(
            names_in(&dir),
            ["000006.wal", "000007.sst", "CURRENT", "MANIFEST-000008"]
        );
    }

    #[test]
    fn writes_that_were_never_flushed_come_back_from_the_wal_on_reopen() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        drop(eng);

        // apple comes from table 3, banana is replayed from wal 4 into the memtable
        let (eng, _) = reopen(&dir);
        assert_eq!(table_numbers(&eng), [3]);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert!(!eng.memtable.is_empty());
        assert_eq!(eng.seq, 2);
    }

    #[test]
    fn reopen_deletes_leftover_files_and_keeps_everything_else() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        drop(eng);
        // a table whose edit never landed, a wal below log_number, a temp file
        // from a crash, and a file that isn't ours
        fs::write(table(&dir, 9), b"orphan").unwrap();
        fs::write(dir.path().join(wal_name(2)), b"old").unwrap();
        fs::write(dir.path().join("CURRENT.tmp"), b"MANIFEST-000007\n").unwrap();
        fs::write(dir.path().join("notes.txt"), b"hello").unwrap();

        let (eng, outcome) = reopen(&dir);
        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(table_numbers(&eng), [3]);
        // the new manifest skipped past 9
        assert_eq!(
            names_in(&dir),
            [
                "000003.sst",
                "000004.wal",
                "CURRENT",
                "MANIFEST-000010",
                "notes.txt"
            ]
        );
    }

    #[test]
    fn reopen_reports_leftovers_it_could_not_delete() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        drop(eng);
        // a folder can't be deleted with remove_file
        fs::create_dir(table(&dir, 9)).unwrap();

        let (eng, outcome) = reopen(&dir);
        assert_eq!(outcome.cleanup_failures.len(), 1);
        assert_eq!(outcome.cleanup_failures[0].0, table(&dir, 9));
        assert_eq!(table_numbers(&eng), [3]);
        assert_eq!(
            names_in(&dir),
            [
                "000003.sst",
                "000004.wal",
                "000009.sst",
                "CURRENT",
                "MANIFEST-000010"
            ]
        );
    }

    #[test]
    fn a_torn_manifest_tail_is_reported_and_its_table_cleaned_up() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        let wal = dir.path().join(wal_name(4));
        let wal_bytes = fs::read(&wal).unwrap();
        eng.flush().unwrap();
        drop(eng);
        // cut the last edit short, as if the crash hit while table 5's edit was being
        // written. wal 4 is only deleted once that edit is saved, so put it back too
        fs::write(&wal, wal_bytes).unwrap();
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
        assert_eq!(table_numbers(&eng), [3]);
        assert_eq!(eng.manifest.log_number(), Some(4));
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        // banana's flush was lost with the edit, but wal 4 still has it
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.seq, 2);
        // table 5 was never committed, so it's a leftover now
        assert!(!table(&dir, 5).exists());
    }

    #[test]
    fn a_cut_manifest_snapshot_fails_open_and_loses_nothing() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        drop(eng);
        // the reopen leaves a manifest that only holds a snapshot
        drop(reopen(&dir));
        let manifest = current_manifest(&dir);
        let good = fs::read(&manifest).unwrap();
        let before = names_in(&dir);

        for len in [0, 1, 10, good.len() - 1] {
            fs::write(&manifest, &good[..len]).unwrap();
            assert!(matches!(
                Engine::open(dir.path()),
                Err(EngineError::Manifest(ManifestError::MissingSnapshot))
            ));
            // table 3 and wal 4 are still there
            assert_eq!(names_in(&dir), before);
        }

        // with the manifest repaired, both keys are back
        fs::write(&manifest, &good).unwrap();
        let (eng, _) = reopen(&dir);
        assert_eq!(eng.get(b"apple").unwrap(), Some(b"red".to_vec()));
        assert_eq!(eng.get(b"banana").unwrap(), Some(b"yellow".to_vec()));
        assert_eq!(eng.seq, 2);
    }

    #[test]
    fn parent_dir_of_a_bare_name_is_the_working_directory() {
        assert_eq!(parent_dir(Path::new("data")), Path::new("."));
        assert_eq!(parent_dir(Path::new("a/data")), Path::new("a"));
        assert_eq!(parent_dir(Path::new("/data")), Path::new("/"));
    }

    #[test]
    fn a_missing_table_fails_open_and_deletes_nothing() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        eng.put(b"banana".to_vec(), b"yellow".to_vec()).unwrap();
        eng.flush().unwrap();
        drop(eng);
        fs::remove_file(table(&dir, 3)).unwrap();
        let before = names_in(&dir);

        let result = Engine::open(dir.path());
        assert!(
            matches!(result, Err(EngineError::MissingTable { file_number: 3 })),
            "got {:?}",
            result.as_ref().err()
        );
        // manifest 1, table 5 and wal 6 are still there. only the new manifest was added
        let mut expected = before;
        expected.push("MANIFEST-000007".to_string());
        expected.sort();
        assert_eq!(names_in(&dir), expected);
    }

    #[test]
    fn a_table_of_the_wrong_size_fails_open() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        let size = live_tables(&eng)[0].meta.file_size;
        drop(eng);
        let mut bytes = fs::read(table(&dir, 3)).unwrap();
        bytes.push(0);
        fs::write(table(&dir, 3), bytes).unwrap();

        let result = Engine::open(dir.path());
        assert!(
            matches!(
                result,
                Err(EngineError::WrongTableSize { file_number: 3, expected, got })
                    if expected == size && got == size + 1
            ),
            "got {:?}",
            result.as_ref().err()
        );
    }

    #[test]
    fn a_reopen_reads_level_0_before_deeper_levels() {
        let (dir, mut eng) = open_engine();
        eng.put(b"50".to_vec(), b"old".to_vec()).unwrap();
        eng.flush().unwrap();
        let old = table_numbers(&eng)[0];
        eng.put(b"50".to_vec(), b"new".to_vec()).unwrap();
        eng.flush().unwrap();
        // the move puts the old table last in the manifest, so its order can't be trusted
        move_in_manifest(&mut eng, old, 1);
        assert_eq!(eng.manifest.files().last().unwrap().file_number, old);
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert_eq!(eng.get(b"50").unwrap(), Some(b"new".to_vec()));
        assert_eq!(eng.get_at(b"50", 1).unwrap(), Some(b"old".to_vec()));
    }

    #[test]
    fn overlapping_tables_in_level_1_fail_open_and_nothing_is_deleted() {
        let (dir, mut eng) = open_engine();
        for value in [b"old", b"new"] {
            eng.put(b"50".to_vec(), value.to_vec()).unwrap();
            eng.flush().unwrap();
        }
        let numbers = table_numbers(&eng);
        for &number in &numbers {
            move_in_manifest(&mut eng, number, 1);
        }
        drop(eng);
        // a leftover that a working open would delete
        fs::write(table(&dir, 90), b"leftover").unwrap();

        let result = Engine::open(dir.path());
        assert!(
            matches!(
                result,
                Err(EngineError::Levels(LevelsError::Overlap { level: 1, .. }))
            ),
            "got {:?}",
            result.as_ref().err()
        );
        for number in [numbers[0], numbers[1], 90] {
            assert!(table(&dir, number).exists(), "table {number}");
        }
    }

    #[test]
    fn a_corrupt_live_table_fails_open() {
        let (dir, mut eng) = open_engine();
        eng.put(b"apple".to_vec(), b"red".to_vec()).unwrap();
        eng.flush().unwrap();
        drop(eng);
        // the last byte is part of the footer's magic, and the size stays the same
        let mut bytes = fs::read(table(&dir, 3)).unwrap();
        *bytes.last_mut().unwrap() ^= 0xff;
        fs::write(table(&dir, 3), bytes).unwrap();

        let result = Engine::open(dir.path());
        assert!(
            matches!(
                result,
                Err(EngineError::Read(SsTableReaderError::Format(_)))
            ),
            "got {:?}",
            result.as_ref().err()
        );
        assert!(table(&dir, 3).exists());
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

    #[test]
    fn reopen_keeps_unsaved_wals_and_skips_their_numbers() {
        let dir = tempdir().unwrap();
        let path = dir.path();
        drop(Engine::open(path).unwrap()); // MANIFEST-000001

        // wals a crash left behind before the manifest saved their numbers
        for name in ["000009.wal", "000002.wal"] {
            fs::write(path.join(name), []).unwrap();
        }

        let (mut engine, outcome) = Engine::open(path).unwrap();
        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(engine.manifest.manifest_number(), 10);
        assert_eq!(engine.manifest.take_file_number().unwrap(), 11);
        assert_eq!(engine.manifest.log_number(), None);
        for name in ["000009.wal", "000002.wal"] {
            assert!(path.join(name).is_file());
        }
    }

    #[test]
    fn a_wal_without_current_fails_open() {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let wal = path.join("000002.wal");
        fs::write(&wal, b"keep me").unwrap();

        assert!(matches!(
            Engine::open(path),
            Err(EngineError::Manifest(ManifestError::MissingCurrent))
        ));
        assert_eq!(fs::read(wal).unwrap(), b"keep me");
        assert_eq!(fs::read_dir(path).unwrap().count(), 1);
    }

    #[test]
    fn a_batch_is_one_wal_record_and_its_ops_take_seqs_in_order() {
        let (dir, mut eng) = open_engine();
        let mut batch = WriteBatch::new();
        batch.put(b"hello".to_vec(), b"hi".to_vec());
        batch.put(b"color".to_vec(), b"blue".to_vec());
        batch.remove(b"hello".to_vec());
        batch.put(b"hello".to_vec(), b"bye".to_vec());
        let expected = batch.encode(1).unwrap();

        eng.write(batch).unwrap();

        assert_eq!(eng.seq, 4);
        assert_eq!(eng.get(b"hello").unwrap(), Some(b"bye".to_vec()));
        assert_eq!(eng.get(b"color").unwrap(), Some(b"blue".to_vec()));
        assert_eq!(eng.get_at(b"hello", 1).unwrap(), Some(b"hi".to_vec()));
        assert_eq!(eng.get_at(b"hello", 3).unwrap(), None);
        let wal = eng.manifest.log_number().unwrap();
        assert_eq!(wal_records(&dir, wal), [expected]);
    }

    #[test]
    fn put_remove_and_write_share_one_seq_counter() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"1".to_vec()).unwrap();
        let wal = eng.manifest.log_number().unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"b".to_vec(), b"2".to_vec());
        batch.put(b"c".to_vec(), b"3".to_vec());
        let middle = batch.encode(2).unwrap();
        eng.write(batch).unwrap();
        eng.remove(b"a").unwrap();

        let mut first = WriteBatch::new();
        first.put(b"a".to_vec(), b"1".to_vec());
        let mut last = WriteBatch::new();
        last.remove(b"a".to_vec());
        assert_eq!(
            wal_records(&dir, wal),
            [first.encode(1).unwrap(), middle, last.encode(4).unwrap()]
        );
        assert_eq!(eng.seq, 4);
        assert_eq!(eng.get_at(b"a", 3).unwrap(), Some(b"1".to_vec()));
        assert_eq!(eng.get(b"a").unwrap(), None);
    }

    #[test]
    fn an_empty_batch_writes_nothing_and_takes_no_seq() {
        let (dir, mut eng) = open_engine();
        let before = names_in(&dir);
        eng.write(WriteBatch::new()).unwrap();
        assert_eq!(eng.seq, 0);
        assert_eq!(names_in(&dir), before);
        assert_eq!(eng.manifest.log_number(), None);

        eng.remove(b"missing").unwrap();
        let wal = eng.manifest.log_number().unwrap();
        let before = wal_records(&dir, wal);
        eng.write(WriteBatch::new()).unwrap();
        assert_eq!(eng.seq, 1);
        assert_eq!(wal_records(&dir, wal), before);
    }

    #[test]
    fn the_first_write_saves_its_wal_in_the_manifest() {
        let (dir, mut eng) = open_engine();
        eng.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        let number = eng.manifest.log_number().unwrap();
        drop(eng);

        let reopened = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(reopened.log_number(), Some(number));
        assert_eq!(wal_records(&dir, number).len(), 1);
    }

    #[test]
    fn a_first_write_whose_wal_cant_be_saved_is_not_visible() {
        let (_dir, mut eng) = open_engine();
        eng.manifest.break_log();
        assert!(matches!(
            eng.put(b"k".to_vec(), b"v".to_vec()),
            Err(EngineError::Manifest(ManifestError::Io(_)))
        ));
        assert_eq!(eng.manifest.log_number(), None);
        assert_eq!(eng.seq, 0);
        assert_eq!(eng.get_at(b"k", u64::MAX).unwrap(), None);
    }

    #[test]
    fn a_failed_wal_append_hides_the_whole_batch() {
        let (_dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"old".to_vec()).unwrap();
        eng.break_wal();
        let mut batch = WriteBatch::new();
        batch.remove(b"a".to_vec());
        batch.put(b"b".to_vec(), b"new".to_vec());
        assert!(matches!(
            eng.write(batch),
            Err(EngineError::Wal(WalError::Io(_)))
        ));
        assert_eq!(eng.seq, 1);
        // read past eng.seq, so a half applied batch can't hide behind it
        assert_eq!(eng.get_at(b"a", u64::MAX).unwrap(), Some(b"old".to_vec()));
        assert_eq!(eng.get_at(b"b", u64::MAX).unwrap(), None);
    }

    #[test]
    fn a_failed_wal_append_stops_changes_until_reopen() {
        let (dir, mut eng) = stopped_engine();
        let is_stopped = |e: EngineError| {
            matches!(
                e,
                EngineError::Stopped {
                    cause: ErrorKind::Other
                }
            )
        };
        assert!(is_stopped(
            eng.put(b"d".to_vec(), b"4".to_vec()).unwrap_err()
        ));
        assert!(is_stopped(eng.remove(b"a").unwrap_err()));
        assert!(is_stopped(eng.flush().unwrap_err()));
        assert!(is_stopped(eng.compact_all(eng.seq).unwrap_err()));
        assert_eq!(eng.seq, 2);
        drop(eng);

        let (mut eng, _) = reopen(&dir);
        eng.put(b"d".to_vec(), b"4".to_vec()).unwrap();
        eng.flush().unwrap();
        assert_eq!(eng.get(b"d").unwrap(), Some(b"4".to_vec()));
        assert_eq!(eng.seq, 3);
    }

    #[test]
    fn reads_still_work_after_a_failed_wal_append() {
        let (_dir, eng) = stopped_engine();
        assert_eq!(eng.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(eng.get(b"b").unwrap(), Some(b"2".to_vec()));
        assert_eq!(eng.get(b"c").unwrap(), None);
        assert_eq!(scan_at(&eng, eng.seq), [kv(b"a", b"1"), kv(b"b", b"2")]);
    }

    #[test]
    fn an_empty_batch_is_refused_after_a_failed_wal_append() {
        let (_dir, mut eng) = stopped_engine();
        assert!(matches!(
            eng.write(WriteBatch::new()),
            Err(EngineError::Stopped { .. })
        ));
    }

    #[test]
    fn writes_before_a_failed_wal_append_come_back_from_the_broken_wal() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"1".to_vec()).unwrap();
        eng.break_wal();
        assert!(eng.put(b"b".to_vec(), b"2".to_vec()).is_err());
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert!(live_tables(&eng).is_empty());
        assert_eq!(eng.seq, 1);
        assert_eq!(scan_at(&eng, 1), [kv(b"a", b"1")]);
    }

    #[test]
    fn a_batch_past_the_max_seq_is_rejected_but_the_last_seq_still_works() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"old".to_vec()).unwrap();
        let wal = eng.manifest.log_number().unwrap();
        let before = wal_records(&dir, wal);
        eng.seq = u64::MAX - 1;
        let mut batch = WriteBatch::new();
        batch.remove(b"a".to_vec());
        batch.put(b"b".to_vec(), b"new".to_vec());
        assert!(matches!(
            eng.write(batch),
            Err(EngineError::SequenceOverflow)
        ));
        assert_eq!(eng.seq, u64::MAX - 1);
        assert_eq!(eng.get_at(b"a", u64::MAX).unwrap(), Some(b"old".to_vec()));
        assert_eq!(eng.get_at(b"b", u64::MAX).unwrap(), None);
        assert_eq!(wal_records(&dir, wal), before);

        eng.remove(b"a").unwrap();
        assert_eq!(eng.seq, u64::MAX);
        assert!(matches!(
            eng.put(b"x".to_vec(), b"overflow".to_vec()),
            Err(EngineError::SequenceOverflow)
        ));
        assert_eq!(eng.seq, u64::MAX);
        assert_eq!(eng.get(b"a").unwrap(), None);
        assert_eq!(eng.get(b"x").unwrap(), None);
        let records = wal_records(&dir, wal);
        assert_eq!(records.len(), before.len() + 1);
        let (_, start) = WriteBatch::decode(records.last().unwrap()).unwrap();
        assert_eq!(start, u64::MAX);
    }

    #[test]
    fn unflushed_writes_survive_two_reopens() {
        let (dir, mut eng) = open_engine();
        eng.put(b"hello".to_vec(), b"hi".to_vec()).unwrap();
        let first = eng.manifest.log_number().unwrap();
        let original = fs::read(wal_path(&dir, first)).unwrap();
        drop(eng);

        let (mut eng, _) = reopen(&dir);
        assert_eq!(eng.get(b"hello").unwrap(), Some(b"hi".to_vec()));
        assert_eq!(eng.seq, 1);
        assert_eq!(wal_numbers(&dir), [first]);
        eng.put(b"color".to_vec(), b"blue".to_vec()).unwrap();
        assert_eq!(eng.manifest.log_number(), Some(first));
        assert_eq!(eng.seq, 2);
        let numbers = wal_numbers(&dir);
        assert_eq!(numbers.len(), 2);
        assert_eq!(numbers[0], first);
        assert_eq!(fs::read(wal_path(&dir, first)).unwrap(), original);
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert_eq!(eng.seq, 2);
        assert_eq!(scan_at(&eng, 1), [kv(b"hello", b"hi")]);
        assert_eq!(
            scan_at(&eng, 2),
            [kv(b"color", b"blue"), kv(b"hello", b"hi")]
        );
        assert_eq!(wal_numbers(&dir), numbers);
    }

    #[test]
    fn reopen_replays_every_version_and_tombstone_at_its_seq() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"first".to_vec()).unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"a".to_vec(), b"second".to_vec());
        batch.put(b"b".to_vec(), vec![7; 70_000]);
        batch.remove(b"a".to_vec());
        eng.write(batch).unwrap();
        drop(eng);

        let (mut eng, _) = reopen(&dir);
        assert_eq!(eng.seq, 4);
        assert_eq!(eng.get_at(b"a", 1).unwrap(), Some(b"first".to_vec()));
        assert_eq!(eng.get_at(b"a", 2).unwrap(), Some(b"second".to_vec()));
        assert_eq!(eng.get_at(b"b", 2).unwrap(), None);
        assert_eq!(eng.get_at(b"b", 3).unwrap(), Some(vec![7; 70_000]));
        assert_eq!(eng.get(b"a").unwrap(), None);
        eng.put(b"a".to_vec(), b"third".to_vec()).unwrap();
        assert_eq!(eng.seq, 5);
        assert_eq!(eng.get_at(b"a", 4).unwrap(), None);
        assert_eq!(eng.get(b"a").unwrap(), Some(b"third".to_vec()));
    }

    #[test]
    fn reopen_drops_a_torn_batch_and_later_writes_still_land() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"safe".to_vec()).unwrap();
        let first_wal = eng.manifest.log_number().unwrap();
        let path = wal_path(&dir, first_wal);
        let torn_start = fs::metadata(&path).unwrap().len();
        let mut batch = WriteBatch::new();
        batch.remove(b"a".to_vec());
        batch.put(b"b".to_vec(), vec![9; 70_000]);
        eng.write(batch).unwrap();
        drop(eng);

        // a crash mid-record, so the last byte of its last fragment is missing
        let len = fs::metadata(&path).unwrap().len();
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len - 1)
            .unwrap();

        let torn_wal = TornWal {
            file_number: first_wal,
            offset: torn_start,
        };
        let (mut eng, outcome) = reopen(&dir);
        assert_eq!(outcome.torn_wals, [torn_wal]);
        assert_eq!(eng.seq, 1);
        assert_eq!(eng.get_at(b"a", u64::MAX).unwrap(), Some(b"safe".to_vec()));
        assert_eq!(eng.get_at(b"b", u64::MAX).unwrap(), None);
        eng.put(b"c".to_vec(), b"later".to_vec()).unwrap();
        drop(eng);

        let (mut eng, outcome) = reopen(&dir);
        assert_eq!(eng.seq, 2);
        assert_eq!(scan_at(&eng, 2), [kv(b"a", b"safe"), kv(b"c", b"later")]);
        // the torn wal is still there, so it's reported again until a flush deletes it
        assert_eq!(outcome.torn_wals.len(), 1);
        eng.flush().unwrap();
        drop(eng);
        assert_eq!(reopen(&dir).1.torn_wals, []);
    }

    #[test]
    fn reopen_skips_wals_below_log_number_and_keeps_the_manifest_seq() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let old = manifest.take_file_number().unwrap();
        let live = manifest.take_file_number().unwrap();
        // garbage below log_number is never read
        fs::write(wal_path(&dir, old), [0xff; 64]).unwrap();
        let mut writer = LogWriter::create(&wal_path(&dir, live)).unwrap();
        let mut batch = WriteBatch::new();
        batch.put(b"k".to_vec(), b"v".to_vec());
        writer.add_record(&batch.encode(8).unwrap()).unwrap();
        writer.sync().unwrap();
        drop(writer);
        // last_seq 8 is saved without a flush
        let edit = VersionEdit {
            log_number: Some(live),
            ..Default::default()
        };
        manifest.append(edit, 8).unwrap();
        drop(manifest);

        let (mut eng, _) = reopen(&dir);
        assert_eq!(eng.get(b"k").unwrap(), Some(b"v".to_vec()));
        assert_eq!(eng.seq, 8);
        eng.remove(b"k").unwrap();
        assert_eq!(eng.seq, 9);
    }

    #[test]
    fn reopen_with_an_empty_wal_keeps_the_manifest_seq() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let number = manifest.take_file_number().unwrap();
        fs::write(wal_path(&dir, number), []).unwrap();
        let edit = VersionEdit {
            log_number: Some(number),
            ..Default::default()
        };
        manifest.append(edit, 12).unwrap();
        drop(manifest);

        let (mut eng, _) = reopen(&dir);
        assert_eq!(eng.seq, 12);
        eng.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        assert_eq!(eng.seq, 13);
    }

    #[test]
    fn a_missing_wal_at_log_number_fails_open_even_with_newer_wals() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"v".to_vec()).unwrap();
        let first = eng.manifest.log_number().unwrap();
        drop(eng);
        fs::remove_file(wal_path(&dir, first)).unwrap();
        let newer = wal_path(&dir, first + 1);
        fs::write(&newer, []).unwrap();
        assert!(matches!(
            Engine::open(dir.path()),
            Err(EngineError::MissingWal { file_number }) if file_number == first
        ));
        assert!(newer.exists());
    }

    /// A folder with WALs 2, 4 and 6, each holding one put, at seqs 1, 2 and 3
    fn three_wals() -> TempDir {
        let dir = tempdir().unwrap();
        for key in [b"a", b"b", b"c"] {
            let (mut eng, _) = reopen(&dir);
            eng.put(key.to_vec(), b"v".to_vec()).unwrap();
        }
        assert_eq!(wal_numbers(&dir), [2, 4, 6]);
        dir
    }

    /// Checks that open fails with this gap, and only adds its new manifest to the folder
    fn assert_wal_gap(dir: &TempDir, file_number: u64, after: SeqNum, got: SeqNum) {
        let before = names_in(dir);
        let err = Engine::open(dir.path()).err();
        assert!(
            matches!(
                err,
                Some(EngineError::WalGap { file_number: f, after: a, got: g })
                    if (f, a, g) == (file_number, after, got)
            ),
            "got {err:?}"
        );
        let after_open = names_in(dir);
        assert!(before.iter().all(|name| after_open.contains(name)));
        assert_eq!(after_open.len(), before.len() + 1);
    }

    #[test]
    fn a_missing_wal_between_two_others_fails_open_and_deletes_nothing() {
        let dir = three_wals();
        let missing = fs::read(wal_path(&dir, 4)).unwrap();
        fs::remove_file(wal_path(&dir, 4)).unwrap();
        assert_wal_gap(&dir, 6, 1, 3);

        // with the wal back, every write is too
        fs::write(wal_path(&dir, 4), missing).unwrap();
        let (eng, _) = reopen(&dir);
        assert_eq!(eng.seq, 3);
        assert_eq!(scan_at(&eng, 3).len(), 3);
    }

    #[test]
    fn a_saved_batch_cut_off_in_an_older_wal_fails_open() {
        let dir = three_wals();
        let path = wal_path(&dir, 4);
        let bytes = fs::read(&path).unwrap();
        fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
        assert_wal_gap(&dir, 6, 1, 3);
    }

    #[test]
    fn a_gap_before_the_first_batch_fails_open() {
        let dir = three_wals();
        // wal 2 is still there, but its only batch is gone
        fs::write(wal_path(&dir, 2), []).unwrap();
        assert_wal_gap(&dir, 4, 0, 2);
    }

    #[test]
    fn a_missing_wal_is_caught_even_after_a_compaction_saved_a_later_seq() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"v".to_vec()).unwrap(); // seq 1
        eng.flush().unwrap();
        eng.put(b"b".to_vec(), b"v".to_vec()).unwrap(); // seq 2
        drop(eng);
        let (mut eng, _) = reopen(&dir);
        eng.put(b"c".to_vec(), b"v".to_vec()).unwrap(); // seq 3
        let missing = eng.wal.as_ref().unwrap().number();
        eng.compact_all(0).unwrap();
        assert_eq!(eng.manifest.last_seq(), 3);
        drop(eng);
        let (mut eng, _) = reopen(&dir);
        eng.put(b"d".to_vec(), b"v".to_vec()).unwrap(); // seq 4
        let newest = eng.wal.as_ref().unwrap().number();
        drop(eng);

        // nothing is missing yet, so the seqs the compaction saved don't look like a gap
        drop(reopen(&dir));
        fs::remove_file(wal_path(&dir, missing)).unwrap();
        assert_wal_gap(&dir, newest, 2, 4);
    }

    #[test]
    fn a_missing_newest_wal_is_not_noticed() {
        let dir = three_wals();
        fs::remove_file(wal_path(&dir, 6)).unwrap();
        let (eng, _) = reopen(&dir);
        assert_eq!(eng.seq, 2);
        assert_eq!(scan_at(&eng, 2).len(), 2);
    }

    #[test]
    fn a_corrupt_wal_fails_open_and_deletes_nothing() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"v".to_vec()).unwrap();
        let path = wal_path(&dir, eng.manifest.log_number().unwrap());
        drop(eng);
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(&path, &bytes).unwrap();
        let leftover = table(&dir, 99);
        fs::write(&leftover, b"untouched").unwrap();

        assert!(matches!(
            Engine::open(dir.path()),
            Err(EngineError::WalRead { .. })
        ));
        assert_eq!(fs::read(path).unwrap(), bytes);
        assert_eq!(fs::read(leftover).unwrap(), b"untouched");
    }

    #[test]
    fn an_unreadable_wal_fails_open_with_its_number() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"v".to_vec()).unwrap();
        let wal = eng.manifest.log_number().unwrap();
        drop(eng);
        fs::remove_file(wal_path(&dir, wal)).unwrap();
        fs::create_dir(wal_path(&dir, wal)).unwrap();

        assert!(matches!(
            Engine::open(dir.path()),
            Err(EngineError::WalRead { file_number, source: LogReaderError::Io(_) })
                if file_number == wal
        ));
    }

    #[test]
    fn a_wal_record_that_isnt_a_batch_fails_open() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"v".to_vec()).unwrap();
        let next = eng.manifest.take_file_number().unwrap();
        drop(eng);
        let mut writer = LogWriter::create(&wal_path(&dir, next)).unwrap();
        writer.add_record(&[0; 12]).unwrap();
        writer.sync().unwrap();
        drop(writer);

        assert!(matches!(
            Engine::open(dir.path()),
            Err(EngineError::WalDecode { file_number, .. }) if file_number == next
        ));
    }

    #[test]
    fn flush_saves_the_table_and_the_new_log_number_in_one_edit() {
        let (dir, mut eng) = open_engine();
        eng.put(b"hello".to_vec(), b"hi".to_vec()).unwrap();
        let old = eng.manifest.log_number().unwrap();
        let before = manifest_edits(&dir).len();

        assert!(eng.flush().unwrap().cleanup_failures.is_empty());
        let new = eng.wal.as_ref().unwrap().number();
        let edits = manifest_edits(&dir);
        assert_eq!(edits.len(), before + 1);
        let edit = &edits[before];
        assert_eq!(edit.new_files.len(), 1);
        let table_id = edit.new_files[0].file_number;
        assert!(old < table_id && table_id < new);
        assert_eq!(edit.log_number, Some(new));
        assert_eq!(edit.last_seq, Some(1));
        assert_eq!(eng.manifest.log_number(), Some(new));
        assert_eq!(table_numbers(&eng), [table_id]);
        assert!(eng.memtable.is_empty());
        assert!(wal_path(&dir, new).is_file());
        assert!(!wal_path(&dir, old).exists());
        assert_eq!(eng.get(b"hello").unwrap(), Some(b"hi".to_vec()));
    }

    #[test]
    fn empty_flush_keeps_the_wal_and_takes_no_number() {
        let (dir, mut eng) = open_engine();
        let before = names_in(&dir);
        eng.flush().unwrap();
        assert_eq!(names_in(&dir), before);
        assert!(eng.wal.is_none());
        eng.remove(b"x").unwrap();
        assert_eq!(eng.manifest.log_number(), Some(2));

        eng.flush().unwrap();
        let current = eng.wal.as_ref().unwrap().number();
        let before = names_in(&dir);
        let edits = manifest_edits(&dir);
        eng.flush().unwrap();
        assert_eq!(names_in(&dir), before);
        assert_eq!(eng.wal.as_ref().unwrap().number(), current);
        assert_eq!(manifest_edits(&dir), edits);
        assert_eq!(eng.manifest.take_file_number().unwrap(), current + 1);
    }

    #[test]
    fn a_replayed_memtable_can_flush_before_any_new_write() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"1".to_vec()).unwrap();
        let first = eng.manifest.log_number().unwrap();
        drop(eng);
        let (mut eng, _) = reopen(&dir);
        eng.put(b"b".to_vec(), b"2".to_vec()).unwrap();
        let second = eng.wal.as_ref().unwrap().number();
        assert!(second > first);
        drop(eng);

        let (mut eng, _) = reopen(&dir);
        assert!(eng.wal.is_none());
        assert!(!eng.memtable.is_empty());
        eng.flush().unwrap();
        let next = eng.wal.as_ref().unwrap().number();
        assert!(next > second);
        assert_eq!(eng.manifest.log_number(), Some(next));
        assert!(!wal_path(&dir, first).exists());
        assert!(!wal_path(&dir, second).exists());
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert!(eng.memtable.is_empty());
        assert_eq!(eng.seq, 2);
        assert_eq!(eng.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(eng.get(b"b").unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn a_flush_whose_new_wal_name_is_taken_keeps_the_old_wal() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"1".to_vec()).unwrap();
        let old = eng.wal.as_ref().unwrap().number();
        // the table takes old + 1, so the rotation asks for old + 2
        let taken = wal_path(&dir, old + 2);
        fs::write(&taken, b"taken").unwrap();
        let edits = manifest_edits(&dir);
        assert!(matches!(
            eng.flush(),
            Err(EngineError::Wal(WalError::Io(e))) if e.kind() == ErrorKind::AlreadyExists
        ));
        assert_eq!(fs::read(&taken).unwrap(), b"taken");
        assert_eq!(manifest_edits(&dir), edits);
        assert!(live_tables(&eng).is_empty());
        assert_eq!(eng.wal.as_ref().unwrap().number(), old);
        assert_eq!(eng.get(b"a").unwrap(), Some(b"1".to_vec()));
        fs::remove_file(taken).unwrap();
        eng.put(b"b".to_vec(), b"2".to_vec()).unwrap();
        drop(eng);
        let (eng, _) = reopen(&dir);
        assert_eq!(eng.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(eng.get(b"b").unwrap(), Some(b"2".to_vec()));
    }

    #[test]
    fn a_flush_whose_edit_cant_be_saved_keeps_the_old_log_number() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"old".to_vec()).unwrap();
        let old = eng.manifest.log_number().unwrap();
        eng.manifest.break_log();
        assert!(matches!(eng.flush(), Err(EngineError::Manifest(_))));
        let new = eng.wal.as_ref().unwrap().number();
        assert!(new > old);
        assert_eq!(eng.manifest.log_number(), Some(old));
        assert!(live_tables(&eng).is_empty());
        assert!(!eng.memtable.is_empty());
        let old_bytes = fs::read(wal_path(&dir, old)).unwrap();
        eng.put(b"a".to_vec(), b"new".to_vec()).unwrap();
        assert_eq!(fs::read(wal_path(&dir, old)).unwrap(), old_bytes);
        assert!(fs::metadata(wal_path(&dir, new)).unwrap().len() > 0);
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert!(live_tables(&eng).is_empty());
        assert_eq!(eng.get_at(b"a", 1).unwrap(), Some(b"old".to_vec()));
        assert_eq!(eng.get(b"a").unwrap(), Some(b"new".to_vec()));
        assert_eq!(eng.seq, 2);
    }

    #[test]
    fn a_retried_flush_deletes_both_old_wals() {
        let (dir, mut eng) = open_engine();
        eng.put(b"a".to_vec(), b"1".to_vec()).unwrap();
        let first = eng.manifest.log_number().unwrap();
        eng.manifest.break_log();
        assert!(matches!(eng.flush(), Err(EngineError::Manifest(_))));
        let second = eng.wal.as_ref().unwrap().number();
        assert!(second > first);
        eng.remove(b"a").unwrap();
        eng.flush().unwrap();
        let third = eng.wal.as_ref().unwrap().number();
        assert!(third > second);
        assert!(!wal_path(&dir, first).exists());
        assert!(!wal_path(&dir, second).exists());
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert_eq!(eng.manifest.log_number(), Some(third));
        assert!(eng.memtable.is_empty());
        assert_eq!(eng.get_at(b"a", 1).unwrap(), Some(b"1".to_vec()));
        assert_eq!(eng.get(b"a").unwrap(), None);
    }

    /// Rebuilds the disk after a crash in a flush's manifest sync, with its edit saved or torn
    fn crash_during_the_flush_edit(torn: bool) {
        let (dir, mut eng) = open_engine();
        eng.put(b"hello".to_vec(), b"hi".to_vec()).unwrap();
        let first = eng.manifest.log_number().unwrap();
        let old_path = wal_path(&dir, first);
        let old_bytes = fs::read(&old_path).unwrap();
        let manifest = current_manifest(&dir);
        let offset = fs::metadata(&manifest).unwrap().len();
        eng.flush().unwrap();
        let table_id = table_numbers(&eng)[0];
        let next = eng.wal.as_ref().unwrap().number();
        assert!(next > first);
        eng.put(b"later".to_vec(), b"yes".to_vec()).unwrap();
        drop(eng);

        fs::write(&old_path, old_bytes).unwrap();
        if torn {
            let len = fs::metadata(&manifest).unwrap().len();
            assert!(len > offset);
            fs::OpenOptions::new()
                .write(true)
                .open(&manifest)
                .unwrap()
                .set_len(len - 1)
                .unwrap();
        }
        let (eng, outcome) = reopen(&dir);
        assert_eq!(outcome.torn_manifest_tail, torn.then_some(offset));
        assert_eq!(eng.seq, 2);
        assert_eq!(eng.get(b"hello").unwrap(), Some(b"hi".to_vec()));
        assert_eq!(eng.get(b"later").unwrap(), Some(b"yes".to_vec()));
        assert!(wal_path(&dir, next).is_file());
        if torn {
            assert_eq!(eng.manifest.log_number(), Some(first));
            assert!(live_tables(&eng).is_empty());
            assert_eq!(eng.memtable.iter().count(), 2);
            assert!(old_path.is_file());
            assert!(!table(&dir, table_id).exists());
        } else {
            assert_eq!(eng.manifest.log_number(), Some(next));
            assert_eq!(table_numbers(&eng), [table_id]);
            assert_eq!(eng.memtable.iter().count(), 1);
            assert!(!old_path.exists());
        }
    }

    #[test]
    fn a_crash_after_the_flush_edit_replays_only_the_later_write() {
        crash_during_the_flush_edit(false);
    }

    #[test]
    fn a_crash_mid_flush_edit_replays_both_wals_and_deletes_the_table() {
        crash_during_the_flush_edit(true);
    }

    #[test]
    fn flush_reports_old_wals_it_could_not_delete() {
        let (dir, mut eng) = open_engine();
        eng.put(b"key".to_vec(), b"value".to_vec()).unwrap();
        // a folder with a wal name makes remove_file fail
        let blocked = wal_path(&dir, eng.manifest.take_file_number().unwrap());
        fs::create_dir(&blocked).unwrap();
        let outcome = eng.flush().unwrap();
        assert!(
            outcome
                .cleanup_failures
                .iter()
                .any(|(path, _)| path == &blocked)
        );
        assert!(eng.memtable.is_empty());
        assert_eq!(eng.get(b"key").unwrap(), Some(b"value".to_vec()));
        drop(eng);
        let (eng, outcome) = reopen(&dir);
        assert!(
            outcome
                .cleanup_failures
                .iter()
                .any(|(path, _)| path == &blocked)
        );
        assert_eq!(eng.get(b"key").unwrap(), Some(b"value".to_vec()));
    }

    #[test]
    fn compaction_keeps_the_log_number_and_unflushed_writes() {
        let (dir, mut eng) = open_engine();
        for key in [b"a", b"b"] {
            eng.put(key.to_vec(), b"stored".to_vec()).unwrap();
            eng.flush().unwrap();
        }
        eng.put(b"c".to_vec(), b"pending".to_vec()).unwrap();
        let active = eng.wal.as_ref().unwrap().number();
        eng.compact_all(eng.seq).unwrap();
        assert_eq!(eng.manifest.log_number(), Some(active));
        assert!(wal_path(&dir, active).is_file());
        drop(eng);

        let (eng, _) = reopen(&dir);
        assert_eq!(eng.get(b"c").unwrap(), Some(b"pending".to_vec()));
        assert_eq!(eng.seq, 3);
    }

    #[test]
    fn a_flush_whose_table_cant_be_created_keeps_the_wal() {
        let (dir, mut eng) = open_engine();
        eng.put(b"k".to_vec(), b"v".to_vec()).unwrap();
        let old = eng.wal.as_ref().unwrap().number();
        let taken = table(&dir, old + 1);
        fs::write(&taken, b"taken").unwrap();
        let before = names_in(&dir);
        assert!(matches!(eng.flush(), Err(EngineError::Build(_))));
        assert_eq!(eng.manifest.log_number(), Some(old));
        assert_eq!(eng.wal.as_ref().unwrap().number(), old);
        assert_eq!(names_in(&dir), before);
        assert_eq!(fs::read(taken).unwrap(), b"taken");
        assert_eq!(eng.get(b"k").unwrap(), Some(b"v".to_vec()));
        assert!(live_tables(&eng).is_empty());
    }

    #[test]
    fn a_first_wal_that_cant_be_saved_is_retried_with_a_fresh_one() {
        let (dir, mut eng) = open_engine();
        eng.manifest.break_log();
        assert!(eng.put(b"a".to_vec(), b"1".to_vec()).is_err());
        assert_eq!(wal_numbers(&dir), [2]);

        eng.put(b"a".to_vec(), b"1".to_vec()).unwrap();
        let wal = eng.manifest.log_number().unwrap();
        assert!(wal > 2);
        assert_eq!(wal_numbers(&dir), [2, wal]);
        assert_eq!(eng.seq, 1);
        drop(eng);

        let (eng, outcome) = reopen(&dir);
        assert!(outcome.cleanup_failures.is_empty());
        assert_eq!(wal_numbers(&dir), [wal]);
        assert_eq!(eng.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(eng.seq, 1);
    }

    #[test]
    fn a_torn_tail_in_an_older_wal_does_not_stop_replay() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let older = manifest.take_file_number().unwrap();
        let newer = manifest.take_file_number().unwrap();
        let mut kept = WriteBatch::new();
        kept.put(b"a".to_vec(), b"1".to_vec());
        let mut torn = WriteBatch::new();
        torn.put(b"b".to_vec(), b"lost".to_vec());
        let mut later = WriteBatch::new();
        later.put(b"c".to_vec(), b"3".to_vec());

        let mut writer = LogWriter::create(&wal_path(&dir, older)).unwrap();
        writer.add_record(&kept.encode(1).unwrap()).unwrap();
        let torn_start = fs::metadata(wal_path(&dir, older)).unwrap().len();
        writer.add_record(&torn.encode(2).unwrap()).unwrap();
        writer.sync().unwrap();
        drop(writer);
        let file = fs::OpenOptions::new()
            .write(true)
            .open(wal_path(&dir, older))
            .unwrap();
        file.set_len(file.metadata().unwrap().len() - 1).unwrap();
        drop(file);

        let mut writer = LogWriter::create(&wal_path(&dir, newer)).unwrap();
        writer.add_record(&later.encode(2).unwrap()).unwrap();
        writer.sync().unwrap();
        drop(writer);
        let edit = VersionEdit {
            log_number: Some(older),
            ..Default::default()
        };
        manifest.append(edit, 0).unwrap();
        drop(manifest);

        let (eng, outcome) = reopen(&dir);
        // only the older wal is torn
        assert_eq!(
            outcome.torn_wals,
            [TornWal {
                file_number: older,
                offset: torn_start
            }]
        );
        assert_eq!(eng.seq, 2);
        assert_eq!(scan_at(&eng, 2), [kv(b"a", b"1"), kv(b"c", b"3")]);
        assert_eq!(eng.get(b"b").unwrap(), None);
    }
}
