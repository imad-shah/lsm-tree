//! The manifest is the engine's record of which tables are live. It's saved in the data folder
//! and survives restarts, so after a crash the engine knows which `.sst` files to open and
//! which ones are leftovers
//!
//! It also keeps two counters: the next free file number, and the last seq handed out. A file
//! number is never handed out twice while the engine is open.
//!
//! A restart skips every number that a saved edit used up or that's still on a file. Only numbers
//! from failed work that was already deleted can come back, so a new table can never land on top
//! of an old file.
//!
//! Once the engine has a WAL, the manifest also saves `log_number`, the oldest WAL recovery
//! has to replay. A flush moves it forward in the same edit that adds its table, so the
//! table and the WALs it replaces are never both read, and never both skipped
//!
//! Every flush or compaction saves its change with [`Manifest::append`] as one
//! [`VersionEdit`]. Once `append` returns `Ok`, the change survives a crash. The manifest file
//! is a log of these edits, and [`Manifest::open`] replays them from the start to get the live
//! tables back
//!
//! Example:
//! 1. a new folder
//! 2. the first write, which creates WAL 2
//! 3. a flush that writes table 3 with seqs up to 8, and switches to WAL 4
//! 4. a compaction that rewrites table 3 as table 5
//!
//! The manifest file ends up with four edits:
//!
//! ```text
//! MANIFEST-000001
//!
//! edit  written by  what it says                      live tables after it
//! 0     open        next file number 2, last seq 0    none
//!
//! 1     write       log number 2                      none
//!                   next file number 3, last seq 0
//!
//! 2     flush       add table 3, log number 4         3
//!                   next file number 5, last seq 8
//!
//! 3     compaction  delete table 3, add table 5       5
//!                   next file number 6, last seq 8
//! ```
//!
//! A new folder's first manifest takes file number 1 and the first WAL takes 2, which is why the
//! first table is 3.
//!
//! Every open starts a new manifest. Its first edit is a snapshot of the whole state, so the
//! new file doesn't need anything from the old one. A small file called `CURRENT` names the
//! manifest that's in use. Reopening the folder above gives:
//!
//! ```text
//! data folder
//! ├── CURRENT            "MANIFEST-000006\n"
//! ├── MANIFEST-000001    the old manifest, never read again
//! ├── MANIFEST-000006    edit 0: add table 5, log number 4, next file number 7, last seq 8
//! ├── 000003.sst         not live anymore, safe to delete if it's still there
//! ├── 000004.wal         the oldest WAL to replay
//! └── 000005.sst         live
//! ```
//!
//! When `append` fails, the edit doesn't take effect and the engine keeps running. The next
//! `append` starts a new manifest first, then writes its edit there
//!
//! Note: the manifest never deletes anything. Old manifests and tables that aren't in
//! [`Manifest::files`] stay in the folder until the caller cleans them up, and
//! [`filenames::parse`] tells which file is which

use crate::{
    disk::{self, DiskFile},
    engine::{
        filenames::{self, CURRENT, CURRENT_TEMP, FileKind, manifest_name},
        version_edit::{FileMeta, VersionEdit, VersionEditDecodeError},
    },
    keys::SeqNum,
    log::{
        reader::{LogReader, LogReaderError},
        writer::LogWriter,
    },
};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// Errors from [`Manifest::open`] and [`Manifest::append`]
#[derive(Debug)]
pub(crate) enum ManifestError {
    /// Reading or writing a file in the data folder failed
    Io(io::Error),
    /// The old manifest is damaged
    Log(LogReaderError),
    /// A record read back fine but isn't a valid edit
    Decode(VersionEditDecodeError),
    /// There are tables or WALs but no `CURRENT`
    MissingCurrent,
    /// `CURRENT` holds something other than a manifest name and a newline
    BadCurrent,
    /// The manifest `CURRENT` names doesn't start with a whole snapshot. The snapshot is synced
    /// before `CURRENT` points at it, so a crash can't cause this and the file is damaged
    MissingSnapshot,
    FileNumberOverflow,
}

impl From<io::Error> for ManifestError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<VersionEditDecodeError> for ManifestError {
    fn from(value: VersionEditDecodeError) -> Self {
        Self::Decode(value)
    }
}

/// The live tables and counters for one data folder, saved in a manifest file
pub(crate) struct Manifest {
    /// The data folder
    dir: PathBuf,
    /// Writes edits into this run's manifest. `None` after a failed append, until the next
    /// append starts a new manifest
    lw: Option<LogWriter>,
    /// What every edit so far adds up to
    state: LiveState,
    /// File number of the manifest this run writes edits into
    manifest_number: u64,
}

/// What [`Manifest::open`] gives back
pub(crate) struct ManifestOpen {
    /// The opened manifest
    pub(crate) manifest: Manifest,
    /// `Some(offset)` when the old manifest's last edit was cut short by a crash and dropped.
    /// Its `append` never returned, so no caller was told it was saved. `offset` is where the
    /// cut edit starts in the old file
    pub(crate) torn_tail: Option<u64>,
}

/// What [`Manifest::scan`] found in the data folder
struct ScanResult {
    /// Highest table, WAL, or manifest number, `0` when there are none
    highest: u64,
    /// Whether there's at least one table or WAL
    has_data_files: bool,
}

impl Manifest {
    /// Attempts to open the manifest in `dir`
    ///
    /// If `dir` is missing, it's created and synced into its parent folder. A `dir` from an earlier run gives back all of its
    /// metadata: live tables, file number counter, and last sequence. Regardless, this writes
    /// into a brand new manifest and makes `CURRENT` point at it
    ///
    /// If a crash cut the old manifest's last edit short, [`ManifestOpen::torn_tail`] says
    /// where
    ///
    /// # Errors
    ///
    /// - [`ManifestError::Io`] if the folder or a file in it can't be read or written
    /// - [`ManifestError::MissingCurrent`] if the folder has tables but no `CURRENT`. Starting
    ///   fresh there would lose track of every table
    /// - [`ManifestError::BadCurrent`] if `CURRENT` doesn't hold a manifest name and a newline
    /// - [`ManifestError::MissingSnapshot`] if the old manifest doesn't start with a whole
    ///   snapshot. Going on without it would lose track of every table too
    /// - [`ManifestError::Log`] if the old manifest is damaged anywhere other than a cut-off
    ///   last edit
    /// - [`ManifestError::Decode`] if a record reads back fine but isn't a valid edit
    pub(crate) fn open(dir: &Path) -> Result<ManifestOpen, ManifestError> {
        // make sure the folder exists
        super::create_dir_synced(dir)?;
        // check which numbers are taken, and if there are tables
        let scan = Manifest::scan(dir)?;
        // rebuild the state from the manifest, if there is one
        let mut state = LiveState::new();
        let torn_tail = match fs::read(dir.join(CURRENT)) {
            Ok(current) => Manifest::replay(dir, &current, &mut state)?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                // if there's no `CURRENT` but scan revealed tables,
                // starting fresh would delete them, so throw an error
                if scan.has_data_files {
                    return Err(ManifestError::MissingCurrent);
                }
                // if there's no `CURRENT` and no tables, this is a new folder
                None
            }
            Err(e) => return Err(e.into()),
        };
        // skip every number already on disk
        let next = scan
            .highest
            .checked_add(1)
            .ok_or(ManifestError::FileNumberOverflow)?;
        state.next_file_number = state.next_file_number.max(next);
        // switch to a clean manifest for this run
        let (manifest_number, lw) = Manifest::start_new_manifest(dir, &mut state)?;
        let dir = dir.to_path_buf();
        Ok(ManifestOpen {
            manifest: Manifest {
                dir,
                lw: Some(lw),
                state,
                manifest_number,
            },
            torn_tail,
        })
    }

    /// Applies every edit in the manifest that `current` names to `state`
    ///
    /// `current` is what `CURRENT` holds. It returns the torn tail offset, same as
    /// [`Manifest::open`]
    fn replay(
        dir: &Path,
        current: &[u8],
        state: &mut LiveState,
    ) -> Result<Option<u64>, ManifestError> {
        let mut torn_tail = None;
        let mut has_snapshot = false;
        // bytes that aren't UTF-8 can't be a manifest name either
        let name = str::from_utf8(current)
            .ok()
            .and_then(|text| text.strip_suffix('\n'))
            .ok_or(ManifestError::BadCurrent)?;
        let Some(FileKind::Manifest(_)) = filenames::parse(name) else {
            return Err(ManifestError::BadCurrent);
        };
        let lr = LogReader::open(&dir.join(name))?;
        for record in lr {
            match record {
                Ok(bytes) => {
                    let edit = VersionEdit::decode(&bytes)?;
                    // the first edit is the snapshot, and it always has both counters
                    if !has_snapshot && (edit.next_file_number.is_none() || edit.last_seq.is_none())
                    {
                        return Err(ManifestError::MissingSnapshot);
                    }
                    has_snapshot = true;
                    state.apply(edit);
                }
                // a torn tail is always the reader's last item, so the state so far is final
                Err(LogReaderError::TornTail { offset }) => torn_tail = Some(offset),
                // a failed read isn't damage, so it's reported
                Err(LogReaderError::Io(e)) => return Err(ManifestError::Io(e)),
                Err(e) => return Err(ManifestError::Log(e)),
            }
        }
        // without a snapshot the state is still empty, and opening with it would delete every table
        if !has_snapshot {
            return Err(ManifestError::MissingSnapshot);
        }
        Ok(torn_tail)
    }

    /// Finds the highest file number in `dir`, and whether there are any tables or WALs
    ///
    /// Files the engine didn't name are skipped
    fn scan(dir: &Path) -> Result<ScanResult, ManifestError> {
        let mut highest = 0;
        let mut has_data_files = false;
        for entry in fs::read_dir(dir)? {
            let Some(kind) = entry?.file_name().to_str().and_then(filenames::parse) else {
                continue;
            };
            match kind {
                FileKind::SsTable(n) | FileKind::Wal(n) => {
                    has_data_files = true;
                    highest = highest.max(n);
                }
                FileKind::Manifest(n) => {
                    highest = highest.max(n);
                }
                _ => {}
            }
        }
        Ok(ScanResult {
            highest,
            has_data_files,
        })
    }

    /// Hands out the next file number, which isn't given out again while the engine is open
    pub(crate) fn take_file_number(&mut self) -> Result<u64, ManifestError> {
        self.state.take_file_number()
    }

    /// The live tables, in the order their edits added them
    pub(crate) fn files(&self) -> &[FileMeta] {
        &self.state.files
    }

    /// The last seq handed out, as of the last saved edit
    pub(crate) fn last_seq(&self) -> SeqNum {
        self.state.last_seq
    }

    /// File number of the manifest this run writes edits into
    ///
    /// When cleaning up, we only delete manifests with a lower number
    pub(crate) fn manifest_number(&self) -> u64 {
        self.manifest_number
    }

    /// The oldest WAL that recovery has to replay. `None` until the first WAL is saved
    pub(crate) fn log_number(&self) -> Option<u64> {
        self.state.log_number
    }

    /// Saves one flush or compaction for good
    ///
    /// Only fill in the edit's `deleted_files` and `new_files`. `append` sets its
    /// `next_file_number` to the current counter and its `last_seq` to `last_seq`, replacing
    /// whatever was there
    ///
    /// Once this returns `Ok`, the edit survives a crash, and [`Manifest::files`] and
    /// [`Manifest::last_seq`] include it
    ///
    /// # Errors
    ///
    /// Returns [`ManifestError::Io`] if writing or syncing fails. The edit doesn't take effect,
    /// so a retry needs a fresh file number. The next call starts a new manifest before writing
    /// its own edit
    pub(crate) fn append(
        &mut self,
        mut edit: VersionEdit,
        last_seq: SeqNum,
    ) -> Result<(), ManifestError> {
        // None means the last append failed, so switch to a new manifest first
        let lw = match self.lw.as_mut() {
            Some(w) => w,
            None => {
                let (manifest_number, w) =
                    Manifest::start_new_manifest(&self.dir, &mut self.state)?;
                self.manifest_number = manifest_number;
                self.lw.insert(w)
            }
        };

        edit.next_file_number = Some(self.state.next_file_number);
        edit.last_seq = Some(last_seq);

        if let Err(e) = lw.add_record(&edit.encode()).and_then(|()| lw.sync()) {
            // if we failed either adding the record or syncing to disk, this writer is retired,
            // the next append starts a new manifest with a fresh writer
            self.lw = None;
            return Err(e.into());
        }

        // only apply the changes back to the in-memory representation once everything
        // has been flushed to disk
        self.state.apply(edit);

        Ok(())
    }

    /// Writes a new manifest that starts with a snapshot of `state`, then points `CURRENT`
    /// at it
    ///
    /// Returns the new manifest's file number and its writer
    ///
    /// The manifest's own file number comes out of `state`. If a crash hits before `CURRENT`
    /// switches, the next open still reads the old manifest, and `scan` sees the new one's
    /// number so it's never reused
    fn start_new_manifest(
        dir: &Path,
        state: &mut LiveState,
    ) -> Result<(u64, LogWriter), ManifestError> {
        // take the number first, so the snapshot's counter is already past it
        let number = state.take_file_number()?;
        let name = manifest_name(number);
        let mut lw = LogWriter::create(&dir.join(&name))?;
        lw.add_record(&state.snapshot().encode())?;
        lw.sync()?;

        // only switch once the manifest is synced
        Manifest::set_current(dir, &name)?;

        Ok((number, lw))
    }

    /// Points `CURRENT` at the manifest called `name`
    ///
    /// `CURRENT` is replaced in one step, so after a crash it names either the old manifest or
    /// this one. A `CURRENT.tmp` left by an earlier crash is overwritten
    fn set_current(dir: &Path, name: &str) -> io::Result<()> {
        let mut f = DiskFile::create(&dir.join(CURRENT_TEMP))?;
        f.write_all(format!("{name}\n").as_bytes())?;
        f.sync_all()?;

        // the rename is the switch
        disk::rename(&dir.join(CURRENT_TEMP), &dir.join(CURRENT))?;
        // sync the folder so the rename itself survives a crash
        disk::sync_dir(dir)?;
        Ok(())
    }
}

/// A current state including all of the edits
///
/// Tracks live tables, next file number, and last sequence
struct LiveState {
    /// Live tables, in the order they were added
    files: Vec<FileMeta>,
    /// The number [`LiveState::take_file_number`] hands out next
    next_file_number: u64,
    /// The last seq handed out
    last_seq: SeqNum,
    /// Oldest WAL that recovery must replay
    log_number: Option<u64>,
}

impl LiveState {
    /// The state of a new folder, with no tables and numbers starting at 1
    fn new() -> Self {
        Self {
            files: Vec::new(),
            next_file_number: 1,
            last_seq: 0,
            log_number: None,
        }
    }

    /// Returns the next file number and moves the counter past it
    fn take_file_number(&mut self) -> Result<u64, ManifestError> {
        let number = self.next_file_number;
        self.next_file_number = number
            .checked_add(1)
            .ok_or(ManifestError::FileNumberOverflow)?;
        Ok(number)
    }

    /// Takes any counter `edit` carries, removes its deleted files, then adds its new ones at
    /// the end
    ///
    /// Deletes have to go first, because a table that moves to another level in one edit needs
    /// to be removed from its old level first
    fn apply(&mut self, edit: VersionEdit) {
        if let Some(next) = edit.next_file_number {
            self.next_file_number = next;
        }
        if let Some(last_seq) = edit.last_seq {
            self.last_seq = last_seq;
        }
        if let Some(log) = edit.log_number {
            self.log_number = Some(log);
        }
        self.files.retain(|file| {
            !edit.deleted_files.iter().any(|deleted| {
                deleted.level == file.level && deleted.file_number == file.file_number
            })
        });
        self.files.extend(edit.new_files);
    }

    /// One edit that holds the whole state, so a new manifest doesn't need the old one
    fn snapshot(&self) -> VersionEdit {
        VersionEdit {
            next_file_number: Some(self.next_file_number),
            last_seq: Some(self.last_seq),
            new_files: self.files.clone(),
            deleted_files: Vec::new(),
            log_number: self.log_number,
        }
    }
}

#[cfg(test)]
impl Manifest {
    /// Makes the next append fail, like a full disk would
    pub(crate) fn break_log(&mut self) {
        self.lw.as_mut().unwrap().fail();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::version_edit::DeletedFile;
    use crate::test_util::ikey;
    use tempfile::tempdir;

    /// A level 0 table of 2300 bytes holding `banana@6` to `plum@8`
    fn table(file_number: u64) -> FileMeta {
        FileMeta {
            file_number,
            level: 0,
            file_size: 2300,
            smallest: ikey(b"banana", 6),
            largest: ikey(b"plum", 8),
            min_seq: 6,
            max_seq: 8,
        }
    }

    /// An edit that only adds `files`
    fn add(files: Vec<FileMeta>) -> VersionEdit {
        VersionEdit {
            new_files: files,
            ..Default::default()
        }
    }

    /// What `CURRENT` in `dir` holds
    fn read_current(dir: &Path) -> String {
        fs::read_to_string(dir.join("CURRENT")).unwrap()
    }

    /// Overwrites `CURRENT` so it holds exactly `text`
    fn write_current(dir: &Path, text: &str) {
        fs::write(dir.join("CURRENT"), text).unwrap();
    }

    /// Every edit in the manifest called `name` inside `dir` read from the file
    fn edits_on_disk(dir: &Path, name: &str) -> Vec<VersionEdit> {
        LogReader::open(&dir.join(name))
            .unwrap()
            .map(|record| VersionEdit::decode(&record.unwrap()).unwrap())
            .collect()
    }

    /// The names of every file in `dir`, sorted
    fn names_in(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    /// A manifest with table 2 flushed at seq 8, where the next write fails like a full disk would
    fn manifest_with_a_broken_log(dir: &Path) -> Manifest {
        let mut manifest = Manifest::open(dir).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        manifest.break_log();
        manifest
    }

    #[test]
    fn live_tables_survive_a_flush_a_compaction_and_a_restart() {
        let dir = tempdir().unwrap();

        let ManifestOpen {
            mut manifest,
            torn_tail,
        } = Manifest::open(dir.path()).unwrap();
        assert_eq!(torn_tail, None);
        assert!(manifest.files().is_empty());
        assert_eq!(manifest.last_seq(), 0);

        // a flush writes table 2, and the last seq handed out is 8
        let flushed = manifest.take_file_number().unwrap();
        assert_eq!(flushed, 2);
        let flush = VersionEdit {
            new_files: vec![table(flushed)],
            ..Default::default()
        };
        manifest.append(flush, 8).unwrap();
        assert_eq!(manifest.files(), [table(2)]);

        // a compaction rewrites table 2 as table 3. no new writes, so last seq is still 8
        let compacted = manifest.take_file_number().unwrap();
        assert_eq!(compacted, 3);
        let compaction = VersionEdit {
            deleted_files: vec![DeletedFile {
                level: 0,
                file_number: flushed,
            }],
            new_files: vec![table(compacted)],
            ..Default::default()
        };
        manifest.append(compaction, 8).unwrap();
        assert_eq!(manifest.files(), [table(3)]);

        // the process exits
        drop(manifest);

        // opening again replays the edits and gets the same list back
        let ManifestOpen {
            mut manifest,
            torn_tail,
        } = Manifest::open(dir.path()).unwrap();
        assert_eq!(torn_tail, None);
        assert_eq!(manifest.files(), [table(3)]);
        assert_eq!(manifest.last_seq(), 8);

        // every open starts a new manifest, which took number 4, so the next table gets 5
        assert_eq!(read_current(dir.path()), "MANIFEST-000004\n");
        assert_eq!(manifest.take_file_number().unwrap(), 5);
    }

    #[test]
    fn open_on_a_fresh_dir_writes_manifest_1_and_points_current_at_it() {
        let dir = tempdir().unwrap();
        let ManifestOpen {
            manifest,
            torn_tail,
        } = Manifest::open(dir.path()).unwrap();

        assert_eq!(torn_tail, None);
        assert!(manifest.files().is_empty());
        assert_eq!(manifest.last_seq(), 0);
        // CURRENT.tmp was renamed, so it's gone
        assert_eq!(names_in(dir.path()), ["CURRENT", "MANIFEST-000001"]);
        assert_eq!(read_current(dir.path()), "MANIFEST-000001\n");
        assert_eq!(manifest.manifest_number(), 1);
    }

    #[test]
    fn open_creates_the_dir_if_it_is_missing() {
        let dir = tempdir().unwrap();
        let db = dir.path().join("data").join("db");
        Manifest::open(&db).unwrap();
        assert_eq!(names_in(&db), ["CURRENT", "MANIFEST-000001"]);
    }

    #[test]
    fn open_fails_when_the_dir_path_is_a_file() {
        let dir = tempdir().unwrap();
        let not_a_dir = dir.path().join("notes.txt");
        fs::write(&not_a_dir, b"hello").unwrap();
        assert!(matches!(
            Manifest::open(&not_a_dir),
            Err(ManifestError::Io(_))
        ));
    }

    #[test]
    fn a_new_manifest_starts_with_a_snapshot_of_the_state() {
        let dir = tempdir().unwrap();
        Manifest::open(dir.path()).unwrap();
        let snapshot = VersionEdit {
            next_file_number: Some(2),
            last_seq: Some(0),
            ..Default::default()
        };
        assert_eq!(edits_on_disk(dir.path(), "MANIFEST-000001"), [snapshot]);
    }

    #[test]
    fn reopening_an_empty_db_starts_manifest_2() {
        let dir = tempdir().unwrap();
        drop(Manifest::open(dir.path()).unwrap());

        let ManifestOpen {
            mut manifest,
            torn_tail,
        } = Manifest::open(dir.path()).unwrap();
        assert_eq!(torn_tail, None);
        assert!(manifest.files().is_empty());
        assert_eq!(manifest.last_seq(), 0);
        assert_eq!(read_current(dir.path()), "MANIFEST-000002\n");
        assert_eq!(manifest.manifest_number(), 2);
        assert_eq!(manifest.take_file_number().unwrap(), 3);
    }

    #[test]
    fn reopen_writes_a_snapshot_into_the_new_manifest_and_leaves_the_old_one() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        drop(manifest);

        Manifest::open(dir.path()).unwrap();
        assert_eq!(
            names_in(dir.path()),
            ["CURRENT", "MANIFEST-000001", "MANIFEST-000003"]
        );
        // one edit holds the whole state, so the new manifest doesn't need the old one
        let snapshot = VersionEdit {
            next_file_number: Some(4),
            last_seq: Some(8),
            new_files: vec![table(2)],
            ..Default::default()
        };
        assert_eq!(edits_on_disk(dir.path(), "MANIFEST-000003"), [snapshot]);
    }

    #[test]
    fn appends_after_a_reopen_go_into_the_new_manifest() {
        let dir = tempdir().unwrap();
        drop(Manifest::open(dir.path()).unwrap());
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 5).unwrap();
        drop(manifest);

        assert_eq!(edits_on_disk(dir.path(), "MANIFEST-000001").len(), 1);
        assert_eq!(edits_on_disk(dir.path(), "MANIFEST-000002").len(), 2);
        let manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(manifest.files(), [table(3)]);
        assert_eq!(manifest.last_seq(), 5);
    }

    #[test]
    fn a_torn_last_edit_is_dropped_and_its_offset_reported() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        let flushed = manifest.take_file_number().unwrap();
        // the table made it to disk, then the crash hit while its edit was being written
        fs::write(dir.path().join("000003.sst"), b"").unwrap();
        manifest.append(add(vec![table(flushed)]), 12).unwrap();
        drop(manifest);
        let path = dir.path().join("MANIFEST-000001");
        let len = fs::metadata(&path).unwrap().len();
        fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_len(len - 3)
            .unwrap();

        let ManifestOpen {
            mut manifest,
            torn_tail,
        } = Manifest::open(dir.path()).unwrap();
        // 25 byte snapshot record + 93 byte record for table 2, so table 3's starts at 118
        assert_eq!(torn_tail, Some(118));
        assert_eq!(manifest.files(), [table(2)]);
        assert_eq!(manifest.last_seq(), 8);
        // 000003.sst is still on disk, so 3 is used. the new manifest took 4
        assert_eq!(manifest.take_file_number().unwrap(), 5);
    }

    #[test]
    fn a_damaged_snapshot_fails_open_and_changes_nothing() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        drop(manifest);
        // the reopen leaves a manifest that only holds a snapshot
        drop(Manifest::open(dir.path()).unwrap());
        let path = dir.path().join("MANIFEST-000003");
        let good = fs::read(&path).unwrap();
        let before = names_in(dir.path());

        // every way to cut the snapshot short, from an empty file to one missing byte
        let mut damaged: Vec<Vec<u8>> = (0..good.len()).map(|len| good[..len].to_vec()).collect();
        damaged.push(vec![0; good.len()]);
        // one flipped bit in the record's length, so it runs past the end of the file
        let mut long = good.clone();
        long[5] ^= 0x80;
        damaged.push(long);

        for bytes in damaged {
            fs::write(&path, &bytes).unwrap();
            let result = Manifest::open(dir.path());
            assert!(
                matches!(result, Err(ManifestError::MissingSnapshot)),
                "got {:?} for {bytes:?}",
                result.as_ref().err()
            );
            assert_eq!(names_in(dir.path()), before);
            assert_eq!(read_current(dir.path()), "MANIFEST-000003\n");
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }

        fs::write(&path, &good).unwrap();
        let manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(manifest.files(), [table(2)]);
    }

    #[test]
    fn a_first_edit_without_both_counters_fails_open() {
        let no_counters = add(vec![table(2)]);
        let no_last_seq = VersionEdit {
            next_file_number: Some(3),
            ..no_counters.clone()
        };
        let no_file_number = VersionEdit {
            last_seq: Some(8),
            ..no_counters.clone()
        };
        for first in [no_counters, no_last_seq, no_file_number] {
            let dir = tempdir().unwrap();
            let mut log = LogWriter::create(&dir.path().join("MANIFEST-000001")).unwrap();
            log.add_record(&first.encode()).unwrap();
            write_current(dir.path(), "MANIFEST-000001\n");

            assert!(matches!(
                Manifest::open(dir.path()),
                Err(ManifestError::MissingSnapshot)
            ));
        }
    }

    #[test]
    fn a_file_number_too_big_to_count_past_fails_open_and_changes_nothing() {
        for number in [u64::MAX - 1, u64::MAX] {
            let dir = tempdir().unwrap();
            drop(Manifest::open(dir.path()).unwrap());
            fs::write(dir.path().join(filenames::table_name(number)), b"").unwrap();
            let before = names_in(dir.path());
            assert!(matches!(
                Manifest::open(dir.path()),
                Err(ManifestError::FileNumberOverflow)
            ));
            assert_eq!(names_in(dir.path()), before);
        }
    }

    #[test]
    fn a_leftover_table_the_manifest_never_heard_of_still_uses_up_its_number() {
        let dir = tempdir().unwrap();
        drop(Manifest::open(dir.path()).unwrap());
        fs::write(dir.path().join("000009.sst"), b"").unwrap();

        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert!(manifest.files().is_empty());
        assert_eq!(read_current(dir.path()), "MANIFEST-000010\n");
        assert_eq!(manifest.take_file_number().unwrap(), 11);
        assert!(dir.path().join("000009.sst").exists());
    }

    #[test]
    fn a_manifest_current_never_named_is_ignored_but_uses_up_its_number() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        drop(manifest);
        // a crash after the new manifest was written but before CURRENT switched to it
        let mut log = LogWriter::create(&dir.path().join("MANIFEST-000003")).unwrap();
        log.add_record(&add(vec![table(7)]).encode()).unwrap();

        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(manifest.files(), [table(2)]);
        assert_eq!(read_current(dir.path()), "MANIFEST-000004\n");
        assert_eq!(manifest.take_file_number().unwrap(), 5);
    }

    #[test]
    fn a_leftover_current_temp_is_overwritten() {
        let dir = tempdir().unwrap();
        drop(Manifest::open(dir.path()).unwrap());
        // a crash while CURRENT.tmp was being written
        fs::write(dir.path().join("CURRENT.tmp"), b"MANIFEST-00").unwrap();

        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(
            names_in(dir.path()),
            ["CURRENT", "MANIFEST-000001", "MANIFEST-000002"]
        );
        assert_eq!(read_current(dir.path()), "MANIFEST-000002\n");
        assert_eq!(manifest.take_file_number().unwrap(), 3);
    }

    #[cfg(unix)]
    #[test]
    fn a_file_name_that_isnt_utf8_is_ignored() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let dir = tempdir().unwrap();
        drop(Manifest::open(dir.path()).unwrap());
        fs::write(dir.path().join(OsStr::from_bytes(b"00000\xFF.sst")), b"").unwrap();

        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(manifest.take_file_number().unwrap(), 3);
    }

    #[test]
    fn files_that_arent_ours_are_ignored() {
        let dir = tempdir().unwrap();
        drop(Manifest::open(dir.path()).unwrap());
        fs::write(dir.path().join("notes.txt"), b"hello").unwrap();
        fs::write(dir.path().join("99.sst"), b"").unwrap();

        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(manifest.take_file_number().unwrap(), 3);
    }

    #[test]
    fn a_damaged_edit_fails_open_and_changes_nothing() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        drop(manifest);
        // flip a byte inside the snapshot's payload, so its checksum no longer matches
        let path = dir.path().join("MANIFEST-000001");
        let mut bytes = fs::read(&path).unwrap();
        bytes[10] ^= 0xFF;
        fs::write(&path, &bytes).unwrap();

        let result = Manifest::open(dir.path());
        assert!(matches!(
            result,
            Err(ManifestError::Log(LogReaderError::Corrupt {
                offset: 0,
                ..
            }))
        ));
        // no new manifest, and CURRENT still points at the damaged one
        assert_eq!(names_in(dir.path()), ["CURRENT", "MANIFEST-000001"]);
        assert_eq!(read_current(dir.path()), "MANIFEST-000001\n");
    }

    #[test]
    fn a_damaged_last_edit_fails_open_instead_of_being_dropped() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        drop(manifest);
        // the file holds two records
        // - the 25 byte snapshot
        // - flush's record at 25
        let path = dir.path().join("MANIFEST-000001");
        let mut bytes = fs::read(&path).unwrap();
        // skip the flush record's 7 byte header and damage a byte of its payload
        bytes[25 + 7 + 10] ^= 0xFF;
        fs::write(&path, &bytes).unwrap();

        // the flush was synced, so dropping it as a torn tail could lose table 2
        assert!(matches!(
            Manifest::open(dir.path()),
            Err(ManifestError::Log(LogReaderError::Corrupt {
                offset: 25,
                ..
            }))
        ));
        assert_eq!(names_in(dir.path()), ["CURRENT", "MANIFEST-000001"]);
    }

    #[test]
    fn a_record_that_isnt_an_edit_fails_open() {
        let dir = tempdir().unwrap();
        // a good log record whose payload is the unknown tag 123
        let mut log = LogWriter::create(&dir.path().join("MANIFEST-000001")).unwrap();
        log.add_record(&[123]).unwrap();
        write_current(dir.path(), "MANIFEST-000001\n");

        assert!(matches!(
            Manifest::open(dir.path()),
            Err(ManifestError::Decode(VersionEditDecodeError::UnknownTag(
                123
            )))
        ));
    }

    #[test]
    fn tables_without_current_fail_open_and_are_left_alone() {
        let dir = tempdir().unwrap();
        fs::write(dir.path().join("000002.sst"), b"").unwrap();

        assert!(matches!(
            Manifest::open(dir.path()),
            Err(ManifestError::MissingCurrent)
        ));
        assert_eq!(names_in(dir.path()), ["000002.sst"]);
    }

    #[test]
    fn a_manifest_without_current_starts_fresh() {
        let dir = tempdir().unwrap();
        // what a crash during the very first open leaves behind
        LogWriter::create(&dir.path().join("MANIFEST-000001")).unwrap();

        let ManifestOpen {
            mut manifest,
            torn_tail,
        } = Manifest::open(dir.path()).unwrap();
        assert_eq!(torn_tail, None);
        assert!(manifest.files().is_empty());
        assert_eq!(read_current(dir.path()), "MANIFEST-000002\n");
        assert_eq!(manifest.take_file_number().unwrap(), 3);
    }

    #[test]
    fn current_pointing_at_a_missing_manifest_fails_open() {
        let dir = tempdir().unwrap();
        write_current(dir.path(), "MANIFEST-000007\n");

        let result = Manifest::open(dir.path());
        assert!(
            matches!(&result, Err(ManifestError::Io(e)) if e.kind() == io::ErrorKind::NotFound)
        );
    }

    #[test]
    fn current_that_cant_be_read_fails_open() {
        let dir = tempdir().unwrap();
        fs::create_dir(dir.path().join("CURRENT")).unwrap();

        assert!(matches!(
            Manifest::open(dir.path()),
            Err(ManifestError::Io(_))
        ));
    }

    #[test]
    fn a_failed_switch_at_open_leaves_current_on_the_old_manifest() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        drop(manifest);
        // a folder where CURRENT.tmp goes fails the switch after MANIFEST-000003 is written
        fs::create_dir(dir.path().join("CURRENT.tmp")).unwrap();

        assert!(matches!(
            Manifest::open(dir.path()),
            Err(ManifestError::Io(_))
        ));
        assert_eq!(read_current(dir.path()), "MANIFEST-000001\n");

        // once it can switch, open works and skips the manifest the failed open left behind
        fs::remove_dir(dir.path().join("CURRENT.tmp")).unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(manifest.files(), [table(2)]);
        assert_eq!(read_current(dir.path()), "MANIFEST-000004\n");
        assert_eq!(manifest.take_file_number().unwrap(), 5);
    }

    #[test]
    fn current_that_isnt_a_manifest_name_and_a_newline_fails_open() {
        for text in [
            "",
            "MANIFEST-000001",
            "MANIFEST-000001\n\n",
            "000002.sst\n",
            "hello\n",
        ] {
            let dir = tempdir().unwrap();
            drop(Manifest::open(dir.path()).unwrap());
            write_current(dir.path(), text);
            assert!(
                matches!(Manifest::open(dir.path()), Err(ManifestError::BadCurrent)),
                "{text:?}"
            );
        }
    }

    #[test]
    fn current_that_isnt_utf8_fails_open() {
        let dir = tempdir().unwrap();
        drop(Manifest::open(dir.path()).unwrap());
        fs::write(dir.path().join("CURRENT"), b"MANIFEST-00000\xFF\n").unwrap();

        assert!(matches!(
            Manifest::open(dir.path()),
            Err(ManifestError::BadCurrent)
        ));
    }

    #[test]
    fn a_manifest_that_cant_be_read_is_an_io_error() {
        let dir = tempdir().unwrap();
        // opening a folder as a file works, but reading from it fails
        fs::create_dir(dir.path().join("MANIFEST-000001")).unwrap();
        write_current(dir.path(), "MANIFEST-000001\n");

        assert!(matches!(
            Manifest::open(dir.path()),
            Err(ManifestError::Io(_))
        ));
    }

    #[test]
    fn file_numbers_start_at_2_and_never_repeat() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(manifest.take_file_number().unwrap(), 2);
        assert_eq!(manifest.take_file_number().unwrap(), 3);
        assert_eq!(manifest.take_file_number().unwrap(), 4);
    }

    #[test]
    fn append_updates_the_files_and_last_seq() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;

        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        assert_eq!(manifest.files(), [table(2)]);
        assert_eq!(manifest.last_seq(), 8);

        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 12).unwrap();
        assert_eq!(manifest.files(), [table(2), table(3)]);
        assert_eq!(manifest.last_seq(), 12);
    }

    #[test]
    fn append_writes_one_record_with_the_numbers_filled_in() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();

        let edits = edits_on_disk(dir.path(), "MANIFEST-000001");
        assert_eq!(edits.len(), 2);
        // number 2 went to the table, so the next free one is 3
        let flush = VersionEdit {
            next_file_number: Some(3),
            last_seq: Some(8),
            new_files: vec![table(2)],
            ..Default::default()
        };
        assert_eq!(edits[1], flush);
    }

    #[test]
    fn append_replaces_any_numbers_the_caller_put_in_the_edit() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let wrong = VersionEdit {
            next_file_number: Some(99),
            last_seq: Some(99),
            ..Default::default()
        };
        manifest.append(wrong, 8).unwrap();

        let edits = edits_on_disk(dir.path(), "MANIFEST-000001");
        assert_eq!(edits[1].next_file_number, Some(2));
        assert_eq!(edits[1].last_seq, Some(8));
        assert_eq!(manifest.take_file_number().unwrap(), 2);
    }

    #[test]
    fn replaying_the_file_rebuilds_the_same_state() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 8).unwrap();
        let compacted = manifest.take_file_number().unwrap();
        let compaction = VersionEdit {
            deleted_files: vec![DeletedFile {
                level: 0,
                file_number: flushed,
            }],
            new_files: vec![table(compacted)],
            ..Default::default()
        };
        manifest.append(compaction, 8).unwrap();

        // what open does on restart by hand
        let mut replayed = LiveState::new();
        for edit in edits_on_disk(dir.path(), "MANIFEST-000001") {
            replayed.apply(edit);
        }
        assert_eq!(replayed.files, manifest.files());
        assert_eq!(replayed.last_seq, manifest.last_seq());
        assert_eq!(
            replayed.take_file_number().unwrap(),
            manifest.take_file_number().unwrap()
        );
    }

    #[test]
    fn a_failed_append_returns_an_error_and_changes_nothing() {
        let dir = tempdir().unwrap();
        let mut manifest = manifest_with_a_broken_log(dir.path());

        let flushed = manifest.take_file_number().unwrap();
        let result = manifest.append(add(vec![table(flushed)]), 12);
        assert!(matches!(result, Err(ManifestError::Io(_))));
        // memory never got the edit
        assert_eq!(manifest.files(), [table(2)]);
        assert_eq!(manifest.last_seq(), 8);
        // and neither did the disk
        assert_eq!(edits_on_disk(dir.path(), "MANIFEST-000001").len(), 2);
        assert_eq!(read_current(dir.path()), "MANIFEST-000001\n");
        assert_eq!(manifest.manifest_number(), 1);
    }

    #[test]
    fn the_append_after_a_failure_starts_a_new_manifest_first() {
        let dir = tempdir().unwrap();
        let mut manifest = manifest_with_a_broken_log(dir.path());
        let failed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(failed)]), 12).unwrap_err();

        // 3 went to the failed flush, so this table gets 4 and the new manifest gets 5
        let flushed = manifest.take_file_number().unwrap();
        assert_eq!(flushed, 4);
        manifest.append(add(vec![table(flushed)]), 13).unwrap();

        assert_eq!(manifest.files(), [table(2), table(4)]);
        assert_eq!(manifest.last_seq(), 13);
        assert_eq!(
            names_in(dir.path()),
            ["CURRENT", "MANIFEST-000001", "MANIFEST-000005"]
        );
        assert_eq!(read_current(dir.path()), "MANIFEST-000005\n");
        assert_eq!(manifest.manifest_number(), 5);

        // the snapshot comes from memory, so table 3 and seq 12 are nowhere in it
        let snapshot = VersionEdit {
            next_file_number: Some(6),
            last_seq: Some(8),
            new_files: vec![table(2)],
            ..Default::default()
        };
        // the edit's next_file_number is filled in after the new manifest took 5
        let flush = VersionEdit {
            next_file_number: Some(6),
            last_seq: Some(13),
            new_files: vec![table(4)],
            ..Default::default()
        };
        assert_eq!(
            edits_on_disk(dir.path(), "MANIFEST-000005"),
            [snapshot, flush]
        );
        assert_eq!(manifest.take_file_number().unwrap(), 6);
    }

    #[test]
    fn later_appends_stay_in_the_new_manifest() {
        let dir = tempdir().unwrap();
        let mut manifest = manifest_with_a_broken_log(dir.path());
        manifest.append(add(vec![table(3)]), 12).unwrap_err();
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 13).unwrap();
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 14).unwrap();

        assert_eq!(
            names_in(dir.path()),
            ["CURRENT", "MANIFEST-000001", "MANIFEST-000004"]
        );
        assert_eq!(edits_on_disk(dir.path(), "MANIFEST-000004").len(), 3);
    }

    #[test]
    fn a_failed_switch_in_append_is_tried_again_on_the_next_append() {
        let dir = tempdir().unwrap();
        let mut manifest = manifest_with_a_broken_log(dir.path());
        let failed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(failed)]), 12).unwrap_err();
        // the next append starts MANIFEST-000005, but can't point CURRENT at it
        fs::create_dir(dir.path().join("CURRENT.tmp")).unwrap();
        let failed = manifest.take_file_number().unwrap();
        let result = manifest.append(add(vec![table(failed)]), 13);
        assert!(matches!(result, Err(ManifestError::Io(_))));
        assert_eq!(manifest.files(), [table(2)]);
        assert_eq!(manifest.last_seq(), 8);
        assert_eq!(read_current(dir.path()), "MANIFEST-000001\n");
        // MANIFEST-000005 exists, but edits still go to 1 until a switch works
        assert_eq!(manifest.manifest_number(), 1);

        // 3 and 4 went to the failed flushes and 5 to the stray manifest, so this table gets 6
        fs::remove_dir(dir.path().join("CURRENT.tmp")).unwrap();
        let flushed = manifest.take_file_number().unwrap();
        assert_eq!(flushed, 6);
        manifest.append(add(vec![table(flushed)]), 14).unwrap();
        assert_eq!(manifest.files(), [table(2), table(6)]);
        assert_eq!(read_current(dir.path()), "MANIFEST-000007\n");
        assert_eq!(manifest.manifest_number(), 7);
        assert_eq!(
            names_in(dir.path()),
            [
                "CURRENT",
                "MANIFEST-000001",
                "MANIFEST-000005",
                "MANIFEST-000007"
            ]
        );
    }

    #[test]
    fn reopen_after_a_failure_sees_only_the_appends_that_worked() {
        let dir = tempdir().unwrap();
        let mut manifest = manifest_with_a_broken_log(dir.path());
        let failed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(failed)]), 12).unwrap_err();
        let flushed = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(flushed)]), 13).unwrap();
        drop(manifest);

        let ManifestOpen {
            manifest,
            torn_tail,
        } = Manifest::open(dir.path()).unwrap();
        assert_eq!(torn_tail, None);
        assert_eq!(manifest.files(), [table(2), table(4)]);
        assert_eq!(manifest.last_seq(), 13);
    }

    #[test]
    fn new_state_is_empty_and_hands_out_numbers_from_1() {
        let mut state = LiveState::new();
        assert!(state.files.is_empty());
        assert_eq!(state.last_seq, 0);
        assert_eq!(state.take_file_number().unwrap(), 1);
        assert_eq!(state.take_file_number().unwrap(), 2);
    }

    #[test]
    fn apply_adds_new_files_at_the_end() {
        let mut state = LiveState::new();
        state.apply(add(vec![table(2)]));
        state.apply(add(vec![table(3)]));
        assert_eq!(state.files, [table(2), table(3)]);
    }

    #[test]
    fn apply_swaps_deleted_files_for_new_ones() {
        let mut state = LiveState::new();
        state.apply(add(vec![table(2), table(3), table(4)]));
        // a compaction of tables 2 and 3 into 5
        state.apply(VersionEdit {
            deleted_files: vec![
                DeletedFile {
                    level: 0,
                    file_number: 2,
                },
                DeletedFile {
                    level: 0,
                    file_number: 3,
                },
            ],
            new_files: vec![table(5)],
            ..Default::default()
        });
        assert_eq!(state.files, [table(4), table(5)]);
    }

    #[test]
    fn apply_only_deletes_a_file_from_the_level_the_edit_names() {
        let mut state = LiveState::new();
        state.apply(add(vec![table(2)]));
        state.apply(VersionEdit {
            deleted_files: vec![DeletedFile {
                level: 1,
                file_number: 2,
            }],
            ..Default::default()
        });
        assert_eq!(state.files, [table(2)]);
    }

    #[test]
    fn apply_skips_a_delete_for_a_file_it_doesnt_have() {
        let mut state = LiveState::new();
        state.apply(add(vec![table(2)]));
        state.apply(VersionEdit {
            deleted_files: vec![DeletedFile {
                level: 0,
                file_number: 7,
            }],
            new_files: vec![table(3)],
            ..Default::default()
        });
        assert_eq!(state.files, [table(2), table(3)]);
    }

    #[test]
    fn apply_only_changes_the_numbers_the_edit_has() {
        let mut state = LiveState::new();
        state.apply(VersionEdit {
            next_file_number: Some(6),
            last_seq: Some(8),
            ..Default::default()
        });
        state.apply(add(vec![table(5)]));
        assert_eq!(state.last_seq, 8);
        assert_eq!(state.take_file_number().unwrap(), 6);
    }

    #[test]
    fn snapshot_holds_every_file_and_both_counters() {
        let mut state = LiveState::new();
        state.apply(VersionEdit {
            next_file_number: Some(5),
            last_seq: Some(8),
            new_files: vec![table(2), table(4)],
            ..Default::default()
        });

        let snapshot = VersionEdit {
            next_file_number: Some(5),
            last_seq: Some(8),
            new_files: vec![table(2), table(4)],
            ..Default::default()
        };
        assert_eq!(state.snapshot(), snapshot);
    }

    #[test]
    fn a_table_can_move_to_another_level_in_one_edit() {
        let mut state = LiveState::new();
        state.apply(add(vec![table(2)]));
        let moved = FileMeta {
            level: 1,
            ..table(2)
        };
        state.apply(VersionEdit {
            deleted_files: vec![DeletedFile {
                level: 0,
                file_number: 2,
            }],
            new_files: vec![moved.clone()],
            ..Default::default()
        });
        assert_eq!(state.files, [moved]);
    }

    #[test]
    fn flush_log_number_survives_replay_and_a_second_open() {
        let dir = tempdir().unwrap();
        let mut manifest = manifest_at_first_wal(dir.path());
        let flush = flush_to_next_wal(&mut manifest);
        manifest.append(flush, 8).unwrap();
        assert_eq!(manifest.files(), [table(3)]);
        assert_eq!(manifest.log_number(), Some(4));
        drop(manifest);

        // the first open replays the edits, the second reads the snapshot it wrote
        for _ in 0..2 {
            let reopened = Manifest::open(dir.path()).unwrap();
            assert_eq!(reopened.torn_tail, None);
            assert_eq!(reopened.manifest.files(), [table(3)]);
            assert_eq!(reopened.manifest.log_number(), Some(4));
        }
    }

    /// A manifest that has saved WAL 2 as its `log_number`
    fn manifest_at_first_wal(dir: &Path) -> Manifest {
        let mut manifest = Manifest::open(dir).unwrap().manifest;
        let wal = manifest.take_file_number().unwrap();
        assert_eq!(wal, 2);
        let edit = VersionEdit {
            log_number: Some(wal),
            ..Default::default()
        };
        manifest.append(edit, 0).unwrap();
        assert_eq!(manifest.log_number(), Some(2));
        manifest
    }

    /// A flush edit that adds the next table and moves `log_number` to the WAL after it
    fn flush_to_next_wal(manifest: &mut Manifest) -> VersionEdit {
        let file = manifest.take_file_number().unwrap();
        let wal = manifest.take_file_number().unwrap();
        VersionEdit {
            log_number: Some(wal),
            ..add(vec![table(file)])
        }
    }

    #[test]
    fn manifest_without_a_wal_keeps_log_number_unset() {
        let dir = tempdir().unwrap();
        let mut manifest = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(manifest.log_number(), None);
        let file = manifest.take_file_number().unwrap();
        manifest.append(add(vec![table(file)]), 8).unwrap();
        drop(manifest);

        let reopened = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(reopened.files(), [table(file)]);
        assert_eq!(reopened.log_number(), None);
        let current = read_current(dir.path());
        let edits = edits_on_disk(dir.path(), current.trim_end());
        assert_eq!(edits[0].log_number, None);
    }

    #[test]
    fn compaction_preserves_the_previous_log_number() {
        let dir = tempdir().unwrap();
        let mut manifest = manifest_at_first_wal(dir.path());
        let flush = flush_to_next_wal(&mut manifest);
        manifest.append(flush, 8).unwrap();

        let output = manifest.take_file_number().unwrap();
        let compact = VersionEdit {
            deleted_files: vec![DeletedFile {
                level: 0,
                file_number: 3,
            }],
            ..add(vec![table(output)])
        };
        manifest.append(compact, 8).unwrap();
        assert_eq!(manifest.log_number(), Some(4));
        drop(manifest);

        let reopened = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(reopened.files(), [table(output)]);
        assert_eq!(reopened.log_number(), Some(4));
    }

    #[test]
    fn torn_flush_loses_both_the_table_and_the_log_number() {
        let dir = tempdir().unwrap();
        let mut manifest = manifest_at_first_wal(dir.path());
        let path = dir.path().join(read_current(dir.path()).trim_end());
        let start = fs::metadata(&path).unwrap().len();
        let flush = flush_to_next_wal(&mut manifest);
        manifest.append(flush, 8).unwrap();
        drop(manifest);

        let file = fs::OpenOptions::new().write(true).open(path).unwrap();
        file.set_len(file.metadata().unwrap().len() - 1).unwrap();
        drop(file);

        let reopened = Manifest::open(dir.path()).unwrap();
        assert_eq!(reopened.torn_tail, Some(start));
        assert!(reopened.manifest.files().is_empty());
        assert_eq!(reopened.manifest.log_number(), Some(2));
        assert_eq!(reopened.manifest.last_seq(), 0);
    }

    #[test]
    fn failed_flush_keeps_the_old_log_number_after_the_manifest_rolls() {
        let dir = tempdir().unwrap();
        let mut manifest = manifest_at_first_wal(dir.path());
        let flush = flush_to_next_wal(&mut manifest);
        manifest.break_log();
        assert!(matches!(
            manifest.append(flush, 8),
            Err(ManifestError::Io(_))
        ));
        assert_eq!(manifest.log_number(), Some(2));
        assert!(manifest.files().is_empty());

        // the next append starts a new manifest from the last saved state
        manifest.append(VersionEdit::default(), 0).unwrap();
        drop(manifest);
        let reopened = Manifest::open(dir.path()).unwrap().manifest;
        assert_eq!(reopened.log_number(), Some(2));
        assert!(reopened.files().is_empty());
    }

    #[test]
    fn unrelated_files_do_not_block_open_or_reserve_numbers() {
        let dir = tempdir().unwrap();
        let path = dir.path();
        fs::write(path.join("42.wal"), b"unrelated").unwrap();
        fs::write(path.join("000099.wal.bak"), b"backup").unwrap();
        let mut manifest = Manifest::open(path).unwrap().manifest;
        assert_eq!(manifest.manifest_number(), 1);
        assert_eq!(manifest.take_file_number().unwrap(), 2);
    }
}
