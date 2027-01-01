//! Works out what's left in a folder after a crash, from the changes the
//! [`recorder`](super::recorder) saw
//!
//! A file's bytes and its name are saved separately. Syncing the file saves its bytes, and syncing
//! the folder saves the names in it. So [`DiskState`] keeps files and names apart, and remembers
//! which part of each was synced.
//!
//! Example: `apple` is written and synced, then renamed to `banana`, but the folder was only synced
//! before the rename:
//!
//! ```text
//! op                 files             names          synced_names
//! create apple       0: ""             apple -> 0
//! write "red"        0: "red"          apple -> 0
//! sync apple         0: "red" synced   apple -> 0
//! sync folder        0: "red" synced   apple -> 0     apple -> 0
//! rename to banana   0: "red" synced   banana -> 0    apple -> 0
//! ```
//!
//! After a power cut, the file can still be called `apple`. Its bytes are safe either way.
//!
//! Note: this only handles one folder. It also expects files to be written front to back, and never
//! after they're renamed or deleted, which is how the engine uses them. Emptying an old file counts
//! as making a new one, so its old bytes can come back too.

use crate::disk::recorder::DiskOp;
use std::collections::BTreeMap;
use std::path::PathBuf;

/// What a crash loses
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lost {
    /// Nothing, like when only the process is killed
    Nothing,
    /// Every byte and every name that wasn't synced
    Unsynced,
    /// Every byte that wasn't synced, but all the names are kept
    UnsyncedBytes,
    /// Everything that wasn't synced, except that deleted files stay deleted
    ///
    /// The disk can save name changes in any order, so a delete can last when an earlier rename
    /// doesn't
    UnsyncedExceptDeletes,
}

/// The contents of one file
struct FileState {
    /// Everything written so far
    bytes: Vec<u8>,
    /// How many of `bytes` were there at the last sync
    synced_len: usize,
}

/// One folder, with what's in it now and what's been synced
pub(crate) struct DiskState {
    /// Every file ever created. A file keeps its position even once it's deleted
    files: Vec<FileState>,
    /// What each name points at now, as a position in `files`
    names: BTreeMap<PathBuf, usize>,
    /// What `names` was at the last folder sync
    synced_names: BTreeMap<PathBuf, usize>,
}

impl DiskState {
    /// An empty folder
    pub(crate) fn new() -> Self {
        Self {
            files: Vec::new(),
            names: BTreeMap::new(),
            synced_names: BTreeMap::new(),
        }
    }

    /// Makes one recorded change
    ///
    /// Panics if it uses a file that isn't there
    pub(crate) fn apply(&mut self, op: &DiskOp) {
        match op {
            DiskOp::Create(path) => {
                self.files.push(FileState {
                    bytes: Vec::new(),
                    synced_len: 0,
                });
                self.names.insert(path.clone(), self.files.len() - 1);
            }
            DiskOp::Write { path, bytes } => {
                let pos = self.names[path];
                self.files[pos].bytes.extend_from_slice(bytes);
            }
            DiskOp::SyncFile(path) => {
                let pos = self.names[path];
                self.files[pos].synced_len = self.files[pos].bytes.len();
            }
            DiskOp::Rename { from, to } => {
                let pos = self
                    .names
                    .remove(from)
                    .expect("renamed a file that isn't there");
                self.names.insert(to.clone(), pos);
            }
            DiskOp::Remove(path) => {
                self.names
                    .remove(path)
                    .expect("removed a file that isn't there");
            }
            DiskOp::SyncDir(_) => {
                self.synced_names = self.names.clone();
            }
        }
    }

    /// The files left after a crash that loses `lost`, by name
    pub(crate) fn after_crash(&self, lost: Lost) -> BTreeMap<PathBuf, Vec<u8>> {
        let names = match lost {
            Lost::Unsynced | Lost::UnsyncedExceptDeletes => &self.synced_names,
            Lost::Nothing | Lost::UnsyncedBytes => &self.names,
        };
        names
            .iter()
            // a name that's gone from `names` was deleted, or renamed to something else
            .filter(|(path, _)| {
                lost != Lost::UnsyncedExceptDeletes || self.names.contains_key(*path)
            })
            .map(|(path, file_pos)| {
                let file = &self.files[*file_pos];
                let len = match lost {
                    Lost::Nothing => file.bytes.len(),
                    Lost::Unsynced | Lost::UnsyncedBytes | Lost::UnsyncedExceptDeletes => {
                        file.synced_len
                    }
                };
                let bytes = file.bytes[..len].to_vec();
                (path.clone(), bytes)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::recorder::recording;
    use crate::engine::Engine;
    use std::fs;
    use tempfile::tempdir;

    // shorthand for each kind of `DiskOp`
    fn create(path: &str) -> DiskOp {
        DiskOp::Create(path.into())
    }

    fn write(path: &str, bytes: &str) -> DiskOp {
        DiskOp::Write {
            path: path.into(),
            bytes: bytes.into(),
        }
    }

    fn sync(path: &str) -> DiskOp {
        DiskOp::SyncFile(path.into())
    }

    fn rename(from: &str, to: &str) -> DiskOp {
        DiskOp::Rename {
            from: from.into(),
            to: to.into(),
        }
    }

    fn remove(path: &str) -> DiskOp {
        DiskOp::Remove(path.into())
    }

    fn sync_folder() -> DiskOp {
        DiskOp::SyncDir(".".into())
    }

    /// Runs `ops` and checks which files each kind of crash leaves, given as name and contents
    fn check(
        ops: &[DiskOp],
        nothing: &[(&str, &str)],
        unsynced: &[(&str, &str)],
        unsynced_bytes: &[(&str, &str)],
    ) {
        let mut disk = DiskState::new();
        for op in ops {
            disk.apply(op);
        }
        for (lost, want) in [
            (Lost::Nothing, nothing),
            (Lost::Unsynced, unsynced),
            (Lost::UnsyncedBytes, unsynced_bytes),
        ] {
            let want: BTreeMap<PathBuf, Vec<u8>> = want
                .iter()
                .map(|&(name, bytes)| (name.into(), bytes.into()))
                .collect();
            assert_eq!(disk.after_crash(lost), want, "{lost:?}");
        }
    }

    #[test]
    fn a_new_folder_is_empty() {
        check(&[], &[], &[], &[]);
    }

    #[test]
    fn a_file_without_any_sync_can_lose_its_bytes_and_its_name() {
        check(
            &[create("apple"), write("apple", "red")],
            &[("apple", "red")],
            &[],
            &[("apple", "")],
        );
    }

    #[test]
    fn a_synced_file_can_still_lose_its_name() {
        check(
            &[create("apple"), write("apple", "red"), sync("apple")],
            &[("apple", "red")],
            &[],
            &[("apple", "red")],
        );
    }

    #[test]
    fn a_synced_name_can_point_at_an_empty_file() {
        check(
            &[create("apple"), write("apple", "red"), sync_folder()],
            &[("apple", "red")],
            &[("apple", "")],
            &[("apple", "")],
        );
    }

    #[test]
    fn only_bytes_written_before_the_sync_are_safe() {
        check(
            &[
                create("apple"),
                sync_folder(),
                write("apple", "red"),
                write("apple", " and"),
                sync("apple"),
                write("apple", " green"),
            ],
            &[("apple", "red and green")],
            &[("apple", "red and")],
            &[("apple", "red and")],
        );
    }

    #[test]
    fn a_rename_can_be_undone_until_the_folder_is_synced() {
        let mut ops = vec![
            create("apple"),
            write("apple", "red"),
            sync("apple"),
            sync_folder(),
            rename("apple", "banana"),
        ];
        check(
            &ops,
            &[("banana", "red")],
            &[("apple", "red")],
            &[("banana", "red")],
        );
        ops.push(sync_folder());
        let done = &[("banana", "red")];
        check(&ops, done, done, done);
    }

    #[test]
    fn an_undone_rename_brings_back_the_file_it_replaced() {
        check(
            &[
                create("fruit"),
                write("fruit", "old"),
                sync("fruit"),
                create("temp"),
                write("temp", "new"),
                sync("temp"),
                sync_folder(),
                rename("temp", "fruit"),
            ],
            &[("fruit", "new")],
            &[("fruit", "old"), ("temp", "new")],
            &[("fruit", "new")],
        );
    }

    #[test]
    fn a_deleted_file_can_come_back_until_the_folder_is_synced() {
        let mut ops = vec![
            create("apple"),
            write("apple", "red"),
            sync("apple"),
            sync_folder(),
            remove("apple"),
        ];
        check(&ops, &[], &[("apple", "red")], &[]);
        ops.push(sync_folder());
        check(&ops, &[], &[], &[]);
    }

    #[test]
    fn a_delete_can_last_when_an_earlier_rename_does_not() {
        let mut disk = DiskState::new();
        for op in [
            create("fruit"),
            write("fruit", "old"),
            sync("fruit"),
            create("extra"),
            sync_folder(),
            create("temp"),
            write("temp", "new"),
            sync("temp"),
            rename("temp", "fruit"),
            remove("extra"),
        ] {
            disk.apply(&op);
        }
        let want = BTreeMap::from([("fruit".into(), b"old".to_vec())]);
        assert_eq!(disk.after_crash(Lost::UnsyncedExceptDeletes), want);
    }

    #[test]
    fn creating_over_an_old_file_starts_a_new_one() {
        check(
            &[
                create("apple"),
                write("apple", "red"),
                sync("apple"),
                sync_folder(),
                create("apple"),
                write("apple", "green"),
            ],
            &[("apple", "green")],
            &[("apple", "red")],
            &[("apple", "")],
        );
    }

    #[test]
    #[should_panic(expected = "renamed a file that isn't there")]
    fn renaming_a_missing_file_panics() {
        DiskState::new().apply(&rename("apple", "banana"));
    }

    #[test]
    #[should_panic(expected = "removed a file that isn't there")]
    fn removing_a_missing_file_panics() {
        DiskState::new().apply(&remove("apple"));
    }

    // replaying every change has to give exactly the folder the engine left. a change that didn't
    // go through `disk` would make them differ
    #[test]
    fn replaying_the_engine_gives_the_real_folder() {
        let dir = tempdir().unwrap();
        let ((), ops) = recording(|| {
            for round in 0..3u8 {
                let (mut engine, _) = Engine::open(dir.path()).unwrap();
                for key in [b"apple", b"grape", b"peach"] {
                    engine.put(key.to_vec(), vec![round; 100]).unwrap();
                }
                engine.remove(b"grape").unwrap();
                engine.flush().unwrap();
                engine.put(b"fig".to_vec(), vec![round]).unwrap();
                if round == 1 {
                    engine.compact_all(u64::MAX).unwrap();
                }
            }
        });

        let mut disk = DiskState::new();
        for op in &ops {
            disk.apply(op);
        }
        let real: BTreeMap<PathBuf, Vec<u8>> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .map(|path| (path.clone(), fs::read(path).unwrap()))
            .collect();
        // a crash can't lose anything in `LOCK`, so it doesn't matter if it was recorded
        let without_lock = |mut files: BTreeMap<PathBuf, Vec<u8>>| {
            files.remove(&dir.path().join("LOCK"));
            files
        };
        assert_eq!(
            without_lock(disk.after_crash(Lost::Nothing)),
            without_lock(real)
        );
    }
}
