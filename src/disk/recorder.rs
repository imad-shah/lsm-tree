//! Remembers every change made through [`disk`](super), so a crash test can replay them
//!
//! Only compiled for tests.
//!
//! Example: writing one batch to the WAL records two operations:
//!
//! ```text
//! Write { path: 000002.wal, bytes: .. }
//! SyncFile(000002.wal)
//! ```
//!
//! Note: The list belongs to the thread that's recording.
//! Changes made by other threads aren't in it.

use std::cell::RefCell;
use std::fmt;
use std::path::{Path, PathBuf};

/// One change to the disk
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DiskOp {
    /// A new empty file, or an old one that was emptied
    Create(PathBuf),
    /// `bytes` were added to the end of the file
    Write { path: PathBuf, bytes: Vec<u8> },
    /// The file's contents were synced
    SyncFile(PathBuf),
    /// `from` became `to`, replacing whatever was there
    Rename { from: PathBuf, to: PathBuf },
    /// The file was deleted
    Remove(PathBuf),
    /// The names in the folder were synced
    SyncDir(PathBuf),
}

/// Shows only file names, like `write 000002.wal`. A folder sync is `sync folder`
impl fmt::Display for DiskOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = |path: &Path| path.file_name().unwrap_or_default().display().to_string();
        match self {
            Self::Create(path) => write!(f, "create {}", name(path)),
            Self::Write { path, .. } => write!(f, "write {}", name(path)),
            Self::SyncFile(path) => write!(f, "sync {}", name(path)),
            Self::Rename { from, to } => write!(f, "rename {} {}", name(from), name(to)),
            Self::Remove(path) => write!(f, "remove {}", name(path)),
            Self::SyncDir(_) => write!(f, "sync folder"),
        }
    }
}

thread_local! {
    /// The operations so far, oldest first.
    /// `None` when this thread isn't recording.
    static OPS: RefCell<Option<Vec<DiskOp>>> = const { RefCell::new(None) };
}

/// Adds `op` to the list, or does nothing if this thread isn't recording
pub(super) fn record(op: DiskOp) {
    OPS.with_borrow_mut(|ops| {
        if let Some(list) = ops {
            list.push(op);
        }
    })
}

/// Runs `f` and returns its result, plus every change it made to the disk in order
///
/// Panics if `f` calls `recording` too, since there's only one list per thread
pub(crate) fn recording<T>(f: impl FnOnce() -> T) -> (T, Vec<DiskOp>) {
    OPS.set(Some(Vec::new()));
    let result = f();
    let ops = OPS.take().expect("recording can't be nested");
    (result, ops)
}

/// How many operations have been recorded so far, or 0 if this thread isn't recording
///
/// Called inside [`recording`], it marks a spot in the list.
pub(crate) fn op_count() -> usize {
    OPS.with_borrow(|ops| ops.as_ref().map_or(0, Vec::len))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::{self, DiskFile};
    use crate::engine::Engine;
    use tempfile::tempdir;

    #[test]
    fn every_kind_of_change_is_recorded_in_order() {
        let dir = tempdir().unwrap();
        let (apple, banana) = (dir.path().join("apple"), dir.path().join("banana"));
        let ((), ops) = recording(|| {
            let mut file = DiskFile::create_new(&apple).unwrap();
            file.write_all(b"red").unwrap();
            file.sync_data().unwrap();
            disk::rename(&apple, &banana).unwrap();
            disk::sync_dir(dir.path()).unwrap();
            let mut file = DiskFile::create(&banana).unwrap();
            file.write_all(b"yellow").unwrap();
            file.sync_all().unwrap();
            disk::sync_file(&banana).unwrap();
            disk::remove_file(&banana).unwrap();
        });
        assert_eq!(
            ops,
            [
                DiskOp::Create(apple.clone()),
                DiskOp::Write {
                    path: apple.clone(),
                    bytes: b"red".to_vec(),
                },
                DiskOp::SyncFile(apple.clone()),
                DiskOp::Rename {
                    from: apple,
                    to: banana.clone(),
                },
                DiskOp::SyncDir(dir.path().to_path_buf()),
                DiskOp::Create(banana.clone()),
                DiskOp::Write {
                    path: banana.clone(),
                    bytes: b"yellow".to_vec(),
                },
                DiskOp::SyncFile(banana.clone()),
                DiskOp::SyncFile(banana.clone()),
                DiskOp::Remove(banana),
            ]
        );
    }

    #[test]
    fn changes_that_failed_are_not_recorded() {
        let dir = tempdir().unwrap();
        let taken = dir.path().join("apple");
        std::fs::write(&taken, b"red").unwrap();
        let missing = dir.path().join("missing");
        let inside = missing.join("banana");
        let ((), ops) = recording(|| {
            assert!(DiskFile::create_new(&taken).is_err());
            assert!(DiskFile::create(&inside).is_err());
            assert!(disk::rename(&missing, &taken).is_err());
            assert!(disk::remove_file(&missing).is_err());
            assert!(disk::sync_file(&missing).is_err());
            assert!(disk::sync_dir(&missing).is_err());
        });
        assert_eq!(ops, []);
    }

    #[test]
    fn only_changes_made_while_recording_are_kept() {
        let dir = tempdir().unwrap();
        let path = |name: &str| dir.path().join(name);
        DiskFile::create_new(&path("before")).unwrap();
        let (_, first) = recording(|| DiskFile::create_new(&path("apple")).unwrap());
        DiskFile::create_new(&path("between")).unwrap();
        let (_, second) = recording(|| DiskFile::create_new(&path("banana")).unwrap());
        assert_eq!(first, [DiskOp::Create(path("apple"))]);
        assert_eq!(second, [DiskOp::Create(path("banana"))]);
    }

    #[test]
    fn op_count_marks_a_spot_in_the_list() {
        let dir = tempdir().unwrap();
        assert_eq!(op_count(), 0);
        let (counts, ops) = recording(|| {
            let start = op_count();
            let mut file = DiskFile::create_new(&dir.path().join("apple")).unwrap();
            file.write_all(b"red").unwrap();
            let middle = op_count();
            file.sync_all().unwrap();
            [start, middle, op_count()]
        });
        assert_eq!(counts, [0, 2, 3]);
        assert_eq!(ops.len(), 3);
        assert_eq!(op_count(), 0);
    }

    #[test]
    #[should_panic(expected = "recording can't be nested")]
    fn recording_inside_a_recording_panics() {
        recording(|| recording(|| ()));
    }

    // the order here is what keeps a flush safe
    #[test]
    fn a_put_and_a_flush_record_every_step() {
        let dir = tempdir().unwrap();
        let (mut engine, _) = Engine::open(dir.path()).unwrap();
        engine.put(b"apple".to_vec(), b"red".to_vec()).unwrap();

        let ((), put) = recording(|| engine.put(b"fig".to_vec(), b"purple".to_vec()).unwrap());
        assert_eq!(
            put.iter().map(DiskOp::to_string).collect::<Vec<_>>(),
            ["write 000002.wal", "sync 000002.wal"]
        );

        let (_, flush) = recording(|| engine.flush().unwrap());
        let mut steps: Vec<_> = flush.iter().map(DiskOp::to_string).collect();
        // a table takes several writes in a row
        steps.dedup();
        assert_eq!(
            steps,
            [
                "create 000003.sst",
                "write 000003.sst",
                "sync 000003.sst",
                "sync folder",
                "create 000004.wal",
                "sync 000004.wal",
                "sync folder",
                "write MANIFEST-000001",
                "sync MANIFEST-000001",
                "remove 000002.wal"
            ]
        );
    }
}
