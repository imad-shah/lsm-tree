//! Every change the engine makes to the disk goes through here, except for creating its empty `LOCK`
//! file
//!
//! [`DiskFile`] writes and syncs one file. The functions change names in a folder, or sync
//! something that isn't open for writing.
//!
//! Each one only calls the matching function in [`std::fs`]. In test builds it also adds the change
//! to the `recorder`, so a crash test can see every change in the order it happened, and `faults` can
//! make it fail.
//!
//! Reads don't change anything, so they use [`std::fs`] directly.

#[cfg(test)]
pub(crate) mod crash;
#[cfg(test)]
pub(crate) mod faults;
#[cfg(test)]
pub(crate) mod recorder;

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

#[cfg(test)]
use crate::disk::recorder::{DiskOp, record};
#[cfg(test)]
use std::path::PathBuf;

/// A file that's open for writing
pub(crate) struct DiskFile {
    /// The real file every call goes to
    file: File,
    /// Where the file is, so the recorder can tell files apart
    #[cfg(test)]
    path: PathBuf,
}

impl DiskFile {
    /// Creates a new file at `path`
    ///
    /// Returns an `AlreadyExists` error if something is already there
    pub(crate) fn create_new(path: &Path) -> io::Result<Self> {
        #[cfg(test)]
        let planned = faults::start()?;
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        #[cfg(test)]
        record(DiskOp::Create(path.to_path_buf()));
        #[cfg(test)]
        planned.finish()?;
        Ok(Self {
            file,
            #[cfg(test)]
            path: path.to_path_buf(),
        })
    }

    /// Creates a file at `path`, or empties the one that's already there
    pub(crate) fn create(path: &Path) -> io::Result<Self> {
        #[cfg(test)]
        let planned = faults::start()?;
        let file = File::create(path)?;
        #[cfg(test)]
        record(DiskOp::Create(path.to_path_buf()));
        #[cfg(test)]
        planned.finish()?;
        Ok(Self {
            file,
            #[cfg(test)]
            path: path.to_path_buf(),
        })
    }

    /// Writes all of `bytes` after the ones written so far
    pub(crate) fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        #[cfg(test)]
        let planned = faults::start()?;
        #[cfg(test)]
        let bytes = planned.cut(bytes);
        self.file.write_all(bytes)?;
        #[cfg(test)]
        record(DiskOp::Write {
            path: self.path.clone(),
            bytes: bytes.to_vec(),
        });
        #[cfg(test)]
        planned.finish()?;
        Ok(())
    }

    /// Syncs the file's bytes and all of its metadata
    pub(crate) fn sync_all(&self) -> io::Result<()> {
        #[cfg(test)]
        let planned = faults::start()?;
        self.file.sync_all()?;
        #[cfg(test)]
        record(DiskOp::SyncFile(self.path.clone()));
        #[cfg(test)]
        planned.finish()?;
        Ok(())
    }

    /// Syncs the file's bytes and its length, and skips metadata a reader doesn't need
    pub(crate) fn sync_data(&self) -> io::Result<()> {
        #[cfg(test)]
        let planned = faults::start()?;
        self.file.sync_data()?;
        #[cfg(test)]
        record(DiskOp::SyncFile(self.path.clone()));
        #[cfg(test)]
        planned.finish()?;
        Ok(())
    }
}

/// Renames `from` to `to`, replacing `to` if it exists
pub(crate) fn rename(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(test)]
    let planned = faults::start()?;
    fs::rename(from, to)?;
    #[cfg(test)]
    record(DiskOp::Rename {
        from: from.to_path_buf(),
        to: to.to_path_buf(),
    });
    #[cfg(test)]
    planned.finish()?;
    Ok(())
}

/// Deletes the file at `path`
pub(crate) fn remove_file(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    let planned = faults::start()?;
    fs::remove_file(path)?;
    #[cfg(test)]
    record(DiskOp::Remove(path.to_path_buf()));
    #[cfg(test)]
    planned.finish()?;
    Ok(())
}

/// Syncs a file that was written earlier and isn't open for writing anymore
pub(crate) fn sync_file(path: &Path) -> io::Result<()> {
    #[cfg(test)]
    let planned = faults::start()?;
    File::open(path)?.sync_all()?;
    #[cfg(test)]
    record(DiskOp::SyncFile(path.to_path_buf()));
    #[cfg(test)]
    planned.finish()?;
    Ok(())
}

/// Syncs the folder `dir` itself, so a file just created or renamed in it survives a crash
///
/// Syncing a file only saves its contents. The folder holds the name that points at it, so
/// it needs its own sync
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    let planned = faults::start()?;
    File::open(dir)?.sync_all()?;
    #[cfg(test)]
    record(DiskOp::SyncDir(dir.to_path_buf()));
    #[cfg(test)]
    planned.finish()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;
    use tempfile::tempdir;

    #[test]
    fn writes_land_one_after_the_other() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("fruit");
        let mut file = DiskFile::create_new(&path).unwrap();
        file.write_all(b"apple").unwrap();
        file.sync_data().unwrap();
        file.write_all(b" red").unwrap();
        file.sync_all().unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"apple red");
    }

    #[test]
    fn create_new_refuses_a_taken_name_and_leaves_the_file_alone() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("fruit");
        fs::write(&path, b"apple").unwrap();
        let err = DiskFile::create_new(&path).err().unwrap();
        assert_eq!(err.kind(), ErrorKind::AlreadyExists);
        assert_eq!(fs::read(&path).unwrap(), b"apple");
    }

    #[test]
    fn create_empties_a_file_that_already_exists() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("fruit");
        fs::write(&path, b"banana").unwrap();
        let mut file = DiskFile::create(&path).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"");
        file.write_all(b"fig").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"fig");
    }

    #[test]
    fn rename_replaces_the_file_at_the_new_name() {
        let dir = tempdir().unwrap();
        let (old, new) = (dir.path().join("old"), dir.path().join("new"));
        fs::write(&old, b"apple").unwrap();
        fs::write(&new, b"banana").unwrap();
        rename(&old, &new).unwrap();
        assert!(!old.exists());
        assert_eq!(fs::read(&new).unwrap(), b"apple");
    }

    #[test]
    fn remove_file_deletes_it() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("fruit");
        fs::write(&path, b"apple").unwrap();
        remove_file(&path).unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn syncing_leaves_the_contents_alone() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("fruit");
        fs::write(&path, b"apple").unwrap();
        sync_file(&path).unwrap();
        sync_dir(dir.path()).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"apple");
    }

    #[test]
    fn a_missing_file_or_folder_is_an_error() {
        let dir = tempdir().unwrap();
        let missing = dir.path().join("missing");
        let inside = missing.join("fruit");
        for result in [
            DiskFile::create_new(&inside).map(drop),
            DiskFile::create(&inside).map(drop),
            rename(&missing, &inside),
            remove_file(&missing),
            sync_file(&missing),
            sync_dir(&missing),
        ] {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::NotFound);
        }
    }
}
