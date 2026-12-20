//! Small helpers shared by the unit tests

use std::path::PathBuf;

use tempfile::{TempDir, tempdir};

use crate::entry::Entry;
use crate::keys::{InternalKey, SeqNum};
use crate::log::writer::LogWriter;
use crate::record::Record;

/// Shorthand for a live [`Entry::Value`] holding `bytes`
pub(crate) fn val(bytes: &[u8]) -> Entry {
    Entry::Value(bytes.to_vec())
}

/// Shorthand for an [`InternalKey`] of `bytes` at sequence number `seq`
pub(crate) fn ikey(bytes: &[u8], seq: SeqNum) -> InternalKey {
    InternalKey {
        user_key: bytes.to_vec(),
        seq,
    }
}

/// Shorthand for a [`Record`] of `key` at `seq` holding `entry`
pub(crate) fn rec(key: &[u8], seq: SeqNum, entry: Entry) -> Record {
    Record {
        key: ikey(key, seq),
        entry,
    }
}

/// Writes each payload as one record into a new log and returns its path
///
/// The [`TempDir`] comes back too. Dropping it deletes the log
pub(crate) fn write_log(payloads: &[&[u8]]) -> (TempDir, PathBuf) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("logfile");
    let mut lw = LogWriter::create(&path).unwrap();
    for payload in payloads {
        lw.add_record(payload).unwrap();
    }
    (dir, path)
}

/// A payload whose bytes aren't all the same, so swapped or repeated fragments show up
pub(crate) fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}
