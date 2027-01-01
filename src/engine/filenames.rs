//! Names for the files the engine keeps in its data folder, and a way to read them back
//!
//! ```text
//! file        name                    example
//! table       number + .sst           000007.sst
//! wal         number + .wal           000008.wal
//! manifest    MANIFEST- + number      MANIFEST-000003
//! current     CURRENT                 CURRENT
//! temp        CURRENT.tmp             CURRENT.tmp
//! lock        LOCK                    LOCK
//! ```
//!
//! Numbers are padded with zeros to 6 digits, so a folder listing shows them in number order.
//! Bigger numbers just get more digits
//!
//! [`parse`] only accepts a name written exactly the way this module writes it. For example, `7.sst`(no 0 padding) and
//! `0000007.sst` (six padded 0's instead of five) would not be written by the engine, so they come
//! back `None`

/// Holds the name of the manifest in use, followed by a newline
pub(crate) const CURRENT: &str = "CURRENT";
/// Where a new `CURRENT` is written before it's renamed over the old one
pub(crate) const CURRENT_TEMP: &str = "CURRENT.tmp";
/// The file an open engine holds a lock on. It's empty, and never deleted
pub(crate) const LOCK: &str = "LOCK";

/// Which engine file a name belongs to, from [`parse`]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FileKind {
    /// A table, with its file number
    SsTable(u64),
    /// A manifest, with its file number
    Manifest(u64),
    /// The [`CURRENT`] file
    Current,
    /// The [`CURRENT_TEMP`] file, which a crash can leave behind
    CurrentTemp,
    /// The [`LOCK`] file
    Lock,
    /// A WAL, with its file number
    Wal(u64),
}

/// The file name for table `file_number`, like `000007.sst`
pub(crate) fn table_name(file_number: u64) -> String {
    format!("{file_number:06}.sst")
}

/// The file name for WAL `file_number`, like `000007.wal`
pub(crate) fn wal_name(file_number: u64) -> String {
    format!("{file_number:06}.wal")
}

/// The file name for manifest `file_number`, like `MANIFEST-000003`
pub(crate) fn manifest_name(file_number: u64) -> String {
    format!("MANIFEST-{file_number:06}")
}

/// Works out which engine file `name` is. `None` means the engine didn't name it
pub(crate) fn parse(name: &str) -> Option<FileKind> {
    if name == CURRENT {
        return Some(FileKind::Current);
    }
    if name == CURRENT_TEMP {
        return Some(FileKind::CurrentTemp);
    }
    if name == LOCK {
        return Some(FileKind::Lock);
    }
    if let Some(digits) = name.strip_suffix(".sst") {
        let n = digits.parse().ok()?;
        return (table_name(n) == name).then_some(FileKind::SsTable(n));
    }
    if let Some(digits) = name.strip_suffix(".wal") {
        let n = digits.parse().ok()?;
        return (wal_name(n) == name).then_some(FileKind::Wal(n));
    }
    if let Some(digits) = name.strip_prefix("MANIFEST-") {
        let n = digits.parse().ok()?;
        return (manifest_name(n) == name).then_some(FileKind::Manifest(n));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_become_names() {
        assert_eq!(manifest_name(4), "MANIFEST-000004");
        assert_eq!(manifest_name(852), "MANIFEST-000852");
        assert_eq!(manifest_name(1_234_567), "MANIFEST-1234567");

        assert_eq!(table_name(2), "000002.sst");
        assert_eq!(table_name(852), "000852.sst");
        assert_eq!(table_name(1_234_567), "1234567.sst");
    }

    #[test]
    fn names_become_numbers_again() {
        assert_eq!(parse("000002.sst"), Some(FileKind::SsTable(2)));
        assert_eq!(parse("MANIFEST-000004"), Some(FileKind::Manifest(4)));
        assert_eq!(parse("1234567.sst"), Some(FileKind::SsTable(1_234_567)));
        assert_eq!(parse("CURRENT"), Some(FileKind::Current));
        assert_eq!(parse("CURRENT.tmp"), Some(FileKind::CurrentTemp));
        assert_eq!(parse("LOCK"), Some(FileKind::Lock));
    }

    #[test]
    fn names_the_engine_never_writes_are_none() {
        for name in [
            "notes.txt",
            "hello.sst",
            "MANIFEST-",
            "2.sst",
            "+00002.sst",
            "abcdefg",
            "backup.zip",
        ] {
            assert_eq!(parse(name), None, "{name}");
        }
    }

    #[test]
    fn every_number_survives_the_trip_to_a_name_and_back() {
        for n in [0, 1, 999_999, 1_000_000, u64::MAX] {
            assert_eq!(parse(&table_name(n)), Some(FileKind::SsTable(n)));
            assert_eq!(parse(&manifest_name(n)), Some(FileKind::Manifest(n)));
        }
    }

    #[test]
    fn near_misses_are_none() {
        for name in [
            "",
            ".sst",
            "0000002.sst",
            "my.notes.sst",
            "000002.sst.bak",
            "000002.SST",
            "MANIFEST-4",
            "MANIFEST-+00004",
            "MANIFEST-000004.sst",
            "CURRENT.tmp2",
            "current",
            "lock",
            "LOCK.tmp",
            // one more than u64::MAX
            "18446744073709551616.sst",
        ] {
            assert_eq!(parse(name), None, "{name}");
        }
    }

    #[test]
    fn wal_names_round_trip_with_at_least_six_digits() {
        assert_eq!(wal_name(7), "000007.wal");
        assert_eq!(wal_name(1_000_000), "1000000.wal");
        for n in [0, 7, 999_999, 1_000_000, u64::MAX] {
            assert_eq!(parse(&wal_name(n)), Some(FileKind::Wal(n)));
        }
    }

    #[test]
    fn only_canonical_wal_names_are_recognized() {
        for name in [
            "7.wal",
            "0000007.wal",
            "+00007.wal",
            ".wal",
            "000007.WAL",
            "000007.wal.bak",
            "abc123.wal",
            "18446744073709551616.wal",
        ] {
            assert_eq!(parse(name), None, "{name}");
        }
    }
}
