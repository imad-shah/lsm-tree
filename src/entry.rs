//! What a key holds at one version,
//! plus the kind bytes that mark it as a [`Value`](Entry::Value) 
//! or a [`Tombstone`](Entry::Tombstone)

/// Kind byte for an [`Entry::Value`]
pub(crate) const KIND_VALUE: u8 = 0x00;

/// Kind byte for an [`Entry::Tombstone`]
pub(crate) const KIND_TOMBSTONE: u8 = 0x01;

/// A key can hold either a live value, or a tombstone,
/// with a tombstone being a representation for a deleted value.
/// That way it still hides the key's older
/// values sitting in older memtables and sstables
#[derive(Debug, PartialEq, Eq, Clone)]
pub(crate) enum Entry {
    /// The key's value at this version, an empty value is not a delete
    Value(Vec<u8>),
    /// The key was deleted at this version
    Tombstone,
}
