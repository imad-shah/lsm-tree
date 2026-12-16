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
