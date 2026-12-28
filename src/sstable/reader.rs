//! Reads an SSTable written by [`SsTableBuilder`](super::builder::SsTableBuilder)
//!
//! [`SsTableReader::open`] reads the footer, then uses its handles to load the bloom filter
//! and the index block into memory. That happens once per table
//!
//! [`SsTableReader::get`] asks the filter first, and stops there if the key isn't in the
//! table. Otherwise it seeks the in-memory index for the one data block that could hold the
//! key, loads it, and seeks inside it
//!
//! [`SsTableIter`] walks the index in order and loads each data block when it gets to it. It
//! wants every record, so it doesn't use the filter
//!
//! Both load blocks with [`SsTableReader::data_block`], which looks in the [`BlockCache`]
//! first and only reads from disk on a miss. A hit skips the read, the checksum and the
//! offset checks, since a cached block already passed them.

use crate::entry::Entry;
use crate::keys::InternalKey;
use crate::record::Record;
use crate::sstable::block::{Block, BlockError};
use crate::sstable::block_cache::{BlockCache, BlockKey};
use crate::sstable::bloom_filter::{Filter, FilterError};
use crate::sstable::format::{BlockHandle, Footer, FormatError, bloom_filter_key};
use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

/// Whether a block read from disk gets added to the [`BlockCache`]
///
/// The cache is searched first either way
pub(crate) enum CacheFill {
    /// For point lookups, which often want the same blocks again
    Yes,
    /// For iterators. A scan or compaction reads every block once, which would push out the
    /// blocks that lookups keep using.
    No,
}

/// Errors from opening or reading an SSTable
#[derive(Debug)]
pub(crate) enum SsTableReaderError {
    /// The file couldn't be opened, its size couldn't be read, or a read failed
    Io(io::Error),
    /// The footer's magic is wrong, or an index or metaindex record's value isn't a 16 byte
    /// handle
    Format(FormatError),
    /// A block failed its checksum, has bad offsets, or holds a record that won't decode
    Block(BlockError),
    /// The file is under 40 bytes, so there's no room for a footer
    TooShort,
    /// A data block handle reaches past the data blocks, or `offset + size` overflows
    HandleOutOfBounds(BlockHandle),
    /// The filter, metaindex, and index don't sit back to back right before the footer, or
    /// the index is empty
    BadLayout,
    /// An index record is a tombstone instead of a handle, or every key in the block it
    /// points at is smaller than the index key
    BadIndexEntry,
    /// The bloom filter's metaindex record is a tombstone instead of a handle
    BadMetaindexEntry,
    /// The bloom filter is corrupt
    Filter(FilterError),
}

impl From<io::Error> for SsTableReaderError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<FormatError> for SsTableReaderError {
    fn from(value: FormatError) -> Self {
        Self::Format(value)
    }
}

impl From<FilterError> for SsTableReaderError {
    fn from(value: FilterError) -> Self {
        Self::Filter(value)
    }
}

impl From<BlockError> for SsTableReaderError {
    fn from(value: BlockError) -> Self {
        Self::Block(value)
    }
}

/// An open SSTable, with its index block and bloom filter in memory
///
/// The data blocks stay on disk, and the recently used ones are in the cache too. Each `get`
/// needs at most one of them, and [`SsTableIter`] goes through them one at a time
pub(crate) struct SsTableReader {
    /// Opened read only in `open` and kept open, so every block read goes through it
    file: File,
    /// Where the data blocks end. That's where the filter starts, or the metaindex if there's
    /// no filter. Every data block handle has to end at or before this
    data_end: u64,
    /// The index block, one record per data block. Read once in `open` and searched by
    /// every `get`, so it never comes off disk again
    index: Block,
    /// Says which user keys can't be in the table. `None` if the table was written without one
    filter: Option<Filter>,
    /// The table's file number, which tells its blocks apart from other tables' in the cache
    file_number: u64,
    /// Recently used data blocks, shared with every other table
    cache: Arc<BlockCache>,
}

impl SsTableReader {
    /// Opens the table at `path` and loads its index and bloom filter into memory
    ///
    /// The footer goes first, since it's always the last 40 bytes. Its handles say
    /// where the metaindex and index blocks are. Both go through
    /// [`SsTableReader::read_block`], which checks their checksums
    ///
    /// The metaindex says where the filter is, and it's dropped once the filter is loaded. A
    /// table without a filter still opens, and every `get` on it goes to the index
    ///
    /// `file_number` has to be different for every table that shares `cache`, or they would
    /// get each other's blocks.
    ///
    /// Data blocks aren't read here. A corrupt data block only shows up when `get` or
    /// the iterator reaches it
    ///
    /// # Errors
    ///
    /// - [`SsTableReaderError::Io`] if the file can't be opened or read
    /// - [`SsTableReaderError::TooShort`] if the file can't hold a footer
    /// - [`SsTableReaderError::Format`] if the footer's magic is wrong
    /// - [`SsTableReaderError::BadLayout`] if the filter, metaindex, and index aren't back to
    ///   back right before the footer, or the index is empty
    /// - [`SsTableReaderError::Block`] if the metaindex or index block is corrupt
    /// - [`SsTableReaderError::Filter`] if the filter is corrupt
    /// - anything [`SsTableReader::filter_handle`] returns
    pub(crate) fn open(
        path: &Path,
        file_number: u64,
        cache: Arc<BlockCache>,
    ) -> Result<Self, SsTableReaderError> {
        let f = File::open(path)?;
        // the footer is always the last 40 bytes, so the file size says where it starts
        let file_size = f.metadata()?.len();
        if file_size < Footer::ENCODED_SIZE as u64 {
            return Err(SsTableReaderError::TooShort);
        }
        let mut buf = [0u8; Footer::ENCODED_SIZE];
        let footer_start = file_size - Footer::ENCODED_SIZE as u64;
        f.read_exact_at(&mut buf, footer_start)?;
        let footer = Footer::decode(&buf)?;

        if footer.index.end() != Some(footer_start) {
            return Err(SsTableReaderError::BadLayout);
        }

        if footer.metaindex.end() != Some(footer.index.offset) {
            return Err(SsTableReaderError::BadLayout);
        }

        let metaindex = Self::read_block(&f, footer.metaindex, footer_start)?;
        let (filter, data_end) = match Self::filter_handle(&metaindex)? {
            Some(handle) => {
                if handle.end() != Some(footer.metaindex.offset) {
                    return Err(SsTableReaderError::BadLayout);
                }
                let bytes = Self::read_bytes(&f, handle, footer.metaindex.offset)?;
                let filter = Filter::decode(bytes)?;
                (Some(filter), handle.offset)
            }
            None => (None, footer.metaindex.offset),
        };
        let index = Self::read_block(&f, footer.index, footer_start)?;
        if index.is_empty() {
            return Err(SsTableReaderError::BadLayout);
        }
        Ok(Self {
            file: f,
            data_end,
            index,
            filter,
            file_number,
            cache,
        })
    }

    /// Looks up the newest version of `target.user_key` with a seq at or below
    /// `target.seq`
    ///
    /// If the filter says the user key isn't here, nothing is read from disk
    ///
    /// Otherwise, the first index key `>= target` is the last key of the only data block that
    /// can hold it. That block is loaded and searched the same way
    ///
    /// The block is cached even if the key turns out not to be in it
    ///
    /// - `Some(Entry::Value(_))`: the key is live in this table at `target.seq`
    /// - `Some(Entry::Tombstone)`: the key was deleted, so callers must stop searching
    ///   older tables
    /// - `None`: this table has no version of the key visible at `target.seq`
    ///
    /// # Errors
    ///
    /// Returns an error if the data block can't be read, or the index record or block is
    /// corrupt. Corruption is never reported as `None`, since that would send the
    /// engine on to older tables
    pub(crate) fn get(&self, target: &InternalKey) -> Result<Option<Entry>, SsTableReaderError> {
        if let Some(filter) = &self.filter
            && !filter.may_contain(&target.user_key)
        {
            return Ok(None);
        }

        // position of the first index key >= target, which picks the only block that
        // can hold target. len() means every index key is smaller, so target is past
        // the end of the table
        let i = self.index.seek_pos(target)?;
        if i == self.index.len() {
            return Ok(None);
        }

        // load that block and search it the same way
        let block = self.data_block(i, CacheFill::Yes)?;
        match block.seek(target)? {
            Some(r) if r.key.user_key == target.user_key => Ok(Some(r.entry)),
            // landed on the next user key, so this table has no visible version
            Some(_) => Ok(None),
            // the index key is this block's last key and it's >= target, so the block
            // can't come up empty unless the file is corrupt
            None => Err(SsTableReaderError::BadIndexEntry),
        }
    }

    /// Returns data block `i`, from the cache if it's there and from disk if not
    ///
    /// On a miss the block is read and checked by [`SsTableReader::read_block`], and `fill`
    /// says whether it's added to the cache. A block that fails the checks is never cached.
    ///
    /// The block comes in an [`Arc`], so the cache and the caller can share it without copying
    /// its bytes. The caller can keep using it even if the cache evicts it.
    ///
    /// Index record `i` is block `i`'s last key mapped to block `i`'s handle. The
    /// builder stores the handle as the record's value, encoded as 16 bytes. A
    /// tombstone or a value of any other length means the index is corrupt
    ///
    /// `i` has to be less than `index.len()`
    ///
    /// # Errors
    ///
    /// - [`SsTableReaderError::BadIndexEntry`] if the index record is a tombstone
    /// - [`SsTableReaderError::Format`] if its value isn't a 16 byte handle
    /// - anything [`SsTableReader::read_block`] returns
    fn data_block(&self, i: usize, fill: CacheFill) -> Result<Arc<Block>, SsTableReaderError> {
        let index_record = self.index.record_at(i)?;

        // turn the index record's value back into the handle the builder stored
        let handle = Self::decode_handle(&index_record.entry, SsTableReaderError::BadIndexEntry)?;
        let key = BlockKey {
            file_number: self.file_number,
            offset: handle.offset,
        };

        // check block cache first
        if let Some(value) = self.cache.get(&key) {
            return Ok(value);
        }

        // otherwise read from disk
        let block = Arc::new(Self::read_block(&self.file, handle, self.data_end)?);

        // if cachefill::yes, then add it to the cache for future lookups
        if let CacheFill::Yes = fill {
            self.cache.insert(key, Arc::clone(&block));
        }
        Ok(block)
    }

    /// Finds the bloom filter's handle in the metaindex
    ///
    /// `None` means the table has no filter
    ///
    /// # Errors
    ///
    /// - [`SsTableReaderError::BadMetaindexEntry`] if the record is a tombstone
    /// - [`SsTableReaderError::Format`] if its value isn't a 16 byte handle
    /// - [`SsTableReaderError::Block`] if the record won't decode
    fn filter_handle(metaindex: &Block) -> Result<Option<BlockHandle>, SsTableReaderError> {
        let key = bloom_filter_key();
        match metaindex.seek(&key)? {
            Some(r) if r.key == key => {
                Self::decode_handle(&r.entry, SsTableReaderError::BadMetaindexEntry).map(Some)
            }
            // seek can land on a later key, which isn't the filter's
            _ => Ok(None),
        }
    }

    /// Decodes the handle stored in an index or metaindex record's value
    ///
    /// # Errors
    ///
    /// - `if_tombstone` if there's no value to decode
    /// - [`SsTableReaderError::Format`] if the value isn't a 16 byte handle
    fn decode_handle(
        entry: &Entry,
        if_tombstone: SsTableReaderError,
    ) -> Result<BlockHandle, SsTableReaderError> {
        let Entry::Value(bytes) = entry else {
            return Err(if_tombstone);
        };
        Ok(BlockHandle::decode(bytes)?)
    }

    /// Reads the bytes `handle` points at from `file`
    ///
    /// The handle has to end at or before `limit`. That check comes before the read, so
    /// a corrupt size can't make the buffer bigger than the file
    ///
    /// It takes the file as an argument instead of `&self`, so `open` can use it before the
    /// reader exists
    ///
    /// # Errors
    ///
    /// - [`SsTableReaderError::HandleOutOfBounds`] if the handle ends past `limit` or
    ///   `offset + size` overflows
    /// - [`SsTableReaderError::Io`] if the read fails
    fn read_bytes(
        file: &File,
        handle: BlockHandle,
        limit: u64,
    ) -> Result<Vec<u8>, SsTableReaderError> {
        // a corrupt handle could make offset + size wrap around, so that's out of bounds
        // too
        let end = handle
            .end()
            .ok_or(SsTableReaderError::HandleOutOfBounds(handle))?;
        if end > limit {
            return Err(SsTableReaderError::HandleOutOfBounds(handle));
        }

        // read_exact_at reads at a byte position without moving the file's cursor, so
        // a shared &File is enough
        let mut buf = vec![0u8; handle.size as usize];
        file.read_exact_at(&mut buf, handle.offset)?;
        Ok(buf)
    }

    /// Reads the block `handle` points at from `file` and checks it
    ///
    /// This is the only place blocks come off disk
    ///
    /// # Errors
    ///
    /// - anything [`SsTableReader::read_bytes`] returns
    /// - [`SsTableReaderError::Block`] if the bytes fail [`Block::decode`]
    fn read_block(
        file: &File,
        handle: BlockHandle,
        limit: u64,
    ) -> Result<Block, SsTableReaderError> {
        let buf = SsTableReader::read_bytes(file, handle, limit)?;
        // checks the checksum and offsets. records get decoded later, one at a time
        Ok(Block::decode(buf)?)
    }
}

/// Walks every record in a table in order, one data block at a time
///
/// It only holds the current data block. When that runs out, the next index record says which
/// block to load next. Blocks that are already cached get used, but new ones aren't added.
///
/// It holds the reader in an [`Arc`], a pointer that shares ownership. Every clone of
/// the `Arc` keeps the same reader alive, and the reader (and its open file) is only
/// dropped when the last clone is. So an iterator never borrows from whoever opened the
/// table. It keeps working even if the engine drops its own copy, say after compaction
/// replaces the table
///
/// Owning the reader is also what lets it be a merge [`Source`](crate::merge::Source).
/// A `Source` is a `Box<dyn Iterator>` with no lifetime, so it can't hold a borrow
pub(crate) struct SsTableIter {
    /// The table being walked, shared with whoever else holds it
    reader: Arc<SsTableReader>,
    /// Which index record to load next. Index record `i` points at data block `i`, so
    /// this is also the next block to read
    index_pos: usize,
    /// The data block being walked. `None` before the first block is read and after the
    /// last one is done
    block: Option<Arc<Block>>,
    /// Which record in `block` to hand out next
    block_pos: usize,
    /// Set at the end or after an error, so `next` keeps returning `None` instead of
    /// retrying a bad block
    done: bool,
}

impl SsTableIter {
    /// Starts before the table's first record. Nothing is read from disk until the
    /// first call to `next`
    pub(crate) fn new(reader: Arc<SsTableReader>) -> Self {
        Self {
            reader,
            index_pos: 0,
            block: None,
            block_pos: 0,
            done: false,
        }
    }
}

impl Iterator for SsTableIter {
    type Item = Result<Record, SsTableReaderError>;

    /// Hands out the next record, loading the next data block first if the current one
    /// is used up
    ///
    /// After the first error it returns that error once, then `None` from then on
    fn next(&mut self) -> Option<Result<Record, SsTableReaderError>> {
        if self.done {
            return None;
        }

        loop {
            // if the current block has a record, hand it out and return
            if let Some(block) = &self.block
                && self.block_pos < block.len()
            {
                let res = block
                    .record_at(self.block_pos)
                    .map_err(SsTableReaderError::Block);
                self.block_pos += 1;
                self.done = res.is_err();
                return Some(res);
            }

            // otherwise, check if there are still more blocks to process
            if self.index_pos == self.reader.index.len() {
                self.done = true;
                // free the last block now instead of when the iterator is dropped
                self.block = None;
                return None;
            }

            // else continue processing and loop again
            match self.reader.data_block(self.index_pos, CacheFill::No) {
                Ok(block) => {
                    self.block = Some(block);
                    self.block_pos = 0;
                    self.index_pos += 1;
                }
                Err(e) => {
                    self.done = true;
                    return Some(Err(e));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sstable::block::BlockBuilder;
    use crate::sstable::builder::SsTableBuilder;
    use crate::sstable::format::BLOOM_FILTER_KEY;
    use crate::test_util::{ikey, open_reader, val};
    use std::path::PathBuf;
    use tempfile::tempdir;

    /// Builds a table from sorted `records` and returns its path
    fn build_table(dir: &Path, target: usize, records: &[(InternalKey, Entry)]) -> PathBuf {
        let fp = dir.join("sstable.sst");
        let mut builder = SsTableBuilder::new(&fp, target).unwrap();
        for (key, entry) in records {
            builder.add(key, entry).unwrap();
        }
        builder.finish().unwrap();
        fp
    }

    fn open_table(dir: &Path, target: usize, records: &[(InternalKey, Entry)]) -> SsTableReader {
        open_reader(&build_table(dir, target, records)).unwrap()
    }

    /// The builder's round trip table. Block 0 is `[apple@3, banana@1]` and block 1 is
    /// `[grape@2]`
    fn write_table(dir: &Path) -> PathBuf {
        build_table(
            dir,
            40,
            &[
                (ikey(b"apple", 3), val(b"red")),
                (ikey(b"banana", 1), val(b"yellow")),
                (ikey(b"grape", 2), val(b"purple")),
            ],
        )
    }

    fn footer_of(bytes: &[u8]) -> Footer {
        let start = bytes.len() - Footer::ENCODED_SIZE;
        Footer::decode(bytes[start..].try_into().unwrap()).unwrap()
    }

    /// Decodes the file's footer, lets `edit` change it, and writes it back
    fn rewrite_footer(path: &Path, edit: impl FnOnce(&mut Footer)) {
        let mut bytes = std::fs::read(path).unwrap();
        let mut footer = footer_of(&bytes);
        edit(&mut footer);
        let start = bytes.len() - Footer::ENCODED_SIZE;
        bytes[start..].copy_from_slice(&footer.encode());
        std::fs::write(path, bytes).unwrap();
    }

    fn flip_byte(path: &Path, at: usize) {
        let mut bytes = std::fs::read(path).unwrap();
        bytes[at] ^= 0xff;
        std::fs::write(path, bytes).unwrap();
    }

    /// Swaps the metaindex for one whose only record is `key` mapped to whatever `edit`
    /// returns for the filter's real handle
    fn rewrite_metaindex(path: &Path, key: &[u8], edit: impl FnOnce(BlockHandle) -> Entry) {
        let bytes = std::fs::read(path).unwrap();
        let mut footer = footer_of(&bytes);
        let meta_start = footer.metaindex.offset as usize;
        let index_start = footer.index.offset as usize;
        let index_end = index_start + footer.index.size as usize;

        let metaindex = Block::decode(bytes[meta_start..index_start].to_vec()).unwrap();
        let Entry::Value(v) = metaindex.record_at(0).unwrap().entry else {
            panic!("metaindex record should hold an encoded handle");
        };
        let mut new_metaindex = BlockBuilder::new();
        let entry = edit(BlockHandle::decode(&v).unwrap());
        new_metaindex.add(&ikey(key, 0), &entry).unwrap();
        let new_metaindex = new_metaindex.finish().unwrap();

        footer.metaindex.size = new_metaindex.len() as u64;
        footer.index.offset = footer.metaindex.offset + footer.metaindex.size;
        let mut file = bytes[..meta_start].to_vec();
        file.extend_from_slice(&new_metaindex);
        file.extend_from_slice(&bytes[index_start..index_end]);
        file.extend_from_slice(&footer.encode());
        std::fs::write(path, file).unwrap();
    }

    /// Handle of data block `i`, taken from index record `i`
    fn data_handle(reader: &SsTableReader, i: usize) -> BlockHandle {
        let Entry::Value(v) = reader.index.record_at(i).unwrap().entry else {
            panic!("index record should hold an encoded handle");
        };
        BlockHandle::decode(&v).unwrap()
    }

    /// Writes a table by hand: one data block holding `data`, an empty metaindex, and an
    /// index whose only record is whatever `index_entry` returns for the data block's
    /// handle
    ///
    /// The layout is valid, so `open` succeeds and only `get` sees the bad index record
    fn write_raw_table(
        path: &Path,
        data: &[(InternalKey, Entry)],
        index_entry: impl FnOnce(BlockHandle) -> (InternalKey, Entry),
    ) {
        let mut data_block = BlockBuilder::new();
        for (key, entry) in data {
            data_block.add(key, entry).unwrap();
        }
        let data_bytes = data_block.finish().unwrap();
        let data_handle = BlockHandle {
            offset: 0,
            size: data_bytes.len() as u64,
        };

        let meta_bytes = BlockBuilder::new().finish().unwrap();
        let meta_handle = BlockHandle {
            offset: data_handle.size,
            size: meta_bytes.len() as u64,
        };

        let (index_key, index_value) = index_entry(data_handle);
        let mut index_block = BlockBuilder::new();
        index_block.add(&index_key, &index_value).unwrap();
        let index_bytes = index_block.finish().unwrap();
        let index_handle = BlockHandle {
            offset: meta_handle.offset + meta_handle.size,
            size: index_bytes.len() as u64,
        };

        let footer = Footer {
            metaindex: meta_handle,
            index: index_handle,
        };
        let mut file = data_bytes;
        file.extend_from_slice(&meta_bytes);
        file.extend_from_slice(&index_bytes);
        file.extend_from_slice(&footer.encode());
        std::fs::write(path, file).unwrap();
    }

    #[test]
    fn open_then_get() {
        let dir = tempdir().unwrap();
        let reader = open_reader(&write_table(dir.path())).unwrap();
        assert_eq!(reader.index.len(), 2);
        assert_eq!(
            reader.get(&ikey(b"banana", 5)).unwrap(),
            Some(val(b"yellow"))
        );
        // banana@1 is too new for seq 0
        assert_eq!(reader.get(&ikey(b"banana", 0)).unwrap(), None);
        // past the last index key
        assert_eq!(reader.get(&ikey(b"watermelon", 9)).unwrap(), None);
    }

    #[test]
    fn data_block_follows_its_index_record() {
        let dir = tempdir().unwrap();
        let reader = open_reader(&write_table(dir.path())).unwrap();
        let block = reader.data_block(0, CacheFill::No).unwrap();
        let keys: Vec<_> = block.iter().map(|r| r.unwrap().key).collect();
        assert_eq!(keys, vec![ikey(b"apple", 3), ikey(b"banana", 1)]);
    }

    #[test]
    fn open_rejects_bad_magic() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        let len = std::fs::metadata(&fp).unwrap().len() as usize;
        // last byte of the file is the last byte of the magic
        flip_byte(&fp, len - 1);
        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::Format(FormatError::BadMagic))
        ));
    }

    #[test]
    fn open_rejects_files_too_short_for_a_footer() {
        let dir = tempdir().unwrap();
        for size in [0, 1, Footer::ENCODED_SIZE - 1] {
            let fp = dir.path().join(format!("short{size}.sst"));
            std::fs::write(&fp, vec![0u8; size]).unwrap();
            assert!(
                matches!(open_reader(&fp), Err(SsTableReaderError::TooShort)),
                "size {size}"
            );
        }
    }

    #[test]
    fn open_rejects_index_not_ending_at_footer() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        // still in bounds, just one byte short of the footer
        rewrite_footer(&fp, |f| f.index.size -= 1);
        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::BadLayout)
        ));
    }

    #[test]
    fn open_rejects_metaindex_not_ending_at_index() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        rewrite_footer(&fp, |f| f.metaindex.offset = 0);
        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::BadLayout)
        ));
    }

    #[test]
    fn open_rejects_handle_that_overflows() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        // offset + size overflows u64
        rewrite_footer(&fp, |f| f.index.offset = u64::MAX);
        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::BadLayout)
        ));
    }

    #[test]
    fn open_rejects_empty_index() {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        // the builder never writes this, but a hand made file can: no data blocks, and
        // an empty metaindex and index back to back before the footer
        let empty = BlockBuilder::new().finish().unwrap();
        let size = empty.len() as u64;
        let footer = Footer {
            metaindex: BlockHandle { offset: 0, size },
            index: BlockHandle { offset: size, size },
        };
        let mut bytes = empty.clone();
        bytes.extend_from_slice(&empty);
        bytes.extend_from_slice(&footer.encode());
        std::fs::write(&fp, bytes).unwrap();

        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::BadLayout)
        ));
    }

    #[test]
    fn open_rejects_corrupt_index_block() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        let index = footer_of(&std::fs::read(&fp).unwrap()).index;
        flip_byte(&fp, index.offset as usize);
        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::Block(BlockError::ChecksumMismatch))
        ));
    }

    #[test]
    fn open_rejects_corrupt_metaindex_block() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        let meta = footer_of(&std::fs::read(&fp).unwrap()).metaindex;
        flip_byte(&fp, meta.offset as usize);
        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::Block(BlockError::ChecksumMismatch))
        ));
    }

    #[test]
    fn open_rejects_corrupt_filter() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        let meta = footer_of(&std::fs::read(&fp).unwrap()).metaindex;
        // the filter ends where the metaindex starts
        flip_byte(&fp, meta.offset as usize - 1);
        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::Filter(FilterError::BadChecksum))
        ));
    }

    #[test]
    fn open_rejects_filter_not_ending_at_metaindex() {
        let dir = tempdir().unwrap();
        for (offset, size) in [(110, 68), (110, 70), (109, 69), (u64::MAX, 69)] {
            let fp = write_table(dir.path());
            rewrite_metaindex(&fp, BLOOM_FILTER_KEY, |real| {
                assert_eq!((real.offset, real.size), (110, 69));
                Entry::Value(BlockHandle { offset, size }.encode().to_vec())
            });
            assert!(
                matches!(open_reader(&fp), Err(SsTableReaderError::BadLayout)),
                "({offset}, {size})"
            );
            std::fs::remove_file(&fp).unwrap();
        }
    }

    #[test]
    fn open_rejects_metaindex_entry_that_is_not_a_handle() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        rewrite_metaindex(&fp, BLOOM_FILTER_KEY, |handle| val(&handle.encode()[..15]));
        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::Format(FormatError::BadHandle(15)))
        ));
    }

    #[test]
    fn open_rejects_metaindex_entry_that_is_a_tombstone() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        rewrite_metaindex(&fp, BLOOM_FILTER_KEY, |_| Entry::Tombstone);
        assert!(matches!(
            open_reader(&fp),
            Err(SsTableReaderError::BadMetaindexEntry)
        ));
    }

    #[test]
    fn metaindex_record_with_another_key_is_not_the_filter() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        // sorts after the filter's key, so a seek for the filter lands on it
        rewrite_metaindex(&fp, b"other", |handle| {
            Entry::Value(handle.encode().to_vec())
        });
        let reader = open_reader(&fp).unwrap();
        assert!(reader.filter.is_none());
        assert_eq!(reader.get(&ikey(b"apple", 9)).unwrap(), Some(val(b"red")));
    }

    #[test]
    fn data_blocks_end_where_the_filter_starts() {
        let dir = tempdir().unwrap();
        let reader = open_reader(&write_table(dir.path())).unwrap();
        let last = data_handle(&reader, 1);
        assert_eq!(reader.data_end, last.offset + last.size);
    }

    #[test]
    fn get_skips_the_data_block_when_the_filter_says_no() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        flip_byte(&fp, 0);
        let reader = open_reader(&fp).unwrap();
        // apple and avocado both belong in block 0, which is corrupt
        assert_eq!(reader.get(&ikey(b"avocado", 9)).unwrap(), None);
        assert!(reader.get(&ikey(b"apple", 9)).is_err());
    }

    #[test]
    fn table_without_a_filter_still_works() {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        write_raw_table(&fp, &[(ikey(b"banana", 3), val(b"yellow"))], |handle| {
            (ikey(b"banana", 3), Entry::Value(handle.encode().to_vec()))
        });
        let reader = open_reader(&fp).unwrap();
        assert_eq!(
            reader.get(&ikey(b"banana", 5)).unwrap(),
            Some(val(b"yellow"))
        );
        assert_eq!(reader.get(&ikey(b"apple", 5)).unwrap(), None);
    }

    #[test]
    fn open_does_not_read_data_blocks() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        flip_byte(&fp, 0);
        let reader = open_reader(&fp).unwrap();
        assert!(matches!(
            reader.data_block(0, CacheFill::No),
            Err(SsTableReaderError::Block(BlockError::ChecksumMismatch))
        ));
    }

    #[test]
    fn open_missing_file_is_not_found() {
        let dir = tempdir().unwrap();
        assert!(matches!(
            open_reader(&dir.path().join("missing.sst")),
            Err(SsTableReaderError::Io(ref e)) if e.kind() == io::ErrorKind::NotFound
        ));
    }

    #[test]
    fn read_block_rejects_handles_past_the_limit() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        let file = File::open(&fp).unwrap();
        let limit = file.metadata().unwrap().len() - Footer::ENCODED_SIZE as u64;

        // in the file, but 4 bytes past the limit
        let past_limit = BlockHandle {
            offset: limit - 4,
            size: 8,
        };
        // offset + size overflows u64
        let overflow = BlockHandle {
            offset: u64::MAX,
            size: 1,
        };
        for handle in [past_limit, overflow] {
            assert!(
                matches!(
                    SsTableReader::read_block(&file, handle, limit),
                    Err(SsTableReaderError::HandleOutOfBounds(h)) if h == handle
                ),
                "{handle:?}"
            );
        }
    }

    #[test]
    fn get_returns_tombstones_not_none() {
        let dir = tempdir().unwrap();
        let reader = open_table(
            dir.path(),
            4096,
            &[
                (ikey(b"dog", 5), Entry::Tombstone),
                (ikey(b"dog", 3), val(b"woof")),
            ],
        );
        // a tombstone has to come back as Some, or the engine would search older tables
        assert_eq!(
            reader.get(&ikey(b"dog", 9)).unwrap(),
            Some(Entry::Tombstone)
        );
        assert_eq!(reader.get(&ikey(b"dog", 4)).unwrap(), Some(val(b"woof")));
        assert_eq!(reader.get(&ikey(b"dog", 2)).unwrap(), None);
    }

    #[test]
    fn get_follows_versions_across_a_block_boundary() {
        let dir = tempdir().unwrap();
        // target 40: block 0 = [cat@4, dog@9], block 1 = [dog@5, dog@3]
        let reader = open_table(
            dir.path(),
            40,
            &[
                (ikey(b"cat", 4), val(b"x")),
                (ikey(b"dog", 9), val(b"x")),
                (ikey(b"dog", 5), val(b"y")),
                (ikey(b"dog", 3), Entry::Tombstone),
            ],
        );
        assert_eq!(reader.index.len(), 2);
        assert_eq!(reader.get(&ikey(b"dog", 9)).unwrap(), Some(val(b"x")));
        // dog@9 is too new for seq 7, so the index sends the seek to block 1
        assert_eq!(reader.get(&ikey(b"dog", 7)).unwrap(), Some(val(b"y")));
        assert_eq!(
            reader.get(&ikey(b"dog", 4)).unwrap(),
            Some(Entry::Tombstone)
        );
        // older than every dog version, so past the last index key
        assert_eq!(reader.get(&ikey(b"dog", 2)).unwrap(), None);
        // cat@4 is too new for seq 1, and the seek lands on dog@9 instead
        assert_eq!(reader.get(&ikey(b"cat", 1)).unwrap(), None);
    }

    #[test]
    fn get_finds_every_record_at_its_own_seq() {
        let dir = tempdir().unwrap();
        let records = vec![
            (ikey(b"apple", 3), val(b"red")),
            (ikey(b"banana", 1), val(b"yellow")),
            (ikey(b"grape", 2), val(b"purple")),
            (ikey(b"kiwi", 7), Entry::Tombstone),
            (ikey(b"lime", 4), val(b"green")),
        ];
        let reader = open_table(dir.path(), 30, &records);
        assert!(reader.index.len() > 1);
        for (key, entry) in &records {
            assert_eq!(reader.get(key).unwrap().as_ref(), Some(entry), "{key:?}");
        }
    }

    #[test]
    fn get_before_the_first_key_is_none() {
        let dir = tempdir().unwrap();
        let reader = open_reader(&write_table(dir.path())).unwrap();
        // lands on apple@3 in block 0, a different user key
        assert_eq!(reader.get(&ikey(b"aaa", 9)).unwrap(), None);
        assert_eq!(reader.get(&ikey(b"", 9)).unwrap(), None);
    }

    #[test]
    fn get_matches_linear_reference() {
        let dir = tempdir().unwrap();
        // keys b, d, dd, f, each with versions 9, 6, 4 (a delete) and 1, already sorted
        let mut records = Vec::new();
        for k in [b"b".as_slice(), b"d", b"dd", b"f"] {
            for seq in [9, 6, 4, 1] {
                let entry = if seq == 4 {
                    Entry::Tombstone
                } else {
                    val(&[seq as u8])
                };
                records.push((ikey(k, seq), entry));
            }
        }
        let reader = open_table(dir.path(), 40, &records);
        assert!(reader.index.len() > 2);

        for k in [b"a".as_slice(), b"b", b"c", b"d", b"dd", b"e", b"f", b"g"] {
            for seq in 0..=10 {
                let target = ikey(k, seq);
                // first record >= target, counted only if it's the same user key
                let want = records
                    .iter()
                    .find(|(key, _)| key >= &target)
                    .filter(|(key, _)| key.user_key == target.user_key)
                    .map(|(_, entry)| entry);
                assert_eq!(
                    reader.get(&target).unwrap().as_ref(),
                    want,
                    "target {target:?}"
                );
            }
        }
    }

    #[test]
    fn get_rejects_index_entry_that_is_a_tombstone() {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        write_raw_table(&fp, &[(ikey(b"apple", 3), val(b"red"))], |_| {
            (ikey(b"apple", 3), Entry::Tombstone)
        });
        let reader = open_reader(&fp).unwrap();
        assert!(matches!(
            reader.get(&ikey(b"apple", 5)),
            Err(SsTableReaderError::BadIndexEntry)
        ));
    }

    #[test]
    fn get_rejects_index_value_that_is_not_a_handle() {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        write_raw_table(&fp, &[(ikey(b"apple", 3), val(b"red"))], |handle| {
            // one byte short of a handle
            (ikey(b"apple", 3), val(&handle.encode()[..15]))
        });
        let reader = open_reader(&fp).unwrap();
        assert!(matches!(
            reader.get(&ikey(b"apple", 5)),
            Err(SsTableReaderError::Format(FormatError::BadHandle(15)))
        ));
    }

    #[test]
    fn get_rejects_data_handle_reaching_into_the_metaindex() {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        write_raw_table(&fp, &[(ikey(b"apple", 3), val(b"red"))], |handle| {
            // one byte longer than the data block, so it ends inside the metaindex
            let too_big = BlockHandle {
                offset: handle.offset,
                size: handle.size + 1,
            };
            (ikey(b"apple", 3), Entry::Value(too_big.encode().to_vec()))
        });
        let reader = open_reader(&fp).unwrap();
        assert!(matches!(
            reader.get(&ikey(b"apple", 5)),
            Err(SsTableReaderError::HandleOutOfBounds(_))
        ));
    }

    #[test]
    fn get_rejects_index_key_missing_from_its_block() {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        // the index claims the block ends at watermelon, but it only holds apple
        write_raw_table(&fp, &[(ikey(b"apple", 3), val(b"red"))], |handle| {
            (
                ikey(b"watermelon", 1),
                Entry::Value(handle.encode().to_vec()),
            )
        });
        let reader = open_reader(&fp).unwrap();
        // the index sends mango to this block, which has nothing >= mango. returning
        // None would send the engine on to older tables
        assert!(matches!(
            reader.get(&ikey(b"mango", 5)),
            Err(SsTableReaderError::BadIndexEntry)
        ));
    }

    #[test]
    fn get_through_a_corrupt_data_block_is_an_error() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        flip_byte(&fp, 0);
        let reader = open_reader(&fp).unwrap();
        assert!(matches!(
            reader.get(&ikey(b"apple", 5)),
            Err(SsTableReaderError::Block(BlockError::ChecksumMismatch))
        ));
        // block 1 is intact, so keys there still work
        assert_eq!(
            reader.get(&ikey(b"grape", 5)).unwrap(),
            Some(val(b"purple"))
        );
    }

    #[test]
    fn iter_yields_every_record_in_order() {
        let dir = tempdir().unwrap();
        // 22 B each with a 64 B target, so 34 blocks
        let records: Vec<_> = (0..100)
            .map(|i| (ikey(format!("k{i:03}").as_bytes(), 1), val(b"v")))
            .collect();
        let reader = Arc::new(open_table(dir.path(), 64, &records));
        assert_eq!(reader.index.len(), 34);

        let got: Vec<_> = SsTableIter::new(reader)
            .map(|r| {
                let r = r.unwrap();
                (r.key, r.entry)
            })
            .collect();
        assert_eq!(got, records);
    }

    #[test]
    fn iter_keeps_returning_none_after_the_end() {
        let dir = tempdir().unwrap();
        let reader = Arc::new(open_reader(&write_table(dir.path())).unwrap());
        let mut iter = SsTableIter::new(reader);
        assert_eq!(iter.by_ref().count(), 3);
        assert!(iter.next().is_none());
        assert!(iter.next().is_none());
    }

    #[test]
    fn iter_stops_after_a_corrupt_block() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        let block_1 = data_handle(&open_reader(&fp).unwrap(), 1);
        flip_byte(&fp, block_1.offset as usize);

        let mut iter = SsTableIter::new(Arc::new(open_reader(&fp).unwrap()));
        assert_eq!(iter.next().unwrap().unwrap().key, ikey(b"apple", 3));
        assert_eq!(iter.next().unwrap().unwrap().key, ikey(b"banana", 1));
        assert!(matches!(
            iter.next(),
            Some(Err(SsTableReaderError::Block(BlockError::ChecksumMismatch)))
        ));
        // the bad block isn't retried
        assert!(iter.next().is_none());
    }

    #[test]
    fn iter_outlives_the_openers_handle() {
        let dir = tempdir().unwrap();
        let reader = Arc::new(open_reader(&write_table(dir.path())).unwrap());
        let iter = SsTableIter::new(Arc::clone(&reader));
        // the iterator's clone keeps the reader and its file open
        drop(reader);
        assert_eq!(iter.count(), 3);
    }

    #[test]
    fn iters_on_one_reader_are_independent() {
        let dir = tempdir().unwrap();
        let reader = Arc::new(open_reader(&write_table(dir.path())).unwrap());
        let mut a = SsTableIter::new(Arc::clone(&reader));
        let mut b = SsTableIter::new(reader);
        assert_eq!(a.next().unwrap().unwrap().key, ikey(b"apple", 3));
        assert_eq!(a.next().unwrap().unwrap().key, ikey(b"banana", 1));
        assert_eq!(b.next().unwrap().unwrap().key, ikey(b"apple", 3));
        assert_eq!(a.next().unwrap().unwrap().key, ikey(b"grape", 2));
    }

    /// A cache with room for every block these tests read
    fn big_cache() -> Arc<BlockCache> {
        Arc::new(BlockCache::new(1 << 20, 1))
    }

    /// Whether `cache` holds data block `i` of the table `reader` has open
    fn is_cached(cache: &BlockCache, reader: &SsTableReader, file_number: u64, i: usize) -> bool {
        let offset = data_handle(reader, i).offset;
        cache
            .get(&BlockKey {
                file_number,
                offset,
            })
            .is_some()
    }

    #[test]
    fn get_caches_only_the_block_it_read() {
        let dir = tempdir().unwrap();
        let cache = big_cache();
        let reader = SsTableReader::open(&write_table(dir.path()), 7, Arc::clone(&cache)).unwrap();
        assert!(!is_cached(&cache, &reader, 7, 0));
        assert!(!is_cached(&cache, &reader, 7, 1));

        reader.get(&ikey(b"grape", 9)).unwrap();
        assert!(!is_cached(&cache, &reader, 7, 0));
        assert!(is_cached(&cache, &reader, 7, 1));
    }

    #[test]
    fn a_cached_block_is_not_read_from_disk_again() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        let reader = SsTableReader::open(&fp, 7, big_cache()).unwrap();
        let block_1 = data_handle(&reader, 1);
        assert_eq!(reader.get(&ikey(b"apple", 9)).unwrap(), Some(val(b"red")));

        // both blocks are bad on disk now, so only a cached one can still be read
        flip_byte(&fp, 0);
        flip_byte(&fp, block_1.offset as usize);
        assert_eq!(reader.get(&ikey(b"apple", 9)).unwrap(), Some(val(b"red")));
        // banana was never looked up, but it's in the same block as apple
        assert_eq!(
            reader.get(&ikey(b"banana", 9)).unwrap(),
            Some(val(b"yellow"))
        );
        assert!(reader.get(&ikey(b"grape", 9)).is_err());
    }

    #[test]
    fn a_block_is_cached_even_when_the_key_is_not_in_it() {
        let dir = tempdir().unwrap();
        let cache = big_cache();
        let reader = SsTableReader::open(&write_table(dir.path()), 7, Arc::clone(&cache)).unwrap();
        // the filter knows apple, but its only version is too new for seq 1
        assert_eq!(reader.get(&ikey(b"apple", 1)).unwrap(), None);
        assert!(is_cached(&cache, &reader, 7, 0));
    }

    #[test]
    fn a_corrupt_block_is_not_cached() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        let cache = big_cache();
        let reader = SsTableReader::open(&fp, 7, Arc::clone(&cache)).unwrap();

        flip_byte(&fp, 0);
        for _ in 0..2 {
            assert!(matches!(
                reader.get(&ikey(b"apple", 9)),
                Err(SsTableReaderError::Block(BlockError::ChecksumMismatch))
            ));
            assert!(!is_cached(&cache, &reader, 7, 0));
        }
        // flipping it back repairs the block
        flip_byte(&fp, 0);
        assert_eq!(reader.get(&ikey(b"apple", 9)).unwrap(), Some(val(b"red")));
    }

    #[test]
    fn tables_sharing_a_cache_do_not_mix_up_their_blocks() {
        // both tables have a block at offset 0, and only the file number tells them apart
        let (dir_a, dir_b) = (tempdir().unwrap(), tempdir().unwrap());
        let cache = big_cache();
        let open = |dir: &Path, file_number, value| {
            let path = build_table(dir, 40, &[(ikey(b"apple", 1), val(value))]);
            SsTableReader::open(&path, file_number, Arc::clone(&cache)).unwrap()
        };
        let a = open(dir_a.path(), 7, b"red");
        let b = open(dir_b.path(), 8, b"green");
        for _ in 0..2 {
            assert_eq!(a.get(&ikey(b"apple", 9)).unwrap(), Some(val(b"red")));
            assert_eq!(b.get(&ikey(b"apple", 9)).unwrap(), Some(val(b"green")));
        }
    }

    #[test]
    fn iter_does_not_add_to_the_cache() {
        let dir = tempdir().unwrap();
        let cache = big_cache();
        let reader =
            Arc::new(SsTableReader::open(&write_table(dir.path()), 7, Arc::clone(&cache)).unwrap());
        assert_eq!(SsTableIter::new(Arc::clone(&reader)).count(), 3);
        assert!(!is_cached(&cache, &reader, 7, 0));
        assert!(!is_cached(&cache, &reader, 7, 1));
    }

    #[test]
    fn iter_uses_blocks_that_are_already_cached() {
        let dir = tempdir().unwrap();
        let fp = write_table(dir.path());
        let reader = Arc::new(SsTableReader::open(&fp, 7, big_cache()).unwrap());
        reader.get(&ikey(b"apple", 9)).unwrap();

        // block 0 is bad on disk but cached, so the iterator still gets through it
        flip_byte(&fp, 0);
        let keys: Vec<_> = SsTableIter::new(reader).map(|r| r.unwrap().key).collect();
        assert_eq!(
            keys,
            [ikey(b"apple", 3), ikey(b"banana", 1), ikey(b"grape", 2)]
        );
    }

    #[test]
    fn threads_get_the_right_values_when_the_cache_is_too_small() {
        let dir = tempdir().unwrap();
        let records: Vec<_> = (0..100)
            .map(|i| {
                let key = format!("k{i:03}");
                (ikey(key.as_bytes(), 1), val(key.as_bytes()))
            })
            .collect();
        // 3 records of 25 B plus 20 B of offsets, n and checksum is 95 B, so 5 blocks fit
        let path = build_table(dir.path(), 64, &records);
        let reader = SsTableReader::open(&path, 7, Arc::new(BlockCache::new(500, 1))).unwrap();
        assert_eq!(reader.index.len(), 34);

        std::thread::scope(|s| {
            for thread in 0..4 {
                let (reader, records) = (&reader, &records);
                s.spawn(move || {
                    for step in 0..1_000 {
                        // each thread goes through the keys in its own order
                        let (key, entry) = &records[(step * (2 * thread + 1) + thread) % 100];
                        assert_eq!(reader.get(key).unwrap().as_ref(), Some(entry), "{key:?}");
                    }
                });
            }
        });
    }
}
