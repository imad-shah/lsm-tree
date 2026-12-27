//! Writes sorted records into a new SSTable file, block by block
//!
//! The layout of a finished table is in the [`sstable`](super) module docs
//!
//! Records collect in a data block until they reach `block_size_target` bytes. Then the
//! block is cut and written to the file. Each data block is a [`block`](super::block) of
//! records in ascending [`InternalKey`] order
//!
//! The index block has one record per data block. Its key is the last key in that data
//! block and its value is the encoded [`BlockHandle`] of that data block
//!
//! Since the index keys are each block's last key, a reader can binary search the index
//! for the first key `>=` the one it wants. That data block is the only one that can
//! hold it
//!
//! Every user key also goes into a [`bloom_filter`](super::bloom_filter), which is written
//! after the last data block. The metaindex block has one record, [`BLOOM_FILTER_KEY`] mapped
//! to the filter's handle
//!
//! The [`Footer`] at the end points at the metaindex and index blocks

use crate::entry::Entry;
use crate::keys::{InternalKey, SeqNum};
use crate::sstable::block::{BlockBuilder, BlockError};
use crate::sstable::bloom_filter::FilterBuilder;
use crate::sstable::format::{BLOOM_FILTER_KEY, BlockHandle, Footer};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

/// Errors from building an SSTable
#[derive(Debug)]
pub(crate) enum SsTableBuilderError {
    /// The file couldn't be created, written, or synced. If a file was already at the
    /// path, the inner error's kind is `ErrorKind::AlreadyExists`
    Io(io::Error),
    /// A record couldn't be added to a block, or a block couldn't be finished
    Block(BlockError),
    /// [`SsTableBuilder::finish`] was called before any record was added
    Empty,
}

impl From<io::Error> for SsTableBuilderError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<BlockError> for SsTableBuilderError {
    fn from(value: BlockError) -> Self {
        Self::Block(value)
    }
}

/// Writes an SSTable one record at a time
///
/// Records collect in a data block until it's full. Then the block is written to the
/// file, and its last key and handle go into the index. [`SsTableBuilder::finish`]
/// writes the rest and syncs the file
///
/// If any call returns an error, the file is left half written. Drop the builder and
/// remove the file
pub(crate) struct SsTableBuilder {
    /// Where the bytes go, opened in `new` and written to every time a block is cut
    file: File,
    /// Bytes written so far, which is also where the next write starts
    offset: u64,
    /// Collects records until the block is full and needs to be cut
    data_block: BlockBuilder,
    /// A data block is cut once its records reach this many bytes
    block_size_target: usize,
    /// Gets one record per data block written, the block's last key mapped to its
    /// encoded [`BlockHandle`]
    index_block: BlockBuilder,
    /// Collects every user key added, tombstones included
    filter: FilterBuilder,
    /// Last key added. Becomes the index key when a data block is cut, and the table's
    /// largest key in `finish`
    last_key: Option<InternalKey>,
    /// First key added. There's no `largest` field since that's just `last_key`
    smallest: Option<InternalKey>,
    /// Lowest `seq` across every record
    min_seq: SeqNum,
    /// Highest `seq` across every record
    max_seq: SeqNum,
    /// Records added so far
    n: u64,
}

impl SsTableBuilder {
    /// Creates a new file at `path` for the table
    ///
    /// A data block is cut after the add that brings its records to `block_size_target`
    /// bytes or more. So a block can run over the target by up to one record, plus the
    /// offsets and trailer [`BlockBuilder::finish`] adds
    ///
    /// # Errors
    ///
    /// Returns [`SsTableBuilderError::Io`] if the file can't be created, with kind
    /// `AlreadyExists` if a file is already at `path`
    pub(crate) fn new(path: &Path, block_size_target: usize) -> Result<Self, SsTableBuilderError> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;

        Ok(Self {
            file,
            offset: 0,
            data_block: BlockBuilder::new(),
            block_size_target,
            index_block: BlockBuilder::new(),
            filter: FilterBuilder::new(),
            last_key: None,
            smallest: None,
            min_seq: SeqNum::MAX,
            max_seq: SeqNum::MIN,
            n: 0,
        })
    }

    /// Adds one record, then cuts the data block if it's full
    ///
    /// # Errors
    ///
    /// - [`SsTableBuilderError::Block`] if the key or value is too long to encode
    /// - [`SsTableBuilderError::Io`] if cutting the block fails to write it
    pub(crate) fn add(
        &mut self,
        key: &InternalKey,
        entry: &Entry,
    ) -> Result<(), SsTableBuilderError> {
        if let Some(last_key) = &self.last_key {
            debug_assert!(key > last_key, "keys must be added in ascending order");
        }
        self.data_block.add(key, entry)?;
        self.filter.add(&key.user_key);
        if self.smallest.is_none() {
            self.smallest = Some(key.clone());
        }
        self.min_seq = self.min_seq.min(key.seq);
        self.max_seq = self.max_seq.max(key.seq);
        self.last_key = Some(key.clone());
        self.n += 1;

        if self.data_block.records_size() >= self.block_size_target {
            self.cut_data_block()?;
        }
        Ok(())
    }

    /// Writes all records added so far and returns a summary of the table
    ///
    /// After any leftover data block, this writes the bloom filter, the metaindex block, the
    /// index block, and the footer, then syncs the file
    ///
    /// # Errors
    ///
    /// - [`SsTableBuilderError::Empty`] if no records were added. The empty file stays
    ///   at the path
    /// - [`SsTableBuilderError::Io`] if a write or the sync fails
    /// - [`SsTableBuilderError::Block`] if a block can't be finished
    pub(crate) fn finish(mut self) -> Result<SsTableMeta, SsTableBuilderError> {
        // smallest is set by the first add, so none means no records were added
        let Some(smallest) = self.smallest.take() else {
            return Err(SsTableBuilderError::Empty);
        };
        // cut whatever didn't reach the block size target
        if !self.data_block.is_empty() {
            self.cut_data_block()?;
        }

        // the filter already ends with its own checksum, so it's written as is instead of
        // through a BlockBuilder
        let filter = std::mem::take(&mut self.filter);
        let filter_bytes = filter.finish();
        let filter_handle = self.append(&filter_bytes)?;

        // the metaindex says where the filter landed
        let key = InternalKey {
            user_key: BLOOM_FILTER_KEY.to_vec(),
            seq: 0,
        };
        let entry = Entry::Value(filter_handle.encode().to_vec());

        let mut metaindex_block = BlockBuilder::new();
        metaindex_block.add(&key, &entry)?;
        let metaindex_bytes = metaindex_block.finish()?;
        let metaindex_handle = self.append(&metaindex_bytes)?;

        // the index got a record every time a data block was cut, so it only needs
        // finishing and writing
        let index_block = std::mem::take(&mut self.index_block);
        let index_bytes = index_block.finish()?;
        let index_handle = self.append(&index_bytes)?;
        let largest = self
            .last_key
            .take()
            .expect("smallest is set, so a key was added");

        // the footer needs both handles above, so it goes last
        let footer = Footer {
            metaindex: metaindex_handle,
            index: index_handle,
        };
        self.append(&footer.encode())?;

        self.file.sync_all()?;
        Ok(SsTableMeta {
            smallest,
            largest,
            min_seq: self.min_seq,
            max_seq: self.max_seq,
            n: self.n,
            file_size: self.offset,
        })
    }

    /// Roughly how many bytes this table will take on disk, so the caller can decide
    /// when to stop adding to this one and start a new one
    ///
    /// It's an estimate because it leaves out the current block's offsets and trailer,
    /// the filter, the metaindex, the index, and the footer. That's fine, because compaction
    /// only needs to know roughly how big the file is getting to decide when to start the
    /// next one
    pub(crate) fn estimated_size(&self) -> u64 {
        self.offset + self.data_block.records_size() as u64
    }

    /// Writes the current data block and adds its last key and handle to the index
    ///
    /// # Errors
    ///
    /// - [`SsTableBuilderError::Block`] if the block can't be finished or the index
    ///   record can't be added
    /// - [`SsTableBuilderError::Io`] if the write fails
    fn cut_data_block(&mut self) -> Result<(), SsTableBuilderError> {
        debug_assert!(!self.data_block.is_empty());
        let data_block = std::mem::take(&mut self.data_block);
        let bytes = data_block.finish()?;
        let handle = self.append(&bytes)?;
        let last_key = self
            .last_key
            .as_ref()
            .expect("data block is not empty, so a key was added");
        self.index_block
            .add(last_key, &Entry::Value(handle.encode().to_vec()))?;
        Ok(())
    }

    /// Writes `bytes` at the end of the file and returns where they landed
    ///
    /// # Errors
    ///
    /// Returns [`SsTableBuilderError::Io`] if the write fails
    fn append(&mut self, bytes: &[u8]) -> Result<BlockHandle, SsTableBuilderError> {
        let handle = BlockHandle {
            offset: self.offset,
            size: bytes.len() as u64,
        };
        self.file.write_all(bytes)?;
        self.offset += handle.size;
        Ok(handle)
    }
}

/// What [`SsTableBuilder::finish`] reports about the table it wrote
#[derive(Debug)]
pub(crate) struct SsTableMeta {
    /// First key in the table
    pub(crate) smallest: InternalKey,
    /// Last key in the table
    pub(crate) largest: InternalKey,
    /// Lowest `seq` across every record
    pub(crate) min_seq: SeqNum,
    /// Highest `seq` across every record
    pub(crate) max_seq: SeqNum,
    /// Number of records, tombstones included
    pub(crate) n: u64,
    /// Size of the whole file in bytes, footer included
    pub(crate) file_size: u64,
}

#[cfg(test)]
mod tests {
    // record sizes below are 17 + key len + value len, and a tombstone has no value

    use super::*;
    use crate::sstable::block::Block;
    use crate::sstable::bloom_filter::Filter;
    use crate::test_util::{ikey, val};
    use tempfile::tempdir;

    /// A finished table read back by hand through the footer and index
    struct Parsed {
        /// One per data block, in order
        index_keys: Vec<InternalKey>,
        /// Each data block's records, in order
        blocks: Vec<Vec<(InternalKey, Entry)>>,
        /// The filter's encoded bytes
        filter: Vec<u8>,
    }

    /// The bytes `handle` points at
    fn slice(bytes: &[u8], handle: BlockHandle) -> Vec<u8> {
        let start = handle.offset as usize;
        bytes[start..start + handle.size as usize].to_vec()
    }

    /// Decodes the block `handle` points at
    fn read_block(bytes: &[u8], handle: BlockHandle) -> Block {
        Block::decode(slice(bytes, handle)).unwrap()
    }

    /// Builds a table from `records` and reads it back
    ///
    /// Also checks what every table must satisfy. The data blocks, filter, metaindex, index,
    /// and footer sit back to back in that order and fill the file. No data block is empty,
    /// each index key is its block's last key, and the records come back exactly once,
    /// in order
    fn build_and_parse(target: usize, records: &[(InternalKey, Entry)]) -> (SsTableMeta, Parsed) {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        let mut builder = SsTableBuilder::new(&fp, target).unwrap();
        for (key, entry) in records {
            builder.add(key, entry).unwrap();
        }
        let meta = builder.finish().unwrap();

        let bytes = std::fs::read(&fp).unwrap();
        assert_eq!(meta.file_size, bytes.len() as u64);
        let footer_bytes = bytes[bytes.len() - Footer::ENCODED_SIZE..]
            .try_into()
            .unwrap();
        let footer = Footer::decode(footer_bytes).unwrap();

        let mut parsed = Parsed {
            index_keys: Vec::new(),
            blocks: Vec::new(),
            filter: Vec::new(),
        };
        // the first data block starts at 0 and each next one starts where the last ended
        let mut next_offset = 0;
        for index_record in read_block(&bytes, footer.index).iter() {
            let index_record = index_record.unwrap();
            let Entry::Value(v) = index_record.entry else {
                panic!("index entry should hold an encoded handle");
            };
            let handle = BlockHandle::decode(&v).unwrap();
            assert_eq!(handle.offset, next_offset);
            next_offset = handle.offset + handle.size;

            let block: Vec<_> = read_block(&bytes, handle)
                .iter()
                .map(|r| {
                    let r = r.unwrap();
                    (r.key, r.entry)
                })
                .collect();
            assert!(!block.is_empty(), "data block is empty");
            assert_eq!(index_record.key, block.last().unwrap().0);
            parsed.index_keys.push(index_record.key);
            parsed.blocks.push(block);
        }

        let metaindex = read_block(&bytes, footer.metaindex);
        assert_eq!(metaindex.len(), 1, "metaindex should only hold the filter");
        let filter_record = metaindex.record_at(0).unwrap();
        assert_eq!(filter_record.key, ikey(BLOOM_FILTER_KEY, 0));
        let Entry::Value(v) = filter_record.entry else {
            panic!("metaindex entry should hold an encoded handle");
        };
        let filter_handle = BlockHandle::decode(&v).unwrap();
        assert_eq!(filter_handle.offset, next_offset);
        assert_eq!(
            footer.metaindex.offset,
            filter_handle.offset + filter_handle.size
        );
        parsed.filter = slice(&bytes, filter_handle);

        assert_eq!(
            footer.index.offset,
            footer.metaindex.offset + footer.metaindex.size
        );
        assert_eq!(
            footer.index.offset + footer.index.size + Footer::ENCODED_SIZE as u64,
            meta.file_size
        );

        let got: Vec<_> = parsed.blocks.iter().flatten().collect();
        let want: Vec<_> = records.iter().collect();
        assert_eq!(got, want);

        (meta, parsed)
    }

    #[test]
    fn round_trip_with_leftover_block() {
        // apple -> red (25 B) and banana -> yellow (29 B) make 54 >= 40, so block 0 ends
        // at banana. grape -> purple (28 B) is left over and finish cuts it
        let records = vec![
            (ikey(b"apple", 3), val(b"red")),
            (ikey(b"banana", 1), val(b"yellow")),
            (ikey(b"grape", 2), val(b"purple")),
        ];
        let (meta, parsed) = build_and_parse(40, &records);

        assert_eq!(
            parsed.index_keys,
            vec![ikey(b"banana", 1), ikey(b"grape", 2)]
        );
        assert_eq!(meta.smallest, ikey(b"apple", 3));
        assert_eq!(meta.largest, ikey(b"grape", 2));
        assert_eq!((meta.min_seq, meta.max_seq, meta.n), (1, 3, 3));
    }

    #[test]
    fn finish_with_no_records_is_empty() {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        let builder = SsTableBuilder::new(&fp, 40).unwrap();
        assert!(matches!(builder.finish(), Err(SsTableBuilderError::Empty)));
        // `new` already created the file, so it's left behind empty for the caller to remove
        assert_eq!(std::fs::metadata(&fp).unwrap().len(), 0);
    }

    #[test]
    fn estimated_size_counts_written_and_open_bytes() {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        let mut builder = SsTableBuilder::new(&fp, 40).unwrap();
        assert_eq!(builder.estimated_size(), 0);

        // apple -> red is 25 B, still in the open block
        builder.add(&ikey(b"apple", 3), &val(b"red")).unwrap();
        assert_eq!(builder.estimated_size(), 25);

        // banana -> yellow makes 54 B, so the block is cut and written with its
        // offsets (8 B) and trailer (8 B), 70 B in total
        builder.add(&ikey(b"banana", 1), &val(b"yellow")).unwrap();
        assert_eq!(builder.estimated_size(), 70);

        // grape -> purple is 28 B in the new open block
        builder.add(&ikey(b"grape", 2), &val(b"purple")).unwrap();
        assert_eq!(builder.estimated_size(), 98);

        // finish adds what the estimate leaves out
        let meta = builder.finish().unwrap();
        assert!(meta.file_size > 98);
    }

    #[test]
    fn new_refuses_to_overwrite_an_existing_file() {
        let dir = tempdir().unwrap();
        let fp = dir.path().join("sstable.sst");
        let mut builder = SsTableBuilder::new(&fp, 40).unwrap();
        builder.add(&ikey(b"apple", 1), &val(b"red")).unwrap();
        builder.finish().unwrap();
        let before = std::fs::read(&fp).unwrap();

        assert!(matches!(
            SsTableBuilder::new(&fp, 40),
            Err(SsTableBuilderError::Io(ref e)) if e.kind() == io::ErrorKind::AlreadyExists
        ));
        // the existing table wasn't truncated or touched
        assert_eq!(std::fs::read(&fp).unwrap(), before);
    }

    #[test]
    fn cut_on_last_add_leaves_no_empty_block() {
        // apple -> red is 25 B and banana -> yellow is 29 B, exactly 54 together,
        // so the second add cuts and finish has nothing left over
        let records = vec![
            (ikey(b"apple", 3), val(b"red")),
            (ikey(b"banana", 1), val(b"yellow")),
        ];
        let (_, parsed) = build_and_parse(54, &records);
        // no second index entry with the same key
        assert_eq!(parsed.index_keys, vec![ikey(b"banana", 1)]);
    }

    #[test]
    fn single_record_table() {
        let records = vec![(ikey(b"kiwi", 7), val(b"green"))];
        let (meta, parsed) = build_and_parse(4096, &records);
        assert_eq!(parsed.blocks.len(), 1);
        assert_eq!(meta.smallest, meta.largest);
        assert_eq!((meta.min_seq, meta.max_seq, meta.n), (7, 7, 1));
    }

    #[test]
    fn zero_target_puts_each_record_in_its_own_block() {
        let records = vec![
            (ikey(b"a", 3), val(b"1")),
            (ikey(b"b", 2), val(b"2")),
            (ikey(b"c", 1), val(b"3")),
        ];
        let (_, parsed) = build_and_parse(0, &records);
        let keys: Vec<_> = records.iter().map(|(k, _)| k.clone()).collect();
        assert_eq!(parsed.index_keys, keys);
    }

    #[test]
    fn large_target_keeps_everything_in_one_block() {
        let records = vec![
            (ikey(b"a", 3), val(b"1")),
            (ikey(b"b", 2), val(b"2")),
            (ikey(b"c", 1), val(b"3")),
        ];
        let (_, parsed) = build_and_parse(4096, &records);
        assert_eq!(parsed.blocks.len(), 1);
    }

    #[test]
    fn many_records_fill_many_blocks() {
        // k000 -> v is 22 B, so 3 records make 66 >= 64 and every block holds 3.
        // 100 records make 33 full blocks plus 1 leftover
        let records: Vec<_> = (0..100)
            .map(|i| (ikey(format!("k{i:03}").as_bytes(), 1), val(b"v")))
            .collect();
        let (meta, parsed) = build_and_parse(64, &records);
        assert_eq!(parsed.blocks.len(), 34);
        assert!(parsed.blocks[..33].iter().all(|b| b.len() == 3));
        assert_eq!(parsed.blocks[33].len(), 1);
        assert_eq!(meta.n, 100);
    }

    #[test]
    fn one_user_keys_versions_can_span_blocks() {
        // cat@4 -> x and dog@9 -> x are 21 B each, 42 >= 40, so block 0 ends at dog@9.
        // dog@5 -> y (21 B) and dog@3 tombstone (20 B) make 41 >= 40, so block 1 ends at dog@3
        let records = vec![
            (ikey(b"cat", 4), val(b"x")),
            (ikey(b"dog", 9), val(b"x")),
            (ikey(b"dog", 5), val(b"y")),
            (ikey(b"dog", 3), Entry::Tombstone),
        ];
        let (_, parsed) = build_and_parse(40, &records);
        assert_eq!(parsed.index_keys, vec![ikey(b"dog", 9), ikey(b"dog", 3)]);
    }

    #[test]
    fn empty_keys_values_and_non_utf8_round_trip() {
        // 17 B, 17 B, 21 B with a 20 B target: two blocks
        let records = vec![
            (ikey(b"", 2), val(b"")),
            (ikey(b"", 1), Entry::Tombstone),
            (ikey(&[0x00, 0xff], 3), val(&[0xde, 0xad])),
        ];
        let (meta, parsed) = build_and_parse(20, &records);
        assert_eq!(parsed.blocks.len(), 2);
        assert_eq!(meta.smallest, ikey(b"", 2));
        assert_eq!(meta.largest, ikey(&[0x00, 0xff], 3));
    }

    #[test]
    fn filter_has_the_keys_of_every_block() {
        let records: Vec<_> = (0..1000)
            .map(|i| (ikey(format!("k{i:03}").as_bytes(), 1), val(b"v")))
            .collect();
        let (_, parsed) = build_and_parse(64, &records);
        assert!(parsed.blocks.len() > 100);

        let filter = Filter::decode(parsed.filter).unwrap();
        for (key, _) in &records {
            assert!(filter.may_contain(&key.user_key), "{key:?}");
        }
        let wrong = (0..1000)
            .filter(|i| filter.may_contain(format!("x{i:03}").as_bytes()))
            .count();
        assert!(wrong < 50, "{wrong} of 1000");
    }

    #[test]
    fn filter_has_tombstones() {
        let records = vec![
            (ikey(b"apple", 1), val(b"red")),
            (ikey(b"banana", 2), Entry::Tombstone),
        ];
        let (_, parsed) = build_and_parse(4096, &records);
        let filter = Filter::decode(parsed.filter).unwrap();
        assert!(filter.may_contain(b"banana"));
    }

    #[test]
    fn filter_counts_versions_of_one_key_once() {
        let versions: Vec<_> = (1..=100)
            .rev()
            .map(|seq| (ikey(b"apple", seq), val(b"red")))
            .collect();
        let (_, many) = build_and_parse(64, &versions);
        let (_, one) = build_and_parse(64, &versions[..1]);
        assert_eq!(many.filter, one.filter);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "ascending order")]
    fn out_of_order_add_panics_in_debug() {
        let dir = tempdir().unwrap();
        let mut builder = SsTableBuilder::new(&dir.path().join("sstable.sst"), 40).unwrap();
        builder.add(&ikey(b"banana", 1), &val(b"yellow")).unwrap();
        let _ = builder.add(&ikey(b"apple", 1), &val(b"red"));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "ascending order")]
    fn duplicate_key_add_panics_in_debug() {
        let dir = tempdir().unwrap();
        let mut builder = SsTableBuilder::new(&dir.path().join("sstable.sst"), 40).unwrap();
        builder.add(&ikey(b"apple", 1), &val(b"red")).unwrap();
        let _ = builder.add(&ikey(b"apple", 1), &val(b"green"));
    }
}
