//! An immutable file of records in [`InternalKey`](crate::keys::InternalKey) order
//!
//! Every part is written back to back:
//!
//! ```text
//! ┌──────────────┬─────┬──────────────┬──────────────┬─────────────────┬─────────────┬────────┐
//! │ data block 0 │ ... │ data block n │ bloom filter │ metaindex block │ index block │ footer │
//! └──────────────┴─────┴──────────────┴──────────────┴─────────────────┴─────────────┴────────┘
//! ```
//!
//! The footer is always the last 40 bytes, so a reader starts there. Its two handles
//! point at the metaindex & index blocks. Each index record points at one data block, and
//! the one metaindex record points at the bloom filter
//!
//! Example with 200 user keys in two data blocks, data block 0 is 4100 bytes ending at `fig`
//! and data block 1 is 1900 bytes ending at `pear`:
//!
//! ```text
//! offset  size  part
//! 0       4100  data block 0
//! 4100    1900  data block 1
//! 6000    261   bloom filter
//! 6261    57    metaindex block
//! 6318    89    index block
//! 6407    40    footer
//!
//! total file size: 6447
//! ```
//!
//! Calculating the bloom filter:
//! Each key gets 10 bits, so 200 keys need 2000 bits. That rounds up to 4 lines of 64 bytes,
//! plus a 5 byte trailer = 261
//!
//! Calculating the metaindex block:
//!
//! ```text
//! filter.bloom -> (6000, 261)    17 + 12 + 16 = 45
//! offsets     1 record x 4 bytes              =  4
//! n                                           =  4
//! checksum                                    =  4
//!                                               57 bytes total
//! ```
//!
//! Calculating the index block:
//! The index block keeps one record per data block. Each record is 17 bytes
//! for the header + key len + 16 bytes for the (offset, size). Then the offsets,
//! n, and checksum:
//!
//! ```text
//! fig -> (0, 4100)               17 + 3 + 16 = 36
//! pear -> (4100, 1900)           17 + 4 + 16 = 37
//! offsets     2 records x 4 bytes each       =  8
//! n                                          =  4
//! checksum                                   =  4
//!                                              89 bytes total
//! ```
//!
//! The footer holds the metaindex handle `(6261, 57)`, the index handle `(6318, 89)`, and
//! the magic
//!
//! - [`block`]: the format every block uses, sorted records then offsets and a checksum
//! - [`format`](mod@format): byte layout of block handles and the footer
//! - [`block_cache`]: keeps recently used data blocks in memory, shared by every table
//! - [`bloom_filter`]: tells a lookup when a key can't be in the table
//! - [`builder`]: writes a table
//! - [`reader`]: opens a table for point lookups and in-order iteration

mod block;
mod block_cache;
mod bloom_filter;
mod builder;
mod format;
mod reader;
pub(crate) use block_cache::{BlockCache, NUM_SHARDS};
pub(crate) use builder::{SsTableBuilder, SsTableBuilderError, SsTableMeta};
pub(crate) use reader::{SsTableIter, SsTableReader, SsTableReaderError};
