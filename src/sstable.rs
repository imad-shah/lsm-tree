//! An immutable file of records in [`InternalKey`](crate::keys::InternalKey) order
//!
//! Every part is written back to back:
//!
//! ```text
//! ┌──────────────┬─────┬──────────────┬─────────────────┬─────────────┬────────┐
//! │ data block 0 │ ... │ data block n │ metaindex block │ index block │ footer │
//! └──────────────┴─────┴──────────────┴─────────────────┴─────────────┴────────┘
//! ```
//!
//! The footer is always the last 40 bytes, so a reader starts there. Its two handles
//! point at the metaindex & index blocks, and each index record points at one data
//! block
//!
//! Example with two data blocks, data block 0 is 4100 bytes ending at `fig`
//! and data block 1 is 1900 bytes ending at `pear`:
//!
//! ```text
//! offset  size  part
//! 0       4100  data block 0
//! 4100    1900  data block 1
//! 6000    8     metaindex block, no records yet so just n + checksum = 8b
//! 6008    89    index block
//! 6097    40    footer
//!
//! total file size: 6137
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
//! The footer holds the metaindex handle `(6000, 8)`, the index handle `(6008, 89)`, and
//! the magic
//!
//! - [`block`]: the format every block uses, sorted records then offsets and a checksum
//! - [`format`](mod@format): byte layout of block handles and the footer
//! - [`builder`]: writes a table
//! - [`reader`]: opens a table for point lookups and in-order iteration

mod block;
mod bloom_filter;
mod builder;
mod format;
mod reader;
pub(crate) use builder::{SsTableBuilder, SsTableBuilderError, SsTableMeta};
pub(crate) use reader::{SsTableIter, SsTableReader, SsTableReaderError};
