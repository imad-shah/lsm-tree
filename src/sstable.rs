//! this stuff needs to go here:
//! file layout [data blocks][metaindex][index][footer])
//! mimicking whats in the sstable/ module comments,
//! whenever i get to it

mod block;
mod builder;
mod format;
mod reader;
pub(crate) use builder::{SsTableBuilder, SsTableBuilderError};
pub(crate) use reader::{SsTableIter, SsTableReader, SsTableReaderError};
