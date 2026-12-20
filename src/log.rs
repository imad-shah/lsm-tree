//! an append-only file of records that detects a cut-off or damaged end
mod format;
pub(crate) mod reader;
pub(crate) mod writer;
