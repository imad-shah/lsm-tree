//! Byte layout of block handles and the table footer
//!
//! The builder writes handles and the footer, and the reader reads them. If each side had
//! its own encode/decode, they could drift. Keeping both directions in this one module
//! means there's one definition of the bytes
//!
//! A [`BlockHandle`] is two little-endian `u64`s:
//!
//! ```text
//! offset: 0        8        16
//!         ┌────────┬────────┐
//!         │ offset │ size   │
//!         │ 8 B    │ 8 B    │
//!         └────────┴────────┘
//! ```
//!
//! The [`Footer`] is two handles and then [`MAGIC`]:
//!
//! ```text
//! offset: 0                  16                 32      40
//!         ┌──────────────────┬──────────────────┬───────┐
//!         │ metaindex handle │ index handle     │ magic │
//!         │ 16 B             │ 16 B             │ 8 B   │
//!         └──────────────────┴──────────────────┴───────┘
//! ```

use crate::keys::InternalKey;

/// Last 8 bytes of every table, marks the file as an SSTable
///
/// The trailing `01` is the format version, so a file from another version fails with
/// [`FormatError::BadMagic`]
pub(crate) const MAGIC: &[u8; 8] = b"LSMTBL01";

/// Metaindex key of the bloom filter's handle
pub(crate) const BLOOM_FILTER_KEY: &[u8] = b"filter.bloom";

/// [`BLOOM_FILTER_KEY`] as the metaindex stores it. Metaindex records have no versions, so the
/// seq is always 0
pub(crate) fn bloom_filter_key() -> InternalKey {
    InternalKey {
        user_key: BLOOM_FILTER_KEY.to_vec(),
        seq: 0,
    }
}

/// Errors from decoding a handle or footer
#[derive(Debug)]
pub(crate) enum FormatError {
    /// A handle wasn't [`BlockHandle::ENCODED_SIZE`] bytes. Carries the length it got
    BadHandle(usize),
    /// The footer's last 8 bytes weren't [`MAGIC`], so this isn't an SSTable or it's
    /// from another format version
    BadMagic,
}

/// Where a block lives in the file
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct BlockHandle {
    /// Where the block starts, in bytes from the start of the file
    pub(crate) offset: u64,
    /// Length of the block in bytes
    pub(crate) size: u64,
}

impl BlockHandle {
    /// Two `u64`s, offset then size
    pub(crate) const ENCODED_SIZE: usize = 16;

    /// Where the block ends, or `None` if `offset + size` overflows
    pub(crate) fn end(&self) -> Option<u64> {
        self.offset.checked_add(self.size)
    }

    /// Writes `offset` then `size`, each as a little-endian `u64`
    pub(crate) fn encode(&self) -> [u8; Self::ENCODED_SIZE] {
        let mut res = [0u8; Self::ENCODED_SIZE];
        res[0..8].copy_from_slice(&self.offset.to_le_bytes());
        res[8..16].copy_from_slice(&self.size.to_le_bytes());
        res
    }

    /// Reads a handle written by [`BlockHandle::encode`]
    ///
    /// # Errors
    ///
    /// Returns [`FormatError::BadHandle`] if `bytes` isn't exactly 16 bytes long
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let n = bytes.len();
        if n != Self::ENCODED_SIZE {
            return Err(FormatError::BadHandle(n));
        }
        // the length check above means both halves are exactly 8 bytes
        let offset = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let size = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        Ok(Self { offset, size })
    }
}

/// The last 40 bytes of every table, and the first part of the file a reader reads
///
/// The footer is always the same size, so a reader knows exactly how many bytes to read
/// from the end of the file. From there it can find everything else. The byte layout is
/// in the [module docs](self)
///
/// [`MAGIC`] at the end checks that the file is an SSTable
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Footer {
    /// Points at the metaindex block, which says where the bloom filter is
    pub(crate) metaindex: BlockHandle,
    /// Points at the index block, which says where each data block starts and ends
    pub(crate) index: BlockHandle,
}

impl Footer {
    /// Two handles plus [`MAGIC`]
    pub(crate) const ENCODED_SIZE: usize = 40;

    /// Writes the metaindex handle, the index handle, then [`MAGIC`]
    pub(crate) fn encode(&self) -> [u8; Self::ENCODED_SIZE] {
        let mut res = [0u8; Self::ENCODED_SIZE];
        res[0..16].copy_from_slice(&self.metaindex.encode());
        res[16..32].copy_from_slice(&self.index.encode());
        res[32..40].copy_from_slice(MAGIC);
        res
    }

    /// Reads a footer written by [`Footer::encode`]
    ///
    /// # Errors
    ///
    /// Returns [`FormatError::BadMagic`] if the last 8 bytes aren't [`MAGIC`]
    pub(crate) fn decode(bytes: &[u8; Self::ENCODED_SIZE]) -> Result<Self, FormatError> {
        if &bytes[32..40] != MAGIC {
            return Err(FormatError::BadMagic);
        }

        let metaindex = BlockHandle::decode(&bytes[0..16])?;
        let index = BlockHandle::decode(&bytes[16..32])?;

        Ok(Self { metaindex, index })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn example_footer() -> Footer {
        Footer {
            metaindex: BlockHandle {
                offset: 98,
                size: 8,
            },
            index: BlockHandle {
                offset: 106,
                size: 89,
            },
        }
    }

    #[test]
    fn handle_end_is_none_on_overflow() {
        let end = |offset, size| BlockHandle { offset, size }.end();
        assert_eq!(end(110, 69), Some(179));
        assert_eq!(end(u64::MAX, 0), Some(u64::MAX));
        assert_eq!(end(u64::MAX, 1), None);
    }

    #[test]
    fn footer_round_trips() {
        let footer = example_footer();
        // encoded footer should end with the magic
        let encoded = footer.encode();
        assert_eq!(&encoded[32..40], MAGIC);
        // decoding it should give back the original
        assert_eq!(Footer::decode(&encoded).unwrap(), footer);
    }

    #[test]
    fn handle_rejects_15_bytes() {
        let bytes = BlockHandle {
            offset: 98,
            size: 8,
        }
        .encode();

        assert!(matches!(
            BlockHandle::decode(&bytes[..15]),
            Err(FormatError::BadHandle(15))
        ));
    }

    #[test]
    fn handle_layout_is_offset_then_size_little_endian() {
        let bytes = BlockHandle {
            offset: 0x0102,
            size: 0x0304,
        }
        .encode();
        let mut want = [0u8; 16];
        want[0] = 0x02;
        want[1] = 0x01;
        want[8] = 0x04;
        want[9] = 0x03;
        assert_eq!(bytes, want);
    }

    #[test]
    fn handle_round_trips_zero_and_max() {
        for h in [
            BlockHandle { offset: 0, size: 0 },
            BlockHandle {
                offset: u64::MAX,
                size: u64::MAX,
            },
            BlockHandle {
                offset: u64::MAX,
                size: 0,
            },
        ] {
            assert_eq!(BlockHandle::decode(&h.encode()).unwrap(), h);
        }
    }

    #[test]
    fn handle_rejects_every_wrong_length() {
        let long = [0u8; 32];
        for len in (0..=32).filter(|&l| l != BlockHandle::ENCODED_SIZE) {
            assert!(
                matches!(
                    BlockHandle::decode(&long[..len]),
                    Err(FormatError::BadHandle(n)) if n == len
                ),
                "len {len}"
            );
        }
    }

    #[test]
    fn footer_layout_is_metaindex_then_index_then_magic() {
        let bytes = example_footer().encode();
        assert_eq!(
            &bytes[0..16],
            &BlockHandle {
                offset: 98,
                size: 8
            }
            .encode()
        );
        assert_eq!(
            &bytes[16..32],
            &BlockHandle {
                offset: 106,
                size: 89
            }
            .encode()
        );
        assert_eq!(&bytes[32..40], b"LSMTBL01");
    }

    #[test]
    fn footer_round_trips_max_values() {
        let max = BlockHandle {
            offset: u64::MAX,
            size: u64::MAX,
        };
        let footer = Footer {
            metaindex: max,
            index: max,
        };
        assert_eq!(Footer::decode(&footer.encode()).unwrap(), footer);
    }

    #[test]
    fn footer_rejects_any_single_byte_change_in_magic() {
        let good = example_footer().encode();
        for i in 32..40 {
            let mut bytes = good;
            bytes[i] ^= 0xff;
            assert!(
                matches!(Footer::decode(&bytes), Err(FormatError::BadMagic)),
                "byte {i}"
            );
        }
    }

    #[test]
    fn footer_rejects_all_zero_bytes() {
        assert!(matches!(
            Footer::decode(&[0u8; 40]),
            Err(FormatError::BadMagic)
        ));
    }

    #[test]
    fn future_format_version_is_rejected() {
        let mut bytes = example_footer().encode();
        bytes[32..40].copy_from_slice(b"LSMTBL02");
        assert!(matches!(Footer::decode(&bytes), Err(FormatError::BadMagic)));
    }
}
