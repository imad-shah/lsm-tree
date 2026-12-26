//! A bloom filter, a small summary of a table's keys that lets a lookup skip the table
//!
//! For any read, it answers "could this key be in here?" with either "no" or "maybe".
//! A "no" is always right, and a "maybe" is wrong about 1% of the time (a false positive),
//! and only costs a wasted block read.
//!
//! The filter is a long row of bits that all start at 0. Adding a key hashes it, and the hash
//! picks [`NUM_PROBES`] bits to set to 1. A lookup picks the same bits the same way. If any of
//! them is still 0, the key was never added
//!
//! The bits are split into lines of 64 bytes, the size of a CPU cache line. Half of the hash
//! picks one line, and the other half picks bits inside it.
//!
//! Example: looking up `apple` in a filter with 10 lines
//!
//! ```text
//! hash of apple     ba8e799d ceb3bcb1
//! top half          0xba8e799d is about 73% of the way to 2^32, so line 7
//! bottom half       bits 413, 56, 238, 157, 439, 143 of line 7
//!
//! bit 413 is in byte 51 of the line (413 / 8), at bit 5 of that byte (413 % 8)
//! ```
//!
//! The encoded filter is the lines, then a 5 byte trailer:
//!
//! ```text
//! [ line 0 | line 1 | ... | num_probes u8 | crc32c u32 ]
//!   64 B     64 B           1 B             4 B
//! ```

use crate::checksum::crc32c;

/// Size of one line in bytes
const LINE_SIZE: usize = 64;
/// Size of one line in bits
const LINE_BITS: usize = LINE_SIZE * 8;
/// Filter bits to make room for per key. More bits means fewer false positives
const BITS_PER_KEY: usize = 10;
/// How many bits each key sets
const NUM_PROBES: u8 = 6;
/// `num_probes` + checksum
const TRAILER_SIZE: usize = 1 + CHECKSUM_SIZE;
/// Size of the checksum at the very end
const CHECKSUM_SIZE: usize = 4;

/// Errors from decoding a filter
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FilterError {
    /// Too few bytes to hold the trailer
    TooShort,
    /// The checksum doesn't match the bytes
    BadChecksum,
    /// There are no lines, or the last one is cut off
    BadLength,
    /// `num_probes` is 0, which would answer "maybe" to everything
    NoProbes,
}

/// Collects the hash of every key in a table, then turns them into a filter
///
/// The bits can't be set as keys come in, since the number of lines depends on how many keys
/// there are
#[derive(Default)]
pub(crate) struct FilterBuilder {
    /// One hash per user key
    hashes: Vec<u64>,
}

impl FilterBuilder {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Adds a user key
    ///
    /// Since keys come in sorted order, we only keep the first version of one by
    /// checking that the last inserted one doesn't match this one.
    pub(crate) fn add(&mut self, user_key: &[u8]) {
        let hash = hash_key(user_key);
        if self.hashes.last() != Some(&hash) {
            self.hashes.push(hash);
        }
    }

    /// Builds the encoded filter
    pub(crate) fn finish(self) -> Vec<u8> {
        let lines = (self.hashes.len() * BITS_PER_KEY)
            .div_ceil(LINE_BITS)
            .max(1);
        let mut bytes = vec![0_u8; lines * LINE_SIZE];
        for hash in self.hashes {
            let line_start = line_index(hash, lines) * LINE_SIZE;
            let mut state = hash as u32;
            for _ in 0..NUM_PROBES {
                let bit = next_probe(&mut state);
                let idx = line_start + (bit / 8);
                bytes[idx] |= 1 << (bit % 8);
            }
        }
        bytes.push(NUM_PROBES);
        let checksum = crc32c(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }
}

/// A decoded filter for answering lookups
#[derive(Debug)]
pub(crate) struct Filter {
    /// Every line back to back, without the trailer
    bits: Vec<u8>,
    /// How many bits each key set. This comes from the file, so [`NUM_PROBES`] can change
    /// later without breaking old tables
    num_probes: u8,
}

impl Filter {
    /// Checks the bytes from [`FilterBuilder::finish`] and takes them apart
    ///
    /// # Errors
    ///
    /// - [`FilterError::TooShort`] if there's no room for the trailer
    /// - [`FilterError::BadChecksum`] if the checksum doesn't match
    /// - [`FilterError::BadLength`] if the bits aren't one or more whole lines
    /// - [`FilterError::NoProbes`] if `num_probes` is 0
    pub(crate) fn decode(mut bytes: Vec<u8>) -> Result<Self, FilterError> {
        if bytes.len() < TRAILER_SIZE {
            return Err(FilterError::TooShort);
        }
        let payload = Filter::verify_checksum(&bytes)?;
        let num_probes = payload[payload.len() - 1];
        if num_probes == 0 {
            return Err(FilterError::NoProbes);
        }
        bytes.truncate(bytes.len() - TRAILER_SIZE);
        if bytes.is_empty() || !bytes.len().is_multiple_of(LINE_SIZE) {
            return Err(FilterError::BadLength);
        }
        Ok(Filter {
            bits: bytes,
            num_probes,
        })
    }

    /// Verifies the stored checksum from the filter and returns everything
    /// before it
    ///
    /// # Errors
    ///
    /// - [`FilterError::BadChecksum`] if they don't match
    /// - [`FilterError::TooShort`] if the checksum can't be read
    fn verify_checksum(bytes: &[u8]) -> Result<&[u8], FilterError> {
        let (payload, checksum) = bytes.split_last_chunk().ok_or(FilterError::TooShort)?;
        if crc32c(payload) != u32::from_le_bytes(*checksum) {
            return Err(FilterError::BadChecksum);
        }
        Ok(payload)
    }

    /// Checks the filter for a key. `false` means no version of `user_key` was added.
    /// `true` means one probably was
    pub(crate) fn may_contain(&self, user_key: &[u8]) -> bool {
        let hash = hash_key(user_key);
        let num_lines = self.bits.len() / LINE_SIZE;
        let start = line_index(hash, num_lines) * LINE_SIZE;
        let line = &self.bits[start..start + LINE_SIZE];
        let mut state = hash as u32;

        for _ in 0..self.num_probes {
            let bit = next_probe(&mut state);
            if line[bit / 8] & (1 << (bit % 8)) == 0 {
                return false;
            }
        }
        true
    }
}

/// Hashes a user key to 64 bits, using FNV-1a and then the mixing steps from splitmix64
///
/// FNV-1a alone leaves similar keys with similar top bits, and those pick the line. Mixing
/// spreads every input bit over the whole hash
///
/// Filters on disk depend on this, so it can never change
fn hash_key(user_key: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in user_key {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

/// Picks a line from the top 32 bits of the hash
///
/// Treats those bits as a fraction between 0 and 1, and scales it up to `num_lines`
fn line_index(hash: u64, num_lines: usize) -> usize {
    (((hash >> 32) * num_lines as u64) >> 32) as usize
}

/// Returns the next bit to check in a line, from 0 to 511, and moves `state` along
///
/// `state` starts as the bottom 32 bits of the hash. [`FilterBuilder::finish`] and
/// [`Filter::may_contain`] both use this, so they always pick the same bits
fn next_probe(state: &mut u32) -> usize {
    let bit = *state >> 23;
    *state = state.wrapping_mul(0x9e37_79b9);
    bit as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    const APPLE_HASH: u64 = 0xba8e_799d_ceb3_bcb1;
    const APPLE_BITS: [usize; 6] = [413, 56, 238, 157, 439, 143];

    /// The encoded filter of `keys`
    fn build<K: AsRef<[u8]>>(keys: impl IntoIterator<Item = K>) -> Vec<u8> {
        let mut builder = FilterBuilder::new();
        for key in keys {
            builder.add(key.as_ref());
        }
        builder.finish()
    }

    /// The decoded filter of `keys`
    fn filter<K: AsRef<[u8]>>(keys: impl IntoIterator<Item = K>) -> Filter {
        Filter::decode(build(keys)).unwrap()
    }

    /// `n` different keys
    fn numbered_keys(n: usize) -> impl Iterator<Item = String> {
        (0..n).map(|i| format!("key{i}"))
    }

    /// One line with only `bits` set
    fn line_with(bits: &[usize]) -> Vec<u8> {
        let mut line = vec![0u8; LINE_SIZE];
        for bit in bits {
            line[bit / 8] |= 1 << (bit % 8);
        }
        line
    }

    /// `lines` with a trailer whose checksum is right, so decode gets past it
    fn with_trailer(mut lines: Vec<u8>, num_probes: u8) -> Vec<u8> {
        lines.push(num_probes);
        let crc = crc32c(&lines);
        lines.extend_from_slice(&crc.to_le_bytes());
        lines
    }

    #[test]
    fn hash_key_matches_fixed_values() {
        // filters on disk depend on these. they come from a separate python version
        assert_eq!(hash_key(b""), 0xf52a_15e9_a9b5_e89b);
        assert_eq!(hash_key(b"apple"), APPLE_HASH);
        assert_eq!(hash_key(&[0xff, 0x00]), 0x061c_3e3f_101d_43dd);
    }

    #[test]
    fn apple_follows_the_module_doc_example() {
        let hash = hash_key(b"apple");
        assert_eq!(line_index(hash, 10), 7);

        let mut state = hash as u32;
        assert_eq!(APPLE_BITS.map(|_| next_probe(&mut state)), APPLE_BITS);
    }

    #[test]
    fn line_index_ignores_the_bottom_half_of_the_hash() {
        assert_eq!(line_index(0x0000_0000_ffff_ffff, 10), 0);
        assert_eq!(line_index(0xffff_ffff_0000_0000, 10), 9);
    }

    #[test]
    fn line_index_and_next_probe_stay_in_range_at_the_extremes() {
        for num_lines in [1, 2, 10, 1_000_000] {
            assert_eq!(line_index(0, num_lines), 0);
            assert_eq!(line_index(u64::MAX, num_lines), num_lines - 1);
        }
        assert_eq!(next_probe(&mut 0), 0);
        assert_eq!(next_probe(&mut { u32::MAX }), LINE_BITS - 1);
    }

    #[test]
    fn finish_sets_only_the_bits_its_key_picks() {
        assert_eq!(build([b"apple"]), with_trailer(line_with(&APPLE_BITS), 6));
    }

    #[test]
    fn versions_of_one_key_are_added_once() {
        let versions = std::iter::repeat_n(b"apple", 1000);
        assert_eq!(build(versions), build([b"apple"]));
    }

    #[test]
    fn number_of_lines_rounds_up() {
        // a line has 512 bits. 51 keys want 510 and 52 want 520
        assert_eq!(build(numbered_keys(51)).len(), LINE_SIZE + TRAILER_SIZE);
        assert_eq!(build(numbered_keys(52)).len(), 2 * LINE_SIZE + TRAILER_SIZE);
    }

    #[test]
    fn filter_with_no_keys_is_one_blank_line_and_contains_nothing() {
        let bytes = FilterBuilder::new().finish();
        assert_eq!(bytes, with_trailer(line_with(&[]), 6));
        assert!(!Filter::decode(bytes).unwrap().may_contain(b"apple"));
    }

    #[test]
    fn added_keys_are_never_reported_missing() {
        for n in [1, 2, 51, 52, 1000, 20_000] {
            let filter = filter(numbered_keys(n));
            for key in numbered_keys(n) {
                assert!(filter.may_contain(key.as_bytes()), "{key} of {n}");
            }
        }
    }

    #[test]
    fn empty_and_non_utf8_keys_are_found() {
        let keys: [&[u8]; 4] = [b"", &[0], &[0xff], &[0xff, 0x00]];
        let filter = filter(keys);
        for key in keys {
            assert!(filter.may_contain(key), "{key:?}");
        }
        assert!(!filter.may_contain(b"apple"));
    }

    #[test]
    fn false_positives_stay_under_two_percent() {
        let filter = filter(numbered_keys(20_000));
        let wrong = (0..20_000)
            .filter(|i| filter.may_contain(format!("other{i}").as_bytes()))
            .count();
        assert!(wrong < 400, "{wrong} of 20000");
    }

    #[test]
    fn may_contain_uses_the_stored_num_probes() {
        // only the first bit apple picks is set, so one probe passes and two don't
        let line = line_with(&APPLE_BITS[..1]);

        let one = Filter::decode(with_trailer(line.clone(), 1)).unwrap();
        assert!(one.may_contain(b"apple"));
        let two = Filter::decode(with_trailer(line, 2)).unwrap();
        assert!(!two.may_contain(b"apple"));
    }

    #[test]
    fn decode_rejects_inputs_under_5_bytes() {
        for size in 0..TRAILER_SIZE {
            let err = Filter::decode(vec![0; size]).unwrap_err();
            assert_eq!(err, FilterError::TooShort, "size {size}");
        }
    }

    #[test]
    fn every_cut_is_rejected() {
        let good = build(numbered_keys(52));
        for size in 0..good.len() {
            assert!(
                Filter::decode(good[..size].to_vec()).is_err(),
                "size {size}"
            );
        }
    }

    #[test]
    fn every_single_bit_flip_is_caught() {
        let good = build([b"apple"]);
        for byte in 0..good.len() {
            for bit in 0..8 {
                let mut bad = good.clone();
                bad[byte] ^= 1 << bit;
                let err = Filter::decode(bad).unwrap_err();
                assert_eq!(err, FilterError::BadChecksum, "byte {byte} bit {bit}");
            }
        }
    }

    #[test]
    fn decode_rejects_missing_or_partial_lines() {
        for size in (0..=3 * LINE_SIZE).filter(|n| *n == 0 || n % LINE_SIZE != 0) {
            let result = Filter::decode(with_trailer(vec![0; size], 6));
            assert!(
                matches!(result, Err(FilterError::BadLength)),
                "{size} bytes of lines"
            );
        }
    }

    #[test]
    fn decode_rejects_zero_probes() {
        let err = Filter::decode(with_trailer(line_with(&[]), 0)).unwrap_err();
        assert_eq!(err, FilterError::NoProbes);
    }
}
