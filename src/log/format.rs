//! Byte layout of one log fragment, reader and writer share it
//!
//! A log file is split into blocks of [`BLOCK_SIZE`] bytes, and a fragment can't cross from
//! one block into the next. 
//! 
//! A record that fits fully in the current block is written as one
//! [`RecordType::Full`] fragment. A bigger one is cut into a [`RecordType::First`], some number
//! of [`RecordType::Middle`]s, and a [`RecordType::Last`]
//!
//! Every fragment is a [`HEADER_SIZE`] byte header and then the payload:
//!
//! ```text
//! offset: 0          4        6      7
//!         ┌──────────┬────────┬──────┬──────────┐
//!         │ checksum │ length │ type │ payload  │
//!         │ 4 B      │ 2 B    │ 1 B  │ length B │
//!         └──────────┴────────┴──────┴──────────┘
//! ```
//!
//! The checksum is a CRC32C of the type byte and the payload. The length isn't covered, but a
//! damaged length either points past the end or changes which bytes get checked, so it still
//! fails
//!
//! Example: `hello` as one full fragment:
//!
//! ```text
//! offset  bytes            meaning
//! 0       EA DA 19 67      checksum 0x6719DAEA, the CRC32C of 01 68 65 6C 6C 6F
//! 4       05 00            length 5
//! 6       01               type 1: Full
//! 7       68 65 6C 6C 6F   "hello"
//! 12      end
//! ```
//!
//! Example: a 70000 byte record that starts at the front of a block. Each block holds 32761
//! payload bytes (32768 - 7), so the record takes three fragments:
//!
//! ```text
//! block  type    payload bytes
//! 0      First   32761
//! 1      Middle  32761
//! 2      Last    4478 (70000 - (2 * 32761))
//! ```

use crate::checksum::crc32c;

/// Size of every block in a log file (32768)
pub(crate) const BLOCK_SIZE: usize = 32 * 1024;
/// A 4 byte checksum, a 2 byte length, then a 1 byte type
pub(crate) const HEADER_SIZE: usize = 7;

/// Which part of a record a fragment holds
///
/// `#[repr(u8)]` stores each variant as the number it's given, so `record_type as u8` is the
/// byte that goes on disk. 
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordType {
    /// The whole record in one fragment
    Full = 1,
    /// The start of a record that needs more than one fragment
    First = 2,
    /// The middle portion of a record, there can be any number of these
    Middle = 3,
    /// The end of a record 
    Last = 4,
}

impl TryFrom<u8> for RecordType {
    type Error = u8;
    /// Reads a type byte back into a [`RecordType`]. The error is the byte itself when it
    /// isn't 1-4
    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Full),
            2 => Ok(Self::First),
            3 => Ok(Self::Middle),
            4 => Ok(Self::Last),
            _ => Err(value),
        }
    }
}

/// Errors from [`decode_fragment`]
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FragmentError {
    /// Fewer than 7 bytes for the header, or fewer payload bytes than the length says
    Truncated,
    /// The stored checksum doesn't match the type and payload, so the fragment is damaged
    BadChecksum,
    /// The checksum matched but the type byte isn't 1-4. Carries the byte it got
    UnknownType(u8),
}

/// Appends a fragment, header, then payload, to `buf`
///
/// The checksum comes first but covers bytes after it. So this writes 4 zero bytes as a
/// placeholder, appends the rest, then writes the checksum over the placeholder. This way we
/// only need one buffer
///
/// # Panics
///
/// Panics if `payload` is longer than `BLOCK_SIZE - HEADER_SIZE` bytes, since
/// that fragment wouldn't fit in a block. Also on lengths larger than
/// `u16::MAX` bytes
pub(crate) fn encode_fragment(record_type: RecordType, payload: &[u8], buf: &mut Vec<u8>) {
    debug_assert!(
        payload.len() <= BLOCK_SIZE - HEADER_SIZE,
        "payload is at most BLOCK_SIZE - HEADER_SIZE bytes, got {}",
        payload.len()
    );
    let start = buf.len();
    buf.extend_from_slice(&[0u8; 4]);
    buf.extend_from_slice(
        &(u16::try_from(payload.len())
            .expect("payload is at most BLOCK_SIZE - HEADER_SIZE bytes, so it fits in a u16"))
        .to_le_bytes(),
    );
    buf.push(record_type as u8);
    buf.extend_from_slice(payload);
    // the checksum covers the type byte and the payload, which start 6 bytes in
    let crc = crc32c(&buf[start + 6..]);
    buf[start..start + 4].copy_from_slice(&crc.to_le_bytes());
}

/// Reads the fragment at the front of `bytes`
///
/// Returns the type and the payload, which borrows from `bytes`. The fragment took
/// `HEADER_SIZE + payload.len()` bytes, so that's where the next one starts. Any bytes after
/// it are ignored
///
/// The checksum is checked before the type. That way a damaged type byte comes back as
/// [`FragmentError::BadChecksum`], and [`FragmentError::UnknownType`] only means the byte was
/// written that way on purpose, like a type from a newer format
///
/// # Errors
///
/// - [`FragmentError::Truncated`] if `bytes` is shorter than the header, or shorter than the
///   header plus the length it holds
/// - [`FragmentError::BadChecksum`] if the checksum doesn't match
/// - [`FragmentError::UnknownType`] if the checksum matches but the type byte isn't 1-4
pub(crate) fn decode_fragment(bytes: &[u8]) -> Result<(RecordType, &[u8]), FragmentError> {
    if bytes.len() < HEADER_SIZE {
        return Err(FragmentError::Truncated);
    }
    let stored_crc = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let length = usize::from(u16::from_le_bytes([bytes[4], bytes[5]]));
    let end = HEADER_SIZE + length;
    if bytes.len() < end {
        return Err(FragmentError::Truncated);
    }
    let type_byte = bytes[6];
    // the checksum covers the type byte and the payload after it
    if crc32c(&bytes[6..end]) != stored_crc {
        return Err(FragmentError::BadChecksum);
    }
    let record_type = RecordType::try_from(type_byte).map_err(FragmentError::UnknownType)?;
    Ok((record_type, &bytes[HEADER_SIZE..end]))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Encodes one fragment on its own
    fn fragment(record_type: RecordType, payload: &[u8]) -> Vec<u8> {
        let mut buf = Vec::new();
        encode_fragment(record_type, payload, &mut buf);
        buf
    }

    /// Writes a new checksum over the type byte and payload, for tests that change the type
    /// on purpose and want only the type check to fail
    fn fix_checksum(buf: &mut [u8]) {
        let crc = crc32c(&buf[6..]);
        buf[..4].copy_from_slice(&crc.to_le_bytes());
    }

    #[test]
    fn hello_encodes_to_the_hand_written_bytes_and_decodes_back() {
        let buf = fragment(RecordType::Full, b"hello");
        assert_eq!(
            buf,
            [
                0xEA, 0xDA, 0x19, 0x67, 0x05, 0x00, 0x01, 0x68, 0x65, 0x6C, 0x6C, 0x6F
            ]
        );
        assert_eq!(decode_fragment(&buf), Ok((RecordType::Full, &b"hello"[..])));
    }

    #[test]
    fn every_record_type_round_trips_with_its_byte() {
        for (record_type, byte) in [
            (RecordType::Full, 1),
            (RecordType::First, 2),
            (RecordType::Middle, 3),
            (RecordType::Last, 4),
        ] {
            let buf = fragment(record_type, b"abc");
            assert_eq!(buf[6], byte);
            assert_eq!(decode_fragment(&buf), Ok((record_type, &b"abc"[..])));
        }
    }

    #[test]
    fn try_from_accepts_only_1_through_4() {
        for byte in 0..=u8::MAX {
            match RecordType::try_from(byte) {
                Ok(record_type) => assert_eq!(record_type as u8, byte),
                Err(rejected) => {
                    assert_eq!(rejected, byte);
                    assert!(byte == 0 || byte > 4, "{byte} should be a valid type");
                }
            }
        }
    }

    #[test]
    fn empty_payload_is_just_the_header() {
        let buf = fragment(RecordType::Full, b"");

        assert_eq!(buf.len(), HEADER_SIZE);
        assert_eq!(&buf[4..7], [0, 0, 1]);
        assert_eq!(decode_fragment(&buf), Ok((RecordType::Full, &b""[..])));
    }

    #[test]
    fn largest_fragment_that_fits_a_block_round_trips() {
        let payload = vec![0xAB; BLOCK_SIZE - HEADER_SIZE];
        let buf = fragment(RecordType::Middle, &payload);

        assert_eq!(buf.len(), BLOCK_SIZE);
        assert_eq!(&buf[4..6], [0xF9, 0x7F]); // 32761
        assert_eq!(
            decode_fragment(&buf),
            Ok((RecordType::Middle, payload.as_slice()))
        );
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "payload is at most")]
    fn payload_one_byte_past_a_block_panics_in_debug() {
        let payload = vec![0; BLOCK_SIZE - HEADER_SIZE + 1];
        fragment(RecordType::Full, &payload);
    }

    #[test]
    #[should_panic(expected = "payload is at most")]
    fn payload_too_long_for_the_length_field_panics() {
        let payload = vec![0; usize::from(u16::MAX) + 1];
        fragment(RecordType::Full, &payload);
    }

    #[test]
    fn encode_appends_after_existing_bytes() {
        let mut buf = Vec::new();
        encode_fragment(RecordType::Full, b"hello", &mut buf);
        encode_fragment(RecordType::Full, b"hi", &mut buf);

        // the second checksum covers only its own type and payload, so the bytes match a
        // fragment encoded on its own
        assert_eq!(&buf[12..], fragment(RecordType::Full, b"hi"));

        let (_, first) = decode_fragment(&buf).unwrap();
        assert_eq!(first, b"hello");
        let next = HEADER_SIZE + first.len();
        assert_eq!(
            decode_fragment(&buf[next..]),
            Ok((RecordType::Full, &b"hi"[..]))
        );
    }

    #[test]
    fn bytes_after_the_fragment_are_ignored() {
        let mut buf = fragment(RecordType::Full, b"hello");
        buf.extend_from_slice(b"next fragment");

        assert_eq!(decode_fragment(&buf), Ok((RecordType::Full, &b"hello"[..])));
    }

    #[test]
    fn every_cut_short_of_the_full_fragment_is_truncated() {
        let buf = fragment(RecordType::Full, b"hello");

        for cut in 0..buf.len() {
            assert_eq!(
                decode_fragment(&buf[..cut]),
                Err(FragmentError::Truncated),
                "cut at {cut}"
            );
        }
    }

    #[test]
    fn length_claiming_more_than_is_there_is_truncated() {
        let mut buf = fragment(RecordType::Full, b"hello");
        buf[4] = 6;

        assert_eq!(decode_fragment(&buf), Err(FragmentError::Truncated));
    }

    #[test]
    fn length_claiming_less_than_was_written_fails_the_checksum() {
        let mut buf = fragment(RecordType::Full, b"hello");
        buf[4] = 4;

        assert_eq!(decode_fragment(&buf), Err(FragmentError::BadChecksum));
    }

    #[test]
    fn damaged_payload_byte_fails_the_checksum() {
        let mut buf = fragment(RecordType::Full, b"hello");
        buf[8] = b'a';

        assert_eq!(decode_fragment(&buf), Err(FragmentError::BadChecksum));
    }

    #[test]
    fn damaged_checksum_bytes_fail_the_checksum() {
        let mut buf = fragment(RecordType::Full, b"hello");
        buf[0] ^= 0x01;

        assert_eq!(decode_fragment(&buf), Err(FragmentError::BadChecksum));
    }

    #[test]
    fn damaged_type_byte_fails_the_checksum_before_the_type_check() {
        // 2 is a real type and 9 isn't, and both are caught by the checksum
        for damaged in [2, 9] {
            let mut buf = fragment(RecordType::Full, b"hello");
            buf[6] = damaged;
            assert_eq!(decode_fragment(&buf), Err(FragmentError::BadChecksum));
        }
    }

    #[test]
    fn every_single_bit_flip_is_an_error() {
        let buf = fragment(RecordType::Full, b"hello");

        for byte in 0..buf.len() {
            for bit in 0..8 {
                let mut damaged = buf.clone();
                damaged[byte] ^= 1 << bit;
                let result = decode_fragment(&damaged);
                assert!(result.is_err(), "bit {bit} of byte {byte} gave {result:?}");
            }
        }
    }

    #[test]
    fn unknown_type_with_a_good_checksum_is_unknown_type() {
        for byte in [0, 5, 255] {
            let mut buf = fragment(RecordType::Full, b"hello");
            buf[6] = byte;
            fix_checksum(&mut buf);
            assert_eq!(decode_fragment(&buf), Err(FragmentError::UnknownType(byte)));
        }
    }

    #[test]
    fn all_zero_header_fails_the_checksum() {
        // zeroed space at the end of a file must never read as a fragment, and the CRC32C
        // of a 0 type byte with no payload isn't 0
        assert_eq!(
            decode_fragment(&[0; HEADER_SIZE]),
            Err(FragmentError::BadChecksum)
        );
    }
}
