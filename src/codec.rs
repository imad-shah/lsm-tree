//! Helpers for reading and writing little-endian numbers and length-prefixed bytes
//!
//! Each reader takes `input: &mut &[u8]`, a mutable reference to a slice. A read moves the slice
//! forward past the bytes it used, so it works like a cursor. When there aren't enough bytes
//! it returns [`Truncated`] and leaves `input` where it was
//!
//! [`write_len_prefixed`] is the matching writer for [`read_len_prefixed`]
//!
//! Each format that uses this turns [`Truncated`] into its own error with a `From`
//! impl, so `?` works in its decoder

use std::num::TryFromIntError;

/// The input ran out before a read could finish
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Truncated {
    /// Bytes the read asked for
    pub(crate) needed: usize,
    /// Bytes that were left
    pub(crate) remaining: usize,
}

/// Takes the next `len` bytes off the front of `input`
pub(crate) fn take_bytes<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], Truncated> {
    let Some((first, rest)) = input.split_at_checked(len) else {
        return Err(Truncated {
            needed: len,
            remaining: input.len(),
        });
    };
    *input = rest;
    Ok(first)
}

/// Takes the next `N` bytes off the front of `input` as an array
///
/// `N` is a const generic, a number that's part of the type and known at compile time. The
/// caller picks it with the return type, like `[u8; 8]`, so one helper covers every fixed
/// size field
pub(crate) fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], Truncated> {
    let Some((first, rest)) = input.split_first_chunk::<N>() else {
        return Err(Truncated {
            needed: N,
            remaining: input.len(),
        });
    };
    *input = rest;
    Ok(*first)
}

/// Takes a `u64` off the front of `input`
pub(crate) fn read_u64(input: &mut &[u8]) -> Result<u64, Truncated> {
    Ok(u64::from_le_bytes(take(input)?))
}

/// Takes a `u32` off the front of `input`
pub(crate) fn read_u32(input: &mut &[u8]) -> Result<u32, Truncated> {
    Ok(u32::from_le_bytes(take(input)?))
}

/// Takes one byte off the front of `input`
pub(crate) fn read_u8(input: &mut &[u8]) -> Result<u8, Truncated> {
    let [byte] = take(input)?;
    Ok(byte)
}

/// Appends `bytes.len()` as a `u32`, then `bytes`
pub(crate) fn write_len_prefixed(buf: &mut Vec<u8>, bytes: &[u8]) -> Result<(), TryFromIntError> {
    let len = u32::try_from(bytes.len())?;
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(bytes);
    Ok(())
}

/// Takes a `u32` length off the front of `input`, then that many bytes
pub(crate) fn read_len_prefixed<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], Truncated> {
    let mut rest = *input;
    let len = read_u32(&mut rest)?;
    let bytes = take_bytes(&mut rest, len as usize)?;
    *input = rest;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_little_endian_numbers_in_order() {
        let bytes = [7, 2, 1, 0, 0, 4, 3, 0, 0, 0, 0, 0, 0, 0xAA];
        let mut input = bytes.as_slice();
        assert_eq!(read_u8(&mut input), Ok(7));
        assert_eq!(read_u32(&mut input), Ok(0x0102));
        assert_eq!(read_u64(&mut input), Ok(0x0304));
        assert_eq!(input, [0xAA]);
    }

    #[test]
    fn take_bytes_returns_the_front_and_moves_past_it() {
        let mut input: &[u8] = b"hello";
        assert_eq!(take_bytes(&mut input, 2), Ok(&b"he"[..]));
        assert_eq!(take_bytes(&mut input, 3), Ok(&b"llo"[..]));
        assert_eq!(take_bytes(&mut input, 0), Ok(&[][..]));
        assert!(input.is_empty());
    }

    #[test]
    fn short_input_is_truncated_and_left_unchanged() {
        let mut input: &[u8] = &[1, 2, 3];
        assert_eq!(
            read_u32(&mut input),
            Err(Truncated {
                needed: 4,
                remaining: 3
            })
        );
        assert_eq!(
            take_bytes(&mut input, usize::MAX),
            Err(Truncated {
                needed: usize::MAX,
                remaining: 3
            })
        );
        assert_eq!(input, [1, 2, 3]);
    }

    #[test]
    fn empty_input_is_truncated() {
        let mut input: &[u8] = &[];
        assert_eq!(
            read_u8(&mut input),
            Err(Truncated {
                needed: 1,
                remaining: 0
            })
        );
    }

    #[test]
    fn write_len_prefixed_appends_the_length_then_the_bytes() {
        let mut buf = vec![9];
        write_len_prefixed(&mut buf, b"hi").unwrap();
        write_len_prefixed(&mut buf, b"").unwrap();
        assert_eq!(buf, [9, 2, 0, 0, 0, b'h', b'i', 0, 0, 0, 0]);
    }

    #[test]
    fn len_prefixed_round_trips_back_to_back() {
        let mut buf = Vec::new();
        for bytes in [&b"apple"[..], b"", b"fig"] {
            write_len_prefixed(&mut buf, bytes).unwrap();
        }
        buf.push(0xAA);

        let mut input = buf.as_slice();
        assert_eq!(read_len_prefixed(&mut input), Ok(&b"apple"[..]));
        assert_eq!(read_len_prefixed(&mut input), Ok(&b""[..]));
        assert_eq!(read_len_prefixed(&mut input), Ok(&b"fig"[..]));
        assert_eq!(input, [0xAA]);
    }

    #[test]
    fn read_len_prefixed_failure_leaves_input_unchanged() {
        let past_the_end: &[u8] = &[5, 0, 0, 0, b'a', b'b'];
        let mut input = past_the_end;
        assert_eq!(
            read_len_prefixed(&mut input),
            Err(Truncated {
                needed: 5,
                remaining: 2
            })
        );
        assert_eq!(input, past_the_end);

        let cut_length: &[u8] = &[5, 0];
        let mut input = cut_length;
        assert_eq!(
            read_len_prefixed(&mut input),
            Err(Truncated {
                needed: 4,
                remaining: 2
            })
        );
        assert_eq!(input, cut_length);
    }
}
