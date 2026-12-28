//! CRC32C (Castagnoli), the checksum stored with blocks, filters and log records
//!
//! There are two versions. [`crc32c_hw`] uses the CPU's CRC32C instruction and takes 8 bytes per
//! step. [`crc32c_table`] looks up one byte at a time, for CPUs without the instruction.
//!
//! [`crc32c`] picks one at runtime. Checksums are saved on disk, so both have to give the same
//! result for every input.

#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};

const POLY: u32 = 0x82F6_3B78;

const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if crc & 1 == 1 {
                crc = (crc >> 1) ^ POLY;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// The CRC32C checksum of `data`
///
/// Uses the CPU's own instruction when it has one, and the table when it doesn't
pub(crate) fn crc32c(data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if is_x86_feature_detected!("sse4.2") {
        // SAFETY: the cpu supports sse4.2, checked on the line above
        return unsafe { crc32c_hw(data) };
    }
    crc32c_table(data)
}

/// Looks up one byte at a time in [`CRC32C_TABLE`].
///
/// Works on any CPU.
fn crc32c_table(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        let index = ((crc ^ u32::from(byte)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32C_TABLE[index];
    }
    crc ^ 0xFFFF_FFFF
}

/// Takes 8 bytes at a time with the CRC32C instruction from SSE4.2
///
/// # Safety
///
/// The CPU has to support SSE4.2
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
fn crc32c_hw(data: &[u8]) -> u32 {
    let mut crc: u64 = 0xFFFF_FFFF;
    let (chunks, leftover) = data.as_chunks::<8>();
    for &chunk in chunks {
        crc = _mm_crc32_u64(crc, u64::from_le_bytes(chunk));
    }
    let mut crc = crc as u32;
    for &byte in leftover {
        crc = _mm_crc32_u8(crc, byte);
    }
    crc ^ 0xFFFF_FFFF
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The checksum of `data`, after checking that every version agrees on it
    fn checked_crc(data: &[u8]) -> u32 {
        let expected = crc32c_table(data);
        assert_eq!(crc32c(data), expected, "crc32c, {} bytes", data.len());

        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("sse4.2") {
            let hw = unsafe { crc32c_hw(data) };
            assert_eq!(hw, expected, "crc32c_hw, {} bytes", data.len());
        }
        expected
    }

    /// `len` bytes that don't repeat every 8
    fn bytes(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i * 31 + i / 8) as u8).collect()
    }

    #[test]
    fn digits_1_to_9_give_the_standard_check_value() {
        assert_eq!(checked_crc(b"123456789"), 0xE306_9283);
    }

    // example inputs and checksums from the iscsi spec, rfc 3720 appendix b.4
    #[test]
    fn matches_the_rfc_3720_examples() {
        let ascending: Vec<u8> = (0..32).collect();
        let descending: Vec<u8> = (0..32).rev().collect();
        assert_eq!(checked_crc(&[0x00; 32]), 0x8A91_36AA);
        assert_eq!(checked_crc(&[0xFF; 32]), 0x62A8_AB43);
        assert_eq!(checked_crc(&ascending), 0x46DD_794E);
        assert_eq!(checked_crc(&descending), 0x113F_DB5C);
    }

    #[test]
    fn empty_input_gives_zero() {
        assert_eq!(checked_crc(b""), 0);
    }

    #[test]
    fn table_and_hardware_agree_at_every_length() {
        let data = bytes(300);
        for len in 0..=data.len() {
            checked_crc(&data[..len]);
        }
    }

    #[test]
    fn table_and_hardware_agree_at_every_alignment() {
        let data = bytes(4096 + 8);
        for start in 0..8 {
            checked_crc(&data[start..start + 4096]);
        }
    }

    // 21 bytes is two 8 byte steps and 5 single bytes
    #[test]
    fn flipping_any_bit_changes_the_checksum() {
        let mut data = bytes(21);
        let base = checked_crc(&data);
        for bit in 0..data.len() * 8 {
            data[bit / 8] ^= 1 << (bit % 8);
            assert_ne!(checked_crc(&data), base, "bit {bit}");
            data[bit / 8] ^= 1 << (bit % 8);
        }
    }
}
