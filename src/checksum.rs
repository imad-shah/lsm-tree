//! CRC32C (Castagnoli), table driven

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

pub(crate) fn crc32c(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        let index = ((crc ^ u32::from(byte)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32C_TABLE[index];
    }
    crc ^ 0xFFFF_FFFF
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_crc32c_check_value() {
        let val = b"123456789";
        let expected: u32 = 0xE306_9283;
        assert_eq!(crc32c(val), expected);
    }

    #[test]
    fn empty_input_is_zero() {
        let val = b"";
        let expected: u32 = 0;
        assert_eq!(crc32c(val), expected);
    }

    #[test]
    fn single_bit_flip_changes_crc() {
        let mut data = b"hello world".to_vec();
        let base = crc32c(&data);
        data[3] ^= 0b0000_0100;
        assert_ne!(crc32c(&data), base);
    }
}
