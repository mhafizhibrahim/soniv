//! QQ Music QRC decryption, ported from
//! [jixunmoe-go/qrc](https://github.com/jixunmoe-go/qrc) (QMC XOR header + three DES
//! passes + zlib). Used only for QQ Music's public lyrics endpoint.
//!
//! Copyright (c) 2023 Jixun Wu. MIT License; see that repository for the full text.

use std::io::Read;

/// Magic prefix of a QMC-encrypted QRC payload.
const QMC_MAGIC: [u8; 11] = [0x98, 0x25, 0xb0, 0xac, 0xe3, 0x02, 0x83, 0x68, 0xe8, 0xfc, 0x6c];

const DES_KEY_1: &[u8; 8] = b"!@#)(NHL";
const DES_KEY_2: &[u8; 8] = b"123ZXC!@";
const DES_KEY_3: &[u8; 8] = b"!@#)(*$%";

/// One 128-byte keystream for the QMC header.
const QMC_KEY: [u8; 128] = [
    0xc3, 0x4a, 0xd6, 0xca, 0x90, 0x67, 0xf7, 0x52, 0xd8, 0xa1, 0x66, 0x62, 0x9f, 0x5b, 0x09, 0x00,
    0xc3, 0x5e, 0x95, 0x23, 0x9f, 0x13, 0x11, 0x7e, 0xd8, 0x92, 0x3f, 0xbc, 0x90, 0xbb, 0x74, 0x0e,
    0xc3, 0x47, 0x74, 0x3d, 0x90, 0xaa, 0x3f, 0x51, 0xd8, 0xf4, 0x11, 0x84, 0x9f, 0xde, 0x95, 0x1d,
    0xc3, 0xc6, 0x09, 0xd5, 0x9f, 0xfa, 0x66, 0xf9, 0xd8, 0xf0, 0xf7, 0xa0, 0x90, 0xa1, 0xd6, 0xf3,
    0xc3, 0xf3, 0xd6, 0xa1, 0x90, 0xa0, 0xf7, 0xf0, 0xd8, 0xf9, 0x66, 0xfa, 0x9f, 0xd5, 0x09, 0xc6,
    0xc3, 0x1d, 0x95, 0xde, 0x9f, 0x84, 0x11, 0xf4, 0xd8, 0x51, 0x3f, 0xaa, 0x90, 0x3d, 0x74, 0x47,
    0xc3, 0x0e, 0x74, 0xbb, 0x90, 0xbc, 0x3f, 0x92, 0xd8, 0x7e, 0x11, 0x13, 0x9f, 0x23, 0x95, 0x5e,
    0xc3, 0x00, 0x09, 0x5b, 0x9f, 0x62, 0x66, 0xa1, 0xd8, 0x52, 0xf7, 0x67, 0x90, 0xca, 0xd6, 0x4a,
];

/// Decrypts a QRC payload (hex-encoded by QQ's API) into UTF-8 QRC text.
pub fn decode_qrc_hex(hex: &str) -> Option<String> {
    let bytes = hex::decode(hex.trim()).ok()?;
    let mut out = if bytes.starts_with(&QMC_MAGIC) {
        let mut decrypted = bytes;
        qmc_decode(&mut decrypted);
        decrypted[QMC_MAGIC.len()..].to_vec()
    } else {
        bytes
    };
    if out.len() % 8 != 0 || out.is_empty() {
        return None;
    }
    des_transform(&mut out, DES_KEY_1, false);
    des_transform(&mut out, DES_KEY_2, true);
    des_transform(&mut out, DES_KEY_3, false);
    let mut text = String::new();
    flate2::read::ZlibDecoder::new(out.as_slice()).read_to_string(&mut text).ok()?;
    (!text.is_empty()).then_some(text)
}

fn qmc_decode(data: &mut [u8]) {
    for (i, byte) in data.iter_mut().enumerate() {
        let key = if i > 0x7fff { (i % 0x7fff) & 0x7f } else { i & 0x7f };
        *byte ^= QMC_KEY[key];
    }
}

// The DES tables below are the ones used by QQ Music's QRC cipher, where bit `c` of a
// 64-bit little-endian word is `1 << (c & 63)` (Go's `1 << c` lookup table).

const KEY_RND_SHIFTS: [u8; 16] = [1, 1, 2, 2, 2, 2, 2, 2, 1, 2, 2, 2, 2, 2, 2, 1];
const LARGE_STATE_SHIFTS: [u8; 8] = [26, 20, 14, 8, 58, 52, 46, 40];
const SBOXES: [[u8; 64]; 8] = [
    [14, 0, 4, 15, 13, 7, 1, 4, 2, 14, 15, 2, 11, 13, 8, 1, 3, 10, 10, 6, 6, 12, 12, 11, 5, 9, 9, 5, 0, 3, 7, 8, 4, 15, 1, 12, 14, 8, 8, 2, 13, 4, 6, 9, 2, 1, 11, 7, 15, 5, 12, 11, 9, 3, 7, 14, 3, 10, 10, 0, 5, 6, 0, 13],
    [15, 3, 1, 13, 8, 4, 14, 7, 6, 15, 11, 2, 3, 8, 4, 15, 9, 12, 7, 0, 2, 1, 13, 10, 12, 6, 0, 9, 5, 11, 10, 5, 0, 13, 14, 8, 7, 10, 11, 1, 10, 3, 4, 15, 13, 4, 1, 2, 5, 11, 8, 6, 12, 7, 6, 12, 9, 0, 3, 5, 2, 14, 15, 9],
    [10, 13, 0, 7, 9, 0, 14, 9, 6, 3, 3, 4, 15, 6, 5, 10, 1, 2, 13, 8, 12, 5, 7, 14, 11, 12, 4, 11, 2, 15, 8, 1, 13, 1, 6, 10, 4, 13, 9, 0, 8, 6, 15, 9, 3, 8, 0, 7, 11, 4, 1, 15, 2, 14, 12, 3, 5, 11, 10, 5, 14, 2, 7, 12],
    [7, 13, 13, 8, 14, 11, 3, 5, 0, 6, 6, 15, 9, 0, 10, 3, 1, 4, 2, 7, 8, 2, 5, 12, 11, 1, 12, 10, 4, 14, 15, 9, 10, 3, 6, 15, 9, 0, 0, 6, 12, 10, 11, 10, 7, 13, 13, 8, 15, 9, 1, 4, 3, 5, 14, 11, 5, 12, 2, 7, 8, 2, 4, 14],
    [2, 14, 12, 11, 4, 2, 1, 12, 7, 4, 10, 7, 11, 13, 6, 1, 8, 5, 5, 0, 3, 15, 15, 10, 13, 3, 0, 9, 14, 8, 9, 6, 4, 11, 2, 8, 1, 12, 11, 7, 10, 1, 13, 14, 7, 2, 8, 13, 15, 6, 9, 15, 12, 0, 5, 9, 6, 10, 3, 4, 0, 5, 14, 3],
    [12, 10, 1, 15, 10, 4, 15, 2, 9, 7, 2, 12, 6, 9, 8, 5, 0, 6, 13, 1, 3, 13, 4, 14, 14, 0, 7, 11, 5, 3, 11, 8, 9, 4, 14, 3, 15, 2, 5, 12, 2, 9, 8, 5, 12, 15, 3, 10, 7, 11, 0, 14, 4, 1, 10, 7, 1, 6, 13, 0, 11, 8, 6, 13],
    [4, 13, 11, 0, 2, 11, 14, 7, 15, 4, 0, 9, 8, 1, 13, 10, 3, 14, 12, 3, 9, 5, 7, 12, 5, 2, 10, 15, 6, 8, 1, 6, 1, 6, 4, 11, 11, 13, 13, 8, 12, 1, 3, 4, 7, 10, 14, 7, 10, 9, 15, 5, 6, 0, 8, 15, 0, 14, 5, 2, 9, 3, 2, 12],
    [13, 1, 2, 15, 8, 13, 4, 8, 6, 10, 15, 3, 11, 7, 1, 4, 10, 12, 9, 5, 3, 6, 14, 11, 5, 0, 0, 14, 12, 9, 7, 2, 7, 2, 11, 1, 4, 14, 1, 7, 9, 4, 12, 10, 14, 8, 2, 13, 0, 15, 6, 12, 10, 9, 13, 0, 15, 3, 3, 5, 5, 6, 8, 11],
];
const P_BOX: [u8; 32] = [
    0x0f, 0x06, 0x13, 0x14, 0x1c, 0x0b, 0x1b, 0x10, 0x00, 0x0e, 0x16, 0x19, 0x04, 0x11, 0x1e, 0x09,
    0x01, 0x07, 0x17, 0x0d, 0x1f, 0x1a, 0x02, 0x08, 0x12, 0x0c, 0x1d, 0x05, 0x15, 0x0a, 0x03, 0x18,
];
const IP: [u8; 64] = [
    0x39, 0x31, 0x29, 0x21, 0x19, 0x11, 0x09, 0x01, 0x3b, 0x33, 0x2b, 0x23, 0x1b, 0x13, 0x0b, 0x03,
    0x3d, 0x35, 0x2d, 0x25, 0x1d, 0x15, 0x0d, 0x05, 0x3f, 0x37, 0x2f, 0x27, 0x1f, 0x17, 0x0f, 0x07,
    0x38, 0x30, 0x28, 0x20, 0x18, 0x10, 0x08, 0x00, 0x3a, 0x32, 0x2a, 0x22, 0x1a, 0x12, 0x0a, 0x02,
    0x3c, 0x34, 0x2c, 0x24, 0x1c, 0x14, 0x0c, 0x04, 0x3e, 0x36, 0x2e, 0x26, 0x1e, 0x16, 0x0e, 0x06,
];
const IP_INV: [u8; 64] = [
    0x27, 0x07, 0x2f, 0x0f, 0x37, 0x17, 0x3f, 0x1f, 0x26, 0x06, 0x2e, 0x0e, 0x36, 0x16, 0x3e, 0x1e,
    0x25, 0x05, 0x2d, 0x0d, 0x35, 0x15, 0x3d, 0x1d, 0x24, 0x04, 0x2c, 0x0c, 0x34, 0x14, 0x3c, 0x1c,
    0x23, 0x03, 0x2b, 0x0b, 0x33, 0x13, 0x3b, 0x1b, 0x22, 0x02, 0x2a, 0x0a, 0x32, 0x12, 0x3a, 0x1a,
    0x21, 0x01, 0x29, 0x09, 0x31, 0x11, 0x39, 0x19, 0x20, 0x00, 0x28, 0x08, 0x30, 0x10, 0x38, 0x18,
];
const KEY_PERMUTATION: [u8; 56] = [
    0x38, 0x30, 0x28, 0x20, 0x18, 0x10, 0x08, 0x00, 0x39, 0x31, 0x29, 0x21, 0x19, 0x11, 0x09, 0x01,
    0x3a, 0x32, 0x2a, 0x22, 0x1a, 0x12, 0x0a, 0x02, 0x3b, 0x33, 0x2b, 0x23, 0x3e, 0x36, 0x2e, 0x26,
    0x1e, 0x16, 0x0e, 0x06, 0x3d, 0x35, 0x2d, 0x25, 0x1d, 0x15, 0x0d, 0x05, 0x3c, 0x34, 0x2c, 0x24,
    0x1c, 0x14, 0x0c, 0x04, 0x1b, 0x13, 0x0b, 0x03,
];
const KEY_COMPRESSION: [u8; 48] = [
    0x0d, 0x10, 0x0a, 0x17, 0x00, 0x04, 0x02, 0x1b, 0x0e, 0x05, 0x14, 0x09, 0x16, 0x12, 0x0b, 0x03,
    0x19, 0x07, 0x0f, 0x06, 0x1a, 0x13, 0x0c, 0x01, 0x2d, 0x38, 0x23, 0x29, 0x33, 0x3b, 0x22, 0x2c,
    0x37, 0x31, 0x25, 0x34, 0x30, 0x35, 0x2b, 0x3c, 0x26, 0x39, 0x32, 0x2e, 0x36, 0x28, 0x21, 0x24,
];
const KEY_EXPANSION: [u8; 48] = [
    0x1f, 0x00, 0x01, 0x02, 0x03, 0x04, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x07, 0x08, 0x09, 0x0a,
    0x0b, 0x0c, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x13, 0x14,
    0x15, 0x16, 0x17, 0x18, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x00,
];

fn map_bits(src: u64, table: &[u8]) -> u64 {
    let mut out = 0;
    for (i, &check) in table.iter().enumerate() {
        if src & (1u64 << (check & 63)) != 0 {
            out |= 1u64 << i;
        }
    }
    out
}

fn subkeys(key: &[u8; 8], encrypt: bool) -> [u64; 16] {
    let mut keys = [0; 16];
    let param = map_bits(u64::from_le_bytes(*key), &KEY_PERMUTATION);
    let (mut c, mut d) = (param as u32, (param >> 32) as u32);
    for (i, &shift) in KEY_RND_SHIFTS.iter().enumerate() {
        let right = 28 - shift;
        c = (c << shift) | ((c >> right) & 0xffff_fff0);
        d = (d << shift) | ((d >> right) & 0xffff_fff0);
        let idx = if encrypt { i } else { 15 - i };
        keys[idx] = map_bits((u64::from(d) << 32) | u64::from(c), &KEY_COMPRESSION);
    }
    keys
}

fn crypt_block(block: u64, subkeys: &[u64; 16]) -> u64 {
    let state = map_bits(block, &IP);
    let mut state = state;
    for &key in subkeys {
        let hi = (state >> 32) as u32;
        let lo = state as u32;
        let expanded = map_bits((u64::from(hi) << 32) | u64::from(hi), &KEY_EXPANSION) ^ key;
        let mut s = 0u32;
        for (i, &shift) in LARGE_STATE_SHIFTS.iter().enumerate() {
            let idx = ((expanded >> shift) & 0x3f) as usize;
            s = (s << 4) | u32::from(SBOXES[i][idx]);
        }
        let next_lo = (map_bits(u64::from(s), &P_BOX) as u32) ^ lo;
        state = (u64::from(next_lo) << 32) | u64::from(hi);
    }
    map_bits(state.rotate_left(32), &IP_INV)
}

fn des_transform(data: &mut [u8], key: &[u8; 8], encrypt: bool) {
    let keys = subkeys(key, encrypt);
    for chunk in data.chunks_exact_mut(8) {
        let block = crypt_block(u64::from_le_bytes(chunk.try_into().unwrap()), &keys);
        chunk.copy_from_slice(&block.to_le_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    /// Encrypts text with the inverse of `decode_qrc_hex`, to test the whole round trip.
    /// QQ pads the zlib stream to a whole DES block; zlib ignores the trailing padding.
    fn encrypt_qrc(text: &str, qmc_header: bool) -> String {
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        z.write_all(text.as_bytes()).unwrap();
        let mut out = z.finish().unwrap();
        out.resize(out.len().div_ceil(8) * 8, 0);
        // Inverse of decode's D(key1), E(key2), D(key3) is E(key3), D(key2), E(key1).
        des_transform(&mut out, DES_KEY_3, true);
        des_transform(&mut out, DES_KEY_2, false);
        des_transform(&mut out, DES_KEY_1, true);
        if qmc_header {
            // The magic stays plaintext; QMC's keystream starts at offset 11 (Go's
            // QmcDecode XORs the whole buffer, magic included, from index 0).
            let mut full = Vec::with_capacity(QMC_MAGIC.len() + out.len());
            full.extend_from_slice(&QMC_MAGIC);
            for (i, byte) in out.iter().enumerate() {
                full.push(*byte ^ QMC_KEY[(i + QMC_MAGIC.len()) & 0x7f]);
            }
            out = full;
        }
        hex::encode(out)
    }

    #[test]
    fn des_encrypt_decrypt_are_inverses() {
        let mut x = *b"12345678";
        des_transform(&mut x, DES_KEY_1, true);
        des_transform(&mut x, DES_KEY_1, false);
        assert_eq!(&x, b"12345678");
    }

    #[test]
    fn qrc_round_trip_with_and_without_qmc_header() {
        let text = "[ti:Blinding Lights]\n[ar:The Weeknd]\n[0,200]I(0,100)say(100,100)\n";
        {
            let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
            z.write_all(text.as_bytes()).unwrap();
            let orig = z.finish().unwrap();
            let mut out = orig.clone();
            des_transform(&mut out, DES_KEY_3, true);
            des_transform(&mut out, DES_KEY_2, false);
            des_transform(&mut out, DES_KEY_1, true);
            des_transform(&mut out, DES_KEY_1, false);
            des_transform(&mut out, DES_KEY_2, true);
            des_transform(&mut out, DES_KEY_3, false);
            assert_eq!(out, orig, "des chain should invert");
        }
        assert_eq!(decode_qrc_hex(&encrypt_qrc(text, false)).as_deref(), Some(text));
        assert_eq!(decode_qrc_hex(&encrypt_qrc(text, true)).as_deref(), Some(text));
        // The QMC key repeats every 128 bytes; check a payload longer than that.
        let long = format!("{text}{text}{text}{text}{text}");
        assert_eq!(decode_qrc_hex(&encrypt_qrc(&long, true)).as_deref(), Some(long.as_str()));
    }

    #[test]
    fn qrc_rejects_garbage() {
        assert_eq!(decode_qrc_hex("not hex"), None);
        assert_eq!(decode_qrc_hex(""), None);
        assert_eq!(decode_qrc_hex("00112233"), None);
        // Valid hex, but not DES + zlib.
        assert_eq!(decode_qrc_hex(&"00".repeat(32)), None);
    }
}
