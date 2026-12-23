//! Minimal standard RFC 4648 base64 encoder and decoder (with `=` padding)
//! for `ftv1` trace payloads, avoiding a runtime crate dependency.

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const INVALID: u8 = 0xFF;

/// Two-character base64 lookup table mapping every 12-bit input pair to its
/// 2 ASCII output bytes (8 KB static table, L1-resident, zero bounds checks).
const PAIR_TABLE: [[u8; 2]; 4096] = {
    let mut table = [[0u8; 2]; 4096];
    let mut i = 0usize;
    while i < 4096 {
        table[i] = [ALPHABET[i >> 6], ALPHABET[i & 0x3F]];
        i += 1;
    }
    table
};

const DECODE_TABLE: [u8; 256] = {
    let mut table = [INVALID; 256];
    let mut i = 0usize;
    while i < 64 {
        #[allow(clippy::cast_possible_truncation)]
        {
            table[ALPHABET[i] as usize] = i as u8;
        }
        i += 1;
    }
    table
};

/// Encoded base64 length for an input of `input_len` bytes.
#[inline]
pub(crate) const fn encoded_len(input_len: usize) -> usize {
    input_len.div_ceil(3) * 4
}

#[inline]
fn encode_chunks(src: &[u8], dst: &mut [u8]) {
    let (in_chunks, _) = src.as_chunks::<3>();
    let (out_chunks, _) = dst.as_chunks_mut::<4>();
    for (&[a, b, c], out) in in_chunks.iter().zip(out_chunks.iter_mut()) {
        let hi = (usize::from(a) << 4) | (usize::from(b) >> 4);
        let lo = ((usize::from(b) & 0x0F) << 8) | usize::from(c);
        let p0 = PAIR_TABLE[hi];
        let p1 = PAIR_TABLE[lo];
        *out = [p0[0], p0[1], p1[0], p1[1]];
    }
}

/// Encode the first `input_len` bytes of `buf` as standard base64 with `=`
/// padding (RFC 4648 §4) **in place**, avoiding a second output buffer
/// allocation. `buf.len()` must equal `encoded_len(input_len)`.
pub(crate) fn encode_in_place(mut buf: Vec<u8>, input_len: usize) -> String {
    if input_len == 0 {
        return String::new();
    }
    let out_len = encoded_len(input_len);
    debug_assert_eq!(buf.len(), out_len);
    if buf.len() != out_len {
        buf.resize(out_len, 0);
    }

    let full_chunks = input_len / 3;
    let rem = input_len % 3;

    // Encode remainder first (occupies the last 4 bytes, >= full_chunks * 3).
    match rem {
        0 => {}
        1 => {
            let n = u32::from(buf[full_chunks * 3]) << 16;
            let dst = full_chunks * 4;
            buf[dst] = ALPHABET[((n >> 18) & 0x3F) as usize];
            buf[dst + 1] = ALPHABET[((n >> 12) & 0x3F) as usize];
            buf[dst + 2] = b'=';
            buf[dst + 3] = b'=';
        }
        2 => {
            let src = full_chunks * 3;
            let n = (u32::from(buf[src]) << 16) | (u32::from(buf[src + 1]) << 8);
            let dst = full_chunks * 4;
            buf[dst] = ALPHABET[((n >> 18) & 0x3F) as usize];
            buf[dst + 1] = ALPHABET[((n >> 12) & 0x3F) as usize];
            buf[dst + 2] = ALPHABET[((n >> 6) & 0x3F) as usize];
            buf[dst + 3] = b'=';
        }
        _ => unreachable!(),
    }

    // Encode full 3-byte chunks backwards directly in place without copying to
    // a scratch buffer: choosing `take = remaining_chunks / 4` guarantees
    // `dst_start = (remaining_chunks - take) * 4 >= remaining_chunks * 3 = src_end`,
    // so `split_at_mut(dst_start)` gives strictly non-overlapping slices.
    let mut remaining_chunks = full_chunks;
    while remaining_chunks >= 4 {
        let take = remaining_chunks / 4;
        let start_chunk = remaining_chunks - take;
        let src_start = start_chunk * 3;
        let src_end = remaining_chunks * 3;
        let dst_start = start_chunk * 4;
        let dst_len = take * 4;
        let (left, right) = buf.split_at_mut(dst_start);
        encode_chunks(&left[src_start..src_end], &mut right[..dst_len]);
        remaining_chunks = start_chunk;
    }

    // At most 3 overlapping chunks (9 bytes) remain at the start of `buf`.
    if remaining_chunks > 0 {
        let mut tmp = [0u8; 9];
        let src_len = remaining_chunks * 3;
        tmp[..src_len].copy_from_slice(&buf[..src_len]);
        encode_chunks(&tmp[..src_len], &mut buf[..remaining_chunks * 4]);
    }

    // Every byte written is ASCII from ALPHABET or '='.
    String::from_utf8(buf).expect("base64 output is valid ASCII UTF-8")
}

/// Decode standard RFC 4648 base64 (with `=` padding) into raw bytes.
pub(crate) fn decode(input: &str) -> Result<Vec<u8>, &'static str> {
    let bytes = input.as_bytes();
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if !bytes.len().is_multiple_of(4) {
        return Err("base64 length must be a multiple of 4");
    }
    let chunks = bytes.len() / 4;
    let pad = if bytes[bytes.len() - 1] == b'=' {
        if bytes[bytes.len() - 2] == b'=' { 2 } else { 1 }
    } else {
        0
    };
    let mut out = Vec::with_capacity(chunks * 3 - pad);

    let full_chunks = if pad == 0 { chunks } else { chunks - 1 };
    let (body_chunks, _) = bytes[..full_chunks * 4].as_chunks::<4>();
    for &[c0, c1, c2, c3] in body_chunks {
        let a = DECODE_TABLE[usize::from(c0)];
        let b = DECODE_TABLE[usize::from(c1)];
        let c = DECODE_TABLE[usize::from(c2)];
        let d = DECODE_TABLE[usize::from(c3)];
        if (a | b | c | d) == INVALID {
            return Err("invalid base64 character");
        }
        out.push((a << 2) | (b >> 4));
        out.push((b << 4) | (c >> 2));
        out.push((c << 6) | d);
    }

    if pad > 0 {
        let last = &bytes[full_chunks * 4..];
        let a = DECODE_TABLE[usize::from(last[0])];
        let b = DECODE_TABLE[usize::from(last[1])];
        if (a | b) == INVALID {
            return Err("invalid base64 character");
        }
        if pad == 2 {
            if (b & 0x0F) != 0 {
                return Err("non-zero trailing base64 padding bits");
            }
            out.push((a << 2) | (b >> 4));
        } else {
            let c = DECODE_TABLE[usize::from(last[2])];
            if c == INVALID {
                return Err("invalid base64 character");
            }
            if (c & 0x03) != 0 {
                return Err("non-zero trailing base64 padding bits");
            }
            out.push((a << 2) | (b >> 4));
            out.push((b << 4) | (c >> 2));
        }
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::{decode, encode_in_place, encoded_len};

    fn encode(input: &[u8]) -> String {
        let mut buf = vec![0u8; encoded_len(input.len())];
        buf[..input.len()].copy_from_slice(input);
        encode_in_place(buf, input.len())
    }

    #[test]
    fn rfc4648_test_vectors() {
        for (raw, b64) in [
            (b"".as_slice(), ""),
            (b"f", "Zg=="),
            (b"fo", "Zm8="),
            (b"foo", "Zm9v"),
            (b"foob", "Zm9vYg=="),
            (b"fooba", "Zm9vYmE="),
            (b"foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(encode(raw), b64);
            assert_eq!(decode(b64).unwrap(), raw);
        }
    }

    #[test]
    fn in_place_matches_reference_across_lengths() {
        use base64::Engine as _;
        let mut input = Vec::with_capacity(257);
        for len in 0_usize..=257 {
            let actual = encode(&input);
            let expected = base64::engine::general_purpose::STANDARD.encode(&input);
            assert_eq!(actual, expected, "mismatch at length {len}");
            assert_eq!(
                decode(&actual).unwrap(),
                input,
                "decode round-trip mismatch at length {len}"
            );
            input.push(u8::try_from(len.wrapping_mul(37).wrapping_add(13) & 0xFF).unwrap());
        }
    }

    #[test]
    fn decode_rejects_malformed_base64() {
        assert!(decode("abc").is_err());
        assert!(decode("!!!!").is_err());
        assert!(decode("====").is_err());
        assert!(decode("A===").is_err());
        assert!(decode("Zg==Zg==").is_err());
        // Non-zero trailing bits in 2-pad (`Zh==` has bit 0 set in second sextet) and 1-pad (`Zm9=`).
        assert!(decode("Zh==").is_err());
        assert!(decode("Zm9=").is_err());
    }
}
