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
fn encode_chunks_in_place_scalar(
    buf: &mut [u8],
    mut src_pos: usize,
    mut dst_pos: usize,
) -> (usize, usize) {
    let end = buf.len();
    while src_pos + 3 <= end && dst_pos + 4 <= end {
        debug_assert!(
            dst_pos + 4 <= src_pos + 3,
            "scalar forward in-place write would overwrite unread input"
        );
        let a = buf[src_pos];
        let b = buf[src_pos + 1];
        let c = buf[src_pos + 2];
        let hi = (usize::from(a) << 4) | (usize::from(b) >> 4);
        let lo = ((usize::from(b) & 0x0F) << 8) | usize::from(c);
        let p0 = PAIR_TABLE[hi];
        let p1 = PAIR_TABLE[lo];
        buf[dst_pos] = p0[0];
        buf[dst_pos + 1] = p0[1];
        buf[dst_pos + 2] = p1[0];
        buf[dst_pos + 3] = p1[1];
        src_pos += 3;
        dst_pos += 4;
    }
    (src_pos, dst_pos)
}

/// Bytes of input/output processed per ARM64 NEON iteration (16 3-byte groups).
#[cfg(all(
    target_arch = "aarch64",
    target_endian = "little",
    target_feature = "neon"
))]
const NEON_CHUNK_IN: usize = 48;
#[cfg(all(
    target_arch = "aarch64",
    target_endian = "little",
    target_feature = "neon"
))]
const NEON_CHUNK_OUT: usize = 64;

/// Single-pass forward in-place ARM64 NEON base64 encoder: encodes 48 input
/// bytes at `src_pos` into 64 ASCII output bytes at `dst_pos` per iteration
/// using `vld3q_u8` + 6-bit split + `vqtbl4q_u8` + `vst4q_u8`, returning the
/// updated `(src_pos, dst_pos)`.
///
/// Every load completes before its store, and the loop invariant
/// `dst_pos + 64 <= src_pos + 48` guarantees no store ever overwrites an unread
/// input byte at `>= src_pos + 48`.
#[cfg(all(
    target_arch = "aarch64",
    target_endian = "little",
    target_feature = "neon"
))]
#[allow(unsafe_code)]
fn encode_in_place_neon(
    buf: &mut [u8],
    mut src_pos: usize,
    mut dst_pos: usize,
) -> (usize, usize) {
    use std::arch::aarch64::{
        uint8x16x4_t, vandq_u8, vdupq_n_u8, vld1q_u8, vld3q_u8, vqtbl4q_u8, vshrq_n_u8, vsliq_n_u8,
        vst4q_u8,
    };

    let len = buf.len();
    if src_pos + NEON_CHUNK_IN > len || dst_pos + NEON_CHUNK_OUT > src_pos + NEON_CHUNK_IN {
        return (src_pos, dst_pos);
    }

    // SAFETY: `ALPHABET` is a 64-byte static array, so four 16-byte loads at
    // offsets 0, 16, 32, and 48 are strictly in bounds; NEON is baseline on
    // `aarch64` (`cfg(target_feature = "neon")`).
    unsafe {
        let alpha = ALPHABET.as_ptr();
        let table = uint8x16x4_t(
            vld1q_u8(alpha),
            vld1q_u8(alpha.add(16)),
            vld1q_u8(alpha.add(32)),
            vld1q_u8(alpha.add(48)),
        );
        let mask_3f = vdupq_n_u8(0x3F);

        let base = buf.as_mut_ptr();
        while src_pos + NEON_CHUNK_IN <= len && dst_pos + NEON_CHUNK_OUT <= src_pos + NEON_CHUNK_IN
        {
            // SAFETY: `src_pos + NEON_CHUNK_IN <= len`, so reading 48 bytes at
            // `base.add(src_pos)` is in bounds. Load completes before the store.
            let input = vld3q_u8(base.add(src_pos).cast_const());

            let s0 = vshrq_n_u8(input.0, 2);
            let s1 = vandq_u8(vsliq_n_u8(vshrq_n_u8(input.1, 4), input.0, 4), mask_3f);
            let s2 = vandq_u8(vsliq_n_u8(vshrq_n_u8(input.2, 6), input.1, 2), mask_3f);
            let s3 = vandq_u8(input.2, mask_3f);

            let ascii = uint8x16x4_t(
                vqtbl4q_u8(table, s0),
                vqtbl4q_u8(table, s1),
                vqtbl4q_u8(table, s2),
                vqtbl4q_u8(table, s3),
            );

            // SAFETY: `dst_pos + NEON_CHUNK_OUT <= src_pos + NEON_CHUNK_IN <= len`,
            // so writing 64 bytes at `base.add(dst_pos)` is in bounds and never
            // overwrites any unread byte at `>= src_pos + NEON_CHUNK_IN`.
            vst4q_u8(base.add(dst_pos), ascii);

            src_pos += NEON_CHUNK_IN;
            dst_pos += NEON_CHUNK_OUT;
        }
    }

    (src_pos, dst_pos)
}

/// Bytes of `src` one AVX2 iteration reads: 24 are encoded, and the second
/// 16-byte load (at offset 12) reads 4 more.
#[cfg(target_arch = "x86_64")]
const AVX2_READ_LEN: usize = 28;

/// Single-pass forward in-place AVX2 base64 encoder (Wojciech Muła / Klomp
/// algorithm): encodes 24 input bytes at `src_pos` into 32 ASCII output bytes
/// at `dst_pos` per iteration, returning the updated `(src_pos, dst_pos)`.
///
/// # Safety
///
/// The CPU must support AVX2. All loads and stores are bounds-checked against
/// `buf.len()`, and `dst_pos + 32 <= src_pos + 24` ensures stores never
/// overwrite unread input bytes at `>= src_pos + 24`.
#[cfg(target_arch = "x86_64")]
#[allow(unsafe_code, clippy::cast_ptr_alignment)]
#[target_feature(enable = "avx2")]
unsafe fn encode_in_place_avx2(
    buf: &mut [u8],
    mut src_pos: usize,
    mut dst_pos: usize,
) -> (usize, usize) {
    use std::arch::x86_64::{
        __m128i, __m256i, _mm_loadu_si128, _mm256_add_epi8, _mm256_and_si256, _mm256_cmpgt_epi8,
        _mm256_mulhi_epu16, _mm256_mullo_epi16, _mm256_or_si256, _mm256_set_m128i,
        _mm256_set1_epi8, _mm256_set1_epi32, _mm256_setr_epi8, _mm256_shuffle_epi8,
        _mm256_storeu_si256, _mm256_sub_epi8, _mm256_subs_epu8,
    };

    // Per 128-bit lane, rearrange each 3-byte group `(b0, b1, b2)` into
    // `[b1, b0, b2, b1]` so every 6-bit sextet sits in a 16-bit word ready for
    // parallel shift-by-multiply unpacking.
    let shuf = _mm256_setr_epi8(
        1, 0, 2, 1, 4, 3, 5, 4, 7, 6, 8, 7, 10, 9, 11, 10, 1, 0, 2, 1, 4, 3, 5, 4, 7, 6, 8, 7, 10,
        9, 11, 10,
    );

    // Sextet -> ASCII delta table indexed by `subs_epu8(idx, 51) - cmpgt_epi8(idx, 25)`:
    //   idx  0..=25 -> lut[0]      = +65 ('A'..'Z')
    //   idx 26..=51 -> lut[1]      = +71 ('a'..'z')
    //   idx 52..=61 -> lut[2..=11] =  -4 ('0'..'9')
    //   idx      62 -> lut[12]     = -19 ('+')
    //   idx      63 -> lut[13]     = -16 ('/')
    let lut = _mm256_setr_epi8(
        65, 71, -4, -4, -4, -4, -4, -4, -4, -4, -4, -4, -19, -16, 0, 0, 65, 71, -4, -4, -4, -4, -4,
        -4, -4, -4, -4, -4, -19, -16, 0, 0,
    );

    let mask_ac = _mm256_set1_epi32(0x0FC0_FC00);
    let mul_ac = _mm256_set1_epi32(0x0400_0040);
    let mask_bd = _mm256_set1_epi32(0x003F_03F0);
    let mul_bd = _mm256_set1_epi32(0x0100_0010);
    let c51 = _mm256_set1_epi8(51);
    let c25 = _mm256_set1_epi8(25);

    let len = buf.len();
    let base = buf.as_mut_ptr();

    // Two 16-byte loads at `src_pos` and `src_pos + 12` read `[src_pos..src_pos + 28]`,
    // placing bytes `[0..12]` in lane 0 and bytes `[12..24]` in lane 1 with no
    // out-of-bounds reads before `src` or past `len`.
    while src_pos + AVX2_READ_LEN <= len && dst_pos + 32 <= src_pos + 24 {
        // SAFETY: `src_pos + AVX2_READ_LEN <= len`, so both 16-byte unaligned loads
        // `[src_pos..src_pos + 16]` and `[src_pos + 12..src_pos + 28]` are in bounds.
        let (lo, hi) = unsafe {
            let p = base.add(src_pos).cast_const();
            (
                _mm_loadu_si128(p.cast::<__m128i>()),
                _mm_loadu_si128(p.add(12).cast::<__m128i>()),
            )
        };
        let input = _mm256_set_m128i(hi, lo);
        let shuffled = _mm256_shuffle_epi8(input, shuf);

        // Extract sextets `a` (bits 15..10 -> 5..0) and `c` (bits 27..22 -> 21..16).
        let t0 = _mm256_and_si256(shuffled, mask_ac);
        let t1 = _mm256_mulhi_epu16(t0, mul_ac);

        // Extract sextets `b` (bits 9..4 -> 13..8) and `d` (bits 21..16 -> 29..24).
        let t2 = _mm256_and_si256(shuffled, mask_bd);
        let t3 = _mm256_mullo_epi16(t2, mul_bd);

        let indices = _mm256_or_si256(t1, t3);

        // Map 6-bit indices `0..64` to RFC 4648 ASCII bytes.
        let ge52 = _mm256_subs_epu8(indices, c51);
        let ge26 = _mm256_cmpgt_epi8(indices, c25);
        let lut_idx = _mm256_sub_epi8(ge52, ge26);
        let offsets = _mm256_shuffle_epi8(lut, lut_idx);
        let ascii = _mm256_add_epi8(indices, offsets);

        // SAFETY: `dst_pos + 32 <= src_pos + 24 < src_pos + AVX2_READ_LEN <= len`,
        // so this 32-byte unaligned store is in bounds and never clobbers any
        // unread byte at `>= src_pos + 24`.
        unsafe {
            _mm256_storeu_si256(base.add(dst_pos).cast::<__m256i>(), ascii);
        }

        src_pos += 24;
        dst_pos += 32;
    }

    (src_pos, dst_pos)
}

/// Encode the last `input_len` bytes of `buf` (`buf[buf.len() - input_len..]`)
/// as standard base64 with `=` padding (RFC 4648 §4) **in place** in a single
/// forward pass, avoiding a second output buffer allocation. `buf.len()` must
/// equal `encoded_len(input_len)`.
pub(crate) fn encode_in_place(mut buf: Vec<u8>, input_len: usize) -> String {
    if input_len == 0 {
        return String::new();
    }
    let out_len = encoded_len(input_len);
    assert_eq!(
        buf.len(),
        out_len,
        "base64 in-place buffer length must equal encoded_len(input_len)"
    );

    // Input starts at `offset = out_len - input_len`. After `k` 3-byte chunks,
    // `src_pos = offset + 3k` and `dst_pos = 4k`, so `src_pos - dst_pos =
    // offset - k >= full_chunks - k`: every load completes before its store and
    // never overwrites any unread byte.
    let (mut src_pos, mut dst_pos) = (out_len - input_len, 0usize);

    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    {
        (src_pos, dst_pos) = encode_in_place_neon(&mut buf, src_pos, dst_pos);
    }

    #[cfg(target_arch = "x86_64")]
    if out_len - src_pos >= AVX2_READ_LEN && std::arch::is_x86_feature_detected!("avx2") {
        #[allow(unsafe_code)]
        // SAFETY: Runtime feature detection above confirmed AVX2 support.
        {
            (src_pos, dst_pos) = unsafe { encode_in_place_avx2(&mut buf, src_pos, dst_pos) };
        }
    }

    (src_pos, dst_pos) = encode_chunks_in_place_scalar(&mut buf, src_pos, dst_pos);

    match out_len - src_pos {
        0 => {}
        1 => {
            let n = u32::from(buf[src_pos]) << 16;
            buf[dst_pos] = ALPHABET[((n >> 18) & 0x3F) as usize];
            buf[dst_pos + 1] = ALPHABET[((n >> 12) & 0x3F) as usize];
            buf[dst_pos + 2] = b'=';
            buf[dst_pos + 3] = b'=';
        }
        2 => {
            let n = (u32::from(buf[src_pos]) << 16) | (u32::from(buf[src_pos + 1]) << 8);
            buf[dst_pos] = ALPHABET[((n >> 18) & 0x3F) as usize];
            buf[dst_pos + 1] = ALPHABET[((n >> 12) & 0x3F) as usize];
            buf[dst_pos + 2] = ALPHABET[((n >> 6) & 0x3F) as usize];
            buf[dst_pos + 3] = b'=';
        }
        _ => unreachable!(),
    }

    debug_assert!(buf.is_ascii());
    #[allow(unsafe_code)]
    // SAFETY: Every byte in `buf[..out_len]` was written above from `ALPHABET`
    // (`A-Z`, `a-z`, `0-9`, `+`, `/`) or `b'='`, all of which are valid ASCII UTF-8.
    unsafe {
        String::from_utf8_unchecked(buf)
    }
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
    use super::{
        ALPHABET, decode, encode_chunks_in_place_scalar, encode_in_place, encoded_len,
    };
    use base64::Engine as _;

    fn encode(input: &[u8]) -> String {
        let out_len = encoded_len(input.len());
        let mut buf = vec![0u8; out_len];
        buf[out_len - input.len()..].copy_from_slice(input);
        encode_in_place(buf, input.len())
    }

    fn finish_in_place_tail(slice: &mut [u8], src_pos: usize, dst_pos: usize) {
        let (src_pos, dst_pos) = encode_chunks_in_place_scalar(slice, src_pos, dst_pos);
        match slice.len() - src_pos {
            0 => {}
            1 => {
                let n = u32::from(slice[src_pos]) << 16;
                slice[dst_pos] = ALPHABET[((n >> 18) & 0x3F) as usize];
                slice[dst_pos + 1] = ALPHABET[((n >> 12) & 0x3F) as usize];
                slice[dst_pos + 2] = b'=';
                slice[dst_pos + 3] = b'=';
            }
            2 => {
                let n =
                    (u32::from(slice[src_pos]) << 16) | (u32::from(slice[src_pos + 1]) << 8);
                slice[dst_pos] = ALPHABET[((n >> 18) & 0x3F) as usize];
                slice[dst_pos + 1] = ALPHABET[((n >> 12) & 0x3F) as usize];
                slice[dst_pos + 2] = ALPHABET[((n >> 6) & 0x3F) as usize];
                slice[dst_pos + 3] = b'=';
            }
            _ => unreachable!(),
        }
    }

    fn encode_scalar_only(input: &[u8]) -> Vec<u8> {
        if input.is_empty() {
            return Vec::new();
        }
        let out_len = encoded_len(input.len());
        let mut buf = vec![0u8; out_len];
        buf[out_len - input.len()..].copy_from_slice(input);
        finish_in_place_tail(&mut buf, out_len - input.len(), 0);
        buf
    }

    fn pack_sextets(s0: u8, s1: u8, s2: u8, s3: u8) -> [u8; 3] {
        [(s0 << 2) | (s1 >> 4), (s1 << 4) | (s2 >> 2), (s2 << 6) | s3]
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
    fn in_place_matches_reference_and_scalar_across_lengths() {
        let mut input = Vec::with_capacity(512);
        for len in 0_usize..=512 {
            let actual = encode(&input);
            let expected = base64::engine::general_purpose::STANDARD.encode(&input);
            assert_eq!(actual, expected, "encode_in_place mismatch at length {len}");
            assert_eq!(
                decode(&actual).unwrap(),
                input,
                "decode round-trip mismatch at length {len}"
            );

            let scalar_out = encode_scalar_only(&input);
            assert_eq!(
                actual.as_bytes(),
                scalar_out.as_slice(),
                "encode_in_place vs scalar mismatch at length {len}"
            );

            input.push(u8::try_from(len.wrapping_mul(37).wrapping_add(13) & 0xFF).unwrap());
        }
    }

    #[test]
    fn all_64_sextets_in_every_simd_lane_position() {
        // 20 groups of 3 bytes = 60 input bytes (>= 48 for NEON and >= 28 for AVX2)
        // -> 80 output bytes; positions 0..64 cover every lane of a full 64-byte
        // NEON iteration and two full 32-byte AVX2 iterations.
        const GROUPS: usize = 20;
        const SIMD_POSITIONS: usize = 64;

        for bg in [0u8, 63u8] {
            for pos in 0..SIMD_POSITIONS {
                for val in 0u8..64 {
                    let mut sextets = [bg; GROUPS * 4];
                    sextets[pos] = val;

                    let mut src = [0u8; GROUPS * 3];
                    let (src_groups, _) = src.as_chunks_mut::<3>();
                    let (sextet_groups, _) = sextets.as_chunks::<4>();
                    for (group, &[s0, s1, s2, s3]) in src_groups.iter_mut().zip(sextet_groups) {
                        *group = pack_sextets(s0, s1, s2, s3);
                    }

                    let actual = encode(&src);
                    let expected = base64::engine::general_purpose::STANDARD.encode(src);
                    assert_eq!(
                        actual, expected,
                        "sextet {val} at pos {pos} (bg={bg}) mismatch"
                    );
                    assert_eq!(
                        actual.as_bytes()[pos],
                        ALPHABET[usize::from(val)],
                        "wrong character for sextet {val} at pos {pos}"
                    );
                }
            }
        }
    }

    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    #[test]
    fn neon_matches_scalar_directly_and_respects_bounds() {
        const GUARD: usize = 16;
        const SENTINEL: u8 = 0xA5;

        for len in 0_usize..=512 {
            let input: Vec<u8> = (0..len)
                .map(|i| u8::try_from(i.wrapping_mul(37).wrapping_add(13) & 0xFF).unwrap())
                .collect();
            let out_len = encoded_len(len);
            let scalar = encode_scalar_only(&input);

            for align in 0..4 {
                let mut padded = vec![SENTINEL; GUARD + align + out_len + GUARD];
                let slice = &mut padded[GUARD + align..GUARD + align + out_len];
                let offset = out_len - len;
                slice[offset..].copy_from_slice(&input);

                let (src_pos, dst_pos) = super::encode_in_place_neon(slice, offset, 0);
                finish_in_place_tail(slice, src_pos, dst_pos);

                assert_eq!(
                    slice,
                    scalar.as_slice(),
                    "NEON vs scalar mismatch at len {len}, align {align}"
                );
                assert!(
                    padded[..GUARD + align]
                        .iter()
                        .chain(&padded[GUARD + align + out_len..])
                        .all(|&b| b == SENTINEL),
                    "NEON stray write at len {len}, align {align}"
                );
            }
        }

        // Patterned & pseudo-random inputs across multiple NEON iterations.
        let mut all_sextets = Vec::with_capacity(48);
        for s0 in (0u8..64).step_by(4) {
            all_sextets.extend_from_slice(&pack_sextets(s0, s0 + 1, s0 + 2, s0 + 3));
        }
        let all_sextets_x3 = [
            all_sextets.as_slice(),
            all_sextets.as_slice(),
            all_sextets.as_slice(),
        ]
        .concat();

        let mut prng: u64 = 0x9E37_79B9_7F4A_7C15;
        let random_bytes: Vec<u8> = (0..300)
            .map(|_| {
                prng ^= prng << 13;
                prng ^= prng >> 7;
                prng ^= prng << 17;
                u8::try_from(prng & 0xFF).unwrap()
            })
            .collect();

        let inc_bytes: Vec<u8> = (0u8..=255).chain(0u8..=255).take(264).collect();
        let patterns: &[(&str, Vec<u8>)] = &[
            ("zeros", vec![0x00; 144]),
            ("ones", vec![0xFF; 144]),
            ("0x55", vec![0x55; 144]),
            ("0xAA", vec![0xAA; 144]),
            ("incrementing", inc_bytes),
            ("all_64_sextets", all_sextets_x3),
            ("random", random_bytes),
        ];

        for (name, input) in patterns {
            let actual = encode(input);
            let scalar = encode_scalar_only(input);
            assert_eq!(
                actual.as_bytes(),
                scalar.as_slice(),
                "NEON vs scalar mismatch on pattern {name}"
            );
            let expected = base64::engine::general_purpose::STANDARD.encode(input);
            assert_eq!(
                actual, expected,
                "NEON vs reference mismatch on pattern {name}"
            );
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[allow(unsafe_code)]
    #[test]
    fn avx2_matches_scalar_directly_and_respects_bounds() {
        if !std::arch::is_x86_feature_detected!("avx2") {
            eprintln!(
                "skipping avx2_matches_scalar_directly_and_respects_bounds: AVX2 not available on this host"
            );
            return;
        }

        const GUARD: usize = 16;
        const SENTINEL: u8 = 0xA5;

        for len in 0_usize..=512 {
            let input: Vec<u8> = (0..len)
                .map(|i| u8::try_from(i.wrapping_mul(37).wrapping_add(13) & 0xFF).unwrap())
                .collect();
            let out_len = encoded_len(len);
            let scalar = encode_scalar_only(&input);

            for align in 0..4 {
                let mut padded = vec![SENTINEL; GUARD + align + out_len + GUARD];
                let slice = &mut padded[GUARD + align..GUARD + align + out_len];
                let offset = out_len - len;
                slice[offset..].copy_from_slice(&input);

                // SAFETY: Runtime check above confirmed AVX2 support.
                let (src_pos, dst_pos) = unsafe { super::encode_in_place_avx2(slice, offset, 0) };
                finish_in_place_tail(slice, src_pos, dst_pos);

                assert_eq!(
                    slice,
                    scalar.as_slice(),
                    "AVX2 vs scalar mismatch at len {len}, align {align}"
                );
                assert!(
                    padded[..GUARD + align]
                        .iter()
                        .chain(&padded[GUARD + align + out_len..])
                        .all(|&b| b == SENTINEL),
                    "AVX2 stray write at len {len}, align {align}"
                );
            }
        }

        // Patterned inputs: constant bytes, incrementing bytes, and all 64 sextets.
        let mut all_sextets = Vec::with_capacity(48);
        for s0 in (0u8..64).step_by(4) {
            all_sextets.extend_from_slice(&pack_sextets(s0, s0 + 1, s0 + 2, s0 + 3));
        }
        let all_sextets_x2 = [all_sextets.as_slice(), all_sextets.as_slice()].concat();

        let inc_bytes: Vec<u8> = (0u8..=255).chain(0u8..=255).take(264).collect();
        let patterns: &[(&str, Vec<u8>)] = &[
            ("zeros", vec![0x00; 96]),
            ("ones", vec![0xFF; 96]),
            ("0x55", vec![0x55; 96]),
            ("0xAA", vec![0xAA; 96]),
            ("incrementing", inc_bytes),
            ("all_64_sextets", all_sextets_x2),
        ];

        for (name, input) in patterns {
            let actual = encode(input);
            let scalar = encode_scalar_only(input);
            assert_eq!(
                actual.as_bytes(),
                scalar.as_slice(),
                "AVX2 vs scalar mismatch on pattern {name}"
            );
            let expected = base64::engine::general_purpose::STANDARD.encode(input);
            assert_eq!(
                actual, expected,
                "AVX2 vs reference mismatch on pattern {name}"
            );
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
