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
fn encode_chunks_scalar(src: &[u8], dst: &mut [u8]) {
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

/// Bytes of `src` one AVX2 iteration reads: 24 are encoded, and the second
/// 16-byte load (at offset 12) reads 4 more.
#[cfg(target_arch = "x86_64")]
const AVX2_READ_LEN: usize = 28;

/// AVX2 base64 encoder (Wojciech Muła / Klomp algorithm): processes 24 input
/// bytes into 32 ASCII output bytes per iteration, then delegates any `< 28`
/// byte tail to [`encode_chunks_scalar`].
///
/// # Safety
///
/// The CPU must support AVX2. Slice lengths are not part of the contract: every
/// load and store is bounds-checked against `src.len()` and `dst.len()`.
#[cfg(target_arch = "x86_64")]
#[allow(unsafe_code, clippy::cast_ptr_alignment)]
#[target_feature(enable = "avx2")]
unsafe fn encode_chunks_avx2(src: &[u8], dst: &mut [u8]) {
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

    let mut src_pos = 0usize;
    let mut dst_pos = 0usize;

    // Two 16-byte loads at `src_pos` and `src_pos + 12` read `[src_pos..src_pos + 28]`,
    // placing bytes `[0..12]` in lane 0 and bytes `[12..24]` in lane 1 with no
    // out-of-bounds reads before `src` or past `src.len()`.
    while src_pos + AVX2_READ_LEN <= src.len() && dst_pos + 32 <= dst.len() {
        // SAFETY: `src_pos + AVX2_READ_LEN <= src.len()`, so both 16-byte unaligned loads
        // `[src_pos..src_pos + 16]` and `[src_pos + 12..src_pos + 28]` are in bounds.
        let (lo, hi) = unsafe {
            let p = src.as_ptr().add(src_pos);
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

        // SAFETY: `dst_pos + 32 <= dst.len()`, so this 32-byte unaligned store is in bounds.
        unsafe {
            _mm256_storeu_si256(dst.as_mut_ptr().add(dst_pos).cast::<__m256i>(), ascii);
        }

        src_pos += 24;
        dst_pos += 32;
    }

    encode_chunks_scalar(&src[src_pos..], &mut dst[dst_pos..]);
}

/// Encode every full 3-byte group of `src` that fits in `dst`, using AVX2 when
/// the CPU supports it.
#[inline]
fn encode_chunks(src: &[u8], dst: &mut [u8]) {
    // The detection macro folds to `true` when AVX2 is enabled at compile time,
    // so such builds carry no runtime dispatch.
    #[cfg(target_arch = "x86_64")]
    if src.len() >= AVX2_READ_LEN && std::arch::is_x86_feature_detected!("avx2") {
        #[allow(unsafe_code)]
        // SAFETY: Feature detection above confirmed AVX2 support.
        unsafe {
            encode_chunks_avx2(src, dst);
        }
        return;
    }

    encode_chunks_scalar(src, dst);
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
    use super::{
        ALPHABET, decode, encode_chunks, encode_chunks_scalar, encode_in_place, encoded_len,
    };
    use base64::Engine as _;

    fn encode(input: &[u8]) -> String {
        let mut buf = vec![0u8; encoded_len(input.len())];
        buf[..input.len()].copy_from_slice(input);
        encode_in_place(buf, input.len())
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
    fn in_place_and_chunks_match_reference_across_lengths() {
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

            let full_bytes = (len / 3) * 3;
            let chunk_out_len = (len / 3) * 4;
            let mut chunk_out = vec![0u8; chunk_out_len];
            encode_chunks(&input, &mut chunk_out);
            let expected_chunks =
                base64::engine::general_purpose::STANDARD.encode(&input[..full_bytes]);
            assert_eq!(
                chunk_out.as_slice(),
                expected_chunks.as_bytes(),
                "encode_chunks mismatch at length {len}"
            );

            let mut scalar_out = vec![0u8; chunk_out_len];
            encode_chunks_scalar(&input, &mut scalar_out);
            assert_eq!(
                chunk_out, scalar_out,
                "encode_chunks vs scalar mismatch at length {len}"
            );

            input.push(u8::try_from(len.wrapping_mul(37).wrapping_add(13) & 0xFF).unwrap());
        }
    }

    #[test]
    fn all_64_sextets_in_every_avx2_lane_position() {
        // 12 groups of 3 bytes = 36 input bytes (>= 28 so `encode_chunks` enters
        // the AVX2 path on x86_64) -> 48 output bytes; positions 0..32 cover all
        // 4 sextet lanes across all 8 groups of a 256-bit vector iteration.
        const GROUPS: usize = 12;
        const AVX2_POSITIONS: usize = 32;

        for bg in [0u8, 63u8] {
            for pos in 0..AVX2_POSITIONS {
                for val in 0u8..64 {
                    let mut sextets = [bg; GROUPS * 4];
                    sextets[pos] = val;

                    let mut src = [0u8; GROUPS * 3];
                    let (src_groups, _) = src.as_chunks_mut::<3>();
                    let (sextet_groups, _) = sextets.as_chunks::<4>();
                    for (group, &[s0, s1, s2, s3]) in src_groups.iter_mut().zip(sextet_groups) {
                        *group = pack_sextets(s0, s1, s2, s3);
                    }

                    let mut dst = [0u8; GROUPS * 4];
                    encode_chunks(&src, &mut dst);
                    let expected = base64::engine::general_purpose::STANDARD.encode(src);
                    assert_eq!(
                        dst.as_slice(),
                        expected.as_bytes(),
                        "sextet {val} at pos {pos} (bg={bg}) mismatch"
                    );
                    assert_eq!(
                        dst[pos],
                        ALPHABET[usize::from(val)],
                        "wrong character for sextet {val} at pos {pos}"
                    );
                }
            }
        }
    }

    #[test]
    fn encode_chunks_writes_only_full_groups_that_fit() {
        const UNTOUCHED: u8 = 0;
        const GUARD: usize = 40;

        let input: Vec<u8> = (0u8..=255).map(|i| i.wrapping_mul(37)).collect();
        // Offsets make the source and destination pointers misaligned.
        for offset in 0..4 {
            for src_len in 0..=90 {
                let src = &input[offset..offset + src_len];
                for dst_len in 0..=130 {
                    let mut buf = vec![UNTOUCHED; offset + dst_len + GUARD];
                    encode_chunks(src, &mut buf[offset..offset + dst_len]);

                    let groups = (src_len / 3).min(dst_len / 4);
                    let end = offset + groups * 4;
                    let expected =
                        base64::engine::general_purpose::STANDARD.encode(&src[..groups * 3]);
                    assert_eq!(
                        &buf[offset..end],
                        expected.as_bytes(),
                        "src_len {src_len}, dst_len {dst_len}, offset {offset}"
                    );
                    assert!(
                        buf[..offset]
                            .iter()
                            .chain(&buf[end..])
                            .all(|&b| b == UNTOUCHED),
                        "stray write: src_len {src_len}, dst_len {dst_len}, offset {offset}"
                    );
                }
            }
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[allow(unsafe_code)]
    #[test]
    fn avx2_matches_scalar_directly() {
        if !std::arch::is_x86_feature_detected!("avx2") {
            eprintln!("skipping avx2_matches_scalar_directly: AVX2 not available on this host");
            return;
        }

        for len in 0_usize..=512 {
            let input: Vec<u8> = (0..len)
                .map(|i| u8::try_from(i.wrapping_mul(37).wrapping_add(13) & 0xFF).unwrap())
                .collect();
            let out_len = (len / 3) * 4;
            let mut avx2_out = vec![0u8; out_len];
            let mut scalar_out = vec![0u8; out_len];

            // SAFETY: Runtime check above confirmed AVX2 support.
            unsafe {
                super::encode_chunks_avx2(&input, &mut avx2_out);
            }
            encode_chunks_scalar(&input, &mut scalar_out);
            assert_eq!(avx2_out, scalar_out, "AVX2 vs scalar mismatch at len {len}");
        }

        // Patterned inputs: constant bytes, incrementing bytes, and all 64 sextets.
        let mut all_sextets = Vec::with_capacity(48);
        for s0 in (0u8..64).step_by(4) {
            all_sextets.extend_from_slice(&pack_sextets(s0, s0 + 1, s0 + 2, s0 + 3));
        }
        // Repeat so all 64 sextets also span multiple AVX2 iterations.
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
            let out_len = (input.len() / 3) * 4;
            let mut avx2_out = vec![0u8; out_len];
            let mut scalar_out = vec![0u8; out_len];

            // SAFETY: Runtime check above confirmed AVX2 support.
            unsafe {
                super::encode_chunks_avx2(input, &mut avx2_out);
            }
            encode_chunks_scalar(input, &mut scalar_out);
            assert_eq!(
                avx2_out, scalar_out,
                "AVX2 vs scalar mismatch on pattern {name}"
            );
            let expected = base64::engine::general_purpose::STANDARD.encode(input);
            assert_eq!(
                avx2_out.as_slice(),
                expected.as_bytes(),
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
