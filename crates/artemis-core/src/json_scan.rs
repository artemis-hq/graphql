//! Shared SWAR / AVX2 / NEON scanning kernels for JSON string parsing and
//! JSON string escaping.
//!
//! Both [`crate::json`] (parsing) and [`crate::value`] (serialization) stop at
//! the exact same byte set: `"` (`0x22`), `\` (`0x5C`), and ASCII control
//! characters (`< 0x20`).

/// Lookup table classifying bytes that require JSON escaping:
/// `0` = verbatim safe, `1` = `\u00XX`, otherwise the ASCII escape suffix
/// (`b'"'`, `b'\\'`, `b'n'`, etc.).
pub(crate) const JSON_ESCAPE: [u8; 256] = {
    let mut t = [0u8; 256];
    let mut i = 0usize;
    while i < 0x20 {
        t[i] = 1;
        i += 1;
    }
    t[b'"' as usize] = b'"';
    t[b'\\' as usize] = b'\\';
    t[0x08] = b'b';
    t[0x0C] = b'f';
    t[b'\n' as usize] = b'n';
    t[b'\r' as usize] = b'r';
    t[b'\t' as usize] = b't';
    t
};

/// Return `true` for bytes that end an unescaped JSON string run: `"`, `\`, or
/// any control character `< 0x20`.
#[cfg(test)]
#[inline]
const fn stops_string(b: u8) -> bool {
    b == b'"' || b == b'\\' || b < 0x20
}

/// Bitmask of lanes in an 8-byte word containing any byte `< 0x20`, `"` (`0x22`),
/// or `\` (`0x5C`).
///
/// The mask is nonzero iff some lane matches, in any byte order. Only its
/// lowest set bit locates a match exactly: subtraction borrows propagate into
/// higher lanes, which may then be flagged falsely (e.g. `#` in `"#`). To find
/// the first match in memory order, load the word with `from_le_bytes` and use
/// `trailing_zeros`.
#[inline]
const fn chunk_escape_mask(w: u64) -> u64 {
    const LO: u64 = 0x0101_0101_0101_0101;
    const HI: u64 = 0x8080_8080_8080_8080;
    let ctrl = w.wrapping_sub(LO * 0x20) & !w;
    let q = w ^ (LO * (b'"' as u64));
    let quote = q.wrapping_sub(LO) & !q;
    let bs = w ^ (LO * (b'\\' as u64));
    let backslash = bs.wrapping_sub(LO) & !bs;
    (ctrl | quote | backslash) & HI
}

/// Check whether an 8-byte native-endian word contains any byte `< 0x20`, `"`, or `\`.
#[inline]
const fn chunk_needs_json_escape(w: u64) -> bool {
    chunk_escape_mask(w) != 0
}

/// Bitmask of lanes in a 4-byte native-endian word containing any byte `< 0x20`,
/// `"`, or `\`.
#[inline]
const fn chunk4_escape_mask(w: u32) -> u32 {
    const LO: u32 = 0x0101_0101;
    const HI: u32 = 0x8080_8080;
    let ctrl = w.wrapping_sub(LO * 0x20) & !w;
    let q = w ^ (LO * (b'"' as u32));
    let quote = q.wrapping_sub(LO) & !q;
    let bs = w ^ (LO * (b'\\' as u32));
    let backslash = bs.wrapping_sub(LO) & !bs;
    (ctrl | quote | backslash) & HI
}

/// Check whether a 4-byte native-endian word contains any byte `< 0x20`, `"`, or `\`.
#[inline]
const fn chunk4_needs_json_escape(w: u32) -> bool {
    chunk4_escape_mask(w) != 0
}

/// Fast SWAR + branchless scan checking whether `bytes` contains any byte that
/// requires JSON escaping. Zero-loop fast paths cover all lengths `<= 16`.
#[allow(clippy::inline_always)]
#[inline(always)]
pub(crate) fn bytes_need_json_escape(bytes: &[u8]) -> bool {
    let len = bytes.len();
    if len <= 16 {
        if len >= 8 {
            let w0 = u64::from_ne_bytes([
                bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
            ]);
            let s = len - 8;
            let w1 = u64::from_ne_bytes([
                bytes[s],
                bytes[s + 1],
                bytes[s + 2],
                bytes[s + 3],
                bytes[s + 4],
                bytes[s + 5],
                bytes[s + 6],
                bytes[s + 7],
            ]);
            return chunk_needs_json_escape(w0) || chunk_needs_json_escape(w1);
        }
        if len >= 4 {
            let w0 = u32::from_ne_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            let s = len - 4;
            let w1 = u32::from_ne_bytes([bytes[s], bytes[s + 1], bytes[s + 2], bytes[s + 3]]);
            return chunk4_needs_json_escape(w0) || chunk4_needs_json_escape(w1);
        }
        if len == 0 {
            return false;
        }
        return (JSON_ESCAPE[usize::from(bytes[0])]
            | JSON_ESCAPE[usize::from(bytes[len >> 1])]
            | JSON_ESCAPE[usize::from(bytes[len - 1])])
            != 0;
    }
    bytes_need_json_escape_long(bytes)
}

#[cfg(target_arch = "x86_64")]
#[allow(unsafe_code)]
mod avx2 {
    use std::arch::x86_64::{
        __m256i, _mm256_cmpeq_epi8, _mm256_loadu_si256, _mm256_min_epu8, _mm256_movemask_epi8,
        _mm256_or_si256, _mm256_set1_epi8,
    };

    /// Bytes per AVX2 vector.
    pub(super) const WIDTH: usize = size_of::<__m256i>();

    /// Compute a 32-bit mask whose bit `i` is `1` iff `chunk[i]` requires JSON
    /// escaping (`< 0x20`, `b'"'`, or `b'\\'`).
    #[inline]
    #[target_feature(enable = "avx2")]
    fn escape_mask_chunk(chunk: &[u8; 32]) -> u32 {
        // SAFETY: `chunk` is a `&[u8; 32]`, so 32 readable bytes start at
        // `chunk.as_ptr()`, and `_mm256_loadu_si256` permits unaligned loads.
        #[allow(clippy::cast_ptr_alignment)]
        let v: __m256i = unsafe { _mm256_loadu_si256(chunk.as_ptr().cast()) };
        let max_ctrl = _mm256_set1_epi8(0x1F);
        let quote = _mm256_set1_epi8(b'"'.cast_signed());
        let backslash = _mm256_set1_epi8(b'\\'.cast_signed());

        // Unsigned `v <= 0x1F` holds iff `min_epu8(v, 0x1F) == v`.
        let is_ctrl = _mm256_cmpeq_epi8(_mm256_min_epu8(v, max_ctrl), v);
        let is_quote = _mm256_cmpeq_epi8(v, quote);
        let is_bs = _mm256_cmpeq_epi8(v, backslash);
        let needs = _mm256_or_si256(is_ctrl, _mm256_or_si256(is_quote, is_bs));
        _mm256_movemask_epi8(needs).cast_unsigned()
    }

    /// Whether `bytes` contains any byte requiring JSON escaping, 32 bytes at a
    /// time with an overlapping tail load.
    ///
    /// # Safety
    ///
    /// The CPU must support AVX2.
    #[target_feature(enable = "avx2")]
    unsafe fn bytes_need_json_escape_avx2(bytes: &[u8]) -> bool {
        debug_assert!(bytes.len() >= WIDTH);
        let (chunks, remainder) = bytes.as_chunks::<32>();
        for chunk in chunks {
            if escape_mask_chunk(chunk) != 0 {
                return true;
            }
        }
        if remainder.is_empty() {
            return false;
        }
        match bytes.last_chunk::<32>() {
            Some(tail) => escape_mask_chunk(tail) != 0,
            None => super::bytes_need_json_escape_swar(bytes),
        }
    }

    /// Length of the leading prefix of `bytes` requiring no JSON escaping, 32
    /// bytes at a time with an overlapping tail load.
    ///
    /// # Safety
    ///
    /// The CPU must support AVX2.
    #[target_feature(enable = "avx2")]
    unsafe fn scan_unescaped_prefix_avx2(bytes: &[u8]) -> usize {
        debug_assert!(bytes.len() >= WIDTH);
        let (chunks, remainder) = bytes.as_chunks::<32>();
        for (idx, chunk) in chunks.iter().enumerate() {
            let mask = escape_mask_chunk(chunk);
            if mask != 0 {
                return idx * WIDTH + (mask.trailing_zeros() as usize);
            }
        }
        if remainder.is_empty() {
            return bytes.len();
        }
        let Some(tail) = bytes.last_chunk::<32>() else {
            return super::scan_unescaped_prefix_swar(bytes);
        };
        let mask = escape_mask_chunk(tail);
        if mask != 0 {
            return (bytes.len() - WIDTH) + (mask.trailing_zeros() as usize);
        }
        bytes.len()
    }

    #[inline]
    pub(super) fn bytes_need_json_escape(bytes: &[u8]) -> bool {
        debug_assert!(bytes.len() >= WIDTH);
        #[cfg(target_feature = "avx2")]
        {
            // SAFETY: `avx2` is enabled at compile time.
            unsafe { bytes_need_json_escape_avx2(bytes) }
        }
        #[cfg(not(target_feature = "avx2"))]
        {
            if std::arch::is_x86_feature_detected!("avx2") {
                // SAFETY: AVX2 support was verified at runtime.
                unsafe { bytes_need_json_escape_avx2(bytes) }
            } else {
                super::bytes_need_json_escape_swar(bytes)
            }
        }
    }

    #[inline]
    pub(super) fn scan_unescaped_prefix(bytes: &[u8]) -> usize {
        debug_assert!(bytes.len() >= WIDTH);
        #[cfg(target_feature = "avx2")]
        {
            // SAFETY: `avx2` is enabled at compile time.
            unsafe { scan_unescaped_prefix_avx2(bytes) }
        }
        #[cfg(not(target_feature = "avx2"))]
        {
            if std::arch::is_x86_feature_detected!("avx2") {
                // SAFETY: AVX2 support was verified at runtime.
                unsafe { scan_unescaped_prefix_avx2(bytes) }
            } else {
                super::scan_unescaped_prefix_swar(bytes)
            }
        }
    }

    #[cfg(test)]
    pub(super) fn test_kernels(bytes: &[u8]) -> Option<(bool, usize)> {
        if bytes.len() >= WIDTH && std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: AVX2 support was verified above.
            Some(unsafe {
                (
                    bytes_need_json_escape_avx2(bytes),
                    scan_unescaped_prefix_avx2(bytes),
                )
            })
        } else {
            None
        }
    }
}

#[cfg(all(
    target_arch = "aarch64",
    target_endian = "little",
    target_feature = "neon"
))]
#[allow(unsafe_code)]
mod neon {
    use std::arch::aarch64::{
        vceqq_u8, vcleq_u8, vdupq_n_u8, vget_lane_u64, vld1q_u8, vmaxvq_u8, vorrq_u8,
        vreinterpret_u64_u8, vreinterpretq_u16_u8, vshrn_n_u16,
    };

    /// Bytes per NEON vector.
    pub(super) const WIDTH: usize = 16;

    #[inline]
    unsafe fn escape_mask_chunk(chunk: &[u8; 16]) -> u64 {
        // SAFETY: NEON is baseline on `aarch64` and `chunk` has 16 readable bytes.
        unsafe {
            let v = vld1q_u8(chunk.as_ptr());
            let max_ctrl = vdupq_n_u8(0x1F);
            let quote = vdupq_n_u8(b'"');
            let backslash = vdupq_n_u8(b'\\');
            let needs = vorrq_u8(
                vcleq_u8(v, max_ctrl),
                vorrq_u8(vceqq_u8(v, quote), vceqq_u8(v, backslash)),
            );
            if vmaxvq_u8(needs) == 0 {
                return 0;
            }
            let narrow = vshrn_n_u16(vreinterpretq_u16_u8(needs), 4);
            vget_lane_u64(vreinterpret_u64_u8(narrow), 0)
        }
    }

    #[inline]
    pub(super) fn bytes_need_json_escape(bytes: &[u8]) -> bool {
        debug_assert!(bytes.len() >= WIDTH);
        let (chunks, remainder) = bytes.as_chunks::<16>();
        // SAFETY: NEON is mandatory on `aarch64`.
        unsafe {
            for chunk in chunks {
                if escape_mask_chunk(chunk) != 0 {
                    return true;
                }
            }
            if remainder.is_empty() {
                return false;
            }
            match bytes.last_chunk::<16>() {
                Some(tail) => escape_mask_chunk(tail) != 0,
                None => super::bytes_need_json_escape_swar(bytes),
            }
        }
    }

    #[inline]
    pub(super) fn scan_unescaped_prefix(bytes: &[u8]) -> usize {
        debug_assert!(bytes.len() >= WIDTH);
        let (chunks, remainder) = bytes.as_chunks::<16>();
        // SAFETY: NEON is mandatory on `aarch64`.
        unsafe {
            for (idx, chunk) in chunks.iter().enumerate() {
                let mask = escape_mask_chunk(chunk);
                if mask != 0 {
                    return idx * WIDTH + (mask.trailing_zeros() as usize >> 2);
                }
            }
            if remainder.is_empty() {
                return bytes.len();
            }
            let Some(tail) = bytes.last_chunk::<16>() else {
                return super::scan_unescaped_prefix_swar(bytes);
            };
            let mask = escape_mask_chunk(tail);
            if mask != 0 {
                return (bytes.len() - WIDTH) + (mask.trailing_zeros() as usize >> 2);
            }
            bytes.len()
        }
    }
}

#[inline]
fn bytes_need_json_escape_swar(bytes: &[u8]) -> bool {
    let len = bytes.len();
    debug_assert!(len >= 8);
    let mut i = 0usize;
    while i + 8 <= len {
        let word = u64::from_ne_bytes([
            bytes[i],
            bytes[i + 1],
            bytes[i + 2],
            bytes[i + 3],
            bytes[i + 4],
            bytes[i + 5],
            bytes[i + 6],
            bytes[i + 7],
        ]);
        if chunk_needs_json_escape(word) {
            return true;
        }
        i += 8;
    }
    if i < len {
        let s = len - 8;
        let tail = u64::from_ne_bytes([
            bytes[s],
            bytes[s + 1],
            bytes[s + 2],
            bytes[s + 3],
            bytes[s + 4],
            bytes[s + 5],
            bytes[s + 6],
            bytes[s + 7],
        ]);
        return chunk_needs_json_escape(tail);
    }
    false
}

#[cold]
#[inline(never)]
fn bytes_need_json_escape_long(bytes: &[u8]) -> bool {
    #[cfg(target_arch = "x86_64")]
    if bytes.len() >= avx2::WIDTH {
        return avx2::bytes_need_json_escape(bytes);
    }
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    if bytes.len() >= neon::WIDTH {
        return neon::bytes_need_json_escape(bytes);
    }
    bytes_need_json_escape_swar(bytes)
}

/// Return the length of the leading prefix of `bytes` requiring no JSON
/// escaping using portable 8-byte SWAR + byte tail scanning.
#[inline]
fn scan_unescaped_prefix_swar(bytes: &[u8]) -> usize {
    let (chunks, remainder) = bytes.as_chunks::<8>();
    for (idx, &chunk) in chunks.iter().enumerate() {
        let mask = chunk_escape_mask(u64::from_le_bytes(chunk));
        if mask != 0 {
            return idx * 8 + ((mask.trailing_zeros() as usize) >> 3);
        }
    }
    let base = chunks.len() * 8;
    for (j, &b) in remainder.iter().enumerate() {
        if JSON_ESCAPE[usize::from(b)] != 0 {
            return base + j;
        }
    }
    bytes.len()
}

/// Return the length of the leading prefix of `bytes` requiring no JSON
/// escaping, dispatching to AVX2 (`x86_64`) or NEON (`aarch64`) when available.
#[inline]
pub(crate) fn scan_unescaped_prefix(bytes: &[u8]) -> usize {
    #[cfg(target_arch = "x86_64")]
    if bytes.len() >= avx2::WIDTH {
        return avx2::scan_unescaped_prefix(bytes);
    }
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    if bytes.len() >= neon::WIDTH {
        return neon::scan_unescaped_prefix(bytes);
    }
    scan_unescaped_prefix_swar(bytes)
}

/// Return the index of the first byte at or after `i` that ends a run of plain
/// JSON string content (`"`, `\`, or a control character), or `bytes.len()` (or `i` if
/// `i > bytes.len()`).
#[inline]
pub(crate) fn scan_string(bytes: &[u8], i: usize) -> usize {
    let Some(tail) = bytes.get(i..) else {
        return i;
    };
    // Probe 16 bytes inline before calling the AVX2 kernel on x86_64: `bytes`
    // is the rest of the JSON document, not of the string, so most keys and
    // values end within the probe without paying for an out-of-line call.
    #[cfg(target_arch = "x86_64")]
    {
        const PROBE: usize = 16;
        if tail.len() < PROBE + avx2::WIDTH {
            return i + scan_unescaped_prefix_swar(tail);
        }
        let head = scan_unescaped_prefix_swar(&tail[..PROBE]);
        if head < PROBE {
            i + head
        } else {
            i + PROBE + avx2::scan_unescaped_prefix(&tail[PROBE..])
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        i + scan_unescaped_prefix(tail)
    }
}

/// Single-pass SWAR check + copy for `bytes` into `dst` (which must have the
/// exact same length). Returns `true` if `bytes` needed no JSON escaping and
/// was copied into `dst`; returns `false` if any byte requires escaping.
///
/// For short strings (`<= 16` bytes — nearly all GraphQL keys, IDs, enums, and
/// short strings), loads each 4- or 8-byte word once for both the escape check
/// and the copy, avoiding duplicate loads, duplicate length branches, and libc
/// `memcpy` calls.
#[allow(clippy::inline_always)]
#[inline(always)]
pub(crate) fn try_copy_unescaped(dst: &mut [u8], bytes: &[u8]) -> bool {
    let len = bytes.len();
    debug_assert_eq!(dst.len(), len);
    if len <= 16 {
        if let (Some(&b0), Some(&b1)) = (bytes.first_chunk::<8>(), bytes.last_chunk::<8>()) {
            if (chunk_escape_mask(u64::from_ne_bytes(b0))
                | chunk_escape_mask(u64::from_ne_bytes(b1)))
                != 0
            {
                return false;
            }
            if let Some(d0) = dst.first_chunk_mut::<8>() {
                *d0 = b0;
            }
            if let Some(d1) = dst.last_chunk_mut::<8>() {
                *d1 = b1;
            }
            return true;
        }
        if let (Some(&b0), Some(&b1)) = (bytes.first_chunk::<4>(), bytes.last_chunk::<4>()) {
            if (chunk4_escape_mask(u32::from_ne_bytes(b0))
                | chunk4_escape_mask(u32::from_ne_bytes(b1)))
                != 0
            {
                return false;
            }
            if let Some(d0) = dst.first_chunk_mut::<4>() {
                *d0 = b0;
            }
            if let Some(d1) = dst.last_chunk_mut::<4>() {
                *d1 = b1;
            }
            return true;
        }
        if len == 0 {
            return true;
        }
        let b0 = bytes[0];
        let bm = bytes[len >> 1];
        let bl = bytes[len - 1];
        if (JSON_ESCAPE[usize::from(b0)]
            | JSON_ESCAPE[usize::from(bm)]
            | JSON_ESCAPE[usize::from(bl)])
            != 0
        {
            return false;
        }
        dst[0] = b0;
        dst[len >> 1] = bm;
        dst[len - 1] = bl;
        return true;
    }
    if bytes_need_json_escape_long(bytes) {
        return false;
    }
    dst.copy_from_slice(bytes);
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Start offsets for [`scan_string`] around the chunk widths.
    const SCAN_OFFSETS: [usize; 6] = [0, 1, 7, 15, 31, 32];

    /// Boundary lengths spanning every SWAR (`4`, `8`), NEON (`16`), and
    /// AVX2 (`32`, `PROBE + 32 = 48`) chunk & tail transition.
    fn boundary_lengths() -> Vec<usize> {
        let mut lens: Vec<usize> = (0..=40).collect();
        lens.extend(47..=49);
        lens.extend(63..=65);
        lens.extend(95..=97);
        lens.extend(127..=129);
        lens
    }

    /// Every kernel must stop at `at`, the first stop byte of `bytes`.
    fn assert_first_stop(bytes: &[u8], at: usize, dst: &mut [u8]) {
        assert!(bytes_need_json_escape(bytes), "{bytes:x?}");
        assert_eq!(scan_unescaped_prefix(bytes), at, "{bytes:x?}");
        assert_eq!(scan_unescaped_prefix_swar(bytes), at, "{bytes:x?}");
        if bytes.len() >= 8 {
            assert!(bytes_need_json_escape_swar(bytes), "{bytes:x?}");
        }
        assert!(!try_copy_unescaped(dst, bytes), "{bytes:x?}");
        for from in SCAN_OFFSETS {
            if from <= at {
                assert_eq!(scan_string(bytes, from), at, "from {from}: {bytes:x?}");
            }
        }
        #[cfg(target_arch = "x86_64")]
        if let Some(found) = avx2::test_kernels(bytes) {
            assert_eq!(found, (true, at), "{bytes:x?}");
        }
    }

    #[test]
    fn json_scan_table_and_boundary_lengths_exhaustive_bytes_and_alignments() {
        // Verify table classification for every byte 0x00..=0xFF.
        for byte in 0u8..=255 {
            let expected = byte < 0x20 || byte == b'"' || byte == b'\\';
            assert_eq!(stops_string(byte), expected, "stops_string({byte:#04x})");
            assert_eq!(
                JSON_ESCAPE[usize::from(byte)] != 0,
                expected,
                "JSON_ESCAPE[{byte:#04x}]"
            );
        }

        let lens = boundary_lengths();
        let max_len = *lens.iter().max().unwrap();
        let mut src = vec![0u8; max_len];
        let mut dst = vec![0u8; max_len];

        // 1. Every non-stop byte across every boundary length & alignment offset.
        for byte in 0u8..=255 {
            if stops_string(byte) {
                continue;
            }
            src.fill(byte);
            for &len in &lens {
                let slice = &src[..len];
                assert!(!bytes_need_json_escape(slice));
                assert_eq!(scan_unescaped_prefix(slice), len);
                assert_eq!(scan_unescaped_prefix_swar(slice), len);
                dst[..len].fill(byte ^ 0xFF);
                assert!(try_copy_unescaped(&mut dst[..len], slice));
                assert_eq!(&dst[..len], slice);
                for from in SCAN_OFFSETS {
                    if from <= len {
                        assert_eq!(scan_string(slice, from), len);
                    }
                }
            }
        }

        // 2. Mixed filler (ASCII + 0x7F + 0x80 + 0xFF) with every stop byte at
        //    every position 0..len across all boundary lengths: alone, so a
        //    kernel that skips a lane is caught, and with a trailing `"`, so
        //    the earliest stop must win across chunk boundaries.
        let all_stops: Vec<u8> = (0x00..=0x1F).chain(*b"\"\\").collect();
        let pattern = [b'a', 0x7F, 0x80, 0xFF];
        for (idx, slot) in src.iter_mut().enumerate() {
            *slot = pattern[idx % pattern.len()];
        }
        for &len in &lens {
            assert!(!bytes_need_json_escape(&src[..len]));
            assert_eq!(scan_unescaped_prefix(&src[..len]), len);
            for at in 0..len {
                let filler = src[at];
                for &stop in &all_stops {
                    src[at] = stop;
                    assert_first_stop(&src[..len], at, &mut dst[..len]);
                    if at + 1 < len {
                        let last = std::mem::replace(&mut src[len - 1], b'"');
                        assert_first_stop(&src[..len], at, &mut dst[..len]);
                        src[len - 1] = last;
                    }
                }
                src[at] = filler;
            }
        }
    }

    #[test]
    fn scan_string_past_the_end_stays_put() {
        for len in [0, 1, 31, 32, 64] {
            for past in [1, 8, 32, 100] {
                assert_eq!(scan_string(&vec![b'"'; len], len + past), len + past);
            }
        }
    }
}
