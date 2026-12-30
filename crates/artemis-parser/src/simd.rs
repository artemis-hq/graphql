//! Byte-scanning hot loops with runtime-dispatched (and compile-time-bypassed)
//! AVX2 acceleration on `x86_64` and compile-time 16-byte NEON acceleration on
//! `aarch64`, falling back cleanly to 8-byte SWAR loops for short scans, chunk
//! tails, and non-SIMD CPUs.

// =============================================================================
// 8-byte SWAR Bitmask Helpers
// =============================================================================

const LO7: u64 = 0x7F7F_7F7F_7F7F_7F7F;
const HI: u64 = 0x8080_8080_8080_8080;

/// Return a bitmask with bit 7 set in each byte lane that is NOT a plain
/// printable ASCII string byte (`0x20..=0x7F` excluding `"` and `\`).
#[inline]
pub(crate) const fn unsafe_ascii_string_mask(w: u64) -> u64 {
    let m = w & LO7;
    let is_ctrl = !(m + 0x6060_6060_6060_6060);
    let is_quote = !((m ^ 0x2222_2222_2222_2222) + LO7);
    let is_bs = !((m ^ 0x5C5C_5C5C_5C5C_5C5C) + LO7);
    (is_ctrl | is_quote | is_bs | w) & HI
}

/// Return a bitmask with bit 7 set in each byte lane that is `'"'` or `'\\'`.
#[inline]
pub(crate) const fn quote_or_backslash_mask(w: u64) -> u64 {
    let m = w & LO7;
    let is_quote = !((m ^ 0x2222_2222_2222_2222) + LO7);
    let is_bs = !((m ^ 0x5C5C_5C5C_5C5C_5C5C) + LO7);
    (is_quote | is_bs) & !w & HI
}

/// Return a bitmask with bit 7 set in each byte lane that is `'\n'` or `'\r'`.
#[inline]
pub(crate) const fn lf_or_cr_mask(w: u64) -> u64 {
    let m = w & LO7;
    let is_lf = !((m ^ 0x0A0A_0A0A_0A0A_0A0A) + LO7);
    let is_cr = !((m ^ 0x0D0D_0D0D_0D0D_0D0D) + LO7);
    (is_lf | is_cr) & !w & HI
}

/// Return a bitmask with bit 7 set in each byte lane that is `'\n'`, `'\r'`, or `'\\'`.
#[inline]
pub(crate) const fn block_special_mask(w: u64) -> u64 {
    let m = w & LO7;
    let is_lf = !((m ^ 0x0A0A_0A0A_0A0A_0A0A) + LO7);
    let is_cr = !((m ^ 0x0D0D_0D0D_0D0D_0D0D) + LO7);
    let is_bs = !((m ^ 0x5C5C_5C5C_5C5C_5C5C) + LO7);
    (is_lf | is_cr | is_bs) & !w & HI
}

/// Return a bitmask with bit 7 set in each byte lane that is `'"'`.
#[inline]
pub(crate) const fn quote_mask(w: u64) -> u64 {
    let m = w & LO7;
    !((m ^ 0x2222_2222_2222_2222) + LO7) & !w & HI
}

/// Return a bitmask with bit 7 set in each byte lane that is `< 0x20` or `'"'`.
/// Non-ASCII UTF-8 bytes (`>= 0x80`) have bit 7 clear (always safe in block strings).
#[inline]
pub(crate) const fn block_print_special_mask(w: u64) -> u64 {
    let m = w & LO7;
    let is_ctrl = !(m + 0x6060_6060_6060_6060);
    let is_quote = !((m ^ 0x2222_2222_2222_2222) + LO7);
    (is_ctrl | is_quote) & !w & HI
}

/// Return a bitmask with bit 7 set in each byte lane that is `'\n'`.
#[inline]
pub(crate) const fn lf_mask(w: u64) -> u64 {
    let m = w & LO7;
    !((m ^ 0x0A0A_0A0A_0A0A_0A0A) + LO7) & !w & HI
}

/// Return a bitmask with bit 7 set in each byte lane that is NOT a plain
/// printable ASCII byte safe inside `"..."` (`0x20..=0x7E` excluding `"` and `\`).
#[inline]
pub(crate) const fn quoted_unsafe_ascii_mask(w: u64) -> u64 {
    let m = w & LO7;
    let is_ctrl = !(m + 0x6060_6060_6060_6060);
    let is_del = m + 0x0101_0101_0101_0101;
    let is_quote = !((m ^ 0x2222_2222_2222_2222) + LO7);
    let is_bs = !((m ^ 0x5C5C_5C5C_5C5C_5C5C) + LO7);
    (is_ctrl | is_del | is_quote | is_bs | w) & HI
}

// =============================================================================
// 8-byte SWAR Scanners (Fallback + Tail)
// =============================================================================

#[inline]
fn scan_ascii_string_safe_swar(bytes: &[u8], mut pos: usize) -> usize {
    if let Some(tail) = bytes.get(pos..) {
        let (chunks, _) = tail.as_chunks::<8>();
        for &chunk in chunks {
            let bad = unsafe_ascii_string_mask(u64::from_le_bytes(chunk));
            if bad != 0 {
                return pos + ((bad.trailing_zeros() as usize) >> 3);
            }
            pos += 8;
        }
    }
    pos
}

#[inline]
fn scan_until_quote_or_backslash_swar(bytes: &[u8], mut pos: usize) -> usize {
    if let Some(tail) = bytes.get(pos..) {
        let (chunks, _) = tail.as_chunks::<8>();
        for &chunk in chunks {
            let hit = quote_or_backslash_mask(u64::from_le_bytes(chunk));
            if hit != 0 {
                return pos + ((hit.trailing_zeros() as usize) >> 3);
            }
            pos += 8;
        }
    }
    while pos < bytes.len() {
        let b = bytes[pos];
        if b == b'"' || b == b'\\' {
            break;
        }
        pos += 1;
    }
    pos
}

#[inline]
fn scan_until_line_terminator_swar(bytes: &[u8], mut pos: usize) -> usize {
    if let Some(tail) = bytes.get(pos..) {
        let (chunks, _) = tail.as_chunks::<8>();
        for &chunk in chunks {
            let hit = lf_or_cr_mask(u64::from_le_bytes(chunk));
            if hit != 0 {
                return pos + ((hit.trailing_zeros() as usize) >> 3);
            }
            pos += 8;
        }
    }
    while pos < bytes.len() && bytes[pos] != b'\n' && bytes[pos] != b'\r' {
        pos += 1;
    }
    pos
}

#[inline]
fn scan_until_block_special_swar(bytes: &[u8], mut pos: usize) -> usize {
    if let Some(tail) = bytes.get(pos..) {
        let (chunks, _) = tail.as_chunks::<8>();
        for &chunk in chunks {
            let hit = block_special_mask(u64::from_le_bytes(chunk));
            if hit != 0 {
                return pos + ((hit.trailing_zeros() as usize) >> 3);
            }
            pos += 8;
        }
    }
    while pos < bytes.len() {
        let b = bytes[pos];
        if b == b'\n' || b == b'\r' || b == b'\\' {
            break;
        }
        pos += 1;
    }
    pos
}

#[inline]
fn scan_block_print_special_swar(bytes: &[u8], mut pos: usize) -> usize {
    if let Some(tail) = bytes.get(pos..) {
        let (chunks, _) = tail.as_chunks::<8>();
        for &chunk in chunks {
            let hit = block_print_special_mask(u64::from_le_bytes(chunk));
            if hit != 0 {
                return pos + ((hit.trailing_zeros() as usize) >> 3);
            }
            pos += 8;
        }
    }
    while pos < bytes.len() {
        let b = bytes[pos];
        if b < 0x20 || b == b'"' {
            break;
        }
        pos += 1;
    }
    pos
}

#[inline]
fn scan_until_lf_swar(bytes: &[u8], mut pos: usize) -> usize {
    if let Some(tail) = bytes.get(pos..) {
        let (chunks, _) = tail.as_chunks::<8>();
        for &chunk in chunks {
            let hit = lf_mask(u64::from_le_bytes(chunk));
            if hit != 0 {
                return pos + ((hit.trailing_zeros() as usize) >> 3);
            }
            pos += 8;
        }
    }
    while pos < bytes.len() && bytes[pos] != b'\n' {
        pos += 1;
    }
    pos
}

#[inline]
fn scan_quoted_ascii_safe_swar(bytes: &[u8], mut pos: usize) -> usize {
    if let Some(tail) = bytes.get(pos..) {
        let (chunks, _) = tail.as_chunks::<8>();
        for &chunk in chunks {
            let bad = quoted_unsafe_ascii_mask(u64::from_le_bytes(chunk));
            if bad != 0 {
                return pos + ((bad.trailing_zeros() as usize) >> 3);
            }
            pos += 8;
        }
    }
    pos
}

#[inline]
fn scan_until_quote_swar(bytes: &[u8], mut pos: usize) -> usize {
    if let Some(tail) = bytes.get(pos..) {
        let (chunks, _) = tail.as_chunks::<8>();
        for &chunk in chunks {
            let hit = quote_mask(u64::from_le_bytes(chunk));
            if hit != 0 {
                return pos + ((hit.trailing_zeros() as usize) >> 3);
            }
            pos += 8;
        }
    }
    while pos < bytes.len() && bytes[pos] != b'"' {
        pos += 1;
    }
    pos
}

// =============================================================================
// x86_64 AVX2 32-byte Scanners (all `unsafe` isolated here)
// =============================================================================

#[cfg(target_arch = "x86_64")]
#[allow(unsafe_code)]
mod avx2 {
    use std::arch::x86_64::{
        __m256i, _mm256_add_epi8, _mm256_cmpeq_epi8, _mm256_cmpgt_epi8, _mm256_loadu_si256,
        _mm256_min_epu8, _mm256_movemask_epi8, _mm256_or_si256, _mm256_set1_epi8,
    };

    use super::ScanStep;

    /// Perform an unaligned 32-byte AVX2 load from a statically sized array.
    #[target_feature(enable = "avx2")]
    #[inline]
    #[allow(clippy::cast_ptr_alignment)]
    fn load_u256(chunk: &[u8; 32]) -> __m256i {
        // SAFETY: `chunk` is `&[u8; 32]` (32 readable bytes), and
        // `_mm256_loadu_si256` (`vmovdqu`) supports arbitrary alignment.
        unsafe { _mm256_loadu_si256(chunk.as_ptr().cast::<__m256i>()) }
    }

    /// Stop on `< 0x20`, `'"'`, `'\\'`, or `>= 0x80`.
    ///
    /// In signed `i8`, `0x20..=0x7F` maps to `32..=127`, while `< 0x20` maps to
    /// `0..=31` and `>= 0x80` maps to `-128..=-1`, so `signed(0x20) > v` matches
    /// `< 0x20 || >= 0x80` in a single `vpcmpgtb`.
    #[target_feature(enable = "avx2")]
    #[inline]
    pub(super) fn scan_ascii_string_safe_impl(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<32>();
        let min_printable = _mm256_set1_epi8(0x20);
        let quote = _mm256_set1_epi8(b'"'.cast_signed());
        let backslash = _mm256_set1_epi8(b'\\'.cast_signed());
        let mut offset = pos;
        for chunk in chunks {
            let v = load_u256(chunk);
            let ctrl_or_non_ascii = _mm256_cmpgt_epi8(min_printable, v);
            let is_quote = _mm256_cmpeq_epi8(v, quote);
            let is_bs = _mm256_cmpeq_epi8(v, backslash);
            let bad = _mm256_or_si256(ctrl_or_non_ascii, _mm256_or_si256(is_quote, is_bs));
            let mask = _mm256_movemask_epi8(bad).cast_unsigned();
            if mask != 0 {
                return ScanStep::Found(offset + mask.trailing_zeros() as usize);
            }
            offset += 32;
        }
        ScanStep::Continue(offset)
    }

    /// Stop on `'"'` or `'\\'`.
    #[target_feature(enable = "avx2")]
    #[inline]
    pub(super) fn scan_until_quote_or_backslash_impl(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<32>();
        let quote = _mm256_set1_epi8(b'"'.cast_signed());
        let backslash = _mm256_set1_epi8(b'\\'.cast_signed());
        let mut offset = pos;
        for chunk in chunks {
            let v = load_u256(chunk);
            let hit = _mm256_or_si256(_mm256_cmpeq_epi8(v, quote), _mm256_cmpeq_epi8(v, backslash));
            let mask = _mm256_movemask_epi8(hit).cast_unsigned();
            if mask != 0 {
                return ScanStep::Found(offset + mask.trailing_zeros() as usize);
            }
            offset += 32;
        }
        ScanStep::Continue(offset)
    }

    /// Stop on `'\n'` or `'\r'`.
    #[target_feature(enable = "avx2")]
    #[inline]
    pub(super) fn scan_until_line_terminator_impl(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<32>();
        let lf = _mm256_set1_epi8(b'\n'.cast_signed());
        let cr = _mm256_set1_epi8(b'\r'.cast_signed());
        let mut offset = pos;
        for chunk in chunks {
            let v = load_u256(chunk);
            let hit = _mm256_or_si256(_mm256_cmpeq_epi8(v, lf), _mm256_cmpeq_epi8(v, cr));
            let mask = _mm256_movemask_epi8(hit).cast_unsigned();
            if mask != 0 {
                return ScanStep::Found(offset + mask.trailing_zeros() as usize);
            }
            offset += 32;
        }
        ScanStep::Continue(offset)
    }

    /// Stop on `'\n'`, `'\r'`, or `'\\'`.
    #[target_feature(enable = "avx2")]
    #[inline]
    pub(super) fn scan_until_block_special_impl(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<32>();
        let lf = _mm256_set1_epi8(b'\n'.cast_signed());
        let cr = _mm256_set1_epi8(b'\r'.cast_signed());
        let backslash = _mm256_set1_epi8(b'\\'.cast_signed());
        let mut offset = pos;
        for chunk in chunks {
            let v = load_u256(chunk);
            let hit = _mm256_or_si256(
                _mm256_or_si256(_mm256_cmpeq_epi8(v, lf), _mm256_cmpeq_epi8(v, cr)),
                _mm256_cmpeq_epi8(v, backslash),
            );
            let mask = _mm256_movemask_epi8(hit).cast_unsigned();
            if mask != 0 {
                return ScanStep::Found(offset + mask.trailing_zeros() as usize);
            }
            offset += 32;
        }
        ScanStep::Continue(offset)
    }

    /// Stop on `< 0x20` or `'"'`. Bytes `>= 0x80` are safe here.
    ///
    /// Uses unsigned byte minimum: `min_epu8(v, 0x1F) == v` iff `v <= 0x1F`.
    #[target_feature(enable = "avx2")]
    #[inline]
    pub(super) fn scan_block_print_special_impl(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<32>();
        let max_ctrl = _mm256_set1_epi8(0x1F);
        let quote = _mm256_set1_epi8(b'"'.cast_signed());
        let mut offset = pos;
        for chunk in chunks {
            let v = load_u256(chunk);
            let is_ctrl = _mm256_cmpeq_epi8(_mm256_min_epu8(v, max_ctrl), v);
            let is_quote = _mm256_cmpeq_epi8(v, quote);
            let hit = _mm256_or_si256(is_ctrl, is_quote);
            let mask = _mm256_movemask_epi8(hit).cast_unsigned();
            if mask != 0 {
                return ScanStep::Found(offset + mask.trailing_zeros() as usize);
            }
            offset += 32;
        }
        ScanStep::Continue(offset)
    }

    /// Stop on `'\n'`.
    #[target_feature(enable = "avx2")]
    #[inline]
    pub(super) fn scan_until_lf_impl(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<32>();
        let lf = _mm256_set1_epi8(b'\n'.cast_signed());
        let mut offset = pos;
        for chunk in chunks {
            let v = load_u256(chunk);
            let mask = _mm256_movemask_epi8(_mm256_cmpeq_epi8(v, lf)).cast_unsigned();
            if mask != 0 {
                return ScanStep::Found(offset + mask.trailing_zeros() as usize);
            }
            offset += 32;
        }
        ScanStep::Continue(offset)
    }

    /// Stop on `< 0x20`, `'"'`, `'\\'`, `0x7F` (DEL), or `>= 0x80`.
    ///
    /// Wrapping-adding `1` maps `0x20..=0x7E` to signed `33..=127` (`0x21..=0x7F`),
    /// while `0x7F` wraps to `-128`, `0x80..=0xFE` to `-127..=-1`, `0xFF` to `0`,
    /// and `0x00..=0x1F` to `1..=32`, so `signed(0x21) > (v + 1)` matches
    /// `< 0x20 || == 0x7F || >= 0x80` in one add + one `vpcmpgtb`.
    #[target_feature(enable = "avx2")]
    #[inline]
    pub(super) fn scan_quoted_ascii_safe_impl(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<32>();
        let one = _mm256_set1_epi8(1);
        let min_shifted = _mm256_set1_epi8(0x21);
        let quote = _mm256_set1_epi8(b'"'.cast_signed());
        let backslash = _mm256_set1_epi8(b'\\'.cast_signed());
        let mut offset = pos;
        for chunk in chunks {
            let v = load_u256(chunk);
            let shifted = _mm256_add_epi8(v, one);
            let ctrl_del_or_non_ascii = _mm256_cmpgt_epi8(min_shifted, shifted);
            let is_quote = _mm256_cmpeq_epi8(v, quote);
            let is_bs = _mm256_cmpeq_epi8(v, backslash);
            let bad = _mm256_or_si256(ctrl_del_or_non_ascii, _mm256_or_si256(is_quote, is_bs));
            let mask = _mm256_movemask_epi8(bad).cast_unsigned();
            if mask != 0 {
                return ScanStep::Found(offset + mask.trailing_zeros() as usize);
            }
            offset += 32;
        }
        ScanStep::Continue(offset)
    }

    /// Stop on `'"'`.
    #[target_feature(enable = "avx2")]
    #[inline]
    pub(super) fn scan_until_quote_impl(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<32>();
        let quote = _mm256_set1_epi8(b'"'.cast_signed());
        let mut offset = pos;
        for chunk in chunks {
            let v = load_u256(chunk);
            let mask = _mm256_movemask_epi8(_mm256_cmpeq_epi8(v, quote)).cast_unsigned();
            if mask != 0 {
                return ScanStep::Found(offset + mask.trailing_zeros() as usize);
            }
            offset += 32;
        }
        ScanStep::Continue(offset)
    }

    macro_rules! dispatch_avx2 {
        ($fn_name:ident, $impl_name:ident) => {
            #[inline]
            pub(super) fn $fn_name(bytes: &[u8], pos: usize) -> ScanStep {
                #[cfg(target_feature = "avx2")]
                {
                    // SAFETY: compiled with `target_feature = "avx2"` enabled globally.
                    unsafe { $impl_name(bytes, pos) }
                }
                #[cfg(not(target_feature = "avx2"))]
                {
                    if std::arch::is_x86_feature_detected!("avx2") {
                        // SAFETY: `is_x86_feature_detected!("avx2")` verified AVX2
                        // support on the running CPU.
                        unsafe { $impl_name(bytes, pos) }
                    } else {
                        ScanStep::Continue(pos)
                    }
                }
            }
        };
    }

    dispatch_avx2!(scan_ascii_string_safe, scan_ascii_string_safe_impl);
    dispatch_avx2!(
        scan_until_quote_or_backslash,
        scan_until_quote_or_backslash_impl
    );
    dispatch_avx2!(scan_until_line_terminator, scan_until_line_terminator_impl);
    dispatch_avx2!(scan_until_block_special, scan_until_block_special_impl);
    dispatch_avx2!(scan_block_print_special, scan_block_print_special_impl);
    dispatch_avx2!(scan_until_lf, scan_until_lf_impl);
    dispatch_avx2!(scan_quoted_ascii_safe, scan_quoted_ascii_safe_impl);
    dispatch_avx2!(scan_until_quote, scan_until_quote_impl);
}

// =============================================================================
// aarch64 NEON 16-byte Scanners (all `unsafe` isolated here)
// =============================================================================

#[cfg(all(
    target_arch = "aarch64",
    target_endian = "little",
    target_feature = "neon"
))]
#[allow(unsafe_code)]
mod neon {
    use std::arch::aarch64::{
        vceqq_u8, vcgeq_u8, vcltq_s8, vcltq_u8, vdupq_n_s8, vdupq_n_u8, vget_lane_u64, vld1q_u8,
        vmaxvq_u8, vorrq_u8, vreinterpret_u64_u8, vreinterpretq_s8_u8, vreinterpretq_u16_u8,
        vshrn_n_u16, vsubq_u8,
    };

    use super::ScanStep;

    /// Extract the index (`0..16`) of the first matching lane (`0xFF`) in a
    /// non-zero little-endian NEON comparison mask.
    ///
    /// Reinterpreting 16 bytes as 8 little-endian `u16` lanes and shifting
    /// right by 4 narrows each pair of byte masks into one byte whose low
    /// nibble holds the even lane (`0x0` or `0xF`) and high nibble holds the
    /// odd lane (`0x0` or `0xF`), so `trailing_zeros() >> 2` is the first
    /// matching byte index.
    macro_rules! first_match_lane {
        ($mask:expr) => {{
            let narrow = vshrn_n_u16::<4>(vreinterpretq_u16_u8($mask));
            let bits = vget_lane_u64::<0>(vreinterpret_u64_u8(narrow));
            (bits.trailing_zeros() as usize) >> 2
        }};
    }

    /// Stop on `< 0x20`, `'"'`, `'\\'`, or `>= 0x80`.
    ///
    /// In signed `i8`, `0x20..=0x7F` maps to `32..=127`, while `< 0x20` maps to
    /// `0..=31` and `>= 0x80` maps to `-128..=-1`, so `signed(v) < 0x20`
    /// matches `< 0x20 || >= 0x80` in a single `vcltq_s8`.
    #[inline]
    pub(super) fn scan_ascii_string_safe(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<16>();
        if chunks.is_empty() {
            return ScanStep::Continue(pos);
        }
        // SAFETY: `target_feature = "neon"` is enabled at compile time, and
        // every `chunk` is `&[u8; 16]` (16 readable bytes) loaded via
        // `vld1q_u8` which supports arbitrary alignment.
        unsafe {
            let min_printable = vdupq_n_s8(0x20);
            let quote = vdupq_n_u8(b'"');
            let backslash = vdupq_n_u8(b'\\');
            let mut offset = pos;
            for chunk in chunks {
                let v = vld1q_u8(chunk.as_ptr());
                let ctrl_or_non_ascii = vcltq_s8(vreinterpretq_s8_u8(v), min_printable);
                let is_quote = vceqq_u8(v, quote);
                let is_bs = vceqq_u8(v, backslash);
                let bad = vorrq_u8(ctrl_or_non_ascii, vorrq_u8(is_quote, is_bs));
                if vmaxvq_u8(bad) != 0 {
                    return ScanStep::Found(offset + first_match_lane!(bad));
                }
                offset += 16;
            }
            ScanStep::Continue(offset)
        }
    }

    /// Stop on `'"'` or `'\\'`.
    #[inline]
    pub(super) fn scan_until_quote_or_backslash(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<16>();
        if chunks.is_empty() {
            return ScanStep::Continue(pos);
        }
        // SAFETY: `target_feature = "neon"` is enabled at compile time, and
        // every `chunk` is `&[u8; 16]` loaded via `vld1q_u8`.
        unsafe {
            let quote = vdupq_n_u8(b'"');
            let backslash = vdupq_n_u8(b'\\');
            let mut offset = pos;
            for chunk in chunks {
                let v = vld1q_u8(chunk.as_ptr());
                let hit = vorrq_u8(vceqq_u8(v, quote), vceqq_u8(v, backslash));
                if vmaxvq_u8(hit) != 0 {
                    return ScanStep::Found(offset + first_match_lane!(hit));
                }
                offset += 16;
            }
            ScanStep::Continue(offset)
        }
    }

    /// Stop on `'\n'` or `'\r'`.
    #[inline]
    pub(super) fn scan_until_line_terminator(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<16>();
        if chunks.is_empty() {
            return ScanStep::Continue(pos);
        }
        // SAFETY: `target_feature = "neon"` is enabled at compile time, and
        // every `chunk` is `&[u8; 16]` loaded via `vld1q_u8`.
        unsafe {
            let lf = vdupq_n_u8(b'\n');
            let cr = vdupq_n_u8(b'\r');
            let mut offset = pos;
            for chunk in chunks {
                let v = vld1q_u8(chunk.as_ptr());
                let hit = vorrq_u8(vceqq_u8(v, lf), vceqq_u8(v, cr));
                if vmaxvq_u8(hit) != 0 {
                    return ScanStep::Found(offset + first_match_lane!(hit));
                }
                offset += 16;
            }
            ScanStep::Continue(offset)
        }
    }

    /// Stop on `'\n'`, `'\r'`, or `'\\'`.
    #[inline]
    pub(super) fn scan_until_block_special(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<16>();
        if chunks.is_empty() {
            return ScanStep::Continue(pos);
        }
        // SAFETY: `target_feature = "neon"` is enabled at compile time, and
        // every `chunk` is `&[u8; 16]` loaded via `vld1q_u8`.
        unsafe {
            let lf = vdupq_n_u8(b'\n');
            let cr = vdupq_n_u8(b'\r');
            let backslash = vdupq_n_u8(b'\\');
            let mut offset = pos;
            for chunk in chunks {
                let v = vld1q_u8(chunk.as_ptr());
                let hit = vorrq_u8(
                    vorrq_u8(vceqq_u8(v, lf), vceqq_u8(v, cr)),
                    vceqq_u8(v, backslash),
                );
                if vmaxvq_u8(hit) != 0 {
                    return ScanStep::Found(offset + first_match_lane!(hit));
                }
                offset += 16;
            }
            ScanStep::Continue(offset)
        }
    }

    /// Stop on `< 0x20` or `'"'`. Bytes `>= 0x80` are safe here.
    #[inline]
    pub(super) fn scan_block_print_special(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<16>();
        if chunks.is_empty() {
            return ScanStep::Continue(pos);
        }
        // SAFETY: `target_feature = "neon"` is enabled at compile time, and
        // every `chunk` is `&[u8; 16]` loaded via `vld1q_u8`.
        unsafe {
            let min_printable = vdupq_n_u8(0x20);
            let quote = vdupq_n_u8(b'"');
            let mut offset = pos;
            for chunk in chunks {
                let v = vld1q_u8(chunk.as_ptr());
                let hit = vorrq_u8(vcltq_u8(v, min_printable), vceqq_u8(v, quote));
                if vmaxvq_u8(hit) != 0 {
                    return ScanStep::Found(offset + first_match_lane!(hit));
                }
                offset += 16;
            }
            ScanStep::Continue(offset)
        }
    }

    /// Stop on `'\n'`.
    #[inline]
    pub(super) fn scan_until_lf(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<16>();
        if chunks.is_empty() {
            return ScanStep::Continue(pos);
        }
        // SAFETY: `target_feature = "neon"` is enabled at compile time, and
        // every `chunk` is `&[u8; 16]` loaded via `vld1q_u8`.
        unsafe {
            let lf = vdupq_n_u8(b'\n');
            let mut offset = pos;
            for chunk in chunks {
                let v = vld1q_u8(chunk.as_ptr());
                let hit = vceqq_u8(v, lf);
                if vmaxvq_u8(hit) != 0 {
                    return ScanStep::Found(offset + first_match_lane!(hit));
                }
                offset += 16;
            }
            ScanStep::Continue(offset)
        }
    }

    /// Stop on `< 0x20`, `'"'`, `'\\'`, `0x7F` (DEL), or `>= 0x80`.
    ///
    /// Wrapping-subtracting `0x20` maps `0x20..=0x7E` to `0x00..=0x5E`, while
    /// `0x7F` maps to `0x5F`, `0x80..=0xFF` to `0x60..=0xDF`, and
    /// `0x00..=0x1F` to `0xE0..=0xFF`, so unsigned `(v - 0x20) >= 0x5F`
    /// matches `< 0x20 || == 0x7F || >= 0x80` in one sub + one `vcgeq_u8`.
    #[inline]
    pub(super) fn scan_quoted_ascii_safe(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<16>();
        if chunks.is_empty() {
            return ScanStep::Continue(pos);
        }
        // SAFETY: `target_feature = "neon"` is enabled at compile time, and
        // every `chunk` is `&[u8; 16]` loaded via `vld1q_u8`.
        unsafe {
            let min_printable = vdupq_n_u8(0x20);
            let range_len = vdupq_n_u8(0x5F);
            let quote = vdupq_n_u8(b'"');
            let backslash = vdupq_n_u8(b'\\');
            let mut offset = pos;
            for chunk in chunks {
                let v = vld1q_u8(chunk.as_ptr());
                let shifted = vsubq_u8(v, min_printable);
                let ctrl_del_or_non_ascii = vcgeq_u8(shifted, range_len);
                let is_quote = vceqq_u8(v, quote);
                let is_bs = vceqq_u8(v, backslash);
                let bad = vorrq_u8(ctrl_del_or_non_ascii, vorrq_u8(is_quote, is_bs));
                if vmaxvq_u8(bad) != 0 {
                    return ScanStep::Found(offset + first_match_lane!(bad));
                }
                offset += 16;
            }
            ScanStep::Continue(offset)
        }
    }

    /// Stop on `'"'`.
    #[inline]
    pub(super) fn scan_until_quote(bytes: &[u8], pos: usize) -> ScanStep {
        let Some(tail) = bytes.get(pos..) else {
            return ScanStep::Continue(pos);
        };
        let (chunks, _) = tail.as_chunks::<16>();
        if chunks.is_empty() {
            return ScanStep::Continue(pos);
        }
        // SAFETY: `target_feature = "neon"` is enabled at compile time, and
        // every `chunk` is `&[u8; 16]` loaded via `vld1q_u8`.
        unsafe {
            let quote = vdupq_n_u8(b'"');
            let mut offset = pos;
            for chunk in chunks {
                let v = vld1q_u8(chunk.as_ptr());
                let hit = vceqq_u8(v, quote);
                if vmaxvq_u8(hit) != 0 {
                    return ScanStep::Found(offset + first_match_lane!(hit));
                }
                offset += 16;
            }
            ScanStep::Continue(offset)
        }
    }
}

// =============================================================================
// Crate-Internal Entry Points
// =============================================================================

/// Outcome of scanning a run of full chunks.
#[cfg(any(
    target_arch = "x86_64",
    all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    )
))]
enum ScanStep {
    /// A stop byte was found at this absolute byte index.
    Found(usize),
    /// No stop byte was found in the scanned chunks; continue with SWAR/scalar
    /// scanning from this absolute byte index.
    Continue(usize),
}

/// Run `wide` (an AVX2 scanner) over the 32-byte chunks of `bytes[pos..]`, but
/// only once the scan is known to be long.
///
/// Callers often pass the whole rest of a document, so the bytes remaining say
/// nothing about how soon the scan stops. With runtime dispatch, `wide` costs a
/// feature check plus a call that cannot be inlined, so the first 32 bytes are
/// scanned with the SWAR `mask` and short tokens never pay for it. When AVX2 is
/// enabled at compile time, `wide` inlines and is used straight away.
#[cfg(target_arch = "x86_64")]
#[inline]
fn scan_wide(
    bytes: &[u8],
    pos: usize,
    mask: impl Fn(u64) -> u64,
    wide: impl Fn(&[u8], usize) -> ScanStep,
) -> ScanStep {
    const PROBE: usize = if cfg!(target_feature = "avx2") { 0 } else { 32 };

    let Some(tail) = bytes.get(pos..) else {
        return ScanStep::Continue(pos);
    };
    if tail.len() < PROBE + 32 {
        return ScanStep::Continue(pos);
    }
    let mut next = pos;
    let (words, _) = tail[..PROBE].as_chunks::<8>();
    for &word in words {
        let hit = mask(u64::from_le_bytes(word));
        if hit != 0 {
            return ScanStep::Found(next + ((hit.trailing_zeros() as usize) >> 3));
        }
        next += 8;
    }
    wide(bytes, next)
}

/// Scan forward in 32-byte (AVX2) / 16-byte (NEON) and 8-byte (SWAR) chunks,
/// stopping at the first byte that is `< 0x20`, `'"'`, `'\\'`, or `>= 0x80`
/// (or at the start of the `< 8`-byte tail).
#[inline]
pub(crate) fn scan_ascii_string_safe(bytes: &[u8], pos: usize) -> usize {
    #[cfg(target_arch = "x86_64")]
    let pos = match scan_wide(
        bytes,
        pos,
        unsafe_ascii_string_mask,
        avx2::scan_ascii_string_safe,
    ) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    let pos = match neon::scan_ascii_string_safe(bytes, pos) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    scan_ascii_string_safe_swar(bytes, pos)
}

/// Scan forward until the first `'"'` or `'\\'`, or `bytes.len()`.
#[inline]
pub(crate) fn scan_until_quote_or_backslash(bytes: &[u8], pos: usize) -> usize {
    #[cfg(target_arch = "x86_64")]
    let pos = match scan_wide(
        bytes,
        pos,
        quote_or_backslash_mask,
        avx2::scan_until_quote_or_backslash,
    ) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    let pos = match neon::scan_until_quote_or_backslash(bytes, pos) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    scan_until_quote_or_backslash_swar(bytes, pos)
}

/// Scan forward until the first `'\n'` or `'\r'`, or `bytes.len()`.
#[inline]
pub(crate) fn scan_until_line_terminator(bytes: &[u8], pos: usize) -> usize {
    #[cfg(target_arch = "x86_64")]
    let pos = match scan_wide(bytes, pos, lf_or_cr_mask, avx2::scan_until_line_terminator) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    let pos = match neon::scan_until_line_terminator(bytes, pos) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    scan_until_line_terminator_swar(bytes, pos)
}

/// Scan forward until the first `'\n'`, `'\r'`, or `'\\'`, or `bytes.len()`.
#[inline]
pub(crate) fn scan_until_block_special(bytes: &[u8], pos: usize) -> usize {
    #[cfg(target_arch = "x86_64")]
    let pos = match scan_wide(
        bytes,
        pos,
        block_special_mask,
        avx2::scan_until_block_special,
    ) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    let pos = match neon::scan_until_block_special(bytes, pos) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    scan_until_block_special_swar(bytes, pos)
}

/// Scan forward until the first byte `< 0x20` or `'"'`, or `bytes.len()`.
/// Non-ASCII bytes (`>= 0x80`) are safe and skipped.
#[inline]
pub(crate) fn scan_block_print_special(bytes: &[u8], pos: usize) -> usize {
    #[cfg(target_arch = "x86_64")]
    let pos = match scan_wide(
        bytes,
        pos,
        block_print_special_mask,
        avx2::scan_block_print_special,
    ) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    let pos = match neon::scan_block_print_special(bytes, pos) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    scan_block_print_special_swar(bytes, pos)
}

/// Scan forward until the first `'\n'`, or `bytes.len()`.
#[inline]
pub(crate) fn scan_until_lf(bytes: &[u8], pos: usize) -> usize {
    #[cfg(target_arch = "x86_64")]
    let pos = match scan_wide(bytes, pos, lf_mask, avx2::scan_until_lf) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    let pos = match neon::scan_until_lf(bytes, pos) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    scan_until_lf_swar(bytes, pos)
}

/// Scan forward in 32-byte (AVX2) / 16-byte (NEON) and 8-byte (SWAR) chunks,
/// stopping at the first byte that is `< 0x20`, `'"'`, `'\\'`, `0x7F`, or
/// `>= 0x80` (or at the start of the `< 8`-byte tail).
#[inline]
pub(crate) fn scan_quoted_ascii_safe(bytes: &[u8], pos: usize) -> usize {
    #[cfg(target_arch = "x86_64")]
    let pos = match scan_wide(
        bytes,
        pos,
        quoted_unsafe_ascii_mask,
        avx2::scan_quoted_ascii_safe,
    ) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    let pos = match neon::scan_quoted_ascii_safe(bytes, pos) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    scan_quoted_ascii_safe_swar(bytes, pos)
}

/// Scan forward until the first `'"'`, or `bytes.len()`.
#[inline]
pub(crate) fn scan_until_quote(bytes: &[u8], pos: usize) -> usize {
    #[cfg(target_arch = "x86_64")]
    let pos = match scan_wide(bytes, pos, quote_mask, avx2::scan_until_quote) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    let pos = match neon::scan_until_quote(bytes, pos) {
        ScanStep::Found(idx) => return idx,
        ScanStep::Continue(next) => next,
    };
    scan_until_quote_swar(bytes, pos)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scalar_chunked(bytes: &[u8], pos: usize, is_stop: fn(u8) -> bool) -> usize {
        if pos >= bytes.len() {
            return pos;
        }
        let end = pos + ((bytes.len() - pos) / 8) * 8;
        let mut i = pos;
        while i < end {
            if is_stop(bytes[i]) {
                return i;
            }
            i += 1;
        }
        end
    }

    fn scalar_full(bytes: &[u8], pos: usize, is_stop: fn(u8) -> bool) -> usize {
        let mut i = pos;
        while i < bytes.len() {
            if is_stop(bytes[i]) {
                return i;
            }
            i += 1;
        }
        i
    }

    fn is_unsafe_ascii_string(b: u8) -> bool {
        b < 0x20 || b == b'"' || b == b'\\' || b >= 0x80
    }

    fn is_quote_or_backslash(b: u8) -> bool {
        b == b'"' || b == b'\\'
    }

    fn is_line_terminator(b: u8) -> bool {
        b == b'\n' || b == b'\r'
    }

    fn is_block_special(b: u8) -> bool {
        b == b'\n' || b == b'\r' || b == b'\\'
    }

    fn is_block_print_special(b: u8) -> bool {
        b < 0x20 || b == b'"'
    }

    fn is_lf(b: u8) -> bool {
        b == b'\n'
    }

    fn is_quoted_unsafe_ascii(b: u8) -> bool {
        b < 0x20 || b == b'"' || b == b'\\' || b == 0x7F || b >= 0x80
    }

    fn is_quote(b: u8) -> bool {
        b == b'"'
    }

    fn assert_scanner(
        name: &str,
        bytes: &[u8],
        pos: usize,
        dispatched: fn(&[u8], usize) -> usize,
        swar: fn(&[u8], usize) -> usize,
        expected: usize,
    ) {
        assert_eq!(
            swar(bytes, pos),
            expected,
            "swar {name} mismatch (len={}, pos={pos})",
            bytes.len()
        );
        assert_eq!(
            dispatched(bytes, pos),
            expected,
            "dispatched {name} mismatch (len={}, pos={pos})",
            bytes.len()
        );
    }

    fn assert_all_scanners_agree(bytes: &[u8], pos: usize) {
        assert_scanner(
            "scan_ascii_string_safe",
            bytes,
            pos,
            scan_ascii_string_safe,
            scan_ascii_string_safe_swar,
            scalar_chunked(bytes, pos, is_unsafe_ascii_string),
        );
        assert_scanner(
            "scan_until_quote_or_backslash",
            bytes,
            pos,
            scan_until_quote_or_backslash,
            scan_until_quote_or_backslash_swar,
            scalar_full(bytes, pos, is_quote_or_backslash),
        );
        assert_scanner(
            "scan_until_line_terminator",
            bytes,
            pos,
            scan_until_line_terminator,
            scan_until_line_terminator_swar,
            scalar_full(bytes, pos, is_line_terminator),
        );
        assert_scanner(
            "scan_until_block_special",
            bytes,
            pos,
            scan_until_block_special,
            scan_until_block_special_swar,
            scalar_full(bytes, pos, is_block_special),
        );
        assert_scanner(
            "scan_block_print_special",
            bytes,
            pos,
            scan_block_print_special,
            scan_block_print_special_swar,
            scalar_full(bytes, pos, is_block_print_special),
        );
        assert_scanner(
            "scan_until_lf",
            bytes,
            pos,
            scan_until_lf,
            scan_until_lf_swar,
            scalar_full(bytes, pos, is_lf),
        );
        assert_scanner(
            "scan_quoted_ascii_safe",
            bytes,
            pos,
            scan_quoted_ascii_safe,
            scan_quoted_ascii_safe_swar,
            scalar_chunked(bytes, pos, is_quoted_unsafe_ascii),
        );
        assert_scanner(
            "scan_until_quote",
            bytes,
            pos,
            scan_until_quote,
            scan_until_quote_swar,
            scalar_full(bytes, pos, is_quote),
        );
    }

    #[test]
    fn scanners_match_reference_across_lengths_0_to_128_and_all_stop_positions() {
        const BOUNDARY_BYTES: [u8; 12] = [
            0x00, 0x0A, 0x0D, 0x1F, 0x20, 0x22, 0x5C, 0x7E, 0x7F, 0x80, 0xC2, 0xFF,
        ];

        let mut buf = [b'a'; 128];
        for len in 0..=128 {
            // No stop byte at all.
            buf[..len].fill(b'a');
            assert_all_scanners_agree(&buf[..len], 0);

            // High-bit filler (specifically exercises `scan_block_print_special` where >= 0x80 is safe).
            buf[..len].fill(0x80);
            assert_all_scanners_agree(&buf[..len], 0);
            buf[..len].fill(0xFF);
            assert_all_scanners_agree(&buf[..len], 0);
            buf[..len].fill(0x7F);
            assert_all_scanners_agree(&buf[..len], 0);

            // Every stop position `0..len` with every boundary byte.
            buf[..len].fill(b'x');
            for stop in 0..len {
                for &b in &BOUNDARY_BYTES {
                    buf[stop] = b;
                    assert_all_scanners_agree(&buf[..len], 0);
                }
                buf[stop] = b'x';
            }
        }
    }

    #[test]
    fn scanners_match_reference_with_nonzero_offsets_and_past_end() {
        let mut buf = [b'k'; 128];
        // Place stop bytes before and after various starting offsets.
        buf[0] = b'"';
        buf[3] = b'\n';
        buf[7] = b'\\';
        buf[31] = b'\r';
        buf[64] = 0x1F;
        buf[95] = 0x7F;
        buf[100] = 0x80;
        buf[127] = b'"';

        for len in [0usize, 1, 7, 8, 9, 31, 32, 33, 63, 64, 65, 96, 127, 128] {
            for pos in 0..=len + 2 {
                assert_all_scanners_agree(&buf[..len], pos);
            }
        }
    }

    #[test]
    fn scanners_classify_every_byte_value_at_every_32_byte_lane() {
        // Long enough that every offset reaches a full 32-byte chunk after the
        // 32-byte SWAR probe.
        let mut buf = [b'z'; 128];
        for offset in [0usize, 1, 7, 15, 31, 32] {
            for chunk_idx in 0..3 {
                let base = offset + chunk_idx * 32;
                if base + 32 > buf.len() {
                    continue;
                }
                for lane in 0..32 {
                    let idx = base + lane;
                    for b in 0u8..=255 {
                        buf[idx] = b;
                        assert_all_scanners_agree(&buf, offset);
                    }
                    buf[idx] = b'z';
                }
            }
        }
    }

    #[test]
    fn scanners_return_earliest_match_when_multiple_stop_bytes_present() {
        let mut buf = [b'm'; 96];
        for &(first, second) in &[
            (0usize, 1usize),
            (0, 31),
            (7, 8),
            (15, 16),
            (30, 31),
            (31, 32),
            (32, 63),
            (63, 64),
        ] {
            for &b1 in &[0x00u8, 0x0A, 0x0D, 0x1F, b'"', b'\\', 0x7F, 0x80, 0xFF] {
                for &b2 in &[0x00u8, 0x0A, 0x0D, 0x1F, b'"', b'\\', 0x7F, 0x80, 0xFF] {
                    buf[first] = b1;
                    buf[second] = b2;
                    assert_all_scanners_agree(&buf, 0);
                    if first > 0 {
                        assert_all_scanners_agree(&buf, 1);
                    }
                }
            }
            buf[first] = b'm';
            buf[second] = b'm';
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn avx2_step_semantics_directly_verified_when_supported() {
        if !std::arch::is_x86_feature_detected!("avx2") {
            return;
        }
        let mut buf = [b'a'; 70];
        // No hits in 2 full 32-byte chunks -> Continue(64).
        assert!(matches!(
            avx2::scan_ascii_string_safe(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_quoted_ascii_safe(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_until_lf(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_until_quote(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_until_line_terminator(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_until_quote_or_backslash(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_until_block_special(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_block_print_special(&buf, 0),
            ScanStep::Continue(64)
        ));

        // 0x7F is safe for `scan_ascii_string_safe` and `scan_block_print_special`,
        // but stops `scan_quoted_ascii_safe`.
        buf[33] = 0x7F;
        assert!(matches!(
            avx2::scan_ascii_string_safe(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_block_print_special(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_quoted_ascii_safe(&buf, 0),
            ScanStep::Found(33)
        ));

        // 0x80 is safe for `scan_block_print_special`, but stops both ASCII string scanners.
        buf[33] = 0x80;
        assert!(matches!(
            avx2::scan_block_print_special(&buf, 0),
            ScanStep::Continue(64)
        ));
        assert!(matches!(
            avx2::scan_ascii_string_safe(&buf, 0),
            ScanStep::Found(33)
        ));
        assert!(matches!(
            avx2::scan_quoted_ascii_safe(&buf, 0),
            ScanStep::Found(33)
        ));

        // Tail-only hit at index 66 is outside the 2 full 32-byte chunks -> Continue(64).
        buf[33] = b'a';
        buf[66] = b'"';
        assert!(matches!(
            avx2::scan_until_quote(&buf, 0),
            ScanStep::Continue(64)
        ));
    }

    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    #[test]
    fn neon_step_semantics_and_every_lane_verified() {
        let mut buf = [b'a'; 38];
        // No hits in 2 full 16-byte chunks -> Continue(32).
        assert!(matches!(
            neon::scan_ascii_string_safe(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_quoted_ascii_safe(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_until_lf(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_until_quote(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_until_line_terminator(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_until_quote_or_backslash(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_until_block_special(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_block_print_special(&buf, 0),
            ScanStep::Continue(32)
        ));

        // 0x7F is safe for `scan_ascii_string_safe` and `scan_block_print_special`,
        // but stops `scan_quoted_ascii_safe`.
        buf[17] = 0x7F;
        assert!(matches!(
            neon::scan_ascii_string_safe(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_block_print_special(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_quoted_ascii_safe(&buf, 0),
            ScanStep::Found(17)
        ));

        // 0x80 is safe for `scan_block_print_special`, but stops both ASCII string scanners.
        buf[17] = 0x80;
        assert!(matches!(
            neon::scan_block_print_special(&buf, 0),
            ScanStep::Continue(32)
        ));
        assert!(matches!(
            neon::scan_ascii_string_safe(&buf, 0),
            ScanStep::Found(17)
        ));
        assert!(matches!(
            neon::scan_quoted_ascii_safe(&buf, 0),
            ScanStep::Found(17)
        ));

        // Tail-only hit at index 34 is outside the 2 full 16-byte chunks -> Continue(32).
        buf[17] = b'a';
        buf[34] = b'"';
        assert!(matches!(
            neon::scan_until_quote(&buf, 0),
            ScanStep::Continue(32)
        ));

        // Sub-chunk input (< 16 bytes) returns Continue(pos) immediately.
        assert!(matches!(
            neon::scan_until_quote(&buf[..15], 0),
            ScanStep::Continue(0)
        ));
        assert!(matches!(
            neon::scan_until_quote(&buf, 23),
            ScanStep::Continue(23)
        ));
    }

    #[cfg(all(
        target_arch = "aarch64",
        target_endian = "little",
        target_feature = "neon"
    ))]
    #[test]
    fn neon_classifies_every_byte_at_every_16_byte_lane() {
        // Verify every byte value `0..=255` at every 16-byte lane with unaligned starts.
        let mut block = [b'z'; 48];
        for start in [0usize, 1, 7, 15, 16] {
            for lane in 0..16 {
                let idx = start + lane;
                for b in 0u8..=255 {
                    block[idx] = b;
                    assert_all_scanners_agree(&block, start);
                }
                block[idx] = b'z';
            }
        }
    }
}
