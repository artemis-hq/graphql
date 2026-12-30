//! Dependency-free FIPS 180-4 SHA-256 implementation with runtime-dispatched
//! hardware acceleration (`aarch64` `sha2`) and a safe portable scalar
//! fallback.
//!
//! Used by Artemis's persisted operations and Automatic Persisted Queries
//! (APQ) support to verify client-provided `sha256Hash` values and derive
//! canonical operation IDs without adding external cryptography crates to
//! `artemis-core`.

/// Initial SHA-256 hash values (FIPS 180-4 §5.3.3): first 32 bits of the
/// fractional parts of the square roots of the first 8 primes.
const INITIAL_STATE: [u32; 8] = [
    0x6a09_e667,
    0xbb67_ae85,
    0x3c6e_f372,
    0xa54f_f53a,
    0x510e_527f,
    0x9b05_688c,
    0x1f83_d9ab,
    0x5be0_cd19,
];

/// SHA-256 round constants (FIPS 180-4 §4.2.2): first 32 bits of the
/// fractional parts of the cube roots of the first 64 primes.
const K: [u32; 64] = [
    0x428a_2f98,
    0x7137_4491,
    0xb5c0_fbcf,
    0xe9b5_dba5,
    0x3956_c25b,
    0x59f1_11f1,
    0x923f_82a4,
    0xab1c_5ed5,
    0xd807_aa98,
    0x1283_5b01,
    0x2431_85be,
    0x550c_7dc3,
    0x72be_5d74,
    0x80de_b1fe,
    0x9bdc_06a7,
    0xc19b_f174,
    0xe49b_69c1,
    0xefbe_4786,
    0x0fc1_9dc6,
    0x240c_a1cc,
    0x2de9_2c6f,
    0x4a74_84aa,
    0x5cb0_a9dc,
    0x76f9_88da,
    0x983e_5152,
    0xa831_c66d,
    0xb003_27c8,
    0xbf59_7fc7,
    0xc6e0_0bf3,
    0xd5a7_9147,
    0x06ca_6351,
    0x1429_2967,
    0x27b7_0a85,
    0x2e1b_2138,
    0x4d2c_6dfc,
    0x5338_0d13,
    0x650a_7354,
    0x766a_0abb,
    0x81c2_c92e,
    0x9272_2c85,
    0xa2bf_e8a1,
    0xa81a_664b,
    0xc24b_8b70,
    0xc76c_51a3,
    0xd192_e819,
    0xd699_0624,
    0xf40e_3585,
    0x106a_a070,
    0x19a4_c116,
    0x1e37_6c08,
    0x2748_774c,
    0x34b0_bcb5,
    0x391c_0cb3,
    0x4ed8_aa4a,
    0x5b9c_ca4f,
    0x682e_6ff3,
    0x748f_82ee,
    0x78a5_636f,
    0x84c8_7814,
    0x8cc7_0208,
    0x90be_fffa,
    0xa450_6ceb,
    0xbef9_a3f7,
    0xc671_78f2,
];

/// Streaming FIPS 180-4 SHA-256 hasher.
#[derive(Debug, Clone)]
pub struct Sha256 {
    state: [u32; 8],
    block: [u8; 64],
    block_len: usize,
    total_len: u64,
}

impl Default for Sha256 {
    fn default() -> Self {
        Self::new()
    }
}

impl Sha256 {
    /// Create a fresh SHA-256 hasher.
    #[inline]
    pub const fn new() -> Self {
        Self {
            state: INITIAL_STATE,
            block: [0u8; 64],
            block_len: 0,
            total_len: 0,
        }
    }

    /// Feed `data` into the hasher.
    pub fn update(&mut self, mut data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len() as u64);

        if self.block_len > 0 {
            let needed = 64 - self.block_len;
            if data.len() < needed {
                self.block[self.block_len..self.block_len + data.len()].copy_from_slice(data);
                self.block_len += data.len();
                return;
            }
            let (head, tail) = data.split_at(needed);
            self.block[self.block_len..64].copy_from_slice(head);
            compress(&mut self.state, &self.block);
            self.block_len = 0;
            data = tail;
        }

        let (chunks, rem) = data.as_chunks::<64>();
        if !chunks.is_empty() {
            compress_blocks(&mut self.state, chunks);
        }

        if !rem.is_empty() {
            self.block[..rem.len()].copy_from_slice(rem);
            self.block_len = rem.len();
        }
    }

    /// Finalize the digest and return the 32-byte SHA-256 output.
    pub fn finalize(self) -> [u8; 32] {
        finish_state(self.state, &self.block[..self.block_len], self.total_len)
    }
}

#[inline]
fn finish_state(mut state: [u32; 8], rem: &[u8], total_len: u64) -> [u8; 32] {
    let bit_len = total_len.wrapping_mul(8);
    let mut block = [0u8; 64];
    block[..rem.len()].copy_from_slice(rem);
    block[rem.len()] = 0x80;

    if rem.len() >= 56 {
        compress(&mut state, &block);
        block = [0u8; 64];
    }

    block[56..64].copy_from_slice(&bit_len.to_be_bytes());
    compress(&mut state, &block);

    let mut out = [0u8; 32];
    for (i, word) in state.iter().enumerate() {
        out[i * 4..(i + 1) * 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

/// Compute the 32-byte SHA-256 digest of `data`.
#[inline]
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut state = INITIAL_STATE;
    let (chunks, rem) = data.as_chunks::<64>();
    if !chunks.is_empty() {
        compress_blocks(&mut state, chunks);
    }
    finish_state(state, rem, data.len() as u64)
}

/// Compute the 64-character lowercase hexadecimal SHA-256 digest of `data`.
#[inline]
pub fn sha256_hex(data: &[u8]) -> String {
    encode_hex(&sha256(data))
}

/// Format a 32-byte SHA-256 digest as a 64-character lowercase hexadecimal
/// string (the inverse of [`decode_hex`]).
pub fn encode_hex(digest: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut buf = [0u8; 64];
    for (i, &b) in digest.iter().enumerate() {
        buf[i * 2] = HEX[usize::from(b >> 4)];
        buf[i * 2 + 1] = HEX[usize::from(b & 0x0f)];
    }
    String::from_utf8(buf.to_vec()).expect("ASCII hex is valid UTF-8")
}

/// Lookup table mapping an ASCII byte to its 4-bit hex value (`0..=15`), or
/// `0x80` if the byte is not a valid ASCII hexadecimal digit.
const HEX_DECODE_LUT: [u8; 256] = {
    let mut lut = [0x80u8; 256];
    let mut i = 0u8;
    while i < 10 {
        lut[(b'0' + i) as usize] = i;
        i += 1;
    }
    let mut j = 0u8;
    while j < 6 {
        lut[(b'a' + j) as usize] = 10 + j;
        lut[(b'A' + j) as usize] = 10 + j;
        j += 1;
    }
    lut
};

/// Decode a 64-character ASCII hexadecimal SHA-256 digest (case-insensitive)
/// into 32 bytes (the inverse of [`encode_hex`]).
#[inline]
pub fn decode_hex(hex: &str) -> Option<[u8; 32]> {
    let bytes = hex.as_bytes();
    let (pairs, rem) = bytes.as_chunks::<2>();
    if !rem.is_empty() || pairs.len() != 32 {
        return None;
    }
    let mut out = [0u8; 32];
    let mut bad = 0u8;
    for (slot, &[hi_b, lo_b]) in out.iter_mut().zip(pairs) {
        let hi = HEX_DECODE_LUT[usize::from(hi_b)];
        let lo = HEX_DECODE_LUT[usize::from(lo_b)];
        bad |= hi | lo;
        *slot = (hi << 4) | lo;
    }
    if bad & 0x80 == 0 { Some(out) } else { None }
}

/// Constant-time comparison of two 32-byte digests.
#[inline]
pub(crate) fn ct_eq_digest(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

#[inline]
fn compress(state: &mut [u32; 8], block: &[u8; 64]) {
    compress_blocks(state, std::slice::from_ref(block));
}

#[inline]
fn compress_blocks(state: &mut [u32; 8], blocks: &[[u8; 64]]) {
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    if aarch64_sha2::compress_blocks(state, blocks) {
        return;
    }
    for block in blocks {
        compress_scalar(state, block);
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[allow(unsafe_code)]
mod aarch64_sha2 {
    use std::arch::aarch64::{
        vaddq_u32, vld1q_u32, vld1q_u8, vreinterpretq_u32_u8, vrev32q_u8, vsha256h2q_u32,
        vsha256hq_u32, vsha256su0q_u32, vsha256su1q_u32, vst1q_u32,
    };

    use super::K;

    /// Compress `blocks` using `ARMv8` Cryptography Extensions (`sha2`) when
    /// supported by the CPU, returning `true` if handled.
    #[inline]
    pub(super) fn compress_blocks(state: &mut [u32; 8], blocks: &[[u8; 64]]) -> bool {
        #[cfg(target_feature = "sha2")]
        {
            // SAFETY: `sha2` is enabled at compile time.
            unsafe { compress_blocks_sha2(state, blocks) };
            true
        }
        #[cfg(not(target_feature = "sha2"))]
        {
            if std::arch::is_aarch64_feature_detected!("sha2") {
                // SAFETY: CPU support for `sha2` was just verified.
                unsafe { compress_blocks_sha2(state, blocks) };
                true
            } else {
                false
            }
        }
    }

    #[target_feature(enable = "sha2")]
    #[allow(clippy::too_many_lines)]
    pub(super) unsafe fn compress_blocks_sha2(state: &mut [u32; 8], blocks: &[[u8; 64]]) {
        // SAFETY: `state` has 8 contiguous `u32` elements; `K` has 64.
        let mut abcd = unsafe { vld1q_u32(state.as_ptr()) };
        let mut efgh = unsafe { vld1q_u32(state.as_ptr().add(4)) };
        let k_ptr = K.as_ptr();

        macro_rules! round4 {
            ($w:expr, $round:expr) => {{
                let k = unsafe { vld1q_u32(k_ptr.add($round)) };
                let wk = vaddq_u32($w, k);
                let prev = abcd;
                abcd = vsha256hq_u32(abcd, efgh, wk);
                efgh = vsha256h2q_u32(efgh, prev, wk);
            }};
        }

        macro_rules! sched4 {
            ($w0:ident, $w1:ident, $w2:ident, $w3:ident) => {{
                $w0 = vsha256su0q_u32($w0, $w1);
                $w0 = vsha256su1q_u32($w0, $w2, $w3);
            }};
        }

        for block in blocks {
            let ptr = block.as_ptr();
            // SAFETY: `block` is `[u8; 64]`, so offsets 0, 16, 32, 48 each have 16 readable bytes.
            let mut w0 = vreinterpretq_u32_u8(vrev32q_u8(unsafe { vld1q_u8(ptr) }));
            let mut w1 = vreinterpretq_u32_u8(vrev32q_u8(unsafe { vld1q_u8(ptr.add(16)) }));
            let mut w2 = vreinterpretq_u32_u8(vrev32q_u8(unsafe { vld1q_u8(ptr.add(32)) }));
            let mut w3 = vreinterpretq_u32_u8(vrev32q_u8(unsafe { vld1q_u8(ptr.add(48)) }));

            let abcd_orig = abcd;
            let efgh_orig = efgh;

            round4!(w0, 0);
            round4!(w1, 4);
            round4!(w2, 8);
            round4!(w3, 12);

            sched4!(w0, w1, w2, w3);
            round4!(w0, 16);
            sched4!(w1, w2, w3, w0);
            round4!(w1, 20);
            sched4!(w2, w3, w0, w1);
            round4!(w2, 24);
            sched4!(w3, w0, w1, w2);
            round4!(w3, 28);

            sched4!(w0, w1, w2, w3);
            round4!(w0, 32);
            sched4!(w1, w2, w3, w0);
            round4!(w1, 36);
            sched4!(w2, w3, w0, w1);
            round4!(w2, 40);
            sched4!(w3, w0, w1, w2);
            round4!(w3, 44);

            sched4!(w0, w1, w2, w3);
            round4!(w0, 48);
            sched4!(w1, w2, w3, w0);
            round4!(w1, 52);
            sched4!(w2, w3, w0, w1);
            round4!(w2, 56);
            sched4!(w3, w0, w1, w2);
            round4!(w3, 60);

            abcd = vaddq_u32(abcd, abcd_orig);
            efgh = vaddq_u32(efgh, efgh_orig);
        }

        // SAFETY: `state` has 8 contiguous `u32` elements.
        unsafe {
            vst1q_u32(state.as_mut_ptr(), abcd);
            vst1q_u32(state.as_mut_ptr().add(4), efgh);
        }
    }
}

#[allow(clippy::many_single_char_names, clippy::too_many_lines)]
fn compress_scalar(state: &mut [u32; 8], block: &[u8; 64]) {
    let (words, _) = block.as_chunks::<4>();
    let mut w = [
        u32::from_be_bytes(words[0]),
        u32::from_be_bytes(words[1]),
        u32::from_be_bytes(words[2]),
        u32::from_be_bytes(words[3]),
        u32::from_be_bytes(words[4]),
        u32::from_be_bytes(words[5]),
        u32::from_be_bytes(words[6]),
        u32::from_be_bytes(words[7]),
        u32::from_be_bytes(words[8]),
        u32::from_be_bytes(words[9]),
        u32::from_be_bytes(words[10]),
        u32::from_be_bytes(words[11]),
        u32::from_be_bytes(words[12]),
        u32::from_be_bytes(words[13]),
        u32::from_be_bytes(words[14]),
        u32::from_be_bytes(words[15]),
    ];

    macro_rules! round {
        ($a:ident, $b:ident, $c:ident, $d:ident, $e:ident, $f:ident, $g:ident, $h:ident, $kw:expr) => {{
            let s1 = $e.rotate_right(6) ^ $e.rotate_right(11) ^ $e.rotate_right(25);
            let ch = $g ^ ($e & ($f ^ $g));
            let t1 = $h.wrapping_add($kw).wrapping_add(s1).wrapping_add(ch);
            let s0 = $a.rotate_right(2) ^ $a.rotate_right(13) ^ $a.rotate_right(22);
            let maj = ($a & $b) | ($c & ($a | $b));
            $d = $d.wrapping_add(t1);
            $h = t1.wrapping_add(s0.wrapping_add(maj));
        }};
    }

    macro_rules! sched {
        ($i:expr) => {{
            let w15 = w[($i + 1) & 15];
            let w2 = w[($i + 14) & 15];
            let s0 = w15.rotate_right(7) ^ w15.rotate_right(18) ^ (w15 >> 3);
            let s1 = w2.rotate_right(17) ^ w2.rotate_right(19) ^ (w2 >> 10);
            w[$i] = w[$i]
                .wrapping_add(s0)
                .wrapping_add(w[($i + 9) & 15])
                .wrapping_add(s1);
            w[$i]
        }};
    }

    let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = *state;

    // Rounds 0..16: message words come directly from the input block.
    round!(a, b, c, d, e, f, g, h, K[0].wrapping_add(w[0]));
    round!(h, a, b, c, d, e, f, g, K[1].wrapping_add(w[1]));
    round!(g, h, a, b, c, d, e, f, K[2].wrapping_add(w[2]));
    round!(f, g, h, a, b, c, d, e, K[3].wrapping_add(w[3]));
    round!(e, f, g, h, a, b, c, d, K[4].wrapping_add(w[4]));
    round!(d, e, f, g, h, a, b, c, K[5].wrapping_add(w[5]));
    round!(c, d, e, f, g, h, a, b, K[6].wrapping_add(w[6]));
    round!(b, c, d, e, f, g, h, a, K[7].wrapping_add(w[7]));

    round!(a, b, c, d, e, f, g, h, K[8].wrapping_add(w[8]));
    round!(h, a, b, c, d, e, f, g, K[9].wrapping_add(w[9]));
    round!(g, h, a, b, c, d, e, f, K[10].wrapping_add(w[10]));
    round!(f, g, h, a, b, c, d, e, K[11].wrapping_add(w[11]));
    round!(e, f, g, h, a, b, c, d, K[12].wrapping_add(w[12]));
    round!(d, e, f, g, h, a, b, c, K[13].wrapping_add(w[13]));
    round!(c, d, e, f, g, h, a, b, K[14].wrapping_add(w[14]));
    round!(b, c, d, e, f, g, h, a, K[15].wrapping_add(w[15]));

    macro_rules! round_group {
        ($base:expr) => {{
            round!(a, b, c, d, e, f, g, h, K[$base].wrapping_add(sched!(0)));
            round!(h, a, b, c, d, e, f, g, K[$base + 1].wrapping_add(sched!(1)));
            round!(g, h, a, b, c, d, e, f, K[$base + 2].wrapping_add(sched!(2)));
            round!(f, g, h, a, b, c, d, e, K[$base + 3].wrapping_add(sched!(3)));
            round!(e, f, g, h, a, b, c, d, K[$base + 4].wrapping_add(sched!(4)));
            round!(d, e, f, g, h, a, b, c, K[$base + 5].wrapping_add(sched!(5)));
            round!(c, d, e, f, g, h, a, b, K[$base + 6].wrapping_add(sched!(6)));
            round!(b, c, d, e, f, g, h, a, K[$base + 7].wrapping_add(sched!(7)));

            round!(a, b, c, d, e, f, g, h, K[$base + 8].wrapping_add(sched!(8)));
            round!(h, a, b, c, d, e, f, g, K[$base + 9].wrapping_add(sched!(9)));
            round!(
                g,
                h,
                a,
                b,
                c,
                d,
                e,
                f,
                K[$base + 10].wrapping_add(sched!(10))
            );
            round!(
                f,
                g,
                h,
                a,
                b,
                c,
                d,
                e,
                K[$base + 11].wrapping_add(sched!(11))
            );
            round!(
                e,
                f,
                g,
                h,
                a,
                b,
                c,
                d,
                K[$base + 12].wrapping_add(sched!(12))
            );
            round!(
                d,
                e,
                f,
                g,
                h,
                a,
                b,
                c,
                K[$base + 13].wrapping_add(sched!(13))
            );
            round!(
                c,
                d,
                e,
                f,
                g,
                h,
                a,
                b,
                K[$base + 14].wrapping_add(sched!(14))
            );
            round!(
                b,
                c,
                d,
                e,
                f,
                g,
                h,
                a,
                K[$base + 15].wrapping_add(sched!(15))
            );
        }};
    }

    round_group!(16);
    round_group!(32);
    round_group!(48);

    state[0] = state[0].wrapping_add(a);
    state[1] = state[1].wrapping_add(b);
    state[2] = state[2].wrapping_add(c);
    state[3] = state[3].wrapping_add(d);
    state[4] = state[4].wrapping_add(e);
    state[5] = state[5].wrapping_add(f);
    state[6] = state[6].wrapping_add(g);
    state[7] = state[7].wrapping_add(h);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fips_180_4_and_rfc_6234_test_vectors() {
        // Empty string (FIPS 180-4 / NIST CAVP)
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        // "abc" (FIPS 180-4 B.1 / RFC 6234)
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        // 448-bit message (FIPS 180-4 B.2)
        assert_eq!(
            sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
        // 896-bit message (NIST CAVP / RFC 6234)
        assert_eq!(
            sha256_hex(
                b"abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmno\
                  ijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu"
            ),
            "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1"
        );
        // One million repetitions of 'a' (FIPS 180-4 B.3)
        let mut hasher = Sha256::new();
        let chunk = [b'a'; 1000];
        for _ in 0..1000 {
            hasher.update(&chunk);
        }
        assert_eq!(
            encode_hex(&hasher.finalize()),
            "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
        );
    }

    #[test]
    fn graphql_protocol_reference_hashes() {
        // Apollo Server APQ docs example (`{__typename}`)
        assert_eq!(
            sha256_hex(b"{__typename}"),
            "ecf4edb46db40b5132295c0291d62fb65d6759a9eedfa4d5d612dd5ec54a6b38"
        );
        // GraphQL-over-HTTP Appendix A (Persisted Documents) examples
        assert_eq!(
            sha256_hex(b"query ($id: ID!) {\n  user(id: $id) {\n    name\n  }\n}"),
            "7dba4bd717b41f10434822356a93c32b1fb4907b983e854300ad839f84cdcd6e"
        );
        assert_eq!(
            sha256_hex(b"query($id:ID!){user(id:$id){name}}"),
            "71f7dc5758652baac68e4a10c50be732b741c892ade2883a99358f52b555286b"
        );
    }

    #[test]
    fn streaming_and_block_boundaries_match_oneshot() {
        for len in [
            0usize, 1, 54, 55, 56, 57, 63, 64, 65, 119, 120, 127, 128, 129, 255,
        ] {
            let input: Vec<u8> = (0..len)
                .map(|i| u8::try_from((i * 31 + 7) & 0xff).expect("masked to u8"))
                .collect();
            let oneshot = sha256(&input);
            for step in [1usize, 3, 7, 17, 64] {
                let mut h = Sha256::new();
                for part in input.chunks(step) {
                    h.update(part);
                }
                assert_eq!(h.finalize(), oneshot, "len={len} step={step}");
            }
            let hex = encode_hex(&oneshot);
            assert_eq!(decode_hex(&hex), Some(oneshot));
        }
    }

    #[test]
    fn hw_compression_matches_scalar() {
        for num_blocks in [1usize, 2, 3, 7, 16] {
            let blocks: Vec<[u8; 64]> = (0..num_blocks)
                .map(|b| {
                    let mut arr = [0u8; 64];
                    for (i, slot) in arr.iter_mut().enumerate() {
                        *slot = u8::try_from((b * 73 + i * 37 + 11) & 0xff).expect("masked");
                    }
                    arr
                })
                .collect();
            let mut hw_state = INITIAL_STATE;
            compress_blocks(&mut hw_state, &blocks);
            let mut sw_state = INITIAL_STATE;
            for block in &blocks {
                compress_scalar(&mut sw_state, block);
            }
            assert_eq!(hw_state, sw_state, "num_blocks={num_blocks}");
        }
    }

    #[test]
    fn constant_time_equality() {
        let a = sha256(b"hello");
        let mut b = a;
        assert!(ct_eq_digest(&a, &b));
        b[31] ^= 1;
        assert!(!ct_eq_digest(&a, &b));
    }

    #[test]
    fn fast_hex_decoder_matches_reference() {
        let digest = sha256(b"artemis persisted query");
        let lower = encode_hex(&digest);
        let upper = lower.to_ascii_uppercase();
        assert_eq!(decode_hex(&lower), Some(digest));
        assert_eq!(decode_hex(&upper), Some(digest));
        assert_eq!(decode_hex(&lower[..63]), None);
        assert_eq!(decode_hex(&format!("{lower}0")), None);

        // Every byte position & every non-hex ASCII byte rejected.
        for bad_byte in 0u8..=127 {
            if bad_byte.is_ascii_hexdigit() {
                continue;
            }
            let mut candidate = lower.as_bytes().to_vec();
            candidate[0] = bad_byte;
            let s = std::str::from_utf8(&candidate).unwrap();
            assert_eq!(decode_hex(s), None, "byte {bad_byte}");
            let mut candidate_end = lower.as_bytes().to_vec();
            candidate_end[63] = bad_byte;
            let s_end = std::str::from_utf8(&candidate_end).unwrap();
            assert_eq!(decode_hex(s_end), None, "end byte {bad_byte}");
        }
    }
}
