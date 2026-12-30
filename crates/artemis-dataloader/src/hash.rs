//! Fast, `std`-only, randomized internal hasher for [`DataLoader`](crate::DataLoader)
//! and [`LoaderRegistry`](crate::LoaderRegistry) lookup tables.
//!
//! Public APIs continue to use standard `std::collections::HashMap` with its default
//! hasher, while private lookup tables (`cache`, `pending_index`, registry indices)
//! use [`FastBuildHasher`] to avoid SipHash-1-3 overhead on hot per-key paths.

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::OnceLock;

/// Odd 64-bit mixing constant (wyhash/rapidhash-style folded multiply).
const MULT: u64 = 0x2d35_8dcc_aa6c_78a5;
const FALLBACK_MIX: u64 = 0x9e37_79b9_7f4a_7c15;

pub(crate) type FastHashMap<K, V> = HashMap<K, V, FastBuildHasher>;

fn process_secret() -> [u64; 2] {
    static SECRET: OnceLock<[u64; 2]> = OnceLock::new();
    *SECRET.get_or_init(|| {
        let state = RandomState::new();
        let s0 = state.hash_one(0x517c_c1b7_2722_0a95u64);
        let s1 = state.hash_one(0x94d0_49bb_1331_11ebu64) | 1;
        [s0, s1]
    })
}

/// Fast randomized [`BuildHasher`] seeded once per process from [`RandomState`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct FastBuildHasher {
    seed: u64,
    secret: u64,
}

impl Default for FastBuildHasher {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl FastBuildHasher {
    #[inline]
    pub(crate) fn new() -> Self {
        let [seed, secret] = process_secret();
        Self { seed, secret }
    }
}

impl BuildHasher for FastBuildHasher {
    type Hasher = FastHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastHasher {
            state: self.seed,
            secret: self.secret,
        }
    }
}

/// Fast folded-multiply [`Hasher`].
pub(crate) struct FastHasher {
    state: u64,
    secret: u64,
}

#[inline]
const fn folded_mul(a: u64, b: u64) -> u64 {
    let wide = (a as u128).wrapping_mul(b as u128);
    // Intentional truncation to extract the low 64 bits of the 128-bit product.
    #[allow(clippy::cast_possible_truncation)]
    let lo = wide as u64;
    let hi = (wide >> 64) as u64;
    lo ^ hi
}

impl FastHasher {
    #[inline]
    fn mix_u64(&mut self, value: u64) {
        self.state = folded_mul(self.state ^ value, self.secret);
    }
}

impl Hasher for FastHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.state
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let len = bytes.len();
        let state_len = self.state ^ (len as u64).wrapping_mul(FALLBACK_MIX);

        if len <= 16 {
            if len > 8
                && let (Some(head), Some(tail)) =
                    (bytes.first_chunk::<8>(), bytes.last_chunk::<8>())
            {
                let head = u64::from_ne_bytes(*head);
                let tail = u64::from_ne_bytes(*tail);
                let a = folded_mul(state_len ^ head, MULT);
                let b = folded_mul(tail, self.secret);
                self.state = a ^ b;
            } else if let (Some(head), Some(tail)) =
                (bytes.first_chunk::<4>(), bytes.last_chunk::<4>())
            {
                let head = u32::from_ne_bytes(*head);
                let tail = u32::from_ne_bytes(*tail);
                let word = u64::from(head) | (u64::from(tail) << 32);
                self.state = folded_mul(state_len ^ word, self.secret);
            } else if len > 0 {
                let word = u64::from(bytes[0])
                    | (u64::from(bytes[len >> 1]) << 8)
                    | (u64::from(bytes[len - 1]) << 16);
                self.state = folded_mul(state_len ^ word, self.secret);
            } else {
                self.state = folded_mul(state_len, self.secret);
            }
            return;
        }

        self.state = folded_mul(state_len, self.secret);
        let (words, rest) = bytes.as_chunks::<8>();
        for &word in words {
            let word = u64::from_ne_bytes(word);
            self.state = folded_mul(self.state ^ word, MULT);
        }
        if !rest.is_empty()
            && let Some(tail) = bytes.last_chunk::<8>()
        {
            self.mix_u64(u64::from_ne_bytes(*tail));
        }
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.mix_u64(u64::from(i));
    }

    #[inline]
    fn write_u16(&mut self, i: u16) {
        self.mix_u64(u64::from(i));
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.mix_u64(u64::from(i));
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.mix_u64(i);
    }

    #[inline]
    fn write_u128(&mut self, i: u128) {
        #[allow(clippy::cast_possible_truncation)]
        let lo = i as u64;
        let hi = (i >> 64) as u64;
        self.mix_u64(lo);
        self.state = folded_mul(self.state ^ hi, MULT);
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.mix_u64(i as u64);
    }

    #[inline]
    #[allow(clippy::cast_sign_loss)]
    fn write_i8(&mut self, i: i8) {
        self.mix_u64(u64::from(i as u8));
    }

    #[inline]
    #[allow(clippy::cast_sign_loss)]
    fn write_i16(&mut self, i: i16) {
        self.mix_u64(u64::from(i as u16));
    }

    #[inline]
    #[allow(clippy::cast_sign_loss)]
    fn write_i32(&mut self, i: i32) {
        self.mix_u64(u64::from(i as u32));
    }

    #[inline]
    #[allow(clippy::cast_sign_loss)]
    fn write_i64(&mut self, i: i64) {
        self.mix_u64(i as u64);
    }

    #[inline]
    #[allow(clippy::cast_sign_loss)]
    fn write_i128(&mut self, i: i128) {
        self.write_u128(i as u128);
    }

    #[inline]
    #[allow(clippy::cast_sign_loss)]
    fn write_isize(&mut self, i: isize) {
        self.mix_u64(i as usize as u64);
    }
}
