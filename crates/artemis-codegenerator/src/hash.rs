//! Fast, non-cryptographic internal hasher for codegen lookup tables.
//!
//! All generated output is deterministically sorted by GraphQL/Rust name,
//! never by hash iteration order, so a simple multiplicative hash (`FxHash`)
//! replaces SipHash-1-3 on internal `HashMap` / `HashSet` tables without
//! adding a dependency or `unsafe` code.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};

use crate::arena::{StrArena, Sym};

const K: u64 = 0x517c_c1b7_2722_0a95;

#[inline]
pub(crate) fn fx_hash_bytes(mut bytes: &[u8]) -> u64 {
    let mut hash = 0u64;
    while let Some((chunk, rest)) = bytes.split_first_chunk::<8>() {
        hash = (hash.rotate_left(5) ^ u64::from_ne_bytes(*chunk)).wrapping_mul(K);
        bytes = rest;
    }
    if let Some((chunk, rest)) = bytes.split_first_chunk::<4>() {
        hash = (hash.rotate_left(5) ^ u64::from(u32::from_ne_bytes(*chunk))).wrapping_mul(K);
        bytes = rest;
    }
    if let Some((chunk, rest)) = bytes.split_first_chunk::<2>() {
        hash = (hash.rotate_left(5) ^ u64::from(u16::from_ne_bytes(*chunk))).wrapping_mul(K);
        bytes = rest;
    }
    if let Some((&b, _)) = bytes.split_first() {
        hash = (hash.rotate_left(5) ^ u64::from(b)).wrapping_mul(K);
    }
    hash
}

#[derive(Default)]
pub(crate) struct FxHasher {
    hash: u64,
}

impl FxHasher {
    #[inline]
    fn add_word(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(K);
    }
}

impl Hasher for FxHasher {
    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while let Some((chunk, rest)) = bytes.split_first_chunk::<8>() {
            self.add_word(u64::from_ne_bytes(*chunk));
            bytes = rest;
        }
        if let Some((chunk, rest)) = bytes.split_first_chunk::<4>() {
            self.add_word(u64::from(u32::from_ne_bytes(*chunk)));
            bytes = rest;
        }
        if let Some((chunk, rest)) = bytes.split_first_chunk::<2>() {
            self.add_word(u64::from(u16::from_ne_bytes(*chunk)));
            bytes = rest;
        }
        if let Some((&b, _)) = bytes.split_first() {
            self.add_word(u64::from(b));
        }
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.add_word(u64::from(i));
    }

    #[inline]
    fn write_u16(&mut self, i: u16) {
        self.add_word(u64::from(i));
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.add_word(u64::from(i));
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.add_word(i);
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.add_word(i as u64);
    }

    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }
}

pub(crate) type FxBuildHasher = BuildHasherDefault<FxHasher>;
pub(crate) type FxHashMap<K, V> = HashMap<K, V, FxBuildHasher>;
pub(crate) type FxHashSet<V> = HashSet<V, FxBuildHasher>;

/// Arena-backed open-addressed string set storing 8-byte [`Sym`]s with zero
/// per-key heap allocations and zero UTF-8 re-validation.
#[derive(Debug, Clone, Default)]
pub(crate) struct SymSet {
    slots: Vec<(u64, Sym)>,
    len: usize,
}

impl SymSet {
    pub(crate) fn with_capacity(cap: usize) -> Self {
        let min_slots = ((cap.saturating_mul(10)) / 7).saturating_add(1);
        let n = min_slots.max(16).next_power_of_two();
        Self {
            slots: vec![(0, Sym::NONE); n],
            len: 0,
        }
    }

    #[inline]
    fn grow_if_needed(&mut self) {
        if self.slots.is_empty() {
            self.slots = vec![(0, Sym::NONE); 16];
            return;
        }
        if (self.len + 1).saturating_mul(10) > self.slots.len().saturating_mul(7) {
            self.rehash(self.slots.len() * 2);
        }
    }

    fn rehash(&mut self, new_cap: usize) {
        let mask = new_cap - 1;
        let mut next = vec![(0, Sym::NONE); new_cap];
        for &(h, sym) in &self.slots {
            if sym.is_none() {
                continue;
            }
            #[allow(clippy::cast_possible_truncation)]
            let mut pos = (h as usize) & mask;
            while !next[pos].1.is_none() {
                pos = (pos + 1) & mask;
            }
            next[pos] = (h, sym);
        }
        self.slots = next;
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) fn contains(&self, key: &str, arena: &StrArena) -> bool {
        if self.slots.is_empty() {
            return false;
        }
        let h = fx_hash_bytes(key.as_bytes());
        let mask = self.slots.len() - 1;
        let mut pos = (h as usize) & mask;
        loop {
            let (slot_h, sym) = self.slots[pos];
            if sym.is_none() {
                return false;
            }
            if slot_h == h && arena.get(sym) == key {
                return true;
            }
            pos = (pos + 1) & mask;
        }
    }

    /// Insert an already-interned `sym` into the set; returns `false` if an
    /// equal string was already present.
    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) fn insert_sym(&mut self, sym: Sym, arena: &StrArena) -> bool {
        self.grow_if_needed();
        let key = arena.get(sym);
        let h = fx_hash_bytes(key.as_bytes());
        let mask = self.slots.len() - 1;
        let mut pos = (h as usize) & mask;
        loop {
            let (slot_h, existing) = self.slots[pos];
            if existing.is_none() {
                self.slots[pos] = (h, sym);
                self.len += 1;
                return true;
            }
            if slot_h == h && arena.get(existing) == key {
                return false;
            }
            pos = (pos + 1) & mask;
        }
    }

    /// Insert `key` (interning it into `arena` only if absent); returns `true`
    /// if it was newly inserted.
    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) fn insert_str(&mut self, key: &str, arena: &mut StrArena) -> bool {
        self.grow_if_needed();
        let h = fx_hash_bytes(key.as_bytes());
        let mask = self.slots.len() - 1;
        let mut pos = (h as usize) & mask;
        loop {
            let (slot_h, existing) = self.slots[pos];
            if existing.is_none() {
                let sym = arena.push(key);
                self.slots[pos] = (h, sym);
                self.len += 1;
                return true;
            }
            if slot_h == h && arena.get(existing) == key {
                return false;
            }
            pos = (pos + 1) & mask;
        }
    }
}

/// Arena-backed open-addressed string -> `u32` index table (keys resolved via
/// a caller-supplied `Sym` lookup).
#[derive(Debug, Default)]
pub(crate) struct SymIndex {
    slots: Vec<(u64, u32)>,
    len: usize,
}

impl SymIndex {
    const EMPTY: u32 = u32::MAX;

    pub(crate) fn with_capacity(cap: usize) -> Self {
        let min_slots = ((cap.saturating_mul(10)) / 7).saturating_add(1);
        let n = min_slots.max(16).next_power_of_two();
        Self {
            slots: vec![(0, Self::EMPTY); n],
            len: 0,
        }
    }

    #[inline]
    fn grow_if_needed(&mut self) {
        if self.slots.is_empty() {
            self.slots = vec![(0, Self::EMPTY); 16];
            return;
        }
        if (self.len + 1).saturating_mul(10) > self.slots.len().saturating_mul(7) {
            let new_cap = self.slots.len() * 2;
            let mask = new_cap - 1;
            let mut next = vec![(0, Self::EMPTY); new_cap];
            for &(h, idx) in &self.slots {
                if idx == Self::EMPTY {
                    continue;
                }
                #[allow(clippy::cast_possible_truncation)]
                let mut pos = (h as usize) & mask;
                while next[pos].1 != Self::EMPTY {
                    pos = (pos + 1) & mask;
                }
                next[pos] = (h, idx);
            }
            self.slots = next;
        }
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) fn get<'a>(&self, key: &str, name_at: impl Fn(usize) -> &'a str) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        let h = fx_hash_bytes(key.as_bytes());
        let mask = self.slots.len() - 1;
        let mut pos = (h as usize) & mask;
        loop {
            let (slot_h, idx) = self.slots[pos];
            if idx == Self::EMPTY {
                return None;
            }
            if slot_h == h && name_at(idx as usize) == key {
                return Some(idx as usize);
            }
            pos = (pos + 1) & mask;
        }
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)]
    pub(crate) fn insert<'a>(&mut self, key: &str, idx: usize, name_at: impl Fn(usize) -> &'a str) {
        self.grow_if_needed();
        let h = fx_hash_bytes(key.as_bytes());
        let mask = self.slots.len() - 1;
        let mut pos = (h as usize) & mask;
        loop {
            let (slot_h, existing) = self.slots[pos];
            if existing == Self::EMPTY {
                self.slots[pos] = (h, u32::try_from(idx).expect("index exceeds u32::MAX"));
                self.len += 1;
                return;
            }
            if slot_h == h && name_at(existing as usize) == key {
                self.slots[pos].1 = u32::try_from(idx).expect("index exceeds u32::MAX");
                return;
            }
            pos = (pos + 1) & mask;
        }
    }
}
